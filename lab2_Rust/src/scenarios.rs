use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use crate::baseline::{run_bench_baseline, run_mutex_baseline};
use crate::locks::{Locked, Mutex, MutexGuard, RWLock, ReadGuard, SpinLock, WriteGuard};
use crate::{
    BenchResult, Impl, MutexResult, RwNoStarveResult, RwParallelResult, RwResult, TrylockResult,
};

trait Lock {
    fn try_lock(&self) -> bool;
    fn lock(&self);
    fn unlock(&self);
}

impl Lock for Mutex {
    fn try_lock(&self) -> bool { Self::try_lock(self) }
    fn lock(&self) { Self::lock(self); }
    fn unlock(&self) { Self::unlock(self); }
}

impl Lock for SpinLock {
    fn try_lock(&self) -> bool { Self::try_lock(self) }
    fn lock(&self) { Self::lock(self); }
    fn unlock(&self) { Self::unlock(self); }
}

fn raise_max(target: &AtomicU32, candidate: u32) {
    let mut prev = target.load(Ordering::Relaxed);
    while candidate > prev {
        match target.compare_exchange_weak(prev, candidate, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => break,
            Err(actual) => prev = actual,
        }
    }
}

fn run_workers<L: Lock + Sync>(lock: &L, threads: usize, per_thread: u64, body: impl Fn() + Sync) -> f64 {
    let start = Instant::now();
    std::thread::scope(|scope| {
        for _ in 0..threads {
            scope.spawn(|| {
                for _ in 0..per_thread {
                    lock.lock();
                    body();
                    lock.unlock();
                }
            });
        }
    });
    start.elapsed().as_secs_f64()
}

fn measure_mutex<L: Lock + Sync>(lock: &L, threads: usize, per_thread: u64) -> MutexResult {
    let value = AtomicU64::new(0);
    let inside = AtomicU32::new(0);
    let max_inside = AtomicU32::new(0);
    let seconds = run_workers(lock, threads, per_thread, || {
        raise_max(&max_inside, inside.fetch_add(1, Ordering::Relaxed) + 1);
        value.fetch_add(1, Ordering::Relaxed);
        inside.fetch_sub(1, Ordering::Relaxed);
    });
    MutexResult {
        total: value.load(Ordering::Relaxed),
        expected: threads as u64 * per_thread,
        max_inside: max_inside.load(Ordering::Relaxed),
        seconds,
    }
}

pub fn run_mutex(impl_kind: Impl, threads: usize, per_thread: u64) -> MutexResult {
    match impl_kind {
        Impl::Custom => measure_mutex(&Mutex::new(), threads, per_thread),
        Impl::Spin => measure_mutex(&SpinLock::new(), threads, per_thread),
        Impl::Std => run_mutex_baseline(threads, per_thread),
    }
}

pub fn run_trylock() -> TrylockResult {
    let mut result = TrylockResult { ok: true, ..Default::default() };
    let mut check = |cond: bool, msg: &str| {
        result.checks += 1;
        if !cond && result.ok {
            result.ok = false;
            result.failed_at = msg.into();
        }
    };

    fn check_basic<L: Lock>(lock: &L, name: &str, check: &mut impl FnMut(bool, &str)) {
        check(lock.try_lock(), &format!("{name}: свободный должен захватываться"));
        check(!lock.try_lock(), &format!("{name}: повторный захват должен провалиться"));
        lock.unlock();
        check(lock.try_lock(), &format!("{name}: после unlock снова захватывается"));
        lock.unlock();
    }

    check_basic(&SpinLock::new(), "spin", &mut check);
    let mutex = Mutex::new();
    check_basic(&mutex, "mutex", &mut check);

    {
        let _guard = MutexGuard::new(&mutex);
        check(!mutex.try_lock(), "guard: пока держим — try_lock проваливается");
    }
    check(mutex.try_lock(), "guard: Drop обязан освободить");
    mutex.unlock();

    let rw = RWLock::new();
    check(rw.try_read(), "rw: первый читатель проходит");
    check(rw.try_read(), "rw: второй читатель проходит параллельно");
    check(!rw.try_write(), "rw: писатель не проходит при читателях");
    rw.read_unlock();
    rw.read_unlock();
    check(rw.try_write(), "rw: писатель проходит, когда читателей нет");
    check(!rw.try_read(), "rw: читатель не проходит при писателе");
    rw.write_unlock();
    check(rw.try_write(), "rw: после write_unlock писатель снова проходит");
    rw.write_unlock();
    check(rw.raw_state() == 0, "rw: после освобождения состояние свободно");

    {
        let _guard = ReadGuard::new(&rw);
        check(!rw.try_write(), "ReadGuard: писатель не проходит внутри читателя");
    }
    {
        let _guard = WriteGuard::new(&rw);
        check(!rw.try_read(), "WriteGuard: читатель не проходит внутри писателя");
    }
    result
}

#[derive(Clone, Copy)]
struct SharedData {
    a: i32,
    b: i32,
}

const READER_WORK: u32 = 64;

pub fn run_rwlock(readers: usize, writers: usize, per_thread: u64) -> RwResult {
    let locked = Locked::new(SharedData { a: 0, b: 1 });
    let (reads, writes, violations) = (AtomicU64::new(0), AtomicU64::new(0), AtomicU64::new(0));
    let (active_r, active_w, max_r, max_w) = (
        AtomicU32::new(0),
        AtomicU32::new(0),
        AtomicU32::new(0),
        AtomicU32::new(0),
    );

    std::thread::scope(|scope| {
        for _ in 0..readers {
            scope.spawn(|| {
                for _ in 0..per_thread {
                    let data = locked.read();
                    raise_max(&max_r, active_r.fetch_add(1, Ordering::Relaxed) + 1);
                    if data.a + 1 != data.b {
                        violations.fetch_add(1, Ordering::Relaxed);
                    }
                    reads.fetch_add(1, Ordering::Relaxed);
                    for _ in 0..READER_WORK {
                        std::hint::spin_loop();
                    }
                    active_r.fetch_sub(1, Ordering::Relaxed);
                }
            });
        }
        for _ in 0..writers {
            scope.spawn(|| {
                for _ in 0..per_thread {
                    let mut data = locked.write();
                    raise_max(&max_w, active_w.fetch_add(1, Ordering::Relaxed) + 1);
                    data.a += 1;
                    std::hint::spin_loop();
                    data.b = data.a + 1;
                    writes.fetch_add(1, Ordering::Relaxed);
                    active_w.fetch_sub(1, Ordering::Relaxed);
                }
            });
        }
    });

    RwResult {
        reads: reads.load(Ordering::Relaxed),
        writes: writes.load(Ordering::Relaxed),
        expected_writes: writers as u64 * per_thread,
        max_readers: max_r.load(Ordering::Relaxed),
        max_writers: max_w.load(Ordering::Relaxed),
        violations: violations.load(Ordering::Relaxed),
    }
}

pub fn run_rw_parallel(readers: usize, hold_us: u64) -> RwParallelResult {
    let locked = Locked::new(0u64);
    let ready = std::sync::atomic::AtomicUsize::new(0);
    let active = AtomicU32::new(0);
    let max_active = AtomicU32::new(0);

    std::thread::scope(|scope| {
        for _ in 0..readers {
            scope.spawn(|| {
                ready.fetch_add(1, Ordering::AcqRel);
                while ready.load(Ordering::Acquire) < readers {
                    std::thread::yield_now();
                }
                let _guard = locked.read();
                raise_max(&max_active, active.fetch_add(1, Ordering::Relaxed) + 1);
                let until = Instant::now() + Duration::from_micros(hold_us);
                while Instant::now() < until {
                    std::hint::spin_loop();
                }
                active.fetch_sub(1, Ordering::Relaxed);
            });
        }
    });

    RwParallelResult {
        max_concurrent_readers: max_active.load(Ordering::Relaxed),
    }
}

pub fn run_rw_nostarve(readers: usize, duration_ms: u64) -> RwNoStarveResult {
    let locked = Locked::new(SharedData { a: 0, b: 1 });
    let stop = AtomicBool::new(false);
    let acquisitions = AtomicU64::new(0);
    let max_wait_ns = AtomicU64::new(0);
    let start = Instant::now();

    std::thread::scope(|scope| {
        for _ in 0..readers {
            scope.spawn(|| {
                while !stop.load(Ordering::Relaxed) {
                    let data = locked.read();
                    if data.a + 1 != data.b {
                        std::process::abort();
                    }
                }
            });
        }
        scope.spawn(|| {
            while !stop.load(Ordering::Relaxed) {
                let before = Instant::now();
                let mut data = locked.write();
                let waited = before.elapsed().as_nanos() as u64;
                max_wait_ns.fetch_max(waited, Ordering::Relaxed);
                data.a += 1;
                std::hint::spin_loop();
                data.b = data.a + 1;
                acquisitions.fetch_add(1, Ordering::Relaxed);
            }
        });
        std::thread::sleep(Duration::from_millis(duration_ms));
        stop.store(true, Ordering::Relaxed);
    });

    RwNoStarveResult {
        writer_acquisitions: acquisitions.load(Ordering::Relaxed),
        max_wait_ms: max_wait_ns.load(Ordering::Relaxed) as f64 / 1.0e6,
        total_ms: start.elapsed().as_secs_f64() * 1000.0,
    }
}

fn measure_bench<L: Lock + Sync>(lock: &L, threads: usize, per_thread: u64) -> BenchResult {
    let sink = AtomicU64::new(0);
    let seconds = run_workers(lock, threads, per_thread, || {
        sink.fetch_add(1, Ordering::Relaxed);
    });
    let ops = threads as u64 * per_thread;
    BenchResult {
        ops,
        seconds,
        ops_per_sec: if seconds > 0.0 { ops as f64 / seconds } else { 0.0 },
    }
}

pub fn run_bench(impl_kind: Impl, threads: usize, per_thread: u64) -> BenchResult {
    match impl_kind {
        Impl::Custom => measure_bench(&Mutex::new(), threads, per_thread),
        Impl::Spin => measure_bench(&SpinLock::new(), threads, per_thread),
        Impl::Std => run_bench_baseline(threads, per_thread),
    }
}
