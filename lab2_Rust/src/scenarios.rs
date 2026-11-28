use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use crate::baseline::{run_bench_baseline, run_mutex_baseline};
use crate::locks::{Locked, Mutex, MutexGuard, RWLock, ReadGuard, SpinLock, WriteGuard};
use crate::{
    BenchResult, Impl, MutexResult, RwNoStarveResult, RwParallelResult, RwResult, TrylockResult,
};

trait Lock {
    fn lock(&self);
    fn unlock(&self);
}

impl Lock for Mutex {
    fn lock(&self) {
        Mutex::lock(self);
    }
    fn unlock(&self) {
        Mutex::unlock(self);
    }
}

impl Lock for SpinLock {
    fn lock(&self) {
        SpinLock::lock(self);
    }
    fn unlock(&self) {
        SpinLock::unlock(self);
    }
}

fn raise_max(target: &AtomicU32, candidate: u32) {
    let mut previous = target.load(Ordering::Relaxed);
    while candidate > previous {
        match target.compare_exchange_weak(
            previous,
            candidate,
            Ordering::Relaxed,
            Ordering::Relaxed,
        ) {
            Ok(_) => break,
            Err(actual) => previous = actual,
        }
    }
}

struct CounterState {
    value: AtomicU64,
    inside: AtomicU32,
    max_inside: AtomicU32,
}

impl CounterState {
    fn new() -> Self {
        Self {
            value: AtomicU64::new(0),
            inside: AtomicU32::new(0),
            max_inside: AtomicU32::new(1),
        }
    }

    fn enter(&self) {
        let inside = self.inside.fetch_add(1, Ordering::Relaxed) + 1;
        raise_max(&self.max_inside, inside);
    }

    fn leave(&self) {
        self.inside.fetch_sub(1, Ordering::Relaxed);
    }
}

fn measure_mutex<L: Lock + Sync>(lock: &L, threads: usize, per_thread: u64) -> MutexResult {
    let state = CounterState::new();
    let start = Instant::now();

    std::thread::scope(|scope| {
        for _ in 0..threads {
            scope.spawn(|| {
                for _ in 0..per_thread {
                    lock.lock();
                    state.enter();
                    state.value.fetch_add(1, Ordering::Relaxed);
                    state.leave();
                    lock.unlock();
                }
            });
        }
    });

    MutexResult {
        total: state.value.load(Ordering::Relaxed),
        expected: threads as u64 * per_thread,
        max_inside: state.max_inside.load(Ordering::Relaxed),
        seconds: start.elapsed().as_secs_f64(),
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
    let mut result = TrylockResult {
        ok: true,
        checks: 0,
        failed_at: String::new(),
    };

    macro_rules! check {
        ($condition:expr, $name:expr) => {{
            result.checks += 1;
            if !$condition && result.ok {
                result.ok = false;
                result.failed_at = $name.to_string();
            }
        }};
    }

    let spin = SpinLock::new();
    check!(spin.try_lock(), "spin: свободный должен захватываться");
    check!(
        !spin.try_lock(),
        "spin: повторный захват должен провалиться"
    );
    spin.unlock();
    check!(spin.try_lock(), "spin: после unlock снова захватывается");
    spin.unlock();

    let mutex = Mutex::new();
    check!(mutex.try_lock(), "mutex: свободный должен захватываться");
    check!(
        !mutex.try_lock(),
        "mutex: повторный захват должен провалиться"
    );
    mutex.unlock();
    check!(mutex.try_lock(), "mutex: после unlock снова захватывается");
    mutex.unlock();

    {
        let _guard = MutexGuard::new(&mutex);
        check!(
            !mutex.try_lock(),
            "guard: пока держим — try_lock проваливается"
        );
    }
    check!(mutex.try_lock(), "guard: Drop обязан освободить");
    mutex.unlock();

    let rw = RWLock::new();
    check!(rw.try_read(), "rw: первый читатель проходит");
    check!(rw.try_read(), "rw: второй читатель проходит параллельно");
    check!(!rw.try_write(), "rw: писатель не проходит при читателях");
    rw.read_unlock();
    rw.read_unlock();
    check!(rw.try_write(), "rw: писатель проходит, когда читателей нет");
    check!(!rw.try_read(), "rw: читатель не проходит при писателе");
    rw.write_unlock();
    check!(
        rw.try_write(),
        "rw: после write_unlock писатель снова проходит"
    );
    rw.write_unlock();
    check!(
        rw.raw_state() == 0,
        "rw: после освобождения состояние свободно"
    );

    {
        let _guard = ReadGuard::new(&rw);
        check!(
            !rw.try_write(),
            "ReadGuard: писатель не проходит внутри читателя"
        );
    }
    {
        let _guard = WriteGuard::new(&rw);
        check!(
            !rw.try_read(),
            "WriteGuard: читатель не проходит внутри писателя"
        );
    }

    result
}

#[derive(Clone, Copy)]
struct SharedData {
    a: i32,
    b: i32,
}

struct RwStats {
    reads: AtomicU64,
    writes: AtomicU64,
    violations: AtomicU64,
    active_readers: AtomicU32,
    active_writers: AtomicU32,
    max_readers: AtomicU32,
    max_writers: AtomicU32,
}

const READER_WORK: u32 = 64;

pub fn run_rwlock(readers: usize, writers: usize, per_thread: u64) -> RwResult {
    let locked = Locked::new(SharedData { a: 0, b: 1 });
    let stats = RwStats {
        reads: AtomicU64::new(0),
        writes: AtomicU64::new(0),
        violations: AtomicU64::new(0),
        active_readers: AtomicU32::new(0),
        active_writers: AtomicU32::new(0),
        max_readers: AtomicU32::new(0),
        max_writers: AtomicU32::new(0),
    };

    std::thread::scope(|scope| {
        for _ in 0..readers {
            scope.spawn(|| {
                for _ in 0..per_thread {
                    let data = locked.read();
                    let active = stats.active_readers.fetch_add(1, Ordering::Relaxed) + 1;
                    raise_max(&stats.max_readers, active);

                    if data.a + 1 != data.b {
                        stats.violations.fetch_add(1, Ordering::Relaxed);
                    }
                    stats.reads.fetch_add(1, Ordering::Relaxed);

                    for _ in 0..READER_WORK {
                        std::hint::spin_loop();
                    }

                    stats.active_readers.fetch_sub(1, Ordering::Relaxed);
                }
            });
        }

        for _ in 0..writers {
            scope.spawn(|| {
                for _ in 0..per_thread {
                    let mut data = locked.write();
                    let active = stats.active_writers.fetch_add(1, Ordering::Relaxed) + 1;
                    raise_max(&stats.max_writers, active);

                    data.a += 1;
                    std::hint::spin_loop();
                    data.b = data.a + 1;

                    stats.writes.fetch_add(1, Ordering::Relaxed);
                    stats.active_writers.fetch_sub(1, Ordering::Relaxed);
                }
            });
        }
    });

    RwResult {
        reads: stats.reads.load(Ordering::Relaxed),
        writes: stats.writes.load(Ordering::Relaxed),
        expected_writes: writers as u64 * per_thread,
        max_readers: stats.max_readers.load(Ordering::Relaxed),
        max_writers: stats.max_writers.load(Ordering::Relaxed),
        violations: stats.violations.load(Ordering::Relaxed),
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
                {
                    let mut data = locked.write();
                    let waited_ns = before.elapsed().as_nanos() as u64;

                    let mut previous = max_wait_ns.load(Ordering::Relaxed);
                    while waited_ns > previous {
                        match max_wait_ns.compare_exchange_weak(
                            previous,
                            waited_ns,
                            Ordering::Relaxed,
                            Ordering::Relaxed,
                        ) {
                            Ok(_) => break,
                            Err(actual) => previous = actual,
                        }
                    }

                    data.a += 1;
                    std::hint::spin_loop();
                    data.b = data.a + 1;
                    acquisitions.fetch_add(1, Ordering::Relaxed);
                }
            }
        });

        std::thread::sleep(Duration::from_millis(duration_ms));
        stop.store(true, Ordering::Relaxed);
    });

    let total_ms = start.elapsed().as_secs_f64() * 1000.0;
    RwNoStarveResult {
        writer_acquisitions: acquisitions.load(Ordering::Relaxed),
        max_wait_ms: max_wait_ns.load(Ordering::Relaxed) as f64 / 1.0e6,
        total_ms,
    }
}

fn measure_bench<L: Lock + Sync>(lock: &L, threads: usize, per_thread: u64) -> BenchResult {
    let sink = AtomicU64::new(0);
    let start = Instant::now();

    std::thread::scope(|scope| {
        for _ in 0..threads {
            scope.spawn(|| {
                for _ in 0..per_thread {
                    lock.lock();
                    sink.fetch_add(1, Ordering::Relaxed);
                    lock.unlock();
                }
            });
        }
    });

    let seconds = start.elapsed().as_secs_f64();
    let ops = threads as u64 * per_thread;
    BenchResult {
        ops,
        seconds,
        ops_per_sec: if seconds > 0.0 {
            ops as f64 / seconds
        } else {
            0.0
        },
    }
}

pub fn run_bench(impl_kind: Impl, threads: usize, per_thread: u64) -> BenchResult {
    match impl_kind {
        Impl::Custom => measure_bench(&Mutex::new(), threads, per_thread),
        Impl::Spin => measure_bench(&SpinLock::new(), threads, per_thread),
        Impl::Std => run_bench_baseline(threads, per_thread),
    }
}
