use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;

use pp_lab::baseline::run_mutex_baseline;
use pp_lab::locks::{Locked, Mutex, MutexGuard, RWLock, SpinLock};
use pp_lab::{Impl, run_mutex, run_rw_nostarve, run_rw_parallel, run_rwlock, run_trylock};

#[test]
fn spinlock_mutual_exclusion_with_four_threads() {
    let result = run_mutex(Impl::Spin, 4, 2000);
    assert_eq!(result.total, 8000);
    assert_eq!(result.expected, 8000);
    assert_eq!(result.max_inside, 1, "внутри секции обязан быть один поток");
}

#[test]
fn spinlock_try_lock_semantics() {
    let lock = SpinLock::new();
    assert!(lock.try_lock());
    assert!(!lock.try_lock());
    lock.unlock();
    assert!(lock.try_lock());
    lock.unlock();
}

#[test]
fn mutex_counter_is_exact_on_1_2_8_16_33_threads() {
    assert_eq!(run_mutex(Impl::Custom, 1, 10_000).total, 10_000);
    assert_eq!(run_mutex(Impl::Custom, 2, 10_000).total, 20_000);
    assert_eq!(run_mutex(Impl::Custom, 8, 10_000).total, 80_000);
    assert_eq!(run_mutex(Impl::Custom, 16, 5_000).total, 80_000);
    assert_eq!(run_mutex(Impl::Custom, 33, 2_000).total, 66_000);
}

#[test]
fn mutex_keeps_one_thread_inside() {
    let result = run_mutex(Impl::Custom, 8, 5_000);
    assert_eq!(result.max_inside, 1);
    assert_eq!(result.total, result.expected);
}

#[test]
fn mutex_try_lock_does_not_block() {
    let mutex = Mutex::new();
    assert!(mutex.try_lock());
    assert!(!mutex.try_lock());
    mutex.unlock();
    assert!(mutex.try_lock());
    mutex.unlock();
}

#[test]
fn mutex_guard_releases_on_drop() {
    let mutex = Mutex::new();
    {
        let _guard = MutexGuard::new(&mutex);
        assert!(!mutex.try_lock(), "пока держим — try_lock проваливается");
    }
    assert!(mutex.try_lock(), "Drop обязан освободить блокировку");
    mutex.unlock();
}

#[test]
fn mutex_handoff_survives_repeated_barging() {
    let mutex = std::sync::Arc::new(Mutex::new());
    let completed = std::sync::Arc::new(AtomicU64::new(0));
    let start = std::sync::Arc::new(std::sync::Barrier::new(13));

    thread::scope(|scope| {
        for _ in 0..12 {
            let mutex = std::sync::Arc::clone(&mutex);
            let completed = std::sync::Arc::clone(&completed);
            let start = std::sync::Arc::clone(&start);
            scope.spawn(move || {
                start.wait();
                for _ in 0..1000 {
                    mutex.lock();
                    completed.fetch_add(1, Ordering::Relaxed);
                    thread::yield_now();
                    mutex.unlock();
                }
            });
        }
        start.wait();
    });

    assert_eq!(completed.load(Ordering::Relaxed), 12_000);
    assert!(mutex.park_count() > 0, "регрессия должна проверять спящих");
}

#[test]
fn rwlock_stays_live_under_continuous_readers() {
    use pp_lab::Impl;
    for _ in 0..20 {
        let result = run_mutex(Impl::Custom, 2, 100);
        assert_eq!(result.total, result.expected);
        let writers = pp_lab::run_rw_nostarve(8, 200);
        assert!(writers.writer_acquisitions > 0);
    }
}

#[test]
fn rwlock_has_no_violations_and_all_writes_land() {
    let result = run_rwlock(4, 2, 2000);
    assert_eq!(result.violations, 0);
    assert_eq!(result.writes, result.expected_writes);
    assert_eq!(result.expected_writes, 4000);
    assert_eq!(result.max_writers, 1);
}

#[test]
fn rwlock_readers_run_in_parallel() {
    let result = run_rw_parallel(4, 2000);
    assert!(
        result.max_concurrent_readers > 1,
        "читатели обязаны перекрываться, получено {}",
        result.max_concurrent_readers
    );
}

#[test]
fn rwlock_writer_does_not_starve() {
    let result = run_rw_nostarve(8, 200);
    assert!(result.writer_acquisitions > 0, "писатель обязан заходить");
    assert!(result.total_ms >= 200.0);
}

#[test]
fn rwlock_try_variants_respect_ownership() {
    let lock = RWLock::new();
    assert!(lock.try_read());
    assert!(lock.try_read());
    assert!(!lock.try_write());
    lock.read_unlock();
    lock.read_unlock();
    assert!(lock.try_write());
    assert!(!lock.try_read());
    lock.write_unlock();
    assert_eq!(lock.raw_state(), 0);
}

#[test]
fn locked_data_is_reachable_only_through_guard() {
    let locked = Locked::new(41i32);
    {
        let mut data = locked.write();
        *data += 1;
    }
    {
        let data = locked.read();
        assert_eq!(*data, 42);
    }
}

#[test]
fn locked_has_sound_send_and_sync_bounds() {
    fn assert_send<T: Send>() {}
    fn assert_send_sync<T: Send + Sync>() {}

    assert_send_sync::<Locked<u32>>();
    assert_send::<Locked<std::cell::Cell<u32>>>();
}

#[test]
fn baseline_std_mutex_gives_same_total() {
    let result = run_mutex_baseline(4, 5000);
    assert_eq!(result.total, 20_000);
    assert_eq!(result.expected, 20_000);
    assert_eq!(result.max_inside, 1);
}

#[test]
fn trylock_self_check_passes() {
    let result = run_trylock();
    assert!(result.ok, "провалена проверка: {}", result.failed_at);
    assert!(result.checks >= 10);
}

#[test]
fn bench_measures_all_three_implementations() {
    let custom = pp_lab::run_bench(Impl::Custom, 2, 20_000);
    assert_eq!(custom.ops, 40_000);
    assert!(custom.ops_per_sec > 0.0);

    let spin = pp_lab::run_bench(Impl::Spin, 2, 20_000);
    assert_eq!(spin.ops, 40_000);

    let standard = pp_lab::run_bench(Impl::Std, 2, 20_000);
    assert_eq!(standard.ops, 40_000);
}
