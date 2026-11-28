use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use pp_lab::{
    Barrier, BoundedQueue, CondVar, Latch, Mutex, MutexGuard, Semaphore, run_barrier,
    run_bench_queue, run_latch, run_notify_storm, run_queue, run_semaphore,
};

fn wait_until(mut predicate: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !predicate() {
        if Instant::now() >= deadline {
            return false;
        }
        thread::sleep(Duration::from_millis(1));
    }
    true
}

#[test]
fn condvar_predicate_waits_for_signal() {
    let mutex = Mutex::new();
    let cond = CondVar::new();
    let ready = AtomicBool::new(false);

    thread::scope(|scope| {
        scope.spawn(|| {
            {
                let _guard = MutexGuard::new(&mutex);
                ready.store(true, Ordering::Relaxed);
            }
            cond.notify_one();
        });

        let mut guard = MutexGuard::new(&mutex);
        cond.wait_until(&mut guard, || ready.load(Ordering::Relaxed));
        assert!(ready.load(Ordering::Relaxed));
        guard.unlock();
    });
}

#[test]
fn condvar_spurious_notification_keeps_waiting() {
    let mutex = Mutex::new();
    let cond = CondVar::new();
    let ready = AtomicBool::new(false);

    let mut guard = MutexGuard::new(&mutex);
    cond.notify_all();
    cond.notify_all();

    thread::scope(|scope| {
        scope.spawn(|| {
            {
                let _inner = MutexGuard::new(&mutex);
                ready.store(true, Ordering::Relaxed);
            }
            cond.notify_all();
        });

        cond.wait_until(&mut guard, || ready.load(Ordering::Relaxed));
        assert!(ready.load(Ordering::Relaxed));
        guard.unlock();
    });
}

#[test]
fn condvar_notify_one_wakes_exactly_one_despite_timeouts() {
    const WAITERS: u32 = 8;
    let mutex = Mutex::new();
    let cond = CondVar::new();
    let woken = AtomicU32::new(0);
    let mut registered = false;
    let mut one_woken = false;
    let mut after_one = 0;

    thread::scope(|scope| {
        for _ in 0..WAITERS {
            scope.spawn(|| {
                let mut guard = MutexGuard::new(&mutex);
                cond.wait(&mut guard);
                woken.fetch_add(1, Ordering::Relaxed);
            });
        }

        registered = wait_until(|| cond.waiters() == WAITERS);
        cond.notify_one();
        one_woken = wait_until(|| woken.load(Ordering::Relaxed) == 1);
        thread::sleep(Duration::from_millis(20));
        after_one = woken.load(Ordering::Relaxed);
        cond.notify_all();
    });

    assert!(registered, "не все waiters зарегистрировались");
    assert!(one_woken, "notify_one не разбудил waiter");
    assert_eq!(after_one, 1, "notify_one выпустил лишних waiters");
    assert_eq!(woken.load(Ordering::Relaxed), WAITERS);
    assert_eq!(cond.waiters(), 0);
    assert_eq!(cond.notifications(), 2);
}

#[test]
fn condvar_notify_all_wakes_more_than_64_waiters() {
    const WAITERS: u32 = 96;
    let mutex = Mutex::new();
    let cond = CondVar::new();
    let woken = AtomicU32::new(0);
    let mut registered = false;

    thread::scope(|scope| {
        for _ in 0..WAITERS {
            scope.spawn(|| {
                let mut guard = MutexGuard::new(&mutex);
                cond.wait(&mut guard);
                woken.fetch_add(1, Ordering::Relaxed);
            });
        }

        registered = wait_until(|| cond.waiters() == WAITERS);
        cond.notify_all();
    });

    assert!(registered, "не все waiters зарегистрировались");
    assert_eq!(woken.load(Ordering::Relaxed), WAITERS);
    assert_eq!(cond.waiters(), 0);
}

#[test]
fn mutex_registers_and_wakes_more_than_64_waiters() {
    const WAITERS: u64 = 96;
    let mutex = Mutex::new();
    let completed = AtomicU64::new(0);
    let owner = MutexGuard::new(&mutex);

    thread::scope(|scope| {
        for _ in 0..WAITERS {
            scope.spawn(|| {
                mutex.lock();
                completed.fetch_add(1, Ordering::Relaxed);
                mutex.unlock();
            });
        }

        let registered = wait_until(|| mutex.park_count() == WAITERS);
        drop(owner);
        assert!(registered, "не все ожидающие мутекс зарегистрировались");
    });

    assert_eq!(completed.load(Ordering::Relaxed), WAITERS);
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
fn semaphore_never_lets_more_than_permits() {
    let result = run_semaphore(8, 3, 2000);
    assert_eq!(result.total, 16_000);
    assert_eq!(result.expected, 16_000);
    assert!(
        result.max_inside <= 3,
        "внутри {} потоков",
        result.max_inside
    );
    assert_eq!(result.permits, 3);
}

#[test]
fn semaphore_try_acquire_respects_limit() {
    let semaphore = Semaphore::new(1);
    assert!(semaphore.try_acquire());
    assert!(!semaphore.try_acquire());
    semaphore.release(1);
    assert!(semaphore.try_acquire());
    semaphore.release(1);
    assert_eq!(semaphore.available(), 1);
}

#[test]
fn barrier_one_leader_per_phase() {
    let result = run_barrier(8, 200);
    assert_eq!(result.leaders, 200);
    assert_eq!(result.expected_leaders, 200);
    assert_eq!(result.violations, 0);
}

#[test]
fn barrier_many_phases_preserve_exact_generation() {
    let result = run_barrier(8, 5000);
    assert_eq!(result.leaders, 5000);
    assert_eq!(result.expected_leaders, 5000);
    assert_eq!(result.violations, 0);
}

#[test]
fn barrier_single_party_never_blocks() {
    let barrier = Barrier::new(1);
    assert!(barrier.arrive_and_wait());
    assert!(barrier.arrive_and_wait());
    assert_eq!(barrier.generation(), 2);
}

#[test]
fn latch_waiters_do_not_wake_early() {
    let result = run_latch(8);
    assert_eq!(result.threads, 8);
    assert_eq!(result.completed, 8);
}

#[test]
fn latch_zero_is_open_and_try_wait_is_nonblocking() {
    let latch = Latch::new(0);
    assert!(latch.try_wait());
    latch.wait();

    let closed = Latch::new(2);
    assert!(!closed.try_wait());
    closed.count_down(1);
    assert!(!closed.try_wait());
    closed.count_down(1);
    assert!(closed.try_wait());
    assert_eq!(closed.remaining(), 0);
}

#[test]
fn concurrent_latch_countdown_saturates_without_wrap() {
    let latch = std::sync::Arc::new(Latch::new(3));
    let observed_open = std::sync::Arc::new(AtomicBool::new(false));
    let start = std::sync::Arc::new(std::sync::Barrier::new(9));

    thread::scope(|scope| {
        for _ in 0..8 {
            let latch = std::sync::Arc::clone(&latch);
            let observed_open = std::sync::Arc::clone(&observed_open);
            let start = std::sync::Arc::clone(&start);
            scope.spawn(move || {
                start.wait();
                latch.count_down(1);
                if latch.remaining() > 3 {
                    observed_open.store(true, Ordering::Release);
                }
                latch.wait();
            });
        }
        start.wait();
    });

    assert!(!observed_open.load(Ordering::Acquire), "latch переполнился");
    assert_eq!(latch.remaining(), 0);
    assert!(latch.try_wait());
}

#[test]
fn queue_nothing_is_lost() {
    let result = run_queue(1, 1, 1000, 16);
    assert_eq!(result.produced, 1000);
    assert_eq!(result.consumed, 1000);
    assert_eq!(result.sum, result.expected_sum);
}

#[test]
fn queue_capacity_one_and_skew() {
    let narrow = run_queue(1, 1, 500, 1);
    assert_eq!(narrow.consumed, 500);
    assert_eq!(narrow.sum, narrow.expected_sum);

    let skewed = run_queue(8, 1, 800, 2);
    assert_eq!(skewed.consumed, 800);
    assert_eq!(skewed.sum, skewed.expected_sum);
}

#[test]
fn queue_close_releases_consumers() {
    let queue = BoundedQueue::<u64>::new(4);
    assert!(queue.push(42));
    queue.close();

    assert_eq!(queue.pop(), Some(42));
    assert_eq!(queue.pop(), None);
    assert!(!queue.push(1));
}

#[test]
fn queue_survives_notification_storm() {
    let result = run_notify_storm(4, 5000);
    assert_eq!(result.consumed, result.expected);
    assert!(result.notifications > 0);
}

#[test]
fn bench_queue_reports_positive_throughput() {
    let result = run_bench_queue(2, 2, 20_000, 64);
    assert_eq!(result.items, 20_000);
    assert!(result.items_per_sec > 0.0);
}

#[test]
fn semaphore_never_loses_wakeup_on_concurrent_acquire_release() {
    let semaphore = std::sync::Arc::new(Semaphore::new(1));
    let active = std::sync::Arc::new(AtomicU32::new(0));
    let completed = std::sync::Arc::new(AtomicU64::new(0));

    thread::scope(|scope| {
        for _ in 0..4 {
            let semaphore = std::sync::Arc::clone(&semaphore);
            let active = std::sync::Arc::clone(&active);
            let completed = std::sync::Arc::clone(&completed);
            scope.spawn(move || {
                for _ in 0..1000 {
                    semaphore.acquire();
                    let now = active.fetch_add(1, Ordering::Relaxed) + 1;
                    assert_eq!(now, 1);
                    active.fetch_sub(1, Ordering::Relaxed);
                    completed.fetch_add(1, Ordering::Relaxed);
                    semaphore.release(1);
                }
            });
        }
    });

    assert_eq!(completed.load(Ordering::Relaxed), 4000);
    assert_eq!(semaphore.available(), 1);
}

#[test]
fn queue_zero_consumers_closes_without_hanging() {
    let result = run_queue(2, 0, 200, 4);
    assert_eq!(result.consumed, 0);
}
