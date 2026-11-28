use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use pp_lab::waits::ParkQueue;
use pp_lab::{
    MAX_NESTED_DEPTH, Promise, StopSource, ThreadPool, run_bench, run_futures, run_nested,
    run_reject, run_shutdown, run_sum,
};

#[test]
fn mutex_handoff_survives_repeated_barging() {
    use pp_lab::waits::Mutex;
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
fn sum_completes_every_task() {
    let result = run_sum(4, 2000);
    assert_eq!(result.completed, 2000);
    assert_eq!(result.total, 2000);
    assert_eq!(result.rejected, 0);
}

#[test]
fn hundred_workers_shutdown_cleanly() {
    let result = run_sum(100, 10_000);
    assert_eq!(result.completed, 10_000);
    assert_eq!(result.total, 10_000);
    assert_eq!(result.rejected, 0);
}

#[test]
fn waiter_queue_grows_beyond_sixty_four_entries() {
    let queue = Arc::new(ParkQueue::new());
    let ready = Arc::new(AtomicU64::new(0));
    let finish = Arc::new(AtomicU64::new(0));
    let mut workers = Vec::new();

    for _ in 0..100 {
        let queue = Arc::clone(&queue);
        let ready = Arc::clone(&ready);
        let finish = Arc::clone(&finish);
        workers.push(thread::spawn(move || {
            let (slot, id) = queue.push_current();
            ready.fetch_add(1, Ordering::Release);
            while finish.load(Ordering::Acquire) == 0 {
                thread::park_timeout(Duration::from_millis(10));
            }
            queue.remove(slot, id);
        }));
    }

    let deadline = Instant::now() + Duration::from_secs(5);
    while ready.load(Ordering::Acquire) < 100 && Instant::now() < deadline {
        thread::yield_now();
    }
    assert_eq!(ready.load(Ordering::Acquire), 100);
    assert_eq!(queue.len(), 100);

    queue.wake_all();
    finish.store(1, Ordering::Release);
    for worker in workers {
        worker.join().unwrap();
    }
    assert_eq!(queue.len(), 0);
}

#[test]
fn unbounded_task_queue_keeps_seventy_thousand_tasks() {
    let mut pool = ThreadPool::new(1);
    let started = Arc::new(AtomicU64::new(0));
    let release = Arc::new(AtomicU64::new(0));
    let completed = Arc::new(AtomicU64::new(0));

    let started_task = Arc::clone(&started);
    let release_task = Arc::clone(&release);
    assert!(pool.submit(move |_| {
        started_task.store(1, Ordering::Release);
        while release_task.load(Ordering::Acquire) == 0 {
            thread::yield_now();
        }
    }));

    let deadline = Instant::now() + Duration::from_secs(5);
    while started.load(Ordering::Acquire) == 0 && Instant::now() < deadline {
        thread::yield_now();
    }
    let did_start = started.load(Ordering::Acquire);
    let mut accepted = true;

    for _ in 0..70_000 {
        let completed = Arc::clone(&completed);
        accepted &= pool.submit(move |_| {
            completed.fetch_add(1, Ordering::Relaxed);
        });
    }
    release.store(1, Ordering::Release);
    pool.shutdown();

    assert_eq!(did_start, 1);
    assert!(accepted, "динамическая очередь обязана принять все задачи");
    assert_eq!(completed.load(Ordering::Relaxed), 70_000);
}

#[test]
fn panic_in_task_does_not_kill_worker_or_hang_future() {
    let mut pool = ThreadPool::new(1);
    assert!(pool.submit(|_| panic!("сбой обычной задачи")));
    let future =
        pool.submit_value(|_| -> u64 { panic!("сбой задачи с результатом") });
    assert!(pool.submit(|_| {}));
    pool.shutdown();

    assert_eq!(pool.completed(), 3);
    assert_eq!(future.get(), None);
}

#[test]
fn futures_return_their_values() {
    let result = run_futures(4, 500);
    assert_eq!(result.sum, 125_250);
    assert_eq!(result.expected, 125_250);
    assert_eq!(result.abandoned, 0);
}

#[test]
fn future_get_waits_for_result() {
    let mut pool = ThreadPool::new(2);
    let future = pool.submit_value(|_| {
        thread::sleep(Duration::from_millis(20));
        7u64
    });

    assert_eq!(future.get(), Some(7));
    pool.shutdown();
}

#[test]
fn future_is_ready_is_non_blocking() {
    let mut pool = ThreadPool::new(1);
    let future = pool.submit_value(|_| {
        thread::sleep(Duration::from_millis(50));
        1u64
    });

    assert!(!future.is_ready());
    assert_eq!(future.get(), Some(1));
    pool.shutdown();
}

#[test]
fn hard_shutdown_abandons_queued_futures() {
    let mut pool = ThreadPool::new(2);

    let futures: Vec<_> = (0..200)
        .map(|_| {
            pool.submit_value(|token| {
                for _ in 0..50 {
                    if token.stop_requested() {
                        return 0u64;
                    }
                    thread::sleep(Duration::from_millis(1));
                }
                1u64
            })
        })
        .collect();

    pool.shutdown_now();

    let mut fulfilled = 0u64;
    let mut abandoned = 0u64;
    for future in futures {
        match future.get() {
            Some(_) => fulfilled += 1,
            None => abandoned += 1,
        }
    }

    assert_eq!(fulfilled + abandoned, 200);
    assert!(abandoned > 0, "жёсткая остановка обязана отбросить очередь");
}

#[test]
fn soft_shutdown_drains_queue() {
    let result = run_shutdown(4, 40, 2, true);
    assert_eq!(result.submitted, 40);
    assert_eq!(result.completed, 40);
}

#[test]
fn hard_shutdown_returns_quickly() {
    let result = run_shutdown(4, 400, 300, false);

    assert_eq!(result.submitted, 400);
    assert!(
        result.completed <= 4,
        "доработать успели только выполнявшиеся задачи, а их {}",
        result.completed
    );
    assert!(
        result.elapsed_ms < 2000.0,
        "жёсткая остановка заняла {:.3} мс",
        result.elapsed_ms
    );
}

#[test]
fn submit_is_rejected_after_shutdown() {
    let result = run_reject(2);
    assert_eq!(result.accepted_before, 1);
    assert_eq!(result.accepted_after, 0);
    assert!(result.rejected);
}

#[test]
fn nested_tasks_complete_on_single_worker() {
    let result = run_nested(1, 10).unwrap();
    assert_eq!(result.expected, 1023);
    assert_eq!(result.completed, 1023);
}

#[test]
fn nested_parent_finishes_only_after_children_are_queued() {
    for _ in 0..20 {
        let result = run_nested(2, 12).unwrap();
        assert_eq!(result.expected, 4095);
        assert_eq!(result.completed, result.expected);
    }
}

#[test]
fn nested_depth_zero_runs_no_tasks() {
    let result = run_nested(1, 0).unwrap();
    assert_eq!(result.expected, 0);
    assert_eq!(result.completed, 0);
}

#[test]
fn nested_depth_fourteen_completes_on_one_four_and_eight_workers() {
    for threads in [1, 4, 8] {
        let result = run_nested(threads, 14).unwrap();
        assert_eq!(result.expected, 16_383);
        assert_eq!(result.completed, result.expected);
    }
}

#[test]
fn nested_rejects_unsupported_depth_before_shift_overflow() {
    assert!(run_nested(1, 63).is_err());
    assert!(run_nested(1, MAX_NESTED_DEPTH + 1).is_err());
}

#[test]
fn submit_from_task_does_not_deadlock() {
    let result = run_nested(1, 6).unwrap();
    assert_eq!(result.completed, 63);
}

#[test]
fn double_shutdown_is_safe() {
    let mut pool = ThreadPool::new(2);
    let counter = Arc::new(AtomicU64::new(0));

    for _ in 0..10 {
        let counter = Arc::clone(&counter);
        pool.submit(move |_| {
            counter.fetch_add(1, Ordering::Relaxed);
        });
    }

    pool.shutdown();
    pool.shutdown();
    pool.shutdown_now();

    assert_eq!(counter.load(Ordering::Relaxed), 10);
}

#[test]
fn drop_stops_pool_and_finishes_started_tasks() {
    let counter = Arc::new(AtomicU64::new(0));
    {
        let pool = ThreadPool::new(2);
        for _ in 0..50 {
            let counter = Arc::clone(&counter);
            assert!(pool.submit(move |_| {
                counter.fetch_add(1, Ordering::Relaxed);
            }));
        }
    }

    assert_eq!(counter.load(Ordering::Relaxed), 50);
}

#[test]
fn stop_source_requests_stop() {
    let source = StopSource::new();
    let token = source.token();
    assert!(!token.stop_requested());
    source.request_stop();
    assert!(token.stop_requested());
}

#[test]
fn promise_dropped_without_value_does_not_hang() {
    let (promise, future) = Promise::<u64>::pair();
    drop(promise);

    assert!(future.is_abandoned());
    assert_eq!(future.get(), None);
}

#[test]
fn bench_reports_positive_throughput() {
    let result = run_bench(4, 5000).unwrap();
    assert_eq!(result.tasks, 5000);
    assert!(result.tasks_per_sec > 0.0);

    let start = Instant::now();
    assert!(start.elapsed() < Duration::from_secs(60));
}

#[test]
fn shutdown_now_abandons_queued_future_before_worker_joins() {
    let mut pool = ThreadPool::new(1);
    let started = Arc::new(AtomicU64::new(0));
    let release = Arc::new(AtomicU64::new(0));

    let started_ref = Arc::clone(&started);
    let release_ref = Arc::clone(&release);
    assert!(pool.submit(move |_| {
        started_ref.store(1, Ordering::Release);
        while release_ref.load(Ordering::Acquire) == 0 {
            thread::sleep(Duration::from_millis(1));
        }
    }));

    while started.load(Ordering::Acquire) == 0 {
        thread::yield_now();
    }

    let future = pool.submit_value(|_| 42u64);
    thread::scope(|scope| {
        let release_for_observer = Arc::clone(&release);
        let observer = scope.spawn(move || {
            let value = future.get();
            release_for_observer.store(1, Ordering::Release);
            value
        });
        pool.shutdown_now();
        assert_eq!(observer.join().unwrap(), None);
    });
}
