use pp_lab::{
    Executor, FutureError, block_on, promise_pair, run_bench_scenario, run_chain_scenario,
    run_error_scenario, run_future_scenario, run_parallel_scenario,
};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll, Wake, Waker};
use std::thread;
use std::time::Duration;

#[test]
fn promise_wakes_all_waiters_and_late_comer() {
    for waiters in [0usize, 1, 2, 8, 32] {
        let rep = run_future_scenario(waiters).unwrap();
        assert_eq!(rep.waiters, waiters);
        assert_eq!(rep.expected_waiters, waiters);
        assert!(rep.all_got_value);
        assert!(rep.second_set_refused);
        assert!(rep.error_propagated);
    }
}

#[test]
fn promise_rejects_second_error_and_reports_broken_drop() {
    let (mut p, f) = promise_pair::<i32>();
    assert!(p.set_error("first").is_ok());
    assert_eq!(p.set_error("second"), Err(FutureError::AlreadySatisfied));
    assert_eq!(p.set_value(10), Err(FutureError::AlreadySatisfied));
    assert_eq!(f.get(), Err(FutureError::Failed("first".into())));

    let f_broken = {
        let (_p2, f2) = promise_pair::<i32>();
        f2
    };
    assert_eq!(f_broken.get(), Err(FutureError::BrokenPromise));
}

#[test]
fn shared_future_works_with_async_executor_and_block_on() {
    let exec = Executor::new(2);
    let (mut p, f) = promise_pair::<u64>();
    let fut = exec.spawn(async move {
        let v = f.await.unwrap();
        v + 10
    });
    thread::sleep(Duration::from_millis(5));
    p.set_value(32).unwrap();
    assert_eq!(fut.get().unwrap(), 42);

    let (mut p2, f2) = promise_pair::<u64>();
    let t = thread::spawn(move || {
        thread::sleep(Duration::from_millis(5));
        p2.set_value(77).unwrap();
    });
    let res = block_on(async move { f2.await.unwrap() + 3 });
    t.join().unwrap();
    assert_eq!(res, 80);
}

#[test]
fn custom_future_with_waker_wakes_during_poll_and_after() {
    struct ManualFuture {
        ready: bool,
        wake_inside: bool,
    }
    impl std::future::Future for ManualFuture {
        type Output = u32;
        fn poll(mut self: std::pin::Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
            if self.ready {
                return Poll::Ready(99);
            }
            self.ready = true;
            if self.wake_inside {
                cx.waker().wake_by_ref();
            }
            Poll::Pending
        }
    }

    let exec = Executor::new(2);
    let f = exec.spawn(ManualFuture {
        ready: false,
        wake_inside: true,
    });
    assert_eq!(f.get().unwrap(), 99);

    // Проверяем работу wake без запуска в пуле через свой Waker-счётчик.
    struct CountWake(AtomicUsize);
    impl Wake for CountWake {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }
    let counter = Arc::new(CountWake(AtomicUsize::new(0)));
    let waker = Waker::from(Arc::clone(&counter));
    let mut cx = Context::from_waker(&waker);
    let (mut p, sf) = promise_pair::<i32>();
    let mut pinned = std::pin::pin!(sf);
    assert_eq!(pinned.as_mut().poll(&mut cx), Poll::Pending);
    assert_eq!(counter.0.load(Ordering::Relaxed), 0);
    p.set_value(5).unwrap();
    assert_eq!(counter.0.load(Ordering::Relaxed), 1);
    assert_eq!(pinned.as_mut().poll(&mut cx), Poll::Ready(Ok(5)));
}

#[test]
fn chain_depth_up_to_2000_passes() {
    for depth in [0u64, 1, 2, 10, 500, 2000] {
        let rep = run_chain_scenario(depth);
        assert_eq!(rep.result, depth);
        assert_eq!(rep.expected, depth);
    }
}

#[test]
fn error_propagates_across_depths() {
    for depth in [0u64, 1, 10, 200] {
        let rep = run_error_scenario(depth);
        assert!(rep.propagated);
        assert_eq!(rep.message, "error at chain bottom");
    }
}

#[test]
fn parallel_executor_achieves_concurrency_and_exact_sum() {
    let rep_4k = run_parallel_scenario(4000, 4).unwrap();
    assert_eq!(rep_4k.sum, 13_606_829_499_882_125_121);
    assert_eq!(rep_4k.expected, 13_606_829_499_882_125_121);
    assert!(rep_4k.peak_concurrency > 1);
    assert!(rep_4k.peak_concurrency <= 4);

    for threads in [1usize, 2, 4, 8] {
        let rep = run_parallel_scenario(1000, threads).unwrap();
        assert_eq!(rep.sum, rep.expected);
        assert!(rep.peak_concurrency >= 1);
        assert!(rep.peak_concurrency <= threads);
    }

    let empty = run_parallel_scenario(0, 4).unwrap();
    assert_eq!(empty.sum, 0);
    assert_eq!(empty.peak_concurrency, 0);
    assert!(run_parallel_scenario(10, 0).is_err());
}

#[test]
fn bench_runs_and_reports_correctness() {
    let rep = run_bench_scenario(1000, 4).unwrap();
    assert!(rep.correct);
    assert!(rep.seconds > 0.0);
    assert!(rep.tasks_per_sec > 0.0);
}
