use pp_lab::{
    Executor, FutureError, bench_executor, block_on, check_error_chain, check_future_promise,
    measure_chain, promise_pair, run_parallel_tasks,
};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll, Wake, Waker};
use std::thread;
use std::time::Duration;

#[test]
fn promise_wakes_all_waiters_and_late_comer() {
    for waiters in [0usize, 1, 2, 8, 32] {
        let r = check_future_promise(waiters).unwrap();
        assert_eq!(r.waiters, waiters);
        assert!(r.all_got_value);
        assert!(r.second_set_refused);
        assert!(r.error_propagated);
    }
}

#[test]
fn promise_errors_and_broken_drop() {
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
fn shared_future_with_executor_and_block_on() {
    let exec = Executor::new(2);
    let (mut p, f) = promise_pair::<u64>();
    let fut = exec.spawn(async move { f.await.unwrap() + 10 });
    thread::sleep(Duration::from_millis(5));
    p.set_value(32).unwrap();
    assert_eq!(fut.get().unwrap(), 42);

    let (mut p2, f2) = promise_pair::<u64>();
    let t = thread::spawn(move || {
        thread::sleep(Duration::from_millis(5));
        p2.set_value(77).unwrap();
    });
    assert_eq!(block_on(async move { f2.await.unwrap() + 3 }), 80);
    t.join().unwrap();
}

#[test]
fn custom_future_and_manual_waker() {
    struct Manual {
        ready: bool,
    }
    impl std::future::Future for Manual {
        type Output = u32;
        fn poll(mut self: std::pin::Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<u32> {
            if self.ready {
                return Poll::Ready(99);
            }
            self.ready = true;
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    }

    let exec = Executor::new(2);
    assert_eq!(exec.spawn(Manual { ready: false }).get().unwrap(), 99);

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
    p.set_value(5).unwrap();
    assert_eq!(counter.0.load(Ordering::Relaxed), 1);
    assert_eq!(pinned.as_mut().poll(&mut cx), Poll::Ready(Ok(5)));
}

#[test]
fn chain_and_error_depths() {
    for depth in [0u64, 1, 2, 10, 500, 2000] {
        assert_eq!(measure_chain(depth).result, depth);
    }
    for depth in [0u64, 1, 10, 200] {
        let e = check_error_chain(depth);
        assert!(e.propagated && e.message == "error at chain bottom");
    }
}

#[test]
fn parallel_batch_and_bench() {
    let r = run_parallel_tasks(4000, 4).unwrap();
    assert_eq!(r.sum, 13_606_829_499_882_125_121);
    assert!(r.peak_concurrency > 1 && r.peak_concurrency <= 4);

    for threads in [1usize, 2, 4, 8] {
        let p = run_parallel_tasks(1000, threads).unwrap();
        assert_eq!(p.sum, p.expected);
        assert!(p.peak_concurrency >= 1 && p.peak_concurrency <= threads);
    }

    assert_eq!(run_parallel_tasks(0, 4).unwrap().sum, 0);
    assert!(run_parallel_tasks(10, 0).is_err());

    let b = bench_executor(1000, 4).unwrap();
    assert!(b.correct && b.seconds > 0.0 && b.tasks_per_sec > 0.0);
}
