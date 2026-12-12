use pp_lab::{
    BoundedChannel, TaskScope, bench_pipeline, check_channel, check_scope, run_cancel,
    run_pipeline,
};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::Duration;

#[test]
fn channel_drains_after_close_and_refuses_send() {
    let ch = BoundedChannel::new(4);
    assert!(ch.try_send(1) && ch.try_send(2) && ch.try_send(3) && ch.try_send(4));
    assert!(!ch.try_send(5));
    ch.close();
    assert!(!ch.try_send(6) && !ch.send(7));

    assert_eq!(ch.receive(), Some(1));
    assert_eq!(ch.try_receive(), Some(2));
    assert_eq!(ch.receive(), Some(3));
    assert_eq!(ch.receive(), Some(4));
    assert_eq!(ch.receive(), None);
    assert_eq!(ch.try_receive(), None);
}

#[test]
fn zero_capacity_rendezvous_and_try_send() {
    let ch = Arc::new(BoundedChannel::new(0));
    assert!(!ch.try_send(1));

    let c2 = Arc::clone(&ch);
    let consumer = thread::spawn(move || {
        let v = c2.receive();
        assert_eq!(c2.receive(), None);
        v
    });

    assert!(ch.send(77));
    ch.close();
    assert_eq!(consumer.join().unwrap(), Some(77));
    assert!(ch.send_blocks() >= 1);
}

#[test]
fn channel_layouts_and_backpressure() {
    for cap in [1usize, 2, 8, 64] {
        for (s, r) in [(1usize, 1usize), (4, 1), (1, 4), (4, 4)] {
            let rep = check_channel(cap, 2000, s, r).unwrap();
            let total = (s as u64) * 2000;
            assert_eq!(rep.sent, total);
            assert_eq!(rep.received, total);
            assert_eq!(rep.sum, rep.expected_sum);
            assert_eq!(rep.xor_value, rep.expected_xor);
            assert!(rep.send_after_close_refused && rep.receive_after_close_drains);
        }
    }

    let bp = check_channel(4, 5000, 4, 1).unwrap();
    assert_eq!(bp.received, 20_000);
    assert!(bp.send_blocks > 0);
}

#[test]
fn pipeline_cancel_scope_and_bench() {
    for cap in [1usize, 8] {
        for stages in [0usize, 1, 2, 4, 8] {
            let rep = run_pipeline(1000, stages, cap).unwrap();
            assert_eq!(rep.received, 1000);
            assert_eq!(rep.checksum, rep.expected);
        }
    }

    let cancel = run_cancel(4, 200).unwrap();
    assert!(cancel.elapsed_ms < 2000.0 && cancel.spawned == 5 && cancel.all_joined);

    let ok_s = check_scope(6, false).unwrap();
    assert!(!ok_s.error_propagated && ok_s.completed == 6);

    let fail_s = check_scope(8, true).unwrap();
    assert!(fail_s.error_propagated && fail_s.completed == 8 && fail_s.message == "child task failed");

    let done = Arc::new(AtomicUsize::new(0));
    {
        let mut scope = TaskScope::new();
        for _ in 0..4 {
            let d = Arc::clone(&done);
            scope.spawn(move |_| {
                thread::sleep(Duration::from_millis(5));
                d.fetch_add(1, Ordering::Relaxed);
                Ok(())
            });
        }
    }
    assert_eq!(done.load(Ordering::Relaxed), 4);

    let b = bench_pipeline(10_000, 4, 8).unwrap();
    assert!(b.correct && b.seconds > 0.0 && b.items_per_sec > 0.0);
}
