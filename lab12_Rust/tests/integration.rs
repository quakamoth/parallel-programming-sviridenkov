use pp_lab::{
    BoundedChannel, TaskScope, run_bench_scenario, run_cancel_scenario, run_channel_scenario,
    run_pipeline_scenario, run_scope_scenario,
};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::Duration;

#[test]
fn channel_drains_after_close_and_refuses_send() {
    let ch = BoundedChannel::new(4);
    assert!(ch.try_send(1));
    assert!(ch.try_send(2));
    assert!(ch.try_send(3));
    assert!(ch.try_send(4));
    assert!(!ch.try_send(5));
    ch.close();
    assert!(!ch.try_send(6));
    assert!(!ch.send(7));

    assert_eq!(ch.receive(), Some(1));
    assert_eq!(ch.try_receive(), Some(2));
    assert_eq!(ch.receive(), Some(3));
    assert_eq!(ch.receive(), Some(4));
    assert_eq!(ch.receive(), None);
    assert_eq!(ch.try_receive(), None);
}

#[test]
fn zero_capacity_rendezvous_channel_works() {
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
fn channel_capacities_and_thread_combinations() {
    for cap in [1usize, 2, 8, 64] {
        for (s, r) in [(1usize, 1usize), (4, 1), (1, 4), (4, 4)] {
            let rep = run_channel_scenario(cap, 2000, s, r).unwrap();
            let total = (s as u64) * 2000;
            assert_eq!(rep.sent, total);
            assert_eq!(rep.received, total);
            assert_eq!(rep.sum, rep.expected_sum);
            assert_eq!(rep.xor_value, rep.expected_xor);
            assert!(rep.send_after_close_refused);
            assert!(rep.receive_after_close_drains);
        }
    }
}

#[test]
fn backpressure_blocks_fast_senders() {
    let rep = run_channel_scenario(4, 5000, 4, 1).unwrap();
    assert_eq!(rep.received, 20_000);
    assert_eq!(rep.sum, rep.expected_sum);
    assert!(rep.send_blocks > 0);
}

#[test]
fn pipeline_matches_sequential() {
    for cap in [1usize, 8] {
        for stages in [0usize, 1, 2, 4, 8] {
            let rep = run_pipeline_scenario(1000, stages, cap).unwrap();
            assert_eq!(rep.received, 1000);
            assert_eq!(rep.checksum, rep.expected);
        }
    }
}

#[test]
fn cancel_stops_pipeline_fast_and_joins_all() {
    let rep = run_cancel_scenario(4, 200).unwrap();
    assert!(rep.elapsed_ms < 2000.0);
    assert_eq!(rep.spawned, 5);
    assert_eq!(rep.completed, 5);
    assert!(rep.all_joined);
}

#[test]
fn scope_propagates_error_and_joins_all_children() {
    let ok_rep = run_scope_scenario(6, false).unwrap();
    assert_eq!(ok_rep.spawned, 6);
    assert_eq!(ok_rep.completed, 6);
    assert!(!ok_rep.error_propagated);

    let fail_rep = run_scope_scenario(8, true).unwrap();
    assert_eq!(fail_rep.spawned, 8);
    assert_eq!(fail_rep.completed, 8);
    assert!(fail_rep.error_propagated);
    assert_eq!(fail_rep.message, "child task failed");
}

#[test]
fn scope_drop_joins_children_without_explicit_join() {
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
}

#[test]
fn bench_pipeline_correct() {
    let rep = run_bench_scenario(10_000, 4, 8).unwrap();
    assert!(rep.correct);
    assert!(rep.seconds > 0.0);
    assert!(rep.items_per_sec > 0.0);
}
