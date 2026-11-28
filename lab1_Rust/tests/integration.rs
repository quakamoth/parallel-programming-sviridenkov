use pp_lab::{
    RuntimeOrder, SpscQueue, bench_counter, bench_spsc, increment_cas, increment_fetch_add,
    run_counter, run_litmus, run_spsc,
};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

#[test]
fn counter_zero_threads_returns_zero() {
    assert_eq!(run_counter(0, 1000, RuntimeOrder::Relaxed, false), 0);
}

#[test]
fn counter_single_thread_relaxed() {
    assert_eq!(run_counter(1, 10_000, RuntimeOrder::Relaxed, false), 10_000);
}

#[test]
fn counter_single_thread_cas_seqcst() {
    assert_eq!(run_counter(1, 10_000, RuntimeOrder::SeqCst, true), 10_000);
}

#[test]
fn counter_two_threads_seqcst() {
    assert_eq!(run_counter(2, 20_000, RuntimeOrder::SeqCst, false), 40_000);
}

#[test]
fn counter_two_threads_cas_relaxed() {
    assert_eq!(run_counter(2, 20_000, RuntimeOrder::Relaxed, true), 40_000);
}

#[test]
fn counter_eight_threads_relaxed() {
    assert_eq!(run_counter(8, 10_000, RuntimeOrder::Relaxed, false), 80_000);
}

#[test]
fn counter_eight_threads_cas_seqcst() {
    assert_eq!(run_counter(8, 10_000, RuntimeOrder::SeqCst, true), 80_000);
}

#[test]
fn counter_sixteen_threads_seqcst() {
    assert_eq!(run_counter(16, 5_000, RuntimeOrder::SeqCst, false), 80_000);
}

#[test]
fn counter_thirty_three_threads_cas_relaxed() {
    assert_eq!(run_counter(33, 2_000, RuntimeOrder::Relaxed, true), 66_000);
}

#[test]
fn counter_generic_helpers_are_usable_directly() {
    let counter = AtomicU64::new(0);
    increment_fetch_add::<pp_lab::Relaxed>(&counter, 5);
    increment_cas::<pp_lab::SeqCst>(&counter, 7);
    assert_eq!(counter.load(std::sync::atomic::Ordering::SeqCst), 12);
}

#[test]
fn litmus_seqcst_never_shows_both_zero() {
    let n = 2000;
    let result = run_litmus(n, RuntimeOrder::SeqCst);
    assert_eq!(result.iterations, n);
    assert_eq!(result.both_zero, 0, "при seqcst исход (0,0) запрещён");
    let total = result.both_zero + result.r1_only + result.r2_only + result.both_one;
    assert_eq!(total, n, "сумма исходов обязана равняться числу раундов");
}

#[test]
fn litmus_relaxed_outcomes_add_up() {
    let n = 2000;
    let result = run_litmus(n, RuntimeOrder::Relaxed);
    assert_eq!(result.iterations, n);
    let total = result.both_zero + result.r1_only + result.r2_only + result.both_one;
    assert_eq!(total, n);
}

#[test]
fn spsc_capacity_rounds_up_to_power_of_two() {
    assert_eq!(SpscQueue::<u64>::new(1).capacity(), 1);
    assert_eq!(SpscQueue::<u64>::new(5).capacity(), 8);
    assert_eq!(SpscQueue::<u64>::new(16).capacity(), 16);
    assert_eq!(SpscQueue::<u64>::new(17).capacity(), 32);
    assert_eq!(SpscQueue::<u64>::new(0).capacity(), 1);
}

#[test]
fn spsc_capacity_one_behaves_like_slot() {
    let mut queue: SpscQueue<u64> = SpscQueue::new(1);
    assert_eq!(queue.capacity(), 1);
    let (mut producer, mut consumer) = queue.split();

    assert_eq!(consumer.try_pop(), None);
    assert!(producer.try_push(42));
    assert!(!producer.try_push(43));
    assert_eq!(consumer.try_pop(), Some(42));
    assert_eq!(consumer.try_pop(), None);
    assert!(producer.try_push(99));
    assert_eq!(consumer.try_pop(), Some(99));
}

#[test]
fn spsc_non_blocking_overflow_and_underflow() {
    let mut queue: SpscQueue<u64> = SpscQueue::new(4);
    let (mut producer, mut consumer) = queue.split();

    for value in 0..4 {
        assert!(producer.try_push(value));
    }
    assert!(!producer.try_push(100));

    for value in 0..4 {
        assert_eq!(consumer.try_pop(), Some(value));
    }
    assert_eq!(consumer.try_pop(), None);
}

#[test]
fn spsc_producer_consumer_fifo_and_sum() {
    let items = 50_000u64;
    let result = run_spsc(16, items);

    assert_eq!(result.popped, items);
    assert!(result.ordered, "нарушен порядок FIFO");
    assert_eq!(result.sum, items * (items + 1) / 2);
    assert_eq!(result.capacity, 16);
}

#[test]
fn spsc_capacity_one_concurrent_wraparound() {
    let items = 20_000u64;
    let result = run_spsc(1, items);

    assert_eq!(result.popped, items);
    assert!(result.ordered, "нарушен порядок FIFO при ёмкости 1");
    assert_eq!(result.sum, items * (items + 1) / 2);
    assert_eq!(result.capacity, 1);
}

#[test]
fn spsc_zero_items_is_noop() {
    let result = run_spsc(8, 0);
    assert_eq!(result.popped, 0);
    assert_eq!(result.sum, 0);
    assert!(result.ordered);
    assert_eq!(result.capacity, 8);
}

#[test]
fn spsc_resplit_initializes_role_caches_from_current_indices() {
    let mut queue = SpscQueue::<u64>::new(2);

    {
        let (mut producer, mut consumer) = queue.split();
        assert!(producer.try_push(10));
        assert!(producer.try_push(11));
        assert_eq!(consumer.try_pop(), Some(10));
        assert_eq!(consumer.try_pop(), Some(11));
        assert_eq!(consumer.try_pop(), None);
    }

    {
        let (mut producer, mut consumer) = queue.split();
        assert_eq!(consumer.try_pop(), None);
        assert!(producer.try_push(12));
        assert_eq!(consumer.try_pop(), Some(12));
        assert_eq!(consumer.try_pop(), None);
    }

    {
        let (mut producer, _consumer) = queue.split();
        assert!(producer.try_push(13));
        assert!(producer.try_push(14));
    }

    {
        let (_producer, mut consumer) = queue.split();
        assert_eq!(consumer.try_pop(), Some(13));
        assert_eq!(consumer.try_pop(), Some(14));
        assert_eq!(consumer.try_pop(), None);
    }
}

struct DropProbe(Arc<AtomicU64>);

impl Drop for DropProbe {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn spsc_drop_releases_unconsumed_items() {
    let drops = Arc::new(AtomicU64::new(0));

    {
        let mut queue = SpscQueue::new(4);
        {
            let (mut producer, mut consumer) = queue.split();
            assert!(producer.try_push(DropProbe(Arc::clone(&drops))));
            assert!(producer.try_push(DropProbe(Arc::clone(&drops))));
            assert!(consumer.try_pop().is_some());
            assert_eq!(drops.load(Ordering::SeqCst), 1);
        }
        assert_eq!(drops.load(Ordering::SeqCst), 1);
    }

    assert_eq!(drops.load(Ordering::SeqCst), 2);
}

#[test]
fn bench_counter_reports_total_ops() {
    let result = bench_counter(4, 10_000, RuntimeOrder::SeqCst, false);
    assert_eq!(result.ops, 40_000);
    assert!(result.ops_per_sec > 0.0);
}

#[test]
fn bench_spsc_reports_items() {
    let result = bench_spsc(64, 10_000);
    assert_eq!(result.ops, 10_000);
    assert!(result.ops_per_sec > 0.0);
}
