use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;

use pp_lab::{
    BoundedMutexQueue, BoundedMpmcQueue, BenchAlgorithm, CapacityError, Error, round_capacity,
    run_bench, run_bounds, run_fifo, run_queue,
};

fn triangular(count: u64) -> u64 {
    let wide = count as u128;
    (wide * (wide + 1) / 2) as u64
}

fn assert_run(
    result: &pp_lab::QueueRunResult,
    producers: usize,
    items: u64,
    capacity: usize,
) {
    let total = producers as u64 * items;
    assert_eq!(result.produced, total);
    assert_eq!(result.consumed, total);
    assert_eq!(result.push_sum, triangular(total));
    assert_eq!(result.pop_sum, triangular(total));
    assert_eq!(result.remaining_sum, 0);
    assert_eq!(result.capacity, capacity);
}

trait TestQueue: Send + Sync {
    fn try_push(&self, value: u64) -> bool;
    fn try_pop(&self, value: &mut u64) -> bool;
}

impl TestQueue for BoundedMpmcQueue {
    fn try_push(&self, value: u64) -> bool {
        Self::try_push(self, value)
    }

    fn try_pop(&self, value: &mut u64) -> bool {
        Self::try_pop(self, value)
    }
}

impl TestQueue for BoundedMutexQueue {
    fn try_push(&self, value: u64) -> bool {
        Self::try_push(self, value)
    }

    fn try_pop(&self, value: &mut u64) -> bool {
        Self::try_pop(self, value)
    }
}

fn check_exact_once(queue: &dyn TestQueue, producers: usize, consumers: usize, items: u64) {
    let total = producers as u64 * items;
    let producers_done = AtomicBool::new(false);

    let mut values = thread::scope(|scope| {
        let mut producer_handles = Vec::with_capacity(producers);
        for producer in 0..producers {
            producer_handles.push(scope.spawn(move || {
                for index in 0..items {
                    let value = producer as u64 * items + index + 1;
                    while !queue.try_push(value) {
                        thread::yield_now();
                    }
                }
            }));
        }

        let mut consumer_handles = Vec::with_capacity(consumers);
        for _ in 0..consumers {
            consumer_handles.push(scope.spawn(|| {
                let mut output = Vec::new();
                loop {
                    let mut value = 0;
                    if queue.try_pop(&mut value) {
                        output.push(value);
                    } else if !producers_done.load(Ordering::Acquire) {
                        thread::yield_now();
                    } else if queue.try_pop(&mut value) {
                        output.push(value);
                    } else {
                        return output;
                    }
                }
            }));
        }

        let mut failed = false;
        for handle in producer_handles {
            if handle.join().is_err() {
                failed = true;
            }
        }
        producers_done.store(true, Ordering::Release);

        let mut values = Vec::with_capacity(total as usize);
        for handle in consumer_handles {
            match handle.join() {
                Ok(output) => values.extend(output),
                Err(_) => failed = true,
            }
        }
        assert!(!failed, "рабочий поток завершился с паникой");
        values
    });

    values.sort_unstable();
    assert_eq!(values.len(), total as usize);
    for (index, value) in values.into_iter().enumerate() {
        assert_eq!(value, index as u64 + 1, "значение {value} не выдано ровно один раз");
    }
    let mut extra = 0;
    assert!(!queue.try_pop(&mut extra), "после завершения очередь не пуста");
}

#[test]
fn capacity_rounds_up_and_rejects_invalid_values() {
    for (requested, expected) in [(1, 1), (2, 2), (3, 4), (5, 8), (9, 16), (129, 256)] {
        assert_eq!(round_capacity(requested), Ok(expected));
        assert_eq!(BoundedMpmcQueue::new(requested).unwrap().capacity(), expected);
    }
    assert_eq!(round_capacity(0), Err(CapacityError::Zero));
    assert_eq!(BoundedMpmcQueue::new(0).err(), Some(CapacityError::Zero));
    assert_eq!(round_capacity(usize::MAX), Err(CapacityError::Overflow));
}

#[test]
fn empty_full_and_reuse_boundaries_are_explicit() {
    let queue = BoundedMpmcQueue::new(3).unwrap();
    assert_eq!(queue.capacity(), 4);
    let mut value = 0;
    assert!(!queue.try_pop(&mut value));

    for expected in 1..=4 {
        assert!(queue.try_push(expected));
    }
    assert!(!queue.try_push(5));
    for expected in 1..=4 {
        assert!(queue.try_pop(&mut value));
        assert_eq!(value, expected);
    }
    assert!(!queue.try_pop(&mut value));
    assert!(queue.try_push(99));
    assert!(queue.try_pop(&mut value));
    assert_eq!(value, 99);
    assert!(!queue.try_pop(&mut value));
}

#[test]
fn ring_preserves_values_over_many_turns() {
    let queue = BoundedMpmcQueue::new(2).unwrap();
    let mut value = 0;
    for round in 0_u64..2_000 {
        assert!(queue.try_push(round * 2));
        assert!(queue.try_push(round * 2 + 1));
        assert!(!queue.try_push(0));
        assert!(queue.try_pop(&mut value));
        assert_eq!(value, round * 2);
        assert!(queue.try_pop(&mut value));
        assert_eq!(value, round * 2 + 1);
    }
}

#[test]
fn bounds_command_checks_rounding_and_reuse() {
    for (requested, capacity) in [(1, 1), (2, 2), (5, 8), (16, 16), (17, 32)] {
        let result = run_bounds(requested).unwrap();
        assert_eq!(result.requested, requested);
        assert_eq!(result.capacity, capacity);
        assert_eq!(result.accepted, capacity);
        assert!(result.full_push_refused);
        assert!(result.empty_pop_refused);
    }
}

#[test]
fn fifo_holds_for_single_producer_and_consumer() {
    for (items, capacity) in [(20_000, 1), (5_000, 3), (5_000, 8), (0, 2)] {
        let result = run_fifo(items, capacity).unwrap();
        assert_eq!(result.items, items);
        assert!(result.fifo);
    }
}

#[test]
fn mpmc_matrix_preserves_sums_and_counts() {
    let thread_pairs = [(1, 1), (8, 1), (1, 8), (3, 5), (4, 4)];
    let capacities = [2, 8, 16, 64, 128];
    let items = 250;

    for (producers, consumers) in thread_pairs {
        for capacity in capacities {
            let result = run_queue(producers, consumers, items, capacity).unwrap();
            assert_run(&result, producers, items, capacity);
        }
    }
}

#[test]
fn every_mpmc_value_is_delivered_exactly_once() {
    check_exact_once(&BoundedMpmcQueue::new(8).unwrap(), 4, 4, 1_000);
}

#[test]
fn capacity_one_uses_distinct_states_under_mpmc_contention() {
    let queue = BoundedMpmcQueue::new(1).unwrap();
    check_exact_once(&queue, 4, 4, 500);
    check_exact_once(&queue, 1, 8, 500);
}

#[test]
fn limited_capacity_remains_exact_under_mpmc_contention() {
    let result = run_queue(4, 1, 4_000, 4).unwrap();
    assert_run(&result, 4, 4_000, 4);
}

#[test]
fn baseline_enforces_bounds_and_exact_once() {
    let queue = BoundedMutexQueue::new(5).unwrap();
    assert_eq!(queue.capacity(), 8);
    let mut value = 0;
    assert!(!queue.try_pop(&mut value));
    for expected in 1..=8 {
        assert!(queue.try_push(expected));
    }
    assert!(!queue.try_push(9));
    for expected in 1..=8 {
        assert!(queue.try_pop(&mut value));
        assert_eq!(value, expected);
    }
    assert!(!queue.try_pop(&mut value));

    check_exact_once(&queue, 4, 4, 500);
}

#[test]
fn benchmark_entry_points_work_for_both_algorithms() {
    for algorithm in [BenchAlgorithm::Mpmc, BenchAlgorithm::Mutex] {
        let result = run_bench(algorithm, 2, 2, 100, 4).unwrap();
        assert_eq!(result.items, 200);
        assert!(result.seconds.is_finite() && result.seconds > 0.0);
        assert!(result.items_per_sec.is_finite() && result.items_per_sec > 0.0);
    }
}

#[test]
fn invalid_and_empty_inputs_are_handled() {
    assert_eq!(run_queue(0, 1, 10, 2).err(), Some(Error::InvalidThreads));
    assert_eq!(run_queue(1, 0, 10, 2).err(), Some(Error::InvalidThreads));
    assert_eq!(run_bounds(0).err(), Some(Error::Capacity(CapacityError::Zero)));
    assert_eq!(
        run_queue(2, 1, u64::MAX, 2).err(),
        Some(Error::TooManyItems)
    );

    let result = run_queue(3, 5, 0, 5).unwrap();
    assert_run(&result, 3, 0, 8);
}
