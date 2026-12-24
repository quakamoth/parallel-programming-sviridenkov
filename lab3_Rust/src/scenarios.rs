use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::time::Instant;

use crate::queue::BoundedQueue;
use crate::sync::{Barrier, Latch, Semaphore};
use crate::{BarrierResult, BenchResult, LatchResult, QueueResult, SemaphoreResult, StormResult};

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

pub fn run_semaphore(threads: usize, permits: u32, per_thread: u64) -> SemaphoreResult {
    let semaphore = Semaphore::new(permits.max(1));
    let total = AtomicU64::new(0);
    let inside = AtomicU32::new(0);
    let max_inside = AtomicU32::new(0);

    std::thread::scope(|scope| {
        for _ in 0..threads {
            scope.spawn(|| {
                for _ in 0..per_thread {
                    semaphore.acquire();
                    raise_max(&max_inside, inside.fetch_add(1, Ordering::Relaxed) + 1);
                    total.fetch_add(1, Ordering::Relaxed);
                    inside.fetch_sub(1, Ordering::Relaxed);
                    semaphore.release(1);
                }
            });
        }
    });

    SemaphoreResult {
        total: total.load(Ordering::Relaxed),
        expected: threads as u64 * per_thread,
        max_inside: max_inside.load(Ordering::Relaxed),
        permits: semaphore.available(),
    }
}

fn produce(
    queue: &BoundedQueue<u64>,
    index: usize,
    producers: usize,
    items: u64,
    produced: &AtomicU64,
) {
    let mut value = index as u64 + 1;
    while value <= items {
        if !queue.push(value) {
            return;
        }
        produced.fetch_add(1, Ordering::Relaxed);
        value += producers as u64;
    }
}

pub fn run_queue(producers: usize, consumers: usize, items: u64, capacity: usize) -> QueueResult {
    let queue = BoundedQueue::<u64>::new(capacity);
    let produced = AtomicU64::new(0);
    let consumed = AtomicU64::new(0);
    let sum = AtomicU64::new(0);

    std::thread::scope(|scope| {
        let queue_ref = &queue;
        let produced_ref = &produced;

        let mut producer_handles = Vec::new();
        for index in 0..producers {
            producer_handles.push(scope.spawn(move || {
                produce(queue_ref, index, producers, items, produced_ref);
            }));
        }

        let mut consumer_handles = Vec::new();
        for _ in 0..consumers {
            consumer_handles.push(scope.spawn(|| {
                while let Some(value) = queue.pop() {
                    sum.fetch_add(value, Ordering::Relaxed);
                    consumed.fetch_add(1, Ordering::Relaxed);
                }
            }));
        }

        if consumers == 0 {
            queue.close();
        }
        for handle in producer_handles {
            let _ = handle.join();
        }
        queue.close();

        for handle in consumer_handles {
            let _ = handle.join();
        }
    });

    QueueResult {
        produced: produced.load(Ordering::Relaxed),
        consumed: consumed.load(Ordering::Relaxed),
        sum: sum.load(Ordering::Relaxed),
        expected_sum: items * (items + 1) / 2,
    }
}

pub fn run_barrier(threads: usize, rounds: u64) -> BarrierResult {
    let barrier = Barrier::new(threads.max(1) as u32);
    let arrivals = AtomicU64::new(0);
    let leaders = AtomicU64::new(0);
    let violations = AtomicU64::new(0);

    std::thread::scope(|scope| {
        for _ in 0..threads {
            scope.spawn(|| {
                for round in 0..rounds {
                    arrivals.fetch_add(1, Ordering::Relaxed);
                    if barrier.arrive_and_wait() {
                        leaders.fetch_add(1, Ordering::Relaxed);
                    }
                    let expected = threads as u64 * (round + 1);
                    if arrivals.load(Ordering::Relaxed) < expected
                        || (barrier.generation().wrapping_sub((round + 1) as u32) as i32) < 0
                    {
                        violations.fetch_add(1, Ordering::Relaxed);
                    }
                }
            });
        }
    });

    BarrierResult {
        leaders: leaders.load(Ordering::Relaxed),
        violations: violations.load(Ordering::Relaxed),
        rounds,
        threads: threads as u32,
        expected_leaders: rounds,
    }
}

pub fn run_latch(threads: usize) -> LatchResult {
    let latch = Latch::new(threads.max(1) as u32);
    let completed = AtomicU64::new(0);

    std::thread::scope(|scope| {
        for _ in 0..threads {
            scope.spawn(|| {
                latch.count_down(1);
                latch.wait();
                completed.fetch_add(1, Ordering::Relaxed);
            });
        }
    });

    LatchResult {
        threads: threads as u32,
        completed: completed.load(Ordering::Relaxed),
        premature: latch.premature_wakeups(),
    }
}

const STORM_CAPACITY: usize = 16;

pub fn run_notify_storm(consumers: usize, items: u64) -> StormResult {
    let queue = BoundedQueue::<u64>::new(STORM_CAPACITY);
    let consumed = AtomicU64::new(0);
    let stop = AtomicBool::new(false);

    std::thread::scope(|scope| {
        scope.spawn(|| {
            let mut sent = 0u32;
            while !stop.load(Ordering::Relaxed) {
                queue.notify_spuriously();
                sent += 1;
                if sent % 64 == 0 {
                    std::thread::yield_now();
                }
            }
        });

        for _ in 0..consumers {
            scope.spawn(|| {
                while queue.pop().is_some() {
                    consumed.fetch_add(1, Ordering::Relaxed);
                }
            });
        }

        let producer = scope.spawn(|| {
            for value in 1..=items {
                if !queue.push(value) {
                    return;
                }
            }
        });

        if consumers == 0 {
            queue.close();
        }
        let _ = producer.join();
        queue.close();
        stop.store(true, Ordering::Relaxed);
    });

    StormResult {
        consumed: consumed.load(Ordering::Relaxed),
        expected: items,
        notifications: queue.notifications(),
    }
}

pub fn run_bench_queue(
    producers: usize,
    consumers: usize,
    items: u64,
    capacity: usize,
) -> BenchResult {
    let start = Instant::now();
    let result = run_queue(producers, consumers, items, capacity);
    let seconds = start.elapsed().as_secs_f64();

    BenchResult {
        items: result.consumed,
        seconds,
        items_per_sec: if seconds > 0.0 {
            result.consumed as f64 / seconds
        } else {
            0.0
        },
    }
}
