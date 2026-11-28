use std::error::Error as StdError;
use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::Instant;

use crate::baseline::BoundedMutexQueue;
use crate::queue::{BoundedMpmcQueue, CapacityError};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    Capacity(CapacityError),
    InvalidThreads,
    TooManyItems,
    ThreadPanic,
    QueueInvariant,
}

impl From<CapacityError> for Error {
    fn from(error: CapacityError) -> Self {
        Self::Capacity(error)
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Capacity(error) => error.fmt(f),
            Self::InvalidThreads => {
                f.write_str("число производителей и потребителей должно быть больше нуля")
            }
            Self::TooManyItems => f.write_str("слишком большое общее число элементов"),
            Self::ThreadPanic => f.write_str("рабочий поток завершился с паникой"),
            Self::QueueInvariant => {
                f.write_str("очередь потеряла, продублировала или оставила элементы")
            }
        }
    }
}

impl StdError for Error {}

#[derive(Debug, Default)]
pub struct QueueRunResult {
    pub produced: u64,
    pub consumed: u64,
    pub push_sum: u64,
    pub pop_sum: u64,
    pub remaining_sum: u64,
    pub push_retries: u64,
    pub pop_retries: u64,
    pub capacity: usize,
}

#[derive(Debug)]
pub struct BoundsResult {
    pub requested: usize,
    pub capacity: usize,
    pub accepted: usize,
    pub full_push_refused: bool,
    pub empty_pop_refused: bool,
}

#[derive(Debug)]
pub struct FifoResult {
    pub items: u64,
    pub fifo: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BenchAlgorithm {
    Mpmc,
    Mutex,
}

#[derive(Debug)]
pub struct BenchResult {
    pub items: u64,
    pub seconds: f64,
    pub items_per_sec: f64,
}

#[derive(Default)]
struct ThreadStats {
    produced: u64,
    consumed: u64,
    push_sum: u64,
    pop_sum: u64,
    push_retries: u64,
    pop_retries: u64,
}

impl ThreadStats {
    fn merge(&mut self, other: Self) {
        self.produced = self.produced.wrapping_add(other.produced);
        self.consumed = self.consumed.wrapping_add(other.consumed);
        self.push_sum = self.push_sum.wrapping_add(other.push_sum);
        self.pop_sum = self.pop_sum.wrapping_add(other.pop_sum);
        self.push_retries = self.push_retries.wrapping_add(other.push_retries);
        self.pop_retries = self.pop_retries.wrapping_add(other.pop_retries);
    }
}

trait BoundedQueue: Send + Sync {
    fn new(requested: usize) -> Result<Self, Error>
    where
        Self: Sized;
    fn try_push(&self, value: u64) -> bool;
    fn try_pop(&self, value: &mut u64) -> bool;
    fn capacity(&self) -> usize;
}

impl BoundedQueue for BoundedMpmcQueue {
    fn new(requested: usize) -> Result<Self, Error> {
        Self::new(requested).map_err(Error::from)
    }

    fn try_push(&self, value: u64) -> bool {
        Self::try_push(self, value)
    }

    fn try_pop(&self, value: &mut u64) -> bool {
        Self::try_pop(self, value)
    }

    fn capacity(&self) -> usize {
        Self::capacity(self)
    }
}

impl BoundedQueue for BoundedMutexQueue {
    fn new(requested: usize) -> Result<Self, Error> {
        Self::new(requested)
    }

    fn try_push(&self, value: u64) -> bool {
        Self::try_push(self, value)
    }

    fn try_pop(&self, value: &mut u64) -> bool {
        Self::try_pop(self, value)
    }

    fn capacity(&self) -> usize {
        Self::capacity(self)
    }
}

fn run_queue_impl<Q: BoundedQueue>(
    producers: usize,
    consumers: usize,
    items: u64,
    requested_capacity: usize,
) -> Result<QueueRunResult, Error> {
    if producers == 0 || consumers == 0 {
        return Err(Error::InvalidThreads);
    }
    let producer_count = u64::try_from(producers).map_err(|_| Error::TooManyItems)?;
    let total = producer_count
        .checked_mul(items)
        .ok_or(Error::TooManyItems)?;

    let queue = Q::new(requested_capacity)?;
    if total == 0 {
        return Ok(QueueRunResult {
            capacity: queue.capacity(),
            ..QueueRunResult::default()
        });
    }

    let producers_done = AtomicBool::new(false);
    let queue = &queue;
    let producers_done = &producers_done;
    let totals = thread::scope(|scope| {
        let mut producer_handles = Vec::with_capacity(producers);
        for producer in 0..producers {
            producer_handles.push(scope.spawn(move || {
                let mut stats = ThreadStats::default();
                for index in 0..items {
                    let value = producer as u64 * items + index + 1;
                    while !queue.try_push(value) {
                        stats.push_retries = stats.push_retries.wrapping_add(1);
                        thread::yield_now();
                    }
                    stats.produced = stats.produced.wrapping_add(1);
                    stats.push_sum = stats.push_sum.wrapping_add(value);
                }
                stats
            }));
        }

        let mut consumer_handles = Vec::with_capacity(consumers);
        for _ in 0..consumers {
            consumer_handles.push(scope.spawn(move || {
                let mut stats = ThreadStats::default();
                loop {
                    let mut value = 0;
                    if queue.try_pop(&mut value) {
                        stats.consumed = stats.consumed.wrapping_add(1);
                        stats.pop_sum = stats.pop_sum.wrapping_add(value);
                    } else if !producers_done.load(Ordering::Acquire) {
                        stats.pop_retries = stats.pop_retries.wrapping_add(1);
                        thread::yield_now();
                    } else if queue.try_pop(&mut value) {
                        stats.consumed = stats.consumed.wrapping_add(1);
                        stats.pop_sum = stats.pop_sum.wrapping_add(value);
                    } else {
                        break;
                    }
                }
                stats
            }));
        }

        let mut stats = ThreadStats::default();
        let mut failed = false;
        for handle in producer_handles {
            match handle.join() {
                Ok(thread_stats) => stats.merge(thread_stats),
                Err(_) => failed = true,
            }
        }
        producers_done.store(true, Ordering::Release);
        for handle in consumer_handles {
            match handle.join() {
                Ok(thread_stats) => stats.merge(thread_stats),
                Err(_) => failed = true,
            }
        }

        if failed {
            Err(Error::ThreadPanic)
        } else {
            Ok(stats)
        }
    })?;

    let mut remaining_sum = 0_u64;
    let mut value = 0;
    while queue.try_pop(&mut value) {
        remaining_sum = remaining_sum.wrapping_add(value);
    }

    if totals.produced != total
        || totals.consumed != total
        || totals.push_sum != totals.pop_sum
        || remaining_sum != 0
    {
        return Err(Error::QueueInvariant);
    }

    Ok(QueueRunResult {
        produced: totals.produced,
        consumed: totals.consumed,
        push_sum: totals.push_sum,
        pop_sum: totals.pop_sum,
        remaining_sum,
        push_retries: totals.push_retries,
        pop_retries: totals.pop_retries,
        capacity: queue.capacity(),
    })
}

pub fn run_queue(
    producers: usize,
    consumers: usize,
    items: u64,
    capacity: usize,
) -> Result<QueueRunResult, Error> {
    run_queue_impl::<BoundedMpmcQueue>(producers, consumers, items, capacity)
}

pub fn run_stress(
    producers: usize,
    consumers: usize,
    items: u64,
) -> Result<QueueRunResult, Error> {
    run_queue_impl::<BoundedMpmcQueue>(producers, consumers, items, 64)
}

pub fn run_bounds(requested: usize) -> Result<BoundsResult, Error> {
    let queue = BoundedMpmcQueue::new(requested)?;
    let mut value = 0;
    let empty_pop_refused = !queue.try_pop(&mut value);

    let mut accepted = 0_usize;
    while queue.try_push(accepted as u64 + 1) {
        accepted += 1;
    }
    let full_push_refused = !queue.try_push(accepted as u64 + 1);

    for expected in 1..=accepted {
        if !queue.try_pop(&mut value) || value != expected as u64 {
            return Err(Error::QueueInvariant);
        }
    }
    if !queue.try_push(accepted as u64 + 1)
        || !queue.try_pop(&mut value)
        || value != accepted as u64 + 1
        || queue.try_pop(&mut value)
    {
        return Err(Error::QueueInvariant);
    }

    Ok(BoundsResult {
        requested,
        capacity: queue.capacity(),
        accepted,
        full_push_refused,
        empty_pop_refused,
    })
}

pub fn run_fifo(items: u64, capacity: usize) -> Result<FifoResult, Error> {
    let queue = BoundedMpmcQueue::new(capacity)?;
    let queue = &queue;
    let mut fifo = true;

    thread::scope(|scope| {
        let producer = scope.spawn(move || {
            for index in 0..items {
                let value = index + 1;
                while !queue.try_push(value) {
                    thread::yield_now();
                }
            }
        });

        let mut expected_value = 0_u64;
        for expected in 1..=items {
            loop {
                let mut value = 0;
                if queue.try_pop(&mut value) {
                    if value != expected {
                        fifo = false;
                    }
                    expected_value = value;
                    break;
                }
                thread::yield_now();
            }
        }
        if producer.join().is_err() {
            fifo = false;
        }
        if queue.try_pop(&mut expected_value) {
            fifo = false;
        }
    });

    Ok(FifoResult { items, fifo })
}

pub fn run_bench(
    algorithm: BenchAlgorithm,
    producers: usize,
    consumers: usize,
    items: u64,
    capacity: usize,
) -> Result<BenchResult, Error> {
    let start = Instant::now();
    let result = match algorithm {
        BenchAlgorithm::Mpmc => {
            run_queue_impl::<BoundedMpmcQueue>(producers, consumers, items, capacity)?
        }
        BenchAlgorithm::Mutex => {
            run_queue_impl::<BoundedMutexQueue>(producers, consumers, items, capacity)?
        }
    };
    let seconds = start.elapsed().as_secs_f64();
    let items_per_sec = if seconds > 0.0 {
        result.consumed as f64 / seconds
    } else {
        0.0
    };
    Ok(BenchResult {
        items: result.consumed,
        seconds,
        items_per_sec,
    })
}
