use std::sync::atomic::{AtomicI32, AtomicU64, Ordering};
use std::time::Instant;

pub trait MemOrder: Copy + Send + Sync + 'static {
    const LOAD: Ordering;
    const STORE: Ordering;
    const RMW: Ordering;
}

#[derive(Clone, Copy, Debug)]
pub struct Relaxed;
impl MemOrder for Relaxed {
    const LOAD: Ordering = Ordering::Relaxed;
    const STORE: Ordering = Ordering::Relaxed;
    const RMW: Ordering = Ordering::Relaxed;
}

#[derive(Clone, Copy, Debug)]
pub struct SeqCst;
impl MemOrder for SeqCst {
    const LOAD: Ordering = Ordering::SeqCst;
    const STORE: Ordering = Ordering::SeqCst;
    const RMW: Ordering = Ordering::SeqCst;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RuntimeOrder {
    Relaxed,
    SeqCst,
}

impl RuntimeOrder {
    pub fn parse(text: &str) -> Result<Self, String> {
        match text {
            "relaxed" => Ok(Self::Relaxed),
            "seqcst" => Ok(Self::SeqCst),
            other => Err(format!("неизвестный порядок памяти: {other}")),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Relaxed => "relaxed",
            Self::SeqCst => "seqcst",
        }
    }
}

#[repr(align(64))]
pub struct CachePadded<T>(pub T);

pub fn increment_fetch_add<M: MemOrder>(counter: &AtomicU64, n: u64) {
    for _ in 0..n {
        counter.fetch_add(1, M::RMW);
    }
}

pub fn increment_cas<M: MemOrder>(counter: &AtomicU64, n: u64) {
    for _ in 0..n {
        let mut current = counter.load(M::LOAD);
        loop {
            match counter.compare_exchange_weak(current, current + 1, M::RMW, M::LOAD) {
                Ok(_) => break,
                Err(actual) => {
                    current = actual;
                    std::hint::spin_loop();
                }
            }
        }
    }
}

fn run_counter_impl<M: MemOrder>(threads: usize, n: u64, cas: bool) -> u64 {
    if threads == 0 {
        return 0;
    }

    let counter = AtomicU64::new(0);
    std::thread::scope(|scope| {
        for _ in 0..threads {
            scope.spawn(|| {
                if cas {
                    increment_cas::<M>(&counter, n);
                } else {
                    increment_fetch_add::<M>(&counter, n);
                }
            });
        }
    });
    counter.load(Ordering::SeqCst)
}

pub fn run_counter(threads: usize, n: u64, order: RuntimeOrder, cas: bool) -> u64 {
    match order {
        RuntimeOrder::Relaxed => run_counter_impl::<Relaxed>(threads, n, cas),
        RuntimeOrder::SeqCst => run_counter_impl::<SeqCst>(threads, n, cas),
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct LitmusResult {
    pub iterations: u64,
    pub both_zero: u64,
    pub r1_only: u64,
    pub r2_only: u64,
    pub both_one: u64,
}

fn xorshift32(state: &mut u32) -> u32 {
    let mut x = *state;
    x ^= x << 13;
    x ^= x >> 17;
    x ^= x << 5;
    *state = x;
    x
}

fn run_litmus_impl<M: MemOrder>(iterations: u64) -> LitmusResult {
    let mut result = LitmusResult {
        iterations,
        ..Default::default()
    };
    if iterations == 0 {
        return result;
    }

    let x = CachePadded(AtomicI32::new(0));
    let y = CachePadded(AtomicI32::new(0));
    let start1 = CachePadded(AtomicU64::new(0));
    let start2 = CachePadded(AtomicU64::new(0));
    let done1 = CachePadded(AtomicU64::new(0));
    let done2 = CachePadded(AtomicU64::new(0));
    let res1 = CachePadded(AtomicI32::new(0));
    let res2 = CachePadded(AtomicI32::new(0));
    let stop = std::sync::atomic::AtomicBool::new(false);

    std::thread::scope(|scope| {
        let stop_ref = &stop;
        let t1 = scope.spawn(|| {
            let mut rng = 0x1234_5678u32;
            let mut current_round = 0u64;
            while !stop_ref.load(Ordering::Relaxed) {
                while start1.0.load(Ordering::Acquire) == current_round {
                    if stop_ref.load(Ordering::Relaxed) {
                        return;
                    }
                    std::hint::spin_loop();
                }
                current_round = start1.0.load(Ordering::Acquire);
                if stop_ref.load(Ordering::Relaxed) {
                    return;
                }

                let mut delay = 0u32;
                while (xorshift32(&mut rng) & 7) != 0 && delay < 64 {
                    delay += 1;
                }
                for _ in 0..delay {
                    std::hint::spin_loop();
                }

                x.0.store(1, M::STORE);
                let r1 = y.0.load(M::LOAD);
                res1.0.store(r1, Ordering::Relaxed);
                done1.0.store(current_round, Ordering::Release);
            }
        });

        let t2 = scope.spawn(|| {
            let mut rng = 0x8765_4321u32;
            let mut current_round = 0u64;
            while !stop_ref.load(Ordering::Relaxed) {
                while start2.0.load(Ordering::Acquire) == current_round {
                    if stop_ref.load(Ordering::Relaxed) {
                        return;
                    }
                    std::hint::spin_loop();
                }
                current_round = start2.0.load(Ordering::Acquire);
                if stop_ref.load(Ordering::Relaxed) {
                    return;
                }

                let mut delay = 0u32;
                while (xorshift32(&mut rng) & 7) != 0 && delay < 64 {
                    delay += 1;
                }
                for _ in 0..delay {
                    std::hint::spin_loop();
                }

                y.0.store(1, M::STORE);
                let r2 = x.0.load(M::LOAD);
                res2.0.store(r2, Ordering::Relaxed);
                done2.0.store(current_round, Ordering::Release);
            }
        });

        for round in 1..=iterations {
            x.0.store(0, Ordering::Relaxed);
            y.0.store(0, Ordering::Relaxed);
            start1.0.store(round, Ordering::Release);
            start2.0.store(round, Ordering::Release);

            while done1.0.load(Ordering::Acquire) != round {
                std::hint::spin_loop();
            }
            while done2.0.load(Ordering::Acquire) != round {
                std::hint::spin_loop();
            }

            let r1 = res1.0.load(Ordering::Relaxed);
            let r2 = res2.0.load(Ordering::Relaxed);
            match (r1, r2) {
                (0, 0) => result.both_zero += 1,
                (1, 0) => result.r1_only += 1,
                (0, 1) => result.r2_only += 1,
                _ => result.both_one += 1,
            }
        }

        stop.store(true, Ordering::Release);
        start1.0.fetch_add(1, Ordering::Release);
        start2.0.fetch_add(1, Ordering::Release);
        let _ = t1.join();
        let _ = t2.join();
    });

    result
}

pub fn run_litmus(iterations: u64, order: RuntimeOrder) -> LitmusResult {
    match order {
        RuntimeOrder::Relaxed => run_litmus_impl::<Relaxed>(iterations),
        RuntimeOrder::SeqCst => run_litmus_impl::<SeqCst>(iterations),
    }
}

use std::cell::{Cell, UnsafeCell};
use std::marker::PhantomData;
use std::mem::MaybeUninit;

/// ```compile_fail
/// let mut queue = pp_lab::SpscQueue::new(1);
/// queue.try_push(1);
/// ```
pub struct SpscQueue<T> {
    capacity: usize,
    mask: usize,
    buffer: Box<[UnsafeCell<MaybeUninit<T>>]>,
    tail: CachePadded<AtomicU64>,
    head: CachePadded<AtomicU64>,
}

unsafe impl<T: Send> Sync for SpscQueue<T> {}

/// ```compile_fail
/// let mut queue = pp_lab::SpscQueue::<u64>::new(1);
/// let (producer, _consumer) = queue.split();
/// let producer_ref = &producer;
/// std::thread::scope(|scope| {
///     scope.spawn(move || drop(producer_ref));
/// });
/// ```
pub struct Producer<'a, T> {
    queue: &'a SpscQueue<T>,
    cached_head: u64,
    _not_sync: PhantomData<Cell<()>>,
}

/// ```compile_fail
/// let mut queue = pp_lab::SpscQueue::<u64>::new(1);
/// let (_producer, consumer) = queue.split();
/// let consumer_ref = &consumer;
/// std::thread::scope(|scope| {
///     scope.spawn(move || drop(consumer_ref));
/// });
/// ```
pub struct Consumer<'a, T> {
    queue: &'a SpscQueue<T>,
    cached_tail: u64,
    _not_sync: PhantomData<Cell<()>>,
}

impl<T> SpscQueue<T> {
    pub fn new(requested: usize) -> Self {
        let capacity = requested.max(1).next_power_of_two();
        let mask = capacity - 1;

        let mut cells = Vec::with_capacity(capacity);
        for _ in 0..capacity {
            cells.push(UnsafeCell::new(MaybeUninit::uninit()));
        }

        Self {
            capacity,
            mask,
            buffer: cells.into_boxed_slice(),
            tail: CachePadded(AtomicU64::new(0)),
            head: CachePadded(AtomicU64::new(0)),
        }
    }

    pub fn capacity(&self) -> usize {
        self.capacity
    }

    pub fn split(&mut self) -> (Producer<'_, T>, Consumer<'_, T>) {
        let head = self.head.0.load(Ordering::Acquire);
        let tail = self.tail.0.load(Ordering::Acquire);
        let queue: &SpscQueue<T> = self;

        (
            Producer {
                queue,
                cached_head: head,
                _not_sync: PhantomData,
            },
            Consumer {
                queue,
                cached_tail: tail,
                _not_sync: PhantomData,
            },
        )
    }
}

impl<T> Producer<'_, T> {
    pub fn try_push(&mut self, item: T) -> bool {
        let current_tail = self.queue.tail.0.load(Ordering::Relaxed);

        if current_tail.wrapping_sub(self.cached_head) >= self.queue.capacity as u64 {
            self.cached_head = self.queue.head.0.load(Ordering::Acquire);
            if current_tail.wrapping_sub(self.cached_head) >= self.queue.capacity as u64 {
                return false;
            }
        }

        let index = (current_tail as usize) & self.queue.mask;
        unsafe {
            (*self.queue.buffer[index].get()).write(item);
        }

        self.queue
            .tail
            .0
            .store(current_tail.wrapping_add(1), Ordering::Release);
        true
    }
}

impl<T> Consumer<'_, T> {
    pub fn try_pop(&mut self) -> Option<T> {
        let current_head = self.queue.head.0.load(Ordering::Relaxed);

        if current_head == self.cached_tail {
            self.cached_tail = self.queue.tail.0.load(Ordering::Acquire);
            if current_head == self.cached_tail {
                return None;
            }
        }

        let index = (current_head as usize) & self.queue.mask;
        let item = unsafe { (*self.queue.buffer[index].get()).assume_init_read() };

        self.queue
            .head
            .0
            .store(current_head.wrapping_add(1), Ordering::Release);
        Some(item)
    }
}

impl<T> Drop for SpscQueue<T> {
    fn drop(&mut self) {
        let head = self.head.0.load(Ordering::Acquire);
        let tail = self.tail.0.load(Ordering::Acquire);
        let remaining = tail.wrapping_sub(head);

        for offset in 0..remaining {
            let index = (head.wrapping_add(offset) as usize) & self.mask;
            unsafe {
                (*self.buffer[index].get()).assume_init_drop();
            }
        }
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct SpscResult {
    pub popped: u64,
    pub sum: u64,
    pub ordered: bool,
    pub capacity: usize,
    pub seconds: f64,
}

pub fn run_spsc(capacity: usize, items: u64) -> SpscResult {
    let mut queue = SpscQueue::new(capacity);
    let actual_capacity = queue.capacity();
    let (mut producer, mut consumer) = queue.split();

    let start = Instant::now();

    std::thread::scope(|scope| {
        let producer = scope.spawn(move || {
            for value in 1..=items {
                while !producer.try_push(value) {
                    std::hint::spin_loop();
                }
            }
        });

        let consumer = scope.spawn(move || {
            let mut popped = 0u64;
            let mut sum = 0u64;
            let mut ordered = true;
            let mut expected = 1u64;
            while popped < items {
                if let Some(value) = consumer.try_pop() {
                    popped += 1;
                    sum = sum.wrapping_add(value);
                    if value != expected {
                        ordered = false;
                    }
                    expected += 1;
                } else {
                    std::hint::spin_loop();
                }
            }
            (popped, sum, ordered)
        });

        let _ = producer.join();
        let (popped, sum, ordered) = consumer.join().expect("потребитель упал");
        SpscResult {
            popped,
            sum,
            ordered,
            capacity: actual_capacity,
            seconds: start.elapsed().as_secs_f64(),
        }
    })
}

#[derive(Clone, Copy, Debug, Default)]
pub struct BenchResult {
    pub ops: u64,
    pub seconds: f64,
    pub ops_per_sec: f64,
}

pub fn bench_counter(threads: usize, n: u64, order: RuntimeOrder, cas: bool) -> BenchResult {
    let start = Instant::now();
    run_counter(threads, n, order, cas);
    let seconds = start.elapsed().as_secs_f64();
    let ops = threads as u64 * n;
    BenchResult {
        ops,
        seconds,
        ops_per_sec: if seconds > 0.0 {
            ops as f64 / seconds
        } else {
            0.0
        },
    }
}

pub fn bench_spsc(capacity: usize, items: u64) -> BenchResult {
    let result = run_spsc(capacity, items);
    BenchResult {
        ops: items,
        seconds: result.seconds,
        ops_per_sec: if result.seconds > 0.0 {
            items as f64 / result.seconds
        } else {
            0.0
        },
    }
}
