use std::cell::UnsafeCell;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering, fence};
use std::thread::{self, Thread};
use std::time::Duration;

use crate::locks::{MutexGuard, ParkQueue, SpinLock};

const PARK_SLICE: Duration = Duration::from_millis(1);

struct Waiter {
    thread: Thread,
    generation: AtomicU32,
}

struct SignalQueue {
    guard: SpinLock,
    waiters: UnsafeCell<Vec<Arc<Waiter>>>,
}

// SAFETY: доступ к `waiters` всегда защищён спинлоком `guard`.
unsafe impl Sync for SignalQueue {}

struct SpinGuard<'a>(&'a SpinLock);

impl Drop for SpinGuard<'_> {
    fn drop(&mut self) {
        self.0.unlock();
    }
}

impl SignalQueue {
    const fn new() -> Self {
        Self {
            guard: SpinLock::new(),
            waiters: UnsafeCell::new(Vec::new()),
        }
    }

    fn with_waiters<R>(&self, f: impl FnOnce(&mut Vec<Arc<Waiter>>) -> R) -> R {
        self.guard.lock();
        let _guard = SpinGuard(&self.guard);
        // SAFETY: `self.guard` удерживается на всё время работы замыкания `f`.
        f(unsafe { &mut *self.waiters.get() })
    }

    fn push_current(&self) -> Arc<Waiter> {
        let waiter = Arc::new(Waiter {
            thread: thread::current(),
            generation: AtomicU32::new(0),
        });
        self.with_waiters(|w| w.push(Arc::clone(&waiter)));
        waiter
    }

    fn remove(&self, target: &Arc<Waiter>) {
        self.with_waiters(|w| w.retain(|x| !Arc::ptr_eq(x, target)));
    }

    fn wake_one(&self) {
        let target = self.with_waiters(|w| (!w.is_empty()).then(|| w.remove(0)));
        if let Some(w) = target {
            w.generation.fetch_add(1, Ordering::Release);
            w.thread.unpark();
        }
    }

    fn wake_all(&self) {
        for w in self.with_waiters(std::mem::take) {
            w.generation.fetch_add(1, Ordering::Release);
            w.thread.unpark();
        }
    }
}

pub struct CondVar {
    waiters: AtomicU32,
    notifications: AtomicU64,
    queue: SignalQueue,
}

impl CondVar {
    pub const fn new() -> Self {
        Self {
            waiters: AtomicU32::new(0),
            notifications: AtomicU64::new(0),
            queue: SignalQueue::new(),
        }
    }

    pub fn wait(&self, guard: &mut MutexGuard<'_>) {
        // Регистрируем ожидание до освобождения мьютекса, чтобы не потерять сигнал.
        let waiter = self.queue.push_current();
        self.waiters.fetch_add(1, Ordering::Relaxed);
        guard.unlock();
        while waiter.generation.load(Ordering::Acquire) == 0 {
            thread::park_timeout(PARK_SLICE);
        }
        self.queue.remove(&waiter);
        self.waiters.fetch_sub(1, Ordering::Relaxed);
        guard.relock();
    }

    pub fn wait_until(&self, guard: &mut MutexGuard<'_>, mut predicate: impl FnMut() -> bool) {
        while !predicate() {
            self.wait(guard);
        }
    }

    pub fn notify_one(&self) {
        self.notifications.fetch_add(1, Ordering::Relaxed);
        self.queue.wake_one();
    }

    pub fn notify_all(&self) {
        self.notifications.fetch_add(1, Ordering::Relaxed);
        self.queue.wake_all();
    }

    pub fn notifications(&self) -> u64 {
        self.notifications.load(Ordering::Relaxed)
    }

    pub fn waiters(&self) -> u32 {
        self.waiters.load(Ordering::Relaxed)
    }
}

impl Default for CondVar {
    fn default() -> Self {
        Self::new()
    }
}

pub struct Semaphore {
    permits: AtomicU32,
    queue: ParkQueue,
}

impl Semaphore {
    pub const fn new(permits: u32) -> Self {
        Self {
            permits: AtomicU32::new(permits),
            queue: ParkQueue::new(),
        }
    }

    fn try_take(&self) -> bool {
        let mut current = self.permits.load(Ordering::SeqCst);
        while current > 0 {
            match self.permits.compare_exchange_weak(
                current,
                current - 1,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => return true,
                Err(actual) => current = actual,
            }
        }
        false
    }

    pub fn acquire(&self) {
        loop {
            if self.try_take() {
                return;
            }
            let (slot, id) = self.queue.push_current();
            fence(Ordering::SeqCst);
            if self.try_take() {
                if !self.queue.remove(slot, id) {
                    self.queue.wake_one();
                }
                return;
            }
            thread::park();
            self.queue.remove(slot, id);
        }
    }

    pub fn try_acquire(&self) -> bool {
        self.try_take()
    }

    pub fn release(&self, n: u32) {
        if n == 0 {
            return;
        }
        self.permits.fetch_add(n, Ordering::SeqCst);
        fence(Ordering::SeqCst);
        if n == 1 {
            self.queue.wake_one();
        } else {
            self.queue.wake_all();
        }
    }

    pub fn available(&self) -> u32 {
        self.permits.load(Ordering::Relaxed)
    }
}

pub struct Barrier {
    parties: u32,
    arrived: AtomicU32,
    generation: AtomicU32,
    guard: SpinLock,
    queue: ParkQueue,
}

impl Barrier {
    pub fn new(parties: u32) -> Self {
        Self {
            parties: parties.max(1),
            arrived: AtomicU32::new(0),
            generation: AtomicU32::new(0),
            guard: SpinLock::new(),
            queue: ParkQueue::new(),
        }
    }

    pub fn arrive_and_wait(&self) -> bool {
        self.guard.lock();
        let gen_id = self.generation.load(Ordering::Acquire);
        let arrived = self.arrived.fetch_add(1, Ordering::AcqRel) + 1;
        if arrived == self.parties {
            self.arrived.store(0, Ordering::Relaxed);
            self.generation.fetch_add(1, Ordering::Release);
            self.queue.wake_all();
            self.guard.unlock();
            return true;
        }
        let (slot, id) = self.queue.push_current();
        self.guard.unlock();
        while self.generation.load(Ordering::Acquire) == gen_id {
            thread::park();
        }
        self.queue.remove(slot, id);
        false
    }

    pub fn parties(&self) -> u32 {
        self.parties
    }

    pub fn generation(&self) -> u32 {
        self.generation.load(Ordering::Acquire)
    }
}

pub struct Latch {
    remaining: AtomicU32,
    premature: AtomicU64,
    queue: ParkQueue,
}

impl Latch {
    pub fn new(count: u32) -> Self {
        Self {
            remaining: AtomicU32::new(count),
            premature: AtomicU64::new(0),
            queue: ParkQueue::new(),
        }
    }

    pub fn count_down(&self, n: u32) {
        if n == 0 {
            return;
        }
        let mut current = self.remaining.load(Ordering::Acquire);
        while current > 0 {
            let next = current.saturating_sub(n);
            match self.remaining.compare_exchange_weak(
                current,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    if next == 0 {
                        self.queue.wake_all();
                    }
                    return;
                }
                Err(actual) => current = actual,
            }
        }
    }

    pub fn wait(&self) {
        let (slot, id) = self.queue.push_current();
        while self.remaining.load(Ordering::Acquire) != 0 {
            thread::park();
            if self.remaining.load(Ordering::Acquire) != 0 {
                self.premature.fetch_add(1, Ordering::Relaxed);
            }
        }
        self.queue.remove(slot, id);
    }

    pub fn try_wait(&self) -> bool {
        self.remaining.load(Ordering::Acquire) == 0
    }

    pub fn arrive_and_wait(&self, n: u32) {
        self.count_down(n);
        self.wait();
    }

    pub fn remaining(&self) -> u32 {
        self.remaining.load(Ordering::Relaxed)
    }

    pub fn premature_wakeups(&self) -> u64 {
        self.premature.load(Ordering::Relaxed)
    }
}
