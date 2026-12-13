use std::cell::UnsafeCell;
use std::hint::spin_loop;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::thread::{self, Thread};

static SEED_GEN: AtomicU32 = AtomicU32::new(0x9E37_79B9);

fn xorshift32(state: &mut u32) -> u32 {
    let mut x = *state;
    x ^= x << 13;
    x ^= x >> 17;
    x ^= x << 5;
    *state = x;
    x
}

pub struct SpinLock {
    locked: AtomicBool,
}

impl SpinLock {
    pub const fn new() -> Self {
        Self {
            locked: AtomicBool::new(false),
        }
    }

    pub fn lock(&self) {
        if !self.locked.swap(true, Ordering::Acquire) {
            return;
        }
        let mut rng = SEED_GEN.fetch_add(0x6D2B_79F5, Ordering::Relaxed) | 1;
        let mut backoff = 1u32;
        loop {
            while self.locked.load(Ordering::Relaxed) {
                let delay = backoff + (xorshift32(&mut rng) % backoff);
                for _ in 0..delay {
                    spin_loop();
                }
                backoff = (backoff * 2).min(1024);
            }
            if !self.locked.swap(true, Ordering::Acquire) {
                return;
            }
        }
    }

    pub fn unlock(&self) {
        self.locked.store(false, Ordering::Release);
    }
}

impl Default for SpinLock {
    fn default() -> Self {
        Self::new()
    }
}

pub struct ParkQueue {
    guard: SpinLock,
    next_id: AtomicU64,
    waiters: UnsafeCell<Vec<Option<(u64, Thread)>>>,
}

// SAFETY: доступ к UnsafeCell<Vec<...>> всегда сериализован через spinlock `guard`.
unsafe impl Sync for ParkQueue {}

struct SpinGuard<'a>(&'a SpinLock);

impl Drop for SpinGuard<'_> {
    fn drop(&mut self) {
        self.0.unlock();
    }
}

impl ParkQueue {
    pub const fn new() -> Self {
        Self {
            guard: SpinLock::new(),
            next_id: AtomicU64::new(1),
            waiters: UnsafeCell::new(Vec::new()),
        }
    }

    fn with_waiters<R>(&self, f: impl FnOnce(&mut Vec<Option<(u64, Thread)>>) -> R) -> R {
        self.guard.lock();
        let _guard = SpinGuard(&self.guard);
        // SAFETY: `self.guard` захвачен на всё время вызова `f` и освободится в Drop.
        f(unsafe { &mut *self.waiters.get() })
    }

    pub fn push_current(&self) -> (usize, u64) {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let slot = self.with_waiters(|waiters| {
            if let Some(pos) = waiters.iter().position(Option::is_none) {
                waiters[pos] = Some((id, thread::current()));
                pos
            } else {
                let pos = waiters.len();
                waiters.push(Some((id, thread::current())));
                pos
            }
        });
        (slot, id)
    }

    pub fn remove(&self, slot: usize, id: u64) -> bool {
        self.with_waiters(|waiters| {
            if let Some(entry) = waiters.get_mut(slot)
                && entry.as_ref().is_some_and(|(owner, _)| *owner == id)
            {
                *entry = None;
                return true;
            }
            false
        })
    }

    pub fn has_waiters(&self) -> bool {
        self.with_waiters(|waiters| waiters.iter().any(Option::is_some))
    }

    pub fn wake_one(&self) {
        let target = self.with_waiters(|waiters| {
            let best = waiters
                .iter()
                .enumerate()
                .filter_map(|(idx, e)| e.as_ref().map(|(id, _)| (*id, idx)))
                .min_by_key(|(id, _)| *id)
                .map(|(_, idx)| idx);
            best.and_then(|idx| waiters[idx].take().map(|(_, t)| t))
        });
        if let Some(t) = target {
            t.unpark();
        }
    }

    pub fn wake_all(&self) {
        for (_, t) in self.with_waiters(std::mem::take).into_iter().flatten() {
            t.unpark();
        }
    }
}

impl Default for ParkQueue {
    fn default() -> Self {
        Self::new()
    }
}

const SPIN_BEFORE_PARK: usize = 64;

pub struct Mutex {
    state: AtomicU32,
    queue: ParkQueue,
    park_count: AtomicU64,
}

impl Mutex {
    pub const fn new() -> Self {
        Self {
            state: AtomicU32::new(0),
            queue: ParkQueue::new(),
            park_count: AtomicU64::new(0),
        }
    }

    pub fn lock(&self) {
        if self.try_lock() {
            return;
        }
        for _ in 0..SPIN_BEFORE_PARK {
            if self.state.load(Ordering::Relaxed) == 0 && self.try_lock() {
                return;
            }
            spin_loop();
        }
        loop {
            let (slot, id) = self.queue.push_current();
            if self.state.swap(2, Ordering::SeqCst) == 0 {
                self.queue.remove(slot, id);
                return;
            }
            self.park_count.fetch_add(1, Ordering::Relaxed);
            thread::park();
            self.queue.remove(slot, id);
        }
    }

    pub fn try_lock(&self) -> bool {
        self.state
            .compare_exchange(0, 1, Ordering::Acquire, Ordering::Relaxed)
            .is_ok()
    }

    pub fn unlock(&self) {
        if self.state.swap(0, Ordering::SeqCst) != 1 {
            self.queue.wake_one();
        }
    }

    pub fn park_count(&self) -> u64 {
        self.park_count.load(Ordering::Relaxed)
    }
}

impl Default for Mutex {
    fn default() -> Self {
        Self::new()
    }
}

pub struct MutexGuard<'a> {
    mutex: &'a Mutex,
    owns: bool,
}

impl<'a> MutexGuard<'a> {
    pub fn new(mutex: &'a Mutex) -> Self {
        mutex.lock();
        Self { mutex, owns: true }
    }

    pub fn unlock(&mut self) {
        if self.owns {
            self.mutex.unlock();
            self.owns = false;
        }
    }

    pub fn relock(&mut self) {
        if !self.owns {
            self.mutex.lock();
            self.owns = true;
        }
    }
}

impl Drop for MutexGuard<'_> {
    fn drop(&mut self) {
        if self.owns {
            self.mutex.unlock();
        }
    }
}
