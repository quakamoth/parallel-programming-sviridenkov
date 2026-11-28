use std::cell::UnsafeCell;
use std::hint::spin_loop;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::thread::{self, Thread};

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

        let mut backoff = 1u32;
        let mut rng = 0x9E37_79B9u32;
        loop {
            while self.locked.load(Ordering::Relaxed) {
                spin_loop();
                let jitter = xorshift32(&mut rng) % backoff;
                for _ in 0..(backoff + jitter) {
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

fn xorshift32(state: &mut u32) -> u32 {
    let mut x = *state;
    x ^= x << 13;
    x ^= x >> 17;
    x ^= x << 5;
    *state = x;
    x
}

pub struct ParkQueue {
    guard: SpinLock,
    next_id: AtomicU64,
    waiters: UnsafeCell<Vec<Option<(u64, Thread)>>>,
}

unsafe impl Sync for ParkQueue {}

impl ParkQueue {
    pub const fn new() -> Self {
        Self {
            guard: SpinLock::new(),
            next_id: AtomicU64::new(1),
            waiters: UnsafeCell::new(Vec::new()),
        }
    }

    pub fn push_current(&self) -> (usize, u64) {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);

        self.guard.lock();
        let waiters = unsafe { &mut *self.waiters.get() };
        let mut slot = usize::MAX;
        for (index, entry) in waiters.iter_mut().enumerate() {
            if entry.is_none() {
                *entry = Some((id, thread::current()));
                slot = index;
                break;
            }
        }
        if slot == usize::MAX {
            slot = waiters.len();
            waiters.push(Some((id, thread::current())));
        }
        self.guard.unlock();
        (slot, id)
    }

    pub fn remove(&self, slot: usize, id: u64) -> bool {
        let mut removed = false;
        self.guard.lock();
        let waiters = unsafe { &mut *self.waiters.get() };
        if let Some(entry) = waiters.get_mut(slot) {
            if let Some((owner, _)) = entry {
                if *owner == id {
                    *entry = None;
                    removed = true;
                }
            }
        }
        self.guard.unlock();
        removed
    }

    pub fn has_waiters(&self) -> bool {
        self.guard.lock();
        let present = unsafe { (&*self.waiters.get()).iter().any(Option::is_some) };
        self.guard.unlock();
        present
    }

    pub fn wake_one(&self) {
        let mut target = None;
        let mut best_slot = usize::MAX;
        let mut best_id = u64::MAX;

        self.guard.lock();
        let waiters = unsafe { &mut *self.waiters.get() };
        for (index, entry) in waiters.iter().enumerate() {
            if let Some((id, _)) = entry {
                if *id < best_id {
                    best_id = *id;
                    best_slot = index;
                }
            }
        }
        if best_slot != usize::MAX {
            target = waiters[best_slot].take().map(|(_, thread)| thread);
        }
        self.guard.unlock();

        if let Some(thread) = target {
            thread.unpark();
        }
    }

    pub fn wake_all(&self) {
        let targets = {
            self.guard.lock();
            let waiters = unsafe { &mut *self.waiters.get() };
            let targets = std::mem::take(waiters);
            self.guard.unlock();
            targets
        };

        for (_, thread) in targets.into_iter().flatten() {
            thread.unpark();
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
        if self
            .state
            .compare_exchange(0, 1, Ordering::Acquire, Ordering::Relaxed)
            .is_ok()
        {
            return;
        }

        for _ in 0..SPIN_BEFORE_PARK {
            if self.state.load(Ordering::Relaxed) == 0
                && self
                    .state
                    .compare_exchange(0, 1, Ordering::Acquire, Ordering::Relaxed)
                    .is_ok()
            {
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
        let previous = self.state.swap(0, Ordering::SeqCst);
        if previous == 1 {
            return;
        }
        self.queue.wake_one();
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
