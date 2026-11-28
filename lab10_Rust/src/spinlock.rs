use std::cell::UnsafeCell;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;

#[repr(align(64))]
pub(crate) struct SpinLock {
    locked: AtomicBool,
    _padding: [u8; 63],
}

impl SpinLock {
    pub(crate) fn new() -> Self {
        Self {
            locked: AtomicBool::new(false),
            _padding: [0; 63],
        }
    }

    pub(crate) fn lock(&self) {
        let mut spins = 0u32;
        loop {
            if !self.locked.load(Ordering::Relaxed) {
                let expected = false;
                if self
                    .locked
                    .compare_exchange_weak(expected, true, Ordering::Acquire, Ordering::Relaxed)
                    .is_ok()
                {
                    return;
                }
            }
            spins += 1;
            if spins == 64 {
                thread::yield_now();
                spins = 0;
            }
        }
    }

    pub(crate) fn unlock(&self) {
        self.locked.store(false, Ordering::Release);
    }
}

pub(crate) struct SpinLockGuard<'a> {
    lock: &'a SpinLock,
}

impl<'a> SpinLockGuard<'a> {
    pub(crate) fn new(lock: &'a SpinLock) -> Self {
        lock.lock();
        Self { lock }
    }
}

impl Drop for SpinLockGuard<'_> {
    fn drop(&mut self) {
        self.lock.unlock();
    }
}

pub(crate) struct SharedQueue {
    lock: SpinLock,
    tasks: UnsafeCell<VecDeque<u64>>,
}

unsafe impl Sync for SharedQueue {}

impl SharedQueue {
    pub(crate) fn new() -> Self {
        Self {
            lock: SpinLock::new(),
            tasks: UnsafeCell::new(VecDeque::new()),
        }
    }

    pub(crate) fn push(&self, task: u64) {
        let _guard = SpinLockGuard::new(&self.lock);
        unsafe { (*self.tasks.get()).push_back(task) };
    }

    pub(crate) fn pop(&self) -> Option<u64> {
        let _guard = SpinLockGuard::new(&self.lock);
        unsafe { (*self.tasks.get()).pop_front() }
    }
}
