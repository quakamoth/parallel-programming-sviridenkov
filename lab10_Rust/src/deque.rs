use std::cell::UnsafeCell;
use std::sync::atomic::{AtomicBool, AtomicPtr, AtomicU64, AtomicUsize, Ordering, fence};
use std::thread;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StealStatus {
    Success,
    Empty,
    Abort,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StealResult {
    pub status: StealStatus,
    pub value: Option<u64>,
}

struct Ring {
    slots: Box<[AtomicU64]>,
    mask: usize,
}

impl Ring {
    fn new(capacity: usize) -> Self {
        assert!(capacity.is_power_of_two());
        Self {
            slots: (0..capacity)
                .map(|_| AtomicU64::new(0))
                .collect::<Vec<_>>()
                .into_boxed_slice(),
            mask: capacity - 1,
        }
    }
}

#[repr(C, align(64))]
pub struct WorkStealingDeque {
    top: AtomicUsize,
    _pad_top: [u8; 56],
    bottom: AtomicUsize,
    _pad_bottom: [u8; 56],
    readers: AtomicUsize,
    _pad_readers: [u8; 56],
    growing: AtomicBool,
    _pad_growing: [u8; 63],
    active: AtomicPtr<Ring>,
    _pad_active: [u8; 56],
    attempts: AtomicUsize,
    _pad_attempts: [u8; 56],
    steals: AtomicUsize,
    _pad_steals: [u8; 56],
    empty_steals: AtomicUsize,
    _pad_empty: [u8; 56],
    aborted_steals: AtomicUsize,
    _pad_aborted: [u8; 56],
    rings: UnsafeCell<Vec<*mut Ring>>,
}

unsafe impl Send for WorkStealingDeque {}
unsafe impl Sync for WorkStealingDeque {}

impl WorkStealingDeque {
    pub fn new(initial_capacity: usize) -> Self {
        assert!(
            initial_capacity > 0,
            "ёмкость очереди должна быть положительной"
        );
        let mut capacity = 1usize;
        while capacity < initial_capacity {
            capacity = capacity
                .checked_mul(2)
                .expect("слишком большая ёмкость очереди");
        }
        let active = Box::into_raw(Box::new(Ring::new(capacity)));
        let deque = Self {
            top: AtomicUsize::new(0),
            _pad_top: [0; 56],
            bottom: AtomicUsize::new(0),
            _pad_bottom: [0; 56],
            readers: AtomicUsize::new(0),
            _pad_readers: [0; 56],
            growing: AtomicBool::new(false),
            _pad_growing: [0; 63],
            active: AtomicPtr::new(active),
            _pad_active: [0; 56],
            attempts: AtomicUsize::new(0),
            _pad_attempts: [0; 56],
            steals: AtomicUsize::new(0),
            _pad_steals: [0; 56],
            empty_steals: AtomicUsize::new(0),
            _pad_empty: [0; 56],
            aborted_steals: AtomicUsize::new(0),
            _pad_aborted: [0; 56],
            rings: UnsafeCell::new(vec![active]),
        };
        deque.active.store(active, Ordering::Release);
        deque
    }

    fn grow(&self, bottom: usize, _top: usize, additional: usize) {
        let rings = unsafe { &mut *self.rings.get() };
        let old_ring_ptr = *rings.last().expect("активное кольцо");
        let old_ring = unsafe { &*old_ring_ptr };
        let old_capacity = old_ring.mask + 1;

        self.growing.store(true, Ordering::SeqCst);
        while self.readers.load(Ordering::SeqCst) != 0 {
            thread::yield_now();
        }
        let top = self.top.load(Ordering::SeqCst);
        let size = bottom - top;
        if size <= old_capacity && old_capacity - size >= additional {
            self.growing.store(false, Ordering::Release);
            return;
        }

        let mut new_capacity = old_capacity;
        while new_capacity <= size || new_capacity - size < additional {
            new_capacity = new_capacity
                .checked_mul(2)
                .expect("кольцевая очередь не может расти дальше");
        }

        let new_ring = Box::new(Ring::new(new_capacity));
        for index in top..bottom {
            let value = old_ring.slots[index & old_ring.mask].load(Ordering::Relaxed);
            new_ring.slots[index & new_ring.mask].store(value, Ordering::Relaxed);
        }
        let new_active = Box::into_raw(new_ring);
        rings.push(new_active);
        self.active.store(new_active, Ordering::Release);
        self.growing.store(false, Ordering::Release);
    }

    pub unsafe fn push(&self, value: u64) {
        let bottom = self.bottom.load(Ordering::Relaxed);
        let top = self.top.load(Ordering::Acquire);
        let ring = unsafe { &*self.active.load(Ordering::Relaxed) };
        if bottom - top > ring.mask {
            self.grow(bottom, top, 1);
            let ring = unsafe { &*self.active.load(Ordering::Relaxed) };
            ring.slots[bottom & ring.mask].store(value, Ordering::Relaxed);
        } else {
            ring.slots[bottom & ring.mask].store(value, Ordering::Relaxed);
        }
        self.bottom.store(bottom + 1, Ordering::Release);
    }

    pub unsafe fn push_pair(&self, first: u64, second: u64) {
        let bottom = self.bottom.load(Ordering::Relaxed);
        let top = self.top.load(Ordering::Acquire);
        let ring = unsafe { &*self.active.load(Ordering::Relaxed) };
        if ring.mask == 0 || bottom - top > ring.mask - 1 {
            self.grow(bottom, top, 2);
            let ring = unsafe { &*self.active.load(Ordering::Relaxed) };
            ring.slots[bottom & ring.mask].store(first, Ordering::Relaxed);
            ring.slots[(bottom + 1) & ring.mask].store(second, Ordering::Relaxed);
        } else {
            ring.slots[bottom & ring.mask].store(first, Ordering::Relaxed);
            ring.slots[(bottom + 1) & ring.mask].store(second, Ordering::Relaxed);
        }
        self.bottom.store(bottom + 2, Ordering::Release);
    }

    pub unsafe fn pop(&self) -> Option<u64> {
        let old_bottom = self.bottom.load(Ordering::Relaxed);
        if old_bottom == 0 {
            return None;
        }
        let bottom = old_bottom - 1;
        self.bottom.store(bottom, Ordering::Relaxed);

        fence(Ordering::SeqCst);
        let top = self.top.load(Ordering::Relaxed);
        if top > bottom {
            self.bottom.store(bottom + 1, Ordering::Relaxed);
            return None;
        }

        let ring = unsafe { &*self.active.load(Ordering::Relaxed) };
        let value = ring.slots[bottom & ring.mask].load(Ordering::Relaxed);
        if top != bottom {
            return Some(value);
        }

        let won = self
            .top
            .compare_exchange(top, top + 1, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok();
        self.bottom.store(bottom + 1, Ordering::Relaxed);
        won.then_some(value)
    }

    pub fn steal(&self) -> StealResult {
        self.attempts.fetch_add(1, Ordering::Relaxed);
        if self.growing.load(Ordering::SeqCst) {
            return self.abort();
        }
        let reader = ReaderGuard::register(self);
        if self.growing.load(Ordering::SeqCst) {
            drop(reader);
            return self.abort();
        }

        let ring = unsafe { &*self.active.load(Ordering::Acquire) };
        let top = self.top.load(Ordering::Acquire);
        fence(Ordering::SeqCst);
        let bottom = self.bottom.load(Ordering::Acquire);
        if top >= bottom {
            self.empty_steals.fetch_add(1, Ordering::Relaxed);
            return StealResult {
                status: StealStatus::Empty,
                value: None,
            };
        }

        let value = ring.slots[top & ring.mask].load(Ordering::Acquire);
        if self
            .top
            .compare_exchange(top, top + 1, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            return self.abort();
        }
        self.steals.fetch_add(1, Ordering::Relaxed);
        StealResult {
            status: StealStatus::Success,
            value: Some(value),
        }
    }

    fn abort(&self) -> StealResult {
        self.aborted_steals.fetch_add(1, Ordering::Relaxed);
        StealResult {
            status: StealStatus::Abort,
            value: None,
        }
    }

    pub fn empty(&self) -> bool {
        self.top.load(Ordering::Acquire) >= self.bottom.load(Ordering::Acquire)
    }

    pub fn size(&self) -> usize {
        let top = self.top.load(Ordering::Acquire);
        let bottom = self.bottom.load(Ordering::Acquire);
        bottom.saturating_sub(top)
    }

    pub fn capacity(&self) -> usize {
        unsafe { (&*self.active.load(Ordering::Acquire)).mask + 1 }
    }

    pub unsafe fn growth_count(&self) -> usize {
        unsafe { (*self.rings.get()).len() - 1 }
    }

    pub unsafe fn retained_buffers(&self) -> usize {
        unsafe { (*self.rings.get()).len() }
    }

    pub fn successful_steals(&self) -> usize {
        self.steals.load(Ordering::Relaxed)
    }

    pub fn empty_steals(&self) -> usize {
        self.empty_steals.load(Ordering::Relaxed)
    }

    pub fn aborted_steals(&self) -> usize {
        self.aborted_steals.load(Ordering::Relaxed)
    }

    pub fn steal_attempts(&self) -> usize {
        self.attempts.load(Ordering::Relaxed)
    }
}

impl Drop for WorkStealingDeque {
    fn drop(&mut self) {
        for ptr in self.rings.get_mut().drain(..) {
            unsafe { drop(Box::from_raw(ptr)) };
        }
    }
}

struct ReaderGuard<'a> {
    deque: &'a WorkStealingDeque,
}

impl<'a> ReaderGuard<'a> {
    fn register(deque: &'a WorkStealingDeque) -> Self {
        deque.readers.fetch_add(1, Ordering::SeqCst);
        Self { deque }
    }
}

impl Drop for ReaderGuard<'_> {
    fn drop(&mut self) {
        self.deque.readers.fetch_sub(1, Ordering::SeqCst);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn abort_is_distinct_from_empty() {
        let queue = WorkStealingDeque::new(16);
        assert_eq!(queue.steal().status, StealStatus::Empty);
        unsafe {
            queue.push(7);
        }
        queue.growing.store(true, Ordering::SeqCst);
        let aborted = queue.steal();
        assert_eq!(aborted.status, StealStatus::Abort);
        assert_eq!(aborted.value, None);
        queue.growing.store(false, Ordering::Release);
        assert_eq!(unsafe { queue.pop() }, Some(7));
        assert_eq!(queue.steal().status, StealStatus::Empty);
    }

    #[test]
    fn growth_retains_all_distinct_buffers() {
        let queue = WorkStealingDeque::new(16);
        unsafe {
            for value in 1..=10_000 {
                queue.push(value);
            }
        }
        let rings = unsafe { &*queue.rings.get() };
        let mut addresses = HashSet::new();
        for &ring in rings.iter() {
            assert!(addresses.insert(ring as usize));
        }
        assert_eq!(addresses.len(), unsafe { queue.retained_buffers() });
        assert_eq!(
            unsafe { queue.retained_buffers() },
            unsafe { queue.growth_count() } + 1
        );
        assert!(queue.capacity() >= 16_384);
    }
}
