use std::cell::UnsafeCell;
use std::ops::Deref;
use std::sync::atomic::{AtomicBool, AtomicPtr, AtomicU64, AtomicUsize, Ordering, fence};
use std::thread;

#[repr(align(64))]
pub(crate) struct CacheLine<T>(pub T);

impl<T> Deref for CacheLine<T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.0
    }
}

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
        Self {
            slots: (0..capacity).map(|_| AtomicU64::new(0)).collect(),
            mask: capacity - 1,
        }
    }
}

pub struct WorkStealingDeque {
    top: CacheLine<AtomicUsize>,
    bottom: CacheLine<AtomicUsize>,
    readers: CacheLine<AtomicUsize>,
    growing: AtomicBool,
    active: AtomicPtr<Ring>,
    attempts: CacheLine<AtomicUsize>,
    steals: AtomicUsize,
    empty_steals: AtomicUsize,
    aborted_steals: AtomicUsize,
    // Удерживаем старые буферы, чтобы воры при steal() не читали освобождённую память.
    rings: UnsafeCell<Vec<*mut Ring>>,
}

// SAFETY: все разделяемые поля атомарны, а `rings` мутируется только владельцем
// (по контракту unsafe-методов push/push_pair/pop) или при эксклюзивном `&mut self` в Drop.
unsafe impl Send for WorkStealingDeque {}
// SAFETY: конкурентный доступ из других потоков ограничен `steal`/`empty`/`capacity`,
// которые читают только атомики и неизменяемые старые буферы `Ring`.
unsafe impl Sync for WorkStealingDeque {}

impl WorkStealingDeque {
    pub fn new(initial_capacity: usize) -> Self {
        assert!(initial_capacity > 0, "deque capacity must be positive");
        let cap = initial_capacity.next_power_of_two();
        let ring = Box::into_raw(Box::new(Ring::new(cap)));
        Self {
            top: CacheLine(AtomicUsize::new(0)),
            bottom: CacheLine(AtomicUsize::new(0)),
            readers: CacheLine(AtomicUsize::new(0)),
            growing: AtomicBool::new(false),
            active: AtomicPtr::new(ring),
            attempts: CacheLine(AtomicUsize::new(0)),
            steals: AtomicUsize::new(0),
            empty_steals: AtomicUsize::new(0),
            aborted_steals: AtomicUsize::new(0),
            rings: UnsafeCell::new(vec![ring]),
        }
    }

    fn grow(&self, bottom: usize, need: usize) {
        // SAFETY: `grow` вызывается только из owner-методов (`push`/`push_pair`),
        // которые по контракту не имеют конкурентного доступа к `rings`.
        let rings = unsafe { &mut *self.rings.get() };
        // SAFETY: `rings` инициализируется одним валидным `Box::into_raw(Ring)` и не пустеет до `Drop`.
        let old_ring = unsafe { &**rings.last().expect("deque always has at least one ring") };
        let old_cap = old_ring.mask + 1;

        self.growing.store(true, Ordering::SeqCst);
        while self.readers.load(Ordering::SeqCst) != 0 {
            thread::yield_now();
        }
        let top = self.top.load(Ordering::SeqCst);
        let size = bottom.wrapping_sub(top);
        if size <= old_cap && old_cap - size >= need {
            self.growing.store(false, Ordering::Release);
            return;
        }

        let new_cap = (size + need).max(old_cap * 2).next_power_of_two();
        let new_ring = Box::new(Ring::new(new_cap));
        let mut i = top;
        while i != bottom {
            let v = old_ring.slots[i & old_ring.mask].load(Ordering::Relaxed);
            new_ring.slots[i & new_ring.mask].store(v, Ordering::Relaxed);
            i = i.wrapping_add(1);
        }
        let ptr = Box::into_raw(new_ring);
        rings.push(ptr);
        self.active.store(ptr, Ordering::Release);
        self.growing.store(false, Ordering::Release);
    }

    fn ensure_ring(&self, bottom: usize, top: usize, need: usize) -> &Ring {
        // SAFETY: `active` указывает на валидный `Ring`, удерживаемый в `self.rings` до `Drop`.
        let ring = unsafe { &*self.active.load(Ordering::Relaxed) };
        if bottom.wrapping_sub(top) + need > ring.mask + 1 {
            self.grow(bottom, need);
            // SAFETY: после `grow` `active` указывает на новый `Ring`, сохранённый в `self.rings`.
            return unsafe { &*self.active.load(Ordering::Relaxed) };
        }
        ring
    }

    /// # Safety
    /// Вызывать только из потока-владельца дека.
    pub unsafe fn push(&self, value: u64) {
        let b = self.bottom.load(Ordering::Relaxed);
        let t = self.top.load(Ordering::Acquire);
        let ring = self.ensure_ring(b, t, 1);
        ring.slots[b & ring.mask].store(value, Ordering::Relaxed);
        self.bottom.store(b.wrapping_add(1), Ordering::Release);
    }

    /// # Safety
    /// Вызывать только из потока-владельца дека.
    pub unsafe fn push_pair(&self, first: u64, second: u64) {
        let b = self.bottom.load(Ordering::Relaxed);
        let t = self.top.load(Ordering::Acquire);
        let ring = self.ensure_ring(b, t, 2);
        ring.slots[b & ring.mask].store(first, Ordering::Relaxed);
        ring.slots[b.wrapping_add(1) & ring.mask].store(second, Ordering::Relaxed);
        self.bottom.store(b.wrapping_add(2), Ordering::Release);
    }

    /// # Safety
    /// Вызывать только из потока-владельца дека.
    pub unsafe fn pop(&self) -> Option<u64> {
        let old_b = self.bottom.load(Ordering::Relaxed);
        if old_b == 0 {
            return None;
        }
        let b = old_b.wrapping_sub(1);
        self.bottom.store(b, Ordering::Relaxed);
        fence(Ordering::SeqCst);
        let t = self.top.load(Ordering::Relaxed);
        if (b.wrapping_sub(t) as isize) < 0 {
            self.bottom.store(old_b, Ordering::Relaxed);
            return None;
        }
        // SAFETY: `active` валиден на время жизни `self`, старые кольца не освобождаются до `Drop`.
        let ring = unsafe { &*self.active.load(Ordering::Relaxed) };
        let val = ring.slots[b & ring.mask].load(Ordering::Relaxed);
        if t != b {
            return Some(val);
        }
        let won = self
            .top
            .compare_exchange(t, t.wrapping_add(1), Ordering::SeqCst, Ordering::SeqCst)
            .is_ok();
        self.bottom.store(old_b, Ordering::Relaxed);
        won.then_some(val)
    }

    pub fn steal(&self) -> StealResult {
        self.attempts.fetch_add(1, Ordering::Relaxed);
        if self.growing.load(Ordering::SeqCst) {
            return self.abort();
        }
        self.readers.fetch_add(1, Ordering::SeqCst);
        struct Guard<'a>(&'a AtomicUsize);
        impl Drop for Guard<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::SeqCst);
            }
        }
        let _guard = Guard(&self.readers.0);

        if self.growing.load(Ordering::SeqCst) {
            return self.abort();
        }

        // SAFETY: `active` опубликован с `Release` после инициализации слотов и живёт до `Drop`.
        let ring = unsafe { &*self.active.load(Ordering::Acquire) };
        let t = self.top.load(Ordering::Acquire);
        fence(Ordering::SeqCst);
        let b = self.bottom.load(Ordering::Acquire);
        if (b.wrapping_sub(t) as isize) <= 0 {
            self.empty_steals.fetch_add(1, Ordering::Relaxed);
            return StealResult {
                status: StealStatus::Empty,
                value: None,
            };
        }

        let val = ring.slots[t & ring.mask].load(Ordering::Acquire);
        if self
            .top
            .compare_exchange(t, t.wrapping_add(1), Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            return self.abort();
        }
        self.steals.fetch_add(1, Ordering::Relaxed);
        StealResult {
            status: StealStatus::Success,
            value: Some(val),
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
        let t = self.top.load(Ordering::Acquire);
        let b = self.bottom.load(Ordering::Acquire);
        (b.wrapping_sub(t) as isize) <= 0
    }

    pub fn capacity(&self) -> usize {
        // SAFETY: `active` всегда указывает на инициализированный `Ring` в `self.rings`.
        unsafe { (&*self.active.load(Ordering::Acquire)).mask + 1 }
    }

    /// # Safety
    /// Вызывать без конкурентного `grow`.
    pub unsafe fn growth_count(&self) -> usize {
        // SAFETY: вызывающий гарантирует отсутствие конкурентного `grow`.
        unsafe { (*self.rings.get()).len() - 1 }
    }

    /// # Safety
    /// Вызывать без конкурентного `grow`.
    pub unsafe fn retained_buffers(&self) -> usize {
        // SAFETY: вызывающий гарантирует отсутствие конкурентного `grow`.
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
            // SAFETY: при `Drop` у нас эксклюзивное владение деком, и каждый `ptr`
            // был создан один раз через `Box::into_raw`.
            unsafe { drop(Box::from_raw(ptr)) };
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn abort_is_distinct_from_empty() {
        let q = WorkStealingDeque::new(16);
        assert_eq!(q.steal().status, StealStatus::Empty);
        // SAFETY: один поток-владелец в тесте.
        unsafe { q.push(7) };
        q.growing.store(true, Ordering::SeqCst);
        assert_eq!(q.steal(), StealResult { status: StealStatus::Abort, value: None });
        q.growing.store(false, Ordering::Release);
        // SAFETY: один поток-владелец в тесте.
        assert_eq!(unsafe { q.pop() }, Some(7));
        assert_eq!(q.steal().status, StealStatus::Empty);
    }

    #[test]
    fn growth_retains_all_distinct_buffers() {
        let q = WorkStealingDeque::new(16);
        // SAFETY: однопоточный тест, владелец один и конкурентного `grow` нет.
        unsafe {
            for v in 1..=10_000 {
                q.push(v);
            }
            let addrs: HashSet<_> = (*q.rings.get()).iter().map(|p| *p as usize).collect();
            assert_eq!(addrs.len(), q.retained_buffers());
            assert_eq!(q.retained_buffers(), q.growth_count() + 1);
        }
        assert!(q.capacity() >= 16_384);
    }
}
