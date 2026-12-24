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
    growing: CacheLine<AtomicBool>,
    active: CacheLine<AtomicPtr<Ring>>,
    attempts: CacheLine<AtomicUsize>,
    steals: CacheLine<AtomicUsize>,
    aborted_steals: CacheLine<AtomicUsize>,
    // Удерживаем старые буферы, чтобы воры при steal() не читали освобождённую память.
    rings: CacheLine<UnsafeCell<Vec<*mut Ring>>>,
}

// SAFETY: все разделяемые поля атомарны, а `rings` мутируется только владельцем
// (по контракту unsafe-методов push/push_pair/pop) или при эксклюзивном `&mut self` в Drop.
unsafe impl Send for WorkStealingDeque {}
// SAFETY: конкурентный доступ из других потоков ограничен `steal`/`empty`/`capacity`,
// которые читают только атомики и неизменяемые старые буферы `Ring`.
unsafe impl Sync for WorkStealingDeque {}

impl WorkStealingDeque {
    pub fn new(initial_capacity: usize) -> Self {
        assert!(initial_capacity > 0, "ёмкость дека должна быть больше нуля");
        let cap = initial_capacity
            .checked_next_power_of_two()
            .expect("переполнение ёмкости дека");
        let ring = Box::into_raw(Box::new(Ring::new(cap)));
        Self {
            top: CacheLine(AtomicUsize::new(0)),
            bottom: CacheLine(AtomicUsize::new(0)),
            readers: CacheLine(AtomicUsize::new(0)),
            growing: CacheLine(AtomicBool::new(false)),
            active: CacheLine(AtomicPtr::new(ring)),
            attempts: CacheLine(AtomicUsize::new(0)),
            steals: CacheLine(AtomicUsize::new(0)),
            aborted_steals: CacheLine(AtomicUsize::new(0)),
            rings: CacheLine(UnsafeCell::new(vec![ring])),
        }
    }

    fn grow(&self, bottom: usize, need: usize) {
        // SAFETY: `grow` вызывается только из owner-методов (`push`/`push_pair`),
        // которые по контракту не имеют конкурентного доступа к `rings`.
        let rings = unsafe { &mut *self.rings.0.get() };
        // SAFETY: `rings` инициализируется одним валидным `Box::into_raw(Ring)` и не пустеет до `Drop`.
        let old_ring = unsafe { &**rings.last().expect("в деке всегда есть хотя бы одно кольцо") };
        let old_cap = old_ring.mask + 1;

        self.growing.0.store(true, Ordering::SeqCst);
        while self.readers.0.load(Ordering::SeqCst) != 0 {
            thread::yield_now();
        }
        let top = self.top.0.load(Ordering::SeqCst);
        let size = bottom.wrapping_sub(top);
        if size <= old_cap && old_cap - size >= need {
            self.growing.0.store(false, Ordering::Release);
            return;
        }

        let needed_cap = size.checked_add(need).expect("переполнение ёмкости дека");
        let new_cap = needed_cap
            .max(old_cap.saturating_mul(2))
            .checked_next_power_of_two()
            .expect("переполнение ёмкости дека");
        let new_ring = Box::new(Ring::new(new_cap));
        let mut i = top;
        while i != bottom {
            let v = old_ring.slots[i & old_ring.mask].load(Ordering::Relaxed);
            new_ring.slots[i & new_ring.mask].store(v, Ordering::Relaxed);
            i = i.wrapping_add(1);
        }
        let ptr = Box::into_raw(new_ring);
        rings.push(ptr);
        self.active.0.store(ptr, Ordering::Release);
        self.growing.0.store(false, Ordering::Release);
    }

    fn ensure_ring(&self, bottom: usize, top: usize, need: usize) -> &Ring {
        // SAFETY: `active` указывает на валидный `Ring`, удерживаемый в `self.rings` до `Drop`.
        let ring = unsafe { &*self.active.0.load(Ordering::Relaxed) };
        let size = bottom.wrapping_sub(top);
        let cap = ring.mask + 1;
        if size > cap || cap - size < need {
            self.grow(bottom, need);
            // SAFETY: после `grow` `active` указывает на новый `Ring`, сохранённый в `self.rings`.
            return unsafe { &*self.active.0.load(Ordering::Relaxed) };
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
        let ring = unsafe { &*self.active.0.load(Ordering::Relaxed) };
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
        self.attempts.0.fetch_add(1, Ordering::Relaxed);
        if self.growing.0.load(Ordering::SeqCst) {
            return self.abort();
        }
        self.readers.0.fetch_add(1, Ordering::SeqCst);
        struct Guard<'a>(&'a AtomicUsize);
        impl Drop for Guard<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::SeqCst);
            }
        }
        let _guard = Guard(&self.readers.0);

        if self.growing.0.load(Ordering::SeqCst) {
            return self.abort();
        }

        // SAFETY: `active` опубликован с `Release` после инициализации слотов и живёт до `Drop`.
        let ring = unsafe { &*self.active.0.load(Ordering::Acquire) };
        let t = self.top.0.load(Ordering::Acquire);
        fence(Ordering::SeqCst);
        let b = self.bottom.0.load(Ordering::Acquire);
        if (b.wrapping_sub(t) as isize) <= 0 {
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
        self.steals.0.fetch_add(1, Ordering::Relaxed);
        StealResult {
            status: StealStatus::Success,
            value: Some(val),
        }
    }

    fn abort(&self) -> StealResult {
        self.aborted_steals.0.fetch_add(1, Ordering::Relaxed);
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
        unsafe { (&*self.active.0.load(Ordering::Acquire)).mask + 1 }
    }

    /// # Safety
    /// Вызывать без конкурентного `grow`.
    pub unsafe fn growth_count(&self) -> usize {
        // SAFETY: `rings` меняется только в owner-методе `grow` или при эксклюзивном `&mut self` в `Drop`;
        // при отсутствии конкурентного `grow` чтение `len()` не создаёт гонки данных.
        unsafe { (*self.rings.0.get()).len() - 1 }
    }

    /// # Safety
    /// Вызывать без конкурентного `grow`.
    pub unsafe fn retained_buffers(&self) -> usize {
        // SAFETY: `rings` меняется только в owner-методе `grow` или при эксклюзивном `&mut self` в `Drop`;
        // при отсутствии конкурентного `grow` чтение `len()` не создаёт гонки данных.
        unsafe { (*self.rings.0.get()).len() }
    }

    pub fn successful_steals(&self) -> usize {
        self.steals.0.load(Ordering::Relaxed)
    }

    pub fn aborted_steals(&self) -> usize {
        self.aborted_steals.0.load(Ordering::Relaxed)
    }

    pub fn steal_attempts(&self) -> usize {
        self.attempts.0.load(Ordering::Relaxed)
    }
}

impl Drop for WorkStealingDeque {
    fn drop(&mut self) {
        for ptr in self.rings.0.get_mut().drain(..) {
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
