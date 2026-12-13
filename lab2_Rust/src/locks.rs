use std::cell::UnsafeCell;
use std::hint::spin_loop;
use std::ops::{Deref, DerefMut};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering, fence};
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

    pub fn try_lock(&self) -> bool {
        !self.locked.swap(true, Ordering::Acquire)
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

// SAFETY: все обращения к UnsafeCell<Vec<...>> сериализованы через `guard`.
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
        // SAFETY: `self.guard` захвачен на всё время выполнения `f` и снимется в Drop.
        f(unsafe { &mut *self.waiters.get() })
    }

    fn push_current(&self) -> (usize, u64) {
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

    fn remove(&self, slot: usize, id: u64) {
        self.with_waiters(|waiters| {
            if let Some(entry) = waiters.get_mut(slot)
                && entry.as_ref().is_some_and(|(owner, _)| *owner == id)
            {
                *entry = None;
            }
        });
    }

    pub fn has_waiters(&self) -> bool {
        self.with_waiters(|waiters| waiters.iter().any(Option::is_some))
    }

    fn wake_one(&self) {
        if let Some((_, t)) = self.with_waiters(|w| w.iter_mut().find_map(Option::take)) {
            t.unpark();
        }
    }

    fn wake_all(&self) {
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
            // swap(2) перед park сохраняет признак наличия спящих.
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

pub struct MutexGuard<'a>(&'a Mutex);

impl<'a> MutexGuard<'a> {
    pub fn new(mutex: &'a Mutex) -> Self {
        mutex.lock();
        Self(mutex)
    }
}

impl Drop for MutexGuard<'_> {
    fn drop(&mut self) {
        self.0.unlock();
    }
}

const WRITER_BIT: u32 = 0x8000_0000;
const READER_MASK: u32 = 0x7FFF_FFFF;

pub struct RWLock {
    state: AtomicU32,
    pending_writers: AtomicU32,
    queue: ParkQueue,
}

impl RWLock {
    pub const fn new() -> Self {
        Self {
            state: AtomicU32::new(0),
            pending_writers: AtomicU32::new(0),
            queue: ParkQueue::new(),
        }
    }

    fn park_until(&self, mut try_acquire: impl FnMut() -> bool) {
        loop {
            let (slot, id) = self.queue.push_current();
            fence(Ordering::SeqCst);
            if try_acquire() {
                self.queue.remove(slot, id);
                return;
            }
            thread::park();
            self.queue.remove(slot, id);
        }
    }

    pub fn try_read(&self) -> bool {
        if self.pending_writers.load(Ordering::SeqCst) != 0 {
            return false;
        }
        let mut current = self.state.load(Ordering::SeqCst);
        loop {
            if current & WRITER_BIT != 0 || current & READER_MASK == READER_MASK {
                return false;
            }
            match self.state.compare_exchange_weak(
                current,
                current + 1,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => {
                    if self.pending_writers.load(Ordering::SeqCst) == 0 {
                        return true;
                    }
                    self.read_unlock();
                    return false;
                }
                Err(actual) => current = actual,
            }
        }
    }

    pub fn read(&self) {
        loop {
            for _ in 0..SPIN_BEFORE_PARK {
                if self.try_read() {
                    return;
                }
                if self.state.load(Ordering::Relaxed) & WRITER_BIT != 0 {
                    break;
                }
                spin_loop();
            }
            let (slot, id) = self.queue.push_current();
            fence(Ordering::SeqCst);
            if self.try_read() {
                self.queue.remove(slot, id);
                return;
            }
            thread::park();
            self.queue.remove(slot, id);
        }
    }

    pub fn read_unlock(&self) {
        let prev = self.state.fetch_sub(1, Ordering::SeqCst);
        if prev & READER_MASK == 1 && self.pending_writers.load(Ordering::SeqCst) != 0 {
            fence(Ordering::SeqCst);
            self.queue.wake_all();
        }
    }

    pub fn try_write(&self) -> bool {
        self.state
            .compare_exchange(0, WRITER_BIT, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
    }

    pub fn write(&self) {
        self.pending_writers.fetch_add(1, Ordering::SeqCst);
        if !self.try_write() {
            self.park_until(|| self.try_write());
        }
        self.pending_writers.fetch_sub(1, Ordering::SeqCst);
    }

    pub fn write_unlock(&self) {
        self.state.store(0, Ordering::SeqCst);
        fence(Ordering::SeqCst);
        self.queue.wake_all();
    }

    pub fn raw_state(&self) -> u32 {
        self.state.load(Ordering::Relaxed)
    }
}

impl Default for RWLock {
    fn default() -> Self {
        Self::new()
    }
}

pub struct ReadGuard<'a>(&'a RWLock);

impl<'a> ReadGuard<'a> {
    pub fn new(lock: &'a RWLock) -> Self {
        lock.read();
        Self(lock)
    }
}

impl Drop for ReadGuard<'_> {
    fn drop(&mut self) {
        self.0.read_unlock();
    }
}

pub struct WriteGuard<'a>(&'a RWLock);

impl<'a> WriteGuard<'a> {
    pub fn new(lock: &'a RWLock) -> Self {
        lock.write();
        Self(lock)
    }
}

impl Drop for WriteGuard<'_> {
    fn drop(&mut self) {
        self.0.write_unlock();
    }
}

/// ```compile_fail
/// let locked = pp_lab::Locked::new(0u32);
/// let _ = locked.data;
/// ```
///
/// ```compile_fail
/// use std::cell::Cell;
/// fn assert_sync<T: Sync>() {}
/// assert_sync::<pp_lab::Locked<Cell<u32>>>();
/// ```
///
/// ```compile_fail
/// use std::rc::Rc;
/// fn assert_send<T: Send>() {}
/// assert_send::<pp_lab::Locked<Rc<u32>>>();
/// ```
pub struct Locked<T: ?Sized> {
    lock: RWLock,
    data: UnsafeCell<T>,
}

// SAFETY: доступ к `data` регулируется `RWLock`: чтение разделяется между потоками (`T: Sync`),
// запись эксклюзивна (`T: Send`).
unsafe impl<T: ?Sized + Send + Sync> Sync for Locked<T> {}
// SAFETY: владение `Locked<T>` можно переносить между потоками, если `T: Send`.
unsafe impl<T: ?Sized + Send> Send for Locked<T> {}

impl<T> Locked<T> {
    pub fn new(value: T) -> Self {
        Self {
            lock: RWLock::new(),
            data: UnsafeCell::new(value),
        }
    }
}

impl<T: ?Sized> Locked<T> {
    /// ```compile_fail
    /// fn escaped<'a>(locked: &'a pp_lab::Locked<u32>) -> &'a u32 {
    ///     let guard = locked.read();
    ///     &*guard
    /// }
    /// ```
    pub fn read(&self) -> LockedReadGuard<'_, T> {
        LockedReadGuard {
            lock: self,
            _guard: ReadGuard::new(&self.lock),
        }
    }

    /// ```compile_fail
    /// fn escaped<'a>(locked: &'a pp_lab::Locked<u32>) -> &'a mut u32 {
    ///     let mut guard = locked.write();
    ///     &mut *guard
    /// }
    /// ```
    pub fn write(&self) -> LockedWriteGuard<'_, T> {
        LockedWriteGuard {
            lock: self,
            _guard: WriteGuard::new(&self.lock),
        }
    }
}

pub struct LockedReadGuard<'a, T: ?Sized> {
    lock: &'a Locked<T>,
    _guard: ReadGuard<'a>,
}

impl<T: ?Sized> Deref for LockedReadGuard<'_, T> {
    type Target = T;
    fn deref(&self) -> &Self::Target {
        // SAFETY: активный `ReadGuard` гарантирует отсутствие конкурентных писателей.
        unsafe { &*self.lock.data.get() }
    }
}

pub struct LockedWriteGuard<'a, T: ?Sized> {
    lock: &'a Locked<T>,
    _guard: WriteGuard<'a>,
}

impl<T: ?Sized> Deref for LockedWriteGuard<'_, T> {
    type Target = T;
    fn deref(&self) -> &Self::Target {
        // SAFETY: активный `WriteGuard` гарантирует эксклюзивный доступ к `data`.
        unsafe { &*self.lock.data.get() }
    }
}

impl<T: ?Sized> DerefMut for LockedWriteGuard<'_, T> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        // SAFETY: активный `WriteGuard` гарантирует эксклюзивный изменяемый доступ к `data`.
        unsafe { &mut *self.lock.data.get() }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;
    use std::time::{Duration, Instant};

    const WAITERS: usize = 96;
    const TIMEOUT: Duration = Duration::from_secs(10);

    fn waiting_count(queue: &ParkQueue) -> usize {
        queue.with_waiters(|waiters| waiters.iter().flatten().count())
    }

    fn wait_until(mut condition: impl FnMut() -> bool) -> bool {
        let deadline = Instant::now() + TIMEOUT;
        while !condition() {
            if Instant::now() >= deadline {
                return false;
            }
            thread::yield_now();
        }
        true
    }

    #[test]
    fn mutex_wakes_more_than_64_waiters() {
        let mutex = Arc::new(Mutex::new());
        let active = Arc::new(AtomicU32::new(0));
        let max_active = Arc::new(AtomicU32::new(0));
        let total = Arc::new(AtomicU64::new(0));
        let completed = Arc::new(AtomicUsize::new(0));

        mutex.lock();
        let handles: Vec<_> = (0..WAITERS)
            .map(|_| {
                let (m, a, ma, tot, done) = (
                    Arc::clone(&mutex),
                    Arc::clone(&active),
                    Arc::clone(&max_active),
                    Arc::clone(&total),
                    Arc::clone(&completed),
                );
                thread::spawn(move || {
                    for _ in 0..8 {
                        m.lock();
                        let cur = a.fetch_add(1, Ordering::Relaxed) + 1;
                        ma.fetch_max(cur, Ordering::Relaxed);
                        tot.fetch_add(1, Ordering::Relaxed);
                        a.fetch_sub(1, Ordering::Relaxed);
                        m.unlock();
                    }
                    done.fetch_add(1, Ordering::Release);
                })
            })
            .collect();

        assert!(wait_until(|| waiting_count(&mutex.queue) == WAITERS));
        mutex.unlock();
        assert!(wait_until(|| completed.load(Ordering::Acquire) == WAITERS));
        for h in handles {
            h.join().unwrap();
        }
        assert_eq!(total.load(Ordering::Relaxed), (WAITERS * 8) as u64);
        assert_eq!(max_active.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn rwlock_wakes_more_than_64_waiters() {
        let lock = Arc::new(RWLock::new());
        let total = Arc::new(AtomicU64::new(0));
        let completed = Arc::new(AtomicUsize::new(0));

        lock.write();
        let handles: Vec<_> = (0..WAITERS)
            .map(|_| {
                let (l, tot, done) = (Arc::clone(&lock), Arc::clone(&total), Arc::clone(&completed));
                thread::spawn(move || {
                    l.read();
                    tot.fetch_add(1, Ordering::Relaxed);
                    for _ in 0..64 {
                        spin_loop();
                    }
                    l.read_unlock();
                    done.fetch_add(1, Ordering::Release);
                })
            })
            .collect();

        assert!(wait_until(|| waiting_count(&lock.queue) == WAITERS));
        lock.write_unlock();
        assert!(wait_until(|| completed.load(Ordering::Acquire) == WAITERS));
        for h in handles {
            h.join().unwrap();
        }
        assert_eq!(total.load(Ordering::Relaxed), WAITERS as u64);
        assert_eq!(lock.raw_state(), 0);
    }
}
