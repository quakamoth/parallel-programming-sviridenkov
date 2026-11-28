use std::cell::UnsafeCell;
use std::hint::spin_loop;
use std::ops::{Deref, DerefMut};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering, fence};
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

    fn push_current(&self) -> (usize, u64) {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);

        self.guard.lock();
        let waiters = unsafe { &mut *self.waiters.get() };
        let slot = match waiters.iter().position(Option::is_none) {
            Some(slot) => {
                waiters[slot] = Some((id, thread::current()));
                slot
            }
            None => {
                let slot = waiters.len();
                waiters.push(Some((id, thread::current())));
                slot
            }
        };
        self.guard.unlock();
        (slot, id)
    }

    fn remove(&self, slot: usize, id: u64) {
        self.guard.lock();
        let waiters = unsafe { &mut *self.waiters.get() };
        if let Some(entry) = waiters.get_mut(slot) {
            if entry.as_ref().is_some_and(|(owner, _)| *owner == id) {
                *entry = None;
            }
        }
        self.guard.unlock();
    }

    pub fn has_waiters(&self) -> bool {
        self.guard.lock();
        let present = unsafe { (&*self.waiters.get()).iter().any(Option::is_some) };
        self.guard.unlock();
        present
    }

    fn wake_one(&self) {
        self.guard.lock();
        let waiters = unsafe { &mut *self.waiters.get() };
        let target = waiters.iter_mut().find_map(Option::take);
        self.guard.unlock();
        if let Some((_, thread)) = target {
            thread.unpark();
        }
    }

    fn wake_all(&self) {
        self.guard.lock();
        let waiters = unsafe { &mut *self.waiters.get() };
        let targets = std::mem::take(waiters);
        self.guard.unlock();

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

    pub fn try_read(&self) -> bool {
        if self.pending_writers.load(Ordering::SeqCst) != 0 {
            return false;
        }
        let mut current = self.state.load(Ordering::SeqCst);
        loop {
            if current & WRITER_BIT != 0 {
                return false;
            }
            if current & READER_MASK == READER_MASK {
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
        let mut spins = 0usize;
        loop {
            if self.try_read() {
                return;
            }
            if spins < SPIN_BEFORE_PARK && self.state.load(Ordering::Relaxed) & WRITER_BIT == 0 {
                spins += 1;
                spin_loop();
                continue;
            }

            let (slot, id) = self.queue.push_current();
            fence(Ordering::SeqCst);
            if self.try_read() {
                self.queue.remove(slot, id);
                return;
            }
            thread::park();
            self.queue.remove(slot, id);
            spins = 0;
        }
    }

    pub fn read_unlock(&self) {
        let previous = self.state.fetch_sub(1, Ordering::SeqCst);
        if previous & READER_MASK == 1 && self.pending_writers.load(Ordering::SeqCst) != 0 {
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
        loop {
            if self.try_write() {
                break;
            }
            let (slot, id) = self.queue.push_current();
            fence(Ordering::SeqCst);
            if self.try_write() {
                self.queue.remove(slot, id);
                break;
            }
            thread::park();
            self.queue.remove(slot, id);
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
/// let locked = pp_lab::Locked::new(0u32);
/// let _ = locked.lock;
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

unsafe impl<T: ?Sized + Send + Sync> Sync for Locked<T> {}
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
        let guard = ReadGuard::new(&self.lock);
        LockedReadGuard {
            lock: self,
            _guard: guard,
        }
    }

    /// ```compile_fail
    /// fn escaped<'a>(locked: &'a pp_lab::Locked<u32>) -> &'a mut u32 {
    ///     let mut guard = locked.write();
    ///     &mut *guard
    /// }
    /// ```
    pub fn write(&self) -> LockedWriteGuard<'_, T> {
        let guard = WriteGuard::new(&self.lock);
        LockedWriteGuard {
            lock: self,
            _guard: guard,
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
        unsafe { &*self.lock.data.get() }
    }
}

impl<T: ?Sized> DerefMut for LockedWriteGuard<'_, T> {
    fn deref_mut(&mut self) -> &mut Self::Target {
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
    const ROUNDS: usize = 8;
    const TIMEOUT: Duration = Duration::from_secs(10);

    fn waiting_count(queue: &ParkQueue) -> usize {
        queue.guard.lock();
        let count = unsafe { &*queue.waiters.get() }.iter().flatten().count();
        queue.guard.unlock();
        count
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
        let mut handles = Vec::with_capacity(WAITERS);

        mutex.lock();
        for _ in 0..WAITERS {
            let mutex = Arc::clone(&mutex);
            let active = Arc::clone(&active);
            let max_active = Arc::clone(&max_active);
            let total = Arc::clone(&total);
            let completed = Arc::clone(&completed);
            handles.push(thread::spawn(move || {
                for _ in 0..ROUNDS {
                    mutex.lock();
                    let inside = active.fetch_add(1, Ordering::Relaxed) + 1;
                    max_active.fetch_max(inside, Ordering::Relaxed);
                    total.fetch_add(1, Ordering::Relaxed);
                    active.fetch_sub(1, Ordering::Relaxed);
                    mutex.unlock();
                }
                completed.fetch_add(1, Ordering::Release);
            }));
        }

        let all_queued = wait_until(|| waiting_count(&mutex.queue) == WAITERS);
        mutex.unlock();
        assert!(all_queued, "не все ожидающие попали в растущую очередь");

        assert!(
            wait_until(|| completed.load(Ordering::Acquire) == WAITERS),
            "WakeOne потерял часть ожидающих"
        );
        for handle in handles {
            handle.join().expect("рабочий поток завершился с паникой");
        }
        assert_eq!(total.load(Ordering::Relaxed), (WAITERS * ROUNDS) as u64);
        assert_eq!(max_active.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn rwlock_wakes_more_than_64_waiters() {
        let lock = Arc::new(RWLock::new());
        let total = Arc::new(AtomicU64::new(0));
        let completed = Arc::new(AtomicUsize::new(0));
        let mut handles = Vec::with_capacity(WAITERS);

        lock.write();
        for _ in 0..WAITERS {
            let lock = Arc::clone(&lock);
            let total = Arc::clone(&total);
            let completed = Arc::clone(&completed);
            handles.push(thread::spawn(move || {
                lock.read();
                total.fetch_add(1, Ordering::Relaxed);
                for _ in 0..64 {
                    spin_loop();
                }
                lock.read_unlock();
                completed.fetch_add(1, Ordering::Release);
            }));
        }

        let all_queued = wait_until(|| waiting_count(&lock.queue) == WAITERS);
        lock.write_unlock();
        assert!(all_queued, "не все читатели попали в растущую очередь");

        assert!(
            wait_until(|| completed.load(Ordering::Acquire) == WAITERS),
            "WakeAll потерял часть ожидающих"
        );
        for handle in handles {
            handle.join().expect("рабочий поток завершился с паникой");
        }
        assert_eq!(total.load(Ordering::Relaxed), WAITERS as u64);
        assert_eq!(lock.raw_state(), 0);
    }
}
