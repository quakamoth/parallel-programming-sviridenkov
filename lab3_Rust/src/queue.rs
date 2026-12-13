use std::cell::UnsafeCell;

use crate::locks::{Mutex, MutexGuard};
use crate::sync::CondVar;

struct Inner<T> {
    buffer: Vec<Option<T>>,
    head: usize,
    tail: usize,
    size: usize,
    closed: bool,
}

pub struct BoundedQueue<T> {
    capacity: usize,
    mutex: Mutex,
    not_empty: CondVar,
    not_full: CondVar,
    inner: UnsafeCell<Inner<T>>,
}

// SAFETY: все обращения к `inner` сериализованы через `self.mutex`, а элементы `T: Send`.
unsafe impl<T: Send> Sync for BoundedQueue<T> {}
// SAFETY: владение очередью можно переносить между потоками при `T: Send`.
unsafe impl<T: Send> Send for BoundedQueue<T> {}

impl<T> BoundedQueue<T> {
    pub fn new(requested: usize) -> Self {
        let capacity = requested.max(1);
        let mut buffer = Vec::with_capacity(capacity);
        for _ in 0..capacity {
            buffer.push(None);
        }

        Self {
            capacity,
            mutex: Mutex::new(),
            not_empty: CondVar::new(),
            not_full: CondVar::new(),
            inner: UnsafeCell::new(Inner {
                buffer,
                head: 0,
                tail: 0,
                size: 0,
                closed: false,
            }),
        }
    }

    pub fn capacity(&self) -> usize {
        self.capacity
    }

    pub fn push(&self, value: T) -> bool {
        let mut guard = MutexGuard::new(&self.mutex);

        loop {
            // SAFETY: `guard` удерживает `self.mutex`; ссылка не пересекает `not_full.wait`.
            let inner = unsafe { &*self.inner.get() };
            if inner.closed {
                return false;
            }
            if inner.size < self.capacity {
                break;
            }
            self.not_full.wait(&mut guard);
        }

        // SAFETY: `guard` удерживает `self.mutex` эксклюзивно до `drop(guard)`.
        let inner = unsafe { &mut *self.inner.get() };
        inner.buffer[inner.tail] = Some(value);
        inner.tail = (inner.tail + 1) % self.capacity;
        inner.size += 1;

        drop(guard);
        self.not_empty.notify_one();
        true
    }

    pub fn pop(&self) -> Option<T> {
        let mut guard = MutexGuard::new(&self.mutex);

        loop {
            // SAFETY: `guard` удерживает `self.mutex`; ссылка не пересекает `not_empty.wait`.
            let inner = unsafe { &*self.inner.get() };
            if inner.size > 0 {
                break;
            }
            if inner.closed {
                return None;
            }
            self.not_empty.wait(&mut guard);
        }

        // SAFETY: `guard` удерживает `self.mutex` эксклюзивно до `drop(guard)`.
        let inner = unsafe { &mut *self.inner.get() };
        let value = inner.buffer[inner.head].take();
        inner.head = (inner.head + 1) % self.capacity;
        inner.size -= 1;

        drop(guard);
        self.not_full.notify_one();
        value
    }

    pub fn close(&self) {
        {
            let guard = MutexGuard::new(&self.mutex);
            // SAFETY: `guard` держит `self.mutex` эксклюзивно на время записи `closed`.
            let inner = unsafe { &mut *self.inner.get() };
            inner.closed = true;
            drop(guard);
        }
        self.not_empty.notify_all();
        self.not_full.notify_all();
    }

    pub fn notify_spuriously(&self) {
        self.not_empty.notify_all();
        self.not_full.notify_all();
    }

    pub fn notifications(&self) -> u64 {
        self.not_empty.notifications() + self.not_full.notifications()
    }

    pub fn size(&self) -> usize {
        let _guard = MutexGuard::new(&self.mutex);
        // SAFETY: `_guard` держит `self.mutex` на время чтения `size`.
        unsafe { (&*self.inner.get()).size }
    }
}
