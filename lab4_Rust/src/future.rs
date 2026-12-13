use std::cell::UnsafeCell;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{self, Thread};

use crate::waits::SpinLock;

struct Inner<T> {
    guard: SpinLock,
    value: UnsafeCell<Option<T>>,
    waker: UnsafeCell<Option<Thread>>,
    done: AtomicBool,
    abandoned: AtomicBool,
}

// SAFETY: доступ к `value` и `waker` всегда защищён спинлоком `guard`; `T: Send`.
unsafe impl<T: Send> Sync for Inner<T> {}
// SAFETY: `Inner<T>` можно безопасно передавать между потоками при `T: Send`.
unsafe impl<T: Send> Send for Inner<T> {}

impl<T> Inner<T> {
    fn fulfil(&self, value: T) {
        {
            self.guard.lock();
            // SAFETY: `self.guard` захвачен эксклюзивно на время записи `value`.
            unsafe { *self.value.get() = Some(value) };
            self.guard.unlock();
        }

        self.done.store(true, Ordering::Release);
        self.wake();
    }

    fn abandon(&self) {
        self.abandoned.store(true, Ordering::Release);
        self.done.store(true, Ordering::Release);
        self.wake();
    }

    fn wake(&self) {
        let waker = {
            self.guard.lock();
            // SAFETY: `self.guard` захвачен эксклюзивно на время извлечения `waker`.
            let waker = unsafe { (*self.waker.get()).take() };
            self.guard.unlock();
            waker
        };

        if let Some(thread) = waker {
            thread.unpark();
        }
    }

    fn register_waker(&self, thread: &Thread) {
        self.guard.lock();
        if !self.done.load(Ordering::Acquire) {
            // SAFETY: `self.guard` захвачен эксклюзивно на время сохранения `waker`.
            unsafe { *self.waker.get() = Some(thread.clone()) };
        }
        self.guard.unlock();
    }

    fn take_value(&self) -> Option<T> {
        self.guard.lock();
        // SAFETY: `self.guard` захвачен эксклюзивно на время извлечения `value`.
        let value = unsafe { (*self.value.get()).take() };
        self.guard.unlock();
        value
    }
}

pub struct Promise<T> {
    inner: Arc<Inner<T>>,
    fulfilled: bool,
}

pub struct Future<T> {
    inner: Arc<Inner<T>>,
}

impl<T> Promise<T> {
    pub fn pair() -> (Self, Future<T>) {
        let inner = Arc::new(Inner {
            guard: SpinLock::new(),
            value: UnsafeCell::new(None),
            waker: UnsafeCell::new(None),
            done: AtomicBool::new(false),
            abandoned: AtomicBool::new(false),
        });

        (
            Self {
                inner: Arc::clone(&inner),
                fulfilled: false,
            },
            Future { inner },
        )
    }

    pub fn fulfil(mut self, value: T) {
        self.fulfilled = true;
        self.inner.fulfil(value);
    }
}

impl<T> Drop for Promise<T> {
    fn drop(&mut self) {
        if !self.fulfilled {
            self.inner.abandon();
        }
    }
}

impl<T> Future<T> {
    pub fn get(self) -> Option<T> {
        let current = thread::current();
        self.inner.register_waker(&current);

        while !self.inner.done.load(Ordering::Acquire) {
            thread::park();
        }

        if self.inner.abandoned.load(Ordering::Acquire) {
            return None;
        }
        self.inner.take_value()
    }

    pub fn is_ready(&self) -> bool {
        self.inner.done.load(Ordering::Acquire)
    }

    pub fn is_abandoned(&self) -> bool {
        self.inner.abandoned.load(Ordering::Acquire)
    }
}
