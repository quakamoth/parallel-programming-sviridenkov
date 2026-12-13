use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Condvar, Mutex};
use std::task::{Context, Poll, Waker};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FutureError {
    AlreadySatisfied,
    BrokenPromise,
    Failed(String),
}

impl fmt::Display for FutureError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            FutureError::AlreadySatisfied => f.write_str("promise already satisfied"),
            FutureError::BrokenPromise => f.write_str("broken promise"),
            FutureError::Failed(msg) => f.write_str(msg),
        }
    }
}

impl std::error::Error for FutureError {}

struct Inner<T> {
    result: Option<Result<T, FutureError>>,
    wakers: Vec<Waker>,
}

struct Shared<T> {
    inner: Mutex<Inner<T>>,
    cv: Condvar,
}

pub struct Promise<T> {
    shared: Arc<Shared<T>>,
    done: bool,
}

#[derive(Clone)]
pub struct SharedFuture<T> {
    shared: Arc<Shared<T>>,
}

pub fn promise_pair<T>() -> (Promise<T>, SharedFuture<T>) {
    let shared = Arc::new(Shared {
        inner: Mutex::new(Inner {
            result: None,
            wakers: Vec::new(),
        }),
        cv: Condvar::new(),
    });
    (
        Promise {
            shared: Arc::clone(&shared),
            done: false,
        },
        SharedFuture { shared },
    )
}

impl<T> Promise<T> {
    pub fn set_value(&mut self, value: T) -> Result<(), FutureError> {
        self.finish(Ok(value))
    }

    pub fn set_error(&mut self, message: impl Into<String>) -> Result<(), FutureError> {
        self.finish(Err(FutureError::Failed(message.into())))
    }

    fn finish(&mut self, outcome: Result<T, FutureError>) -> Result<(), FutureError> {
        let wakers = {
            let mut guard = self.shared.inner.lock().unwrap_or_else(|e| e.into_inner());
            self.done = true;
            if guard.result.is_some() {
                return Err(FutureError::AlreadySatisfied);
            }
            guard.result = Some(outcome);
            std::mem::take(&mut guard.wakers)
        };
        self.shared.cv.notify_all();
        for w in wakers {
            w.wake();
        }
        Ok(())
    }
}

impl<T> Drop for Promise<T> {
    fn drop(&mut self) {
        if !self.done {
            let _ = self.finish(Err(FutureError::BrokenPromise));
        }
    }
}

impl<T: Clone> SharedFuture<T> {
    pub fn is_ready(&self) -> bool {
        self.shared
            .inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .result
            .is_some()
    }

    pub fn get(&self) -> Result<T, FutureError> {
        let mut guard = self.shared.inner.lock().unwrap_or_else(|e| e.into_inner());
        while guard.result.is_none() {
            guard = self.shared.cv.wait(guard).unwrap_or_else(|e| e.into_inner());
        }
        guard
            .result
            .as_ref()
            .expect("result is Some after wait loop")
            .clone()
    }
}

impl<T: Clone> Future for SharedFuture<T> {
    type Output = Result<T, FutureError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut guard = self.shared.inner.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(ref res) = guard.result {
            return Poll::Ready(res.clone());
        }
        if !guard.wakers.iter().any(|w| w.will_wake(cx.waker())) {
            guard.wakers.push(cx.waker().clone());
        }
        Poll::Pending
    }
}
