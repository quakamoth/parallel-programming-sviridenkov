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
            FutureError::AlreadySatisfied => write!(f, "повторная установка результата в promise"),
            FutureError::BrokenPromise => write!(f, "обещание уничтожено без результата"),
            FutureError::Failed(msg) => write!(f, "{msg}"),
        }
    }
}

impl std::error::Error for FutureError {}

struct SharedInner<T> {
    result: Option<Result<T, FutureError>>,
    wakers: Vec<Waker>,
    waiting_threads: usize,
}

struct SharedState<T> {
    inner: Mutex<SharedInner<T>>,
    cv: Condvar,
}

/// Пишущая сторона пары promise/future. Может быть выполнена ровно один раз.
pub struct Promise<T> {
    state: Arc<SharedState<T>>,
    satisfied: bool,
}

/// Читающая сторона пары promise/future. Поддерживает многократное блокирующее и async-ожидание.
#[derive(Clone)]
pub struct SharedFuture<T> {
    state: Arc<SharedState<T>>,
}

pub fn promise_pair<T>() -> (Promise<T>, SharedFuture<T>) {
        let state = Arc::new(SharedState {
            inner: Mutex::new(SharedInner {
                result: None,
                wakers: Vec::new(),
                waiting_threads: 0,
            }),
            cv: Condvar::new(),
        });
    (
        Promise {
            state: Arc::clone(&state),
            satisfied: false,
        },
        SharedFuture { state },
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
        let (wakers, has_waiters) = {
            let mut guard = self.state.inner.lock().unwrap();
            if guard.result.is_some() {
                self.satisfied = true;
                return Err(FutureError::AlreadySatisfied);
            }
            guard.result = Some(outcome);
            self.satisfied = true;
            let has_waiters = guard.waiting_threads > 0;
            (std::mem::take(&mut guard.wakers), has_waiters)
        };
        if has_waiters {
            self.state.cv.notify_all();
        }
        for waker in wakers {
            waker.wake();
        }
        Ok(())
    }
}

impl<T> Drop for Promise<T> {
    fn drop(&mut self) {
        if !self.satisfied {
            let _ = self.finish(Err(FutureError::BrokenPromise));
        }
    }
}

impl<T: Clone> SharedFuture<T> {
    pub fn is_ready(&self) -> bool {
        self.state.inner.lock().unwrap().result.is_some()
    }

    pub fn get(&self) -> Result<T, FutureError> {
        let mut guard = self.state.inner.lock().unwrap();
        if guard.result.is_none() {
            guard.waiting_threads += 1;
            while guard.result.is_none() {
                guard = self.state.cv.wait(guard).unwrap();
            }
            guard.waiting_threads -= 1;
        }
        guard.result.as_ref().unwrap().clone()
    }
}

impl<T: Clone> Future for SharedFuture<T> {
    type Output = Result<T, FutureError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut guard = self.state.inner.lock().unwrap();
        if let Some(ref res) = guard.result {
            return Poll::Ready(res.clone());
        }
        let new_waker = cx.waker();
        if !guard.wakers.iter().any(|w| w.will_wake(new_waker)) {
            guard.wakers.push(new_waker.clone());
        }
        Poll::Pending
    }
}
