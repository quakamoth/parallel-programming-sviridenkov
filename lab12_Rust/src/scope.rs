use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};

/// Признак отмены поверх Arc<AtomicBool>.
#[derive(Clone, Default)]
pub struct CancelToken {
    cancelled: Arc<AtomicBool>,
}

impl CancelToken {
    pub fn new() -> Self {
        Self {
            cancelled: Arc::new(AtomicBool::new(false)),
        }
    }

    pub fn cancel(&self) {
        self.cancelled.store(true, Ordering::Release);
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }
}

struct ScopeShared {
    token: CancelToken,
    first_error: Mutex<Option<String>>,
    hooks: Mutex<Vec<Box<dyn Fn() + Send + Sync>>>,
    spawned: AtomicUsize,
    completed: AtomicUsize,
}

impl ScopeShared {
    fn cancel_all(&self) {
        self.token.cancel();
        let guard = self.hooks.lock().unwrap();
        for hook in guard.iter() {
            hook();
        }
    }

    fn record_error(&self, msg: String) {
        {
            let mut guard = self.first_error.lock().unwrap();
            if guard.is_none() {
                *guard = Some(msg);
            }
        }
        self.cancel_all();
    }
}

/// Область структурной конкурентности: гарантирует завершение всех потомков.
pub struct TaskScope {
    shared: Arc<ScopeShared>,
    handles: Vec<JoinHandle<()>>,
}

impl Default for TaskScope {
    fn default() -> Self {
        Self::new()
    }
}

impl TaskScope {
    pub fn new() -> Self {
        Self {
            shared: Arc::new(ScopeShared {
                token: CancelToken::new(),
                first_error: Mutex::new(None),
                hooks: Mutex::new(Vec::new()),
                spawned: AtomicUsize::new(0),
                completed: AtomicUsize::new(0),
            }),
            handles: Vec::new(),
        }
    }

    pub fn token(&self) -> CancelToken {
        self.shared.token.clone()
    }

    pub fn spawned(&self) -> usize {
        self.shared.spawned.load(Ordering::Acquire)
    }

    pub fn completed(&self) -> usize {
        self.shared.completed.load(Ordering::Acquire)
    }

    pub fn on_cancel<F>(&self, hook: F)
    where
        F: Fn() + Send + Sync + 'static,
    {
        if self.shared.token.is_cancelled() {
            hook();
            return;
        }
        let mut guard = self.shared.hooks.lock().unwrap();
        if self.shared.token.is_cancelled() {
            drop(guard);
            hook();
            return;
        }
        guard.push(Box::new(hook));
    }

    pub fn cancel(&self) {
        self.shared.cancel_all();
    }

    pub fn spawn<F>(&mut self, func: F)
    where
        F: FnOnce(CancelToken) -> Result<(), String> + Send + 'static,
    {
        self.shared.spawned.fetch_add(1, Ordering::AcqRel);
        let shared = Arc::clone(&self.shared);
        let tok = self.shared.token.clone();
        self.handles.push(thread::spawn(move || {
            if let Err(err) = func(tok) {
                shared.record_error(err);
            }
            shared.completed.fetch_add(1, Ordering::AcqRel);
        }));
    }

    pub fn join_nothrow(&mut self) -> Option<String> {
        for handle in self.handles.drain(..) {
            let _ = handle.join();
        }
        self.shared.first_error.lock().unwrap().clone()
    }

    pub fn join(&mut self) -> Result<(), String> {
        match self.join_nothrow() {
            Some(err) => Err(err),
            None => Ok(()),
        }
    }
}

impl Drop for TaskScope {
    fn drop(&mut self) {
        if thread::panicking() {
            self.shared.cancel_all();
        }
        for handle in self.handles.drain(..) {
            let _ = handle.join();
        }
    }
}
