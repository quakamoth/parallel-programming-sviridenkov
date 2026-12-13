use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};

#[derive(Clone, Default)]
pub struct CancelToken(Arc<AtomicBool>);

impl CancelToken {
    pub fn new() -> Self {
        Self(Arc::new(AtomicBool::new(false)))
    }

    pub fn cancel(&self) {
        self.0.store(true, Ordering::Release);
    }

    pub fn is_cancelled(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }
}

struct Shared {
    token: CancelToken,
    first_error: Mutex<Option<String>>,
    hooks: Mutex<Vec<Arc<dyn Fn() + Send + Sync>>>,
    spawned: AtomicUsize,
    completed: AtomicUsize,
}

impl Shared {
    fn cancel_all(&self) {
        self.token.cancel();
        let hooks: Vec<Arc<dyn Fn() + Send + Sync>> = {
            let guard = self.hooks.lock().unwrap_or_else(|e| e.into_inner());
            guard.clone()
        };
        for hook in hooks {
            hook();
        }
    }
}

pub struct TaskScope {
    shared: Arc<Shared>,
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
            shared: Arc::new(Shared {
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

    pub fn on_cancel<F: Fn() + Send + Sync + 'static>(&self, hook: F) {
        let hook: Arc<dyn Fn() + Send + Sync> = Arc::new(hook);
        {
            let mut guard = self.shared.hooks.lock().unwrap_or_else(|e| e.into_inner());
            if !self.shared.token.is_cancelled() {
                guard.push(hook);
                return;
            }
        }
        hook();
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
            let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| func(tok)));
            let err = match res {
                Ok(Ok(())) => None,
                Ok(Err(msg)) => Some(msg),
                Err(_) => Some("child task panicked".into()),
            };
            if let Some(msg) = err {
                let mut guard = shared.first_error.lock().unwrap_or_else(|e| e.into_inner());
                if guard.is_none() {
                    *guard = Some(msg);
                }
                drop(guard);
                shared.cancel_all();
            }
            shared.completed.fetch_add(1, Ordering::AcqRel);
        }));
    }

    pub fn join(&mut self) -> Result<(), String> {
        for h in self.handles.drain(..) {
            let _ = h.join();
        }
        match self.shared.first_error.lock().unwrap_or_else(|e| e.into_inner()).take() {
            Some(msg) => Err(msg),
            None => Ok(()),
        }
    }
}

impl Drop for TaskScope {
    fn drop(&mut self) {
        if thread::panicking() {
            self.cancel();
        }
        for h in self.handles.drain(..) {
            let _ = h.join();
        }
    }
}
