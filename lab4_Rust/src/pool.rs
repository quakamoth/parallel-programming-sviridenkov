use std::cell::UnsafeCell;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::thread::{self, JoinHandle};

use crate::future::{Future, Promise};
use crate::waits::{Mutex, MutexGuard, ParkQueue};

#[derive(Clone)]
pub struct StopToken {
    requested: Arc<AtomicBool>,
}

impl StopToken {
    pub fn stop_requested(&self) -> bool {
        self.requested.load(Ordering::Acquire)
    }
}

pub struct StopSource {
    requested: Arc<AtomicBool>,
}

impl StopSource {
    pub fn new() -> Self {
        Self {
            requested: Arc::new(AtomicBool::new(false)),
        }
    }

    pub fn token(&self) -> StopToken {
        StopToken {
            requested: Arc::clone(&self.requested),
        }
    }

    pub fn request_stop(&self) {
        self.requested.store(true, Ordering::Release);
    }
}

impl Default for StopSource {
    fn default() -> Self {
        Self::new()
    }
}

type Task = Box<dyn FnOnce(&StopToken) + Send + 'static>;

pub const MAX_NESTED_DEPTH: u32 = 20;

struct State {
    queue: VecDeque<Task>,
    stopping: bool,
    waiting_workers: usize,
}

struct Shared {
    mutex: Mutex,
    state: UnsafeCell<State>,
    waiters: ParkQueue,
    stop: StopSource,
    completed: AtomicU64,
}

// SAFETY: `state` защищён `self.mutex`, остальные поля потокобезопасны (атомики/Arc).
unsafe impl Sync for Shared {}
// SAFETY: все задачи в очереди имеют ограничение `Send + 'static`, поэтому `Shared` безопасно переносить.
unsafe impl Send for Shared {}

impl Shared {
    fn lock(&self) -> MutexGuard<'_> {
        MutexGuard::new(&self.mutex)
    }

    fn with_state<R>(&self, f: impl FnOnce(&mut State) -> R) -> R {
        let _guard = self.lock();
        // SAFETY: `self.lock()` держит наш Mutex на всё время обращения к `State`.
        f(unsafe { &mut *self.state.get() })
    }

    fn submit_task(self: &Arc<Self>, task: Task) -> bool {
        let (accepted, should_wake) = self.with_state(|state| {
            if state.stopping {
                return (false, false);
            }
            let wake = state.waiting_workers > 0;
            state.queue.push_back(task);
            (true, wake)
        });
        if !accepted {
            return false;
        }
        if should_wake {
            self.waiters.wake_one();
        }
        true
    }
}

#[derive(Clone)]
pub struct PoolHandle {
    shared: Weak<Shared>,
}

impl PoolHandle {
    pub fn submit<F>(&self, task: F) -> bool
    where
        F: FnOnce(&StopToken) + Send + 'static,
    {
        match self.shared.upgrade() {
            Some(shared) => shared.submit_task(Box::new(task)),
            None => false,
        }
    }

    pub fn completed(&self) -> u64 {
        self.shared
            .upgrade()
            .map(|shared| shared.completed.load(Ordering::Relaxed))
            .unwrap_or(0)
    }

    pub fn token(&self) -> Option<StopToken> {
        self.shared.upgrade().map(|shared| shared.stop.token())
    }
}

pub struct ThreadPool {
    shared: Arc<Shared>,
    workers: Vec<JoinHandle<()>>,
    threads: usize,
}

impl ThreadPool {
    pub fn new(threads: usize) -> Self {
        let threads = threads.max(1);
        let shared = Arc::new(Shared {
            mutex: Mutex::new(),
            state: UnsafeCell::new(State {
                queue: VecDeque::new(),
                stopping: false,
                waiting_workers: 0,
            }),
            waiters: ParkQueue::new(),
            stop: StopSource::new(),
            completed: AtomicU64::new(0),
        });

        let mut workers = Vec::with_capacity(threads);
        for index in 0..threads {
            let shared = Arc::clone(&shared);
            workers.push(
                thread::Builder::new()
                    .name(format!("worker-{index}"))
                    .spawn(move || worker_loop(shared))
                    .expect("не удалось запустить рабочий поток"),
            );
        }

        Self {
            shared,
            workers,
            threads,
        }
    }

    pub fn threads(&self) -> usize {
        self.threads
    }

    pub fn completed(&self) -> u64 {
        self.shared.completed.load(Ordering::Relaxed)
    }

    pub fn token(&self) -> StopToken {
        self.shared.stop.token()
    }

    pub fn submit<F>(&self, task: F) -> bool
    where
        F: FnOnce(&StopToken) + Send + 'static,
    {
        self.shared.submit_task(Box::new(task))
    }

    pub fn handle(&self) -> PoolHandle {
        PoolHandle {
            shared: Arc::downgrade(&self.shared),
        }
    }

    pub fn submit_value<T, F>(&self, task: F) -> Future<T>
    where
        T: Send + 'static,
        F: FnOnce(&StopToken) -> T + Send + 'static,
    {
        let (promise, future) = Promise::pair();
        let _ = self.submit(move |token| {
            let value = task(token);
            promise.fulfil(value);
        });

        future
    }

    pub fn shutdown(&mut self) {
        self.stop(true);
    }

    pub fn shutdown_now(&mut self) {
        self.stop(false);
    }

    fn stop(&mut self, drain: bool) {
        let dropped = self.shared.with_state(|state| {
            if state.stopping {
                return VecDeque::new();
            }
            state.stopping = true;
            if drain {
                return VecDeque::new();
            }
            self.shared.stop.request_stop();
            std::mem::take(&mut state.queue)
        });
        drop(dropped);

        self.shared.waiters.wake_all();
        for worker in self.workers.drain(..) {
            let _ = worker.join();
        }
    }
}

impl Drop for ThreadPool {
    fn drop(&mut self) {
        self.shutdown();
    }
}

fn worker_loop(shared: Arc<Shared>) {
    let token = shared.stop.token();
    loop {
        let task = {
            let mut guard = shared.lock();
            loop {
                // SAFETY: `guard` держит `shared.mutex`, ссылка не живёт дольше вызова `guard.unlock()`.
                let state = unsafe { &mut *shared.state.get() };
                if let Some(task) = state.queue.pop_front() {
                    break Some(task);
                }
                if state.stopping {
                    break None;
                }

                state.waiting_workers += 1;
                let (slot, id) = shared.waiters.push_current();
                guard.unlock();
                thread::park();
                shared.waiters.remove(slot, id);
                guard.relock();
                // SAFETY: после `guard.relock()` мы снова эксклюзивно владеем `shared.mutex`.
                let state = unsafe { &mut *shared.state.get() };
                state.waiting_workers -= 1;
            }
        };

        let Some(task) = task else {
            return;
        };

        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            task(&token);
        }));
        if result.is_err() {
            eprintln!("lab4: задача завершилась паникой; рабочий поток продолжает работу");
        }
        shared.completed.fetch_add(1, Ordering::Relaxed);
    }
}
