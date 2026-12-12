use crate::future_promise::{FutureError, SharedFuture, promise_pair};
use std::collections::VecDeque;
use std::future::Future;
use std::pin::{Pin, pin};
use std::sync::{Arc, Condvar, Mutex};
use std::task::{Context, Poll, Wake, Waker};
use std::thread::{self, JoinHandle};

struct QueueState {
    queue: VecDeque<Arc<Task>>,
    stopping: bool,
    started_workers: usize,
    idle_workers: usize,
}

struct SharedQueue {
    state: Mutex<QueueState>,
    cv: Condvar,
    ready_cv: Condvar,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum TaskStatus {
    Idle,
    Queued,
    Running,
    RunningAndWoken,
    Completed,
}

struct TaskInner {
    future: Option<Pin<Box<dyn Future<Output = ()> + Send>>>,
    status: TaskStatus,
}

struct Task {
    inner: Mutex<TaskInner>,
    queue: Arc<SharedQueue>,
}

impl SharedQueue {
    fn push_task(&self, task: Arc<Task>) {
        let should_notify = {
            let mut guard = self.state.lock().unwrap();
            if guard.stopping {
                return;
            }
            guard.queue.push_back(task);
            guard.idle_workers > 0
        };
        if should_notify {
            self.cv.notify_one();
        }
    }

    fn push_batch(&self, tasks: Vec<Arc<Task>>) {
        if tasks.is_empty() {
            return;
        }
        let should_notify = {
            let mut guard = self.state.lock().unwrap();
            if guard.stopping {
                return;
            }
            guard.queue.extend(tasks);
            guard.idle_workers > 0
        };
        if should_notify {
            self.cv.notify_all();
        }
    }
}

impl Wake for Task {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        let should_enqueue = {
            let mut inner = self.inner.lock().unwrap();
            match inner.status {
                TaskStatus::Idle => {
                    inner.status = TaskStatus::Queued;
                    true
                }
                TaskStatus::Running => {
                    inner.status = TaskStatus::RunningAndWoken;
                    false
                }
                TaskStatus::Queued | TaskStatus::RunningAndWoken | TaskStatus::Completed => false,
            }
        };
        if should_enqueue {
            self.queue.push_task(Arc::clone(self));
        }
    }
}

/// Многопоточный исполнитель для будущих с пробуждением через Waker.
pub struct Executor {
    queue: Arc<SharedQueue>,
    workers: Vec<JoinHandle<()>>,
}

impl Executor {
    pub fn new(threads: usize) -> Self {
        assert!(threads > 0, "число потоков исполнителя должно быть > 0");
        let queue = Arc::new(SharedQueue {
            state: Mutex::new(QueueState {
                queue: VecDeque::new(),
                stopping: false,
                started_workers: 0,
                idle_workers: 0,
            }),
            cv: Condvar::new(),
            ready_cv: Condvar::new(),
        });

        let mut workers = Vec::with_capacity(threads);
        for _ in 0..threads {
            let q = Arc::clone(&queue);
            workers.push(thread::spawn(move || worker_loop(&q)));
        }

        {
            let mut guard = queue.state.lock().unwrap();
            while guard.started_workers < threads {
                guard = queue.ready_cv.wait(guard).unwrap();
            }
        }

        Self { queue, workers }
    }

    pub fn spawn<F, T>(&self, future: F) -> SharedFuture<T>
    where
        F: Future<Output = T> + Send + 'static,
        T: Clone + Send + Sync + 'static,
    {
        let (mut promise, shared_future) = promise_pair::<T>();
        let wrapped = async move {
            let value = future.await;
            let _ = promise.set_value(value);
        };
        let task = Arc::new(Task {
            inner: Mutex::new(TaskInner {
                future: Some(Box::pin(wrapped)),
                status: TaskStatus::Queued,
            }),
            queue: Arc::clone(&self.queue),
        });
        self.queue.push_task(task);
        shared_future
    }

    pub fn spawn_batch<F, T, I>(&self, futures: I) -> Vec<SharedFuture<T>>
    where
        I: IntoIterator<Item = F>,
        F: Future<Output = T> + Send + 'static,
        T: Clone + Send + Sync + 'static,
    {
        let mut results = Vec::new();
        let mut tasks = Vec::new();
        for future in futures {
            let (mut promise, shared_future) = promise_pair::<T>();
            let wrapped = async move {
                let value = future.await;
                let _ = promise.set_value(value);
            };
            tasks.push(Arc::new(Task {
                inner: Mutex::new(TaskInner {
                    future: Some(Box::pin(wrapped)),
                    status: TaskStatus::Queued,
                }),
                queue: Arc::clone(&self.queue),
            }));
            results.push(shared_future);
        }
        self.queue.push_batch(tasks);
        results
    }

    pub fn spawn_result<F, T>(&self, future: F) -> SharedFuture<T>
    where
        F: Future<Output = Result<T, FutureError>> + Send + 'static,
        T: Clone + Send + Sync + 'static,
    {
        let (mut promise, shared_future) = promise_pair::<T>();
        let wrapped = async move {
            match future.await {
                Ok(value) => {
                    let _ = promise.set_value(value);
                }
                Err(FutureError::Failed(msg)) => {
                    let _ = promise.set_error(msg);
                }
                Err(other) => {
                    let _ = promise.set_error(other.to_string());
                }
            }
        };
        let task = Arc::new(Task {
            inner: Mutex::new(TaskInner {
                future: Some(Box::pin(wrapped)),
                status: TaskStatus::Queued,
            }),
            queue: Arc::clone(&self.queue),
        });
        self.queue.push_task(task);
        shared_future
    }
}

impl Drop for Executor {
    fn drop(&mut self) {
        {
            let mut guard = self.queue.state.lock().unwrap();
            guard.stopping = true;
        }
        self.queue.cv.notify_all();
        for handle in self.workers.drain(..) {
            let _ = handle.join();
        }
    }
}

fn worker_loop(queue: &Arc<SharedQueue>) {
    {
        let mut guard = queue.state.lock().unwrap();
        guard.started_workers += 1;
        queue.ready_cv.notify_all();
    }

    loop {
        let task = {
            let mut guard = queue.state.lock().unwrap();
            while !guard.stopping && guard.queue.is_empty() {
                guard.idle_workers += 1;
                guard = queue.cv.wait(guard).unwrap();
                guard.idle_workers -= 1;
            }
            if guard.stopping && guard.queue.is_empty() {
                return;
            }
            guard.queue.pop_front().unwrap()
        };

        let mut fut = {
            let mut inner = task.inner.lock().unwrap();
            match inner.future.take() {
                Some(f) => {
                    inner.status = TaskStatus::Running;
                    f
                }
                None => continue,
            }
        };

        let waker = Waker::from(Arc::clone(&task));
        let mut cx = Context::from_waker(&waker);
        let poll_res = fut.as_mut().poll(&mut cx);

        let re_enqueue = {
            let mut inner = task.inner.lock().unwrap();
            match poll_res {
                Poll::Ready(()) => {
                    inner.status = TaskStatus::Completed;
                    false
                }
                Poll::Pending => {
                    inner.future = Some(fut);
                    if inner.status == TaskStatus::RunningAndWoken {
                        inner.status = TaskStatus::Queued;
                        true
                    } else {
                        inner.status = TaskStatus::Idle;
                        false
                    }
                }
            }
        };

        if re_enqueue {
            queue.push_task(task);
        }
    }
}

struct ThreadSignal {
    notified: Mutex<bool>,
    cv: Condvar,
}

impl Wake for ThreadSignal {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        let mut flag = self.notified.lock().unwrap();
        *flag = true;
        self.cv.notify_one();
    }
}

/// Блокирующий мост между синхронным кодом и Future.
pub fn block_on<F: Future>(future: F) -> F::Output {
    let signal = Arc::new(ThreadSignal {
        notified: Mutex::new(false),
        cv: Condvar::new(),
    });
    let waker = Waker::from(Arc::clone(&signal));
    let mut cx = Context::from_waker(&waker);
    let mut pinned = pin!(future);

    loop {
        match pinned.as_mut().poll(&mut cx) {
            Poll::Ready(val) => return val,
            Poll::Pending => {
                let mut flag = signal.notified.lock().unwrap();
                while !*flag {
                    flag = signal.cv.wait(flag).unwrap();
                }
                *flag = false;
            }
        }
    }
}
