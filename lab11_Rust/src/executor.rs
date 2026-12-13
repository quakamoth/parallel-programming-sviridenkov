use crate::future_promise::{FutureError, SharedFuture, promise_pair};
use std::collections::VecDeque;
use std::future::Future;
use std::pin::{Pin, pin};
use std::sync::{Arc, Condvar, Mutex};
use std::task::{Context, Poll, Wake, Waker};
use std::thread::{self, JoinHandle};

type BoxFuture = Pin<Box<dyn Future<Output = ()> + Send>>;

struct QueueState {
    items: VecDeque<Arc<Task>>,
    stopping: bool,
    idle: usize,
}

struct TaskQueue {
    state: Mutex<QueueState>,
    cv: Condvar,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum State {
    Idle,
    Queued,
    Running,
    Notified,
    Done,
}

struct Task {
    inner: Mutex<(Option<BoxFuture>, State)>,
    queue: Arc<TaskQueue>,
}

impl TaskQueue {
    fn push(&self, task: Arc<Task>) {
        let wake = {
            let mut q = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if q.stopping {
                return;
            }
            q.items.push_back(task);
            q.idle > 0
        };
        if wake {
            self.cv.notify_one();
        }
    }

    fn push_all(&self, tasks: Vec<Arc<Task>>) {
        if tasks.is_empty() {
            return;
        }
        let wake = {
            let mut q = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if q.stopping {
                return;
            }
            q.items.extend(tasks);
            q.idle > 0
        };
        if wake {
            self.cv.notify_all();
        }
    }
}

impl Wake for Task {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        let enqueue = {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            match inner.1 {
                State::Idle => {
                    inner.1 = State::Queued;
                    true
                }
                State::Running => {
                    inner.1 = State::Notified;
                    false
                }
                State::Queued | State::Notified | State::Done => false,
            }
        };
        if enqueue {
            self.queue.push(Arc::clone(self));
        }
    }
}

pub struct Executor {
    queue: Arc<TaskQueue>,
    workers: Vec<JoinHandle<()>>,
}

impl Executor {
    pub fn new(threads: usize) -> Self {
        assert!(threads > 0, "executor needs at least 1 thread");
        let queue = Arc::new(TaskQueue {
            state: Mutex::new(QueueState {
                items: VecDeque::new(),
                stopping: false,
                idle: 0,
            }),
            cv: Condvar::new(),
        });

        let workers = (0..threads)
            .map(|_| {
                let q = Arc::clone(&queue);
                thread::spawn(move || worker_loop(q))
            })
            .collect();

        Self { queue, workers }
    }

    pub fn spawn<F>(&self, fut: F) -> SharedFuture<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        let (task, sf) = self.make_task(fut);
        self.queue.push(task);
        sf
    }

    pub fn spawn_batch<F>(&self, futs: impl IntoIterator<Item = F>) -> Vec<SharedFuture<F::Output>>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        let mut tasks = Vec::new();
        let mut futures = Vec::new();
        for fut in futs {
            let (task, sf) = self.make_task(fut);
            tasks.push(task);
            futures.push(sf);
        }
        self.queue.push_all(tasks);
        futures
    }

    fn make_task<F>(&self, fut: F) -> (Arc<Task>, SharedFuture<F::Output>)
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        let (mut promise, sf) = promise_pair::<F::Output>();
        let wrapped = Box::pin(async move {
            let out = fut.await;
            let _ = promise.set_value(out);
        });
        let task = Arc::new(Task {
            inner: Mutex::new((Some(wrapped), State::Queued)),
            queue: Arc::clone(&self.queue),
        });
        (task, sf)
    }
}

impl Drop for Executor {
    fn drop(&mut self) {
        {
            let mut q = self.queue.state.lock().unwrap_or_else(|e| e.into_inner());
            q.stopping = true;
        }
        self.queue.cv.notify_all();
        for w in self.workers.drain(..) {
            let _ = w.join();
        }
    }
}

fn worker_loop(queue: Arc<TaskQueue>) {
    loop {
        let task = {
            let mut q = queue.state.lock().unwrap_or_else(|e| e.into_inner());
            while !q.stopping && q.items.is_empty() {
                q.idle += 1;
                q = queue.cv.wait(q).unwrap_or_else(|e| e.into_inner());
                q.idle -= 1;
            }
            match q.items.pop_front() {
                Some(t) => t,
                None => return,
            }
        };

        let mut fut = {
            let mut inner = task.inner.lock().unwrap_or_else(|e| e.into_inner());
            if inner.1 == State::Done {
                continue;
            }
            let Some(f) = inner.0.take() else {
                continue;
            };
            inner.1 = State::Running;
            f
        };

        let waker = Waker::from(Arc::clone(&task));
        let mut cx = Context::from_waker(&waker);
        if fut.as_mut().poll(&mut cx).is_ready() {
            task.inner.lock().unwrap_or_else(|e| e.into_inner()).1 = State::Done;
            continue;
        }

        let requeue = {
            let mut inner = task.inner.lock().unwrap_or_else(|e| e.into_inner());
            inner.0 = Some(fut);
            if inner.1 == State::Notified {
                inner.1 = State::Queued;
                true
            } else {
                inner.1 = State::Idle;
                false
            }
        };
        if requeue {
            queue.push(task);
        }
    }
}

pub fn block_on<F: Future>(fut: F) -> F::Output {
    struct ParkFlag(Mutex<bool>, Condvar);
    impl Wake for ParkFlag {
        fn wake(self: Arc<Self>) {
            self.wake_by_ref();
        }
        fn wake_by_ref(self: &Arc<Self>) {
            *self.0.lock().unwrap_or_else(|e| e.into_inner()) = true;
            self.1.notify_one();
        }
    }

    let flag = Arc::new(ParkFlag(Mutex::new(false), Condvar::new()));
    let waker = Waker::from(Arc::clone(&flag));
    let mut cx = Context::from_waker(&waker);
    let mut pinned = pin!(fut);

    loop {
        if let Poll::Ready(out) = pinned.as_mut().poll(&mut cx) {
            return out;
        }
        let mut woken = flag.0.lock().unwrap_or_else(|e| e.into_inner());
        while !*woken {
            woken = flag.1.wait(woken).unwrap_or_else(|e| e.into_inner());
        }
        *woken = false;
    }
}

pub fn await_shared<T: Clone>(sf: SharedFuture<T>) -> Result<T, FutureError> {
    block_on(sf)
}
