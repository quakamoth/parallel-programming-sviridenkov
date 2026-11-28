pub mod locks;
pub mod queue;
pub mod scenarios;
pub mod sync;

pub use locks::{Mutex, MutexGuard, SpinLock};
pub use queue::BoundedQueue;
pub use scenarios::{
    run_barrier, run_bench_queue, run_latch, run_notify_storm, run_queue, run_semaphore,
};
pub use sync::{Barrier, CondVar, Latch, Semaphore};

#[derive(Clone, Copy, Debug, Default)]
pub struct SemaphoreResult {
    pub total: u64,
    pub expected: u64,
    pub max_inside: u32,
    pub permits: u32,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct QueueResult {
    pub produced: u64,
    pub consumed: u64,
    pub sum: u64,
    pub expected_sum: u64,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct BarrierResult {
    pub leaders: u64,
    pub violations: u64,
    pub rounds: u64,
    pub threads: u32,
    pub expected_leaders: u64,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct LatchResult {
    pub threads: u32,
    pub completed: u64,
    pub premature: u64,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct StormResult {
    pub consumed: u64,
    pub expected: u64,
    pub notifications: u64,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct BenchResult {
    pub items: u64,
    pub seconds: f64,
    pub items_per_sec: f64,
}
