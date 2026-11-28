pub mod future;
pub mod pool;
pub mod scenarios;
pub mod waits;

pub use future::{Future, Promise};
pub use pool::{MAX_NESTED_DEPTH, PoolHandle, StopSource, StopToken, ThreadPool};
pub use scenarios::{run_bench, run_futures, run_nested, run_reject, run_shutdown, run_sum};

#[derive(Clone, Copy, Debug, Default)]
pub struct SumResult {
    pub completed: u64,
    pub total: u64,
    pub expected: u64,
    pub rejected: u64,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct FuturesResult {
    pub sum: u64,
    pub expected: u64,
    pub abandoned: u64,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct ShutdownResult {
    pub submitted: u64,
    pub completed: u64,
    pub elapsed_ms: f64,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct RejectResult {
    pub accepted_before: u64,
    pub accepted_after: u64,
    pub rejected: bool,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct NestedResult {
    pub completed: u64,
    pub expected: u64,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct BenchResult {
    pub tasks: u64,
    pub seconds: f64,
    pub tasks_per_sec: f64,
}
