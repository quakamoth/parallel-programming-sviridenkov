pub mod executor;
pub mod future_promise;
pub mod scenarios;

pub use executor::{Executor, block_on};
pub use future_promise::{FutureError, Promise, SharedFuture, promise_pair};
pub use scenarios::{
    BenchReport, ChainReport, ErrorReport, FutureReport, MAX_THREADS, ParallelReport,
    expected_parallel_sum, run_bench_scenario, run_chain_scenario, run_error_scenario,
    run_future_scenario, run_parallel_scenario, splitmix64_task,
};
