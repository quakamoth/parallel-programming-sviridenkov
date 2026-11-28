pub mod hazard;
pub mod scenarios;
pub mod stack;

pub use hazard::{Node, NodePool, Registry};
pub use scenarios::{run_aba, run_bench, run_drain, run_stack};
pub use stack::TreiberStack;

#[derive(Clone, Copy, Debug, Default)]
pub struct StackResult {
    pub pushed: u64,
    pub popped: u64,
    pub push_sum: u64,
    pub pop_sum: u64,
    pub remaining_sum: u64,
    pub allocated: u64,
    pub freed: u64,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct AbaResult {
    pub mode: &'static str,
    pub reproduced: bool,
    pub pushed_sum: u64,
    pub popped_sum: u64,
    pub remaining_sum: u64,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct DrainResult {
    pub popped: u64,
    pub lifo: bool,
    pub empty_pop_failed: bool,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct BenchResult {
    pub operations: u64,
    pub seconds: f64,
    pub ops_per_sec: f64,
}
