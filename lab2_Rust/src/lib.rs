pub mod baseline;
pub mod locks;
pub mod scenarios;

pub use locks::{
    Locked, LockedReadGuard, LockedWriteGuard, Mutex, MutexGuard, RWLock, ReadGuard, SpinLock,
    WriteGuard,
};
pub use scenarios::{
    run_bench, run_mutex, run_rw_nostarve, run_rw_parallel, run_rwlock, run_trylock,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Impl {
    Custom,
    Spin,
    Std,
}

impl Impl {
    pub fn parse(text: &str) -> Result<Self, String> {
        match text {
            "mutex" => Ok(Self::Custom),
            "spin" => Ok(Self::Spin),
            "std" => Ok(Self::Std),
            other => Err(format!("ожидалось mutex|spin|std, получено: {other}")),
        }
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct MutexResult {
    pub total: u64,
    pub expected: u64,
    pub max_inside: u32,
    pub seconds: f64,
}

#[derive(Clone, Debug, Default)]
pub struct TrylockResult {
    pub ok: bool,
    pub checks: u32,
    pub failed_at: String,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct RwResult {
    pub reads: u64,
    pub writes: u64,
    pub expected_writes: u64,
    pub max_readers: u32,
    pub max_writers: u32,
    pub violations: u64,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct RwParallelResult {
    pub max_concurrent_readers: u32,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct RwNoStarveResult {
    pub writer_acquisitions: u64,
    pub max_wait_ms: f64,
    pub total_ms: f64,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct BenchResult {
    pub ops: u64,
    pub seconds: f64,
    pub ops_per_sec: f64,
}
