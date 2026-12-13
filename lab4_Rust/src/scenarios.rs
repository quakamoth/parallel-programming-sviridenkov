use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use crate::pool::{PoolHandle, ThreadPool};
use crate::{BenchResult, FuturesResult, NestedResult, RejectResult, ShutdownResult, SumResult};

pub fn run_sum(threads: usize, tasks: u64) -> SumResult {
    let mut pool = ThreadPool::new(threads);
    let counter = Arc::new(AtomicU64::new(0));
    let mut accepted = 0u64;

    for _ in 0..tasks {
        let counter = Arc::clone(&counter);
        if pool.submit(move |_| {
            counter.fetch_add(1, Ordering::Relaxed);
        }) {
            accepted += 1;
        }
    }

    pool.shutdown();

    SumResult {
        completed: counter.load(Ordering::Relaxed),
        total: accepted,
        expected: tasks,
        rejected: tasks - accepted,
    }
}

pub fn run_futures(threads: usize, tasks: u64) -> FuturesResult {
    let mut pool = ThreadPool::new(threads);

    let futures: Vec<_> = (0..tasks)
        .map(|index| pool.submit_value(move |_| index + 1))
        .collect();

    let mut sum = 0u64;
    let mut abandoned = 0u64;
    for future in futures {
        match future.get() {
            Some(value) => sum += value,
            None => abandoned += 1,
        }
    }

    pool.shutdown();

    FuturesResult {
        sum,
        expected: tasks * (tasks + 1) / 2,
        abandoned,
    }
}

pub fn run_shutdown(threads: usize, tasks: u64, task_ms: u64, drain: bool) -> ShutdownResult {
    let mut pool = ThreadPool::new(threads);
    let completed = Arc::new(AtomicU64::new(0));
    let mut accepted = 0u64;

    for _ in 0..tasks {
        let completed = Arc::clone(&completed);
        let accepted_now = pool.submit(move |token| {
            let mut left = task_ms;
            while left > 0 {
                if token.stop_requested() {
                    return;
                }
                thread::sleep(Duration::from_millis(1));
                left -= 1;
            }
            completed.fetch_add(1, Ordering::Relaxed);
        });
        if accepted_now {
            accepted += 1;
        }
    }

    let start = Instant::now();
    if drain {
        pool.shutdown();
    } else {
        pool.shutdown_now();
    }
    let elapsed_ms = start.elapsed().as_secs_f64() * 1000.0;

    ShutdownResult {
        submitted: accepted,
        completed: completed.load(Ordering::Relaxed),
        elapsed_ms,
    }
}

pub fn run_reject(threads: usize) -> RejectResult {
    let mut pool = ThreadPool::new(threads);

    let accepted_before = u64::from(pool.submit(|_| {}));
    pool.shutdown();
    let accepted_after = u64::from(pool.submit(|_| {}));

    RejectResult {
        accepted_before,
        accepted_after,
        rejected: accepted_after == 0,
    }
}

fn spawn_tree(
    handle: &PoolHandle,
    completed: &Arc<AtomicU64>,
    failed: &Arc<AtomicU64>,
    depth: u32,
) -> bool {
    if depth == 0 {
        return true;
    }

    let children = handle.clone();
    let counter = Arc::clone(completed);
    let failed = Arc::clone(failed);

    handle.submit(move |_| {
        if depth > 1 {
            let left = spawn_tree(&children, &counter, &failed, depth - 1);
            let right = spawn_tree(&children, &counter, &failed, depth - 1);
            if !left || !right {
                failed.store(1, Ordering::Relaxed);
            }
        }
        counter.fetch_add(1, Ordering::Relaxed);
    })
}

fn wait_until(mut ready: impl FnMut() -> bool, limit: Duration) -> bool {
    let deadline = Instant::now() + limit;
    while !ready() {
        if Instant::now() >= deadline {
            return false;
        }
        thread::sleep(Duration::from_micros(100));
    }
    true
}

pub fn run_nested(threads: usize, depth: u32) -> Result<NestedResult, String> {
    if depth > crate::pool::MAX_NESTED_DEPTH {
        return Err(format!(
            "nested: неподдерживаемая глубина {depth}; максимум {}",
            crate::pool::MAX_NESTED_DEPTH
        ));
    }
    if depth == 0 {
        return Ok(NestedResult {
            completed: 0,
            expected: 0,
        });
    }

    let mut pool = ThreadPool::new(threads);
    let handle = pool.handle();
    let completed = Arc::new(AtomicU64::new(0));
    let failed = Arc::new(AtomicU64::new(0));
    let expected = (1u64 << depth) - 1;

    if !spawn_tree(&handle, &completed, &failed, depth) {
        pool.shutdown();
        return Err("nested: пул отклонил корень дерева".into());
    }

    let _ = wait_until(
        || completed.load(Ordering::Relaxed) >= expected || failed.load(Ordering::Relaxed) != 0,
        Duration::from_secs(30),
    );

    pool.shutdown();

    if failed.load(Ordering::Relaxed) != 0 {
        return Err("nested: пул отклонил часть задач дерева".into());
    }
    let done = completed.load(Ordering::Relaxed);
    if done != expected {
        return Err("nested: дерево не завершилось за отведённое время".into());
    }

    Ok(NestedResult {
        completed: done,
        expected,
    })
}

pub fn run_bench(threads: usize, tasks: u64) -> Result<BenchResult, String> {
    let mut pool = ThreadPool::new(threads);
    let counter = Arc::new(AtomicU64::new(0));
    let mut accepted = 0u64;

    let start = Instant::now();
    for _ in 0..tasks {
        let counter = Arc::clone(&counter);
        if pool.submit(move |_| {
            counter.fetch_add(1, Ordering::Relaxed);
        }) {
            accepted += 1;
        } else {
            pool.shutdown_now();
            return Err("bench: пул отклонил задачу".into());
        }
    }

    if !wait_until(
        || counter.load(Ordering::Relaxed) >= accepted,
        Duration::from_secs(30),
    ) {
        pool.shutdown_now();
        return Err("bench: задачи не завершились за отведённое время".into());
    }
    let done = counter.load(Ordering::Relaxed);

    let seconds = start.elapsed().as_secs_f64();
    pool.shutdown();

    Ok(BenchResult {
        tasks: done,
        seconds,
        tasks_per_sec: if seconds > 0.0 {
            done as f64 / seconds
        } else {
            0.0
        },
    })
}
