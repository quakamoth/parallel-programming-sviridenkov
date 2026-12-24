pub mod executor;
pub mod future_promise;

pub use executor::{Executor, block_on};
pub use future_promise::{FutureError, Promise, SharedFuture, promise_pair};

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::thread;
use std::time::Instant;

pub(crate) fn lock_unpoison<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|e| e.into_inner())
}

pub(crate) fn wait_unpoison<'a, T>(cv: &Condvar, guard: MutexGuard<'a, T>) -> MutexGuard<'a, T> {
    cv.wait(guard).unwrap_or_else(|e| e.into_inner())
}

pub const MAX_THREADS: usize = 256;

#[derive(Clone, Debug)]
pub struct FutureCheck {
    pub waiters: usize,
    pub expected_waiters: usize,
    pub all_got_value: bool,
    pub second_set_refused: bool,
    pub error_propagated: bool,
}

#[derive(Clone, Debug)]
pub struct ChainResult {
    pub result: u64,
    pub expected: u64,
    pub depth: u64,
    pub seconds: f64,
}

#[derive(Clone, Debug)]
pub struct ParallelResult {
    pub sum: u64,
    pub expected: u64,
    pub tasks: u64,
    pub peak_concurrency: usize,
    pub threads: usize,
    pub seconds: f64,
}

#[derive(Clone, Debug)]
pub struct ErrorCheck {
    pub propagated: bool,
    pub depth: u64,
    pub message: String,
}

#[derive(Clone, Debug)]
pub struct BenchResult {
    pub tasks: u64,
    pub seconds: f64,
    pub tasks_per_sec: f64,
    pub correct: bool,
}

pub fn mix64_task(index: u64) -> u64 {
    let mut state = index;
    for _ in 0..64 {
        state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        state = z ^ (z >> 31);
    }
    state
}

pub fn expected_parallel_sum(tasks: u64) -> u64 {
    (1..=tasks).fold(0u64, |acc, i| acc.wrapping_add(mix64_task(i)))
}

// Для рекурсивного async в Rust требуется упаковка в Pin<Box<dyn Future>>.
fn chain_value(depth: u64) -> Pin<Box<dyn Future<Output = u64> + Send>> {
    Box::pin(async move {
        if depth == 0 {
            0
        } else {
            chain_value(depth - 1).await + 1
        }
    })
}

fn chain_error(depth: u64, message: String) -> Pin<Box<dyn Future<Output = Result<u64, String>> + Send>> {
    Box::pin(async move {
        if depth == 0 {
            Err(message)
        } else {
            Ok(chain_error(depth - 1, message).await? + 1)
        }
    })
}

fn bump_peak(peak: &AtomicUsize, current: usize) {
    let mut seen = peak.load(Ordering::Relaxed);
    while current > seen {
        match peak.compare_exchange_weak(seen, current, Ordering::AcqRel, Ordering::Relaxed) {
            Ok(_) => break,
            Err(actual) => seen = actual,
        }
    }
}

fn execute_batch(tasks: u64, threads: usize, track_peak: bool) -> Result<(u64, usize), String> {
    if threads == 0 || threads > MAX_THREADS {
        return Err(format!("число потоков должно быть в [1, {MAX_THREADS}]"));
    }
    if tasks == 0 {
        return Ok((0, 0));
    }

    let exec = Executor::new(threads);
    let active = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));

    // Ставим все будущие в пул до первого get(), чтобы не сериализовать их.
    let futures = exec.spawn_batch((1..=tasks).map(|i| {
        let active = Arc::clone(&active);
        let peak = Arc::clone(&peak);
        async move {
            if track_peak {
                let cur = active.fetch_add(1, Ordering::AcqRel) + 1;
                bump_peak(&peak, cur);
            }
            let out = mix64_task(i);
            if track_peak {
                active.fetch_sub(1, Ordering::Release);
            }
            out
        }
    }));

    let mut sum = 0u64;
    for sf in futures {
        sum = sum.wrapping_add(sf.get().map_err(|e| e.to_string())?);
    }
    Ok((sum, peak.load(Ordering::Acquire)))
}

pub fn check_future_promise(waiters: usize) -> Result<FutureCheck, String> {
    if waiters > 4096 {
        return Err("число ожидающих не должно превышать 4096".into());
    }
    const EXPECTED: u64 = 0x1234_5678_9ABC_DEF0;

    let (mut promise, future) = promise_pair::<u64>();
    let gate = Arc::new((Mutex::new(0usize), Condvar::new()));
    let mut handles = Vec::with_capacity(waiters);
    for _ in 0..waiters {
        let f = future.clone();
        let g = Arc::clone(&gate);
        handles.push(thread::spawn(move || {
            {
                let mut count = lock_unpoison(&g.0);
                *count += 1;
                if *count == waiters {
                    g.1.notify_one();
                }
            }
            f.get()
        }));
    }

    if waiters > 0 {
        let mut count = lock_unpoison(&gate.0);
        while *count < waiters {
            count = wait_unpoison(&gate.1, count);
        }
    }

    promise.set_value(EXPECTED).map_err(|e| e.to_string())?;
    let second_refused = promise.set_value(EXPECTED + 1) == Err(FutureError::AlreadySatisfied);

    let mut got = 0usize;
    let mut all_ok = true;
    for h in handles {
        if h.join().map_err(|_| "поток ожидания завершился паникой".to_string())? == Ok(EXPECTED) {
            got += 1;
        } else {
            all_ok = false;
        }
    }
    all_ok &= future.get() == Ok(EXPECTED);

    let (mut ep, ef) = promise_pair::<u64>();
    let err_thread = thread::spawn(move || {
        let _ = ep.set_error("promise error");
    });
    let error_ok = ef.get() == Err(FutureError::Failed("promise error".into()));
    err_thread
        .join()
        .map_err(|_| "поток с ошибкой завершился паникой".to_string())?;

    Ok(FutureCheck {
        waiters: got,
        expected_waiters: waiters,
        all_got_value: all_ok,
        second_set_refused: second_refused,
        error_propagated: error_ok,
    })
}

pub fn measure_chain(depth: u64) -> ChainResult {
    let t0 = Instant::now();
    let result = block_on(chain_value(depth));
    ChainResult {
        result,
        expected: depth,
        depth,
        seconds: t0.elapsed().as_secs_f64(),
    }
}

pub fn run_parallel_tasks(tasks: u64, threads: usize) -> Result<ParallelResult, String> {
    let t0 = Instant::now();
    let (sum, peak) = execute_batch(tasks, threads, true)?;
    let seconds = t0.elapsed().as_secs_f64();
    Ok(ParallelResult {
        sum,
        expected: expected_parallel_sum(tasks),
        tasks,
        peak_concurrency: peak,
        threads,
        seconds,
    })
}

pub fn check_error_chain(depth: u64) -> ErrorCheck {
    const MSG: &str = "error at chain bottom";
    match block_on(chain_error(depth, MSG.into())) {
        Ok(_) => ErrorCheck {
            propagated: false,
            depth,
            message: String::new(),
        },
        Err(msg) => ErrorCheck {
            propagated: msg == MSG,
            depth,
            message: msg,
        },
    }
}

pub fn bench_executor(tasks: u64, threads: usize) -> Result<BenchResult, String> {
    let expected = expected_parallel_sum(tasks);
    let mut correct = execute_batch(tasks, threads, false)?.0 == expected;

    let mut samples = [0.0f64; 5];
    for s in &mut samples {
        let t0 = Instant::now();
        let (sum, _) = execute_batch(tasks, threads, false)?;
        *s = t0.elapsed().as_secs_f64();
        correct &= sum == expected;
    }
    samples.sort_by(f64::total_cmp);
    let median = samples[2].max(1e-9);
    Ok(BenchResult {
        tasks,
        seconds: median,
        tasks_per_sec: (tasks as f64) / median,
        correct,
    })
}
