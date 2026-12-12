use crate::executor::{Executor, block_on};
use crate::future_promise::{FutureError, promise_pair};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::Instant;

pub const MAX_THREADS: usize = 256;
const GOLDEN: u64 = 0x9E37_79B9_7F4A_7C15;
const MIX1: u64 = 0xBF58_476D_1CE4_E5B9;
const MIX2: u64 = 0x94D0_49BB_1331_11EB;

#[derive(Clone, Debug)]
pub struct FutureReport {
    pub waiters: usize,
    pub expected_waiters: usize,
    pub all_got_value: bool,
    pub second_set_refused: bool,
    pub error_propagated: bool,
}

impl FutureReport {
    pub fn json(&self) -> String {
        format!(
            r#"{{"waiters":{},"expected_waiters":{},"all_got_value":{},"second_set_refused":{},"error_propagated":{}}}"#,
            self.waiters,
            self.expected_waiters,
            self.all_got_value,
            self.second_set_refused,
            self.error_propagated
        )
    }
}

#[derive(Clone, Debug)]
pub struct ChainReport {
    pub result: u64,
    pub expected: u64,
    pub depth: u64,
    pub seconds: f64,
}

impl ChainReport {
    pub fn json(&self) -> String {
        format!(
            r#"{{"result":{},"expected":{},"depth":{},"seconds":{:.6}}}"#,
            self.result, self.expected, self.depth, self.seconds
        )
    }
}

#[derive(Clone, Debug)]
pub struct ParallelReport {
    pub sum: u64,
    pub expected: u64,
    pub tasks: u64,
    pub peak_concurrency: usize,
    pub threads: usize,
    pub seconds: f64,
}

impl ParallelReport {
    pub fn json(&self) -> String {
        format!(
            r#"{{"sum":{},"expected":{},"tasks":{},"peak_concurrency":{},"threads":{},"seconds":{:.6}}}"#,
            self.sum,
            self.expected,
            self.tasks,
            self.peak_concurrency,
            self.threads,
            self.seconds
        )
    }
}

#[derive(Clone, Debug)]
pub struct ErrorReport {
    pub propagated: bool,
    pub depth: u64,
    pub message: String,
}

impl ErrorReport {
    pub fn json(&self) -> String {
        format!(
            r#"{{"propagated":{},"depth":{},"message":"{}"}}"#,
            self.propagated,
            self.depth,
            json_escape(&self.message)
        )
    }
}

#[derive(Clone, Debug)]
pub struct BenchReport {
    pub tasks: u64,
    pub seconds: f64,
    pub tasks_per_sec: f64,
    pub correct: bool,
}

impl BenchReport {
    pub fn json(&self) -> String {
        format!(
            r#"{{"tasks":{},"seconds":{:.6},"tasks_per_sec":{:.6},"correct":{}}}"#,
            self.tasks, self.seconds, self.tasks_per_sec, self.correct
        )
    }
}

fn json_escape(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                out.push_str(&format!("\\u{:04x}", c as u32));
            }
            c => out.push(c),
        }
    }
    out
}

pub fn splitmix64_task(index: u64) -> u64 {
    let mut state = index;
    for _ in 0..64 {
        state = state.wrapping_add(GOLDEN);
        let mut z = state;
        z = (z ^ (z >> 30)).wrapping_mul(MIX1);
        z = (z ^ (z >> 27)).wrapping_mul(MIX2);
        state = z ^ (z >> 31);
    }
    state
}

pub fn expected_parallel_sum(tasks: u64) -> u64 {
    let mut sum = 0u64;
    for i in 1..=tasks {
        sum = sum.wrapping_add(splitmix64_task(i));
    }
    sum
}

/// В Rust рекурсивное async-будущее должно быть упаковано в Box::pin, иначе размер типа бесконечен,
/// а глубина цепочки ограничена размером стека потока при вложенных вызовах poll().
pub fn chain_future(depth: u64) -> Pin<Box<dyn Future<Output = u64> + Send>> {
    Box::pin(async move {
        if depth == 0 {
            0
        } else {
            chain_future(depth - 1).await + 1
        }
    })
}

pub fn error_future(
    depth: u64,
    message: &'static str,
) -> Pin<Box<dyn Future<Output = Result<u64, String>> + Send>> {
    Box::pin(async move {
        if depth == 0 {
            Err(message.to_string())
        } else {
            let v = error_future(depth - 1, message).await?;
            Ok(v + 1)
        }
    })
}

struct ConcurrencyTracker {
    active: AtomicUsize,
    peak: AtomicUsize,
}

impl ConcurrencyTracker {
    fn new() -> Self {
        Self {
            active: AtomicUsize::new(0),
            peak: AtomicUsize::new(0),
        }
    }

    fn enter(&self) {
        let cur = self.active.fetch_add(1, Ordering::AcqRel) + 1;
        let mut obs = self.peak.load(Ordering::Relaxed);
        while cur > obs {
            match self
                .peak
                .compare_exchange_weak(obs, cur, Ordering::AcqRel, Ordering::Relaxed)
            {
                Ok(_) => break,
                Err(actual) => obs = actual,
            }
        }
    }

    fn leave(&self) {
        self.active.fetch_sub(1, Ordering::Release);
    }
}

fn execute_parallel_batch(tasks: u64, threads: usize) -> Result<(u64, usize), String> {
    if threads == 0 || threads > MAX_THREADS {
        return Err(format!("threads должно быть от 1 до {MAX_THREADS}"));
    }
    if tasks == 0 {
        return Ok((0, 0));
    }

    let exec = Executor::new(threads);
    let tracker = Arc::new(ConcurrencyTracker::new());

    // Сначала планируем все задачи пачкой в очередь исполнителя, и только потом ждём завершения.
    let handles = exec.spawn_batch((1..=tasks).map(|i| {
        let tr = Arc::clone(&tracker);
        async move {
            tr.enter();
            let val = splitmix64_task(i);
            tr.leave();
            val
        }
    }));

    let mut sum = 0u64;
    for handle in handles {
        let val = handle.get().map_err(|e| e.to_string())?;
        sum = sum.wrapping_add(val);
    }
    Ok((sum, tracker.peak.load(Ordering::Acquire)))
}

pub fn run_future_scenario(waiters: usize) -> Result<FutureReport, String> {
    if waiters > 4096 {
        return Err("waiters не должен превышать 4096".into());
    }
    const EXPECTED: u64 = 0x1234_5678_9ABC_DEF0;

    let (mut promise, future) = promise_pair::<u64>();
    let ready = Arc::new((Mutex::new(0usize), Condvar::new()));

    let mut handles = Vec::with_capacity(waiters);
    for _ in 0..waiters {
        let f = future.clone();
        let r = Arc::clone(&ready);
        handles.push(thread::spawn(move || {
            {
                let (lock, cv) = &*r;
                let mut count = lock.lock().unwrap();
                *count += 1;
                if *count == waiters {
                    cv.notify_one();
                }
            }
            f.get()
        }));
    }

    if waiters > 0 {
        let (lock, cv) = &*ready;
        let mut count = lock.lock().unwrap();
        while *count < waiters {
            count = cv.wait(count).unwrap();
        }
    }

    promise
        .set_value(EXPECTED)
        .map_err(|e| format!("первая установка promise не удалась: {e}"))?;
    let second_refused = matches!(
        promise.set_value(EXPECTED + 1),
        Err(FutureError::AlreadySatisfied)
    );

    let mut got_count = 0usize;
    let mut all_ok = true;
    for h in handles {
        match h.join() {
            Ok(Ok(v)) if v == EXPECTED => got_count += 1,
            _ => all_ok = false,
        }
    }
    if future.get().ok() != Some(EXPECTED) {
        all_ok = false;
    }

    let (mut err_p, err_f) = promise_pair::<u64>();
    let setter = thread::spawn(move || {
        let _ = err_p.set_error("promise error");
    });
    let error_propagated = matches!(
        err_f.get(),
        Err(FutureError::Failed(ref msg)) if msg == "promise error"
    );
    let _ = setter.join();

    Ok(FutureReport {
        waiters: got_count,
        expected_waiters: waiters,
        all_got_value: all_ok,
        second_set_refused: second_refused,
        error_propagated,
    })
}

pub fn run_chain_scenario(depth: u64) -> ChainReport {
    let t0 = Instant::now();
    let result = block_on(chain_future(depth));
    let seconds = t0.elapsed().as_secs_f64();
    ChainReport {
        result,
        expected: depth,
        depth,
        seconds,
    }
}

pub fn run_parallel_scenario(tasks: u64, threads: usize) -> Result<ParallelReport, String> {
    let t0 = Instant::now();
    let (sum, peak) = execute_parallel_batch(tasks, threads)?;
    let seconds = t0.elapsed().as_secs_f64();
    let expected = expected_parallel_sum(tasks);
    Ok(ParallelReport {
        sum,
        expected,
        tasks,
        peak_concurrency: peak,
        threads,
        seconds,
    })
}

pub fn run_error_scenario(depth: u64) -> ErrorReport {
    const MSG: &str = "error at chain bottom";
    match block_on(error_future(depth, MSG)) {
        Ok(_) => ErrorReport {
            propagated: false,
            depth,
            message: String::new(),
        },
        Err(msg) => ErrorReport {
            propagated: msg == MSG,
            depth,
            message: msg,
        },
    }
}

pub fn run_bench_scenario(tasks: u64, threads: usize) -> Result<BenchReport, String> {
    if threads == 0 || threads > MAX_THREADS {
        return Err(format!("threads должно быть от 1 до {MAX_THREADS}"));
    }
    let expected = expected_parallel_sum(tasks);
    let (warm_sum, _) = execute_parallel_batch(tasks, threads)?;
    let mut correct = warm_sum == expected;

    const RUNS: usize = 5;
    let mut samples = Vec::with_capacity(RUNS);
    for _ in 0..RUNS {
        let t0 = Instant::now();
        let (sum, _) = execute_parallel_batch(tasks, threads)?;
        let dt = t0.elapsed().as_secs_f64();
        if sum != expected {
            correct = false;
        }
        samples.push(dt);
    }
    samples.sort_by(|a, b| a.total_cmp(b));
    let median = samples[RUNS / 2].max(1e-9);
    let tasks_per_sec = tasks as f64 / median;

    Ok(BenchReport {
        tasks,
        seconds: median,
        tasks_per_sec,
        correct,
    })
}
