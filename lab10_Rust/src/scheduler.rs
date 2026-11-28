use crate::deque::{StealResult, StealStatus, WorkStealingDeque};
use crate::spinlock::SharedQueue;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::thread;
use std::time::Instant;

pub const SEQUENTIAL_THRESHOLD: u32 = 20;
pub const MAX_THREADS: usize = 256;
const MAX_FIB: u32 = 93;
const STEAL_ATTEMPTS: usize = 4;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SchedulerMode {
    WorkStealing,
    Shared,
}

impl SchedulerMode {
    pub fn name(self) -> &'static str {
        match self {
            Self::WorkStealing => "ws",
            Self::Shared => "shared",
        }
    }
}

#[derive(Clone, Debug)]
pub struct SchedulerReport {
    pub result: u64,
    pub expected: u64,
    pub tasks: u64,
    pub expected_tasks: u64,
    pub steals: u64,
    pub aborts: u64,
    pub attempts: u64,
    pub pending: u64,
    pub max_per_worker: u64,
    pub min_per_worker: u64,
    pub threads: usize,
    pub per_worker: Vec<u64>,
    pub mode: SchedulerMode,
    pub correct: bool,
}

impl SchedulerReport {
    pub fn json(&self) -> String {
        let mut out = String::new();
        write!(
            out,
            "{{\"result\":{},\"expected\":{},\"tasks\":{},\"expected_tasks\":{},\"steals\":{},\"aborts\":{},\"attempts\":{},\"pending\":{},\"max_per_worker\":{},\"min_per_worker\":{},\"threads\":{},\"mode\":\"{}\",\"per_worker\":[",
            self.result,
            self.expected,
            self.tasks,
            self.expected_tasks,
            self.steals,
            self.aborts,
            self.attempts,
            self.pending,
            self.max_per_worker,
            self.min_per_worker,
            self.threads,
            self.mode.name(),
        )
        .expect("запись в String не fail");
        for (index, count) in self.per_worker.iter().enumerate() {
            if index != 0 {
                out.push(',');
            }
            write!(out, "{count}").expect("запись в String не fail");
        }
        writeln!(out, "],\"correct\":{}}}", self.correct).expect("запись в String не fail");
        out.trim_end_matches('\n').to_owned()
    }
}

#[derive(Clone, Debug)]
pub struct BenchmarkReport {
    pub tasks: u64,
    pub seconds: f64,
    pub tasks_per_sec: f64,
    pub correct: bool,
    pub steals: u64,
    pub threads: usize,
    pub mode: SchedulerMode,
}

impl BenchmarkReport {
    pub fn json(&self) -> String {
        format!(
            "{{\"tasks\":{},\"seconds\":{},\"tasks_per_sec\":{},\"correct\":{},\"steals\":{},\"threads\":{},\"mode\":\"{}\"}}",
            self.tasks,
            self.seconds,
            self.tasks_per_sec,
            self.correct,
            self.steals,
            self.threads,
            self.mode.name(),
        )
    }
}

#[derive(Clone, Debug)]
pub struct BenchmarkPairReport {
    pub ws: BenchmarkReport,
    pub shared: BenchmarkReport,
    pub rounds: usize,
    pub paired_wins: usize,
    pub speedup: f64,
}

pub(crate) fn validate_threads(threads: usize) -> Result<(), String> {
    if threads == 0 || threads > MAX_THREADS {
        return Err("threads: ожидалось от 1 до 256".into());
    }
    Ok(())
}

fn validate_fib(n: u32, threads: usize) -> Result<(), String> {
    validate_threads(threads)?;
    if n > MAX_FIB {
        return Err("n: fib(94) и выше не помещаются в uint64".into());
    }
    Ok(())
}

pub fn fibonacci_sequential(n: u32) -> u64 {
    assert!(n <= MAX_FIB, "n: fib(94) и выше не помещаются в uint64");
    if n <= 1 {
        return u64::from(n);
    }
    let mut previous = 0u64;
    let mut current = 1u64;
    for _ in 2..=n {
        let next = previous + current;
        previous = current;
        current = next;
    }
    current
}

pub fn fibonacci_expected(n: u32) -> u64 {
    fibonacci_sequential(n)
}

pub fn fibonacci_task_count(n: u32) -> u64 {
    assert!(n <= MAX_FIB, "n: fib(94) и выше не помещаются в uint64");
    let mut current = 1u64;
    let mut previous = 1u64;
    for _ in (SEQUENTIAL_THRESHOLD + 1)..=n {
        let next = 1 + current + previous;
        previous = current;
        current = next;
    }
    current
}

#[derive(Clone, Copy)]
struct FibonacciTask {
    n: u32,
}

#[repr(align(64))]
struct WorkerStats {
    executed: AtomicU64,
    result: AtomicU64,
    steals: AtomicU64,
    aborts: AtomicU64,
    attempts: AtomicU64,
    empty_steals: AtomicU64,
}

impl WorkerStats {
    fn new() -> Self {
        Self {
            executed: AtomicU64::new(0),
            result: AtomicU64::new(0),
            steals: AtomicU64::new(0),
            aborts: AtomicU64::new(0),
            attempts: AtomicU64::new(0),
            empty_steals: AtomicU64::new(0),
        }
    }
}

struct WorkerState {
    queue: Option<WorkStealingDeque>,
    stats: Box<WorkerStats>,
}

impl WorkerState {
    fn new(mode: SchedulerMode) -> Self {
        Self {
            queue: (mode == SchedulerMode::WorkStealing).then(|| WorkStealingDeque::new(16)),
            stats: Box::new(WorkerStats::new()),
        }
    }
}

#[repr(C, align(64))]
struct SchedulerCounters {
    startup_ready: AtomicUsize,
    _pad_ready: [u8; 56],
    startup_done: AtomicBool,
    _pad_done: [u8; 63],
    pending: AtomicU64,
    _pad_pending: [u8; 56],
}

#[repr(C, align(64))]
pub(crate) struct StartGate {
    ready: AtomicUsize,
    _pad_ready: [u8; 56],
    go: AtomicBool,
    _pad_go: [u8; 63],
}

impl StartGate {
    pub(crate) fn new() -> Self {
        Self {
            ready: AtomicUsize::new(0),
            _pad_ready: [0; 56],
            go: AtomicBool::new(false),
            _pad_go: [0; 63],
        }
    }

    pub(crate) fn arrive_and_wait(&self) {
        self.ready.fetch_add(1, Ordering::AcqRel);
        while !self.go.load(Ordering::Acquire) {
            thread::yield_now();
        }
    }

    pub(crate) fn open_when(&self, participants: usize) {
        while self.ready.load(Ordering::Acquire) != participants {
            thread::yield_now();
        }
        self.go.store(true, Ordering::Release);
    }

    pub(crate) fn cancel(&self) {
        self.go.store(true, Ordering::Release);
    }
}

struct FibScheduler {
    n: u32,
    mode: SchedulerMode,
    workers: Vec<WorkerState>,
    shared: SharedQueue,
    startup_enabled: bool,
    counters: SchedulerCounters,
}

impl FibScheduler {
    fn new(n: u32, threads: usize, mode: SchedulerMode) -> Result<Self, String> {
        validate_fib(n, threads)?;
        Ok(Self {
            n,
            mode,
            workers: (0..threads).map(|_| WorkerState::new(mode)).collect(),
            shared: SharedQueue::new(),
            startup_enabled: threads > 1 && fibonacci_task_count(n) >= threads as u64,
            counters: SchedulerCounters {
                startup_ready: AtomicUsize::new(0),
                _pad_ready: [0; 56],
                startup_done: AtomicBool::new(false),
                _pad_done: [0; 63],
                pending: AtomicU64::new(0),
                _pad_pending: [0; 56],
            },
        })
    }

    fn run(&self) -> Result<SchedulerReport, String> {
        self.counters.pending.fetch_add(1, Ordering::AcqRel);
        self.submit(FibonacciTask { n: self.n }, 0);

        if self.workers.len() == 1 {
            self.worker_loop(0);
        } else {
            let gate = StartGate::new();
            thread::scope(|scope| -> Result<(), String> {
                for index in 1..self.workers.len() {
                    let gate_ref = &gate;
                    if let Err(error) = thread::Builder::new()
                        .name(format!("fib-{index}"))
                        .spawn_scoped(scope, move || {
                            gate_ref.arrive_and_wait();
                            self.worker_loop(index);
                        })
                    {
                        self.counters.pending.store(0, Ordering::Release);
                        self.counters.startup_done.store(true, Ordering::Release);
                        gate.cancel();
                        return Err(format!("не удалось запустить поток: {error}"));
                    }
                }
                gate.open_when(self.workers.len() - 1);
                self.worker_loop(0);
                Ok(())
            })?;
        }

        Ok(self.make_report())
    }

    fn make_report(&self) -> SchedulerReport {
        let mut report = SchedulerReport {
            result: 0,
            expected: fibonacci_expected(self.n),
            tasks: 0,
            expected_tasks: fibonacci_task_count(self.n),
            steals: 0,
            aborts: 0,
            attempts: 0,
            pending: self.counters.pending.load(Ordering::Acquire),
            max_per_worker: 0,
            min_per_worker: u64::MAX,
            threads: self.workers.len(),
            per_worker: Vec::with_capacity(self.workers.len()),
            mode: self.mode,
            correct: false,
        };
        for worker in &self.workers {
            let count = worker.stats.executed.load(Ordering::Relaxed);
            report.tasks += count;
            report.result += worker.stats.result.load(Ordering::Relaxed);
            report.steals += worker.stats.steals.load(Ordering::Relaxed);
            report.aborts += worker.stats.aborts.load(Ordering::Relaxed);
            report.attempts += worker.stats.attempts.load(Ordering::Relaxed);
            report.max_per_worker = report.max_per_worker.max(count);
            report.min_per_worker = report.min_per_worker.min(count);
            report.per_worker.push(count);
        }
        report.correct = report.result == report.expected
            && report.tasks == report.expected_tasks
            && report.pending == 0;
        report
    }

    fn submit(&self, task: FibonacciTask, worker: usize) {
        match self.mode {
            SchedulerMode::WorkStealing => {
                unsafe {
                    self.workers[worker]
                        .queue
                        .as_ref()
                        .expect("очередь work-stealing")
                        .push(u64::from(task.n))
                }
            }
            SchedulerMode::Shared => self.shared.push(u64::from(task.n)),
        }
    }

    fn execute(&self, task: FibonacciTask, worker: usize) {
        if task.n <= SEQUENTIAL_THRESHOLD {
            self.workers[worker]
                .stats
                .result
                .fetch_add(fibonacci_sequential(task.n), Ordering::Relaxed);
            self.counters.pending.fetch_sub(1, Ordering::AcqRel);
            return;
        }
        self.counters.pending.fetch_add(1, Ordering::AcqRel);
        let first = u64::from(task.n - 1);
        let second = u64::from(task.n - 2);
        match self.mode {
            SchedulerMode::WorkStealing => {
                unsafe {
                    self.workers[worker]
                        .queue
                        .as_ref()
                        .expect("очередь work-stealing")
                        .push_pair(first, second)
                }
            }
            SchedulerMode::Shared => {
                self.submit(FibonacciTask { n: task.n - 1 }, worker);
                self.submit(FibonacciTask { n: task.n - 2 }, worker);
            }
        }
    }

    fn next_task(&self, worker: usize, random: &mut u64) -> Option<FibonacciTask> {
        if self.mode == SchedulerMode::WorkStealing {
            if let Some(value) = unsafe {
                self.workers[worker]
                    .queue
                    .as_ref()
                    .expect("очередь work-stealing")
                    .pop()
            } {
                return Some(FibonacciTask { n: value as u32 });
            }
            if self.workers.len() == 1 {
                return None;
            }
            let victim_count = self.workers.len() - 1;
            let stats = &self.workers[worker].stats;
            for _ in 0..STEAL_ATTEMPTS {
                let value = next_random(random);
                let offset = if victim_count.is_power_of_two() {
                    value & (victim_count as u64 - 1)
                } else {
                    ((value >> 32) * victim_count as u64) >> 32
                } as usize;
                let victim = if offset >= worker { offset + 1 } else { offset };
                let queue = self.workers[victim]
                    .queue
                    .as_ref()
                    .expect("очередь work-stealing");
                if queue.empty() {
                    stats.empty_steals.fetch_add(1, Ordering::Relaxed);
                    continue;
                }
                stats.attempts.fetch_add(1, Ordering::Relaxed);
                let result: StealResult = queue.steal();
                match result.status {
                    StealStatus::Success => {
                        stats.steals.fetch_add(1, Ordering::Relaxed);
                        return result.value.map(|n| FibonacciTask { n: n as u32 });
                    }
                    StealStatus::Empty => {
                        stats.empty_steals.fetch_add(1, Ordering::Relaxed);
                    }
                    StealStatus::Abort => {
                        stats.aborts.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }
            None
        } else {
            self.shared.pop().map(|n| FibonacciTask { n: n as u32 })
        }
    }

    fn execute_task(&self, task: FibonacciTask, worker: usize) {
        self.execute(task, worker);
        self.workers[worker]
            .stats
            .executed
            .fetch_add(1, Ordering::Relaxed);
    }

    fn startup_round(&self, index: usize, random: &mut u64) {
        while self.counters.pending.load(Ordering::Acquire) != 0 {
            if let Some(task) = self.next_task(index, random) {
                self.execute_task(task, index);
                break;
            }
            thread::yield_now();
        }
        if self.counters.startup_ready.fetch_add(1, Ordering::AcqRel) + 1 == self.workers.len() {
            self.counters.startup_done.store(true, Ordering::Release);
        }
        while !self.counters.startup_done.load(Ordering::Acquire) {
            thread::yield_now();
        }
    }

    fn worker_loop(&self, index: usize) {
        let mut random =
            0x9E37_79B9_7F4A_7C15u64 ^ (index as u64 + 1).wrapping_mul(0xD1B5_4A32_D192_ED03);
        if self.startup_enabled {
            self.startup_round(index, &mut random);
        }
        loop {
            if self.counters.pending.load(Ordering::Acquire) == 0 {
                return;
            }
            if let Some(task) = self.next_task(index, &mut random) {
                self.execute_task(task, index);
            } else if self.counters.pending.load(Ordering::Acquire) == 0 {
                return;
            } else {
                thread::yield_now();
            }
        }
    }
}

fn next_random(state: &mut u64) -> u64 {
    let mut value = *state;
    value ^= value << 12;
    value ^= value >> 25;
    value ^= value << 27;
    *state = value;
    value.wrapping_mul(0x2545_F491_4F6C_DD1D)
}

pub fn run_fib(n: u32, threads: usize, mode: SchedulerMode) -> Result<SchedulerReport, String> {
    FibScheduler::new(n, threads, mode)?.run()
}

fn median(samples: &mut [(f64, SchedulerReport)]) -> (f64, SchedulerReport) {
    samples.sort_by(|left, right| left.0.total_cmp(&right.0));
    samples[samples.len() / 2].clone()
}

fn benchmark_report(sample: (f64, SchedulerReport)) -> BenchmarkReport {
    let (seconds, scheduler) = sample;
    BenchmarkReport {
        tasks: scheduler.tasks,
        seconds,
        tasks_per_sec: if seconds > 0.0 {
            scheduler.tasks as f64 / seconds
        } else {
            0.0
        },
        correct: scheduler.correct,
        steals: scheduler.steals,
        threads: scheduler.threads,
        mode: scheduler.mode,
    }
}

pub fn benchmark_fib(
    n: u32,
    threads: usize,
    mode: SchedulerMode,
) -> Result<BenchmarkReport, String> {
    let warmup = run_fib(n, threads, mode)?;
    if !warmup.correct {
        return Err("прогрев bench вернул неверный результат".into());
    }
    let mut samples = Vec::with_capacity(5);
    for _ in 0..5 {
        let start = Instant::now();
        let report = run_fib(n, threads, mode)?;
        let seconds = start.elapsed().as_secs_f64();
        if !report.correct {
            return Err("измерение bench вернуло неверный результат".into());
        }
        samples.push((seconds, report));
    }
    Ok(benchmark_report(median(&mut samples)))
}

pub fn benchmark_pair(
    n: u32,
    threads: usize,
    rounds: usize,
) -> Result<BenchmarkPairReport, String> {
    if rounds == 0 {
        return Err("rounds: ожидалось положительное число".into());
    }
    if !run_fib(n, threads, SchedulerMode::WorkStealing)?.correct
        || !run_fib(n, threads, SchedulerMode::Shared)?.correct
    {
        return Err("прогрев парного benchmark вернул неверный результат".into());
    }

    let mut ws_samples = Vec::with_capacity(rounds);
    let mut shared_samples = Vec::with_capacity(rounds);
    let mut paired_wins = 0;
    for round in 0..rounds {
        let mut pair = [(SchedulerMode::WorkStealing, 0.0); 2];
        let order = if round % 2 == 0 {
            [SchedulerMode::WorkStealing, SchedulerMode::Shared]
        } else {
            [SchedulerMode::Shared, SchedulerMode::WorkStealing]
        };
        for (mode, slot) in order.into_iter().zip(pair.iter_mut()) {
            let start = Instant::now();
            let report = run_fib(n, threads, mode)?;
            slot.0 = mode;
            slot.1 = start.elapsed().as_secs_f64();
            if !report.correct {
                return Err("парный benchmark вернул неверный результат".into());
            }
            match mode {
                SchedulerMode::WorkStealing => ws_samples.push((slot.1, report)),
                SchedulerMode::Shared => shared_samples.push((slot.1, report)),
            }
        }
        let ws_seconds = pair
            .iter()
            .find(|(mode, _)| *mode == SchedulerMode::WorkStealing)
            .expect("ws-замер")
            .1;
        let shared_seconds = pair
            .iter()
            .find(|(mode, _)| *mode == SchedulerMode::Shared)
            .expect("shared-замер")
            .1;
        if ws_seconds < shared_seconds {
            paired_wins += 1;
        }
    }

    let ws = benchmark_report(median(&mut ws_samples));
    let shared = benchmark_report(median(&mut shared_samples));
    let speedup = if ws.seconds > 0.0 {
        shared.seconds / ws.seconds
    } else {
        f64::INFINITY
    };
    Ok(BenchmarkPairReport {
        ws,
        shared,
        rounds,
        paired_wins,
        speedup,
    })
}
