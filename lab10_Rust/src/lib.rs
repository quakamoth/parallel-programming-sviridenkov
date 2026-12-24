pub mod deque;

pub use deque::{StealResult, StealStatus, WorkStealingDeque};

use deque::CacheLine;
use std::cell::UnsafeCell;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::thread;
use std::time::Instant;

pub const SEQUENTIAL_THRESHOLD: u32 = 20;
pub const MAX_THREADS: usize = 256;
pub const MAX_THIEVES: usize = 64;
pub const MAX_ITEMS: usize = 10_000_000;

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
pub struct DequeCheck {
    pub lifo: bool,
    pub empty_pop_null: bool,
    pub grew: bool,
    pub popped: usize,
    pub initial_capacity: usize,
    pub final_capacity: usize,
    pub retained_buffers: usize,
}

#[derive(Clone, Debug)]
pub struct StealCheck {
    pub pushed: usize,
    pub retrieved: usize,
    pub sum: u64,
    pub expected_sum: u64,
    pub xor_value: u64,
    pub expected_xor: u64,
    pub steals: usize,
    pub aborts: usize,
    pub attempts: usize,
    pub unique: usize,
    pub duplicates: usize,
    pub thieves: usize,
    pub correct: bool,
}

#[derive(Clone, Debug)]
pub struct FibResult {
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

#[derive(Clone, Debug)]
pub struct FibBench {
    pub tasks: u64,
    pub seconds: f64,
    pub tasks_per_sec: f64,
    pub correct: bool,
    pub steals: u64,
    pub threads: usize,
    pub mode: SchedulerMode,
}

#[derive(Clone, Debug)]
pub struct BenchPair {
    pub ws: FibBench,
    pub shared: FibBench,
    pub rounds: usize,
    pub paired_wins: usize,
    pub speedup: f64,
}

pub struct SpinLock<T> {
    locked: CacheLine<AtomicBool>,
    data: UnsafeCell<T>,
}

// SAFETY: `SpinLock<T>` сериализует любой доступ к `data` через атомарный флаг `locked`.
unsafe impl<T: Send> Sync for SpinLock<T> {}
// SAFETY: владение `SpinLock<T>` можно передавать между потоками при `T: Send`.
unsafe impl<T: Send> Send for SpinLock<T> {}

impl<T> SpinLock<T> {
    pub fn new(value: T) -> Self {
        Self {
            locked: CacheLine(AtomicBool::new(false)),
            data: UnsafeCell::new(value),
        }
    }

    pub fn with_lock<R>(&self, f: impl FnOnce(&mut T) -> R) -> R {
        let mut spins = 0u32;
        while self
            .locked
            .compare_exchange_weak(false, true, Ordering::Acquire, Ordering::Relaxed)
            .is_err()
        {
            while self.locked.load(Ordering::Relaxed) {
                spins += 1;
                if spins == 64 {
                    thread::yield_now();
                    spins = 0;
                }
            }
        }
        struct Unlock<'a>(&'a AtomicBool);
        impl Drop for Unlock<'_> {
            fn drop(&mut self) {
                self.0.store(false, Ordering::Release);
            }
        }
        let _guard = Unlock(&self.locked.0);
        // SAFETY: `self.locked` захвачен текущим потоком и освободится в `Unlock::drop`.
        f(unsafe { &mut *self.data.get() })
    }
}

struct SharedQueue {
    tasks: SpinLock<VecDeque<u32>>,
}

impl SharedQueue {
    fn new() -> Self {
        Self {
            tasks: SpinLock::new(VecDeque::new()),
        }
    }

    fn push(&self, task: u32) {
        self.tasks.with_lock(|q| q.push_back(task));
    }

    fn push_pair(&self, a: u32, b: u32) {
        self.tasks.with_lock(|q| {
            q.push_back(a);
            q.push_back(b);
        });
    }

    fn pop(&self) -> Option<u32> {
        self.tasks.with_lock(|q| q.pop_front())
    }
}

pub fn fib_seq(n: u32) -> u64 {
    assert!(n <= 93, "fib(n) переполняет u64 при n > 93");
    if n == 0 {
        return 0;
    }
    let (mut a, mut b) = (0u64, 1u64);
    for _ in 1..n {
        (a, b) = (b, a + b);
    }
    b
}

pub fn fib_task_count(n: u32) -> u64 {
    assert!(n <= 93, "fib(n) переполняет u64 при n > 93");
    let (mut a, mut b) = (1u64, 1u64);
    for _ in (SEQUENTIAL_THRESHOLD + 1)..=n {
        (a, b) = (b, 1 + a + b);
    }
    b
}

#[repr(align(64))]
#[derive(Default)]
struct WorkerStats {
    executed: AtomicU64,
    result: AtomicU64,
    steals: AtomicU64,
    aborts: AtomicU64,
    attempts: AtomicU64,
}

struct FibScheduler {
    n: u32,
    mode: SchedulerMode,
    queues: Vec<WorkStealingDeque>,
    stats: Vec<WorkerStats>,
    shared: SharedQueue,
    startup: bool,
    startup_ready: CacheLine<AtomicUsize>,
    startup_done: CacheLine<AtomicBool>,
    pending: CacheLine<AtomicU64>,
}

impl FibScheduler {
    fn new(n: u32, threads: usize, mode: SchedulerMode) -> Result<Self, String> {
        if threads == 0 || threads > MAX_THREADS {
            return Err(format!("число потоков должно быть в [1, {MAX_THREADS}]"));
        }
        if n > 93 {
            return Err("fib(n) переполняет u64 при n > 93".into());
        }
        let queues = if mode == SchedulerMode::WorkStealing {
            (0..threads).map(|_| WorkStealingDeque::new(16)).collect()
        } else {
            Vec::new()
        };
        let stats = (0..threads).map(|_| WorkerStats::default()).collect();
        Ok(Self {
            n,
            mode,
            queues,
            stats,
            shared: SharedQueue::new(),
            startup: threads > 1 && fib_task_count(n) >= threads as u64,
            startup_ready: CacheLine(AtomicUsize::new(0)),
            startup_done: CacheLine(AtomicBool::new(false)),
            pending: CacheLine(AtomicU64::new(0)),
        })
    }

    fn execute(&self, n: u32, w: usize) {
        if n <= SEQUENTIAL_THRESHOLD {
            self.stats[w].result.fetch_add(fib_seq(n), Ordering::Relaxed);
            self.pending.fetch_sub(1, Ordering::AcqRel);
            return;
        }
        // Резервируем до публикации потомков.
        self.pending.fetch_add(1, Ordering::AcqRel);
        match self.mode {
            // SAFETY: каждый поток `w` работает со своим деком `queues[w]` как единственный владелец.
            SchedulerMode::WorkStealing => unsafe {
                self.queues[w].push_pair(u64::from(n - 1), u64::from(n - 2));
            },
            SchedulerMode::Shared => self.shared.push_pair(n - 1, n - 2),
        }
    }

    fn next_task(&self, w: usize, rng: &mut u64) -> Option<u32> {
        if self.mode == SchedulerMode::Shared {
            return self.shared.pop();
        }
        // SAFETY: `queues[w]` принадлежит исключительно воркеру `w`.
        if let Some(v) = unsafe { self.queues[w].pop() } {
            return Some(v as u32);
        }
        let n_workers = self.queues.len();
        if n_workers == 1 {
            return None;
        }
        for _ in 0..4 {
            *rng ^= *rng << 13;
            *rng ^= *rng >> 7;
            *rng ^= *rng << 17;
            let mut idx = (*rng as usize) % (n_workers - 1);
            if idx >= w {
                idx += 1;
            }
            if self.queues[idx].empty() {
                continue;
            }
            self.stats[w].attempts.fetch_add(1, Ordering::Relaxed);
            let res = self.queues[idx].steal();
            match res.status {
                StealStatus::Success => {
                    self.stats[w].steals.fetch_add(1, Ordering::Relaxed);
                    return res.value.map(|v| v as u32);
                }
                StealStatus::Abort => {
                    self.stats[w].aborts.fetch_add(1, Ordering::Relaxed);
                }
                StealStatus::Empty => {}
            }
        }
        None
    }

    fn worker_loop(&self, idx: usize) {
        let mut rng = 0x9E37_79B9_7F4A_7C15u64 ^ (idx as u64 + 1).wrapping_mul(0xD1B5_4A32_D192_ED03);
        // Барьер холодного старта: даёт всем воркерам успеть подключиться на коротких деревьях.
        if self.startup {
            while self.pending.load(Ordering::Acquire) != 0 {
                if let Some(t) = self.next_task(idx, &mut rng) {
                    self.execute(t, idx);
                    self.stats[idx].executed.fetch_add(1, Ordering::Relaxed);
                    break;
                }
                thread::yield_now();
            }
            if self.startup_ready.fetch_add(1, Ordering::AcqRel) + 1 == self.stats.len() {
                self.startup_done.store(true, Ordering::Release);
            }
            while !self.startup_done.load(Ordering::Acquire) {
                thread::yield_now();
            }
        }

        while self.pending.load(Ordering::Acquire) != 0 {
            if let Some(t) = self.next_task(idx, &mut rng) {
                self.execute(t, idx);
                self.stats[idx].executed.fetch_add(1, Ordering::Relaxed);
            } else {
                thread::yield_now();
            }
        }
    }

    fn run(&self) -> FibResult {
        self.pending.fetch_add(1, Ordering::AcqRel);
        match self.mode {
            // SAFETY: рабочие потоки ещё не запущены, главный поток единственный владелец `queues[0]`.
            SchedulerMode::WorkStealing => unsafe { self.queues[0].push(u64::from(self.n)) },
            SchedulerMode::Shared => self.shared.push(self.n),
        }

        if self.stats.len() == 1 {
            self.worker_loop(0);
        } else {
            thread::scope(|s| {
                for i in 1..self.stats.len() {
                    s.spawn(move || self.worker_loop(i));
                }
                self.worker_loop(0);
            });
        }

        let expected = fib_seq(self.n);
        let expected_tasks = fib_task_count(self.n);
        let pending = self.pending.load(Ordering::Acquire);
        let mut per_worker = Vec::with_capacity(self.stats.len());
        let (mut tasks, mut result, mut steals, mut aborts, mut attempts) = (0, 0, 0, 0, 0);
        let (mut max_w, mut min_w) = (0u64, u64::MAX);
        for st in &self.stats {
            let cnt = st.executed.load(Ordering::Relaxed);
            tasks += cnt;
            result += st.result.load(Ordering::Relaxed);
            steals += st.steals.load(Ordering::Relaxed);
            aborts += st.aborts.load(Ordering::Relaxed);
            attempts += st.attempts.load(Ordering::Relaxed);
            max_w = max_w.max(cnt);
            min_w = min_w.min(cnt);
            per_worker.push(cnt);
        }
        let correct = result == expected && tasks == expected_tasks && pending == 0;
        FibResult {
            result,
            expected,
            tasks,
            expected_tasks,
            steals,
            aborts,
            attempts,
            pending,
            max_per_worker: max_w,
            min_per_worker: min_w,
            threads: self.stats.len(),
            per_worker,
            mode: self.mode,
            correct,
        }
    }
}

pub fn check_deque(operations: usize) -> Result<DequeCheck, String> {
    if operations > MAX_ITEMS {
        return Err(format!("число операций должно быть <= {MAX_ITEMS}"));
    }
    let q = WorkStealingDeque::new(16);
    let init_cap = q.capacity();
    let mut lifo = true;
    // SAFETY: однопоточный тест — единственный владелец дека `q`.
    unsafe {
        for v in 1..=operations {
            q.push(v as u64);
        }
        for exp in (1..=operations).rev() {
            lifo &= q.pop() == Some(exp as u64);
        }
        Ok(DequeCheck {
            lifo,
            empty_pop_null: q.pop().is_none(),
            grew: q.growth_count() != 0,
            popped: operations,
            initial_capacity: init_cap,
            final_capacity: q.capacity(),
            retained_buffers: q.retained_buffers(),
        })
    }
}

pub fn check_steal(thieves: usize, items: usize) -> Result<StealCheck, String> {
    if thieves > MAX_THIEVES || items > MAX_ITEMS {
        return Err("число воров или элементов вне допустимого диапазона".into());
    }
    let q = WorkStealingDeque::new(16);
    let seen: Vec<_> = (0..items).map(|_| AtomicU8::new(0)).collect();
    let sum = CacheLine(AtomicU64::new(0));
    let xr = CacheLine(AtomicU64::new(0));
    let completed = CacheLine(AtomicUsize::new(0));
    let unique = CacheLine(AtomicUsize::new(0));
    let dupes = CacheLine(AtomicUsize::new(0));
    let pushed = CacheLine(AtomicUsize::new(0));
    let done = AtomicBool::new(false);

    let execute = |id: usize| {
        if seen[id - 1].compare_exchange(0, 1, Ordering::AcqRel, Ordering::Acquire).is_ok() {
            unique.fetch_add(1, Ordering::Relaxed);
        } else {
            dupes.fetch_add(1, Ordering::Relaxed);
        }
        sum.fetch_add(id as u64, Ordering::Relaxed);
        xr.fetch_xor(id as u64, Ordering::Relaxed);
        completed.fetch_add(1, Ordering::Release);
    };

    let ready = AtomicUsize::new(0);
    thread::scope(|s| {
        for _ in 0..thieves {
            s.spawn(|| {
                ready.fetch_add(1, Ordering::Release);
                while !done.load(Ordering::Acquire) {
                    if completed.load(Ordering::Acquire) >= items {
                        break;
                    }
                    let res = q.steal();
                    if res.status == StealStatus::Success
                        && let Some(val) = res.value
                    {
                        execute(val as usize);
                    } else {
                        thread::yield_now();
                    }
                }
            });
        }
        while ready.load(Ordering::Acquire) < thieves {
            thread::yield_now();
        }
        // SAFETY: поток-владелец единственный вызывает `push`/`pop` на `q`; воры вызывают только `steal`.
        unsafe {
            for id in 1..=items {
                q.push(id as u64);
                pushed.fetch_add(1, Ordering::Release);
                if id & 1 != 0 {
                    if let Some(v) = q.pop() {
                        execute(v as usize);
                    }
                }
            }
            while let Some(v) = q.pop() {
                execute(v as usize);
            }
        }
        done.store(true, Ordering::Release);
    });

    let cnt = items as u64;
    let exp_sum = if cnt % 2 == 0 {
        (cnt / 2).wrapping_mul(cnt.wrapping_add(1))
    } else {
        (cnt.wrapping_add(1) / 2).wrapping_mul(cnt)
    };
    let exp_xor = match cnt & 3 {
        0 => cnt,
        1 => 1,
        2 => cnt.wrapping_add(1),
        _ => 0,
    };
    let (p, c, u, d) = (
        pushed.load(Ordering::Relaxed),
        completed.load(Ordering::Relaxed),
        unique.load(Ordering::Relaxed),
        dupes.load(Ordering::Relaxed),
    );
    let (s, x) = (sum.load(Ordering::Relaxed), xr.load(Ordering::Relaxed));

    Ok(StealCheck {
        pushed: p,
        retrieved: c,
        sum: s,
        expected_sum: exp_sum,
        xor_value: x,
        expected_xor: exp_xor,
        steals: q.successful_steals(),
        aborts: q.aborted_steals(),
        attempts: q.steal_attempts(),
        unique: u,
        duplicates: d,
        thieves,
        correct: p == items && c == items && u == items && d == 0 && s == exp_sum && x == exp_xor && q.empty(),
    })
}

pub fn run_fib(n: u32, threads: usize, mode: SchedulerMode) -> Result<FibResult, String> {
    Ok(FibScheduler::new(n, threads, mode)?.run())
}

fn to_bench(sec: f64, r: &FibResult) -> FibBench {
    FibBench {
        tasks: r.tasks,
        seconds: sec,
        tasks_per_sec: if sec > 0.0 { r.tasks as f64 / sec } else { 0.0 },
        correct: r.correct,
        steals: r.steals,
        threads: r.threads,
        mode: r.mode,
    }
}

pub fn bench_fib(n: u32, threads: usize, mode: SchedulerMode) -> Result<FibBench, String> {
    if !run_fib(n, threads, mode)?.correct {
        return Err("прогрев бенчмарка не прошёл".into());
    }
    let mut samples = Vec::with_capacity(5);
    for _ in 0..5 {
        let t0 = Instant::now();
        let r = run_fib(n, threads, mode)?;
        let sec = t0.elapsed().as_secs_f64();
        if !r.correct {
            return Err("прогон бенчмарка завершился с ошибкой".into());
        }
        samples.push((sec, r));
    }
    samples.sort_by(|a, b| a.0.total_cmp(&b.0));
    let (sec, ref r) = samples[2];
    Ok(to_bench(sec, r))
}

pub fn benchmark_pair(n: u32, threads: usize, rounds: usize) -> Result<BenchPair, String> {
    if rounds == 0 {
        return Err("число раундов должно быть больше нуля".into());
    }
    if !run_fib(n, threads, SchedulerMode::WorkStealing)?.correct
        || !run_fib(n, threads, SchedulerMode::Shared)?.correct
    {
        return Err("прогрев парного бенчмарка не прошёл".into());
    }

    let (mut ws_s, mut sh_s) = (Vec::with_capacity(rounds), Vec::with_capacity(rounds));
    let mut wins = 0;
    for round in 0..rounds {
        let modes = if round % 2 == 0 {
            [SchedulerMode::WorkStealing, SchedulerMode::Shared]
        } else {
            [SchedulerMode::Shared, SchedulerMode::WorkStealing]
        };
        let mut secs = [0.0f64; 2];
        for (i, &m) in modes.iter().enumerate() {
            let t0 = Instant::now();
            let r = run_fib(n, threads, m)?;
            secs[i] = t0.elapsed().as_secs_f64();
            if !r.correct {
                return Err("прогон парного бенчмарка завершился с ошибкой".into());
            }
            match m {
                SchedulerMode::WorkStealing => ws_s.push((secs[i], r)),
                SchedulerMode::Shared => sh_s.push((secs[i], r)),
            }
        }
        let (ws_t, sh_t) = if modes[0] == SchedulerMode::WorkStealing {
            (secs[0], secs[1])
        } else {
            (secs[1], secs[0])
        };
        if ws_t < sh_t {
            wins += 1;
        }
    }
    ws_s.sort_by(|a, b| a.0.total_cmp(&b.0));
    sh_s.sort_by(|a, b| a.0.total_cmp(&b.0));
    let ws = to_bench(ws_s[rounds / 2].0, &ws_s[rounds / 2].1);
    let shared = to_bench(sh_s[rounds / 2].0, &sh_s[rounds / 2].1);
    let speedup = if ws.seconds > 0.0 { shared.seconds / ws.seconds } else { f64::INFINITY };
    Ok(BenchPair { ws, shared, rounds, paired_wins: wins, speedup })
}
