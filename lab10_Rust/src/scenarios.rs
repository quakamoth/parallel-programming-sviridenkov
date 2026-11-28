use crate::deque::{StealStatus, WorkStealingDeque};
use crate::scheduler::StartGate;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::thread;

pub const MAX_ITEMS: usize = 10_000_000;
pub const MAX_THIEVES: usize = 64;

#[derive(Clone, Debug)]
pub struct DequeReport {
    pub lifo: bool,
    pub empty_pop_null: bool,
    pub grew: bool,
    pub popped: usize,
    pub initial_capacity: usize,
    pub final_capacity: usize,
    pub retained_buffers: usize,
}

impl DequeReport {
    pub fn json(&self) -> String {
        format!(
            "{{\"lifo\":{},\"empty_pop_null\":{},\"grew\":{},\"popped\":{},\"initial_capacity\":{},\"final_capacity\":{},\"retained_buffers\":{}}}",
            self.lifo,
            self.empty_pop_null,
            self.grew,
            self.popped,
            self.initial_capacity,
            self.final_capacity,
            self.retained_buffers,
        )
    }
}

#[derive(Clone, Debug)]
pub struct StealReport {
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

impl StealReport {
    pub fn json(&self) -> String {
        format!(
            "{{\"pushed\":{},\"retrieved\":{},\"sum\":{},\"expected_sum\":{},\"xor\":{},\"expected_xor\":{},\"steals\":{},\"aborts\":{},\"attempts\":{},\"unique\":{},\"duplicates\":{},\"thieves\":{},\"correct\":{}}}",
            self.pushed,
            self.retrieved,
            self.sum,
            self.expected_sum,
            self.xor_value,
            self.expected_xor,
            self.steals,
            self.aborts,
            self.attempts,
            self.unique,
            self.duplicates,
            self.thieves,
            self.correct,
        )
    }
}

pub fn run_deque(operations: usize) -> Result<DequeReport, String> {
    if operations > MAX_ITEMS {
        return Err("operations: не более 10000000".into());
    }
    let queue = WorkStealingDeque::new(16);
    let initial_capacity = queue.capacity();
    let (lifo, popped, empty_pop_null, grew) = unsafe {
        for value in 1..=operations {
            queue.push(value as u64);
        }

        let mut lifo = true;
        let mut popped = 0;
        for expected in (1..=operations).rev() {
            match queue.pop() {
                Some(value) if value == expected as u64 => {}
                _ => lifo = false,
            }
            popped += 1;
        }
        let empty_pop_null = queue.pop().is_none();
        let grew = queue.growth_count() != 0;
        (lifo, popped, empty_pop_null, grew)
    };
    Ok(DequeReport {
        lifo,
        empty_pop_null,
        grew,
        popped,
        initial_capacity,
        final_capacity: queue.capacity(),
        retained_buffers: unsafe { queue.retained_buffers() },
    })
}

#[repr(C, align(64))]
struct StealStats {
    sum: AtomicU64,
    _pad_sum: [u8; 56],
    xor_value: AtomicU64,
    _pad_xor: [u8; 56],
    completed: AtomicUsize,
    _pad_completed: [u8; 56],
    unique: AtomicUsize,
    _pad_unique: [u8; 56],
    duplicates: AtomicUsize,
    _pad_duplicates: [u8; 56],
    pushed: AtomicUsize,
}

impl StealStats {
    fn new() -> Self {
        Self {
            sum: AtomicU64::new(0),
            _pad_sum: [0; 56],
            xor_value: AtomicU64::new(0),
            _pad_xor: [0; 56],
            completed: AtomicUsize::new(0),
            _pad_completed: [0; 56],
            unique: AtomicUsize::new(0),
            _pad_unique: [0; 56],
            duplicates: AtomicUsize::new(0),
            _pad_duplicates: [0; 56],
            pushed: AtomicUsize::new(0),
        }
    }
}

pub fn run_steal(thieves: usize, items: usize) -> Result<StealReport, String> {
    if thieves > MAX_THIEVES {
        return Err("thieves: не более 64".into());
    }
    if items > MAX_ITEMS {
        return Err("items: не более 10000000".into());
    }

    let queue = WorkStealingDeque::new(16);
    let seen = (0..items).map(|_| AtomicU8::new(0)).collect::<Vec<_>>();
    let stats = StealStats::new();
    let done = AtomicBool::new(false);
    let gate = StartGate::new();

    let execute = |id: usize| {
        match seen[id - 1].compare_exchange(0, 1, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => {
                stats.unique.fetch_add(1, Ordering::Relaxed);
            }
            Err(_) => {
                stats.duplicates.fetch_add(1, Ordering::Relaxed);
            }
        }
        stats.sum.fetch_add(id as u64, Ordering::Relaxed);
        stats.xor_value.fetch_xor(id as u64, Ordering::Relaxed);
        stats.completed.fetch_add(1, Ordering::Release);
    };

    let result: Result<(), String> = thread::scope(|scope| {
        for index in 0..thieves {
            match thread::Builder::new()
                .name(format!("thief-{index}"))
                .spawn_scoped(scope, || {
                    gate.arrive_and_wait();
                    while !done.load(Ordering::Acquire) {
                        if stats.completed.load(Ordering::Acquire) >= items {
                            break;
                        }
                        let result = queue.steal();
                        if result.status == StealStatus::Success {
                            execute(result.value.expect("успешная кража") as usize);
                        } else {
                            thread::yield_now();
                        }
                    }
                }) {
                Ok(_) => {}
                Err(error) => {
                    done.store(true, Ordering::Release);
                    gate.cancel();
                    return Err(format!("не удалось запустить вора: {error}"));
                }
            }
        }
        gate.open_when(thieves);

        unsafe {
            for id in 1..=items {
                queue.push(id as u64);
                stats.pushed.fetch_add(1, Ordering::Release);
                if id & 1 != 0 {
                    if let Some(value) = queue.pop() {
                        execute(value as usize);
                    }
                }
            }
            while let Some(value) = queue.pop() {
                execute(value as usize);
            }
        }
        done.store(true, Ordering::Release);
        Ok(())
    });
    result?;

    let count = items as u64;
    let expected_sum = count * (count + 1) / 2;
    let mut expected_xor = 0u64;
    for id in 1..=items {
        expected_xor ^= id as u64;
    }
    let sum = stats.sum.load(Ordering::Relaxed);
    let xor_value = stats.xor_value.load(Ordering::Relaxed);
    let retrieved = stats.completed.load(Ordering::Relaxed);
    let unique = stats.unique.load(Ordering::Relaxed);
    let duplicates = stats.duplicates.load(Ordering::Relaxed);
    let correct = stats.pushed.load(Ordering::Relaxed) == items
        && retrieved == items
        && unique == items
        && duplicates == 0
        && sum == expected_sum
        && xor_value == expected_xor
        && queue.empty();

    Ok(StealReport {
        pushed: items,
        retrieved,
        sum,
        expected_sum,
        xor_value,
        expected_xor,
        steals: queue.successful_steals(),
        aborts: queue.aborted_steals(),
        attempts: queue.steal_attempts(),
        unique,
        duplicates,
        thieves,
        correct,
    })
}
