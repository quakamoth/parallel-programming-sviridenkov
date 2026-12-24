use std::mem::size_of;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::Instant;

pub const MIN_CHUNK: usize = 256;

const GOLDEN: u64 = 0x9E3779B97F4A7C15;
const MIX1: u64 = 0xBF58476D1CE4E5B9;
const MIX2: u64 = 0x94D049BB133111EB;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Schedule {
    Static,
    Dynamic,
    Guided,
}

#[derive(Clone, Debug, Default)]
pub struct RunResult {
    pub values: Vec<u64>,
    pub items: Vec<usize>,
    pub checksum: u64,
    pub seconds: f64,
    pub min_items: usize,
    pub max_items: usize,
}

#[derive(Clone, Debug, Default)]
pub struct Measurement {
    pub checksum: u64,
    pub seconds: f64,
}

#[repr(align(64))]
#[derive(Clone, Copy, Debug, Default)]
struct WorkerStats {
    checksum: u64,
    items: usize,
}

#[repr(align(64))]
struct Cursor {
    next: AtomicUsize,
}

#[derive(Clone, Copy)]
struct OutputPtr(*mut u64);

// SAFETY: `OutputPtr` передаётся воркерам внутри `thread::scope`, которые пишут
// строго в непересекающиеся диапазоны `[begin, end)` в пределах `output: &mut [u64]`.
unsafe impl Send for OutputPtr {}

impl OutputPtr {
    fn new(pointer: *mut u64) -> Self {
        Self(pointer)
    }

    /// # Safety
    /// `index` должен лежать в пределах буфера и не пересекаться с записями других потоков.
    unsafe fn write(&self, index: usize, value: u64) {
        debug_assert!(index < (isize::MAX as usize) / size_of::<u64>());
        // SAFETY: контракт метода гарантирует валидный непересекающийся слот `index`.
        unsafe {
            self.0.add(index).write(value);
        }
    }
}

pub fn schedule_name(schedule: Schedule) -> &'static str {
    match schedule {
        Schedule::Static => "static",
        Schedule::Dynamic => "dynamic",
        Schedule::Guided => "guided",
    }
}

pub fn parse_schedule(name: &str) -> Result<Schedule, String> {
    match name {
        "static" => Ok(Schedule::Static),
        "dynamic" => Ok(Schedule::Dynamic),
        "guided" => Ok(Schedule::Guided),
        _ => Err(format!("неизвестная стратегия: {name}")),
    }
}

fn validate_n(n: usize) -> Result<(), String> {
    if n > usize::MAX / 63 {
        return Err("n слишком велик".into());
    }
    Ok(())
}

fn validate_threads(threads: usize) -> Result<(), String> {
    if threads == 0 {
        return Err("число потоков должно быть больше нуля".into());
    }
    if threads > isize::MAX as usize / size_of::<WorkerStats>() {
        return Err("threads слишком велик".into());
    }
    Ok(())
}

fn alloc_vec<T: Clone>(len: usize, value: T, name: &str) -> Result<Vec<T>, String> {
    let mut values = Vec::new();
    values
        .try_reserve_exact(len)
        .map_err(|_| format!("не удалось выделить память для {name}"))?;
    values.resize(len, value);
    Ok(values)
}

#[inline]
fn rounds_for<const SKEW: bool>(i: usize, n: usize) -> u64 {
    if SKEW {
        1 + (63 * i as u64) / n as u64
    } else {
        16
    }
}

#[inline]
fn mix(mut state: u64, rounds: u64) -> u64 {
    for _ in 0..rounds {
        state = state.wrapping_add(GOLDEN);
        let mut z = state;
        z = (z ^ (z >> 30)).wrapping_mul(MIX1);
        z = (z ^ (z >> 27)).wrapping_mul(MIX2);
        state = z ^ (z >> 31);
    }
    state
}

fn process_range<const SKEW: bool>(
    output: OutputPtr,
    begin: usize,
    end: usize,
    n: usize,
    stats: &mut WorkerStats,
) {
    let mut checksum = 0u64;
    for i in begin..end {
        let value = mix(i as u64 + 1, rounds_for::<SKEW>(i, n));
        // SAFETY: планировщик (static/dynamic/guided) раздаёт потокам непересекающиеся
        // полуинтервалы `[begin, end)` в пределах `0..n`.
        unsafe {
            output.write(i, value);
        }
        checksum = checksum.wrapping_add(value);
    }
    stats.checksum = stats.checksum.wrapping_add(checksum);
    stats.items += end - begin;
}

fn worker<const SKEW: bool>(
    id: usize,
    n: usize,
    threads: usize,
    schedule: Schedule,
    output: OutputPtr,
    cursor: &Cursor,
    stats: &mut WorkerStats,
) {
    match schedule {
        Schedule::Static => {
            let base = n / threads;
            let remainder = n % threads;
            let begin = id * base + id.min(remainder);
            let end = begin + base + usize::from(id < remainder);
            process_range::<SKEW>(output, begin, end, n, stats);
        }
        Schedule::Dynamic => loop {
            let begin = cursor.next.fetch_add(MIN_CHUNK, Ordering::Relaxed);
            if begin >= n {
                break;
            }
            let end = begin + (n - begin).min(MIN_CHUNK);
            process_range::<SKEW>(output, begin, end, n, stats);
        },
        Schedule::Guided => loop {
            let mut begin = cursor.next.load(Ordering::Relaxed);
            let end = loop {
                if begin >= n {
                    return;
                }
                let chunk = MIN_CHUNK.max((n - begin) / threads / 2);
                let next = begin + (n - begin).min(chunk);
                match cursor.next.compare_exchange_weak(
                    begin,
                    next,
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => break next,
                    Err(actual) => begin = actual,
                }
            };
            process_range::<SKEW>(output, begin, end, n, stats);
        },
    }
}

fn run_workers<const SKEW: bool>(
    n: usize,
    threads: usize,
    schedule: Schedule,
    output: &mut [u64],
    stats: &mut [WorkerStats],
) -> Result<(), String> {
    debug_assert_eq!(output.len(), n);
    debug_assert_eq!(stats.len(), threads);
    let output = OutputPtr::new(output.as_mut_ptr());
    let cursor = Cursor {
        next: AtomicUsize::new(0),
    };

    if threads == 1 {
        worker::<SKEW>(0, n, threads, schedule, output, &cursor, &mut stats[0]);
        return Ok(());
    }

    let (first, rest) = stats
        .split_first_mut()
        .ok_or_else(|| "нет рабочего потока 0".to_string())?;

    thread::scope(|scope| -> Result<(), String> {
        for (id, slot) in (1usize..).zip(rest.iter_mut()) {
            let cursor = &cursor;
            thread::Builder::new()
                .name(format!("lab7-{id}"))
                .spawn_scoped(scope, move || {
                    worker::<SKEW>(id, n, threads, schedule, output, cursor, slot);
                })
                .map_err(|error| format!("не удалось создать поток {id}: {error}"))?;
        }
        worker::<SKEW>(0, n, threads, schedule, output, &cursor, first);
        Ok(())
    })
}

pub fn reference_checksum(n: usize, skew: bool) -> Result<u64, String> {
    validate_n(n)?;
    let mut checksum = 0u64;
    for i in 0..n {
        let rounds = if skew { rounds_for::<true>(i, n) } else { 16 };
        checksum = checksum.wrapping_add(mix(i as u64 + 1, rounds));
    }
    Ok(checksum)
}

pub fn parallel_map(
    n: usize,
    threads: usize,
    schedule: Schedule,
    skew: bool,
) -> Result<RunResult, String> {
    validate_n(n)?;
    validate_threads(threads)?;

    let mut values = alloc_vec(n, 0, "выходного массива")?;
    let mut items = alloc_vec(threads, 0, "items")?;
    let mut stats = alloc_vec(threads, WorkerStats::default(), "статистики потоков")?;

    if n == 0 {
        return Ok(RunResult {
            values,
            items,
            ..RunResult::default()
        });
    }

    let start = Instant::now();
    if skew {
        run_workers::<true>(n, threads, schedule, &mut values, &mut stats)?;
    } else {
        run_workers::<false>(n, threads, schedule, &mut values, &mut stats)?;
    }
    let seconds = start.elapsed().as_secs_f64();

    let mut checksum = 0u64;
    let mut total = 0usize;
    for (id, stat) in stats.iter().enumerate() {
        items[id] = stat.items;
        checksum = checksum.wrapping_add(stat.checksum);
        total += stat.items;
    }
    if total != n {
        return Err("расписание потеряло или повторило элементы".into());
    }
    let min_items = *items.iter().min().expect("число потоков должно быть > 0");
    let max_items = *items.iter().max().expect("число потоков должно быть > 0");

    Ok(RunResult {
        values,
        items,
        checksum,
        seconds,
        min_items,
        max_items,
    })
}

fn median(mut samples: Vec<f64>) -> f64 {
    samples.sort_unstable_by(f64::total_cmp);
    samples[samples.len() / 2]
}

pub fn measure_median(
    n: usize,
    threads: usize,
    schedule: Schedule,
    skew: bool,
    repetitions: usize,
) -> Result<Measurement, String> {
    if repetitions == 0 {
        return Err("число повторов должно быть больше нуля".into());
    }
    let warmup = parallel_map(n, threads, schedule, skew)?;
    let mut samples = Vec::new();
    samples
        .try_reserve_exact(repetitions)
        .map_err(|_| "не удалось выделить память для измерений".to_string())?;
    for _ in 0..repetitions {
        let run = parallel_map(n, threads, schedule, skew)?;
        if run.checksum != warmup.checksum {
            return Err("checksum изменился между прогонами".into());
        }
        samples.push(run.seconds);
    }
    Ok(Measurement {
        checksum: warmup.checksum,
        seconds: median(samples),
    })
}
