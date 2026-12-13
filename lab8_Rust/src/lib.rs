use std::hint::black_box;
use std::thread;
use std::time::Instant;

const CACHE_LINE_SIZE: usize = 64;
const MEASURED_RUNS: usize = 7;

#[repr(align(64))]
#[derive(Clone, Copy, Debug)]
struct U64Slot {
    value: u64,
}

#[repr(align(64))]
#[derive(Clone, Copy, Debug)]
struct DoubleSlot {
    sum: f64,
    compensation: f64,
}

const _: () = assert!(std::mem::align_of::<U64Slot>() >= CACHE_LINE_SIZE);
const _: () = assert!(std::mem::size_of::<U64Slot>() % CACHE_LINE_SIZE == 0);
const _: () = assert!(std::mem::align_of::<DoubleSlot>() >= CACHE_LINE_SIZE);
const _: () = assert!(std::mem::size_of::<DoubleSlot>() % CACHE_LINE_SIZE == 0);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ScanMode {
    Inclusive,
    Exclusive,
}

#[derive(Debug)]
pub struct ScanResult {
    pub values: Vec<u64>,
    pub checksum: u64,
    pub expected: u64,
    pub mismatches: usize,
}

#[derive(Clone, Copy, Debug)]
pub struct BenchmarkResult {
    pub seconds: f64,
    pub elements_per_sec: f64,
}

fn require_positive_threads(threads: usize) -> Result<(), String> {
    if threads == 0 {
        Err("число потоков должно быть больше нуля".into())
    } else {
        Ok(())
    }
}

fn worker_count(n: usize, threads: usize) -> Result<usize, String> {
    require_positive_threads(threads)?;
    Ok(if n == 0 { 0 } else { n.min(threads) })
}

fn block_range(n: usize, workers: usize, index: usize) -> (usize, usize) {
    let base = n / workers;
    let remainder = n % workers;
    let begin = index * base + index.min(remainder);
    let end = begin + base + usize::from(index < remainder);
    (begin, end)
}

fn kahan_add(sum: &mut f64, compensation: &mut f64, value: f64) {
    let adjusted = value - *compensation;
    let next = *sum + adjusted;
    *compensation = (next - *sum) - adjusted;
    *sum = next;
}

pub fn make_integer_data(n: usize) -> Vec<u64> {
    (0..n).map(|i| (i % 1000) as u64 + 1).collect()
}

pub fn make_float_data(n: usize) -> Vec<f64> {
    let mut data = vec![1.0; n];
    if n != 0 {
        data[0] = 1e16;
    }
    data
}

pub fn sequential_reduce(data: &[u64]) -> u64 {
    data.iter()
        .fold(0u64, |sum, &value| sum.wrapping_add(value))
}

pub fn sequential_reduce_float(data: &[f64]) -> f64 {
    data.iter().fold(0.0, |sum, &value| sum + value)
}

fn sum_float_block(block: &[f64], kahan: bool) -> DoubleSlot {
    if kahan {
        let mut sum = 0.0;
        let mut compensation = 0.0;
        for &value in block {
            kahan_add(&mut sum, &mut compensation, value);
        }
        DoubleSlot { sum, compensation }
    } else {
        DoubleSlot {
            sum: sequential_reduce_float(block),
            compensation: 0.0,
        }
    }
}

fn scan_block(input: &[u64], output: &mut [u64], mut local: u64, mode: ScanMode) {
    match mode {
        ScanMode::Inclusive => {
            for (in_val, out_val) in input.iter().zip(output.iter_mut()) {
                local = local.wrapping_add(*in_val);
                *out_val = local;
            }
        }
        ScanMode::Exclusive => {
            for (in_val, out_val) in input.iter().zip(output.iter_mut()) {
                *out_val = local;
                local = local.wrapping_add(*in_val);
            }
        }
    }
}

fn integer_block_sums(data: &[u64], threads: usize) -> Result<Vec<U64Slot>, String> {
    let workers = worker_count(data.len(), threads)?;
    if workers == 0 {
        return Ok(Vec::new());
    }

    let mut partials = vec![U64Slot { value: 0 }; workers];
    if workers == 1 {
        partials[0].value = sequential_reduce(data);
        return Ok(partials);
    }

    let (slot0, mut remaining) = partials.split_first_mut().expect("есть слот 0");
    let (begin0, end0) = block_range(data.len(), workers, 0);
    let block0 = &data[begin0..end0];
    thread::scope(|scope| {
        for index in 1..workers {
            let (slot, rest) = remaining.split_at_mut(1);
            remaining = rest;
            let (begin, end) = block_range(data.len(), workers, index);
            let block = &data[begin..end];
            scope.spawn(move || {
                slot[0].value = sequential_reduce(block);
            });
        }
        slot0.value = sequential_reduce(block0);
    });
    Ok(partials)
}

fn float_block_sums(data: &[f64], threads: usize, kahan: bool) -> Result<Vec<DoubleSlot>, String> {
    let workers = worker_count(data.len(), threads)?;
    if workers == 0 {
        return Ok(Vec::new());
    }

    let mut partials = vec![
        DoubleSlot {
            sum: 0.0,
            compensation: 0.0
        };
        workers
    ];
    if workers == 1 {
        partials[0] = sum_float_block(data, kahan);
        return Ok(partials);
    }

    let (slot0, mut remaining) = partials.split_first_mut().expect("есть слот 0");
    let (begin0, end0) = block_range(data.len(), workers, 0);
    let block0 = &data[begin0..end0];
    thread::scope(|scope| {
        for index in 1..workers {
            let (slot, rest) = remaining.split_at_mut(1);
            remaining = rest;
            let (begin, end) = block_range(data.len(), workers, index);
            let block = &data[begin..end];
            scope.spawn(move || {
                slot[0] = sum_float_block(block, kahan);
            });
        }
        *slot0 = sum_float_block(block0, kahan);
    });
    Ok(partials)
}

pub fn reduce_parallel(data: &[u64], threads: usize) -> Result<u64, String> {
    let partials = integer_block_sums(data, threads)?;
    Ok(partials
        .iter()
        .fold(0u64, |sum, slot| sum.wrapping_add(slot.value)))
}

pub fn reduce_parallel_float(data: &[f64], threads: usize, kahan: bool) -> Result<f64, String> {
    let partials = float_block_sums(data, threads, kahan)?;
    if !kahan {
        return Ok(partials.iter().fold(0.0, |sum, slot| sum + slot.sum));
    }

    let mut total = 0.0;
    let mut total_compensation = 0.0;
    for partial in partials {
        kahan_add(&mut total, &mut total_compensation, partial.sum);
        kahan_add(&mut total, &mut total_compensation, -partial.compensation);
    }
    Ok(total)
}

pub fn exact_float_sum(n: usize) -> f64 {
    if n == 0 { 0.0 } else { 1e16 + (n - 1) as f64 }
}

pub fn scan_parallel(
    input: &[u64],
    output: &mut [u64],
    threads: usize,
    mode: ScanMode,
) -> Result<(), String> {
    require_positive_threads(threads)?;
    if input.len() != output.len() {
        return Err("размеры входного и выходного массивов должны совпадать".into());
    }
    let workers = worker_count(input.len(), threads)?;
    if workers == 0 {
        return Ok(());
    }

    let mut partials = integer_block_sums(input, threads)?;

    let mut offset = 0u64;
    for partial in &mut partials {
        let block_sum = partial.value;
        partial.value = offset;
        offset = offset.wrapping_add(block_sum);
    }

    if workers == 1 {
        scan_block(input, output, partials[0].value, mode);
        return Ok(());
    }

    let (begin0, end0) = block_range(input.len(), workers, 0);
    let (out0, mut remaining) = output.split_at_mut(end0 - begin0);
    let block0 = &input[begin0..end0];
    let initial0 = partials[0].value;
    thread::scope(|scope| {
        for index in 1..workers {
            let (begin, end) = block_range(input.len(), workers, index);
            let (out, rest) = remaining.split_at_mut(end - begin);
            remaining = rest;
            let block = &input[begin..end];
            let initial = partials[index].value;
            scope.spawn(move || scan_block(block, out, initial, mode));
        }
        scan_block(block0, out0, initial0, mode);
    });
    Ok(())
}

pub fn scan_checked(input: &[u64], threads: usize, mode: ScanMode) -> Result<ScanResult, String> {
    let mut result = ScanResult {
        values: vec![0; input.len()],
        checksum: 0,
        expected: 0,
        mismatches: 0,
    };
    scan_parallel(input, &mut result.values, threads, mode)?;

    let mut running = 0u64;
    for i in 0..input.len() {
        let expected_value = match mode {
            ScanMode::Inclusive => {
                running = running.wrapping_add(input[i]);
                running
            }
            ScanMode::Exclusive => {
                let value = running;
                running = running.wrapping_add(input[i]);
                value
            }
        };
        result.checksum = result.checksum.wrapping_add(result.values[i]);
        result.expected = result.expected.wrapping_add(expected_value);
        if result.values[i] != expected_value {
            result.mismatches += 1;
        }
    }
    Ok(result)
}

fn median_seconds(samples: &mut [f64; MEASURED_RUNS]) -> f64 {
    samples.sort_by(f64::total_cmp);
    samples[MEASURED_RUNS / 2]
}

fn finish_benchmark(n: usize, seconds: f64) -> BenchmarkResult {
    BenchmarkResult {
        seconds,
        elements_per_sec: if seconds > 0.0 {
            n as f64 / seconds
        } else {
            0.0
        },
    }
}

fn measure_median<F: FnMut() -> Result<u64, String>>(
    n: usize,
    threads: usize,
    mut step: F,
) -> Result<BenchmarkResult, String> {
    require_positive_threads(threads)?;
    black_box(step()?);
    let mut samples = [0.0; MEASURED_RUNS];
    let mut sink = 0u64;
    for sample in &mut samples {
        let start = Instant::now();
        sink ^= black_box(step()?);
        *sample = start.elapsed().as_secs_f64();
    }
    black_box(sink);
    Ok(finish_benchmark(n, median_seconds(&mut samples)))
}

pub fn benchmark_reduce(data: &[u64], threads: usize) -> Result<BenchmarkResult, String> {
    measure_median(data.len(), threads, || reduce_parallel(data, threads))
}

pub fn benchmark_scan(data: &[u64], threads: usize) -> Result<BenchmarkResult, String> {
    require_positive_threads(threads)?;
    let mut output = vec![0; data.len()];
    measure_median(data.len(), threads, || {
        scan_parallel(data, &mut output, threads, ScanMode::Inclusive)?;
        black_box(&output);
        Ok(output.get(data.len() / 2).copied().unwrap_or(0))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn remainder_is_assigned_to_first_blocks() {
        assert_eq!(block_range(7, 3, 0), (0, 3));
        assert_eq!(block_range(7, 3, 1), (3, 5));
        assert_eq!(block_range(7, 3, 2), (5, 7));
        assert_eq!(block_range(2, 5, 4), (2, 2));
    }

    #[test]
    fn partial_slots_occupy_whole_cache_lines() {
        assert_eq!(std::mem::size_of::<U64Slot>(), 64);
        assert_eq!(std::mem::size_of::<DoubleSlot>(), 64);
    }

    #[test]
    fn empty_input_still_rejects_zero_threads() {
        assert!(reduce_parallel(&[], 0).is_err());
        assert!(reduce_parallel_float(&[], 0, true).is_err());
        assert!(scan_parallel(&[], &mut [], 0, ScanMode::Inclusive).is_err());
    }
}
