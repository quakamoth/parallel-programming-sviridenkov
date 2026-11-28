use std::str::FromStr;
use std::time::Instant;

pub const MERGE_SORT_THRESHOLD: usize = 4096;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Algorithm {
    Merge,
    Sample,
    Sequential,
}

impl FromStr for Algorithm {
    type Err = String;

    fn from_str(name: &str) -> Result<Self, Self::Err> {
        match name {
            "merge" => Ok(Self::Merge),
            "sample" => Ok(Self::Sample),
            "sequential" => Ok(Self::Sequential),
            _ => Err(format!("неизвестный алгоритм: {name}")),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Dataset {
    Random,
    Sorted,
    Reversed,
    Equal,
    FewUnique,
}

impl FromStr for Dataset {
    type Err = String;

    fn from_str(name: &str) -> Result<Self, Self::Err> {
        match name {
            "random" => Ok(Self::Random),
            "sorted" => Ok(Self::Sorted),
            "reversed" => Ok(Self::Reversed),
            "equal" => Ok(Self::Equal),
            "few-unique" => Ok(Self::FewUnique),
            _ => Err(format!("неизвестный набор: {name}")),
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Checksums {
    pub sum: u64,
    pub xor_value: u64,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct SortReport {
    pub sorted: bool,
    pub checksum_ok: bool,
    pub actual: Checksums,
    pub expected: Checksums,
}

#[derive(Clone, Copy, Debug)]
pub struct BenchmarkResult {
    pub elements: usize,
    pub seconds: f64,
    pub elements_per_sec: f64,
    pub sorted: bool,
    pub checksum_ok: bool,
}

struct XorShift64 {
    state: u64,
}

impl XorShift64 {
    fn new(seed: u64) -> Self {
        Self {
            state: if seed == 0 {
                0x9E3779B97F4A7C15
            } else {
                seed
            },
        }
    }

    fn next(&mut self) -> u64 {
        self.state ^= self.state << 13;
        self.state ^= self.state >> 7;
        self.state ^= self.state << 17;
        self.state
    }
}

fn spawn_depth(threads: usize) -> usize {
    if threads <= 1 {
        0
    } else {
        threads.ilog2() as usize
    }
}

fn parallel_for_mut<T, F>(items: &mut [T], function: F)
where
    F: Fn(usize, &mut T) + Sync,
    T: Send,
{
    let Some((first, rest)) = items.split_first_mut() else {
        return;
    };
    let function = &function;
    std::thread::scope(|scope| {
        for (offset, item) in rest.iter_mut().enumerate() {
            let index = offset + 1;
            scope.spawn(move || function(index, item));
        }
        function(0, first);
    });
}

fn parallel_ranges_mut<T, F>(data: &mut [T], offsets: &[usize], function: F)
where
    F: Fn(usize, &mut [T]) + Sync,
    T: Send,
{
    debug_assert!(offsets.len() >= 2);
    debug_assert_eq!(offsets[0], 0);
    debug_assert_eq!(*offsets.last().unwrap(), data.len());

    let first_length = offsets[1];
    let (first, mut rest) = data.split_at_mut(first_length);
    let function = &function;
    std::thread::scope(|scope| {
        for index in 1..offsets.len() - 1 {
            let length = offsets[index + 1] - offsets[index];
            let (range, tail) = rest.split_at_mut(length);
            rest = tail;
            scope.spawn(move || function(index, range));
        }
        function(0, first);
    });
}

fn merge_sort_range(data: &mut [u64], buffer: &mut [u64], depth: usize, max_depth: usize) {
    if data.len() <= MERGE_SORT_THRESHOLD || depth == max_depth {
        data.sort_unstable();
        return;
    }

    let middle = data.len() / 2;
    let (left, right) = data.split_at_mut(middle);
    let (left_buffer, right_buffer) = buffer.split_at_mut(middle);

    std::thread::scope(|scope| {
        scope.spawn(|| merge_sort_range(left, left_buffer, depth + 1, max_depth));
        merge_sort_range(right, right_buffer, depth + 1, max_depth);
    });

    let mut left_index = 0;
    let mut right_index = 0;
    let mut output = 0;
    while left_index < left.len() && right_index < right.len() {
        if left[left_index] <= right[right_index] {
            buffer[output] = left[left_index];
            left_index += 1;
        } else {
            buffer[output] = right[right_index];
            right_index += 1;
        }
        output += 1;
    }
    buffer[output..output + left.len() - left_index]
        .copy_from_slice(&left[left_index..]);
    output += left.len() - left_index;
    buffer[output..output + right.len() - right_index]
        .copy_from_slice(&right[right_index..]);
    data.copy_from_slice(buffer);
}

fn merge_sort(data: &mut [u64], threads: usize) {
    if threads <= 1 || data.len() <= MERGE_SORT_THRESHOLD {
        data.sort_unstable();
        return;
    }

    let mut buffer = vec![0_u64; data.len()];
    merge_sort_range(data, &mut buffer, 0, spawn_depth(threads));
}

fn sample_position(index: usize, length: usize, count: usize) -> usize {
    (((index as u128) * (length as u128) + (length / 2) as u128) / count as u128) as usize
}

fn sample_sort(data: &mut [u64], threads: usize) -> Result<(), String> {
    if data.len() <= 1 || threads <= 1 {
        data.sort_unstable();
        return Ok(());
    }

    let count = threads.min(data.len());
    let base = data.len() / count;
    let remainder = data.len() % count;
    let mut block_offsets = Vec::with_capacity(count + 1);
    block_offsets.push(0);
    for block in 0..count {
        let length = base + usize::from(block < remainder);
        block_offsets.push(block_offsets[block] + length);
    }

    parallel_ranges_mut(data, &block_offsets, |_, block| block.sort_unstable());

    let sample_count = count
        .checked_mul(count)
        .ok_or_else(|| "слишком большое число потоков для выборки PSRS".to_owned())?;
    let mut samples = Vec::with_capacity(sample_count);
    for block in 0..count {
        let length = block_offsets[block + 1] - block_offsets[block];
        for index in 0..count {
            samples.push(data[block_offsets[block] + sample_position(index, length, count)]);
        }
    }
    samples.sort_unstable();

    let splitters: Vec<u64> = (1..count)
        .map(|step| samples[step * count - 1])
        .collect();

    let mut boundaries = vec![vec![0_usize; count + 1]; count];
    let sorted_data: &[u64] = data;
    let offsets = &block_offsets;
    let splitters = &splitters;
    parallel_for_mut(&mut boundaries, |block, row| {
        row[0] = offsets[block];
        row[count] = offsets[block + 1];
        for bucket in 1..count {
            let first = row[bucket - 1];
            let last = offsets[block + 1];
            row[bucket] = first
                + sorted_data[first..last]
                    .partition_point(|&value| value <= splitters[bucket - 1]);
        }
    });

    let mut bucket_offsets = Vec::with_capacity(count + 1);
    bucket_offsets.push(0);
    for bucket in 0..count {
        let length = boundaries
            .iter()
            .map(|row| row[bucket + 1] - row[bucket])
            .sum::<usize>();
        bucket_offsets.push(bucket_offsets[bucket] + length);
    }
    if bucket_offsets[count] != data.len() {
        return Err("PSRS потерял элементы при разбиении".to_owned());
    }

    let mut output = vec![0_u64; data.len()];
    let boundaries = &boundaries;
    parallel_ranges_mut(&mut output, &bucket_offsets, |bucket, bucket_data| {
        let mut destination = 0;
        for block in 0..count {
            let first = boundaries[block][bucket];
            let last = boundaries[block][bucket + 1];
            let length = last - first;
            bucket_data[destination..destination + length]
                .copy_from_slice(&sorted_data[first..last]);
            destination += length;
        }
        bucket_data.sort_unstable();
    });

    data.copy_from_slice(&output);
    Ok(())
}

pub fn generate_dataset(n: usize, dataset: Dataset, seed: u64) -> Vec<u64> {
    let mut random = XorShift64::new(seed);
    (0..n)
        .map(|index| match dataset {
            Dataset::Random => random.next(),
            Dataset::Sorted => index as u64,
            Dataset::Reversed => (n - index) as u64,
            Dataset::Equal => 42,
            Dataset::FewUnique => random.next() % 8,
        })
        .collect()
}

pub fn sort_in_place(
    data: &mut [u64],
    algorithm: Algorithm,
    threads: usize,
) -> Result<(), String> {
    if threads == 0 {
        return Err("число потоков должно быть положительным".to_owned());
    }

    match algorithm {
        Algorithm::Merge => merge_sort(data, threads),
        Algorithm::Sample => sample_sort(data, threads)?,
        Algorithm::Sequential => data.sort_unstable(),
    }
    Ok(())
}

pub fn checksums(data: &[u64]) -> Checksums {
    data.iter().fold(Checksums::default(), |mut result, &value| {
        result.sum = result.sum.wrapping_add(value);
        result.xor_value ^= value;
        result
    })
}

pub fn is_sorted(data: &[u64]) -> bool {
    data.windows(2).all(|pair| pair[0] <= pair[1])
}

pub fn sort_and_check(
    data: &mut [u64],
    algorithm: Algorithm,
    threads: usize,
) -> Result<SortReport, String> {
    let expected = checksums(data);
    sort_in_place(data, algorithm, threads)?;
    let actual = checksums(data);
    Ok(SortReport {
        sorted: is_sorted(data),
        checksum_ok: actual == expected,
        actual,
        expected,
    })
}

pub fn benchmark(
    n: usize,
    threads: usize,
    algorithm: Algorithm,
    seed: u64,
    repeats: usize,
) -> Result<BenchmarkResult, String> {
    if threads == 0 {
        return Err("число потоков должно быть положительным".to_owned());
    }
    if repeats == 0 {
        return Err("число повторов должно быть положительным".to_owned());
    }

    let original = generate_dataset(n, Dataset::Random, seed);
    let expected = checksums(&original);
    let mut warmup = original.clone();
    let warmed = sort_and_check(&mut warmup, algorithm, threads)?;
    if !warmed.sorted || !warmed.checksum_ok {
        return Err("прогрев benchmark дал неверный результат".to_owned());
    }

    let mut measurements = Vec::with_capacity(repeats);
    for _ in 0..repeats {
        let mut data = original.clone();
        let start = Instant::now();
        sort_in_place(&mut data, algorithm, threads)?;
        let seconds = start.elapsed().as_secs_f64();
        measurements.push(seconds);

        if !is_sorted(&data) || checksums(&data) != expected {
            return Err("benchmark дал неверный результат".to_owned());
        }
    }
    measurements.sort_by(f64::total_cmp);
    let seconds = if repeats % 2 == 1 {
        measurements[repeats / 2]
    } else {
        (measurements[repeats / 2 - 1] + measurements[repeats / 2]) / 2.0
    };

    Ok(BenchmarkResult {
        elements: n,
        seconds,
        elements_per_sec: if seconds > 0.0 { n as f64 / seconds } else { 0.0 },
        sorted: true,
        checksum_ok: true,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn merge_threshold_and_spawn_depth_are_bounded() {
        assert!((2048..=16_384).contains(&MERGE_SORT_THRESHOLD));
        for (threads, expected) in [(1, 0), (2, 1), (3, 1), (8, 3), (17, 4)] {
            assert_eq!(spawn_depth(threads), expected);
        }

        for n in [MERGE_SORT_THRESHOLD, MERGE_SORT_THRESHOLD + 1] {
            let mut data = generate_dataset(n, Dataset::Random, 777);
            let report = sort_and_check(&mut data, Algorithm::Merge, 17).unwrap();
            assert!(report.sorted && report.checksum_ok);
        }
    }
}
