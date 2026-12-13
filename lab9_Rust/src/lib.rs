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

fn next_xorshift64(state: &mut u64) -> u64 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state
}

fn spawn_depth(threads: usize) -> usize {
    if threads <= 1 { 0 } else { threads.ilog2() as usize }
}

fn parallel_for_mut<T: Send>(items: &mut [T], f: impl Fn(usize, &mut T) + Sync) {
    let Some((first, rest)) = items.split_first_mut() else {
        return;
    };
    let f = &f;
    std::thread::scope(|s| {
        for (i, item) in rest.iter_mut().enumerate() {
            s.spawn(move || f(i + 1, item));
        }
        f(0, first);
    });
}

fn parallel_ranges_mut<T: Send>(data: &mut [T], offsets: &[usize], f: impl Fn(usize, &mut [T]) + Sync) {
    let (first, mut rest) = data.split_at_mut(offsets[1]);
    let f = &f;
    std::thread::scope(|s| {
        for i in 1..offsets.len() - 1 {
            let (chunk, tail) = rest.split_at_mut(offsets[i + 1] - offsets[i]);
            rest = tail;
            s.spawn(move || f(i, chunk));
        }
        f(0, first);
    });
}

fn merge_sort_range(data: &mut [u64], buf: &mut [u64], depth: usize, max_depth: usize) {
    if data.len() <= MERGE_SORT_THRESHOLD || depth == max_depth {
        data.sort_unstable();
        return;
    }
    let mid = data.len() / 2;
    let (left, right) = data.split_at_mut(mid);
    let (lbuf, rbuf) = buf.split_at_mut(mid);

    std::thread::scope(|s| {
        s.spawn(|| merge_sort_range(left, lbuf, depth + 1, max_depth));
        merge_sort_range(right, rbuf, depth + 1, max_depth);
    });

    let (mut li, mut ri, mut out) = (0, 0, 0);
    while li < left.len() && ri < right.len() {
        if left[li] <= right[ri] {
            buf[out] = left[li];
            li += 1;
        } else {
            buf[out] = right[ri];
            ri += 1;
        }
        out += 1;
    }
    buf[out..out + left.len() - li].copy_from_slice(&left[li..]);
    out += left.len() - li;
    buf[out..out + right.len() - ri].copy_from_slice(&right[ri..]);
    data.copy_from_slice(buf);
}

fn sample_sort(data: &mut [u64], threads: usize) -> Result<(), String> {
    if data.len() <= 1 || threads <= 1 {
        data.sort_unstable();
        return Ok(());
    }
    let count = threads.min(data.len());
    let (base, rem) = (data.len() / count, data.len() % count);
    let mut offsets = Vec::with_capacity(count + 1);
    offsets.push(0);
    for b in 0..count {
        offsets.push(offsets[b] + base + usize::from(b < rem));
    }

    parallel_ranges_mut(data, &offsets, |_, blk| blk.sort_unstable());

    let sample_count = count.checked_mul(count).ok_or("too many threads for PSRS")?;
    let mut samples = Vec::with_capacity(sample_count);
    for b in 0..count {
        let len = offsets[b + 1] - offsets[b];
        for i in 0..count {
            let pos = (((i as u128) * (len as u128) + (len / 2) as u128) / count as u128) as usize;
            samples.push(data[offsets[b] + pos]);
        }
    }
    samples.sort_unstable();

    let splitters: Vec<u64> = (1..count).map(|k| samples[k * count - 1]).collect();
    let mut bounds = vec![vec![0usize; count + 1]; count];
    let src: &[u64] = data;
    parallel_for_mut(&mut bounds, |b, row| {
        row[0] = offsets[b];
        row[count] = offsets[b + 1];
        for k in 1..count {
            let lo = row[k - 1];
            row[k] = lo + src[lo..offsets[b + 1]].partition_point(|&x| x <= splitters[k - 1]);
        }
    });

    let mut bucket_offsets = Vec::with_capacity(count + 1);
    bucket_offsets.push(0);
    for k in 0..count {
        bucket_offsets.push(bucket_offsets[k] + bounds.iter().map(|r| r[k + 1] - r[k]).sum::<usize>());
    }

    let mut out = vec![0u64; data.len()];
    parallel_ranges_mut(&mut out, &bucket_offsets, |k, dst| {
        let mut pos = 0;
        for row in &bounds {
            let seg = &src[row[k]..row[k + 1]];
            dst[pos..pos + seg.len()].copy_from_slice(seg);
            pos += seg.len();
        }
        dst.sort_unstable();
    });
    data.copy_from_slice(&out);
    Ok(())
}

pub fn generate_dataset(n: usize, dataset: Dataset, seed: u64) -> Vec<u64> {
    let mut state = if seed == 0 { 0x9E3779B97F4A7C15 } else { seed };
    (0..n)
        .map(|i| match dataset {
            Dataset::Random => next_xorshift64(&mut state),
            Dataset::Sorted => i as u64,
            Dataset::Reversed => (n - i) as u64,
            Dataset::Equal => 42,
            Dataset::FewUnique => next_xorshift64(&mut state) % 8,
        })
        .collect()
}

pub fn sort_in_place(data: &mut [u64], algorithm: Algorithm, threads: usize) -> Result<(), String> {
    if threads == 0 {
        return Err("число потоков должно быть больше нуля".into());
    }
    match algorithm {
        Algorithm::Sequential => data.sort_unstable(),
        Algorithm::Merge if threads <= 1 || data.len() <= MERGE_SORT_THRESHOLD => data.sort_unstable(),
        Algorithm::Merge => {
            let mut buf = vec![0u64; data.len()];
            merge_sort_range(data, &mut buf, 0, spawn_depth(threads));
        }
        Algorithm::Sample => sample_sort(data, threads)?,
    }
    Ok(())
}

pub fn checksums(data: &[u64]) -> Checksums {
    data.iter().fold(Checksums::default(), |mut r, &v| {
        r.sum = r.sum.wrapping_add(v);
        r.xor_value ^= v;
        r
    })
}

pub fn is_sorted(data: &[u64]) -> bool {
    data.windows(2).all(|p| p[0] <= p[1])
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
    if threads == 0 || repeats == 0 {
        return Err("число потоков и повторов должно быть больше нуля".into());
    }
    let orig = generate_dataset(n, Dataset::Random, seed);
    let expected = checksums(&orig);
    let mut warm = orig.clone();
    let w = sort_and_check(&mut warm, algorithm, threads)?;
    if !w.sorted || !w.checksum_ok {
        return Err("прогрев бенчмарка завершился с ошибкой".into());
    }

    let mut times = Vec::with_capacity(repeats);
    for _ in 0..repeats {
        let mut data = orig.clone();
        let t0 = Instant::now();
        sort_in_place(&mut data, algorithm, threads)?;
        times.push(t0.elapsed().as_secs_f64());
        if !is_sorted(&data) || checksums(&data) != expected {
            return Err("проверка результата бенчмарка не прошла".into());
        }
    }
    times.sort_by(f64::total_cmp);
    let seconds = if repeats % 2 == 1 {
        times[repeats / 2]
    } else {
        (times[repeats / 2 - 1] + times[repeats / 2]) / 2.0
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
            let r = sort_and_check(&mut data, Algorithm::Merge, 17).unwrap();
            assert!(r.sorted && r.checksum_ok);
        }
    }
}
