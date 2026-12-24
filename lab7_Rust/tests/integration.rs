use pp_lab::{
    MIN_CHUNK, Measurement, RunResult, Schedule, measure_median, parallel_map, parse_schedule,
    reference_checksum,
};

const SCHEDULES: [Schedule; 3] = [Schedule::Static, Schedule::Dynamic, Schedule::Guided];
const THREADS: [usize; 5] = [1, 2, 3, 8, 17];
const SIZES: [usize; 5] = [0, 1, 3, 7, 1025];

fn splitmix_reference(value: u64, rounds: u64) -> u64 {
    let mut state = value;
    for _ in 0..rounds {
        state = state.wrapping_add(0x9E3779B97F4A7C15);
        let mut z = state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58476D1CE4E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D049BB133111EB);
        state = z ^ (z >> 31);
    }
    state
}

fn sequential_values(n: usize, skew: bool) -> Vec<u64> {
    (0..n)
        .map(|i| {
            let rounds = if skew {
                1 + (63 * i as u64) / n as u64
            } else {
                16
            };
            splitmix_reference(i as u64 + 1, rounds)
        })
        .collect()
}

fn check_run(n: usize, threads: usize, schedule: Schedule, skew: bool) {
    let context = format!(
        "{}/{} n={n} threads={threads}",
        if skew { "skew" } else { "map" },
        match schedule {
            Schedule::Static => "static",
            Schedule::Dynamic => "dynamic",
            Schedule::Guided => "guided",
        }
    );
    let result = parallel_map(n, threads, schedule, skew).unwrap();
    let expected = sequential_values(n, skew);
    let expected_sum = expected
        .iter()
        .fold(0u64, |sum, value| sum.wrapping_add(*value));
    assert_eq!(result.values.len(), n, "{context}: размер выхода");
    assert_eq!(result.values, expected, "{context}: элементы выхода");
    assert_eq!(result.items.len(), threads, "{context}: размер items");
    assert_eq!(result.checksum, expected_sum, "{context}: checksum");
    assert_eq!(
        result.checksum,
        reference_checksum(n, skew).unwrap(),
        "{context}: reference_checksum"
    );
    assert_eq!(
        result.items.iter().sum::<usize>(),
        n,
        "{context}: сумма items"
    );
    assert!(
        result.seconds.is_finite() && result.seconds >= 0.0,
        "{context}: время"
    );
    assert_eq!(
        result.min_items,
        *result.items.iter().min().unwrap(),
        "{context}: min_items"
    );
    assert_eq!(
        result.max_items,
        *result.items.iter().max().unwrap(),
        "{context}: max_items"
    );
    if n == 0 {
        assert_eq!((result.min_items, result.max_items), (0, 0));
        assert_eq!(result.seconds, 0.0);
    }
}

fn timing_disabled() -> bool {
    if std::env::var_os("PP_SKIP_TIMING_TESTS").is_some() {
        return true;
    }
    for name in ["RUSTFLAGS", "CARGO_ENCODED_RUSTFLAGS"] {
        if std::env::var(name).is_ok_and(|flags| flags.contains("-Zsanitizer=thread")) {
            return true;
        }
    }
    #[cfg(target_os = "linux")]
    if let Ok(maps) = std::fs::read_to_string("/proc/self/maps") {
        return maps.contains("libtsan") || maps.contains("__tsan");
    }
    false
}

fn alternating_measurements(
    n: usize,
    threads: usize,
    repetitions: usize,
) -> (Measurement, Measurement) {
    let mut static_samples = Vec::new();
    let mut dynamic_samples = Vec::new();
    for repetition in 0..repetitions {
        if repetition % 2 == 0 {
            static_samples.push(measure_median(n, threads, Schedule::Static, true, 1).unwrap());
            dynamic_samples.push(measure_median(n, threads, Schedule::Dynamic, true, 1).unwrap());
        } else {
            dynamic_samples.push(measure_median(n, threads, Schedule::Dynamic, true, 1).unwrap());
            static_samples.push(measure_median(n, threads, Schedule::Static, true, 1).unwrap());
        }
    }
    let expected_static = static_samples[0].checksum;
    let expected_dynamic = dynamic_samples[0].checksum;
    assert!(static_samples.iter().all(|s| s.checksum == expected_static));
    assert!(dynamic_samples.iter().all(|s| s.checksum == expected_dynamic));
    static_samples.sort_unstable_by(|left, right| left.seconds.total_cmp(&right.seconds));
    dynamic_samples.sort_unstable_by(|left, right| left.seconds.total_cmp(&right.seconds));
    let index = repetitions / 2;
    (
        Measurement {
            checksum: expected_static,
            seconds: static_samples[index].seconds,
        },
        Measurement {
            checksum: expected_dynamic,
            seconds: dynamic_samples[index].seconds,
        },
    )
}

#[test]
fn known_checksums_include_assignment_example() {
    for (n, skew, expected) in [
        (0, false, 0),
        (1, false, 12_089_484_548_386_432_177),
        (3, false, 14_074_246_007_451_080_835),
        (7, false, 2_188_655_159_847_384_115),
        (1, true, 10_451_216_379_200_822_465),
        (3, true, 16_544_114_741_149_781_443),
        (7, true, 1_350_831_451_508_887_918),
        (400_000, true, 13_075_937_975_167_880_617),
    ] {
        assert_eq!(
            reference_checksum(n, skew).unwrap(),
            expected,
            "n={n}, skew={skew}"
        );
    }
}

#[test]
fn all_strategies_threads_sizes_and_loads() {
    for schedule in SCHEDULES {
        for threads in THREADS {
            for n in SIZES {
                check_run(n, threads, schedule, false);
                check_run(n, threads, schedule, true);
            }
        }
    }
}

#[test]
fn static_remainder_goes_to_first_threads() {
    for n in [0, 1, 3, 7, 100_000] {
        for threads in [1, 2, 3, 7, 8, 17] {
            let result: RunResult = parallel_map(n, threads, Schedule::Static, false).unwrap();
            let base = n / threads;
            let remainder = n % threads;
            for (id, items) in result.items.iter().enumerate() {
                assert_eq!(
                    *items,
                    base + usize::from(id < remainder),
                    "n={n}, threads={threads}, id={id}"
                );
            }
            if n != 0 {
                assert!(result.max_items - result.min_items <= 1);
            }
            if n == 100_000 && threads == 7 {
                assert_eq!(&result.items[..5], &[14_286; 5]);
                assert_eq!(&result.items[5..], &[14_285; 2]);
            }
        }
    }
}

#[test]
fn dynamic_and_guided_use_minimum_chunks_and_cover_input() {
    assert_eq!(MIN_CHUNK, 256);
    for schedule in [Schedule::Dynamic, Schedule::Guided] {
        let small = parallel_map(1025, 8, schedule, false).unwrap();
        assert_eq!(small.items.iter().sum::<usize>(), 1025);
        assert!(small.max_items >= MIN_CHUNK);
        assert_eq!(small.values, sequential_values(1025, false));

        let large = parallel_map(400_000, 4, schedule, true).unwrap();
        assert_eq!(large.checksum, 13_075_937_975_167_880_617);
        assert_eq!(large.items.iter().sum::<usize>(), 400_000);
        if schedule == Schedule::Dynamic {
            assert!(
                large.max_items > large.min_items,
                "dynamic должен выравнивать skew"
            );
        }
    }
}

#[test]
fn zero_threads_and_oversized_input_are_rejected() {
    for schedule in SCHEDULES {
        for n in [0, 10] {
            assert!(parallel_map(n, 0, schedule, false).is_err());
        }
    }
    let too_large = usize::MAX / 63 + 1;
    assert!(parallel_map(too_large, 1, Schedule::Static, false).is_err());
    assert!(reference_checksum(too_large, true).is_err());
    assert!(measure_median(10, 2, Schedule::Static, false, 0).is_err());
    assert!(parse_schedule("round-robin").is_err());
}

#[test]
fn repeated_runs_and_median_are_reproducible() {
    for _ in 0..12 {
        check_run(20_000, 8, Schedule::Dynamic, true);
        check_run(20_000, 8, Schedule::Guided, false);
    }
    let measured = measure_median(10_000, 4, Schedule::Guided, true, 5).unwrap();
    assert!(measured.seconds > 0.0);
    assert_eq!(measured.checksum, reference_checksum(10_000, true).unwrap());
    let empty = measure_median(0, 8, Schedule::Dynamic, false, 3).unwrap();
    assert_eq!((empty.checksum, empty.seconds), (0, 0.0));
}

#[test]
fn dynamic_beats_static_by_ten_percent_on_large_skew() {
    if timing_disabled() {
        eprintln!("[ SKIP ] dynamic/static: измерения под TSan отключены");
        return;
    }
    if std::thread::available_parallelism()
        .map(std::num::NonZeroUsize::get)
        .unwrap_or(1)
        < 2
    {
        eprintln!("[ SKIP ] dynamic/static: нужно минимум 2 логических CPU");
        return;
    }
    let (static_run, dynamic_run) = alternating_measurements(400_000, 4, 7);
    assert_eq!(static_run.checksum, 13_075_937_975_167_880_617);
    assert_eq!(dynamic_run.checksum, static_run.checksum);
    let ratio = dynamic_run.seconds / static_run.seconds;
    let win_percent = (1.0 - ratio) * 100.0;
    eprintln!(
        "dynamic/static skew n=400000 threads=4: static={:.9}s dynamic={:.9}s ratio={:.6} win={:.2}%",
        static_run.seconds, dynamic_run.seconds, ratio, win_percent
    );
    assert!(
        ratio <= 0.90,
        "dynamic {:.9}s не быстрее static {:.9}s на 10% (ratio={:.6})",
        dynamic_run.seconds,
        static_run.seconds,
        ratio
    );
}
