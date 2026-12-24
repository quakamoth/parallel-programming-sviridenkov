use pp_lab::{
    benchmark, checksums, generate_dataset, is_sorted, sort_and_check, sort_in_place, Algorithm,
    BenchmarkResult, Checksums, Dataset, MERGE_SORT_THRESHOLD,
};
use std::process::{Command, Output};

const THREADS: [usize; 5] = [1, 2, 3, 8, 17];
const SEEDS: [u64; 3] = [0, 1, 0x0123_4567_89AB_CDEF];
const SIZES: [usize; 6] = [0, 1, 2, 3, 17, 1000];
const DATASETS: [Dataset; 5] = [
    Dataset::Random,
    Dataset::Sorted,
    Dataset::Reversed,
    Dataset::Equal,
    Dataset::FewUnique,
];
const PARALLEL: [Algorithm; 2] = [Algorithm::Merge, Algorithm::Sample];
const ALL: [Algorithm; 3] = [Algorithm::Merge, Algorithm::Sample, Algorithm::Sequential];

fn reference_random(n: usize, seed: u64) -> Vec<u64> {
    let mut state = if seed == 0 {
        0x9E3779B97F4A7C15
    } else {
        seed
    };
    (0..n)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        })
        .collect()
}

fn algorithm_name(algorithm: Algorithm) -> &'static str {
    match algorithm {
        Algorithm::Merge => "merge",
        Algorithm::Sample => "sample",
        Algorithm::Sequential => "sequential",
    }
}

fn verify_sort(input: &[u64], algorithm: Algorithm, threads: usize, context: &str) {
    let mut reference = input.to_vec();
    reference.sort_unstable();
    let expected = checksums(input);
    let mut actual = input.to_vec();
    let report = sort_and_check(&mut actual, algorithm, threads)
        .unwrap_or_else(|error| panic!("{context}: {error}"));

    assert!(report.sorted, "{context}: результат не упорядочен");
    assert!(report.checksum_ok, "{context}: контрольные суммы не совпали");
    assert_eq!(report.expected, expected, "{context}: ожидаемые суммы");
    assert_eq!(report.actual, expected, "{context}: фактические суммы");
    assert_eq!(actual, reference, "{context}: массив отличается от эталона");

    let mut baseline = input.to_vec();
    sort_in_place(&mut baseline, Algorithm::Sequential, threads)
        .unwrap_or_else(|error| panic!("{context}: sequential: {error}"));
    assert_eq!(baseline, reference, "{context}: sequential отличается");
    assert_eq!(checksums(&baseline), expected, "{context}: sequential суммы");
}

#[test]
fn xorshift_and_all_datasets_are_exact() {
    let known = [
        0xDC1B77AE0BF34DAD,
        0x64F0EEB9026E6076,
        0x7B07CE91E5906136,
        0x305F050C368DCC74,
        0x2CEB16E0A1C54AEC,
        0x97101DCE4E7BFB79,
        0x9AD2E144D6E8F2CF,
        0xD9AA792E1AF470EA,
    ];
    assert_eq!(generate_dataset(known.len(), Dataset::Random, 0), known);
    assert_eq!(
        generate_dataset(1000, Dataset::Random, 777),
        reference_random(1000, 777)
    );
    assert_ne!(
        generate_dataset(100, Dataset::Random, 0),
        generate_dataset(100, Dataset::Random, 1)
    );
    assert_eq!(
        generate_dataset(8, Dataset::FewUnique, 0),
        vec![5, 6, 6, 4, 4, 1, 7, 2]
    );

    let sorted: Vec<u64> = (0..17).collect();
    assert_eq!(generate_dataset(17, Dataset::Sorted, 123), sorted);
    let reversed: Vec<u64> = (1..=17).rev().collect();
    assert_eq!(generate_dataset(17, Dataset::Reversed, 123), reversed);
    assert_eq!(generate_dataset(17, Dataset::Equal, 123), vec![42; 17]);
    assert_eq!(generate_dataset(0, Dataset::Random, 0), Vec::<u64>::new());
}

#[test]
fn algorithms_thread_counts_and_seeds() {
    for algorithm in PARALLEL {
        for threads in THREADS {
            for seed in SEEDS {
                let input = generate_dataset(65537, Dataset::Random, seed);
                verify_sort(
                    &input,
                    algorithm,
                    threads,
                    &format!("{} threads={threads} seed={seed}", algorithm_name(algorithm)),
                );
            }
        }
    }
}

#[test]
fn edge_sizes_at_eight_threads() {
    for algorithm in ALL {
        for n in SIZES {
            verify_sort(
                &generate_dataset(n, Dataset::Random, 0),
                algorithm,
                8,
                &format!("{} n={n}", algorithm_name(algorithm)),
            );
        }
    }
}

#[test]
fn all_special_datasets_and_thread_counts() {
    for dataset in DATASETS {
        for algorithm in PARALLEL {
            for threads in THREADS {
                verify_sort(
                    &generate_dataset(65537, dataset, 777),
                    algorithm,
                    threads,
                    &format!("{} {dataset:?} threads={threads}", algorithm_name(algorithm)),
                );
            }
        }
    }
}

#[test]
fn small_special_inputs_and_single_nonempty_psrs_bucket() {
    for dataset in DATASETS {
        for algorithm in PARALLEL {
            for n in SIZES {
                verify_sort(
                    &generate_dataset(n, dataset, 777),
                    algorithm,
                    17,
                    &format!("{} {dataset:?} n={n}", algorithm_name(algorithm)),
                );
            }
        }
    }
    verify_sort(&vec![42; 4099], Algorithm::Sample, 8, "equal PSRS one bucket");
}

#[test]
fn wrapping_sum_and_xor_are_preserved() {
    let input = [
        0,
        u64::MAX,
        u64::MAX,
        1,
        1_u64 << 63,
        (1_u64 << 63) - 1,
        42,
        42,
        0,
    ];
    let expected = Checksums {
        sum: 82,
        xor_value: u64::MAX - 1,
    };
    assert_eq!(checksums(&input), expected);
    for algorithm in PARALLEL {
        verify_sort(&input, algorithm, 3, &format!("uint64 {algorithm:?}"));
    }
}

#[test]
fn repeated_parallel_stress() {
    for round in 0..12 {
        for algorithm in PARALLEL {
            let input = generate_dataset(8193 + round * 257, Dataset::Random, (round * 7919) as u64);
            verify_sort(
                &input,
                algorithm,
                8,
                &format!("{} stress round={round}", algorithm_name(algorithm)),
            );
        }
    }
}

#[test]
fn threshold_zero_threads_and_public_predicates() {
    assert!((2048..=16_384).contains(&MERGE_SORT_THRESHOLD));
    assert!(is_sorted(&[]));
    assert!(is_sorted(&[1, 1, 2, u64::MAX]));
    assert!(!is_sorted(&[2, 1]));

    for algorithm in ALL {
        let mut data = vec![3, 1, 2];
        assert!(sort_in_place(&mut data, algorithm, 0).is_err());
        assert_eq!(data, vec![3, 1, 2]);
        assert!(benchmark(10, 0, algorithm, 0, 1).is_err());
    }
    assert!(benchmark(10, 1, Algorithm::Merge, 0, 0).is_err());
}

#[test]
fn benchmark_checks_every_repeat_and_returns_median() {
    let result: BenchmarkResult = benchmark(4097, 3, Algorithm::Sample, 777, 3).unwrap();
    assert_eq!(result.elements, 4097);
    assert!(result.seconds >= 0.0);
    assert!(result.elements_per_sec >= 0.0);
    assert!(result.sorted && result.checksum_ok);

    let empty = benchmark(0, 8, Algorithm::Merge, 777, 5).unwrap();
    assert_eq!(empty.elements, 0);
    assert_eq!(empty.elements_per_sec, 0.0);
    assert!(empty.sorted && empty.checksum_ok);
}

fn harness(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_harness"))
        .args(args)
        .output()
        .unwrap()
}

fn assert_success_json(output: Output) -> String {
    assert!(output.status.success(), "stderr: {:?}", output.stderr);
    assert!(output.stderr.is_empty(), "unexpected stderr: {:?}", output.stderr);
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(stdout.ends_with('\n'));
    assert_eq!(stdout.lines().count(), 1, "stdout: {stdout:?}");
    let json = stdout.trim_end();
    assert!(json.starts_with('{') && json.ends_with('}'), "stdout: {stdout:?}");
    json.to_owned()
}

fn assert_error_protocol(output: Output) {
    assert!(!output.status.success());
    assert!(output.stdout.is_empty(), "stdout: {:?}", output.stdout);
    assert!(!output.stderr.is_empty());
}

#[test]
fn harness_json_and_error_protocol() {
    let info = assert_success_json(harness(&["info"]));
    assert_eq!(
        info,
        r#"{"lab":9,"language":"rust","algorithms":["merge","sample","sequential"]}"#
    );

    for algorithm in ["merge", "sample", "sequential"] {
        let output = assert_success_json(harness(&[
            "dataset",
            "1000",
            "4",
            "few-unique",
            algorithm,
        ]));
        assert!(output.contains(r#""sorted":true"#));
        assert!(output.contains(r#""checksum_ok":true"#));
    }
    let default = assert_success_json(harness(&["dataset", "1000", "4", "equal"]));
    let explicit = assert_success_json(harness(&[
        "dataset", "1000", "4", "equal", "merge",
    ]));
    assert_eq!(default, explicit);

    for args in [
        vec!["unknown-command"],
        vec!["info", "extra"],
        vec!["sort", "10", "0", "777"],
        vec!["dataset", "10", "2", "equal", "invalid"],
        vec!["bench", "10", "2", "invalid"],
        vec!["sort", "10", "2"],
    ] {
        assert_error_protocol(harness(&args));
    }
}
