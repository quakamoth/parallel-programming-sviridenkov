use std::process::Command;

use pp_lab::{
    ScanMode, benchmark_reduce, benchmark_scan, exact_float_sum, make_float_data,
    make_integer_data, reduce_parallel, reduce_parallel_float, scan_checked, scan_parallel,
    sequential_reduce, sequential_reduce_float,
};

const SIZES: [usize; 5] = [0, 1, 7, 1000, 1_000_000];
const THREADS: [usize; 5] = [1, 2, 3, 8, 17];

fn expected_scan(data: &[u64], mode: ScanMode) -> Vec<u64> {
    let mut values = Vec::with_capacity(data.len());
    let mut running = 0u64;
    for &value in data {
        match mode {
            ScanMode::Inclusive => {
                running = running.wrapping_add(value);
                values.push(running);
            }
            ScanMode::Exclusive => {
                values.push(running);
                running = running.wrapping_add(value);
            }
        }
    }
    values
}

#[test]
fn integer_reduce_full_matrix_is_exact() {
    for n in SIZES {
        let data = make_integer_data(n);
        let expected = sequential_reduce(&data);
        for threads in THREADS {
            let actual = reduce_parallel(&data, threads).unwrap();
            assert_eq!(actual, expected, "n={n}, threads={threads}");
        }
    }
    assert_eq!(
        sequential_reduce(&make_integer_data(1_000_000)),
        500_500_000
    );
}

#[test]
fn integer_arithmetic_wraps_modulo_2_64() {
    let data = [u64::MAX, 1, 2, u64::MAX, 3];
    assert_eq!(sequential_reduce(&data), 4);
    for threads in THREADS {
        assert_eq!(reduce_parallel(&data, threads).unwrap(), 4);
        for mode in [ScanMode::Inclusive, ScanMode::Exclusive] {
            let result = scan_checked(&data, threads, mode).unwrap();
            assert_eq!(result.values, expected_scan(&data, mode));
            assert_eq!(result.mismatches, 0);
        }
    }
}

#[test]
fn float_reduce_naive_and_kahan_full_matrix() {
    for n in SIZES {
        let data = make_float_data(n);
        let sequential = sequential_reduce_float(&data);
        let exact = exact_float_sum(n);
        assert_eq!(sequential, if n == 0 { 0.0 } else { 1e16 });
        assert_eq!(exact, if n == 0 { 0.0 } else { 1e16 + (n - 1) as f64 });
        for threads in THREADS {
            let naive = reduce_parallel_float(&data, threads, false).unwrap();
            let kahan = reduce_parallel_float(&data, threads, true).unwrap();
            if threads == 1 {
                assert_eq!(naive, sequential, "n={n}");
            }
            assert!(
                (kahan - exact).abs() <= 2.0,
                "n={n}, threads={threads}, kahan={kahan}, exact={exact}"
            );
        }
    }
}

#[test]
fn naive_float_result_demonstrably_depends_on_thread_count() {
    let data = make_float_data(1_000_000);
    let one = reduce_parallel_float(&data, 1, false).unwrap();
    let eight = reduce_parallel_float(&data, 8, false).unwrap();
    assert_eq!(one, 1e16);
    assert_eq!(eight, 1e16 + 875_000.0);
    assert_ne!(one, eight);
    assert_eq!(
        reduce_parallel_float(&data, 8, true).unwrap(),
        exact_float_sum(1_000_000)
    );
}

#[test]
fn scan_both_modes_full_matrix_matches_elementwise() {
    for n in SIZES {
        let data = make_integer_data(n);
        for mode in [ScanMode::Inclusive, ScanMode::Exclusive] {
            let expected = expected_scan(&data, mode);
            let expected_checksum = sequential_reduce(&expected);
            for threads in THREADS {
                let result = scan_checked(&data, threads, mode).unwrap();
                assert_eq!(
                    result.mismatches, 0,
                    "n={n}, threads={threads}, mode={mode:?}"
                );
                assert_eq!(
                    result.values, expected,
                    "n={n}, threads={threads}, mode={mode:?}"
                );
                assert_eq!(result.checksum, expected_checksum);
                assert_eq!(result.expected, expected_checksum);
            }
        }
    }
}

#[test]
fn scan_small_example_and_boundaries() {
    let data = [5, 3, 8, 1];
    assert_eq!(
        scan_checked(&data, 3, ScanMode::Inclusive).unwrap().values,
        [5, 8, 16, 17]
    );
    assert_eq!(
        scan_checked(&data, 3, ScanMode::Exclusive).unwrap().values,
        [0, 5, 8, 16]
    );

    for mode in [ScanMode::Inclusive, ScanMode::Exclusive] {
        let empty = scan_checked(&[], 17, mode).unwrap();
        assert!(empty.values.is_empty());
        assert_eq!(
            (empty.checksum, empty.expected, empty.mismatches),
            (0, 0, 0)
        );
    }
    assert_eq!(reduce_parallel(&[], 17).unwrap(), 0);
    assert_eq!(reduce_parallel_float(&[], 17, true).unwrap(), 0.0);
    assert_eq!(
        scan_checked(&[42], 17, ScanMode::Inclusive).unwrap().values,
        [42]
    );
    assert_eq!(
        scan_checked(&[42], 17, ScanMode::Exclusive).unwrap().values,
        [0]
    );
}

#[test]
fn zero_threads_and_mismatched_buffers_are_rejected() {
    let data = make_integer_data(7);
    let floats = make_float_data(7);
    let mut output = [0; 7];
    assert!(reduce_parallel(&data, 0).is_err());
    assert!(reduce_parallel_float(&floats, 0, false).is_err());
    assert!(reduce_parallel_float(&floats, 0, true).is_err());
    assert!(scan_parallel(&data, &mut output, 0, ScanMode::Inclusive).is_err());
    assert!(scan_checked(&[], 0, ScanMode::Exclusive).is_err());
    assert!(benchmark_reduce(&data, 0).is_err());
    assert!(benchmark_scan(&data, 0).is_err());
    assert!(scan_parallel(&data, &mut output[..6], 3, ScanMode::Inclusive).is_err());
}

#[test]
fn benchmarks_are_finite_positive_and_do_not_change_input() {
    let data = make_integer_data(10_000);
    let original = data.clone();
    for threads in THREADS {
        let reduce = benchmark_reduce(&data, threads).unwrap();
        let scan = benchmark_scan(&data, threads).unwrap();
        for result in [reduce, scan] {
            assert!(result.seconds.is_finite() && result.seconds > 0.0);
            assert!(result.elements_per_sec.is_finite() && result.elements_per_sec > 0.0);
        }
    }
    assert_eq!(data, original);
    let empty = benchmark_reduce(&[], 8).unwrap();
    assert_eq!(empty.elements_per_sec, 0.0);
}

fn harness(args: &[&str]) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_harness"))
        .args(args)
        .output()
        .unwrap()
}

fn assert_success(args: &[&str], expected: &str) {
    let output = harness(args);
    assert!(output.status.success(), "{args:?}: {output:?}");
    assert!(output.stderr.is_empty(), "{args:?}: {output:?}");
    assert_eq!(
        String::from_utf8(output.stdout).unwrap(),
        format!("{expected}\n")
    );
}

#[test]
fn harness_success_protocol_has_exactly_one_json_line() {
    assert_success(
        &["info"],
        r#"{"lab":8,"language":"rust","features":["reduce","kahan","scan-inclusive","scan-exclusive","stress","benchmarks"]}"#,
    );
    assert_success(
        &["reduce", "0", "17"],
        r#"{"sum":0,"expected":0,"elements":0,"threads":17}"#,
    );
    assert_success(
        &["reduce", "1000000", "17"],
        r#"{"sum":500500000,"expected":500500000,"elements":1000000,"threads":17}"#,
    );
    assert_success(
        &["reduce-float", "1000000", "1", "naive"],
        r#"{"parallel":10000000000000000,"sequential":10000000000000000,"exact":10000000001000000,"parallel_error":1000000,"sequential_error":1000000,"kahan":false}"#,
    );
    assert_success(
        &["reduce-float", "1000000", "8", "naive"],
        r#"{"parallel":10000000000875000,"sequential":10000000000000000,"exact":10000000001000000,"parallel_error":125000,"sequential_error":1000000,"kahan":false}"#,
    );
    assert_success(
        &["reduce-float", "1000000", "8", "kahan"],
        r#"{"parallel":10000000001000000,"sequential":10000000000000000,"exact":10000000001000000,"parallel_error":0,"sequential_error":1000000,"kahan":true}"#,
    );
    assert_success(
        &["reduce-float", "0", "8"],
        r#"{"parallel":0,"sequential":0,"exact":0,"parallel_error":0,"sequential_error":0,"kahan":false}"#,
    );
    assert_success(
        &["scan", "7", "3"],
        r#"{"checksum":84,"expected":84,"mismatches":0,"mode":"inclusive"}"#,
    );
    assert_success(
        &["scan", "7", "3", "exclusive"],
        r#"{"checksum":56,"expected":56,"mismatches":0,"mode":"exclusive"}"#,
    );
    assert_success(
        &["stress", "200000", "8"],
        r#"{"checksum":9993383400000,"expected":9993383400000,"mismatches":0,"mode":"inclusive"}"#,
    );

    for command in ["bench-reduce", "bench-scan"] {
        let output = harness(&[command, "1000", "3"]);
        assert!(output.status.success(), "{output:?}");
        assert!(output.stderr.is_empty());
        let stdout = String::from_utf8(output.stdout).unwrap();
        assert_eq!(stdout.lines().count(), 1);
        assert!(
            stdout
                .trim_start()
                .starts_with("{\"elements\":1000,\"seconds\":")
        );
        assert!(stdout.trim_end().ends_with('}'));
    }
}

#[test]
fn harness_error_protocol_uses_stderr_and_exit_two() {
    let cases: &[&[&str]] = &[
        &[],
        &["unknown"],
        &["info", "extra"],
        &["reduce", "7", "0"],
        &["reduce-float", "7", "0", "kahan"],
        &["scan", "7", "0", "exclusive"],
        &["stress", "7", "0"],
        &["bench-reduce", "7", "0"],
        &["bench-scan", "7", "0"],
        &["reduce", "-1", "2"],
        &["reduce", "7"],
        &["reduce-float", "7", "2", "other"],
        &["scan", "7", "2", "other"],
        &["stress", "7", "2", "inclusive"],
    ];
    for args in cases {
        let output = harness(args);
        assert_eq!(output.status.code(), Some(2), "{args:?}: {output:?}");
        assert!(output.stdout.is_empty(), "{args:?}: {output:?}");
        assert!(!output.stderr.is_empty(), "{args:?}");
    }
}
