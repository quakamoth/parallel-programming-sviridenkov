use std::process::ExitCode;

use pp_lab::{
    BenchmarkResult, ScanMode, benchmark_reduce, benchmark_scan, exact_float_sum, make_float_data,
    make_integer_data, reduce_parallel, reduce_parallel_float, scan_checked, sequential_reduce,
    sequential_reduce_float,
};

fn usage() {
    eprintln!(
        "Использование: harness <команда> [аргументы]\n\
         info\n\
         reduce <n> <threads>\n\
         reduce-float <n> <threads> [naive|kahan]\n\
         scan <n> <threads> [inclusive|exclusive]\n\
         stress <n> <threads>\n\
         bench-reduce <n> <threads>\n\
         bench-scan <n> <threads>"
    );
}

fn require_arity(
    args: &[String],
    minimum: usize,
    maximum: usize,
    usage: &str,
) -> Result<(), String> {
    if args.len() < minimum || args.len() > maximum {
        Err(format!("использование: {usage}"))
    } else {
        Ok(())
    }
}

fn parse_size(text: &str, what: &str) -> Result<usize, String> {
    if text.is_empty() || !text.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(format!(
            "аргумент {what}: ожидалось неотрицательное целое, получено {text:?}"
        ));
    }
    text.parse::<usize>()
        .map_err(|_| format!("аргумент {what}: слишком большое целое, получено {text:?}"))
}

fn parse_threads(text: &str) -> Result<usize, String> {
    let threads = parse_size(text, "threads")?;
    if threads == 0 {
        Err("число потоков должно быть больше нуля".into())
    } else {
        Ok(threads)
    }
}

fn parse_scan_mode(text: &str) -> Result<ScanMode, String> {
    match text {
        "inclusive" => Ok(ScanMode::Inclusive),
        "exclusive" => Ok(ScanMode::Exclusive),
        _ => Err("режим scan: ожидалось inclusive или exclusive".into()),
    }
}

fn print_reduce_benchmark(result: BenchmarkResult, n: usize) {
    println!(
        "{{\"elements\":{n},\"seconds\":{},\"elements_per_sec\":{}}}",
        result.seconds, result.elements_per_sec
    );
}

fn run(args: &[String]) -> Result<(), String> {
    let Some(command) = args.first().map(String::as_str) else {
        usage();
        return Err("не указана команда (попробуйте info)".into());
    };
    let rest = &args[1..];

    match command {
        "info" => {
            require_arity(rest, 0, 0, "info")?;
            println!(
                r#"{{"lab":8,"language":"rust","features":["reduce","kahan","scan-inclusive","scan-exclusive","stress","benchmarks"]}}"#
            );
        }
        "reduce" => {
            require_arity(rest, 2, 2, "reduce <n> <threads>")?;
            let n = parse_size(&rest[0], "n")?;
            let threads = parse_threads(&rest[1])?;
            let data = make_integer_data(n);
            let expected = sequential_reduce(&data);
            let sum = reduce_parallel(&data, threads)?;
            println!(
                "{{\"sum\":{sum},\"expected\":{expected},\"elements\":{n},\"threads\":{threads}}}"
            );
        }
        "reduce-float" => {
            require_arity(rest, 2, 3, "reduce-float <n> <threads> [naive|kahan]")?;
            let n = parse_size(&rest[0], "n")?;
            let threads = parse_threads(&rest[1])?;
            let kahan = match rest.get(2).map(String::as_str) {
                None | Some("naive") => false,
                Some("kahan") => true,
                Some(_) => return Err("режим: ожидалось naive или kahan".into()),
            };
            let data = make_float_data(n);
            let parallel = reduce_parallel_float(&data, threads, kahan)?;
            let sequential = sequential_reduce_float(&data);
            let exact = exact_float_sum(n);
            println!(
                "{{\"parallel\":{parallel},\"sequential\":{sequential},\"exact\":{exact},\"parallel_error\":{},\"sequential_error\":{},\"kahan\":{kahan}}}",
                (parallel - exact).abs(),
                (sequential - exact).abs()
            );
        }
        "scan" | "stress" => {
            if command == "scan" {
                require_arity(rest, 2, 3, "scan <n> <threads> [inclusive|exclusive]")?;
            } else {
                require_arity(rest, 2, 2, "stress <n> <threads>")?;
            }
            let n = parse_size(&rest[0], "n")?;
            let threads = parse_threads(&rest[1])?;
            let mode = if command == "scan" {
                match rest.get(2) {
                    Some(text) => parse_scan_mode(text)?,
                    None => ScanMode::Inclusive,
                }
            } else {
                ScanMode::Inclusive
            };
            let data = make_integer_data(n);
            let result = scan_checked(&data, threads, mode)?;
            let mode_name = match mode {
                ScanMode::Inclusive => "inclusive",
                ScanMode::Exclusive => "exclusive",
            };
            println!(
                "{{\"checksum\":{},\"expected\":{},\"mismatches\":{},\"mode\":\"{mode_name}\"}}",
                result.checksum, result.expected, result.mismatches
            );
        }
        "bench-reduce" => {
            require_arity(rest, 2, 2, "bench-reduce <n> <threads>")?;
            let n = parse_size(&rest[0], "n")?;
            let threads = parse_threads(&rest[1])?;
            let data = make_integer_data(n);
            print_reduce_benchmark(benchmark_reduce(&data, threads)?, n);
        }
        "bench-scan" => {
            require_arity(rest, 2, 2, "bench-scan <n> <threads>")?;
            let n = parse_size(&rest[0], "n")?;
            let threads = parse_threads(&rest[1])?;
            let data = make_integer_data(n);
            print_reduce_benchmark(benchmark_scan(&data, threads)?, n);
        }
        other => {
            usage();
            return Err(format!("неизвестная команда: {other}"));
        }
    }
    Ok(())
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match run(&args) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("ошибка: {error}");
            ExitCode::from(2)
        }
    }
}
