use std::process::ExitCode;
use std::str::FromStr;

use pp_lab::{generate_dataset, sort_and_check, Algorithm, BenchmarkResult, Dataset, SortReport};

fn usage() {
    eprintln!(
        "Использование: harness <команда> [аргументы]\n\
         \n\
         Работа №9 поддерживает команды:\n\
           info\n\
           sort <n> <threads> <seed> [merge|sample|sequential]\n\
           dataset <n> <threads> <random|sorted|reversed|equal|few-unique> [merge|sample|sequential]\n\
           stress <n> <threads> [merge|sample|sequential]\n\
           bench <n> <threads> [merge|sample|sequential]"
    );
}

fn parse<T: FromStr>(text: &str, what: &str) -> Result<T, String> {
    text.parse::<T>()
        .map_err(|_| format!("аргумент {what}: ожидалось беззнаковое целое число, получено {text:?}"))
}

fn require_args(args: &[String], minimum: usize, maximum: usize, usage: &str) -> Result<(), String> {
    if args.len() < minimum || args.len() > maximum {
        return Err(format!("использование: harness {usage}"));
    }
    Ok(())
}

fn print_report(report: &SortReport) {
    println!(
        "{{\"sorted\":{},\"checksum_ok\":{},\"sum\":{},\"expected_sum\":{},\"xor\":{},\"expected_xor\":{}}}",
        report.sorted,
        report.checksum_ok,
        report.actual.sum,
        report.expected.sum,
        report.actual.xor_value,
        report.expected.xor_value,
    );
}

fn print_benchmark(result: &BenchmarkResult) {
    println!(
        "{{\"elements\":{},\"seconds\":{:.6},\"elements_per_sec\":{:.1},\"sorted\":{}}}",
        result.elements, result.seconds, result.elements_per_sec, result.sorted,
    );
}

fn run(args: &[String]) -> Result<(), String> {
    let Some(command) = args.first().map(String::as_str) else {
        usage();
        return Err("не указана команда".to_owned());
    };
    let rest = &args[1..];

    match command {
        "info" => {
            require_args(rest, 0, 0, "info")?;
            println!(r#"{{"lab":9,"language":"Rust","algorithms":["merge","sample","sequential"]}}"#);
        }
        "sort" => {
            require_args(rest, 3, 4, "sort <n> <threads> <seed> [алгоритм]")?;
            let n = parse::<usize>(&rest[0], "n")?;
            let threads = parse::<usize>(&rest[1], "threads")?;
            let seed = parse::<u64>(&rest[2], "seed")?;
            let algorithm = if rest.len() == 4 {
                Algorithm::from_str(&rest[3])?
            } else {
                Algorithm::Merge
            };
            let mut data = generate_dataset(n, Dataset::Random, seed);
            print_report(&sort_and_check(&mut data, algorithm, threads)?);
        }
        "dataset" => {
            require_args(rest, 3, 4, "dataset <n> <threads> <набор> [алгоритм]")?;
            let n = parse::<usize>(&rest[0], "n")?;
            let threads = parse::<usize>(&rest[1], "threads")?;
            let dataset = Dataset::from_str(&rest[2])?;
            let algorithm = if rest.len() == 4 {
                Algorithm::from_str(&rest[3])?
            } else {
                Algorithm::Merge
            };
            let mut data = generate_dataset(n, dataset, 777);
            print_report(&sort_and_check(&mut data, algorithm, threads)?);
        }
        "stress" => {
            require_args(rest, 2, 3, "stress <n> <threads> [алгоритм]")?;
            let n = parse::<usize>(&rest[0], "n")?;
            let threads = parse::<usize>(&rest[1], "threads")?;
            let algorithm = if rest.len() == 3 {
                Algorithm::from_str(&rest[2])?
            } else {
                Algorithm::Merge
            };
            let mut data = generate_dataset(n, Dataset::Random, 777);
            print_report(&sort_and_check(&mut data, algorithm, threads)?);
        }
        "bench" => {
            require_args(rest, 2, 3, "bench <n> <threads> [алгоритм]")?;
            let n = parse::<usize>(&rest[0], "n")?;
            let threads = parse::<usize>(&rest[1], "threads")?;
            let algorithm = if rest.len() == 3 {
                Algorithm::from_str(&rest[2])?
            } else {
                Algorithm::Merge
            };
            let result = pp_lab::benchmark(n, threads, algorithm, 777, 5)?;
            print_benchmark(&result);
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
