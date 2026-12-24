use std::process::ExitCode;
use std::str::FromStr;

use pp_lab::{Algorithm, Dataset, SortReport, benchmark, generate_dataset, sort_and_check};

fn usage() {
    eprintln!(
        "Использование: harness <команда> [аргументы]\n\
         info\n\
         sort <n> <threads> <seed> [merge|sample|sequential]\n\
         dataset <n> <threads> <random|sorted|reversed|equal|few-unique> [merge|sample|sequential]\n\
         stress <n> <threads> [merge|sample|sequential]\n\
         bench <n> <threads> [merge|sample|sequential]"
    );
}

fn parse<T: FromStr>(text: &str, what: &str) -> Result<T, String> {
    text.parse::<T>()
        .ok()
        .filter(|_| !text.starts_with('+'))
        .ok_or_else(|| format!("аргумент {what}: ожидалось целое число, получено {text:?}"))
}

fn need(args: &[String], lo: usize, hi: usize, u: &str) -> Result<(), String> {
    if !(lo..=hi).contains(&args.len()) {
        return Err(format!("использование: harness {u}"));
    }
    Ok(())
}

fn opt_alg(rest: &[String], idx: usize) -> Result<Algorithm, String> {
    rest.get(idx).map(|s| Algorithm::from_str(s)).transpose().map(|o| o.unwrap_or(Algorithm::Merge))
}

fn print_report(r: &SortReport) {
    println!(
        "{{\"sorted\":{},\"checksum_ok\":{},\"sum\":{},\"expected_sum\":{},\"xor\":{},\"expected_xor\":{}}}",
        r.sorted, r.checksum_ok, r.actual.sum, r.expected.sum, r.actual.xor_value, r.expected.xor_value
    );
}

fn run(args: &[String]) -> Result<(), String> {
    let Some(cmd) = args.first().map(String::as_str) else {
        usage();
        return Err("не указана команда".into());
    };
    let rest = &args[1..];

    match cmd {
        "info" => {
            need(rest, 0, 0, "info")?;
            println!(r#"{{"lab":9,"language":"rust","algorithms":["merge","sample","sequential"]}}"#);
        }
        "sort" => {
            need(rest, 3, 4, "sort <n> <threads> <seed> [алгоритм]")?;
            let mut data = generate_dataset(parse(&rest[0], "n")?, Dataset::Random, parse(&rest[2], "seed")?);
            print_report(&sort_and_check(&mut data, opt_alg(rest, 3)?, parse(&rest[1], "threads")?)?);
        }
        "dataset" => {
            need(rest, 3, 4, "dataset <n> <threads> <набор> [алгоритм]")?;
            let mut data = generate_dataset(parse(&rest[0], "n")?, Dataset::from_str(&rest[2])?, 777);
            print_report(&sort_and_check(&mut data, opt_alg(rest, 3)?, parse(&rest[1], "threads")?)?);
        }
        "stress" => {
            need(rest, 2, 3, "stress <n> <threads> [алгоритм]")?;
            let mut data = generate_dataset(parse(&rest[0], "n")?, Dataset::Random, 777);
            print_report(&sort_and_check(&mut data, opt_alg(rest, 2)?, parse(&rest[1], "threads")?)?);
        }
        "bench" => {
            need(rest, 2, 3, "bench <n> <threads> [алгоритм]")?;
            let r = benchmark(parse(&rest[0], "n")?, parse(&rest[1], "threads")?, opt_alg(rest, 2)?, 777, 5)?;
            println!(
                "{{\"elements\":{},\"seconds\":{:.6},\"elements_per_sec\":{:.1},\"sorted\":{}}}",
                r.elements, r.seconds, r.elements_per_sec, r.sorted
            );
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
