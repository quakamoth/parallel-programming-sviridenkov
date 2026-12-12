use pp_lab::{
    run_bench_scenario, run_chain_scenario, run_error_scenario, run_future_scenario,
    run_parallel_scenario,
};
use std::process::ExitCode;

fn usage() {
    eprintln!(
        "Использование: harness <команда> [аргументы]\n\
         info\n\
         future <waiters>\n\
         chain <depth>\n\
         parallel <tasks> <threads>\n\
         error <depth>\n\
         stress <tasks> <threads>\n\
         bench <tasks> <threads>"
    );
}

fn parse<T: std::str::FromStr>(text: &str, what: &str) -> Result<T, String> {
    text.parse::<T>().map_err(|_| {
        format!("аргумент {what}: ожидалось целое неотрицательное число, получено {text:?}")
    })
}

fn require_count(actual: usize, expected: usize, usage_str: &str) -> Result<(), String> {
    if actual != expected {
        return Err(format!("использование: {usage_str}"));
    }
    Ok(())
}

fn run(args: &[String]) -> Result<(), String> {
    let Some(command) = args.first().map(String::as_str) else {
        usage();
        return Err("не указана команда".into());
    };
    let rest = &args[1..];

    match command {
        "info" => {
            require_count(args.len(), 1, "info")?;
            println!(r#"{{"lab":11,"language":"Rust","edition":"2024","model":"Future/Waker"}}"#);
        }
        "future" => {
            require_count(args.len(), 2, "future <waiters>")?;
            let waiters = parse(&rest[0], "waiters")?;
            println!("{}", run_future_scenario(waiters)?.json());
        }
        "chain" => {
            require_count(args.len(), 2, "chain <depth>")?;
            let depth = parse(&rest[0], "depth")?;
            println!("{}", run_chain_scenario(depth).json());
        }
        "parallel" | "stress" => {
            require_count(args.len(), 3, &format!("{command} <tasks> <threads>"))?;
            let tasks = parse(&rest[0], "tasks")?;
            let threads = parse(&rest[1], "threads")?;
            println!("{}", run_parallel_scenario(tasks, threads)?.json());
        }
        "error" => {
            require_count(args.len(), 2, "error <depth>")?;
            let depth = parse(&rest[0], "depth")?;
            println!("{}", run_error_scenario(depth).json());
        }
        "bench" => {
            require_count(args.len(), 3, "bench <tasks> <threads>")?;
            let tasks = parse(&rest[0], "tasks")?;
            let threads = parse(&rest[1], "threads")?;
            println!("{}", run_bench_scenario(tasks, threads)?.json());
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
