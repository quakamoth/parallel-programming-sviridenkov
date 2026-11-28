use pp_lab::{SchedulerMode, benchmark_fib, run_deque, run_fib, run_steal};
use std::process::ExitCode;

fn usage() {
    eprintln!(
        "Использование: harness <команда> [аргументы]\n\
         info\n\
         fib <n> <threads> [ws|shared]\n\
         deque <operations>\n\
         steal <thieves> <items>\n\
         stress <n> <threads>\n\
         bench <n> <threads> [ws|shared]"
    );
}

fn parse<T: std::str::FromStr>(text: &str, what: &str) -> Result<T, String> {
    text.parse::<T>().map_err(|_| {
        format!("аргумент {what}: ожидалось целое неотрицательное число, получено {text:?}")
    })
}

fn parse_mode(text: &str) -> Result<SchedulerMode, String> {
    match text {
        "ws" => Ok(SchedulerMode::WorkStealing),
        "shared" => Ok(SchedulerMode::Shared),
        _ => Err("режим: ожидалось ws или shared".into()),
    }
}

fn require_count(actual: usize, expected: usize, usage: &str) -> Result<(), String> {
    if actual != expected {
        return Err(format!("использование: {usage}"));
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
            println!(r#"{{"lab":10,"language":"Rust","edition":"2024","deque":"Chase-Lev"}}"#);
        }
        "fib" => {
            if !(3..=4).contains(&args.len()) {
                return Err("использование: fib <n> <threads> [ws|shared]".into());
            }
            let n = parse(&rest[0], "n")?;
            let threads = parse(&rest[1], "threads")?;
            let mode = if rest.len() == 3 {
                parse_mode(&rest[2])?
            } else {
                SchedulerMode::WorkStealing
            };
            println!("{}", run_fib(n, threads, mode)?.json());
        }
        "deque" => {
            require_count(args.len(), 2, "deque <operations>")?;
            println!("{}", run_deque(parse(&rest[0], "operations")?)?.json());
        }
        "steal" => {
            require_count(args.len(), 3, "steal <thieves> <items>")?;
            let thieves = parse(&rest[0], "thieves")?;
            let items = parse(&rest[1], "items")?;
            println!("{}", run_steal(thieves, items)?.json());
        }
        "stress" => {
            require_count(args.len(), 3, "stress <n> <threads>")?;
            let n = parse(&rest[0], "n")?;
            let threads = parse(&rest[1], "threads")?;
            println!(
                "{}",
                run_fib(n, threads, SchedulerMode::WorkStealing)?.json()
            );
        }
        "bench" => {
            if !(3..=4).contains(&args.len()) {
                return Err("использование: bench <n> <threads> [ws|shared]".into());
            }
            let n = parse(&rest[0], "n")?;
            let threads = parse(&rest[1], "threads")?;
            let mode = if rest.len() == 3 {
                parse_mode(&rest[2])?
            } else {
                SchedulerMode::WorkStealing
            };
            println!("{}", benchmark_fib(n, threads, mode)?.json());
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
