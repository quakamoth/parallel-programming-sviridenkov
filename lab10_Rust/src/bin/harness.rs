use pp_lab::{FibResult, SchedulerMode, bench_fib, check_deque, check_steal, run_fib};
use std::fmt::Write as _;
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
    text.parse::<T>()
        .map_err(|_| format!("аргумент {what}: ожидалось целое число, получено {text:?}"))
}

fn parse_mode(text: &str) -> Result<SchedulerMode, String> {
    match text {
        "ws" => Ok(SchedulerMode::WorkStealing),
        "shared" => Ok(SchedulerMode::Shared),
        _ => Err("режим: ожидалось ws или shared".into()),
    }
}

fn print_fib(r: &FibResult) {
    let mut pw = String::new();
    for (i, v) in r.per_worker.iter().enumerate() {
        if i > 0 {
            pw.push(',');
        }
        let _ = write!(pw, "{v}");
    }
    println!(
        "{{\"result\":{},\"expected\":{},\"tasks\":{},\"expected_tasks\":{},\"steals\":{},\"aborts\":{},\"attempts\":{},\"pending\":{},\"max_per_worker\":{},\"min_per_worker\":{},\"threads\":{},\"mode\":\"{}\",\"per_worker\":[{pw}],\"correct\":{}}}",
        r.result, r.expected, r.tasks, r.expected_tasks, r.steals, r.aborts, r.attempts,
        r.pending, r.max_per_worker, r.min_per_worker, r.threads, r.mode.name(), r.correct
    );
}

fn run(args: &[String]) -> Result<(), String> {
    let Some(cmd) = args.first().map(String::as_str) else {
        usage();
        return Err("не указана команда".into());
    };
    let rest = &args[1..];

    match cmd {
        "info" if rest.is_empty() => {
            println!(r#"{{"lab":10,"language":"Rust","edition":"2024","deque":"Chase-Lev"}}"#);
        }
        "deque" if rest.len() == 1 => {
            let r = check_deque(parse(&rest[0], "operations")?)?;
            println!(
                "{{\"lifo\":{},\"empty_pop_null\":{},\"grew\":{},\"popped\":{},\"initial_capacity\":{},\"final_capacity\":{},\"retained_buffers\":{}}}",
                r.lifo, r.empty_pop_null, r.grew, r.popped, r.initial_capacity, r.final_capacity, r.retained_buffers
            );
        }
        "steal" if rest.len() == 2 => {
            let r = check_steal(parse(&rest[0], "thieves")?, parse(&rest[1], "items")?)?;
            println!(
                "{{\"pushed\":{},\"retrieved\":{},\"sum\":{},\"expected_sum\":{},\"xor\":{},\"expected_xor\":{},\"steals\":{},\"aborts\":{},\"attempts\":{},\"unique\":{},\"duplicates\":{},\"thieves\":{},\"correct\":{}}}",
                r.pushed, r.retrieved, r.sum, r.expected_sum, r.xor_value, r.expected_xor,
                r.steals, r.aborts, r.attempts, r.unique, r.duplicates, r.thieves, r.correct
            );
        }
        "fib" if (2..=3).contains(&rest.len()) => {
            let mode = rest.get(2).map(|s| parse_mode(s)).transpose()?.unwrap_or(SchedulerMode::WorkStealing);
            print_fib(&run_fib(parse(&rest[0], "n")?, parse(&rest[1], "threads")?, mode)?);
        }
        "stress" if rest.len() == 2 => {
            print_fib(&run_fib(parse(&rest[0], "n")?, parse(&rest[1], "threads")?, SchedulerMode::WorkStealing)?);
        }
        "bench" if (2..=3).contains(&rest.len()) => {
            let mode = rest.get(2).map(|s| parse_mode(s)).transpose()?.unwrap_or(SchedulerMode::WorkStealing);
            let r = bench_fib(parse(&rest[0], "n")?, parse(&rest[1], "threads")?, mode)?;
            println!(
                "{{\"tasks\":{},\"seconds\":{},\"tasks_per_sec\":{},\"correct\":{},\"steals\":{},\"threads\":{},\"mode\":\"{}\"}}",
                r.tasks, r.seconds, r.tasks_per_sec, r.correct, r.steals, r.threads, r.mode.name()
            );
        }
        "info" | "deque" | "steal" | "fib" | "stress" | "bench" => {
            return Err(format!("неверное число аргументов для команды {cmd}"));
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
