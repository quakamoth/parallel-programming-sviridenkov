use pp_lab::{
    run_bench_scenario, run_cancel_scenario, run_channel_scenario, run_pipeline_scenario,
    run_scope_scenario,
};
use std::process::ExitCode;

fn usage() {
    eprintln!(
        "Использование: harness <команда> [аргументы]\n\
         info\n\
         channel <cap> <items> <senders> <receivers>\n\
         pipeline <items> <stages> <cap>\n\
         cancel <stages> <hold_ms>\n\
         scope <children> [fail]\n\
         stress <items> <stages>\n\
         bench <items> <stages> <cap>"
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
            println!(r#"{{"lab":12,"language":"Rust","edition":"2024","cancellation":"CancelToken"}}"#);
        }
        "channel" => {
            require_count(args.len(), 5, "channel <cap> <items> <senders> <receivers>")?;
            let cap = parse(&rest[0], "cap")?;
            let items = parse(&rest[1], "items")?;
            let senders = parse(&rest[2], "senders")?;
            let receivers = parse(&rest[3], "receivers")?;
            println!(
                "{}",
                run_channel_scenario(cap, items, senders, receivers)?.json()
            );
        }
        "pipeline" => {
            require_count(args.len(), 4, "pipeline <items> <stages> <cap>")?;
            let items = parse(&rest[0], "items")?;
            let stages = parse(&rest[1], "stages")?;
            let cap = parse(&rest[2], "cap")?;
            println!("{}", run_pipeline_scenario(items, stages, cap)?.json());
        }
        "cancel" => {
            require_count(args.len(), 3, "cancel <stages> <hold_ms>")?;
            let stages = parse(&rest[0], "stages")?;
            let hold_ms = parse(&rest[1], "hold_ms")?;
            println!("{}", run_cancel_scenario(stages, hold_ms)?.json());
        }
        "scope" => {
            if !(2..=3).contains(&args.len()) {
                return Err("использование: scope <children> [fail]".into());
            }
            let children = parse(&rest[0], "children")?;
            let fail = if rest.len() == 2 {
                if rest[1] != "fail" {
                    return Err("ожидался необязательный флаг fail".into());
                }
                true
            } else {
                false
            };
            println!("{}", run_scope_scenario(children, fail)?.json());
        }
        "stress" => {
            require_count(args.len(), 3, "stress <items> <stages>")?;
            let items = parse(&rest[0], "items")?;
            let stages = parse(&rest[1], "stages")?;
            println!("{}", run_pipeline_scenario(items, stages, 8)?.json());
        }
        "bench" => {
            require_count(args.len(), 4, "bench <items> <stages> <cap>")?;
            let items = parse(&rest[0], "items")?;
            let stages = parse(&rest[1], "stages")?;
            let cap = parse(&rest[2], "cap")?;
            println!("{}", run_bench_scenario(items, stages, cap)?.json());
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
