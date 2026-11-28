use std::process::ExitCode;
use std::str::FromStr;

use pp_lab::{
    BenchAlgorithm, BoundsResult, Error, FifoResult, QueueRunResult, run_bench, run_bounds, run_fifo,
    run_queue, run_stress,
};

fn usage() {
    eprintln!(
        "Использование: harness <команда> [аргументы]\n\
         info\n\
         queue <P> <C> <items> <capacity>\n\
         bounds <requested>\n\
         fifo <items> <capacity>\n\
         stress <P> <C> <items>\n\
         bench <mpmc|mutex> <P> <C> <items> <cap>"
    );
}

fn parse<T: FromStr>(text: &str, what: &str) -> Result<T, String> {
    text.parse()
        .map_err(|_| format!("аргумент {what}: ожидалось целое число, получено {text:?}"))
}

fn require_count(actual: usize, expected: usize, command: &str) -> Result<(), String> {
    if actual == expected {
        Ok(())
    } else {
        Err(format!(
            "команда {command}: ожидалось аргументов {expected}, получено {actual}"
        ))
    }
}

fn library_error(error: Error) -> String {
    error.to_string()
}

fn print_queue(result: QueueRunResult) {
    println!(
        "{{\"produced\":{},\"consumed\":{},\"push_sum\":{},\"pop_sum\":{},\"remaining_sum\":{},\"push_retries\":{},\"pop_retries\":{},\"capacity\":{}}}",
        result.produced,
        result.consumed,
        result.push_sum,
        result.pop_sum,
        result.remaining_sum,
        result.push_retries,
        result.pop_retries,
        result.capacity
    );
}

fn print_bounds(result: BoundsResult) {
    println!(
        "{{\"requested\":{},\"capacity\":{},\"accepted\":{},\"full_push_refused\":{},\"empty_pop_refused\":{}}}",
        result.requested,
        result.capacity,
        result.accepted,
        result.full_push_refused,
        result.empty_pop_refused
    );
}

fn print_fifo(result: FifoResult) {
    println!(
        "{{\"items\":{},\"fifo\":{}}}",
        result.items, result.fifo
    );
}

fn run(args: &[String]) -> Result<(), String> {
    let Some(command) = args.first().map(String::as_str) else {
        usage();
        return Err("не указана команда".into());
    };
    let rest = &args[1..];

    match command {
        "info" => {
            require_count(rest.len(), 0, command)?;
            println!(r#"{{"lab":6,"language":"rust","algorithm":"vyukov-mpmc"}}"#);
        }
        "queue" => {
            require_count(rest.len(), 4, command)?;
            let result = run_queue(
                parse(rest[0].as_str(), "P")?,
                parse(rest[1].as_str(), "C")?,
                parse(rest[2].as_str(), "items")?,
                parse(rest[3].as_str(), "capacity")?,
            )
            .map_err(library_error)?;
            print_queue(result);
        }
        "bounds" => {
            require_count(rest.len(), 1, command)?;
            print_bounds(
                run_bounds(parse(rest[0].as_str(), "requested")?).map_err(library_error)?,
            );
        }
        "fifo" => {
            require_count(rest.len(), 2, command)?;
            print_fifo(
                run_fifo(
                    parse(rest[0].as_str(), "items")?,
                    parse(rest[1].as_str(), "capacity")?,
                )
                .map_err(library_error)?,
            );
        }
        "stress" => {
            require_count(rest.len(), 3, command)?;
            print_queue(
                run_stress(
                    parse(rest[0].as_str(), "P")?,
                    parse(rest[1].as_str(), "C")?,
                    parse(rest[2].as_str(), "items")?,
                )
                .map_err(library_error)?,
            );
        }
        "bench" => {
            require_count(rest.len(), 5, command)?;
            let algorithm = match rest[0].as_str() {
                "mpmc" => BenchAlgorithm::Mpmc,
                "mutex" => BenchAlgorithm::Mutex,
                other => return Err(format!("ожидалось mpmc|mutex, получено {other:?}")),
            };
            let result = run_bench(
                algorithm,
                parse(rest[1].as_str(), "P")?,
                parse(rest[2].as_str(), "C")?,
                parse(rest[3].as_str(), "items")?,
                parse(rest[4].as_str(), "cap")?,
            )
            .map_err(library_error)?;
            println!(
                "{{\"items\":{},\"seconds\":{:.6},\"items_per_sec\":{:.2}}}",
                result.items, result.seconds, result.items_per_sec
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
