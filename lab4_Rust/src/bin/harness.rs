use std::process::ExitCode;

use pp_lab::{run_bench, run_futures, run_nested, run_reject, run_shutdown, run_sum};

fn usage() {
    eprintln!(
        r#"использование: harness <команда> [аргументы]

Работа №4 поддерживает:
  info
  sum <W> <tasks>
  futures <W> <tasks>
  shutdown-wait <W> <tasks> <task_ms>
  shutdown-now <W> <tasks> <task_ms>
  reject <W>
  nested <W> <depth>
  stress <W> <tasks>
  bench <W> <tasks>"#
    );
}

fn parse<T: std::str::FromStr>(text: &str, what: &str) -> Result<T, String> {
    text.parse::<T>()
        .map_err(|_| format!("аргумент {what}: ожидалось число, получено {text:?}"))
}

fn run(args: &[String]) -> Result<(), String> {
    let Some(command) = args.first().map(String::as_str) else {
        usage();
        return Err("не указана команда".into());
    };
    let rest = &args[1..];

    match command {
        "info" => println!(r#"{{"lab":4,"language":"rust","cancellation":"stop_token"}}"#),

        "sum" | "stress" => {
            if rest.len() < 2 {
                usage();
                return Err("использование: sum <W> <tasks>".into());
            }
            let threads: usize = parse(&rest[0], "worker")?;
            let tasks: u64 = parse(&rest[1], "tasks")?;

            let result = run_sum(threads, tasks);
            println!(
                r#"{{"completed":{},"total":{},"expected":{},"rejected":{}}}"#,
                result.completed, result.total, result.expected, result.rejected
            );
        }

        "futures" => {
            if rest.len() < 2 {
                usage();
                return Err("использование: futures <W> <tasks>".into());
            }
            let threads: usize = parse(&rest[0], "worker")?;
            let tasks: u64 = parse(&rest[1], "tasks")?;

            let result = run_futures(threads, tasks);
            println!(
                r#"{{"sum":{},"expected":{},"abandoned":{}}}"#,
                result.sum, result.expected, result.abandoned
            );
        }

        "shutdown-wait" | "shutdown-now" => {
            if rest.len() < 3 {
                usage();
                return Err(
                    "использование: shutdown-wait|shutdown-now <W> <tasks> <task_ms>".into(),
                );
            }
            let threads: usize = parse(&rest[0], "worker")?;
            let tasks: u64 = parse(&rest[1], "tasks")?;
            let task_ms: u64 = parse(&rest[2], "task_ms")?;

            let result = run_shutdown(threads, tasks, task_ms, command == "shutdown-wait");
            println!(
                r#"{{"submitted":{},"completed":{},"elapsed_ms":{:.3}}}"#,
                result.submitted, result.completed, result.elapsed_ms
            );
        }

        "reject" => {
            if rest.is_empty() {
                usage();
                return Err("использование: reject <W>".into());
            }
            let threads: usize = parse(&rest[0], "worker")?;

            let result = run_reject(threads);
            println!(
                r#"{{"accepted_before":{},"accepted_after":{},"rejected":{}}}"#,
                result.accepted_before,
                result.accepted_after,
                if result.rejected { "true" } else { "false" }
            );
        }

        "nested" => {
            if rest.len() < 2 {
                usage();
                return Err("использование: nested <W> <depth>".into());
            }
            let threads: usize = parse(&rest[0], "worker")?;
            let depth: u32 = parse(&rest[1], "depth")?;

            let result = run_nested(threads, depth)?;
            println!(
                r#"{{"completed":{},"expected":{}}}"#,
                result.completed, result.expected
            );
        }

        "bench" => {
            if rest.len() < 2 {
                usage();
                return Err("использование: bench <W> <tasks>".into());
            }
            let threads: usize = parse(&rest[0], "worker")?;
            let tasks: u64 = parse(&rest[1], "tasks")?;

            let result = run_bench(threads, tasks)?;
            println!(
                r#"{{"tasks":{},"seconds":{:.6},"tasks_per_sec":{:.2}}}"#,
                result.tasks, result.seconds, result.tasks_per_sec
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
