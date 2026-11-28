use std::process::ExitCode;

use pp_lab::{
    run_barrier, run_bench_queue, run_latch, run_notify_storm, run_queue, run_semaphore,
};

fn usage() {
    eprintln!(
        r#"использование: harness <команда> [аргументы]

Работа №3 поддерживает:
  info
  semaphore <T> <permits> <N>
  queue <P> <C> <items> <capacity>
  barrier <T> <rounds>
  latch <T>
  notify-storm <C> <items>
  stress <T> <N>
  bench-queue <P> <C> <items> <capacity>"#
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
        "info" => println!(
            r#"{{"lab":3,"language":"rust","waiting":"park_unpark"}}"#
        ),

        "semaphore" => {
            if rest.len() < 3 {
                usage();
                return Err("использование: semaphore <T> <permits> <N>".into());
            }
            let threads: usize = parse(&rest[0], "threads")?;
            let permits: u32 = parse(&rest[1], "permits")?;
            let n: u64 = parse(&rest[2], "n")?;

            let result = run_semaphore(threads, permits, n);
            println!(
                r#"{{"total":{},"expected":{},"max_inside":{},"permits":{}}}"#,
                result.total, result.expected, result.max_inside, result.permits
            );
        }

        "queue" | "stress" => {
            let (producers, consumers, items, capacity) = if command == "stress" {
                if rest.len() < 2 {
                    usage();
                    return Err("использование: stress <T> <N>".into());
                }
                let threads: usize = parse(&rest[0], "threads")?;
                let items: u64 = parse(&rest[1], "items")?;
                (threads, threads, items, 16)
            } else {
                if rest.len() < 4 {
                    usage();
                    return Err("использование: queue <P> <C> <items> <capacity>".into());
                }
                (
                    parse(&rest[0], "producers")?,
                    parse(&rest[1], "consumers")?,
                    parse(&rest[2], "items")?,
                    parse(&rest[3], "capacity")?,
                )
            };

            let result = run_queue(producers, consumers, items, capacity);
            println!(
                r#"{{"produced":{},"consumed":{},"sum":{},"expected_sum":{}}}"#,
                result.produced, result.consumed, result.sum, result.expected_sum
            );
        }

        "barrier" => {
            if rest.len() < 2 {
                usage();
                return Err("использование: barrier <T> <rounds>".into());
            }
            let threads: usize = parse(&rest[0], "threads")?;
            let rounds: u64 = parse(&rest[1], "rounds")?;

            let result = run_barrier(threads, rounds);
            println!(
                r#"{{"leaders":{},"violations":{},"rounds":{},"threads":{},"expected_leaders":{}}}"#,
                result.leaders,
                result.violations,
                result.rounds,
                result.threads,
                result.expected_leaders
            );
        }

        "latch" => {
            if rest.is_empty() {
                usage();
                return Err("использование: latch <T>".into());
            }
            let threads: usize = parse(&rest[0], "threads")?;

            let result = run_latch(threads);
            println!(
                r#"{{"threads":{},"completed":{},"premature":{}}}"#,
                result.threads, result.completed, result.premature
            );
        }

        "notify-storm" => {
            if rest.len() < 2 {
                usage();
                return Err("использование: notify-storm <C> <items>".into());
            }
            let consumers: usize = parse(&rest[0], "consumers")?;
            let items: u64 = parse(&rest[1], "items")?;

            let result = run_notify_storm(consumers, items);
            println!(
                r#"{{"consumed":{},"expected":{},"notifications":{}}}"#,
                result.consumed, result.expected, result.notifications
            );
        }

        "bench-queue" => {
            if rest.len() < 4 {
                usage();
                return Err("использование: bench-queue <P> <C> <items> <capacity>".into());
            }
            let producers: usize = parse(&rest[0], "producers")?;
            let consumers: usize = parse(&rest[1], "consumers")?;
            let items: u64 = parse(&rest[2], "items")?;
            let capacity: usize = parse(&rest[3], "capacity")?;

            let result = run_bench_queue(producers, consumers, items, capacity);
            println!(
                r#"{{"items":{},"seconds":{:.6},"items_per_sec":{:.2}}}"#,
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
