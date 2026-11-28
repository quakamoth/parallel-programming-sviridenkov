use std::process::ExitCode;

use pp_lab::hazard::MAX_THREADS;
use pp_lab::{run_aba, run_bench, run_drain, run_stack};

fn usage() {
    eprintln!(
        r#"использование: harness <команда> [аргументы]

Работа №5 поддерживает:
  info
  stack <T> <ops> [naive]
  aba <naive|guarded>
  drain <items>
  stress <T> <ops>
  bench <T> <ops> [naive]"#
    );
}

fn parse<T: std::str::FromStr>(text: &str, what: &str) -> Result<T, String> {
    text.parse::<T>()
        .map_err(|_| format!("аргумент {what}: ожидалось число, получено {text:?}"))
}

fn parse_threads(text: &str) -> Result<usize, String> {
    let threads = parse(text, "threads")?;
    if threads == 0 || threads > MAX_THREADS {
        return Err(format!(
            "аргумент threads: ожидалось число от 1 до {MAX_THREADS}, получено {threads}"
        ));
    }
    Ok(threads)
}

fn parse_naive(rest: &[String]) -> Result<bool, String> {
    if rest.len() > 3 {
        return Err("лишние аргументы команды".into());
    }
    match rest.get(2).map(String::as_str) {
        None => Ok(false),
        Some("naive") => Ok(true),
        Some(mode) => Err(format!("режим {mode:?}: ожидалось naive")),
    }
}

fn run(args: &[String]) -> Result<(), String> {
    let Some(command) = args.first().map(String::as_str) else {
        usage();
        return Err("не указана команда".into());
    };
    let rest = &args[1..];

    match command {
        "info" => {
            if !rest.is_empty() {
                return Err("команда info не принимает аргументов".into());
            }
            println!(r#"{{"lab":5,"language":"rust","reclamation":"hazard_pointers"}}"#);
        }

        "stack" | "stress" => {
            if rest.len() < 2 {
                usage();
                return Err("использование: stack <T> <ops> [naive]".into());
            }
            let threads = parse_threads(&rest[0])?;
            let ops = parse(&rest[1], "ops")?;
            let naive = parse_naive(rest)?;

            let result = run_stack(threads, ops, naive);
            println!(
                r#"{{"pushed":{},"popped":{},"push_sum":{},"pop_sum":{},"remaining_sum":{},"allocated":{},"freed":{}}}"#,
                result.pushed,
                result.popped,
                result.push_sum,
                result.pop_sum,
                result.remaining_sum,
                result.allocated,
                result.freed
            );
        }

        "aba" => {
            if rest.len() != 1 {
                usage();
                return Err("использование: aba <naive|guarded>".into());
            }
            let mode = rest[0].as_str();
            if mode != "naive" && mode != "guarded" {
                usage();
                return Err(format!("режим {mode:?}: ожидалось naive или guarded"));
            }

            let result = run_aba(mode);
            println!(
                r#"{{"mode":"{}","reproduced":{},"pushed_sum":{},"popped_sum":{},"remaining_sum":{}}}"#,
                result.mode,
                if result.reproduced { "true" } else { "false" },
                result.pushed_sum,
                result.popped_sum,
                result.remaining_sum
            );
        }

        "drain" => {
            if rest.len() != 1 {
                usage();
                return Err("использование: drain <items>".into());
            }
            let items = parse(&rest[0], "items")?;

            let result = run_drain(items);
            println!(
                r#"{{"popped":{},"lifo":{},"empty_pop_failed":{}}}"#,
                result.popped, result.lifo, result.empty_pop_failed
            );
        }

        "bench" => {
            if rest.len() < 2 {
                usage();
                return Err("использование: bench <T> <ops> [naive]".into());
            }
            let threads = parse_threads(&rest[0])?;
            let ops = parse(&rest[1], "ops")?;
            let naive = parse_naive(rest)?;

            let result = run_bench(threads, ops, naive);
            println!(
                r#"{{"operations":{},"seconds":{:.6},"ops_per_sec":{:.2}}}"#,
                result.operations, result.seconds, result.ops_per_sec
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
