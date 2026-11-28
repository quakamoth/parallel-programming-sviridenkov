use std::process::ExitCode;

use pp_lab::{
    Impl, run_bench, run_mutex, run_rw_nostarve, run_rw_parallel, run_rwlock, run_trylock,
};

fn usage() {
    eprintln!(
        r#"использование: harness <команда> [аргументы]

Работа №2 поддерживает:
  info
  mutex <T> <N> [mutex|spin|std]
  trylock
  rwlock <R> <W> <N>
  rw-parallel <R> <hold_us>
  rw-nostarve <R> <duration_ms>
  stress <T> <N>
  bench <impl> <T> <N>"#
    );
}

fn parse<T: std::str::FromStr>(text: &str, what: &str) -> Result<T, String> {
    text.parse::<T>()
        .map_err(|_| format!("аргумент {what}: ожидалось число, получено {text:?}"))
}

fn run(args: &[String]) -> Result<i32, String> {
    let Some(command) = args.first().map(String::as_str) else {
        usage();
        return Err("не указана команда".into());
    };
    let rest = &args[1..];

    match command {
        "info" => println!(r#"{{"lab":2,"language":"rust","waiting":"park_unpark"}}"#),

        "mutex" | "stress" => {
            if rest.len() < 2 {
                usage();
                return Err(format!("использование: {command} <T> <N> [mutex|spin|std]"));
            }
            let threads: usize = parse(&rest[0], "threads")?;
            let n: u64 = parse(&rest[1], "n")?;
            let impl_kind = match rest.get(2) {
                Some(text) => Impl::parse(text)?,
                None => Impl::Custom,
            };

            let result = run_mutex(impl_kind, threads, n);
            println!(
                r#"{{"total":{},"expected":{},"max_inside":{},"seconds":{:.6}}}"#,
                result.total, result.expected, result.max_inside, result.seconds
            );
        }

        "trylock" => {
            let result = run_trylock();
            println!(r#"{{"ok":{},"checks":{}}}"#, result.ok, result.checks);
            if !result.ok {
                eprintln!("провалена проверка: {}", result.failed_at);
                return Ok(1);
            }
        }

        "rwlock" => {
            if rest.len() < 3 {
                usage();
                return Err("использование: rwlock <R> <W> <N>".into());
            }
            let readers: usize = parse(&rest[0], "readers")?;
            let writers: usize = parse(&rest[1], "writers")?;
            let n: u64 = parse(&rest[2], "n")?;

            let result = run_rwlock(readers, writers, n);
            println!(
                r#"{{"reads":{},"writes":{},"expected_writes":{},"max_readers":{},"max_writers":{},"violations":{}}}"#,
                result.reads,
                result.writes,
                result.expected_writes,
                result.max_readers,
                result.max_writers,
                result.violations
            );
        }

        "rw-parallel" => {
            if rest.len() < 2 {
                usage();
                return Err("использование: rw-parallel <R> <hold_us>".into());
            }
            let readers: usize = parse(&rest[0], "readers")?;
            let hold_us: u64 = parse(&rest[1], "hold_us")?;

            let result = run_rw_parallel(readers, hold_us);
            println!(
                r#"{{"max_concurrent_readers":{}}}"#,
                result.max_concurrent_readers
            );
        }

        "rw-nostarve" => {
            if rest.len() < 2 {
                usage();
                return Err("использование: rw-nostarve <R> <duration_ms>".into());
            }
            let readers: usize = parse(&rest[0], "readers")?;
            let duration_ms: u64 = parse(&rest[1], "duration_ms")?;

            let result = run_rw_nostarve(readers, duration_ms);
            println!(
                r#"{{"writer_acquisitions":{},"max_wait_ms":{:.3},"total_ms":{:.3}}}"#,
                result.writer_acquisitions, result.max_wait_ms, result.total_ms
            );
        }

        "bench" => {
            if rest.len() < 3 {
                usage();
                return Err("использование: bench <impl> <T> <N>".into());
            }
            let impl_kind = Impl::parse(&rest[0])?;
            let threads: usize = parse(&rest[1], "threads")?;
            let n: u64 = parse(&rest[2], "n")?;

            let result = run_bench(impl_kind, threads, n);
            println!(
                r#"{{"ops":{},"seconds":{:.6},"ops_per_sec":{:.2}}}"#,
                result.ops, result.seconds, result.ops_per_sec
            );
        }

        other => {
            usage();
            return Err(format!("неизвестная команда: {other}"));
        }
    }

    Ok(0)
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match run(&args) {
        Ok(0) => ExitCode::SUCCESS,
        Ok(code) => ExitCode::from(code as u8),
        Err(error) => {
            eprintln!("ошибка: {error}");
            ExitCode::from(2)
        }
    }
}
