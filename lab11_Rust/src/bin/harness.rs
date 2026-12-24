use pp_lab::{
    bench_executor, check_error_chain, check_future_promise, measure_chain, run_parallel_tasks,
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
    text.parse::<T>()
        .map_err(|_| format!("аргумент {what}: ожидалось целое число, получено {text:?}"))
}

fn need(actual: usize, expected: usize, usage_str: &str) -> Result<(), String> {
    if actual != expected {
        return Err(format!("использование: {usage_str}"));
    }
    Ok(())
}

fn escape_json(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out
}

fn run(args: &[String]) -> Result<(), String> {
    let Some(cmd) = args.first().map(String::as_str) else {
        usage();
        return Err("не указана команда".into());
    };
    let rest = &args[1..];

    match cmd {
        "info" => {
            need(args.len(), 1, "info")?;
            println!(r#"{{"lab":11,"language":"Rust","edition":"2024","model":"Future/Waker"}}"#);
        }
        "future" => {
            need(args.len(), 2, "future <waiters>")?;
            let r = check_future_promise(parse(&rest[0], "waiters")?)?;
            println!(
                r#"{{"waiters":{},"expected_waiters":{},"all_got_value":{},"second_set_refused":{},"error_propagated":{}}}"#,
                r.waiters, r.expected_waiters, r.all_got_value, r.second_set_refused, r.error_propagated
            );
        }
        "chain" => {
            need(args.len(), 2, "chain <depth>")?;
            let r = measure_chain(parse(&rest[0], "depth")?);
            println!(
                r#"{{"result":{},"expected":{},"depth":{},"seconds":{:.6}}}"#,
                r.result, r.expected, r.depth, r.seconds
            );
        }
        "parallel" | "stress" => {
            need(args.len(), 3, &format!("{cmd} <tasks> <threads>"))?;
            let r = run_parallel_tasks(parse(&rest[0], "tasks")?, parse(&rest[1], "threads")?)?;
            println!(
                r#"{{"sum":{},"expected":{},"tasks":{},"peak_concurrency":{},"threads":{},"seconds":{:.6}}}"#,
                r.sum, r.expected, r.tasks, r.peak_concurrency, r.threads, r.seconds
            );
        }
        "error" => {
            need(args.len(), 2, "error <depth>")?;
            let r = check_error_chain(parse(&rest[0], "depth")?);
            println!(
                r#"{{"propagated":{},"depth":{},"message":"{}"}}"#,
                r.propagated,
                r.depth,
                escape_json(&r.message)
            );
        }
        "bench" => {
            need(args.len(), 3, "bench <tasks> <threads>")?;
            let r = bench_executor(parse(&rest[0], "tasks")?, parse(&rest[1], "threads")?)?;
            println!(
                r#"{{"tasks":{},"seconds":{:.6},"tasks_per_sec":{:.6},"correct":{}}}"#,
                r.tasks, r.seconds, r.tasks_per_sec, r.correct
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
