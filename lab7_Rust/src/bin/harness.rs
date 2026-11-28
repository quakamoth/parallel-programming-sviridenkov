use std::process::ExitCode;

use pp_lab::{
    Schedule, measure_median, parallel_map, parse_schedule, reference_checksum, schedule_name,
};

fn require_args(args: &[&str], min: usize, max: usize, usage: &str) -> Result<(), String> {
    if args.len() < min || args.len() > max {
        return Err(format!("использование: harness {usage}"));
    }
    Ok(())
}

fn parse_usize(text: &str) -> Result<usize, String> {
    if text.is_empty() || !text.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(format!("ожидалось неотрицательное целое число: {text}"));
    }
    text.parse()
        .map_err(|_| format!("число слишком велико: {text}"))
}

fn json_bool(value: bool) -> &'static str {
    if value { "true" } else { "false" }
}

fn print_map(args: &[&str], skew: bool, stress: bool) -> Result<(), String> {
    require_args(
        args,
        3,
        if stress { 3 } else { 4 },
        if stress {
            "stress <n> <threads>"
        } else if skew {
            "skew <n> <threads> [стратегия]"
        } else {
            "map <n> <threads> [стратегия]"
        },
    )?;
    let n = parse_usize(args[1])?;
    let threads = parse_usize(args[2])?;
    let schedule = if stress {
        Schedule::Static
    } else {
        parse_schedule(if args.len() == 4 { args[3] } else { "static" })?
    };
    let result = parallel_map(n, threads, schedule, skew)?;
    let expected = reference_checksum(n, skew)?;
    println!(
        r#"{{"checksum":{},"expected":{},"elements":{},"threads":{},"max_items":{},"min_items":{},"schedule":"{}","seconds":{}}}"#,
        result.checksum,
        expected,
        n,
        threads,
        result.max_items,
        result.min_items,
        schedule_name(schedule),
        result.seconds
    );
    Ok(())
}

fn run(args: &[&str]) -> Result<(), String> {
    let Some(command) = args.first().copied() else {
        return Err("команда не указана; см. info".into());
    };
    match command {
        "info" => {
            require_args(args, 1, 1, "info")?;
            println!(r#"{{"lab":7,"language":"rust","schedules":["static","dynamic","guided"]}}"#);
        }
        "map" => print_map(args, false, false)?,
        "skew" => print_map(args, true, false)?,
        "stress" => print_map(args, false, true)?,
        "reference" => {
            require_args(args, 2, 3, "reference <n> [skew]")?;
            let n = parse_usize(args[1])?;
            let skew = if args.len() == 3 {
                if args[2] != "skew" {
                    return Err("третий аргумент reference: skew".into());
                }
                true
            } else {
                false
            };
            let checksum = reference_checksum(n, skew)?;
            println!(
                r#"{{"elements":{},"checksum":{},"skew":{}}}"#,
                n,
                checksum,
                json_bool(skew)
            );
        }
        "speedup" => {
            require_args(args, 3, 3, "speedup <n> <threads>")?;
            let n = parse_usize(args[1])?;
            let threads = parse_usize(args[2])?;
            if threads == 0 {
                return Err("число потоков должно быть больше нуля".into());
            }
            let one = measure_median(n, 1, Schedule::Static, false, 5)?;
            let many = measure_median(n, threads, Schedule::Static, false, 5)?;
            let speedup = if one.seconds > 0.0 && many.seconds > 0.0 {
                one.seconds / many.seconds
            } else {
                0.0
            };
            println!(
                r#"{{"one_thread_sec":{},"many_threads_sec":{},"speedup":{},"checksums_match":{}}}"#,
                one.seconds,
                many.seconds,
                speedup,
                json_bool(one.checksum == many.checksum)
            );
        }
        "bench" => {
            require_args(args, 3, 4, "bench <n> <threads> [стратегия]")?;
            let n = parse_usize(args[1])?;
            let threads = parse_usize(args[2])?;
            let schedule = parse_schedule(if args.len() == 4 { args[3] } else { "static" })?;
            let measured = measure_median(n, threads, schedule, false, 5)?;
            if measured.checksum != reference_checksum(n, false)? {
                return Err("bench: checksum не совпал с эталоном".into());
            }
            let rate = if measured.seconds > 0.0 {
                n as f64 / measured.seconds
            } else {
                0.0
            };
            println!(
                r#"{{"elements":{},"seconds":{},"elements_per_sec":{}}}"#,
                n, measured.seconds, rate
            );
        }
        other => return Err(format!("неизвестная команда: {other}")),
    }
    Ok(())
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let refs: Vec<&str> = args.iter().map(String::as_str).collect();
    match run(&refs) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("ошибка: {error}");
            ExitCode::from(2)
        }
    }
}
