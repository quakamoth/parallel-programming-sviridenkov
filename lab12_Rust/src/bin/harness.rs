use pp_lab::{bench_pipeline, check_channel, check_scope, run_cancel, run_pipeline};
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
            println!(r#"{{"lab":12,"language":"Rust","edition":"2024","cancellation":"CancelToken"}}"#);
        }
        "channel" => {
            need(args.len(), 5, "channel <cap> <items> <senders> <receivers>")?;
            let r = check_channel(
                parse(&rest[0], "cap")?,
                parse(&rest[1], "items")?,
                parse(&rest[2], "senders")?,
                parse(&rest[3], "receivers")?,
            )?;
            println!(
                r#"{{"sent":{},"received":{},"sum":{},"expected_sum":{},"xor":{},"expected_xor":{},"send_blocks":{},"send_after_close_refused":{},"receive_after_close_drains":{}}}"#,
                r.sent, r.received, r.sum, r.expected_sum, r.xor_value, r.expected_xor,
                r.send_blocks, r.send_after_close_refused, r.receive_after_close_drains
            );
        }
        "pipeline" | "stress" => {
            let (items, stages, cap) = if cmd == "stress" {
                need(args.len(), 3, "stress <items> <stages>")?;
                (parse(&rest[0], "items")?, parse(&rest[1], "stages")?, 8usize)
            } else {
                need(args.len(), 4, "pipeline <items> <stages> <cap>")?;
                (parse(&rest[0], "items")?, parse(&rest[1], "stages")?, parse(&rest[2], "cap")?)
            };
            let r = run_pipeline(items, stages, cap)?;
            println!(
                r#"{{"items":{},"stages":{},"checksum":{},"expected":{},"received":{}}}"#,
                r.items, r.stages, r.checksum, r.expected, r.received
            );
        }
        "cancel" => {
            need(args.len(), 3, "cancel <stages> <hold_ms>")?;
            let r = run_cancel(parse(&rest[0], "stages")?, parse(&rest[1], "hold_ms")?)?;
            println!(
                r#"{{"elapsed_ms":{:.3},"processed":{},"spawned":{},"completed":{},"all_joined":{}}}"#,
                r.elapsed_ms, r.processed, r.spawned, r.completed, r.all_joined
            );
        }
        "scope" => {
            if !(2..=3).contains(&args.len()) {
                return Err("использование: scope <children> [fail]".into());
            }
            let fail = if rest.len() == 2 {
                if rest[1] != "fail" {
                    return Err("ожидался флаг fail".into());
                }
                true
            } else {
                false
            };
            let r = check_scope(parse(&rest[0], "children")?, fail)?;
            println!(
                r#"{{"spawned":{},"completed":{},"error_propagated":{},"message":"{}"}}"#,
                r.spawned, r.completed, r.error_propagated, escape_json(&r.message)
            );
        }
        "bench" => {
            need(args.len(), 4, "bench <items> <stages> <cap>")?;
            let r = bench_pipeline(
                parse(&rest[0], "items")?,
                parse(&rest[1], "stages")?,
                parse(&rest[2], "cap")?,
            )?;
            println!(
                r#"{{"items":{},"seconds":{:.6},"items_per_sec":{:.6},"correct":{}}}"#,
                r.items, r.seconds, r.items_per_sec, r.correct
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
