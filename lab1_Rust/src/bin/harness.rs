use std::process::ExitCode;

use pp_lab::{
    RuntimeOrder, SpscQueue, bench_counter, bench_spsc, run_counter, run_litmus, run_spsc,
};

fn usage() {
    eprintln!(
        r#"использование: harness <команда> [аргументы]

Работа №1 поддерживает:
  info
  counter <T> <N> <relaxed|seqcst> [--cas]
  litmus <N> <relaxed|seqcst>
  spsc <capacity> <items>
  bench-counter <T> <N> <ordering>
  bench-spsc <capacity> <items>
  capacity <N>"#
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
        "info" => println!(r#"{{"lab":1,"language":"rust","edition":"2024","cache_line":64}}"#),

        "counter" => {
            if rest.len() < 3 || rest.len() > 4 {
                usage();
                return Err("использование: counter <T> <N> <relaxed|seqcst> [--cas]".into());
            }
            let threads: usize = parse(&rest[0], "threads")?;
            let n: u64 = parse(&rest[1], "n")?;
            let order = RuntimeOrder::parse(&rest[2])?;
            let cas = match rest.get(3).map(String::as_str) {
                None => false,
                Some("--cas") => true,
                Some(flag) => return Err(format!("неизвестный флаг: {flag}")),
            };

            let total = run_counter(threads, n, order, cas);
            let expected = threads as u64 * n;
            println!(
                r#"{{"total":{total},"expected":{expected},"ordering":"{}","cas":{cas}}}"#,
                order.as_str()
            );
        }

        "litmus" => {
            if rest.len() < 2 {
                usage();
                return Err("использование: litmus <N> <relaxed|seqcst>".into());
            }
            let iterations: u64 = parse(&rest[0], "n")?;
            let order = RuntimeOrder::parse(&rest[1])?;

            let result = run_litmus(iterations, order);
            println!(
                r#"{{"iterations":{},"both_zero":{},"r1_only":{},"r2_only":{},"both_one":{}}}"#,
                result.iterations,
                result.both_zero,
                result.r1_only,
                result.r2_only,
                result.both_one
            );
        }

        "spsc" => {
            if rest.len() < 2 {
                usage();
                return Err("использование: spsc <capacity> <items>".into());
            }
            let capacity: usize = parse(&rest[0], "capacity")?;
            let items: u64 = parse(&rest[1], "items")?;

            let result = run_spsc(capacity, items);
            println!(
                r#"{{"popped":{},"sum":{},"ordered":{},"capacity":{},"seconds":{:.6}}}"#,
                result.popped, result.sum, result.ordered, result.capacity, result.seconds
            );
        }

        "bench-counter" => {
            if rest.len() < 3 {
                usage();
                return Err("использование: bench-counter <T> <N> <ordering>".into());
            }
            let threads: usize = parse(&rest[0], "threads")?;
            let n: u64 = parse(&rest[1], "n")?;
            let order = RuntimeOrder::parse(&rest[2])?;

            let result = bench_counter(threads, n, order, false);
            println!(
                r#"{{"ops":{},"seconds":{:.6},"ops_per_sec":{:.2}}}"#,
                result.ops, result.seconds, result.ops_per_sec
            );
        }

        "bench-spsc" => {
            if rest.len() < 2 {
                usage();
                return Err("использование: bench-spsc <capacity> <items>".into());
            }
            let capacity: usize = parse(&rest[0], "capacity")?;
            let items: u64 = parse(&rest[1], "items")?;

            let result = bench_spsc(capacity, items);
            println!(
                r#"{{"items":{},"seconds":{:.6},"items_per_sec":{:.2}}}"#,
                result.ops, result.seconds, result.ops_per_sec
            );
        }

        "capacity" => {
            let requested: usize = match rest.first() {
                Some(text) => parse(text, "capacity")?,
                None => 1,
            };
            let queue: SpscQueue<u64> = SpscQueue::new(requested);
            println!(
                r#"{{"requested":{requested},"capacity":{}}}"#,
                queue.capacity()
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
