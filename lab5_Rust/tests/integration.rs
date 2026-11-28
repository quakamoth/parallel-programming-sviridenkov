use std::process::Command;

use pp_lab::hazard::{MAX_THREADS, NodePool, Registry};
use pp_lab::{TreiberStack, run_aba, run_bench, run_drain, run_stack};

fn naive_allowed() -> bool {
    std::env::var_os("PP_TSAN").is_none()
}

fn new_stack() -> (TreiberStack, std::sync::Arc<NodePool>) {
    let pool = std::sync::Arc::new(NodePool::new());
    let registry = std::sync::Arc::new(Registry::new(std::sync::Arc::clone(&pool)));
    (
        TreiberStack::new(std::sync::Arc::clone(&pool), registry),
        pool,
    )
}

fn harness(args: &[&str]) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_harness"))
        .args(args)
        .output()
        .expect("не удалось запустить harness")
}

fn assert_one_json_line(output: &std::process::Output) -> String {
    assert!(output.status.success(), "harness завершился ошибкой");
    assert!(output.stderr.is_empty(), "лишний вывод в stderr");
    let text = String::from_utf8(output.stdout.clone()).expect("stdout не UTF-8");
    assert_eq!(
        text.lines().count(),
        1,
        "ожидалась одна строка JSON: {text}"
    );
    assert!(text.starts_with('{') && text.ends_with("}\n"));
    text
}

#[test]
fn protocol_fields_and_thread_limits() {
    let info = assert_one_json_line(&harness(&["info"]));
    assert!(info.contains("\"lab\":5"));
    assert!(info.contains("\"reclamation\":\"hazard_pointers\""));

    let stack = assert_one_json_line(&harness(&["stack", "2", "100"]));
    assert!(stack.contains("\"freed\":"));
    assert!(!stack.contains("recycled"));

    let bench = assert_one_json_line(&harness(&["bench", "2", "100"]));
    assert!(bench.contains("\"operations\":"));
    assert!(!bench.contains("\"ops\":"));

    for args in [
        &["stack", "0", "1"][..],
        &["stack", "257", "1"][..],
        &["bench", "257", "1"][..],
        &["stack", "1", "1", "guarded"][..],
    ] {
        let output = harness(args);
        assert!(
            !output.status.success(),
            "команда {args:?} должна быть отвергнута"
        );
        assert!(output.stdout.is_empty(), "ошибка не должна печатать JSON");
    }
}

#[test]
fn drain_is_lifo() {
    let result = run_drain(1000);
    assert_eq!(result.popped, 1000);
    assert!(
        result.lifo,
        "стек обязан отдавать элементы в обратном порядке"
    );
    assert!(
        result.empty_pop_failed,
        "снятие с пустого стека обязано давать None"
    );
}

#[test]
fn push_pop_single_thread() {
    let (stack, _pool) = new_stack();
    for value in 1..=5 {
        stack.push(value);
    }

    assert_eq!(stack.pop(), Some(5));
    assert_eq!(stack.pop(), Some(4));
    assert!(!stack.is_empty());
}

#[test]
fn concurrent_sum_is_consistent() {
    for threads in [1, 2, 8, 16, 33] {
        let result = run_stack(threads, 2000, false);
        assert_eq!(result.pushed, threads as u64 * 2000);
        assert_eq!(result.push_sum, result.pop_sum + result.remaining_sum);
        assert_eq!(result.remaining_sum, 0, "после слива стек обязан быть пуст");
    }
}

#[test]
fn aba_is_reproduced_without_protection() {
    if !naive_allowed() {
        return;
    }

    let result = run_aba("naive");
    assert_eq!(result.pushed_sum, 7);
    assert_eq!(result.popped_sum, 4);
    assert_eq!(result.remaining_sum, 5);
    assert!(result.reproduced, "наивная версия обязана ловить ABA");
}

#[test]
fn aba_is_prevented_by_hazard_pointers() {
    let result = run_aba("guarded");
    assert_eq!(result.pushed_sum, 7);
    assert_eq!(result.popped_sum, 4);
    assert_eq!(result.remaining_sum, 3);
    assert!(!result.reproduced, "защищённая версия не должна ловить ABA");
    assert_eq!(result.pushed_sum, result.popped_sum + result.remaining_sum);
}

#[test]
fn memory_stays_bounded_on_naive_reuse() {
    if !naive_allowed() {
        return;
    }

    let result = run_stack(8, 15_000, true);
    assert_eq!(result.pushed, 120_000);
    assert!(result.allocated > 0);
    assert!(result.freed > 0);
    let share = result.allocated as f64 / result.pushed as f64;
    assert!(
        share <= 0.20,
        "выделено {} узлов на {} укладок — это {:.1}%",
        result.allocated,
        result.pushed,
        share * 100.0
    );
}

#[test]
fn hazard_slots_do_not_wrap_and_missing_slot_stops_pop() {
    let pool = std::sync::Arc::new(NodePool::new());
    let registry = std::sync::Arc::new(Registry::new(std::sync::Arc::clone(&pool)));
    let stack = TreiberStack::new(
        std::sync::Arc::clone(&pool),
        std::sync::Arc::clone(&registry),
    );
    stack.push(42);

    let guards: Vec<_> = (0..MAX_THREADS)
        .map(|_| registry.guard().expect("слот должен быть доступен"))
        .collect();
    assert!(registry.guard().is_none(), "лимит не должен заворачиваться");

    assert_eq!(stack.pop(), None, "без слота pop нельзя продолжать");
    assert!(!stack.is_empty(), "голова не должна быть потеряна");
    assert_eq!(pool.freed(), 0, "без защиты узел нельзя освобождать");

    drop(guards);
    assert_eq!(stack.pop(), Some(42));
}

#[test]
fn registry_and_stack_drop_release_all_deferred_nodes() {
    let pool = std::sync::Arc::new(NodePool::new());
    {
        let registry = std::sync::Arc::new(Registry::new(std::sync::Arc::clone(&pool)));
        let stack = TreiberStack::new(std::sync::Arc::clone(&pool), registry);
        for value in 1..=100 {
            stack.push(value);
        }
        for expected in (1..=100).rev() {
            assert_eq!(stack.pop(), Some(expected));
        }
        assert_eq!(pool.freed(), 0);
    }

    assert_eq!(pool.freed(), pool.allocated());
    assert_eq!(pool.free_len(), pool.allocated() as usize);
}

#[test]
fn guard_protects_and_clears() {
    let pool = std::sync::Arc::new(NodePool::new());
    let registry = Registry::new(std::sync::Arc::clone(&pool));
    let guard = registry.guard().expect("слот доступен");
    guard.protect(std::ptr::null_mut());
    guard.clear();
}

#[test]
fn concurrent_push_pop_do_not_lose_elements() {
    let (stack, _pool) = new_stack();
    let stack = std::sync::Arc::new(stack);

    std::thread::scope(|scope| {
        for thread_index in 0..4u64 {
            let stack = std::sync::Arc::clone(&stack);
            scope.spawn(move || {
                for step in 0..1000u64 {
                    stack.push(thread_index * 1000 + step);
                }
            });
        }
    });

    let mut count = 0;
    while stack.pop().is_some() {
        count += 1;
    }
    assert_eq!(count, 4000, "ни один элемент не должен потеряться");
}

#[test]
fn bench_reports_positive_throughput() {
    let result = run_bench(4, 2000, false);
    assert!(result.operations > 0);
    assert!(result.ops_per_sec > 0.0);
}

#[test]
fn lock_free_retire_scans_at_threshold_and_keeps_protected() {
    let pool = std::sync::Arc::new(NodePool::new());
    let registry = Registry::new(std::sync::Arc::clone(&pool));
    let guard = registry.guard().expect("слот доступен");

    let count = (2 * MAX_THREADS) as u64;
    let protected = pool.allocate(999);
    guard.protect(protected);

    unsafe {
        registry.retire(guard.slot(), protected);
        for value in 1..count {
            let node = pool.allocate(value);
            registry.retire(guard.slot(), node);
        }
    }

    assert_eq!(registry.pending_len(), 1);
    assert_eq!(pool.freed(), count - 1);
    guard.clear();
}
