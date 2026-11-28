use pp_lab::{
    BenchmarkPairReport, SchedulerMode, StealStatus, WorkStealingDeque, benchmark_fib,
    benchmark_pair, fibonacci_expected, fibonacci_sequential, fibonacci_task_count, run_deque,
    run_fib, run_steal,
};
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::thread;

fn owner_push(queue: &WorkStealingDeque, value: u64) {
    unsafe { queue.push(value) };
}

fn owner_push_pair(queue: &WorkStealingDeque, first: u64, second: u64) {
    unsafe { queue.push_pair(first, second) };
}

fn owner_pop(queue: &WorkStealingDeque) -> Option<u64> {
    unsafe { queue.pop() }
}

fn owner_growth_count(queue: &WorkStealingDeque) -> usize {
    unsafe { queue.growth_count() }
}

fn owner_retained_buffers(queue: &WorkStealingDeque) -> usize {
    unsafe { queue.retained_buffers() }
}

fn check_fib(n: u32, threads: usize, mode: SchedulerMode) {
    let report = run_fib(n, threads, mode).unwrap();
    assert!(report.correct, "{report:?}");
    assert_eq!(report.result, fibonacci_expected(n));
    assert_eq!(report.expected, fibonacci_expected(n));
    assert_eq!(report.tasks, fibonacci_task_count(n));
    assert_eq!(report.pending, 0);
    assert_eq!(report.threads, threads);
    assert_eq!(report.per_worker.len(), threads);
    if mode == SchedulerMode::Shared {
        assert_eq!(report.steals, 0);
        assert_eq!(report.attempts, 0);
    }
}

fn check_steal(thieves: usize) {
    const ITEMS: usize = 200_000;
    let report = run_steal(thieves, ITEMS).unwrap();
    assert!(report.correct, "{report:?}");
    assert_eq!(report.pushed, ITEMS);
    assert_eq!(report.retrieved, ITEMS);
    assert_eq!(report.unique, ITEMS);
    assert_eq!(report.duplicates, 0);
    assert_eq!(report.sum, report.expected_sum);
    assert_eq!(report.xor_value, report.expected_xor);
    assert!(report.steals > 0);
}

fn assert_pair(pair: &BenchmarkPairReport, n: u32, threads: usize, rounds: usize) {
    assert!(pair.ws.correct, "{pair:?}");
    assert!(pair.shared.correct, "{pair:?}");
    assert_eq!(pair.ws.tasks, fibonacci_task_count(n));
    assert_eq!(pair.ws.tasks, pair.shared.tasks);
    assert_eq!(pair.ws.threads, threads);
    assert_eq!(pair.shared.threads, threads);
    assert!(pair.ws.steals > 0);
    assert_eq!(pair.shared.steals, 0);
    assert_eq!(pair.rounds, rounds);
    assert!(pair.ws.seconds < pair.shared.seconds, "{pair:?}");
    assert!(pair.paired_wins > rounds / 2, "{pair:?}");
    eprintln!(
        "  paired bench n={n} threads={threads} rounds={rounds}: ws {:.9} s, shared {:.9} s, speedup {:.3}x, wins {}/{}",
        pair.ws.seconds, pair.shared.seconds, pair.speedup, pair.paired_wins, rounds
    );
}

#[test]
fn owner_lifo_empty_growth_and_retained_buffers() {
    let queue = WorkStealingDeque::new(16);
    assert_eq!(queue.capacity(), 16);
    assert!(queue.empty());
    assert_eq!(owner_pop(&queue), None);
    assert_eq!(owner_pop(&queue), None);
    for value in 1..=40 {
        owner_push(&queue, value);
    }
    assert!(owner_growth_count(&queue) > 0);
    assert!(queue.capacity() >= 64);
    assert_eq!(
        owner_retained_buffers(&queue),
        owner_growth_count(&queue) + 1
    );
    for value in (1..=40).rev() {
        assert_eq!(owner_pop(&queue), Some(value));
    }
    assert!(queue.empty());
    assert_eq!(owner_pop(&queue), None);
}

#[test]
fn pair_publication_lifo_fifo_and_capacity_one_growth() {
    let queue = WorkStealingDeque::new(1);
    owner_push_pair(&queue, 1, 2);
    assert_eq!(queue.capacity(), 2);
    assert_eq!(owner_retained_buffers(&queue), 2);
    let stolen = queue.steal();
    assert_eq!(stolen.status, StealStatus::Success);
    assert_eq!(stolen.value, Some(1));
    assert_eq!(owner_pop(&queue), Some(2));
    assert!(queue.empty());

    for value in 1..=100 {
        owner_push_pair(&queue, 2 * value - 1, 2 * value);
    }
    assert!(owner_growth_count(&queue) > 1);
    for value in (1..=100).rev() {
        assert_eq!(owner_pop(&queue), Some(2 * value));
        assert_eq!(owner_pop(&queue), Some(2 * value - 1));
    }
    assert!(queue.empty());
}

#[test]
fn thief_fifo_and_empty_outcome() {
    let queue = WorkStealingDeque::new(16);
    let empty = queue.steal();
    assert_eq!(empty.status, StealStatus::Empty);
    assert_eq!(empty.value, None);
    for value in 1..=20 {
        owner_push(&queue, value);
    }
    for value in 1..=20 {
        let result = queue.steal();
        assert_eq!(result.status, StealStatus::Success);
        assert_eq!(result.value, Some(value));
    }
    assert_eq!(queue.steal().status, StealStatus::Empty);
    assert!(queue.empty());
    assert_eq!(queue.successful_steals(), 20);
    assert_eq!(queue.aborted_steals(), 0);
}

#[test]
fn growth_keeps_every_task() {
    let queue = WorkStealingDeque::new(16);
    for value in 1..=10_000 {
        owner_push(&queue, value);
    }
    assert!(queue.capacity() >= 16_384);
    assert_eq!(
        owner_retained_buffers(&queue),
        owner_growth_count(&queue) + 1
    );
    for value in (1..=10_000).rev() {
        assert_eq!(owner_pop(&queue), Some(value));
    }
    assert!(queue.empty());
}

#[test]
fn last_item_has_one_winner_in_100000_rounds() {
    const ROUNDS: u64 = 100_000;
    let queue = WorkStealingDeque::new(16);
    let phase = AtomicU64::new(0);
    let owner_wins = AtomicUsize::new(0);
    let thief_wins = AtomicUsize::new(0);
    let invalid = AtomicBool::new(false);

    thread::scope(|scope| {
        scope.spawn(|| {
            for round in 0..ROUNDS {
                while phase.load(Ordering::Acquire) != 2 * round + 1 {
                    thread::yield_now();
                }
                let result = queue.steal();
                if result.status == StealStatus::Success {
                    if result.value != Some(round + 1) {
                        invalid.store(true, Ordering::Relaxed);
                    }
                    thief_wins.fetch_add(1, Ordering::Relaxed);
                }
                phase.store(2 * round + 2, Ordering::Release);
            }
        });

        for round in 0..ROUNDS {
            while phase.load(Ordering::Acquire) != 2 * round {
                thread::yield_now();
            }
            owner_push(&queue, round + 1);
            phase.store(2 * round + 1, Ordering::Release);
            if let Some(value) = owner_pop(&queue) {
                if value != round + 1 {
                    invalid.store(true, Ordering::Relaxed);
                }
                owner_wins.fetch_add(1, Ordering::Relaxed);
            }
            while phase.load(Ordering::Acquire) != 2 * round + 2 {
                thread::yield_now();
            }
        }
    });
    assert!(!invalid.load(Ordering::Relaxed));
    assert_eq!(
        owner_wins.load(Ordering::Relaxed) + thief_wins.load(Ordering::Relaxed),
        ROUNDS as usize
    );
    assert!(queue.empty());
}

#[test]
fn concurrent_growth_and_steals_have_no_loss_or_duplicates() {
    const ITEMS: u64 = 50_000;
    const THIEVES: usize = 4;
    let queue = WorkStealingDeque::new(16);
    let seen = (0..ITEMS as usize)
        .map(|_| AtomicU8::new(0))
        .collect::<Vec<_>>();
    let completed = AtomicUsize::new(0);
    let duplicates = AtomicUsize::new(0);
    let sum = AtomicU64::new(0);
    let xor_value = AtomicU64::new(0);
    let done = AtomicBool::new(false);
    let execute = |id: u64| {
        if seen[id as usize - 1]
            .compare_exchange(0, 1, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            duplicates.fetch_add(1, Ordering::Relaxed);
        }
        sum.fetch_add(id, Ordering::Relaxed);
        xor_value.fetch_xor(id, Ordering::Relaxed);
        completed.fetch_add(1, Ordering::Release);
    };

    thread::scope(|scope| {
        for _ in 0..THIEVES {
            scope.spawn(|| {
                while !done.load(Ordering::Acquire) {
                    let result = queue.steal();
                    if result.status == StealStatus::Success {
                        execute(result.value.expect("успешная кража"));
                    } else {
                        thread::yield_now();
                    }
                }
            });
        }
        for id in 1..=ITEMS {
            owner_push(&queue, id);
        }
        while let Some(id) = owner_pop(&queue) {
            execute(id);
        }
        done.store(true, Ordering::Release);
    });

    let expected_xor = (1..=ITEMS).fold(0u64, |acc, id| acc ^ id);
    assert_eq!(completed.load(Ordering::Relaxed), ITEMS as usize);
    assert_eq!(duplicates.load(Ordering::Relaxed), 0);
    assert_eq!(sum.load(Ordering::Relaxed), ITEMS * (ITEMS + 1) / 2);
    assert_eq!(xor_value.load(Ordering::Relaxed), expected_xor);
    assert!(owner_growth_count(&queue) > 0);
    assert_eq!(
        owner_retained_buffers(&queue),
        owner_growth_count(&queue) + 1
    );
}

#[test]
fn steal_one_thief_200000_items() {
    check_steal(1);
}

#[test]
fn steal_two_thieves_200000_items() {
    check_steal(2);
}

#[test]
fn steal_four_thieves_200000_items() {
    check_steal(4);
}

#[test]
fn steal_seven_thieves_200000_items() {
    check_steal(7);
}

#[test]
fn steal_boundaries() {
    let zero = run_steal(0, 0).unwrap();
    assert!(zero.correct);
    assert_eq!(zero.retrieved, 0);
    let one = run_steal(1, 1).unwrap();
    assert!(one.correct);
    assert_eq!(one.sum, 1);
    let several = run_steal(7, 31).unwrap();
    assert!(several.correct, "{several:?}");
    assert_eq!(several.duplicates, 0);
}

#[test]
fn deque_scenario_checks_contract() {
    for operations in [0, 1, 16, 17, 64, 1000] {
        let report = run_deque(operations).unwrap();
        assert!(report.lifo);
        assert!(report.empty_pop_null);
        assert_eq!(report.popped, operations);
        assert_eq!(report.initial_capacity, 16);
        assert_eq!(report.grew, operations > 16);
    }
}

#[test]
fn sequential_fibonacci_matches_reference_until_u64_limit() {
    assert_eq!(fibonacci_expected(93), 12_200_160_415_121_876_738);
    for n in 0..=93 {
        assert_eq!(fibonacci_sequential(n), fibonacci_expected(n));
    }
    assert_eq!(fibonacci_task_count(20), 1);
    assert_eq!(fibonacci_task_count(21), 3);
    assert_eq!(fibonacci_task_count(34), 1973);
}

#[test]
fn fib_one_thread_both_modes() {
    for mode in [SchedulerMode::WorkStealing, SchedulerMode::Shared] {
        check_fib(34, 1, mode);
    }
}

#[test]
fn fib_two_threads_both_modes() {
    for mode in [SchedulerMode::WorkStealing, SchedulerMode::Shared] {
        check_fib(34, 2, mode);
    }
}

#[test]
fn fib_four_threads_both_modes() {
    for mode in [SchedulerMode::WorkStealing, SchedulerMode::Shared] {
        check_fib(34, 4, mode);
    }
}

#[test]
fn fib_eight_threads_both_modes() {
    for mode in [SchedulerMode::WorkStealing, SchedulerMode::Shared] {
        check_fib(34, 8, mode);
    }
}

#[test]
fn fib_sixteen_threads_both_modes() {
    for mode in [SchedulerMode::WorkStealing, SchedulerMode::Shared] {
        check_fib(34, 16, mode);
    }
}

#[test]
fn small_fib_trees_and_threshold_twenty() {
    for n in [0, 1, 2, 19, 20, 21, 22] {
        for threads in [1, 4, 16] {
            for mode in [SchedulerMode::WorkStealing, SchedulerMode::Shared] {
                check_fib(n, threads, mode);
            }
        }
    }
}

#[test]
fn every_worker_participates_and_work_is_stolen() {
    for mode in [SchedulerMode::WorkStealing, SchedulerMode::Shared] {
        for _ in 0..16 {
            let report = run_fib(34, 16, mode).unwrap();
            assert!(report.correct, "{report:?}");
            assert!(report.min_per_worker > 0, "{report:?}");
            if mode == SchedulerMode::WorkStealing {
                assert!(report.steals > 0, "{report:?}");
            }
        }
    }
    let report = run_fib(44, 16, SchedulerMode::WorkStealing).unwrap();
    assert!(report.correct);
    assert!(report.steals > 0);
    assert!(report.min_per_worker > 0);
    assert!(report.max_per_worker >= report.min_per_worker);
}

#[test]
fn pending_reservation_survives_64_repeated_runs() {
    for _ in 0..64 {
        check_fib(30, 8, SchedulerMode::WorkStealing);
        check_fib(30, 8, SchedulerMode::Shared);
    }
}

#[test]
fn alternating_ws_shared_benchmarks_validate_results() {
    let pair = benchmark_pair(44, 8, 11).unwrap();
    assert!(pair.ws.correct, "{pair:?}");
    assert!(pair.shared.correct, "{pair:?}");
    assert_eq!(pair.ws.tasks, fibonacci_task_count(44));
    assert_eq!(pair.ws.tasks, pair.shared.tasks);
    assert_eq!(pair.ws.threads, 8);
    assert_eq!(pair.shared.threads, 8);
    assert!(pair.ws.steals > 0);
    assert_eq!(pair.shared.steals, 0);
    assert_eq!(pair.rounds, 11);
    let ws = benchmark_fib(44, 8, SchedulerMode::WorkStealing).unwrap();
    let shared = benchmark_fib(44, 8, SchedulerMode::Shared).unwrap();
    assert!(ws.correct && shared.correct);
    assert_eq!(ws.tasks, shared.tasks);
}

#[test]
#[ignore = "сравнение времени требует изолированного запуска"]
fn ws_wins_shared_in_isolated_benchmark() {
    assert_pair(&benchmark_pair(44, 8, 11).unwrap(), 44, 8, 11);
}

#[test]
fn scheduler_json_is_exactly_one_line() {
    let report = run_fib(34, 4, SchedulerMode::WorkStealing).unwrap();
    let json = report.json();
    assert_eq!(json.lines().count(), 1, "{json:?}");
    assert!(json.starts_with("{\"result\":"));
    assert!(json.ends_with('}'));
}

#[test]
fn zero_threads_are_rejected() {
    assert!(run_fib(34, 0, SchedulerMode::WorkStealing).is_err());
    assert!(run_fib(34, 0, SchedulerMode::Shared).is_err());
    assert!(benchmark_fib(34, 0, SchedulerMode::WorkStealing).is_err());
    assert!(benchmark_pair(34, 0, 3).is_err());
}

#[test]
fn push_pair_from_unit_capacity_grows_to_fit_both_items() {
    let queue = WorkStealingDeque::new(1);
    owner_push(&queue, 10);
    owner_push_pair(&queue, 20, 30);
    assert!(queue.capacity() >= 4);
    assert_eq!(owner_pop(&queue), Some(30));
    assert_eq!(owner_pop(&queue), Some(20));
    assert_eq!(owner_pop(&queue), Some(10));
    assert_eq!(owner_pop(&queue), None);
}
