use pp_lab::{
    SchedulerMode, SpinLock, StealStatus, WorkStealingDeque, bench_fib, benchmark_pair,
    check_deque, check_steal, fib_seq, fib_task_count, run_fib,
};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread;

fn check_fib(n: u32, threads: usize, mode: SchedulerMode) {
    let r = run_fib(n, threads, mode).unwrap();
    assert!(r.correct && r.result == fib_seq(n) && r.tasks == fib_task_count(n) && r.pending == 0);
    assert_eq!(r.per_worker.len(), threads);
    if mode == SchedulerMode::Shared {
        assert_eq!(r.steals, 0);
        assert_eq!(r.attempts, 0);
    }
}

#[test]
fn deque_lifo_pair_fifo_and_growth() {
    let q = WorkStealingDeque::new(16);
    assert_eq!(q.capacity(), 16);
    assert!(q.empty());
    unsafe {
        assert_eq!(q.pop(), None);
        for v in 1..=40 {
            q.push(v);
        }
        assert!(q.growth_count() > 0 && q.capacity() >= 64);
        assert_eq!(q.retained_buffers(), q.growth_count() + 1);
        for v in (1..=40).rev() {
            assert_eq!(q.pop(), Some(v));
        }
        assert!(q.empty() && q.pop().is_none());
    }

    let q1 = WorkStealingDeque::new(1);
    unsafe { q1.push_pair(1, 2) };
    assert_eq!(q1.capacity(), 2);
    let st = q1.steal();
    assert_eq!(st.status, StealStatus::Success);
    assert_eq!(st.value, Some(1));
    assert_eq!(unsafe { q1.pop() }, Some(2));
    assert!(q1.empty());

    let q_fifo = WorkStealingDeque::new(16);
    assert_eq!(q_fifo.steal().status, StealStatus::Empty);
    for v in 1..=20 {
        unsafe { q_fifo.push(v) };
    }
    for v in 1..=20 {
        assert_eq!(q_fifo.steal().value, Some(v));
    }
    assert_eq!(q_fifo.successful_steals(), 20);
    assert_eq!(q_fifo.aborted_steals(), 0);
}

#[test]
fn last_item_single_winner_100k() {
    const ROUNDS: u64 = 100_000;
    let q = WorkStealingDeque::new(16);
    let phase = AtomicUsize::new(0);
    let wins = AtomicUsize::new(0);
    let invalid = AtomicBool::new(false);

    thread::scope(|s| {
        s.spawn(|| {
            for r in 0..ROUNDS {
                while phase.load(Ordering::Acquire) != (2 * r + 1) as usize {
                    thread::yield_now();
                }
                let st = q.steal();
                if st.status == StealStatus::Success {
                    if st.value != Some(r + 1) {
                        invalid.store(true, Ordering::Relaxed);
                    }
                    wins.fetch_add(1, Ordering::Relaxed);
                }
                phase.store((2 * r + 2) as usize, Ordering::Release);
            }
        });

        for r in 0..ROUNDS {
            while phase.load(Ordering::Acquire) != (2 * r) as usize {
                thread::yield_now();
            }
            unsafe { q.push(r + 1) };
            phase.store((2 * r + 1) as usize, Ordering::Release);
            if let Some(v) = unsafe { q.pop() } {
                if v != r + 1 {
                    invalid.store(true, Ordering::Relaxed);
                }
                wins.fetch_add(1, Ordering::Relaxed);
            }
            while phase.load(Ordering::Acquire) != (2 * r + 2) as usize {
                thread::yield_now();
            }
        }
    });
    assert!(!invalid.load(Ordering::Relaxed) && wins.load(Ordering::Relaxed) == ROUNDS as usize);
    assert!(q.empty());
}

#[test]
fn steal_scenarios_and_deque_contract() {
    for thieves in [1, 2, 4, 7] {
        let r = check_steal(thieves, 200_000).unwrap();
        assert!(r.correct && r.pushed == 200_000 && r.retrieved == 200_000 && r.duplicates == 0 && r.steals > 0);
    }
    assert!(check_steal(0, 0).unwrap().correct);
    assert_eq!(check_steal(1, 1).unwrap().sum, 1);
    assert!(check_steal(7, 31).unwrap().correct);

    for ops in [0, 1, 16, 17, 64, 1000] {
        let d = check_deque(ops).unwrap();
        assert!(d.lifo && d.empty_pop_null && d.popped == ops && d.grew == (ops > 16));
    }
}

#[test]
fn spinlock_mutual_exclusion() {
    let lock = SpinLock::new((0usize, 0i32, false));
    let start = AtomicBool::new(false);
    thread::scope(|s| {
        for _ in 0..8 {
            s.spawn(|| {
                while !start.load(Ordering::Acquire) {
                    thread::yield_now();
                }
                for _ in 0..5000 {
                    lock.with_lock(|state| {
                        state.1 += 1;
                        if state.1 != 1 {
                            state.2 = true;
                        }
                        state.0 += 1;
                        thread::yield_now();
                        state.1 -= 1;
                    });
                }
            });
        }
        start.store(true, Ordering::Release);
    });
    lock.with_lock(|state| assert!(!state.2 && state.1 == 0 && state.0 == 40_000));
}

#[test]
fn fib_scheduler_and_pair_bench() {
    assert_eq!(fib_seq(93), 12_200_160_415_121_876_738);
    assert_eq!(fib_task_count(20), 1);
    assert_eq!(fib_task_count(34), 1973);

    for threads in [1, 2, 4, 8, 16] {
        check_fib(34, threads, SchedulerMode::WorkStealing);
        check_fib(34, threads, SchedulerMode::Shared);
    }
    for n in [0, 1, 2, 19, 20, 21, 22] {
        check_fib(n, 4, SchedulerMode::WorkStealing);
        check_fib(n, 4, SchedulerMode::Shared);
        check_fib(n, 16, SchedulerMode::WorkStealing);
    }
    for mode in [SchedulerMode::WorkStealing, SchedulerMode::Shared] {
        for _ in 0..16 {
            let r = run_fib(34, 16, mode).unwrap();
            assert!(r.correct && r.min_per_worker > 0);
            if mode == SchedulerMode::WorkStealing {
                assert!(r.steals > 0);
            }
        }
    }
    for _ in 0..64 {
        check_fib(30, 8, SchedulerMode::WorkStealing);
        check_fib(30, 8, SchedulerMode::Shared);
    }

    let r44 = run_fib(44, 16, SchedulerMode::WorkStealing).unwrap();
    assert!(r44.correct && r44.steals > 0 && r44.min_per_worker > 0);
    assert!(run_fib(34, 0, SchedulerMode::WorkStealing).is_err());
    assert!(bench_fib(34, 0, SchedulerMode::Shared).is_err());

    let pair = benchmark_pair(36, 8, 3).unwrap();
    assert!(pair.ws.correct && pair.shared.correct && pair.ws.steals > 0 && pair.shared.steals == 0);
}

#[test]
#[ignore = "run in release without competing tests: cargo test --release -- --ignored --nocapture"]
fn pair_benchmark_ws_beats_shared_fib44() {
    let pair = benchmark_pair(44, 8, 11).unwrap();
    eprintln!(
        "fib(44) threads=8: ws {:.6}s shared {:.6}s speedup {:.3}x ({}/{} wins)",
        pair.ws.seconds, pair.shared.seconds, pair.speedup, pair.paired_wins, pair.rounds
    );
    assert!(pair.ws.correct && pair.shared.correct);
    assert!(pair.ws.seconds < pair.shared.seconds && pair.paired_wins >= 8);
}
