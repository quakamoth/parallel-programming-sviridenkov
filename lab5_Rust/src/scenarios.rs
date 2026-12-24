use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread;
use std::time::Instant;

use crate::hazard::{NodePool, Registry};
use crate::stack::TreiberStack;
use crate::{AbaResult, BenchResult, DrainResult, StackResult};

fn new_stack() -> (TreiberStack, Arc<NodePool>) {
    let pool = Arc::new(NodePool::new());
    let registry = Arc::new(Registry::new(Arc::clone(&pool)));
    (TreiberStack::new(Arc::clone(&pool), registry), pool)
}

pub fn run_stack(threads: usize, ops: u64, naive: bool) -> StackResult {
    let (stack, pool) = new_stack();
    let stack = Arc::new(stack);

    let pushed = Arc::new(AtomicU64::new(0));
    let popped = Arc::new(AtomicU64::new(0));
    let push_sum = Arc::new(AtomicU64::new(0));
    let pop_sum = Arc::new(AtomicU64::new(0));

    thread::scope(|scope| {
        for thread_index in 0..threads {
            let stack = Arc::clone(&stack);
            let pushed = Arc::clone(&pushed);
            let popped = Arc::clone(&popped);
            let push_sum = Arc::clone(&push_sum);
            let pop_sum = Arc::clone(&pop_sum);

            scope.spawn(move || {
                let mut local_pushed = 0u64;
                let mut local_popped = 0u64;
                let mut local_push_sum = 0u64;
                let mut local_pop_sum = 0u64;
                for step in 0..ops {
                    let value = thread_index as u64 * 1_000_003 + step + 1;
                    stack.push(value);
                    local_pushed += 1;
                    local_push_sum = local_push_sum.wrapping_add(value);

                    let taken = if naive {
                        // SAFETY: naive-режим намеренно тестирует стек без hazard pointers;
                        // узлы удерживаются в `NodePool` до конца прогона, а `value` атомарен.
                        unsafe { stack.pop_naive() }
                    } else {
                        stack.pop()
                    };
                    if let Some(value) = taken {
                        local_popped += 1;
                        local_pop_sum = local_pop_sum.wrapping_add(value);
                    }
                }
                pushed.fetch_add(local_pushed, Ordering::Relaxed);
                popped.fetch_add(local_popped, Ordering::Relaxed);
                push_sum.fetch_add(local_push_sum, Ordering::Relaxed);
                pop_sum.fetch_add(local_pop_sum, Ordering::Relaxed);
            });
        }
    });

    let remaining_sum = if naive {
        // SAFETY: все рабочие потоки уже завершены `thread::scope`.
        unsafe { stack.drain_sum_naive() }
    } else {
        stack.drain_sum()
    };

    StackResult {
        pushed: pushed.load(Ordering::Relaxed),
        popped: popped.load(Ordering::Relaxed),
        push_sum: push_sum.load(Ordering::Relaxed),
        pop_sum: pop_sum.load(Ordering::Relaxed),
        remaining_sum,
        allocated: pool.allocated(),
        freed: pool.freed(),
    }
}

pub fn run_aba(mode: &str) -> AbaResult {
    let guarded = mode == "guarded";
    let (stack, pool) = new_stack();

    stack.push(3);
    stack.push(2);
    stack.push(1);

    let ready = AtomicBool::new(false);
    let go = AtomicBool::new(false);
    let pushed_sum = 1 + 2 + 3 + 1;

    let pop_one = || {
        if guarded {
            stack.pop()
        } else {
            // SAFETY: контролируемый ABA-сценарий; узлы принадлежат `pool` и живы до конца функции.
            unsafe { stack.pop_naive() }
        }
    };

    thread::scope(|scope| {
        let handle = scope.spawn(|| {
            let hook = |_, _| {
                ready.store(true, Ordering::SeqCst);
                while !go.load(Ordering::SeqCst) {
                    thread::yield_now();
                }
            };

            if guarded {
                stack.pop_guarded_with_hook(hook)
            } else {
                // SAFETY: контролируемый ABA-сценарий в naive-режиме; память узлов удерживается `pool`.
                unsafe { stack.pop_with_hook(hook) }
            }
        });

        while !ready.load(Ordering::SeqCst) {
            thread::yield_now();
        }

        let (first, second) = (pop_one(), pop_one());
        stack.push(1);

        go.store(true, Ordering::SeqCst);
        let victim_value = handle.join().expect("поток-жертва завершился паникой");
        let popped_sum: u64 = [first, second, victim_value].into_iter().flatten().sum();

        let remaining_sum = if guarded {
            stack.drain_sum()
        } else {
            // SAFETY: поток-жертва уже завершён через `join`, конкурентного доступа нет.
            unsafe { stack.drain_sum_naive() }
        };

        AbaResult {
            mode: if guarded { "guarded" } else { "naive" },
            reproduced: pushed_sum != popped_sum + remaining_sum,
            pushed_sum,
            popped_sum,
            remaining_sum,
        }
    })
}

pub fn run_drain(items: u64) -> DrainResult {
    let (stack, _pool) = new_stack();

    for value in 1..=items {
        stack.push(value);
    }

    let mut popped = 0u64;
    let mut lifo = true;
    let mut expected = items;
    while let Some(value) = stack.pop() {
        if value != expected {
            lifo = false;
        }
        popped += 1;
        if expected > 0 {
            expected -= 1;
        }
    }

    let empty_pop_failed = stack.pop().is_none();

    DrainResult {
        popped,
        lifo,
        empty_pop_failed,
    }
}

pub fn run_bench(threads: usize, ops: u64, naive: bool) -> BenchResult {
    let start = Instant::now();
    let result = run_stack(threads, ops, naive);
    let seconds = start.elapsed().as_secs_f64();
    let total = result.pushed + result.popped;

    BenchResult {
        operations: total,
        seconds,
        ops_per_sec: if seconds > 0.0 {
            total as f64 / seconds
        } else {
            0.0
        },
    }
}
