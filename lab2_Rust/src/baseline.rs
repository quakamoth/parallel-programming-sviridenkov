use std::sync::Mutex as StdMutex;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::time::Instant;

use crate::{BenchResult, MutexResult};

struct Counter {
    value: AtomicU64,
    inside: AtomicU32,
    max_inside: AtomicU32,
}

fn raise_max(target: &AtomicU32, candidate: u32) {
    let mut previous = target.load(Ordering::Relaxed);
    while candidate > previous {
        match target.compare_exchange_weak(
            previous,
            candidate,
            Ordering::Relaxed,
            Ordering::Relaxed,
        ) {
            Ok(_) => break,
            Err(actual) => previous = actual,
        }
    }
}

impl Counter {
    fn new() -> Self {
        Self {
            value: AtomicU64::new(0),
            inside: AtomicU32::new(0),
            max_inside: AtomicU32::new(1),
        }
    }

    fn bump(&self) {
        let inside = self.inside.fetch_add(1, Ordering::Relaxed) + 1;
        raise_max(&self.max_inside, inside);
        self.value.fetch_add(1, Ordering::Relaxed);
        self.inside.fetch_sub(1, Ordering::Relaxed);
    }
}

pub fn run_mutex_baseline(threads: usize, per_thread: u64) -> MutexResult {
    let mutex = StdMutex::new(());
    let counter = Counter::new();
    let start = Instant::now();

    std::thread::scope(|scope| {
        for _ in 0..threads {
            scope.spawn(|| {
                for _ in 0..per_thread {
                    let guard = mutex.lock().expect("мьютекс отравлен");
                    counter.bump();
                    drop(guard);
                }
            });
        }
    });

    MutexResult {
        total: counter.value.load(Ordering::Relaxed),
        expected: threads as u64 * per_thread,
        max_inside: counter.max_inside.load(Ordering::Relaxed),
        seconds: start.elapsed().as_secs_f64(),
    }
}

pub fn run_bench_baseline(threads: usize, per_thread: u64) -> BenchResult {
    let mutex = StdMutex::new(());
    let sink = AtomicU64::new(0);

    let start = Instant::now();
    std::thread::scope(|scope| {
        for _ in 0..threads {
            scope.spawn(|| {
                for _ in 0..per_thread {
                    let guard = mutex.lock().expect("мьютекс отравлен");
                    sink.fetch_add(1, Ordering::Relaxed);
                    drop(guard);
                }
            });
        }
    });

    let seconds = start.elapsed().as_secs_f64();
    let ops = threads as u64 * per_thread;
    BenchResult {
        ops,
        seconds,
        ops_per_sec: if seconds > 0.0 {
            ops as f64 / seconds
        } else {
            0.0
        },
    }
}
