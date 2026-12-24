pub mod channel;
pub mod scope;

pub use channel::BoundedChannel;
pub use scope::{CancelToken, TaskScope};

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::thread;
use std::time::{Duration, Instant};

pub(crate) fn lock_unpoison<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|e| e.into_inner())
}

pub(crate) fn wait_unpoison<'a, T>(cv: &Condvar, guard: MutexGuard<'a, T>) -> MutexGuard<'a, T> {
    cv.wait(guard).unwrap_or_else(|e| e.into_inner())
}

pub const MAX_STAGES: usize = 128;
pub const MAX_WORKERS: usize = 256;

#[derive(Clone, Debug)]
pub struct ChannelCheck {
    pub sent: u64,
    pub received: u64,
    pub sum: u64,
    pub expected_sum: u64,
    pub xor_value: u64,
    pub expected_xor: u64,
    pub send_blocks: usize,
    pub send_after_close_refused: bool,
    pub receive_after_close_drains: bool,
}

#[derive(Clone, Debug)]
pub struct PipelineResult {
    pub items: u64,
    pub stages: usize,
    pub checksum: u64,
    pub expected: u64,
    pub received: u64,
}

#[derive(Clone, Debug)]
pub struct CancelResult {
    pub elapsed_ms: f64,
    pub processed: u64,
    pub spawned: usize,
    pub completed: usize,
    pub all_joined: bool,
}

#[derive(Clone, Debug)]
pub struct ScopeCheck {
    pub spawned: usize,
    pub completed: usize,
    pub error_propagated: bool,
    pub message: String,
}

#[derive(Clone, Debug)]
pub struct BenchResult {
    pub items: u64,
    pub seconds: f64,
    pub items_per_sec: f64,
    pub correct: bool,
}

pub fn stage_transform(value: u64, stage: usize) -> u64 {
    let mut s = value.wrapping_add(stage as u64 + 1);
    s ^= s >> 33;
    s = s.wrapping_mul(0xFF51_AFD7_ED55_8CCD);
    s ^ (s >> 33)
}

pub fn expected_pipeline_checksum(items: u64, stages: usize) -> u64 {
    (1..=items).fold(0u64, |sum, v| {
        let out = (0..stages).fold(v, |cur, st| stage_transform(cur, st));
        sum.wrapping_add(out)
    })
}

fn make_channels(stages: usize, cap: usize, scope: &TaskScope) -> Result<Vec<Arc<BoundedChannel<u64>>>, String> {
    if stages > MAX_STAGES {
        return Err(format!("число стадий должно быть <= {MAX_STAGES}"));
    }
    Ok((0..=stages)
        .map(|_| {
            let ch = Arc::new(BoundedChannel::new(cap));
            let c = Arc::clone(&ch);
            scope.on_cancel(move || c.close());
            ch
        })
        .collect())
}

fn run_pipeline_raw(items: u64, stages: usize, cap: usize) -> Result<(u64, u64), String> {
    let mut scope = TaskScope::new();
    let channels = make_channels(stages, cap, &scope)?;

    let in0 = Arc::clone(&channels[0]);
    scope.spawn(move |tok| {
        for v in 1..=items {
            if tok.is_cancelled() || !in0.send(v) {
                break;
            }
        }
        in0.close();
        Ok(())
    });

    for s in 0..stages {
        let in_ch = Arc::clone(&channels[s]);
        let out_ch = Arc::clone(&channels[s + 1]);
        scope.spawn(move |tok| {
            while !tok.is_cancelled() {
                let Some(val) = in_ch.receive() else { break };
                if !out_ch.send(stage_transform(val, s)) {
                    break;
                }
            }
            out_ch.close();
            Ok(())
        });
    }

    let mut checksum = 0u64;
    let mut received = 0u64;
    while let Some(val) = channels[stages].receive() {
        checksum = checksum.wrapping_add(val);
        received += 1;
    }

    scope.join()?;
    Ok((checksum, received))
}

pub fn check_channel(
    cap: usize,
    items: u64,
    senders: usize,
    receivers: usize,
) -> Result<ChannelCheck, String> {
    if senders > MAX_WORKERS || receivers > MAX_WORKERS {
        return Err(format!("число потоков должно быть <= {MAX_WORKERS}"));
    }
    if senders > 0 && items > 0 && receivers == 0 {
        return Err("нужен хотя бы один получатель".into());
    }

    let ch = Arc::new(BoundedChannel::new(cap));
    let sent_count = Arc::new(AtomicU64::new(0));
    let active_senders = Arc::new(AtomicUsize::new(senders));

    let mut recv_handles = Vec::with_capacity(receivers);
    for _ in 0..receivers {
        let c = Arc::clone(&ch);
        recv_handles.push(thread::spawn(move || {
            let (mut cnt, mut sum, mut xr) = (0u64, 0u64, 0u64);
            while let Some(v) = c.receive() {
                cnt += 1;
                sum = sum.wrapping_add(v);
                xr ^= v;
            }
            (cnt, sum, xr)
        }));
    }

    let mut send_handles = Vec::with_capacity(senders);
    if senders == 0 {
        ch.close();
    } else {
        for s in 0..senders {
            let c = Arc::clone(&ch);
            let sent = Arc::clone(&sent_count);
            let left = Arc::clone(&active_senders);
            send_handles.push(thread::spawn(move || {
                let base = (s as u64) * items;
                let mut local = 0u64;
                for k in 1..=items {
                    if c.send(base + k) {
                        local += 1;
                    }
                }
                sent.fetch_add(local, Ordering::Relaxed);
                if left.fetch_sub(1, Ordering::AcqRel) == 1 {
                    c.close();
                }
            }));
        }
    }

    for h in send_handles {
        h.join().map_err(|_| "поток отправителя завершился паникой".to_string())?;
    }
    let (mut received, mut sum, mut xr) = (0u64, 0u64, 0u64);
    for h in recv_handles {
        let (c, s, x) = h
            .join()
            .map_err(|_| "поток получателя завершился паникой".to_string())?;
        received += c;
        sum = sum.wrapping_add(s);
        xr ^= x;
    }

    let total = (senders as u64) * items;
    let expected_sum = if total % 2 == 0 {
        (total / 2).wrapping_mul(total.wrapping_add(1))
    } else {
        (total.wrapping_add(1) / 2).wrapping_mul(total)
    };
    let expected_xor = match total & 3 {
        0 => total,
        1 => 1,
        2 => total.wrapping_add(1),
        _ => 0,
    };
    let refused = !ch.try_send(999) && !ch.send(999);

    let drain = BoundedChannel::new(4);
    let mut drain_ok = drain.try_send(10) && drain.try_send(20) && drain.try_send(30);
    drain.close();
    drain_ok &= drain.receive() == Some(10)
        && drain.receive() == Some(20)
        && drain.receive() == Some(30)
        && drain.receive().is_none();

    Ok(ChannelCheck {
        sent: sent_count.load(Ordering::Relaxed),
        received,
        sum,
        expected_sum,
        xor_value: xr,
        expected_xor,
        send_blocks: ch.send_blocks(),
        send_after_close_refused: refused,
        receive_after_close_drains: drain_ok,
    })
}

pub fn run_pipeline(items: u64, stages: usize, cap: usize) -> Result<PipelineResult, String> {
    let (checksum, received) = run_pipeline_raw(items, stages, cap)?;
    Ok(PipelineResult {
        items,
        stages,
        checksum,
        expected: expected_pipeline_checksum(items, stages),
        received,
    })
}

pub fn run_cancel(stages: usize, hold_ms: u64) -> Result<CancelResult, String> {
    let mut scope = TaskScope::new();
    let channels = make_channels(stages, 8, &scope)?;

    let in0 = Arc::clone(&channels[0]);
    scope.spawn(move |tok| {
        let mut seq = 1u64;
        while !tok.is_cancelled() && in0.send(seq) {
            seq += 1;
        }
        in0.close();
        Ok(())
    });

    for s in 0..stages {
        let in_ch = Arc::clone(&channels[s]);
        let out_ch = Arc::clone(&channels[s + 1]);
        scope.spawn(move |tok| {
            while !tok.is_cancelled() {
                let Some(val) = in_ch.receive() else { break };
                for _ in 0..hold_ms {
                    if tok.is_cancelled() {
                        return Ok(());
                    }
                    thread::sleep(Duration::from_millis(1));
                }
                if tok.is_cancelled() || !out_ch.send(stage_transform(val, s)) {
                    break;
                }
            }
            out_ch.close();
            Ok(())
        });
    }

    let mut processed = 0u64;
    let tail = &channels[stages];
    let deadline = Instant::now() + Duration::from_millis(20);
    while Instant::now() < deadline {
        while tail.try_receive().is_some() {
            processed += 1;
        }
        thread::sleep(Duration::from_millis(1));
    }

    let t0 = Instant::now();
    scope.cancel();
    let _ = scope.join();
    let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;

    while tail.try_receive().is_some() {
        processed += 1;
    }

    let spawned = scope.spawned();
    let completed = scope.completed();
    Ok(CancelResult {
        elapsed_ms,
        processed,
        spawned,
        completed,
        all_joined: spawned == completed,
    })
}

pub fn check_scope(children: usize, fail: bool) -> Result<ScopeCheck, String> {
    if children > MAX_WORKERS {
        return Err(format!("число дочерних задач должно быть <= {MAX_WORKERS}"));
    }
    let mut scope = TaskScope::new();
    for i in 0..children {
        scope.spawn(move |tok| {
            if fail && i == 0 {
                thread::sleep(Duration::from_millis(2));
                return Err("child task failed".into());
            }
            for step in 0..50 {
                if tok.is_cancelled() || (!fail && step >= 2) {
                    return Ok(());
                }
                thread::sleep(Duration::from_millis(1));
            }
            Ok(())
        });
    }

    let res = scope.join();
    Ok(ScopeCheck {
        spawned: scope.spawned(),
        completed: scope.completed(),
        error_propagated: res.is_err(),
        message: res.err().unwrap_or_default(),
    })
}

pub fn bench_pipeline(items: u64, stages: usize, cap: usize) -> Result<BenchResult, String> {
    let expected = expected_pipeline_checksum(items, stages);
    let (warm_sum, warm_recv) = run_pipeline_raw(items, stages, cap)?;
    let mut correct = warm_sum == expected && warm_recv == items;

    let mut samples = [0.0f64; 5];
    for s in &mut samples {
        let t0 = Instant::now();
        let (checksum, received) = run_pipeline_raw(items, stages, cap)?;
        *s = t0.elapsed().as_secs_f64();
        correct &= checksum == expected && received == items;
    }
    samples.sort_by(f64::total_cmp);
    let median = samples[2].max(1e-9);
    Ok(BenchResult {
        items,
        seconds: median,
        items_per_sec: (items as f64) / median,
        correct,
    })
}
