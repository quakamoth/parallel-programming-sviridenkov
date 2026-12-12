use crate::channel::BoundedChannel;
use crate::scope::TaskScope;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

pub const MAX_STAGES: usize = 128;
pub const MAX_WORKERS: usize = 256;

#[derive(Clone, Debug)]
pub struct ChannelReport {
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

impl ChannelReport {
    pub fn json(&self) -> String {
        format!(
            r#"{{"sent":{},"received":{},"sum":{},"expected_sum":{},"xor":{},"expected_xor":{},"send_blocks":{},"send_after_close_refused":{},"receive_after_close_drains":{}}}"#,
            self.sent,
            self.received,
            self.sum,
            self.expected_sum,
            self.xor_value,
            self.expected_xor,
            self.send_blocks,
            self.send_after_close_refused,
            self.receive_after_close_drains
        )
    }
}

#[derive(Clone, Debug)]
pub struct PipelineReport {
    pub items: u64,
    pub stages: usize,
    pub checksum: u64,
    pub expected: u64,
    pub received: u64,
}

impl PipelineReport {
    pub fn json(&self) -> String {
        format!(
            r#"{{"items":{},"stages":{},"checksum":{},"expected":{},"received":{}}}"#,
            self.items, self.stages, self.checksum, self.expected, self.received
        )
    }
}

#[derive(Clone, Debug)]
pub struct CancelReport {
    pub elapsed_ms: f64,
    pub processed: u64,
    pub spawned: usize,
    pub completed: usize,
    pub all_joined: bool,
}

impl CancelReport {
    pub fn json(&self) -> String {
        format!(
            r#"{{"elapsed_ms":{:.3},"processed":{},"spawned":{},"completed":{},"all_joined":{}}}"#,
            self.elapsed_ms, self.processed, self.spawned, self.completed, self.all_joined
        )
    }
}

#[derive(Clone, Debug)]
pub struct ScopeReport {
    pub spawned: usize,
    pub completed: usize,
    pub error_propagated: bool,
    pub message: String,
}

impl ScopeReport {
    pub fn json(&self) -> String {
        format!(
            r#"{{"spawned":{},"completed":{},"error_propagated":{},"message":"{}"}}"#,
            self.spawned,
            self.completed,
            self.error_propagated,
            json_escape(&self.message)
        )
    }
}

#[derive(Clone, Debug)]
pub struct BenchReport {
    pub items: u64,
    pub seconds: f64,
    pub items_per_sec: f64,
    pub correct: bool,
}

impl BenchReport {
    pub fn json(&self) -> String {
        format!(
            r#"{{"items":{},"seconds":{:.6},"items_per_sec":{:.6},"correct":{}}}"#,
            self.items, self.seconds, self.items_per_sec, self.correct
        )
    }
}

fn json_escape(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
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

pub fn stage_transform(value: u64, stage: usize) -> u64 {
    let mut state = value.wrapping_add(stage as u64).wrapping_add(1);
    state ^= state >> 33;
    state = state.wrapping_mul(0xFF51_AFD7_ED55_8CCD);
    state ^= state >> 33;
    state
}

pub fn expected_pipeline_checksum(items: u64, stages: usize) -> u64 {
    let mut sum = 0u64;
    for v in 1..=items {
        let mut cur = v;
        for s in 0..stages {
            cur = stage_transform(cur, s);
        }
        sum = sum.wrapping_add(cur);
    }
    sum
}

fn execute_pipeline(items: u64, stages: usize, cap: usize) -> Result<(u64, u64), String> {
    if stages > MAX_STAGES {
        return Err(format!("stages не должен превышать {MAX_STAGES}"));
    }

    let mut channels = Vec::with_capacity(stages + 1);
    for _ in 0..=stages {
        channels.push(Arc::new(BoundedChannel::<u64>::new(cap)));
    }

    let mut scope = TaskScope::new();
    for ch in &channels {
        let c = Arc::clone(ch);
        scope.on_cancel(move || c.close());
    }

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
                let Some(val) = in_ch.receive() else {
                    break;
                };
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
    let tail = &channels[stages];
    while let Some(val) = tail.receive() {
        checksum = checksum.wrapping_add(val);
        received += 1;
    }

    scope.join()?;
    Ok((checksum, received))
}

pub fn run_channel_scenario(
    cap: usize,
    items: u64,
    senders: usize,
    receivers: usize,
) -> Result<ChannelReport, String> {
    if senders > MAX_WORKERS || receivers > MAX_WORKERS {
        return Err(format!("число потоков не должно превышать {MAX_WORKERS}"));
    }
    if senders > 0 && items > 0 && receivers == 0 {
        return Err("при ненулевых отправителях и элементах нужен хотя бы 1 получатель".into());
    }

    let ch = Arc::new(BoundedChannel::<u64>::new(cap));
    let sent_count = Arc::new(AtomicU64::new(0));
    let active_senders = Arc::new(AtomicUsize::new(senders));

    let mut receiver_handles = Vec::with_capacity(receivers);
    for _ in 0..receivers {
        let c = Arc::clone(&ch);
        receiver_handles.push(thread::spawn(move || {
            let mut cnt = 0u64;
            let mut sum = 0u64;
            let mut xv = 0u64;
            while let Some(val) = c.receive() {
                cnt += 1;
                sum = sum.wrapping_add(val);
                xv ^= val;
            }
            (cnt, sum, xv)
        }));
    }

    let mut sender_handles = Vec::with_capacity(senders);
    if senders == 0 {
        ch.close();
    } else {
        for s in 0..senders {
            let c = Arc::clone(&ch);
            let sent = Arc::clone(&sent_count);
            let active = Arc::clone(&active_senders);
            sender_handles.push(thread::spawn(move || {
                let base = (s as u64) * items;
                let mut local_sent = 0u64;
                for k in 1..=items {
                    if c.send(base + k) {
                        local_sent += 1;
                    }
                }
                sent.fetch_add(local_sent, Ordering::Relaxed);
                if active.fetch_sub(1, Ordering::AcqRel) == 1 {
                    c.close();
                }
            }));
        }
    }

    for h in sender_handles {
        let _ = h.join();
    }
    let mut total_received = 0u64;
    let mut total_sum = 0u64;
    let mut total_xor = 0u64;
    for h in receiver_handles {
        if let Ok((cnt, sum, xv)) = h.join() {
            total_received += cnt;
            total_sum = total_sum.wrapping_add(sum);
            total_xor ^= xv;
        }
    }

    let total_items = (senders as u64) * items;
    let mut expected_sum = 0u64;
    let mut expected_xor = 0u64;
    for v in 1..=total_items {
        expected_sum = expected_sum.wrapping_add(v);
        expected_xor ^= v;
    }

    let refused = !ch.try_send(999) && !ch.send(999);

    let drain_ch = BoundedChannel::<u64>::new(4);
    let mut drain_ok = drain_ch.try_send(10) && drain_ch.try_send(20) && drain_ch.try_send(30);
    drain_ch.close();
    drain_ok = drain_ok
        && drain_ch.receive() == Some(10)
        && drain_ch.receive() == Some(20)
        && drain_ch.receive() == Some(30)
        && drain_ch.receive().is_none();

    Ok(ChannelReport {
        sent: sent_count.load(Ordering::Relaxed),
        received: total_received,
        sum: total_sum,
        expected_sum,
        xor_value: total_xor,
        expected_xor,
        send_blocks: ch.send_blocks(),
        send_after_close_refused: refused,
        receive_after_close_drains: drain_ok,
    })
}

pub fn run_pipeline_scenario(
    items: u64,
    stages: usize,
    cap: usize,
) -> Result<PipelineReport, String> {
    let (checksum, received) = execute_pipeline(items, stages, cap)?;
    let expected = expected_pipeline_checksum(items, stages);
    Ok(PipelineReport {
        items,
        stages,
        checksum,
        expected,
        received,
    })
}

pub fn run_cancel_scenario(stages: usize, hold_ms: usize) -> Result<CancelReport, String> {
    if stages > MAX_STAGES {
        return Err(format!("stages не должен превышать {MAX_STAGES}"));
    }

    const CAP: usize = 8;
    let mut channels = Vec::with_capacity(stages + 1);
    for _ in 0..=stages {
        channels.push(Arc::new(BoundedChannel::<u64>::new(CAP)));
    }

    let mut scope = TaskScope::new();
    for ch in &channels {
        let c = Arc::clone(ch);
        scope.on_cancel(move || c.close());
    }

    let in0 = Arc::clone(&channels[0]);
    scope.spawn(move |tok| {
        let mut seq = 1u64;
        while !tok.is_cancelled() {
            if !in0.send(seq) {
                break;
            }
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
                let Some(val) = in_ch.receive() else {
                    break;
                };
                for _ in 0..hold_ms {
                    if tok.is_cancelled() {
                        return Ok(());
                    }
                    thread::sleep(Duration::from_millis(1));
                }
                if tok.is_cancelled() {
                    return Ok(());
                }
                if !out_ch.send(stage_transform(val, s)) {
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

    let cancel_t0 = Instant::now();
    scope.cancel();
    let _ = scope.join_nothrow();
    let elapsed_ms = cancel_t0.elapsed().as_secs_f64() * 1000.0;

    while tail.try_receive().is_some() {
        processed += 1;
    }

    let spawned = scope.spawned();
    let completed = scope.completed();

    Ok(CancelReport {
        elapsed_ms,
        processed,
        spawned,
        completed,
        all_joined: spawned == completed,
    })
}

pub fn run_scope_scenario(children: usize, fail: bool) -> Result<ScopeReport, String> {
    if children > MAX_WORKERS {
        return Err(format!("children не должен превышать {MAX_WORKERS}"));
    }

    let mut scope = TaskScope::new();
    for i in 0..children {
        scope.spawn(move |tok| {
            if fail && i == 0 {
                thread::sleep(Duration::from_millis(2));
                return Err("child task failed".into());
            }
            for step in 0..50 {
                if tok.is_cancelled() {
                    return Ok(());
                }
                if !fail && step >= 2 {
                    return Ok(());
                }
                thread::sleep(Duration::from_millis(1));
            }
            Ok(())
        });
    }

    let err_msg = scope.join_nothrow();
    Ok(ScopeReport {
        spawned: scope.spawned(),
        completed: scope.completed(),
        error_propagated: err_msg.is_some(),
        message: err_msg.unwrap_or_default(),
    })
}

pub fn run_bench_scenario(items: u64, stages: usize, cap: usize) -> Result<BenchReport, String> {
    let expected = expected_pipeline_checksum(items, stages);
    let (warm_sum, warm_recv) = execute_pipeline(items, stages, cap)?;
    let mut correct = warm_sum == expected && warm_recv == items;

    const RUNS: usize = 5;
    let mut samples = Vec::with_capacity(RUNS);
    for _ in 0..RUNS {
        let t0 = Instant::now();
        let (sum, recv) = execute_pipeline(items, stages, cap)?;
        let dt = t0.elapsed().as_secs_f64();
        if sum != expected || recv != items {
            correct = false;
        }
        samples.push(dt);
    }
    samples.sort_by(|a, b| a.total_cmp(b));
    let median = samples[RUNS / 2].max(1e-9);
    let ips = items as f64 / median;

    Ok(BenchReport {
        items,
        seconds: median,
        items_per_sec: ips,
        correct,
    })
}
