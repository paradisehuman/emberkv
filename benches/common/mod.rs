#![allow(dead_code)] // each benchmark uses a different subset

use std::thread;
use std::time::{Duration, Instant};

pub const VALUE: [u8; 100] = [b'v'; 100];

pub fn key(i: u64) -> [u8; 16] {
    let mut key = *b"key-000000000000";
    let mut rest = i;
    for digit in key[4..].iter_mut().rev() {
        *digit = b'0' + (rest % 10) as u8;
        rest /= 10;
    }
    key
}

/// xorshift64*: fast, and good enough for picking keys.
pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64) -> Rng {
        Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1)
    }

    pub fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        let random = self.0.wrapping_mul(0x2545_F491_4F6C_DD1D) >> 32;
        (random * n) >> 32
    }
}

pub fn heading(title: &str) {
    println!("\n{title}");
    println!(
        "  {:<34} {:>12} {:>10} {:>10} {:>10}",
        "", "ops/s", "p50", "p99", "p99.9"
    );
}

/// Calls `op(thread, i)` from `threads` threads for `duration`, and prints
/// throughput and latency percentiles.
pub fn measure(label: &str, threads: u64, duration: Duration, op: impl Fn(u64, u64) + Sync) -> f64 {
    let start = Instant::now();
    let mut samples: Vec<u32> = thread::scope(|scope| {
        let workers: Vec<_> = (0..threads)
            .map(|thread| {
                let op = &op;
                scope.spawn(move || {
                    let mut samples = Vec::with_capacity(1 << 20);
                    let mut before = Instant::now();
                    for i in 0.. {
                        op(thread, i);
                        let now = Instant::now();
                        samples.push((now - before).as_nanos().min(u32::MAX.into()) as u32);
                        before = now;
                        if now - start >= duration {
                            break;
                        }
                    }
                    samples
                })
            })
            .collect();
        workers
            .into_iter()
            .flat_map(|w| w.join().unwrap())
            .collect()
    });
    let rate = samples.len() as f64 / start.elapsed().as_secs_f64();
    report(label, rate, &mut samples);
    rate
}

/// Prints one row. `samples` are latencies in nanoseconds.
pub fn report(label: &str, rate: f64, samples: &mut [u32]) {
    samples.sort_unstable();
    let percentile = |p: f64| {
        let nanos = samples[((samples.len() - 1) as f64 * p) as usize];
        match nanos {
            0..1_000 => format!("{nanos} ns"),
            1_000..1_000_000 => format!("{:.1} µs", f64::from(nanos) / 1e3),
            _ => format!("{:.1} ms", f64::from(nanos) / 1e6),
        }
    };
    println!(
        "  {label:<34} {:>12} {:>10} {:>10} {:>10}",
        thousands(rate as u64),
        percentile(0.5),
        percentile(0.99),
        percentile(0.999)
    );
}

pub fn thousands(n: u64) -> String {
    let digits = n.to_string();
    let mut out = String::new();
    for (i, digit) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i).is_multiple_of(3) {
            out.push(',');
        }
        out.push(digit);
    }
    out
}
