//! Low-overhead timestamps and percentile summaries.
//!
//! Per-message latency is measured with the CPU timestamp counter (`rdtsc`, whose
//! small overhead is measured and subtracted) rather than `Instant::now()` (an OS
//! clock call), because the thing being measured is itself only tens to hundreds
//! of nanoseconds. The TSC rate is
//! calibrated against `Instant` at start-up. Assumes an invariant TSC (true on
//! every x86-64 CPU of the last decade); other architectures fall back to
//! `Instant`.

use std::time::{Duration, Instant};

#[cfg(target_arch = "x86_64")]
#[inline(always)]
pub fn ticks() -> u64 {
    // SAFETY: rdtsc has no preconditions on x86-64.
    unsafe { core::arch::x86_64::_rdtsc() }
}

#[cfg(not(target_arch = "x86_64"))]
#[inline(always)]
pub fn ticks() -> u64 {
    use std::sync::OnceLock;
    static START: OnceLock<Instant> = OnceLock::new();
    START.get_or_init(Instant::now).elapsed().as_nanos() as u64
}

/// Ticks per nanosecond, plus the measured cost of an empty `ticks(); ticks()` pair.
#[derive(Debug, Clone, Copy)]
pub struct Clock {
    pub ticks_per_ns: f64,
    pub overhead_ticks: u64,
}

impl Clock {
    pub fn calibrate() -> Clock {
        let t0 = Instant::now();
        let c0 = ticks();
        while t0.elapsed() < Duration::from_millis(200) {
            std::hint::spin_loop();
        }
        let c1 = ticks();
        let ns = t0.elapsed().as_nanos() as f64;
        let ticks_per_ns = (c1 - c0) as f64 / ns;
        // Overhead: median of many back-to-back reads.
        let mut v: Vec<u64> = (0..10_001)
            .map(|_| {
                let a = ticks();
                let b = ticks();
                b - a
            })
            .collect();
        v.sort_unstable();
        Clock {
            ticks_per_ns,
            overhead_ticks: v[v.len() / 2],
        }
    }

    #[inline]
    pub fn to_ns(self, ticks: u64) -> f64 {
        ticks.saturating_sub(self.overhead_ticks) as f64 / self.ticks_per_ns
    }
}

/// Percentiles of a sample (sorted in place).
#[derive(Debug, Clone, Copy, Default)]
pub struct Pcts {
    pub p50: f64,
    pub p90: f64,
    pub p99: f64,
    pub p999: f64,
    pub max: f64,
    pub mean: f64,
}

pub fn percentiles(clock: &Clock, samples: &mut [u64]) -> Pcts {
    if samples.is_empty() {
        return Pcts::default();
    }
    samples.sort_unstable();
    let at = |q: f64| clock.to_ns(samples[((samples.len() - 1) as f64 * q) as usize]);
    let sum: u128 = samples.iter().map(|&s| s as u128).sum();
    Pcts {
        p50: at(0.50),
        p90: at(0.90),
        p99: at(0.99),
        p999: at(0.999),
        max: at(1.0),
        mean: clock.to_ns((sum / samples.len() as u128) as u64),
    }
}

pub fn median(v: &mut [f64]) -> f64 {
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    v[v.len() / 2]
}
