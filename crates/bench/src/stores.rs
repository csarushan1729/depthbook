//! The data-structure comparison: every store × book size × price-grid density.

use crate::alloc;
use crate::timing::{median, percentiles, ticks, Clock, Pcts};
use depthbook::gen::{generate, GenConfig, Workload};
use depthbook::store::*;
use depthbook::OrderBook;
use std::hint::black_box;
use std::time::{Duration, Instant};

#[derive(Debug, Clone)]
pub struct Opts {
    pub reps: usize,
    pub budget: Duration,
    pub quick: bool,
}

#[derive(Debug, Clone)]
pub struct Row {
    pub scenario: String,
    pub store: &'static str,
    pub depth: usize,
    pub msgs_run: usize,
    pub msgs_total: usize,
    pub ns_per_msg: f64,
    pub ns_per_level: f64,
    pub lat: Pcts,
    pub heap_bytes: u64,
    pub peak_bytes: u64,
    pub allocs_per_1k: f64,
    pub load_us: f64,
}

/// Measure one store on one workload.
pub fn measure<S: LevelStore>(scenario: &str, w: &Workload, clock: &Clock, o: &Opts) -> Row {
    let depth = w.config.depth;
    let levels_per_msg = w.total_levels() as f64 / w.updates.len() as f64;

    // --- memory: exact heap held by the book after loading the snapshot --------
    let before = alloc::current();
    let mut book: OrderBook<S> = OrderBook::with_capacity(depth);
    book.apply_snapshot(&w.snapshot);
    let heap_bytes = alloc::current() - before;

    // --- snapshot load time (median of several reloads) ------------------------
    let mut loads: Vec<f64> = (0..5)
        .map(|_| {
            let t = Instant::now();
            book.apply_snapshot(black_box(&w.snapshot));
            t.elapsed().as_secs_f64() * 1e6
        })
        .collect();
    let load_us = median(&mut loads);

    // --- throughput: tight loop, no per-message timing --------------------------
    let mut rates = Vec::new();
    let mut msgs_run = w.updates.len();
    let mut steady_allocs = 0;
    let mut peak = 0;
    for rep in 0..o.reps {
        book.apply_snapshot(&w.snapshot);
        alloc::reset_peak();
        let a0 = alloc::allocs();
        let t = Instant::now();
        let mut n = 0;
        for chunk in w.updates.chunks(1024) {
            for ev in chunk {
                book.apply_update(black_box(ev));
            }
            n += chunk.len();
            if t.elapsed() > o.budget {
                break; // only very slow stores hit this (see README)
            }
        }
        let el = t.elapsed().as_nanos() as f64;
        if rep == 0 {
            steady_allocs = alloc::allocs() - a0;
            peak = alloc::peak().saturating_sub(before);
            msgs_run = n;
        }
        rates.push(el / n as f64);
        black_box(book.best_bid());
    }
    let ns_per_msg = median(&mut rates);

    // --- latency: rdtsc around every message -----------------------------------
    book.apply_snapshot(&w.snapshot);
    let mut samples: Vec<u64> = Vec::with_capacity(msgs_run);
    for ev in &w.updates[..msgs_run] {
        let t0 = ticks();
        book.apply_update(black_box(ev));
        let t1 = ticks();
        samples.push(t1 - t0);
    }
    let lat = percentiles(clock, &mut samples);
    black_box(&book);

    Row {
        scenario: scenario.to_string(),
        store: S::NAME,
        depth,
        msgs_run,
        msgs_total: w.updates.len(),
        ns_per_msg,
        ns_per_level: ns_per_msg / levels_per_msg,
        lat,
        heap_bytes,
        peak_bytes: peak,
        allocs_per_1k: steady_allocs as f64 * 1000.0 / msgs_run as f64,
        load_us,
    }
}

pub fn measure_all(scenario: &str, w: &Workload, clock: &Clock, o: &Opts) -> Vec<Row> {
    vec![
        measure::<BTreeStore>(scenario, w, clock, o),
        measure::<NaiveVecStore>(scenario, w, clock, o),
        measure::<VecBinaryStore>(scenario, w, clock, o),
        measure::<VecGallopStore>(scenario, w, clock, o),
        measure::<SoaGallopStore>(scenario, w, clock, o),
        measure::<Ladder<12>>(scenario, w, clock, o),
        measure::<Ladder<16>>(scenario, w, clock, o),
        measure::<Ladder<14, BTreeStore>>(scenario, w, clock, o),
        measure::<Ladder<16, BTreeStore>>(scenario, w, clock, o),
    ]
}

pub struct Scenario {
    pub name: String,
    pub cfg: GenConfig,
}

pub fn scenarios(quick: bool) -> Vec<Scenario> {
    let scale = if quick { 10 } else { 1 };
    let mut v = Vec::new();
    for &(gap, grid) in &[(1u64, "dense"), (40, "sparse")] {
        for &depth in &[10usize, 100, 1_000, 5_000, 20_000, 100_000] {
            let msgs = match depth {
                d if d <= 5_000 => 200_000,
                20_000 => 100_000,
                _ => 40_000,
            } / scale;
            v.push(Scenario {
                name: format!("{grid} depth={depth}"),
                cfg: GenConfig::new(depth, gap, msgs, depth as u64 ^ gap),
            });
        }
    }
    // Adversarial: no locality at all — every rank equally likely. This is the
    // workload where "search from the top" has nothing to exploit.
    let mut cfg = GenConfig::new(5_000, 10, 200_000 / scale, 99);
    cfg.top_bias = 0.0;
    cfg.mid_bias = 0.0;
    v.push(Scenario {
        name: "uniform-access depth=5000".into(),
        cfg,
    });
    v
}

pub fn run(o: &Opts, clock: &Clock, filter: Option<&str>) -> Vec<Row> {
    let mut rows = Vec::new();
    for sc in scenarios(o.quick) {
        if let Some(f) = filter {
            if !sc.name.contains(f) {
                continue;
            }
        }
        let t = Instant::now();
        let w = generate(&sc.cfg);
        eprintln!(
            "[{}] generated {} msgs / {} level updates in {:.1}s",
            sc.name,
            w.updates.len(),
            w.total_levels(),
            t.elapsed().as_secs_f64()
        );
        let r = measure_all(&sc.name, &w, clock, o);
        print_table(&sc.name, &r);
        rows.extend(r);
    }
    rows
}

pub fn print_table(title: &str, rows: &[Row]) {
    println!("\n#### {title}\n");
    println!("| store | ns/msg | ns/level | p50 | p99 | p99.9 | max | heap KiB | allocs/1k msg | snapshot load µs |");
    println!("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|");
    let best = rows
        .iter()
        .map(|r| r.ns_per_msg)
        .fold(f64::INFINITY, f64::min);
    for r in rows {
        let mark = if r.ns_per_msg == best { " **←**" } else { "" };
        let partial = if r.msgs_run < r.msgs_total {
            format!(" ({}% run)", r.msgs_run * 100 / r.msgs_total)
        } else {
            String::new()
        };
        println!(
            "| {}{}{} | {:.0} | {:.1} | {:.0} | {:.0} | {:.0} | {:.0} | {:.0} | {:.2} | {:.0} |",
            r.store,
            mark,
            partial,
            r.ns_per_msg,
            r.ns_per_level,
            r.lat.p50,
            r.lat.p99,
            r.lat.p999,
            r.lat.max,
            r.heap_bytes as f64 / 1024.0,
            r.allocs_per_1k,
            r.load_us
        );
    }
}

pub fn write_csv(path: &str, rows: &[Row]) -> std::io::Result<()> {
    use std::io::Write;
    let mut f = std::fs::File::create(path)?;
    writeln!(f, "scenario,store,depth,msgs_run,ns_per_msg,ns_per_level,p50,p90,p99,p999,max,heap_bytes,peak_bytes,allocs_per_1k,load_us")?;
    for r in rows {
        writeln!(
            f,
            "{},{},{},{},{:.2},{:.3},{:.1},{:.1},{:.1},{:.1},{:.1},{},{},{:.3},{:.2}",
            r.scenario,
            r.store,
            r.depth,
            r.msgs_run,
            r.ns_per_msg,
            r.ns_per_level,
            r.lat.p50,
            r.lat.p90,
            r.lat.p99,
            r.lat.p999,
            r.lat.max,
            r.heap_bytes,
            r.peak_bytes,
            r.allocs_per_1k,
            r.load_us
        )?;
    }
    Ok(())
}
