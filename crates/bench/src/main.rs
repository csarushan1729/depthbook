//! depthbook benchmark harness. Run with `--release`.
//!
//! ```text
//! cargo run --release -p bench -- [COMMAND] [--quick] [--csv DIR] [--pin CPU]
//!
//!   all                  (default) stores + pipeline + recentre + memory
//!   stores [FILTER]      data-structure matrix; FILTER matches scenario names, e.g. "sparse"
//!   pipeline             decimal parsing, JSON parsing, end-to-end parse+sync+apply
//!   memory               heap bytes vs resident memory (RSS / working set) per store
//!   recentre             worst-case cost of re-anchoring the ladder window
//!   replay FILE          replay a live capture: correctness audit + latency
//!   profile FILE         order-flow statistics of a live capture
//!   make-capture FILE    write a synthetic capture (to try replay/profile offline)
//!
//!   --pin CPU            run on one logical CPU only (recommended on laptops with
//!                        performance + efficiency cores, e.g. --pin 2)
//! ```

mod alloc;
mod memory;
mod pipeline;
mod recentre;
mod replay;
mod stores;
mod sys;
mod timing;

#[global_allocator]
static GLOBAL: alloc::Counting = alloc::Counting;

use depthbook::store::*;
use std::time::Duration;

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let quick = args.iter().any(|a| a == "--quick");
    let csv = args
        .iter()
        .position(|a| a == "--csv")
        .and_then(|i| args.get(i + 1))
        .cloned();
    let pin: Option<usize> = args
        .iter()
        .position(|a| a == "--pin")
        .and_then(|i| args.get(i + 1))
        .and_then(|v| v.parse().ok());
    let pos: Vec<&str> = {
        let mut skip_next = false;
        args.iter()
            .filter(|a| {
                if skip_next {
                    skip_next = false;
                    return false;
                }
                if *a == "--csv" || *a == "--pin" {
                    skip_next = true;
                    return false;
                }
                !a.starts_with("--")
            })
            .map(String::as_str)
            .collect()
    };
    if cfg!(debug_assertions) {
        eprintln!(
            "WARNING: debug build — numbers are meaningless. Use `cargo run --release -p bench`."
        );
    }
    let logical_cpus = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);
    let pinned = pin.map(|c| (c, sys::pin_to_cpu(c)));
    if let Some((c, false)) = pinned {
        eprintln!("WARNING: could not pin to CPU {c}; running unpinned");
    }
    let clock = timing::Clock::calibrate();
    eprintln!(
        "clock: {:.3} TSC ticks/ns, timer overhead {} ticks (subtracted)",
        clock.ticks_per_ns, clock.overhead_ticks
    );
    let opts = stores::Opts {
        reps: if quick { 1 } else { 3 },
        budget: Duration::from_millis(if quick { 300 } else { 2_000 }),
        quick,
    };
    if pos.first() != Some(&"memory-one") {
        print_env(logical_cpus, pinned.and_then(|(c, ok)| ok.then_some(c)));
    }

    match pos.first().copied().unwrap_or("all") {
        "all" => {
            let rows = stores::run(&opts, &clock, None);
            save_csv(&csv, &rows);
            pipeline::run(quick, &clock);
            recentre::run(&clock);
            memory::run();
        }
        "stores" => {
            let rows = stores::run(&opts, &clock, pos.get(1).copied());
            save_csv(&csv, &rows);
        }
        "pipeline" => pipeline::run(quick, &clock),
        "memory" => memory::run(),
        "recentre" => recentre::run(&clock),
        "memory-one" => {
            let n = |i: usize| pos.get(i).and_then(|s| s.parse::<u64>().ok()).unwrap_or(0);
            let (name, heap, rss) = memory::one_by_index(n(1) as usize, n(2) as usize, n(3));
            println!(
                "{name},{heap},{}",
                rss.map(|r| r.to_string()).unwrap_or_else(|| "n/a".into())
            );
        }
        "replay" => {
            let cap = load_or_exit(pos.get(1));
            replay::replay::<Ladder<16, BTreeStore>>(&cap, &clock);
            replay::replay::<Ladder<14, BTreeStore>>(&cap, &clock);
            replay::replay::<SoaGallopStore>(&cap, &clock);
            replay::replay::<BTreeStore>(&cap, &clock);
        }
        "profile" => replay::profile(&load_or_exit(pos.get(1))),
        "make-capture" => make_capture(pos.get(1).copied().unwrap_or("synthetic.capture")),
        other => {
            eprintln!(
                "unknown command `{other}`; see the comment at the top of crates/bench/src/main.rs"
            );
            std::process::exit(2);
        }
    }
}

fn print_env(logical_cpus: usize, pinned: Option<usize>) {
    println!(
        "_Machine: {}, {} logical CPUs, {} {}{}._",
        sys::cpu_name(),
        logical_cpus,
        std::env::consts::OS,
        std::env::consts::ARCH,
        pinned
            .map(|c| format!(", pinned to CPU {c}"))
            .unwrap_or_else(|| ", not pinned".into())
    );
}

fn save_csv(dir: &Option<String>, rows: &[stores::Row]) {
    if let Some(d) = dir {
        let _ = std::fs::create_dir_all(d);
        let path = format!("{d}/stores.csv");
        match stores::write_csv(&path, rows) {
            Ok(()) => eprintln!("wrote {path}"),
            Err(e) => eprintln!("could not write {path}: {e}"),
        }
    }
}

fn load_or_exit(path: Option<&&str>) -> replay::Capture {
    let Some(p) = path else {
        eprintln!("usage: bench replay|profile FILE");
        std::process::exit(2);
    };
    replay::load(p).unwrap_or_else(|e| {
        eprintln!("cannot read capture {p}: {e}");
        std::process::exit(1)
    })
}

/// A synthetic capture in the live client's format, including a resync after a
/// deliberately dropped event and interleaved depth20 partials for the auditor.
fn make_capture(path: &str) {
    use depthbook::capture::{CaptureWriter, Header, RecordKind};
    use depthbook::gen::{generate, GenConfig};
    use depthbook::parse::to_json;
    use depthbook::{DepthMsg, MsgKind, OrderBook, Scale, Side};
    let scale = Scale::new(2, 8);
    let w = generate(&GenConfig::new(2_000, 20, 20_000, 3));
    let f = std::io::BufWriter::new(std::fs::File::create(path).expect("create"));
    let mut cw = CaptureWriter::new(
        f,
        &Header {
            symbol: "SYNTHETIC".into(),
            scale,
        },
    )
    .unwrap();
    let mut oracle: OrderBook<BTreeStore> = OrderBook::default();
    oracle.apply_snapshot(&w.snapshot);
    let wrap = |stream: &str, body: String| format!("{{\"stream\":\"{stream}\",\"data\":{body}}}");
    let mut t = 1_700_000_000_000_000_000u64;
    let drop_at = 10_000;
    for (i, ev) in w.updates.iter().enumerate() {
        t += 100_000_000;
        let as_snap = |b: &OrderBook<BTreeStore>, n: usize| DepthMsg {
            kind: MsgKind::Snapshot,
            event_time: 0,
            first_update_id: b.last_update_id,
            last_update_id: b.last_update_id,
            bids: b.top(Side::Bid, n),
            asks: b.top(Side::Ask, n),
        };
        if i == 1 {
            cw.record(t, RecordKind::Snapshot, &to_json(&w.snapshot, scale, ""))
                .unwrap();
        }
        oracle.apply_update(ev);
        if i == drop_at + 3 {
            // After the dropped event the client resyncs with a fresh snapshot.
            cw.record(
                t,
                RecordKind::Snapshot,
                &to_json(&as_snap(&oracle, usize::MAX), scale, ""),
            )
            .unwrap();
        }
        if i != drop_at {
            cw.record(
                t,
                RecordKind::Frame,
                &wrap("synthetic@depth@100ms", to_json(ev, scale, "SYNTHETIC")),
            )
            .unwrap();
        }
        if i % 10 == 0 {
            let p = to_json(&as_snap(&oracle, 20), scale, "");
            cw.record(
                t + 1,
                RecordKind::Frame,
                &wrap("synthetic@depth20@100ms", p),
            )
            .unwrap();
        }
    }
    cw.flush().unwrap();
    eprintln!(
        "wrote {path} ({} events, event #{drop_at} dropped to exercise resync)",
        w.updates.len()
    );
}
