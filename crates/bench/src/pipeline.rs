//! Parsing and the end-to-end pipeline (JSON text -> parse -> sync -> book).
//!
//! The point of measuring these separately: once the book update is fast, the
//! JSON parse is the dominant cost of handling a real message. Optimising the
//! book further without looking at parsing would be optimising the wrong thing.

use crate::alloc;
use crate::timing::{median, percentiles, ticks, Clock, Pcts};
use depthbook::fixed::{format_fixed, parse_fixed, parse_fixed_scalar, parse_via_f64};
use depthbook::gen::{generate, GenConfig};
use depthbook::parse::to_json;
use depthbook::rng::Rng;
use depthbook::store::*;
use depthbook::sync::BookSync;
use depthbook::{DepthMsg, Parser, Scale};
use std::hint::black_box;
use std::time::Instant;

const SCALE: Scale = Scale {
    price_decimals: 2,
    qty_decimals: 8,
};

pub fn numbers(_quick: bool) {
    println!("\n### Decimal conversion: fixed-point parser vs `str::parse::<f64>`\n");
    // 200k numbers packed into one contiguous buffer: like a received message, the
    // bytes are hot in cache, so this measures parsing rather than cache misses.
    let n = 200_000;
    let mut rng = Rng::new(1);
    let pack = |strings: Vec<String>| {
        let mut buf = Vec::new();
        let mut spans = Vec::with_capacity(strings.len());
        for s in strings {
            spans.push((buf.len(), s.len()));
            buf.extend_from_slice(s.as_bytes());
        }
        (buf, spans)
    };
    let prices = pack(
        (0..n)
            .map(|_| format_fixed(9_000_000 + rng.below(2_000_000), 2, 8))
            .collect(),
    );
    // Quantities spanning 10^-7 .. 10^9 coins (raw units up to 10^17), as seen
    // across Binance symbols from BTC to meme coins.
    let qtys = pack(
        (0..n)
            .map(|_| {
                let magnitude = 10u64.pow(1 + rng.below(17) as u32);
                format_fixed(rng.below(magnitude), 8, 8)
            })
            .collect(),
    );

    let time = |f: &dyn Fn(&[u8]) -> u64, (buf, spans): &(Vec<u8>, Vec<(usize, usize)>)| {
        let mut v: Vec<f64> = (0..7)
            .map(|_| {
                let t = Instant::now();
                let mut acc = 0u64;
                for &(st, len) in spans {
                    acc = acc.wrapping_add(f(black_box(&buf[st..st + len])));
                }
                black_box(acc);
                t.elapsed().as_nanos() as f64 / spans.len() as f64
            })
            .collect();
        median(&mut v)
    };
    let fx_p = time(&|s| parse_fixed(s, 2).unwrap(), &prices);
    let sc_p = time(&|s| parse_fixed_scalar(s, 2).unwrap(), &prices);
    let f64_p = time(&|s| parse_via_f64(s, 2).unwrap(), &prices);
    let fx_q = time(&|s| parse_fixed(s, 8).unwrap(), &qtys);
    let sc_q = time(&|s| parse_fixed_scalar(s, 8).unwrap(), &qtys);
    let f64_q = time(&|s| parse_via_f64(s, 8).unwrap(), &qtys);
    let wrong_q = qtys
        .1
        .iter()
        .map(|&(st, len)| &qtys.0[st..st + len])
        .filter(|s| parse_via_f64(s, 8) != parse_fixed(s, 8).ok())
        .count();
    println!("| input | SWAR fixed-point (used) ns | scalar fixed-point ns | via f64 ns | f64 wrong results |");
    println!("|---|---:|---:|---:|---:|");
    println!(
        "| price `\"96123.45000000\"` → ticks (2 dp) | {fx_p:.1} | {sc_p:.1} | {f64_p:.1} | 0 |"
    );
    println!(
        "| qty `\"0.00012000\"` … `\"512345678.12345678\"` (8 dp) | {fx_q:.1} | {sc_q:.1} | {f64_q:.1} | {wrong_q} of {n} ({:.2}%) |",
        wrong_q as f64 * 100.0 / n as f64
    );
}

pub struct E2e {
    pub store: &'static str,
    pub parse_ns: f64,
    pub apply_ns: f64,
    pub total: Pcts,
    pub allocs: u64,
}

/// Parse-only and parse+sync+apply for one store.
fn e2e<S: LevelStore>(lines: &[String], snapshot_json: &str, clock: &Clock) -> E2e {
    let parser = Parser::new(SCALE);
    let mut msg = DepthMsg::default();
    let mut snap = DepthMsg::default();
    parser.parse(snapshot_json.as_bytes(), &mut snap).unwrap();

    // Parse only.
    let mut v: Vec<f64> = (0..3)
        .map(|_| {
            let t = Instant::now();
            for l in lines {
                parser.parse(black_box(l.as_bytes()), &mut msg).unwrap();
            }
            t.elapsed().as_nanos() as f64 / lines.len() as f64
        })
        .collect();
    let parse_ns = median(&mut v);

    // Full pipeline, timed per message.
    let mut sync = BookSync::<S>::new(snap.bids.len().max(1024));
    let mut samples = Vec::with_capacity(lines.len());
    let mut allocs = 0;
    for rep in 0..2 {
        sync.reset();
        parser.parse(lines[0].as_bytes(), &mut msg).unwrap();
        sync.on_update(&msg);
        sync.on_snapshot(&snap);
        samples.clear();
        let a0 = alloc::allocs();
        for l in &lines[1..] {
            let t0 = ticks();
            parser.parse(l.as_bytes(), &mut msg).unwrap();
            black_box(sync.on_update(&msg));
            samples.push(ticks() - t0);
        }
        if rep == 1 {
            allocs = alloc::allocs() - a0;
        }
    }
    assert!(sync.is_live());
    let total = percentiles(clock, &mut samples);
    E2e {
        store: S::NAME,
        parse_ns,
        apply_ns: total.mean - parse_ns,
        total,
        allocs,
    }
}

pub fn run(quick: bool, clock: &Clock) {
    numbers(quick);

    let msgs = if quick { 20_000 } else { 200_000 };
    let w = generate(&GenConfig::new(5_000, 40, msgs, 5));
    let lines: Vec<String> = w
        .updates
        .iter()
        .map(|u| to_json(u, SCALE, "BTCUSDT"))
        .collect();
    let snap = to_json(&w.snapshot, SCALE, "BTCUSDT");
    let bytes: usize = lines.iter().map(String::len).sum();
    let levels = w.total_levels() as f64 / w.updates.len() as f64;
    println!(
        "\n### End-to-end: JSON text → parse → sync checks → book  (depth 5000, sparse, {} msgs, avg {:.1} levels / {:.0} bytes per msg)\n",
        lines.len(),
        levels,
        bytes as f64 / lines.len() as f64
    );
    let rows = vec![
        e2e::<BTreeStore>(&lines, &snap, clock),
        e2e::<SoaGallopStore>(&lines, &snap, clock),
        e2e::<Ladder<16>>(&lines, &snap, clock),
        e2e::<Ladder<16, BTreeStore>>(&lines, &snap, clock),
    ];
    println!("| store | parse ns/msg | book+sync ns/msg | total mean | p50 | p99 | p99.9 | max | parse share | msgs/s | heap allocs (steady) |");
    println!("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|");
    for r in rows {
        println!(
            "| {} | {:.0} | {:.0} | {:.0} | {:.0} | {:.0} | {:.0} | {:.0} | {:.0}% | {:.2}M | {} |",
            r.store,
            r.parse_ns,
            r.apply_ns,
            r.total.mean,
            r.total.p50,
            r.total.p99,
            r.total.p999,
            r.total.max,
            r.parse_ns * 100.0 / r.total.mean,
            1e3 / r.total.mean,
            r.allocs
        );
    }
    println!(
        "\nParse throughput: {:.0} MB/s of JSON.",
        bytes as f64 / 1e6 / {
            let parser = Parser::new(SCALE);
            let mut m = DepthMsg::default();
            let t = Instant::now();
            for l in &lines {
                parser.parse(l.as_bytes(), &mut m).unwrap();
            }
            t.elapsed().as_secs_f64()
        }
    );
}
