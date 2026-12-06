//! Live Binance spot order book.
//!
//! ```text
//! cd crates/live && cargo run --release -- --symbol BTCUSDT [--duration 600]
//!     [--record btc.capture] [--report-every 5] [--levels 5] [--snapshot-limit 5000]
//! ```
//!
//! * Connection handling: connect/read timeouts, exponential back-off on failure,
//!   pong replies, proactive reconnect before Binance's 24 h cut-off, and on
//!   `serverShutdown`.
//! * Snapshot sync: the sans-IO [`BookSync`] state machine decides when a REST
//!   snapshot is needed; this file only performs the I/O it asks for.
//! * Missed sequence numbers: detected by `BookSync`, which discards the book and
//!   requests a fresh snapshot; snapshot fetches are rate-limited to respect
//!   Binance's request weights.
//! * Self-audit: subscribes to `@depth20@100ms` on the same connection and checks
//!   our top 20 levels against Binance's whenever the update ids coincide.
//! * `--record`: writes every frame and snapshot to a capture file that
//!   `bench replay` / `bench profile` can process offline.

use depthbook::audit::Auditor;
use depthbook::capture::{CaptureWriter, Header, RecordKind};
use depthbook::fixed::{decimals_of, format_fixed};
use depthbook::sync::{Action, BookSync, Reason};
use depthbook::{DefaultStore, DepthMsg, MsgKind, Parser, Scale, Side};
use std::fs::File;
use std::io::BufWriter;
use std::net::{TcpStream, ToSocketAddrs};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tungstenite::Message;

const REST: &str = "https://api.binance.com";
const WS_HOST: &str = "stream.binance.com";
const WS_PORT: u16 = 9443;
/// Binance closes connections after 24 h; leave before that on our own terms.
const MAX_CONNECTION_AGE: Duration = Duration::from_secs(23 * 3600 + 50 * 60);
/// No frame for this long on a 100 ms stream means the connection is dead.
const READ_TIMEOUT: Duration = Duration::from_secs(10);
/// A depth snapshot with limit 5000 costs 250 request weight (limit 6000/min).
const MIN_SNAPSHOT_INTERVAL: Duration = Duration::from_secs(3);

struct Args {
    symbol: String,
    duration: Option<Duration>,
    record: Option<String>,
    report_every: Duration,
    levels: usize,
    snapshot_limit: u32,
}

fn parse_args() -> Args {
    let mut a = Args {
        symbol: "BTCUSDT".into(),
        duration: None,
        record: None,
        report_every: Duration::from_secs(5),
        levels: 5,
        snapshot_limit: 5000,
    };
    let mut it = std::env::args().skip(1);
    while let Some(k) = it.next() {
        let mut v = || it.next().unwrap_or_else(|| die(&format!("{k} needs a value")));
        match k.as_str() {
            "--symbol" => a.symbol = v().to_uppercase(),
            "--duration" => a.duration = Some(Duration::from_secs(v().parse().unwrap_or_else(|_| die("bad --duration")))),
            "--record" => a.record = Some(v()),
            "--report-every" => a.report_every = Duration::from_secs(v().parse().unwrap_or_else(|_| die("bad --report-every"))),
            "--levels" => a.levels = v().parse().unwrap_or_else(|_| die("bad --levels")),
            "--snapshot-limit" => a.snapshot_limit = v().parse().unwrap_or_else(|_| die("bad --snapshot-limit")),
            "-h" | "--help" => {
                println!("usage: live [--symbol BTCUSDT] [--duration SECS] [--record FILE] [--report-every SECS] [--levels N] [--snapshot-limit N]");
                std::process::exit(0);
            }
            _ => die(&format!("unknown argument {k}")),
        }
    }
    a
}

fn die(msg: &str) -> ! {
    eprintln!("error: {msg}");
    std::process::exit(2)
}

fn now_ns() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_nanos() as u64).unwrap_or(0)
}

/// `ureq` and `tungstenite` both use rustls 0.23, which needs exactly one crypto
/// provider. Installing `ring` explicitly avoids a runtime panic if a future
/// dependency update enables a second provider.
fn install_crypto_provider() {
    // rustls deprecates the ring provider (no post-quantum key exchange). Kept on
    // purpose: aws-lc-rs needs CMake/NASM to build on Windows, and public market
    // data has no secrets to protect.
    #[allow(deprecated)]
    let provider = rustls::crypto::ring::default_provider();
    let _ = provider.install_default();
}

/// Tick and step size from `exchangeInfo` -> number scales for the parser.
fn fetch_scale(http: &ureq::Agent, symbol: &str) -> Result<Scale, String> {
    let url = format!("{REST}/api/v3/exchangeInfo?symbol={symbol}");
    let body = http.get(&url).call().map_err(|e| e.to_string())?.into_string().map_err(|e| e.to_string())?;
    // Minimal extraction: the filters are flat objects with string values.
    let find = |filter: &str, field: &str| -> Option<String> {
        let at = body.find(&format!("\"filterType\":\"{filter}\""))?;
        let obj_start = body[..at].rfind('{')?;
        let obj_end = at + body[at..].find('}')?;
        let obj = &body[obj_start..obj_end];
        let key = format!("\"{field}\":\"");
        let s = obj.find(&key)? + key.len();
        Some(obj[s..s + obj[s..].find('"')?].to_string())
    };
    let tick = find("PRICE_FILTER", "tickSize").ok_or("tickSize not found")?;
    let step = find("LOT_SIZE", "stepSize").ok_or("stepSize not found")?;
    let pd = decimals_of(&tick).ok_or("bad tickSize")?;
    let qd = decimals_of(&step).ok_or("bad stepSize")?;
    eprintln!("{symbol}: tickSize {tick} stepSize {step} -> price_decimals {pd}, qty_decimals {qd}");
    Ok(Scale::new(pd, qd))
}

/// Everything that survives reconnects.
struct Ctx {
    args: Args,
    parser: Parser,
    http: ureq::Agent,
    sync: BookSync<DefaultStore>,
    audit: Auditor,
    recorder: Option<CaptureWriter<BufWriter<File>>>,
    started: Instant,
    last_snapshot_fetch: Option<Instant>,
    // statistics
    frames: u64,
    parse_errors: u64,
    reconnects: u64,
    resyncs: u64,
    lat_ns: Vec<u64>,
    frames_at_last_report: u64,
    last_report: Instant,
    msg: DepthMsg,
    snap: DepthMsg,
}

enum End {
    Deadline,
    Rotate(&'static str),
}

fn main() {
    install_crypto_provider();
    let args = parse_args();
    let http = ureq::AgentBuilder::new().timeout(Duration::from_secs(15)).build();
    let scale = fetch_scale(&http, &args.symbol).unwrap_or_else(|e| die(&format!("exchangeInfo: {e}")));
    let recorder = args.record.as_ref().map(|p| {
        let f = BufWriter::new(File::create(p).unwrap_or_else(|e| die(&format!("{p}: {e}"))));
        CaptureWriter::new(f, &Header { symbol: args.symbol.clone(), scale }).unwrap_or_else(|e| die(&e.to_string()))
    });
    let mut ctx = Ctx {
        parser: Parser::new(scale),
        http,
        sync: BookSync::new(8_192),
        audit: Auditor::new(),
        recorder,
        started: Instant::now(),
        last_snapshot_fetch: None,
        frames: 0,
        parse_errors: 0,
        reconnects: 0,
        resyncs: 0,
        lat_ns: Vec::with_capacity(1 << 16),
        frames_at_last_report: 0,
        last_report: Instant::now(),
        msg: DepthMsg::default(),
        snap: DepthMsg::default(),
        args,
    };

    let mut backoff = Duration::from_secs(1);
    loop {
        match session(&mut ctx) {
            Ok(End::Deadline) => break,
            Ok(End::Rotate(why)) => {
                eprintln!("reconnecting: {why}");
                backoff = Duration::from_secs(1);
            }
            Err(e) => {
                eprintln!("connection error: {e}; retrying in {backoff:?}");
                std::thread::sleep(backoff);
                backoff = (backoff * 2).min(Duration::from_secs(60));
            }
        }
        if deadline_passed(&ctx) {
            break;
        }
        ctx.reconnects += 1;
    }
    report(&mut ctx, true);
    if let Some(r) = ctx.recorder.as_mut() {
        let _ = r.flush();
    }
}

fn deadline_passed(ctx: &Ctx) -> bool {
    ctx.args.duration.is_some_and(|d| ctx.started.elapsed() >= d)
}

/// One WebSocket connection, from connect to disconnect.
fn session(ctx: &mut Ctx) -> Result<End, String> {
    ctx.sync.reset(); // a new connection always starts from a fresh snapshot
    let sym = ctx.args.symbol.to_lowercase();
    let url = format!("wss://{WS_HOST}:{WS_PORT}/stream?streams={sym}@depth@100ms/{sym}@depth20@100ms");

    let addr = (WS_HOST, WS_PORT)
        .to_socket_addrs()
        .map_err(|e| format!("dns: {e}"))?
        .next()
        .ok_or("dns: no address")?;
    let tcp = TcpStream::connect_timeout(&addr, Duration::from_secs(10)).map_err(|e| format!("connect: {e}"))?;
    tcp.set_read_timeout(Some(READ_TIMEOUT)).map_err(|e| e.to_string())?;
    tcp.set_nodelay(true).map_err(|e| e.to_string())?;
    let (mut ws, _resp) = tungstenite::client_tls_with_config(url.as_str(), tcp, None, None)
        .map_err(|e| format!("handshake: {e}"))?;
    eprintln!("connected: {url}");
    let connected = Instant::now();

    loop {
        if deadline_passed(ctx) {
            let _ = ws.close(None);
            return Ok(End::Deadline);
        }
        if connected.elapsed() > MAX_CONNECTION_AGE {
            let _ = ws.close(None);
            return Ok(End::Rotate("connection age limit (Binance disconnects at 24h)"));
        }
        if ctx.last_report.elapsed() >= ctx.args.report_every {
            report(ctx, false);
        }

        let frame = ws.read().map_err(|e| format!("read: {e}"))?;
        let recv_ns = now_ns();
        match frame {
            Message::Ping(_) => {
                // tungstenite queues the matching pong automatically; flush sends it now.
                ws.flush().map_err(|e| format!("pong: {e}"))?;
            }
            Message::Close(c) => return Err(format!("server closed: {c:?}")),
            m if m.is_text() => {
                let text = m.to_text().map_err(|e| e.to_string())?;
                ctx.frames += 1;
                if let Some(r) = ctx.recorder.as_mut() {
                    r.record(recv_ns, RecordKind::Frame, text).map_err(|e| format!("record: {e}"))?;
                }
                if let Some(end) = on_text(ctx, text)? {
                    let _ = ws.close(None);
                    return Ok(end);
                }
            }
            _ => {}
        }
    }
}

/// Handle one text frame. Returns `Some` to end the session.
fn on_text(ctx: &mut Ctx, text: &str) -> Result<Option<End>, String> {
    let t0 = Instant::now();
    let kind = match ctx.parser.parse(text.as_bytes(), &mut ctx.msg) {
        Ok(k) => k,
        Err(e) => {
            ctx.parse_errors += 1;
            if ctx.parse_errors <= 5 {
                eprintln!("parse error {e} in: {}", &text[..text.len().min(200)]);
            }
            return Ok(None);
        }
    };
    match kind {
        MsgKind::DepthUpdate => {
            let action = ctx.sync.on_update(&ctx.msg);
            ctx.lat_ns.push(t0.elapsed().as_nanos() as u64);
            match action {
                Action::Applied => ctx.audit.check(&ctx.sync.book, true),
                Action::NeedSnapshot(reason) => {
                    if !matches!(reason, Reason::Initial) {
                        ctx.resyncs += 1;
                        eprintln!("resync: {reason:?}");
                    }
                    resync(ctx)?;
                }
                Action::Stale | Action::Buffered | Action::Synced { .. } => {}
            }
        }
        MsgKind::Snapshot => {
            // @depth20 partial book from the same connection: audit material.
            ctx.audit.on_partial(&ctx.msg, &ctx.sync.book, ctx.sync.is_live());
        }
        MsgKind::Other => {
            if text.contains("serverShutdown") {
                return Ok(Some(End::Rotate("serverShutdown event")));
            }
        }
    }
    Ok(None)
}

/// Fetch REST snapshots until the sync accepts one (or ask for more events).
fn resync(ctx: &mut Ctx) -> Result<(), String> {
    for attempt in 1..=5 {
        if let Some(t) = ctx.last_snapshot_fetch {
            let wait = MIN_SNAPSHOT_INTERVAL.saturating_sub(t.elapsed());
            if !wait.is_zero() {
                std::thread::sleep(wait); // WS frames queue in the kernel meanwhile
            }
        }
        ctx.last_snapshot_fetch = Some(Instant::now());
        let url = format!("{REST}/api/v3/depth?symbol={}&limit={}", ctx.args.symbol, ctx.args.snapshot_limit);
        let body = ctx
            .http
            .get(&url)
            .call()
            .map_err(|e| format!("snapshot: {e}"))?
            .into_string()
            .map_err(|e| format!("snapshot body: {e}"))?;
        if let Some(r) = ctx.recorder.as_mut() {
            r.record(now_ns(), RecordKind::Snapshot, body.trim()).map_err(|e| format!("record: {e}"))?;
        }
        ctx.parser.parse(body.as_bytes(), &mut ctx.snap).map_err(|e| format!("snapshot parse: {e}"))?;
        match ctx.sync.on_snapshot(&ctx.snap) {
            Action::Synced { replayed } => {
                eprintln!(
                    "synced at id {} ({} bids / {} asks, {replayed} buffered events replayed)",
                    ctx.sync.book.last_update_id,
                    ctx.sync.book.bid_len(),
                    ctx.sync.book.ask_len()
                );
                return Ok(());
            }
            Action::NeedSnapshot(Reason::SnapshotTooOld { .. }) => {
                eprintln!("snapshot older than buffered events (attempt {attempt}); refetching");
            }
            // A gap inside the buffer: keep reading frames; the next event will
            // ask again.
            Action::NeedSnapshot(r) => {
                eprintln!("snapshot not usable: {r:?}");
                return Ok(());
            }
            other => {
                eprintln!("unexpected sync action after snapshot: {other:?}");
                return Ok(());
            }
        }
    }
    Err("could not obtain a usable snapshot after 5 attempts".into())
}

fn report(ctx: &mut Ctx, last: bool) {
    let el = ctx.last_report.elapsed().as_secs_f64().max(1e-9);
    let rate = (ctx.frames - ctx.frames_at_last_report) as f64 / el;
    ctx.frames_at_last_report = ctx.frames;
    ctx.last_report = Instant::now();
    let pd = ctx.parser.scale.price_decimals;
    let qd = ctx.parser.scale.qty_decimals;
    let b = &ctx.sync.book;
    let lat = {
        let v = &mut ctx.lat_ns;
        v.sort_unstable();
        let at = |q: f64| v.get(((v.len().max(1) - 1) as f64 * q) as usize).copied().unwrap_or(0) as f64 / 1e3;
        let s = format!("p50 {:.1}µs p99 {:.1}µs max {:.1}µs", at(0.5), at(0.99), at(1.0));
        v.clear();
        s
    };
    let fmt = |l: Option<depthbook::Level>| {
        l.map(|l| format!("{} x {}", format_fixed(l.price, pd, pd), format_fixed(l.qty, qd, qd)))
            .unwrap_or_else(|| "-".into())
    };
    println!(
        "[{:>7.1}s] {} {} | id {} | {} bids / {} asks | best bid {} | best ask {} | invariants {}",
        ctx.started.elapsed().as_secs_f64(),
        ctx.args.symbol,
        if ctx.sync.is_live() { "LIVE" } else { "SYNCING" },
        b.last_update_id,
        b.bid_len(),
        b.ask_len(),
        fmt(b.best_bid()),
        fmt(b.best_ask()),
        if b.check_invariants().is_ok() { "ok" } else { "BROKEN" },
    );
    println!(
        "           {:.1} frames/s | parse+sync+apply {lat} | gaps {} resyncs {} reconnects {} parse errors {} | audit vs depth20: {} match, {} MISMATCH, {} n/a",
        rate,
        ctx.sync.stats.gaps,
        ctx.resyncs,
        ctx.reconnects,
        ctx.parse_errors,
        ctx.audit.stats.matched,
        ctx.audit.stats.mismatched,
        ctx.audit.stats.unmatched,
    );
    if let Some(m) = &ctx.audit.last_mismatch {
        println!("           last audit mismatch: {m}");
    }
    if ctx.args.levels > 0 && (last || ctx.sync.is_live()) {
        let asks = b.top(Side::Ask, ctx.args.levels);
        let bids = b.top(Side::Bid, ctx.args.levels);
        for l in asks.iter().rev() {
            println!("             ask {:>16} {:>18}", format_fixed(l.price, pd, pd), format_fixed(l.qty, qd, qd));
        }
        for l in &bids {
            println!("             bid {:>16} {:>18}", format_fixed(l.price, pd, pd), format_fixed(l.qty, qd, qd));
        }
    }
    if let Some(r) = ctx.recorder.as_mut() {
        let _ = r.flush(); // bound data loss if the process is killed
    }
}
