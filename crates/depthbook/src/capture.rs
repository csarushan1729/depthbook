//! Capture file format shared by the live client (writer) and the benchmark
//! (`bench replay` / `bench profile`, readers).
//!
//! Plain text, one record per line, so a capture can be inspected with `head`,
//! filtered with `grep` and compressed well:
//!
//! ```text
//! # depthbook-capture v1 symbol=BTCUSDT price_decimals=2 qty_decimals=5
//! 1733212800123456789 S {"lastUpdateId":...,"bids":[...],"asks":[...]}
//! 1733212800223456789 D {"stream":"btcusdt@depth@100ms","data":{...}}
//! ```
//!
//! `S` = REST snapshot, `D` = one raw WebSocket text frame, prefixed with the
//! local receive time in nanoseconds since the Unix epoch. Replaying the records
//! through [`BookSync`](crate::sync::BookSync) reproduces the live session exactly.

use crate::Scale;
use std::io::{self, BufRead, Write};

pub const MAGIC: &str = "# depthbook-capture v1";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Header {
    pub symbol: String,
    pub scale: Scale,
}

impl Header {
    pub fn to_line(&self) -> String {
        format!(
            "{MAGIC} symbol={} price_decimals={} qty_decimals={}",
            self.symbol, self.scale.price_decimals, self.scale.qty_decimals
        )
    }

    pub fn parse(line: &str) -> Option<Header> {
        let rest = line.strip_prefix(MAGIC)?;
        let (mut sym, mut pd, mut qd) = (None, None, None);
        for kv in rest.split_whitespace() {
            match kv.split_once('=')? {
                ("symbol", v) => sym = Some(v.to_string()),
                ("price_decimals", v) => pd = v.parse().ok(),
                ("qty_decimals", v) => qd = v.parse().ok(),
                _ => {}
            }
        }
        Some(Header {
            symbol: sym?,
            scale: Scale::new(pd?, qd?),
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecordKind {
    Snapshot,
    Frame,
}

/// One record borrowed from a line buffer.
#[derive(Debug, Clone, Copy)]
pub struct Record<'a> {
    pub recv_ns: u64,
    pub kind: RecordKind,
    pub payload: &'a [u8],
}

pub fn parse_record(line: &str) -> Option<Record<'_>> {
    let (ts, rest) = line.split_once(' ')?;
    let (k, payload) = rest.split_once(' ')?;
    let kind = match k {
        "S" => RecordKind::Snapshot,
        "D" => RecordKind::Frame,
        _ => return None,
    };
    Some(Record {
        recv_ns: ts.parse().ok()?,
        kind,
        payload: payload.trim_end().as_bytes(),
    })
}

pub struct CaptureWriter<W: Write> {
    out: W,
}

impl<W: Write> CaptureWriter<W> {
    pub fn new(mut out: W, header: &Header) -> io::Result<Self> {
        writeln!(out, "{}", header.to_line())?;
        Ok(CaptureWriter { out })
    }

    pub fn record(&mut self, recv_ns: u64, kind: RecordKind, payload: &str) -> io::Result<()> {
        let k = match kind {
            RecordKind::Snapshot => 'S',
            RecordKind::Frame => 'D',
        };
        // Payloads are single-line JSON from Binance; guard anyway.
        debug_assert!(!payload.contains('\n'));
        writeln!(self.out, "{recv_ns} {k} {payload}")
    }

    pub fn flush(&mut self) -> io::Result<()> {
        self.out.flush()
    }
}

/// Read the header line of a capture.
pub fn read_header<R: BufRead>(r: &mut R) -> io::Result<Header> {
    let mut line = String::new();
    r.read_line(&mut line)?;
    Header::parse(line.trim_end())
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "not a depthbook capture file"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip() {
        let h = Header {
            symbol: "BTCUSDT".into(),
            scale: Scale::BTCUSDT,
        };
        let mut buf = Vec::new();
        let mut w = CaptureWriter::new(&mut buf, &h).unwrap();
        w.record(42, RecordKind::Frame, "{\"a\":1}").unwrap();
        w.record(43, RecordKind::Snapshot, "{\"lastUpdateId\":1}")
            .unwrap();
        let text = String::from_utf8(buf).unwrap();
        let mut lines = text.lines();
        assert_eq!(Header::parse(lines.next().unwrap()), Some(h));
        let r = parse_record(lines.next().unwrap()).unwrap();
        assert_eq!(
            (r.recv_ns, r.kind, r.payload),
            (42, RecordKind::Frame, &b"{\"a\":1}"[..])
        );
        assert_eq!(
            parse_record(lines.next().unwrap()).unwrap().kind,
            RecordKind::Snapshot
        );
    }
}
