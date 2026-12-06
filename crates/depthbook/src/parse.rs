//! A small, allocation-free JSON reader specialised for Binance depth messages.
//!
//! It understands exactly the shapes we need and skips everything else:
//!
//! * diff depth event:   `{"e":"depthUpdate","E":..,"s":"BTCUSDT","U":..,"u":..,"b":[..],"a":[..]}`
//! * REST snapshot and partial-depth (`@depth20`) payloads:
//!   `{"lastUpdateId":..,"bids":[..],"asks":[..]}`
//! * combined-stream wrapper: `{"stream":"btcusdt@depth@100ms","data":{...}}`
//! * anything else with an `"e"` field (e.g. future control events) -> [`MsgKind::Other`]
//!
//! Field order is **not** assumed: keys are matched wherever they appear, unknown
//! keys are skipped with a generic value skipper. Output goes into a caller-owned
//! [`DepthMsg`] whose `Vec`s are cleared and refilled, so after the first few
//! messages parsing performs zero heap allocations.

use crate::fixed::{parse_fixed, DecimalError, Scale};
use crate::Level;

/// What kind of message was parsed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum MsgKind {
    /// A `depthUpdate` diff event: `first_update_id`/`last_update_id` are `U`/`u`.
    #[default]
    DepthUpdate,
    /// A full or partial book (`lastUpdateId` + `bids` + `asks`). Both ids equal `lastUpdateId`.
    Snapshot,
    /// Some other event type (its `"e"` value is not `depthUpdate`).
    Other,
}

/// One parsed message. Reused across messages to avoid allocation.
///
/// A snapshot is represented as an "event" covering the single id `lastUpdateId`,
/// which lets the sync logic treat snapshots and diffs uniformly.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DepthMsg {
    pub kind: MsgKind,
    /// `E` (ms since epoch) for diff events, 0 otherwise.
    pub event_time: u64,
    /// `U` for diffs, `lastUpdateId` for snapshots.
    pub first_update_id: u64,
    /// `u` for diffs, `lastUpdateId` for snapshots.
    pub last_update_id: u64,
    /// Price levels in the order received. Quantity 0 means "remove".
    pub bids: Vec<Level>,
    pub asks: Vec<Level>,
}

impl DepthMsg {
    pub fn clear(&mut self) {
        self.kind = MsgKind::DepthUpdate;
        self.event_time = 0;
        self.first_update_id = 0;
        self.last_update_id = 0;
        self.bids.clear();
        self.asks.clear();
    }

    /// Number of price levels carried.
    pub fn levels(&self) -> usize {
        self.bids.len() + self.asks.len()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParseError {
    /// Input ended early.
    Eof,
    /// Unexpected byte at offset.
    Unexpected { at: usize, found: u8 },
    /// A price or quantity string could not be converted.
    Decimal { at: usize, err: DecimalError },
    /// An integer field (ids, timestamps) was malformed or overflowed.
    BadInteger { at: usize },
    /// The message lacked bids/asks or ids that its kind requires.
    Missing(&'static str),
}

impl std::fmt::Display for ParseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}
impl std::error::Error for ParseError {}

/// Stateless apart from the numeric scale; cheap to copy.
#[derive(Debug, Clone, Copy)]
pub struct Parser {
    pub scale: Scale,
}

impl Parser {
    pub fn new(scale: Scale) -> Self {
        Parser { scale }
    }

    /// Parse any supported message into `out` (cleared first).
    pub fn parse(&self, json: &[u8], out: &mut DepthMsg) -> Result<MsgKind, ParseError> {
        out.clear();
        let mut c = Cursor { b: json, i: 0 };
        let seen = self.object(&mut c, out)?;
        let kind = if seen.data_wrapper {
            out.kind // already decided by the nested object
        } else if seen.event_type_other {
            MsgKind::Other
        } else if seen.last_update_id {
            MsgKind::Snapshot
        } else if seen.event_type_depth || (seen.first_id && seen.last_id) {
            MsgKind::DepthUpdate
        } else {
            return Err(ParseError::Missing("U/u or lastUpdateId"));
        };
        if !seen.data_wrapper {
            match kind {
                MsgKind::DepthUpdate if !(seen.first_id && seen.last_id) => {
                    return Err(ParseError::Missing("U/u"))
                }
                MsgKind::DepthUpdate | MsgKind::Snapshot if !seen.sides => {
                    return Err(ParseError::Missing("bids/asks"))
                }
                _ => {}
            }
        }
        out.kind = kind;
        Ok(kind)
    }

    fn object(&self, c: &mut Cursor, out: &mut DepthMsg) -> Result<Seen, ParseError> {
        let mut seen = Seen::default();
        c.ws();
        c.expect(b'{')?;
        c.ws();
        if c.peek()? == b'}' {
            c.i += 1;
            return Ok(seen);
        }
        loop {
            c.ws();
            let key = c.string()?;
            c.ws();
            c.expect(b':')?;
            c.ws();
            match key {
                b"e" => {
                    if c.string()? == b"depthUpdate" {
                        seen.event_type_depth = true;
                    } else {
                        seen.event_type_other = true;
                    }
                }
                b"E" => out.event_time = c.uint()?,
                b"U" => {
                    out.first_update_id = c.uint()?;
                    seen.first_id = true;
                }
                b"u" => {
                    out.last_update_id = c.uint()?;
                    seen.last_id = true;
                }
                b"lastUpdateId" => {
                    let id = c.uint()?;
                    out.first_update_id = id;
                    out.last_update_id = id;
                    seen.last_update_id = true;
                }
                b"b" | b"bids" => {
                    self.levels(c, &mut out.bids)?;
                    seen.sides = true;
                }
                b"a" | b"asks" => {
                    self.levels(c, &mut out.asks)?;
                    seen.sides = true;
                }
                b"data" if c.peek()? == b'{' => {
                    // Combined stream wrapper: parse the inner object as the message.
                    let inner = self.object(c, out)?;
                    out.kind = if inner.event_type_other {
                        MsgKind::Other
                    } else if inner.last_update_id {
                        MsgKind::Snapshot
                    } else if inner.first_id && inner.last_id && inner.sides {
                        MsgKind::DepthUpdate
                    } else {
                        return Err(ParseError::Missing("data payload fields"));
                    };
                    seen.data_wrapper = true;
                }
                _ => c.skip_value()?,
            }
            c.ws();
            match c.next()? {
                b',' => continue,
                b'}' => return Ok(seen),
                found => return Err(ParseError::Unexpected { at: c.i - 1, found }),
            }
        }
    }

    /// `[["price","qty"], ...]` -> `out` (cleared first).
    #[inline]
    fn levels(&self, c: &mut Cursor, out: &mut Vec<Level>) -> Result<(), ParseError> {
        out.clear();
        c.expect(b'[')?;
        c.ws();
        if c.peek()? == b']' {
            c.i += 1;
            return Ok(());
        }
        let (pd, qd) = (self.scale.price_decimals, self.scale.qty_decimals);
        loop {
            c.ws();
            c.expect(b'[')?;
            c.ws();
            let at = c.i;
            let p = c.number_string()?;
            let price = parse_fixed(p, pd).map_err(|err| ParseError::Decimal { at, err })?;
            c.ws();
            c.expect(b',')?;
            c.ws();
            let at = c.i;
            let q = c.number_string()?;
            let qty = parse_fixed(q, qd).map_err(|err| ParseError::Decimal { at, err })?;
            c.ws();
            // Tolerate extra elements in a level array (some venues add fields).
            while c.peek()? == b',' {
                c.i += 1;
                c.ws();
                c.skip_value()?;
                c.ws();
            }
            c.expect(b']')?;
            out.push(Level { price, qty });
            c.ws();
            match c.next()? {
                b',' => continue,
                b']' => return Ok(()),
                found => return Err(ParseError::Unexpected { at: c.i - 1, found }),
            }
        }
    }
}

#[derive(Default)]
struct Seen {
    event_type_depth: bool,
    event_type_other: bool,
    first_id: bool,
    last_id: bool,
    last_update_id: bool,
    sides: bool,
    data_wrapper: bool,
}

struct Cursor<'a> {
    b: &'a [u8],
    i: usize,
}

impl<'a> Cursor<'a> {
    #[inline(always)]
    fn ws(&mut self) {
        while self.i < self.b.len() && matches!(self.b[self.i], b' ' | b'\n' | b'\r' | b'\t') {
            self.i += 1;
        }
    }

    #[inline(always)]
    fn peek(&self) -> Result<u8, ParseError> {
        self.b.get(self.i).copied().ok_or(ParseError::Eof)
    }

    #[inline(always)]
    fn next(&mut self) -> Result<u8, ParseError> {
        let c = self.peek()?;
        self.i += 1;
        Ok(c)
    }

    #[inline(always)]
    fn expect(&mut self, want: u8) -> Result<(), ParseError> {
        let found = self.next()?;
        if found == want {
            Ok(())
        } else {
            Err(ParseError::Unexpected {
                at: self.i - 1,
                found,
            })
        }
    }

    /// Returns the raw bytes between the quotes. Escapes are skipped over correctly
    /// but not decoded: none of the fields we interpret can contain them.
    #[inline(always)]
    fn string(&mut self) -> Result<&'a [u8], ParseError> {
        self.expect(b'"')?;
        let start = self.i;
        let b = self.b;
        while self.i < b.len() {
            match b[self.i] {
                b'"' => {
                    let s = &b[start..self.i];
                    self.i += 1;
                    return Ok(s);
                }
                b'\\' => self.i += 2,
                _ => self.i += 1,
            }
        }
        Err(ParseError::Eof)
    }

    /// Like [`string`](Self::string) but for the short numeric strings inside level
    /// arrays: finds the closing quote 8 bytes at a time (SWAR "has zero byte"
    /// test on `chunk ^ b"\"\"\"\"\"\"\"\""`). No escape handling: a backslash in a
    /// number is invalid anyway and will be rejected by the decimal parser.
    #[inline(always)]
    fn number_string(&mut self) -> Result<&'a [u8], ParseError> {
        self.expect(b'"')?;
        let start = self.i;
        let b = self.b;
        let mut i = start;
        while i + 8 <= b.len() {
            let x = u64::from_le_bytes(b[i..i + 8].try_into().unwrap()) ^ 0x2222_2222_2222_2222;
            let found = x.wrapping_sub(0x0101_0101_0101_0101) & !x & 0x8080_8080_8080_8080;
            if found != 0 {
                // The lowest flagged byte is always a real match.
                let end = i + (found.trailing_zeros() / 8) as usize;
                self.i = end + 1;
                return Ok(&b[start..end]);
            }
            i += 8;
        }
        while i < b.len() {
            if b[i] == b'"' {
                self.i = i + 1;
                return Ok(&b[start..i]);
            }
            i += 1;
        }
        Err(ParseError::Eof)
    }

    #[inline(always)]
    fn uint(&mut self) -> Result<u64, ParseError> {
        let start = self.i;
        let mut v: u64 = 0;
        while let Some(&ch) = self.b.get(self.i) {
            let d = ch.wrapping_sub(b'0');
            if d > 9 {
                break;
            }
            v = v
                .checked_mul(10)
                .and_then(|v| v.checked_add(d as u64))
                .ok_or(ParseError::BadInteger { at: start })?;
            self.i += 1;
        }
        if self.i == start {
            return Err(ParseError::BadInteger { at: start });
        }
        Ok(v)
    }

    /// Skip any JSON value (used for fields we do not care about).
    fn skip_value(&mut self) -> Result<(), ParseError> {
        self.ws();
        match self.peek()? {
            b'"' => {
                self.string()?;
            }
            b'{' | b'[' => {
                // Track nesting depth; strings may contain brackets, so skip them whole.
                let mut depth = 0usize;
                loop {
                    match self.peek()? {
                        b'"' => {
                            self.string()?;
                            continue;
                        }
                        b'{' | b'[' => depth += 1,
                        b'}' | b']' => {
                            depth -= 1;
                            if depth == 0 {
                                self.i += 1;
                                return Ok(());
                            }
                        }
                        _ => {}
                    }
                    self.i += 1;
                }
            }
            _ => {
                // number / true / false / null
                while let Some(&ch) = self.b.get(self.i) {
                    if matches!(ch, b',' | b'}' | b']' | b' ' | b'\n' | b'\r' | b'\t') {
                        break;
                    }
                    self.i += 1;
                }
            }
        }
        Ok(())
    }
}

/// Serialise a message in Binance's wire format (used by the workload generator
/// and tests; not on any hot path).
pub fn to_json(msg: &DepthMsg, scale: Scale, symbol: &str) -> String {
    use crate::fixed::format_fixed;
    use std::fmt::Write;
    let pd = scale.price_decimals;
    let qd = scale.qty_decimals;
    let mut s = String::with_capacity(64 + msg.levels() * 40);
    let side = |s: &mut String, levels: &[Level]| {
        s.push('[');
        for (i, l) in levels.iter().enumerate() {
            if i > 0 {
                s.push(',');
            }
            let _ = write!(
                s,
                "[\"{}\",\"{}\"]",
                format_fixed(l.price, pd, 8.max(pd)),
                format_fixed(l.qty, qd, 8.max(qd))
            );
        }
        s.push(']');
    };
    match msg.kind {
        MsgKind::Snapshot => {
            let _ = write!(s, "{{\"lastUpdateId\":{},\"bids\":", msg.last_update_id);
            side(&mut s, &msg.bids);
            s.push_str(",\"asks\":");
            side(&mut s, &msg.asks);
            s.push('}');
        }
        _ => {
            let _ = write!(
                s,
                "{{\"e\":\"depthUpdate\",\"E\":{},\"s\":\"{}\",\"U\":{},\"u\":{},\"b\":",
                msg.event_time, symbol, msg.first_update_id, msg.last_update_id
            );
            side(&mut s, &msg.bids);
            s.push_str(",\"a\":");
            side(&mut s, &msg.asks);
            s.push('}');
        }
    }
    s
}

#[cfg(test)]
mod tests {
    use super::*;

    fn p() -> Parser {
        Parser::new(Scale::new(1, 2))
    }

    #[test]
    fn brief_samples() {
        // The two samples from the challenge brief, verbatim.
        let snap = br#"{
            "bids": [["100000.0", "3.14"], ["99990.0", "1.0"]],
            "asks": [["100010.0", "5.0"], ["100020.0", "15.0"]]
        }"#;
        let mut m = DepthMsg::default();
        // The brief's snapshot sample has no lastUpdateId; it must be rejected
        // rather than silently treated as id 0.
        assert_eq!(
            p().parse(snap, &mut m),
            Err(ParseError::Missing("U/u or lastUpdateId"))
        );

        let upd = br#"{"e": "depthUpdate", "s": "BTCUSDT", "U": 1, "u": 2,
            "b": [["100000.0", "5.2"]], "a": [["100010.0", "0"]]}"#;
        assert_eq!(p().parse(upd, &mut m), Ok(MsgKind::DepthUpdate));
        assert_eq!(
            m.bids,
            vec![Level {
                price: 1_000_000,
                qty: 520
            }]
        );
        assert_eq!(
            m.asks,
            vec![Level {
                price: 1_000_100,
                qty: 0
            }]
        );
    }

    #[test]
    fn real_binance_shapes() {
        let parser = Parser::new(Scale::BTCUSDT);
        let mut m = DepthMsg::default();
        let ev = br#"{"e":"depthUpdate","E":1733212800123,"s":"BTCUSDT","U":157,"u":160,"b":[["96000.01000000","0.50000000"],["95999.99000000","0.00000000"]],"a":[["96000.02000000","1.23400000"]]}"#;
        assert_eq!(parser.parse(ev, &mut m), Ok(MsgKind::DepthUpdate));
        assert_eq!(
            (m.event_time, m.first_update_id, m.last_update_id),
            (1733212800123, 157, 160)
        );
        assert_eq!(
            m.bids[0],
            Level {
                price: 9_600_001,
                qty: 50_000
            }
        );
        assert_eq!(m.bids[1].qty, 0);

        let snap = br#"{"lastUpdateId":1027024,"bids":[["4.00000000","431.00000000"]],"asks":[["4.00000200","12.00000000"]]}"#;
        let parser8 = Parser::new(Scale::WIRE);
        assert_eq!(parser8.parse(snap, &mut m), Ok(MsgKind::Snapshot));
        assert_eq!((m.first_update_id, m.last_update_id), (1027024, 1027024));
        assert_eq!(m.asks[0].price, 400_000_200);

        let combined = br#"{"stream":"btcusdt@depth20@100ms","data":{"lastUpdateId":5,"bids":[],"asks":[["96000.02000000","1.00000000"]]}}"#;
        assert_eq!(parser.parse(combined, &mut m), Ok(MsgKind::Snapshot));
        assert!(m.bids.is_empty());
        assert_eq!(m.asks.len(), 1);

        let combined_diff = br#"{"stream":"btcusdt@depth@100ms","data":{"e":"depthUpdate","E":1,"s":"BTCUSDT","U":7,"u":9,"b":[],"a":[]}}"#;
        assert_eq!(
            parser.parse(combined_diff, &mut m),
            Ok(MsgKind::DepthUpdate)
        );
        assert_eq!((m.first_update_id, m.last_update_id), (7, 9));
    }

    #[test]
    fn field_order_and_unknown_fields() {
        let ev = br#"{"a":[["1.0","1"]],"extra":{"x":[1,"]}",{}]},"u":9,"flag":true,"b":[],"U":8,"e":"depthUpdate","n":null}"#;
        let mut m = DepthMsg::default();
        assert_eq!(p().parse(ev, &mut m), Ok(MsgKind::DepthUpdate));
        assert_eq!((m.first_update_id, m.last_update_id), (8, 9));
        assert_eq!(m.asks.len(), 1);
    }

    #[test]
    fn other_events_and_errors() {
        let mut m = DepthMsg::default();
        assert_eq!(
            p().parse(br#"{"e":"serverShutdown","E":1}"#, &mut m),
            Ok(MsgKind::Other)
        );
        assert!(p()
            .parse(
                br#"{"e":"depthUpdate","U":1,"u":2,"b":[["1.0","1"]"#,
                &mut m
            )
            .is_err());
        assert!(matches!(
            p().parse(br#"{"U":1,"u":2,"b":[["1.05","1"]],"a":[]}"#, &mut m),
            Err(ParseError::Decimal {
                err: DecimalError::TooPrecise,
                ..
            })
        ));
        assert_eq!(
            p().parse(br#"{"e":"depthUpdate","U":1,"b":[],"a":[]}"#, &mut m),
            Err(ParseError::Missing("U/u"))
        );
        assert!(p().parse(b"", &mut m).is_err());
        assert!(p().parse(b"{\"U\":-1}", &mut m).is_err());
    }

    #[test]
    fn number_string_scanner_edges() {
        // Closing quote at every offset relative to the 8-byte SWAR window, with
        // and without trailing bytes after the array.
        let parser = Parser::new(Scale::new(0, 0));
        let mut m = DepthMsg::default();
        for len in 1..=20 {
            let num: String = (0..len).map(|i| char::from(b'1' + (i % 9) as u8)).collect();
            for tail in ["", " ", "     \n\t  "] {
                let j = format!("{{\"U\":1,\"u\":1,\"b\":[[\"{num}\",\"{num}\"]],\"a\":[]}}{tail}");
                parser.parse(j.as_bytes(), &mut m).unwrap();
                assert_eq!(m.bids[0].price.to_string(), num, "len {len}");
            }
        }
        // Unterminated string at the very end must be an error, not a panic.
        for cut in 1..12 {
            let j = br#"{"U":1,"u":1,"b":[["12345678901"#;
            assert!(parser.parse(&j[..j.len() - cut + 1], &mut m).is_err());
        }
    }

    #[test]
    fn json_roundtrip() {
        let msg = DepthMsg {
            kind: MsgKind::DepthUpdate,
            event_time: 99,
            first_update_id: 10,
            last_update_id: 12,
            bids: vec![
                Level {
                    price: 123_456,
                    qty: 7,
                },
                Level { price: 1, qty: 0 },
            ],
            asks: vec![Level {
                price: 999_999,
                qty: 123,
            }],
        };
        let scale = Scale::new(2, 5);
        let s = to_json(&msg, scale, "BTCUSDT");
        let mut back = DepthMsg::default();
        Parser::new(scale).parse(s.as_bytes(), &mut back).unwrap();
        assert_eq!(back, msg);
        let snap = DepthMsg {
            kind: MsgKind::Snapshot,
            event_time: 0,
            first_update_id: 5,
            ..msg.clone()
        };
        let snap = DepthMsg {
            last_update_id: 5,
            ..snap
        };
        let s = to_json(&snap, scale, "X");
        Parser::new(scale).parse(s.as_bytes(), &mut back).unwrap();
        assert_eq!(back, snap);
    }
}
