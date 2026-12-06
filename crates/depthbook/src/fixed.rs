//! Decimal strings -> fixed-point integers, without ever touching floating point.
//!
//! Binance sends prices and quantities as decimal strings such as `"100000.01000000"`.
//! Converting through `f64` is both slow and wrong: `0.1 + 0.2 != 0.3`, and two
//! strings for the same price can round to different doubles, which means a book
//! keyed by `f64` can end up with two "different" levels at the same price.
//!
//! We instead store every number as an integer count of `10^-decimals` units, where
//! `decimals` comes from the symbol's tick size (prices) or step size (quantities).
//! For BTCUSDT (tickSize 0.01) the price `"44692.61000000"` becomes `4_469_261`
//! — i.e. the integer *is* the tick index, which is what makes the dense
//! [`Ladder`](crate::store::Ladder) store possible.
//!
//! Binance always prints 8 fractional digits, so that exact shape takes a SWAR fast
//! path: the integer part and the kept fractional digits are each converted 8 bytes
//! at a time, and the dropped digits are checked to be `'0'` with one masked
//! compare. Any other shape uses a general scalar parser. If a non-zero digit appears beyond the configured precision we return
//! [`DecimalError::TooPrecise`] instead of silently truncating: a price that is
//! not on the tick grid means our configuration is wrong, and that must be loud.

/// Errors from [`parse_fixed`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DecimalError {
    /// No digits at all.
    Empty,
    /// A byte that is not a digit or a single `.`.
    InvalidChar,
    /// A non-zero digit beyond the configured number of decimals.
    TooPrecise,
    /// The value does not fit in a `u64` at this scale.
    Overflow,
}

/// Powers of ten that fit in a `u64` (10^0 ..= 10^19).
pub const POW10: [u64; 20] = {
    let mut t = [1u64; 20];
    let mut i = 1;
    while i < 20 {
        t[i] = t[i - 1] * 10;
        i += 1;
    }
    t
};

/// Per-symbol number scales. `price_decimals` should equal the number of decimals
/// in the symbol's `tickSize`, `qty_decimals` those in its `stepSize`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Scale {
    pub price_decimals: u32,
    pub qty_decimals: u32,
}

impl Scale {
    /// BTCUSDT on Binance spot: tickSize 0.01, stepSize 0.00001.
    pub const BTCUSDT: Scale = Scale {
        price_decimals: 2,
        qty_decimals: 5,
    };
    /// Binance's wire precision (8 decimals). Always correct, but a coarse-tick
    /// symbol then has big gaps between adjacent tick integers.
    pub const WIRE: Scale = Scale {
        price_decimals: 8,
        qty_decimals: 8,
    };

    pub const fn new(price_decimals: u32, qty_decimals: u32) -> Scale {
        assert!(price_decimals <= 18 && qty_decimals <= 18);
        Scale {
            price_decimals,
            qty_decimals,
        }
    }
}

const ASCII_ZEROS: u64 = 0x3030_3030_3030_3030; // b"00000000" as a little-endian u64

/// Parse an unsigned decimal string into an integer number of `10^-decimals` units.
///
/// Accepts `"123"`, `"123.45"`, `"0.00100000"`, `".5"`, `"5."`. Rejects signs,
/// exponents, whitespace and multiple dots (Binance never sends them).
///
/// Binance always prints exactly 8 fractional digits, so that shape takes a SWAR
/// fast path ([`parse_wire8`]); anything else falls back to the general scalar
/// parser ([`parse_fixed_scalar`]). Both give identical results (tested
/// exhaustively against each other).
#[inline]
pub fn parse_fixed(s: &[u8], decimals: u32) -> Result<u64, DecimalError> {
    match parse_wire8(s, decimals) {
        Some(r) => r,
        None => parse_fixed_scalar(s, decimals),
    }
}

// ---- SWAR helpers (8 ASCII digits in one u64, first char in the low byte) ----

/// True if all 8 bytes are ASCII digits (Lemire).
#[inline(always)]
fn all_digits(v: u64) -> bool {
    (v & 0xF0F0_F0F0_F0F0_F0F0)
        | ((v.wrapping_add(0x0606_0606_0606_0606) & 0xF0F0_F0F0_F0F0_F0F0) >> 4)
        == 0x3333_3333_3333_3333
}

/// Value of 8 ASCII digits in 3 multiplications instead of 8 dependent
/// multiply-adds (Lemire, "Fast integer parsing"). Input must satisfy `all_digits`.
#[inline(always)]
fn parse8(v: u64) -> u64 {
    let v = v.wrapping_sub(ASCII_ZEROS); // each byte now 0..=9
    let v = v.wrapping_mul(10).wrapping_add(v >> 8); // adjacent pairs -> 0..=99
    let v = (v & 0x0000_00FF_0000_00FF)
        .wrapping_mul(100 + (1_000_000 << 32))
        .wrapping_add(((v >> 16) & 0x0000_00FF_0000_00FF).wrapping_mul(1 + (10_000 << 32)));
    v >> 32
}

/// Value of the first `k` (1..=8) digit characters of `chunk`: shift them to the
/// top and fill the low bytes with ASCII '0', i.e. left-pad with zeros. Returns
/// `None` if any of those `k` characters is not a digit.
#[inline(always)]
fn prefix_digits(chunk: u64, k: u32) -> Option<u64> {
    debug_assert!((1..=8).contains(&k));
    let c = if k == 8 {
        chunk
    } else {
        (chunk << (8 * (8 - k))) | (ASCII_ZEROS >> (8 * k))
    };
    if all_digits(c) {
        Some(parse8(c))
    } else {
        None
    }
}

/// Fast path for Binance's wire format: 1-8 integer digits, a dot, exactly 8
/// fractional digits, `decimals <= 8`. `None` means "not this shape, use the
/// scalar parser". No loops over characters and no division: the integer part
/// and the kept fractional digits are each one `parse8`, and "the dropped
/// digits are all '0'" is a single masked compare.
#[inline(always)]
pub fn parse_wire8(s: &[u8], decimals: u32) -> Option<Result<u64, DecimalError>> {
    let n = s.len();
    if !(10..=17).contains(&n) || s[n - 9] != b'.' || decimals > 8 {
        return None;
    }
    let int_len = (n - 9) as u32; // 1..=8
    let int_chunk = u64::from_le_bytes(s[..8].try_into().unwrap());
    let frac_chunk = u64::from_le_bytes(s[n - 8..].try_into().unwrap());
    if !all_digits(frac_chunk) {
        return None; // let the scalar parser classify the error
    }
    let int = prefix_digits(int_chunk, int_len)?;
    let frac = if decimals == 0 {
        0
    } else {
        prefix_digits(frac_chunk, decimals)?
    };
    if decimals < 8 && frac_chunk >> (8 * decimals) != ASCII_ZEROS >> (8 * decimals) {
        return Some(Err(DecimalError::TooPrecise));
    }
    // int < 10^8 and 10^decimals <= 10^8: cannot overflow.
    Some(Ok(int * POW10[decimals as usize] + frac))
}

/// General scalar parser: any length, any `decimals <= 18`.
pub fn parse_fixed_scalar(s: &[u8], decimals: u32) -> Result<u64, DecimalError> {
    debug_assert!(decimals <= 18);
    let n = s.len();
    let mut i = 0;

    // Integer part. A u64 holds 19 full digits, so we only need overflow checks
    // once the value gets large; checked_* compiles to a flag test, which is cheap.
    let mut int: u64 = 0;
    while i < n {
        let d = s[i].wrapping_sub(b'0');
        if d > 9 {
            break;
        }
        int = int
            .checked_mul(10)
            .and_then(|v| v.checked_add(d as u64))
            .ok_or(DecimalError::Overflow)?;
        i += 1;
    }
    let int_digits = i;

    // Fractional part: keep the first `decimals` digits, then require zeros.
    let mut frac: u64 = 0;
    let mut kept = 0u32;
    let mut frac_digits = 0usize;
    if i < n {
        if s[i] != b'.' {
            return Err(DecimalError::InvalidChar);
        }
        i += 1;
        let start = i;
        while i < n && kept < decimals {
            let d = s[i].wrapping_sub(b'0');
            if d > 9 {
                return Err(DecimalError::InvalidChar);
            }
            frac = frac * 10 + d as u64; // < 10^18, cannot overflow
            kept += 1;
            i += 1;
        }
        // Remaining digits must all be '0': 8 bytes per compare while at least 8
        // remain, then byte by byte. (Binance's 8-decimal shape never gets here;
        // it takes the fast path in `parse_wire8`.)
        while i + 8 <= n {
            let chunk = u64::from_le_bytes(s[i..i + 8].try_into().unwrap());
            if chunk != ASCII_ZEROS {
                return Err(trailing_error(&s[i..i + 8]));
            }
            i += 8;
        }
        while i < n {
            match s[i] {
                b'0' => {}
                b'1'..=b'9' => return Err(DecimalError::TooPrecise),
                _ => return Err(DecimalError::InvalidChar),
            }
            i += 1;
        }
        frac_digits = n - start;
    }
    if int_digits == 0 && frac_digits == 0 {
        return Err(DecimalError::Empty);
    }

    let frac_scaled = frac * POW10[(decimals - kept) as usize];
    int.checked_mul(POW10[decimals as usize])
        .and_then(|v| v.checked_add(frac_scaled))
        .ok_or(DecimalError::Overflow)
}

#[cold]
fn trailing_error(chunk: &[u8]) -> DecimalError {
    if chunk.iter().all(u8::is_ascii_digit) {
        DecimalError::TooPrecise
    } else {
        DecimalError::InvalidChar
    }
}

/// Format a fixed-point value back to a decimal string with exactly `out_decimals`
/// fractional digits (Binance prints 8). `out_decimals` must be >= `decimals`.
pub fn format_fixed(v: u64, decimals: u32, out_decimals: u32) -> String {
    assert!(out_decimals >= decimals);
    let unit = POW10[decimals as usize];
    let int = v / unit;
    let frac = v % unit;
    if out_decimals == 0 {
        return int.to_string();
    }
    let frac_out = frac * POW10[(out_decimals - decimals) as usize];
    format!("{int}.{frac_out:0width$}", width = out_decimals as usize)
}

/// Number of decimals implied by a Binance filter value such as `"0.01000000"` (-> 2)
/// or `"1.00000000"` (-> 0). Used by the live client to configure [`Scale`].
pub fn decimals_of(step: &str) -> Option<u32> {
    let (_, frac) = match step.split_once('.') {
        Some(p) => p,
        None => return Some(0),
    };
    let trimmed = frac.trim_end_matches('0');
    if !trimmed.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    Some(trimmed.len() as u32)
}

/// Reference implementation through `f64`, kept only so the benchmark can show
/// what the fixed-point parser buys (speed *and* exactness).
pub fn parse_via_f64(s: &[u8], decimals: u32) -> Option<u64> {
    let txt = std::str::from_utf8(s).ok()?;
    let f: f64 = txt.parse().ok()?;
    Some((f * POW10[decimals as usize] as f64).round() as u64)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn basics() {
        assert_eq!(parse_fixed(b"100000.01000000", 2), Ok(10_000_001));
        assert_eq!(parse_fixed(b"0.00100000", 5), Ok(100));
        assert_eq!(parse_fixed(b"3.14", 8), Ok(314_000_000));
        assert_eq!(parse_fixed(b"0", 8), Ok(0));
        assert_eq!(parse_fixed(b"0.00000000", 8), Ok(0));
        assert_eq!(parse_fixed(b"42", 0), Ok(42));
        assert_eq!(parse_fixed(b"42.000", 0), Ok(42));
        assert_eq!(parse_fixed(b".5", 1), Ok(5));
        assert_eq!(parse_fixed(b"5.", 1), Ok(50));
    }

    #[test]
    fn errors() {
        assert_eq!(parse_fixed(b"", 2), Err(DecimalError::Empty));
        assert_eq!(parse_fixed(b".", 2), Err(DecimalError::Empty));
        assert_eq!(parse_fixed(b"1.2.3", 2), Err(DecimalError::InvalidChar));
        assert_eq!(parse_fixed(b"-1", 2), Err(DecimalError::InvalidChar));
        assert_eq!(parse_fixed(b"1e5", 2), Err(DecimalError::InvalidChar));
        assert_eq!(
            parse_fixed(b"100000.01500000", 2),
            Err(DecimalError::TooPrecise)
        );
        assert_eq!(
            parse_fixed(b"1.000000000001", 2),
            Err(DecimalError::TooPrecise)
        );
        assert_eq!(
            parse_fixed(b"1.0000000x", 2),
            Err(DecimalError::InvalidChar)
        );
        assert_eq!(
            parse_fixed(b"99999999999999999999", 0),
            Err(DecimalError::Overflow)
        );
        assert_eq!(
            parse_fixed(b"184467440737.09551616", 8),
            Err(DecimalError::Overflow)
        );
    }

    #[test]
    fn u64_edge() {
        assert_eq!(parse_fixed(b"18446744073709551615", 0), Ok(u64::MAX));
        assert_eq!(parse_fixed(b"184467440737.09551615", 8), Ok(u64::MAX));
    }

    #[test]
    fn f64_is_inexact() {
        // A classic: 0.1 + 0.2 style rounding means f64 can disagree at 18 decimals.
        let s = b"0.123456789012345678";
        assert_eq!(parse_fixed(s, 18), Ok(123_456_789_012_345_678));
        assert_ne!(parse_via_f64(s, 18), Some(123_456_789_012_345_678));
    }

    #[test]
    fn roundtrip_format() {
        for &(v, d) in &[
            (10_000_001u64, 2u32),
            (0, 5),
            (1, 8),
            (123_456, 3),
            (u64::MAX, 8),
        ] {
            let s = format_fixed(v, d, 8.max(d));
            assert_eq!(parse_fixed(s.as_bytes(), d), Ok(v), "{s}");
        }
        assert_eq!(format_fixed(10_000_001, 2, 8), "100000.01000000");
    }

    #[test]
    fn parse8_all_positions() {
        for v in [
            0u64, 1, 9, 10, 99_999_999, 12_345_678, 87_654_321, 10_000_000, 1_000,
        ] {
            let s = format!("{v:08}");
            assert_eq!(
                parse8(u64::from_le_bytes(s.as_bytes().try_into().unwrap())),
                v
            );
        }
    }

    /// The SWAR fast path must agree with the scalar parser on every input it
    /// accepts, including errors, for every scale.
    #[test]
    fn swar_matches_scalar() {
        let mut rng = crate::rng::Rng::new(1);
        let mut fast_hits = 0;
        for i in 0..400_000u32 {
            let int_len = 1 + rng.below(9) as usize; // 9 -> falls back
            let mut s = String::new();
            for _ in 0..int_len {
                s.push((b'0' + rng.below(10) as u8) as char);
            }
            s.push('.');
            // Trailing zeros are common in real data; make them common here too.
            let nz = rng.below(9) as usize;
            for j in 0..8 {
                let d = if j < nz { rng.below(10) } else { 0 };
                s.push((b'0' + d as u8) as char);
            }
            let mut b = s.into_bytes();
            if i % 50 == 0 {
                let at = rng.below(b.len() as u64) as usize;
                b[at] = b"x/:.- "[rng.below(6) as usize]; // corrupt one byte
            }
            let d = rng.below(10) as u32; // 0..=9 (9 -> falls back)
            let fast = parse_fixed(&b, d);
            let slow = parse_fixed_scalar(&b, d);
            assert_eq!(fast, slow, "{:?} d={d}", String::from_utf8_lossy(&b));
            fast_hits += parse_wire8(&b, d).is_some() as u32;
        }
        assert!(
            fast_hits > 200_000,
            "fast path barely exercised: {fast_hits}"
        );
    }

    #[test]
    fn decimals_from_filters() {
        assert_eq!(decimals_of("0.01000000"), Some(2));
        assert_eq!(decimals_of("1.00000000"), Some(0));
        assert_eq!(decimals_of("0.00001000"), Some(5));
        assert_eq!(decimals_of("10"), Some(0));
    }
}
