//! Zero-dependency wire format and date/time/numeric formatting helpers for providers.

use std::fmt::Write as _;

use crate::{DbError, ErrorKind};

const MICROS_PER_DAY: i64 = 86_400_000_000;

/// Minimum proleptic Gregorian date (`0001-01-01`) as days since `1970-01-01`.
pub const MIN_UNIX_DAYS: i32 = -719_162;

/// Maximum proleptic Gregorian date (`9999-12-31`) as days since `1970-01-01`.
pub const MAX_UNIX_DAYS: i32 = 2_932_896;

/// Minimum timestamp (`0001-01-01T00:00:00.000000`) as microseconds since Unix epoch.
pub const MIN_UNIX_MICROS: i64 = (MIN_UNIX_DAYS as i64) * MICROS_PER_DAY;

/// Maximum timestamp (`9999-12-31T23:59:59.999999`) as microseconds since Unix epoch.
pub const MAX_UNIX_MICROS: i64 = (MAX_UNIX_DAYS as i64) * MICROS_PER_DAY + (MICROS_PER_DAY - 1);

/// Returns `true` when `unix_days` falls within Gregorian `0001-01-01..=9999-12-31`.
#[must_use]
pub const fn is_valid_unix_days(unix_days: i32) -> bool {
    unix_days >= MIN_UNIX_DAYS && unix_days <= MAX_UNIX_DAYS
}

/// Returns `true` when `micros` falls within Gregorian years `1..=9999`.
#[must_use]
pub const fn is_valid_unix_micros(micros: i64) -> bool {
    micros >= MIN_UNIX_MICROS && micros <= MAX_UNIX_MICROS
}

/// Days between `1970-01-01` and PostgreSQL's `2000-01-01` epoch.
pub const PG_EPOCH_UNIX_DAYS: i64 = 10_957;

/// Days between `0001-01-01` and `1970-01-01` in the proleptic Gregorian calendar.
pub const CE_EPOCH_UNIX_DAYS: i64 = 719_162;

/// Days between `1900-01-01` and `1970-01-01`.
pub const WIN_1900_TO_UNIX_DAYS: i64 = 25_567;

/// Converts days since the Unix epoch (`1970-01-01`) into proleptic Gregorian
/// `(year, month, day)`.
#[must_use]
pub const fn civil_from_unix_days(days_since_unix_epoch: i64) -> Option<(i64, u32, u32)> {
    // Howard Hinnant's civil_from_days algorithm.
    let Some(z) = days_since_unix_epoch.checked_add(719_468) else {
        return None;
    };
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + if m <= 2 { 1 } else { 0 };
    if m < 1 || m > 12 || d < 1 || d > 31 {
        return None;
    }
    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
    Some((year, m as u32, d as u32))
}

/// Formats a proleptic Gregorian date as `YYYY-MM-DD`.
#[must_use]
pub fn format_iso_date(year: i64, month: u32, day: u32) -> String {
    format!("{year:04}-{month:02}-{day:02}")
}

/// Formats time components with optional microseconds (`HH:MM:SS` or `HH:MM:SS.uuuuuu`).
#[must_use]
pub fn format_iso_time(hour: u32, minute: u32, second: u32, micros: u32) -> String {
    let mut out = format!("{hour:02}:{minute:02}:{second:02}");
    if micros != 0 {
        let _ = write!(out, ".{micros:06}");
    }
    out
}

/// Formats microseconds since the PostgreSQL epoch (`2000-01-01 00:00:00`) as ISO-8601.
///
/// # Errors
/// Returns [`ErrorKind::Decode`] if the date cannot be represented.
pub fn format_pg_timestamp(pg_micros: i64, with_tz: bool) -> Result<String, DbError> {
    let pg_days = pg_micros.div_euclid(MICROS_PER_DAY);
    let rem_micros = pg_micros.rem_euclid(MICROS_PER_DAY);
    let unix_days = pg_days
        .checked_add(PG_EPOCH_UNIX_DAYS)
        .ok_or_else(|| DbError::new(ErrorKind::Decode))?;
    let (year, month, day) =
        civil_from_unix_days(unix_days).ok_or_else(|| DbError::new(ErrorKind::Decode))?;
    let total_secs = rem_micros / 1_000_000;
    let micros = rem_micros % 1_000_000;
    let hour = total_secs / 3_600;
    let minute = (total_secs % 3_600) / 60;
    let second = total_secs % 60;
    let mut out = format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}");
    if micros != 0 {
        let _ = write!(out, ".{micros:06}");
    }
    if with_tz {
        out.push('Z');
    }
    Ok(out)
}

/// Formats 16 raw UUID bytes as a lowercase hyphenated UUID string.
#[must_use]
pub fn format_uuid_bytes(bytes: &[u8; 16]) -> String {
    let mut out = String::with_capacity(36);
    for (idx, byte) in bytes.iter().enumerate() {
        if matches!(idx, 4 | 6 | 8 | 10) {
            out.push('-');
        }
        let _ = write!(out, "{byte:02x}");
    }
    out
}

/// Maximum formatted character length accepted by [`decode_pg_numeric_binary`].
pub const MAX_NUMERIC_CHARS: usize = 131_072;

/// Decodes a PostgreSQL binary `NUMERIC` payload into its decimal string representation.
///
/// # Errors
/// Returns [`ErrorKind::Decode`] on malformed header, invalid digit, or mismatched length, or
/// [`ErrorKind::Overflow`] if the expanded decimal string exceeds [`MAX_NUMERIC_CHARS`].
pub fn decode_pg_numeric_binary(bytes: &[u8]) -> Result<String, DbError> {
    decode_pg_numeric_binary_bounded(bytes, MAX_NUMERIC_CHARS)
}

/// Decodes a PostgreSQL binary `NUMERIC` payload while bounding output length to `max_chars`.
///
/// # Errors
/// Returns [`ErrorKind::Decode`] on malformed header, invalid digit, or mismatched length, or
/// [`ErrorKind::Overflow`] if the formatted output exceeds `max_chars`.
pub fn decode_pg_numeric_binary_bounded(bytes: &[u8], max_chars: usize) -> Result<String, DbError> {
    if bytes.len() < 8 {
        return Err(DbError::new(ErrorKind::Decode));
    }
    let ndigits = usize::from(u16::from_be_bytes([bytes[0], bytes[1]]));
    let weight = i32::from(i16::from_be_bytes([bytes[2], bytes[3]]));
    let sign = u16::from_be_bytes([bytes[4], bytes[5]]);
    let dscale = usize::from(
        u16::try_from(i16::from_be_bytes([bytes[6], bytes[7]]))
            .map_err(|_| DbError::new(ErrorKind::Decode))?,
    );
    let expected_len = 8usize
        .checked_add(ndigits.saturating_mul(2))
        .ok_or_else(|| DbError::new(ErrorKind::Decode))?;
    if bytes.len() != expected_len {
        return Err(DbError::new(ErrorKind::Decode));
    }
    match sign {
        0xC000 => {
            if 3 > max_chars {
                return Err(DbError::new(ErrorKind::Overflow));
            }
            return Ok("NaN".to_owned());
        }
        0xD000 => {
            if 8 > max_chars {
                return Err(DbError::new(ErrorKind::Overflow));
            }
            return Ok("Infinity".to_owned());
        }
        0xF000 => {
            if 9 > max_chars {
                return Err(DbError::new(ErrorKind::Overflow));
            }
            return Ok("-Infinity".to_owned());
        }
        0x0000 | 0x4000 => {}
        _ => return Err(DbError::new(ErrorKind::Decode)),
    }

    let negative = sign == 0x4000;
    let int_chars = if ndigits == 0 || weight < 0 {
        1usize
    } else {
        let width = numeric_group_width(u16::from_be_bytes([bytes[8], bytes[9]]))?;
        usize::try_from(weight)
            .map_err(|_| DbError::new(ErrorKind::Decode))?
            .checked_mul(4)
            .and_then(|rest| rest.checked_add(width))
            .ok_or_else(|| DbError::new(ErrorKind::Overflow))?
    };
    let frac_chars = if dscale > 0 {
        dscale
            .checked_add(1)
            .ok_or_else(|| DbError::new(ErrorKind::Overflow))?
    } else {
        0
    };
    let estimated_max = usize::from(negative && ndigits > 0)
        .checked_add(int_chars)
        .and_then(|n| n.checked_add(frac_chars))
        .ok_or_else(|| DbError::new(ErrorKind::Overflow))?;
    if estimated_max > max_chars {
        return Err(DbError::new(ErrorKind::Overflow));
    }

    let mut digits = Vec::with_capacity(ndigits);
    let (chunks, _) = bytes[8..].as_chunks::<2>();
    for &[hi, lo] in chunks {
        let digit = i16::from_be_bytes([hi, lo]);
        if !(0..10_000).contains(&digit) {
            return Err(DbError::new(ErrorKind::Decode));
        }
        digits.push(digit);
    }

    let mut out = String::with_capacity(estimated_max.min(256));
    if negative && !digits.is_empty() {
        out.push('-');
    }

    if digits.is_empty() || weight < 0 {
        out.push('0');
    } else {
        let int_groups = usize::try_from(weight)
            .map_err(|_| DbError::new(ErrorKind::Decode))?
            .saturating_add(1);
        for idx in 0..int_groups {
            let group = digits.get(idx).copied().unwrap_or(0);
            if idx == 0 {
                let _ = write!(out, "{group}");
            } else {
                let _ = write!(out, "{group:04}");
            }
        }
    }

    if dscale > 0 {
        write_pg_numeric_fraction(&mut out, &digits, weight, dscale)?;
    }

    if out.len() > max_chars {
        return Err(DbError::new(ErrorKind::Overflow));
    }
    Ok(out)
}

fn numeric_group_width(group: u16) -> Result<usize, DbError> {
    match group {
        0..=9 => Ok(1),
        10..=99 => Ok(2),
        100..=999 => Ok(3),
        1000..=9999 => Ok(4),
        _ => Err(DbError::new(ErrorKind::Decode)),
    }
}

fn write_pg_numeric_fraction(
    out: &mut String,
    digits: &[i16],
    weight: i32,
    dscale: usize,
) -> Result<(), DbError> {
    out.push('.');
    let frac_start = out.len();
    if weight < -1 {
        let zero_groups =
            usize::try_from((-weight) - 1).map_err(|_| DbError::new(ErrorKind::Decode))?;
        for _ in 0..zero_groups {
            if out.len() - frac_start >= dscale {
                break;
            }
            out.push_str("0000");
        }
    }
    let start_idx = if weight < 0 {
        0usize
    } else {
        usize::try_from(weight + 1).map_err(|_| DbError::new(ErrorKind::Decode))?
    };
    for &group in digits.get(start_idx..).unwrap_or(&[]) {
        if out.len() - frac_start >= dscale {
            break;
        }
        let _ = write!(out, "{group:04}");
    }
    while out.len() - frac_start < dscale {
        out.push('0');
    }
    out.truncate(frac_start + dscale);
    Ok(())
}

/// Converts a Gregorian `(year, month, day)` date into days since Unix epoch (`1970-01-01`).
///
/// Accepts 4-digit Gregorian years `1..=9999`, valid months `1..=12`, and valid days for the
/// month/year (including leap-year February 29). Returns `None` for invalid calendar dates.
#[must_use]
pub fn unix_days_from_civil(year: i32, month: u8, day: u8) -> Option<i32> {
    if !(1..=9999).contains(&year) || !(1..=12).contains(&month) || day == 0 {
        return None;
    }
    let max_day = days_in_month(year, month);
    if day > max_day {
        return None;
    }
    let mut y = i64::from(year);
    if month <= 2 {
        y -= 1;
    }
    let era = y.div_euclid(400);
    let yoe = y.rem_euclid(400);
    let m = i64::from(month);
    let d = i64::from(day);
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let unix_days = era * 146_097 + doe - 719_468;
    i32::try_from(unix_days).ok()
}

const fn is_leap_year(year: i32) -> bool {
    (year % 4 == 0 && year % 100 != 0) || year % 400 == 0
}

const fn days_in_month(year: i32, month: u8) -> u8 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if is_leap_year(year) => 29,
        2 => 28,
        _ => 0,
    }
}

/// Parses a canonical ISO-8601 date string (`YYYY-MM-DD`) into days since `1970-01-01`.
#[must_use]
pub fn parse_iso_date(input: &str) -> Option<i32> {
    let b = input.as_bytes();
    if b.len() != 10 || b[4] != b'-' || b[7] != b'-' {
        return None;
    }
    let year = parse_ascii_digits::<i32>(&b[0..4])?;
    let month = parse_ascii_digits::<u8>(&b[5..7])?;
    let day = parse_ascii_digits::<u8>(&b[8..10])?;
    unix_days_from_civil(year, month, day)
}

/// Formats days since Unix epoch (`1970-01-01`) as `YYYY-MM-DD` for years `1..=9999`.
#[must_use]
pub fn format_unix_date(unix_days: i32) -> Option<String> {
    let (year, month, day) = civil_from_unix_days(i64::from(unix_days))?;
    if !(1..=9999).contains(&year) {
        return None;
    }
    Some(format_iso_date(year, month, day))
}

/// Formats microseconds since Unix epoch (`1970-01-01T00:00:00Z`) as `YYYY-MM-DDTHH:MM:SS[.ffffff]`.
#[must_use]
pub fn format_unix_timestamp(micros: i64) -> Option<String> {
    let unix_days = micros.div_euclid(MICROS_PER_DAY);
    let rem_micros = micros.rem_euclid(MICROS_PER_DAY);
    let (year, month, day) = civil_from_unix_days(unix_days)?;
    if !(1..=9999).contains(&year) {
        return None;
    }
    let total_secs = rem_micros / 1_000_000;
    let subsec = rem_micros % 1_000_000;
    let hour = total_secs / 3_600;
    let minute = (total_secs % 3_600) / 60;
    let second = total_secs % 60;
    let mut out = format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}");
    if subsec != 0 {
        let _ = write!(out, ".{subsec:06}");
    }
    Some(out)
}

/// Formats UTC microseconds since Unix epoch (`1970-01-01T00:00:00Z`) with trailing `Z`.
#[must_use]
pub fn format_unix_timestamptz(micros: i64) -> Option<String> {
    let mut s = format_unix_timestamp(micros)?;
    s.push('Z');
    Some(s)
}

/// Parses an ISO-8601 timestamp (`YYYY-MM-DD[T ]HH:MM:SS[.ffffff]`) without timezone into Unix microseconds.
#[must_use]
pub fn parse_iso_timestamp(input: &str) -> Option<i64> {
    let (base_micros, rest) = parse_timestamp_prefix(input)?;
    if rest.is_empty() {
        Some(base_micros)
    } else {
        None
    }
}

/// Parses an ISO-8601 timestamp with UTC offset (`Z`, `+HH:MM`, `-HH:MM`, `+HHMM`, `-HHMM`, or `+HH`/`-HH`)
/// or naive ISO-8601 (interpreted as UTC when offset omitted) into UTC Unix microseconds.
#[must_use]
pub fn parse_iso_timestamptz(input: &str) -> Option<i64> {
    let (base_micros, rest) = parse_timestamp_prefix(input)?;
    if rest.is_empty() || rest == "Z" || rest == "z" {
        return Some(base_micros);
    }
    let b = rest.as_bytes();
    let sign: i64 = match *b.first()? {
        b'+' => 1,
        b'-' => -1,
        _ => return None,
    };
    let tz = &b[1..];
    let (hours, mins) = match tz.len() {
        2 => (parse_ascii_digits::<i64>(tz)?, 0),
        4 => (
            parse_ascii_digits::<i64>(&tz[0..2])?,
            parse_ascii_digits::<i64>(&tz[2..4])?,
        ),
        5 if tz[2] == b':' => (
            parse_ascii_digits::<i64>(&tz[0..2])?,
            parse_ascii_digits::<i64>(&tz[3..5])?,
        ),
        _ => return None,
    };
    if hours > 23 || mins > 59 {
        return None;
    }
    let offset_micros = sign * (hours * 3600 + mins * 60) * 1_000_000;
    let utc = base_micros.checked_sub(offset_micros)?;
    is_valid_unix_micros(utc).then_some(utc)
}

fn parse_timestamp_prefix(input: &str) -> Option<(i64, &str)> {
    let b = input.as_bytes();
    if b.len() < 19 || (b[10] != b'T' && b[10] != b't' && b[10] != b' ') {
        return None;
    }
    let days = parse_iso_date(&input[0..10])?;
    if b[13] != b':' || b[16] != b':' {
        return None;
    }
    let hour = parse_ascii_digits::<i64>(&b[11..13])?;
    let min = parse_ascii_digits::<i64>(&b[14..16])?;
    let sec = parse_ascii_digits::<i64>(&b[17..19])?;
    if !(0..=23).contains(&hour) || !(0..=59).contains(&min) || !(0..=59).contains(&sec) {
        return None;
    }

    let mut pos = 19usize;
    let mut subsec_micros = 0i64;
    if pos < b.len() && b[pos] == b'.' {
        pos += 1;
        let frac_start = pos;
        let mut digits = [b'0'; 6];
        let mut count = 0usize;
        while pos < b.len() && b[pos].is_ascii_digit() {
            if count < 6 {
                digits[count] = b[pos];
            }
            count += 1;
            pos += 1;
        }
        if pos == frac_start || count > 9 {
            return None;
        }
        subsec_micros = parse_ascii_digits::<i64>(&digits)?;
    }

    let total_secs = i64::from(days)
        .checked_mul(86_400)?
        .checked_add(hour * 3600 + min * 60 + sec)?;
    let micros = total_secs
        .checked_mul(1_000_000)?
        .checked_add(subsec_micros)?;
    Some((micros, &input[pos..]))
}

fn parse_ascii_digits<T>(bytes: &[u8]) -> Option<T>
where
    T: TryFrom<u64>,
{
    if bytes.is_empty() || !bytes.iter().all(u8::is_ascii_digit) {
        return None;
    }
    let mut acc = 0u64;
    for &b in bytes {
        acc = acc.checked_mul(10)?.checked_add(u64::from(b - b'0'))?;
    }
    T::try_from(acc).ok()
}

/// Parses a UUID string in hyphenated (`8-4-4-4-12`) or compact 32-hex-digit form into `[u8; 16]`.
#[must_use]
pub fn parse_uuid_str(input: &str) -> Option<[u8; 16]> {
    let b = input.as_bytes();
    let hex_buf: [u8; 32] = match b.len() {
        32 => {
            let mut arr = [0u8; 32];
            arr.copy_from_slice(b);
            arr
        }
        36 => {
            if b[8] != b'-' || b[13] != b'-' || b[18] != b'-' || b[23] != b'-' {
                return None;
            }
            let mut arr = [0u8; 32];
            arr[0..8].copy_from_slice(&b[0..8]);
            arr[8..12].copy_from_slice(&b[9..13]);
            arr[12..16].copy_from_slice(&b[14..18]);
            arr[16..20].copy_from_slice(&b[19..23]);
            arr[20..32].copy_from_slice(&b[24..36]);
            arr
        }
        _ => return None,
    };
    let mut out = [0u8; 16];
    let (chunks, _) = hex_buf.as_chunks::<2>();
    for (idx, chunk) in chunks.iter().enumerate() {
        let hi = hex_nibble(chunk[0])?;
        let lo = hex_nibble(chunk[1])?;
        out[idx] = (hi << 4) | lo;
    }
    Some(out)
}

const fn hex_nibble(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

/// Validates a canonical base-10 decimal literal (with optional sign, fractional dot, and exponent).
///
/// Rejects empty strings, whitespace, control characters, NaN/Infinity, and overly long strings
/// (> 1024 bytes).
#[must_use]
pub fn validate_decimal_str(input: &str) -> bool {
    let b = input.as_bytes();
    if b.is_empty() || b.len() > 1024 {
        return false;
    }
    let mut idx = 0usize;
    if matches!(b[idx], b'+' | b'-') {
        idx += 1;
    }
    let int_start = idx;
    while idx < b.len() && b[idx].is_ascii_digit() {
        idx += 1;
    }
    let has_int = idx > int_start;
    let mut has_frac = false;
    if idx < b.len() && b[idx] == b'.' {
        idx += 1;
        let frac_start = idx;
        while idx < b.len() && b[idx].is_ascii_digit() {
            idx += 1;
        }
        has_frac = idx > frac_start;
    }
    if !has_int && !has_frac {
        return false;
    }
    if idx < b.len() && matches!(b[idx], b'e' | b'E') {
        idx += 1;
        if idx < b.len() && matches!(b[idx], b'+' | b'-') {
            idx += 1;
        }
        let exp_start = idx;
        while idx < b.len() && b[idx].is_ascii_digit() {
            idx += 1;
        }
        if idx == exp_start {
            return false;
        }
    }
    idx == b.len()
}

/// Maximum payload byte length accepted by [`validate_json_str`] (64 MiB).
pub const MAX_JSON_VALIDATE_BYTES: usize = 64 * 1024 * 1024;

/// Maximum container nesting depth accepted by [`validate_json_str`].
pub const MAX_JSON_DEPTH: usize = 128;

#[derive(Clone, Copy)]
enum JsonContainer {
    Array,
    Object,
}

/// Validates strict RFC 8259 JSON syntax with bounded size (64 MiB), bounded nesting depth
/// (128 levels), iterative explicit-stack parsing, and no trailing junk.
#[must_use]
pub fn validate_json_str(input: &str) -> bool {
    if input.len() > MAX_JSON_VALIDATE_BYTES {
        return false;
    }
    let mut parser = JsonValidator {
        bytes: input.as_bytes(),
        pos: 0,
    };
    let mut stack: Vec<JsonContainer> = Vec::new();
    let mut expecting_value = true;

    loop {
        if expecting_value {
            if !parser.step_value(&mut stack, &mut expecting_value) {
                return false;
            }
        } else {
            parser.skip_ws();
            match stack.last().copied() {
                None => return parser.pos == parser.bytes.len(),
                Some(JsonContainer::Array) => match parser.peek() {
                    Some(b',') => {
                        parser.pos += 1;
                        expecting_value = true;
                    }
                    Some(b']') => {
                        parser.pos += 1;
                        stack.pop();
                    }
                    _ => return false,
                },
                Some(JsonContainer::Object) => match parser.peek() {
                    Some(b',') => {
                        parser.pos += 1;
                        parser.skip_ws();
                        if !parser.parse_object_key_colon() {
                            return false;
                        }
                        expecting_value = true;
                    }
                    Some(b'}') => {
                        parser.pos += 1;
                        stack.pop();
                    }
                    _ => return false,
                },
            }
        }
    }
}

struct JsonValidator<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl JsonValidator<'_> {
    fn skip_ws(&mut self) {
        while self.pos < self.bytes.len()
            && matches!(self.bytes[self.pos], b' ' | b'\t' | b'\r' | b'\n')
        {
            self.pos += 1;
        }
    }

    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }

    fn step_value(&mut self, stack: &mut Vec<JsonContainer>, expecting_value: &mut bool) -> bool {
        self.skip_ws();
        let Some(ch) = self.peek() else {
            return false;
        };
        match ch {
            b'[' => {
                self.pos += 1;
                if stack.len() >= MAX_JSON_DEPTH {
                    return false;
                }
                self.skip_ws();
                if self.peek() == Some(b']') {
                    self.pos += 1;
                    *expecting_value = false;
                } else {
                    stack.push(JsonContainer::Array);
                }
                true
            }
            b'{' => {
                self.pos += 1;
                if stack.len() >= MAX_JSON_DEPTH {
                    return false;
                }
                self.skip_ws();
                if self.peek() == Some(b'}') {
                    self.pos += 1;
                    *expecting_value = false;
                } else {
                    if !self.parse_object_key_colon() {
                        return false;
                    }
                    stack.push(JsonContainer::Object);
                }
                true
            }
            b'n' => {
                *expecting_value = false;
                self.consume(b"null")
            }
            b't' => {
                *expecting_value = false;
                self.consume(b"true")
            }
            b'f' => {
                *expecting_value = false;
                self.consume(b"false")
            }
            b'"' => {
                *expecting_value = false;
                self.parse_string()
            }
            b'-' | b'0'..=b'9' => {
                *expecting_value = false;
                self.parse_number()
            }
            _ => false,
        }
    }

    fn parse_object_key_colon(&mut self) -> bool {
        if !self.parse_string() {
            return false;
        }
        self.skip_ws();
        if self.peek() != Some(b':') {
            return false;
        }
        self.pos += 1;
        true
    }

    fn consume(&mut self, lit: &[u8]) -> bool {
        if self.bytes[self.pos..].starts_with(lit) {
            self.pos += lit.len();
            true
        } else {
            false
        }
    }

    fn parse_string(&mut self) -> bool {
        if self.peek() != Some(b'"') {
            return false;
        }
        self.pos += 1;
        while self.pos < self.bytes.len() {
            let b = self.bytes[self.pos];
            if b == b'"' {
                self.pos += 1;
                return true;
            }
            if b < 0x20 {
                return false;
            }
            if b == b'\\' {
                self.pos += 1;
                let Some(esc) = self.peek() else {
                    return false;
                };
                match esc {
                    b'"' | b'\\' | b'/' | b'b' | b'f' | b'n' | b'r' | b't' => self.pos += 1,
                    b'u' => {
                        self.pos += 1;
                        if self.pos + 4 > self.bytes.len()
                            || !self.bytes[self.pos..self.pos + 4]
                                .iter()
                                .all(|c| hex_nibble(*c).is_some())
                        {
                            return false;
                        }
                        self.pos += 4;
                    }
                    _ => return false,
                }
            } else {
                self.pos += 1;
            }
        }
        false
    }

    fn parse_number(&mut self) -> bool {
        if self.peek() == Some(b'-') {
            self.pos += 1;
        }
        let Some(first) = self.peek() else {
            return false;
        };
        if first == b'0' {
            self.pos += 1;
        } else if first.is_ascii_digit() {
            while self.peek().is_some_and(|c| c.is_ascii_digit()) {
                self.pos += 1;
            }
        } else {
            return false;
        }
        if self.peek() == Some(b'.') {
            self.pos += 1;
            if !self.peek().is_some_and(|c| c.is_ascii_digit()) {
                return false;
            }
            while self.peek().is_some_and(|c| c.is_ascii_digit()) {
                self.pos += 1;
            }
        }
        if matches!(self.peek(), Some(b'e' | b'E')) {
            self.pos += 1;
            if matches!(self.peek(), Some(b'+' | b'-')) {
                self.pos += 1;
            }
            if !self.peek().is_some_and(|c| c.is_ascii_digit()) {
                return false;
            }
            while self.peek().is_some_and(|c| c.is_ascii_digit()) {
                self.pos += 1;
            }
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn civil_date_round_trips_epochs() {
        assert_eq!(civil_from_unix_days(0), Some((1970, 1, 1)));
        assert_eq!(civil_from_unix_days(PG_EPOCH_UNIX_DAYS), Some((2000, 1, 1)));
        assert_eq!(civil_from_unix_days(-CE_EPOCH_UNIX_DAYS), Some((1, 1, 1)));
    }

    #[test]
    fn numeric_binary_decodes_positive_negative_and_specials() {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&2u16.to_be_bytes());
        bytes.extend_from_slice(&0i16.to_be_bytes());
        bytes.extend_from_slice(&0u16.to_be_bytes());
        bytes.extend_from_slice(&2u16.to_be_bytes());
        bytes.extend_from_slice(&123i16.to_be_bytes());
        bytes.extend_from_slice(&4500i16.to_be_bytes());
        assert_eq!(decode_pg_numeric_binary(&bytes).unwrap(), "123.45");

        let mut neg = Vec::new();
        neg.extend_from_slice(&1u16.to_be_bytes());
        neg.extend_from_slice(&(-1i16).to_be_bytes());
        neg.extend_from_slice(&0x4000u16.to_be_bytes());
        neg.extend_from_slice(&2u16.to_be_bytes());
        neg.extend_from_slice(&500i16.to_be_bytes());
        assert_eq!(decode_pg_numeric_binary(&neg).unwrap(), "-0.05");

        let mut nan = Vec::new();
        nan.extend_from_slice(&0u16.to_be_bytes());
        nan.extend_from_slice(&0i16.to_be_bytes());
        nan.extend_from_slice(&0xC000u16.to_be_bytes());
        nan.extend_from_slice(&0u16.to_be_bytes());
        assert_eq!(decode_pg_numeric_binary(&nan).unwrap(), "NaN");
    }

    #[test]
    fn uuid_formats_lowercase_hyphenated() {
        let bytes = [
            0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 0x01, 0x23, 0x45, 0x67, 0x89, 0xab,
            0xcd, 0xef,
        ];
        assert_eq!(
            format_uuid_bytes(&bytes),
            "01234567-89ab-cdef-0123-456789abcdef"
        );
        assert_eq!(
            parse_uuid_str("01234567-89AB-CDEF-0123-456789abcdef"),
            Some(bytes)
        );
        assert_eq!(
            parse_uuid_str("0123456789abcdef0123456789abcdef"),
            Some(bytes)
        );
        assert_eq!(parse_uuid_str("not-a-uuid"), None);
    }

    #[test]
    fn date_timestamp_decimal_and_json_helpers_round_trip() {
        assert_eq!(unix_days_from_civil(1970, 1, 1), Some(0));
        assert_eq!(unix_days_from_civil(2000, 1, 1), Some(10_957));
        assert_eq!(unix_days_from_civil(2024, 2, 29), Some(19_782));
        assert_eq!(unix_days_from_civil(2023, 2, 29), None);
        assert_eq!(parse_iso_date("2024-02-29"), Some(19_782));
        assert_eq!(format_unix_date(19_782), Some("2024-02-29".to_owned()));

        let ts = parse_iso_timestamp("2024-02-29T12:34:56.125").unwrap();
        assert_eq!(
            format_unix_timestamp(ts).as_deref(),
            Some("2024-02-29T12:34:56.125000")
        );
        assert_eq!(
            parse_iso_timestamptz("2024-02-29T14:34:56.125+02:00"),
            Some(ts)
        );
        assert_eq!(
            format_unix_timestamptz(ts).as_deref(),
            Some("2024-02-29T12:34:56.125000Z")
        );

        assert!(validate_decimal_str("-12345.6789"));
        assert!(validate_decimal_str("0.001e-4"));
        assert!(!validate_decimal_str("NaN"));
        assert!(!validate_decimal_str("1.2.3"));
        assert!(!validate_decimal_str(" 12.34 "));

        assert!(validate_json_str(r#"{"a":[1,true,null,"x\n\u0041"]}"#));
        assert!(!validate_json_str("{bad}"));
        assert!(!validate_json_str("[1,2,]"));
        assert!(!validate_json_str("{\"a\":1}{\"b\":2}"));

        // Temporal bounds match exact proleptic Gregorian years 1..=9999.
        assert_eq!(
            civil_from_unix_days(i64::from(MIN_UNIX_DAYS)),
            Some((1, 1, 1))
        );
        assert_eq!(
            civil_from_unix_days(i64::from(MIN_UNIX_DAYS - 1)),
            Some((0, 12, 31))
        );
        assert_eq!(
            civil_from_unix_days(i64::from(MAX_UNIX_DAYS)),
            Some((9999, 12, 31))
        );
        assert_eq!(
            civil_from_unix_days(i64::from(MAX_UNIX_DAYS + 1)),
            Some((10000, 1, 1))
        );
        assert!(is_valid_unix_days(MIN_UNIX_DAYS));
        assert!(is_valid_unix_days(MAX_UNIX_DAYS));
        assert!(!is_valid_unix_days(MIN_UNIX_DAYS - 1));
        assert!(!is_valid_unix_days(MAX_UNIX_DAYS + 1));
        assert!(is_valid_unix_micros(MIN_UNIX_MICROS));
        assert!(is_valid_unix_micros(MAX_UNIX_MICROS));
        assert!(!is_valid_unix_micros(MIN_UNIX_MICROS - 1));
        assert!(!is_valid_unix_micros(MAX_UNIX_MICROS + 1));

        // Post-offset timestamptz overflow outside 1..=9999 fails closed.
        assert!(parse_iso_timestamptz("0001-01-01T00:00:00+01:00").is_none());
        assert!(parse_iso_timestamptz("9999-12-31T23:59:59-01:00").is_none());
        assert!(parse_iso_timestamptz("0001-01-01T01:00:00+01:00").is_some());

        // Iterative JSON depth bound: 128 levels succeeds, 129 fails.
        let depth_128 = format!("{}1{}", "[".repeat(128), "]".repeat(128));
        assert!(validate_json_str(&depth_128));
        let depth_129 = format!("{}1{}", "[".repeat(129), "]".repeat(129));
        assert!(!validate_json_str(&depth_129));
        let obj_128 = format!("{}{}", "{\"k\":".repeat(127), "{}");
        let obj_128 = format!("{obj_128}{}", "}".repeat(127));
        assert!(validate_json_str(&obj_128));
    }
}
