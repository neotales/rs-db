//! Column metadata, parameter encoding, and text/binary row decoding for MySQL v10.

use bytes::{BufMut, BytesMut};
use neotales_dbapi::{
    DbError, DbType, ErrorKind, Parameter, Row, Value,
    wire::{
        civil_from_unix_days, format_uuid_bytes, parse_iso_date, parse_iso_timestamp,
        parse_iso_timestamptz, unix_days_from_civil, validate_decimal_str, validate_json_str,
    },
};

use crate::packet::{Cursor, write_lenenc_bytes};

pub(crate) const MYSQL_TYPE_DECIMAL: u8 = 0x00;
pub(crate) const MYSQL_TYPE_TINY: u8 = 0x01;
pub(crate) const MYSQL_TYPE_SHORT: u8 = 0x02;
pub(crate) const MYSQL_TYPE_LONG: u8 = 0x03;
pub(crate) const MYSQL_TYPE_FLOAT: u8 = 0x04;
pub(crate) const MYSQL_TYPE_DOUBLE: u8 = 0x05;
pub(crate) const MYSQL_TYPE_NULL: u8 = 0x06;
pub(crate) const MYSQL_TYPE_TIMESTAMP: u8 = 0x07;
pub(crate) const MYSQL_TYPE_LONGLONG: u8 = 0x08;
pub(crate) const MYSQL_TYPE_INT24: u8 = 0x09;
pub(crate) const MYSQL_TYPE_DATE: u8 = 0x0A;
pub(crate) const MYSQL_TYPE_TIME: u8 = 0x0B;
pub(crate) const MYSQL_TYPE_DATETIME: u8 = 0x0C;
pub(crate) const MYSQL_TYPE_YEAR: u8 = 0x0D;
pub(crate) const MYSQL_TYPE_NEWDATE: u8 = 0x0E;
pub(crate) const MYSQL_TYPE_VARCHAR: u8 = 0x0F;
pub(crate) const MYSQL_TYPE_BIT: u8 = 0x10;
pub(crate) const MYSQL_TYPE_JSON: u8 = 0xF5;
pub(crate) const MYSQL_TYPE_NEWDECIMAL: u8 = 0xF6;
pub(crate) const MYSQL_TYPE_ENUM: u8 = 0xF7;
pub(crate) const MYSQL_TYPE_SET: u8 = 0xF8;
pub(crate) const MYSQL_TYPE_TINY_BLOB: u8 = 0xF9;
pub(crate) const MYSQL_TYPE_MEDIUM_BLOB: u8 = 0xFA;
pub(crate) const MYSQL_TYPE_LONG_BLOB: u8 = 0xFB;
pub(crate) const MYSQL_TYPE_BLOB: u8 = 0xFC;
pub(crate) const MYSQL_TYPE_VAR_STRING: u8 = 0xFD;
pub(crate) const MYSQL_TYPE_STRING: u8 = 0xFE;
pub(crate) const MYSQL_TYPE_GEOMETRY: u8 = 0xFF;

pub(crate) const FLAG_UNSIGNED: u16 = 0x0020;
pub(crate) const FLAG_BINARY: u16 = 0x0080;
pub(crate) const FLAG_ENUM: u16 = 0x0100;
pub(crate) const FLAG_SET: u16 = 0x0800;
pub(crate) const CHARSET_BINARY: u16 = 63;

/// Controls which server column types are accepted by row decoders.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum DecodePolicy {
    /// Strict `neotales-dbapi-mysql` compatibility: rejects `DECIMAL`, temporal columns, `SET`,
    /// `GEOMETRY`, and native MySQL `JSON` columns with `ErrorKind::Decode`.
    #[default]
    StrictDbapi,
    /// Decodes additional types (`DECIMAL`, `JSON`, `SET`, `DATE`, `DATETIME`, `TIMESTAMP`,
    /// `TIME` as UTF-8 `Text`, and `GEOMETRY` as `Bytes`).
    Extended,
}

/// Parsed MySQL `ColumnDefinition41` packet metadata.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct ColumnDef {
    pub(crate) name: String,
    pub(crate) charset: u16,
    pub(crate) column_type: u8,
    pub(crate) flags: u16,
}

impl ColumnDef {
    pub(crate) fn parse(payload: &[u8]) -> Result<Self, DbError> {
        let mut cur = Cursor::new(payload);
        let _catalog = cur.read_lenenc_bytes()?;
        let _schema = cur.read_lenenc_bytes()?;
        let _table = cur.read_lenenc_bytes()?;
        let _org_table = cur.read_lenenc_bytes()?;
        let name = cur.read_lenenc_string()?;
        let _org_name = cur.read_lenenc_bytes()?;
        let fixed_len = cur.read_lenenc_int()?;
        if fixed_len < 12 {
            return Err(DbError::new(ErrorKind::Connection));
        }
        let charset = cur.read_u16_le()?;
        let _col_len = cur.read_u32_le()?;
        let column_type = cur.read_u8()?;
        let flags = cur.read_u16_le()?;
        let _decimals = cur.read_u8()?;
        let _filler = cur.read_u16_le()?;
        Ok(Self {
            name,
            charset,
            column_type,
            flags,
        })
    }

    pub(crate) const fn is_unsigned(&self) -> bool {
        (self.flags & FLAG_UNSIGNED) != 0
    }

    pub(crate) const fn is_enum(&self) -> bool {
        (self.flags & FLAG_ENUM) != 0
    }

    pub(crate) const fn is_set(&self) -> bool {
        (self.flags & FLAG_SET) != 0
    }

    pub(crate) const fn is_binary_charset(&self) -> bool {
        self.charset == CHARSET_BINARY || (self.flags & FLAG_BINARY) != 0
    }

    pub(crate) fn null_db_type(&self, policy: DecodePolicy) -> Result<DbType, DbError> {
        match self.column_type {
            MYSQL_TYPE_NULL => Ok(DbType::Untyped),
            MYSQL_TYPE_TINY | MYSQL_TYPE_SHORT | MYSQL_TYPE_INT24 | MYSQL_TYPE_LONG
            | MYSQL_TYPE_LONGLONG | MYSQL_TYPE_YEAR | MYSQL_TYPE_BIT => Ok(DbType::I64),
            MYSQL_TYPE_FLOAT | MYSQL_TYPE_DOUBLE => Ok(DbType::F64),
            MYSQL_TYPE_ENUM => Ok(DbType::Text),
            MYSQL_TYPE_STRING
            | MYSQL_TYPE_VAR_STRING
            | MYSQL_TYPE_VARCHAR
            | MYSQL_TYPE_TINY_BLOB
            | MYSQL_TYPE_MEDIUM_BLOB
            | MYSQL_TYPE_LONG_BLOB
            | MYSQL_TYPE_BLOB => {
                if self.is_set() {
                    return match policy {
                        DecodePolicy::StrictDbapi => Err(DbError::new(ErrorKind::Decode)),
                        DecodePolicy::Extended => Ok(DbType::Text),
                    };
                }
                if self.is_enum() || !self.is_binary_charset() {
                    Ok(DbType::Text)
                } else {
                    Ok(DbType::Bytes)
                }
            }
            MYSQL_TYPE_SET | MYSQL_TYPE_TIME => match policy {
                DecodePolicy::StrictDbapi => Err(DbError::new(ErrorKind::Decode)),
                DecodePolicy::Extended => Ok(DbType::Text),
            },
            MYSQL_TYPE_JSON => match policy {
                DecodePolicy::StrictDbapi => Err(DbError::new(ErrorKind::Decode)),
                DecodePolicy::Extended => Ok(DbType::Json),
            },
            MYSQL_TYPE_DECIMAL | MYSQL_TYPE_NEWDECIMAL => match policy {
                DecodePolicy::StrictDbapi => Err(DbError::new(ErrorKind::Decode)),
                DecodePolicy::Extended => Ok(DbType::Decimal),
            },
            MYSQL_TYPE_DATE | MYSQL_TYPE_NEWDATE => match policy {
                DecodePolicy::StrictDbapi => Err(DbError::new(ErrorKind::Decode)),
                DecodePolicy::Extended => Ok(DbType::Date),
            },
            MYSQL_TYPE_DATETIME => match policy {
                DecodePolicy::StrictDbapi => Err(DbError::new(ErrorKind::Decode)),
                DecodePolicy::Extended => Ok(DbType::Timestamp),
            },
            MYSQL_TYPE_TIMESTAMP => match policy {
                DecodePolicy::StrictDbapi => Err(DbError::new(ErrorKind::Decode)),
                DecodePolicy::Extended => Ok(DbType::TimestampTz),
            },
            MYSQL_TYPE_GEOMETRY => match policy {
                DecodePolicy::StrictDbapi => Err(DbError::new(ErrorKind::Decode)),
                DecodePolicy::Extended => Ok(DbType::Bytes),
            },
            _ => Err(DbError::new(ErrorKind::Decode)),
        }
    }
}

/// Encodes bound [`Parameter`]s into the MySQL `COM_STMT_EXECUTE` parameter block.
pub(crate) fn encode_execute_params(
    buf: &mut BytesMut,
    params: &[Parameter],
) -> Result<(), DbError> {
    if params.is_empty() {
        return Ok(());
    }
    let bitmap_len = params.len().div_ceil(8);
    let bitmap_start = buf.len();
    buf.resize(bitmap_start + bitmap_len, 0);
    for (idx, param) in params.iter().enumerate() {
        if matches!(param.value(), Value::Null(_)) {
            buf[bitmap_start + (idx / 8)] |= 1u8 << (idx % 8);
        }
    }
    // new-params-bound-flag = 1
    buf.put_u8(1);

    // Parameter types array (2 bytes per parameter: type code + unsigned flag).
    for param in params {
        match param.value() {
            Value::Null(DbType::Bool | DbType::I64) | Value::Bool(_) | Value::I64(_) => {
                buf.put_u8(MYSQL_TYPE_LONGLONG);
                buf.put_u8(0);
            }
            Value::Null(DbType::F64) => {
                buf.put_u8(MYSQL_TYPE_DOUBLE);
                buf.put_u8(0);
            }
            Value::Null(DbType::Text | DbType::Uuid | DbType::Decimal | DbType::Json)
            | Value::Text(_)
            | Value::Uuid(_)
            | Value::Decimal(_)
            | Value::Json(_) => {
                buf.put_u8(MYSQL_TYPE_VAR_STRING);
                buf.put_u8(0);
            }
            Value::Null(DbType::Date) | Value::Date(_) => {
                buf.put_u8(MYSQL_TYPE_DATE);
                buf.put_u8(0);
            }
            Value::Null(DbType::Timestamp | DbType::TimestampTz)
            | Value::Timestamp(_)
            | Value::TimestampTz(_) => {
                buf.put_u8(MYSQL_TYPE_DATETIME);
                buf.put_u8(0);
            }
            Value::Null(DbType::Bytes) | Value::Bytes(_) => {
                buf.put_u8(MYSQL_TYPE_BLOB);
                buf.put_u8(0);
            }
            Value::Null(DbType::Untyped) => {
                buf.put_u8(MYSQL_TYPE_NULL);
                buf.put_u8(0);
            }
            Value::F64(value) => {
                if !value.is_finite() {
                    return Err(DbError::new(ErrorKind::InvalidArgument));
                }
                buf.put_u8(MYSQL_TYPE_DOUBLE);
                buf.put_u8(0);
            }
        }
    }

    // Parameter values (only non-null parameters).
    encode_param_values(buf, params)
}

fn encode_param_values(buf: &mut BytesMut, params: &[Parameter]) -> Result<(), DbError> {
    for param in params {
        match param.value() {
            Value::Null(_) => {}
            Value::Bool(value) => buf.put_i64_le(i64::from(*value)),
            Value::I64(value) => buf.put_i64_le(*value),
            Value::F64(value) => {
                if !value.is_finite() {
                    return Err(DbError::new(ErrorKind::InvalidArgument));
                }
                buf.put_f64_le(*value);
            }
            Value::Text(value) | Value::Decimal(value) | Value::Json(value) => {
                write_lenenc_bytes(buf, value.as_bytes());
            }
            Value::Bytes(value) => write_lenenc_bytes(buf, value.as_slice()),
            Value::Uuid(bytes) => write_lenenc_bytes(buf, format_uuid_bytes(bytes).as_bytes()),
            Value::Date(days) => {
                let (year, month, day) = civil_from_unix_days(i64::from(*days))
                    .ok_or_else(|| DbError::new(ErrorKind::InvalidArgument))?;
                let y =
                    u16::try_from(year).map_err(|_| DbError::new(ErrorKind::InvalidArgument))?;
                let m =
                    u8::try_from(month).map_err(|_| DbError::new(ErrorKind::InvalidArgument))?;
                let d = u8::try_from(day).map_err(|_| DbError::new(ErrorKind::InvalidArgument))?;
                let mut payload = [0u8; 4];
                payload[0..2].copy_from_slice(&y.to_le_bytes());
                payload[2] = m;
                payload[3] = d;
                write_lenenc_bytes(buf, &payload);
            }
            Value::Timestamp(micros) | Value::TimestampTz(micros) => {
                encode_binary_datetime(buf, *micros)?;
            }
        }
    }
    Ok(())
}

fn encode_binary_datetime(buf: &mut BytesMut, micros: i64) -> Result<(), DbError> {
    const MICROS_PER_DAY: i64 = 86_400_000_000;
    let unix_days = micros.div_euclid(MICROS_PER_DAY);
    let rem = micros.rem_euclid(MICROS_PER_DAY);
    let (year, month, day) =
        civil_from_unix_days(unix_days).ok_or_else(|| DbError::new(ErrorKind::InvalidArgument))?;
    let y = u16::try_from(year).map_err(|_| DbError::new(ErrorKind::InvalidArgument))?;
    let m = u8::try_from(month).map_err(|_| DbError::new(ErrorKind::InvalidArgument))?;
    let d = u8::try_from(day).map_err(|_| DbError::new(ErrorKind::InvalidArgument))?;
    let secs = rem / 1_000_000;
    let sub =
        u32::try_from(rem % 1_000_000).map_err(|_| DbError::new(ErrorKind::InvalidArgument))?;
    let hour = u8::try_from(secs / 3_600).map_err(|_| DbError::new(ErrorKind::InvalidArgument))?;
    let min =
        u8::try_from((secs % 3_600) / 60).map_err(|_| DbError::new(ErrorKind::InvalidArgument))?;
    let sec = u8::try_from(secs % 60).map_err(|_| DbError::new(ErrorKind::InvalidArgument))?;
    if sub == 0 {
        let mut payload = [0u8; 7];
        payload[0..2].copy_from_slice(&y.to_le_bytes());
        payload[2] = m;
        payload[3] = d;
        payload[4] = hour;
        payload[5] = min;
        payload[6] = sec;
        write_lenenc_bytes(buf, &payload);
    } else {
        let mut payload = [0u8; 11];
        payload[0..2].copy_from_slice(&y.to_le_bytes());
        payload[2] = m;
        payload[3] = d;
        payload[4] = hour;
        payload[5] = min;
        payload[6] = sec;
        payload[7..11].copy_from_slice(&sub.to_le_bytes());
        write_lenenc_bytes(buf, &payload);
    }
    Ok(())
}

/// Builds a `COM_STMT_EXECUTE` payload for `stmt_id`.
pub(crate) fn build_stmt_execute_packet(
    stmt_id: u32,
    params: &[Parameter],
) -> Result<Vec<u8>, DbError> {
    let mut buf = BytesMut::with_capacity(64);
    buf.put_u8(0x17); // COM_STMT_EXECUTE
    buf.put_u32_le(stmt_id);
    buf.put_u8(0x00); // CURSOR_TYPE_NO_CURSOR
    buf.put_u32_le(1); // iteration_count = 1
    encode_execute_params(&mut buf, params)?;
    Ok(buf.to_vec())
}

/// Builds a `COM_STMT_CLOSE` payload for `stmt_id`.
#[must_use]
pub(crate) fn build_stmt_close_packet(stmt_id: u32) -> [u8; 5] {
    let id = stmt_id.to_le_bytes();
    [0x19, id[0], id[1], id[2], id[3]]
}

/// Builds a `COM_QUERY` packet payload.
#[must_use]
pub(crate) fn build_query_packet(sql: &str) -> Vec<u8> {
    let mut buf = Vec::with_capacity(1 + sql.len());
    buf.push(0x03);
    buf.extend_from_slice(sql.as_bytes());
    buf
}

/// Decodes a MySQL binary protocol result row (`0x00` packet header).
pub(crate) fn decode_binary_row(
    payload: &[u8],
    columns: &[ColumnDef],
    policy: DecodePolicy,
) -> Result<Row, DbError> {
    let mut cur = Cursor::new(payload);
    let header = cur.read_u8()?;
    if header != 0x00 {
        return Err(DbError::new(ErrorKind::Connection));
    }
    // Binary row NULL bitmap is offset by 2 bits.
    let bitmap_len = (columns.len() + 9) / 8;
    let bitmap = cur.read_bytes(bitmap_len)?;
    let mut cells = Vec::with_capacity(columns.len());
    for (idx, col) in columns.iter().enumerate() {
        let bit_pos = idx + 2;
        let is_null = (bitmap[bit_pos / 8] & (1u8 << (bit_pos % 8))) != 0;
        let value = if is_null {
            Value::Null(col.null_db_type(policy)?)
        } else {
            decode_binary_cell(&mut cur, col, policy)?
        };
        cells.push((col.name.clone(), value));
    }
    Row::new(cells)
}

#[allow(clippy::too_many_lines)]
fn decode_binary_cell(
    cur: &mut Cursor<'_>,
    col: &ColumnDef,
    policy: DecodePolicy,
) -> Result<Value, DbError> {
    match col.column_type {
        MYSQL_TYPE_NULL => Ok(Value::Null(DbType::Untyped)),
        MYSQL_TYPE_TINY => {
            let b = cur.read_u8()?;
            if col.is_unsigned() {
                Ok(Value::I64(i64::from(b)))
            } else {
                Ok(Value::I64(i64::from(b.cast_signed())))
            }
        }
        MYSQL_TYPE_SHORT => {
            let v = cur.read_u16_le()?;
            if col.is_unsigned() {
                Ok(Value::I64(i64::from(v)))
            } else {
                Ok(Value::I64(i64::from(v.cast_signed())))
            }
        }
        MYSQL_TYPE_YEAR => Ok(Value::I64(i64::from(cur.read_u16_le()?))),
        MYSQL_TYPE_INT24 | MYSQL_TYPE_LONG => {
            if col.is_unsigned() {
                Ok(Value::I64(i64::from(cur.read_u32_le()?)))
            } else {
                Ok(Value::I64(i64::from(cur.read_i32_le()?)))
            }
        }
        MYSQL_TYPE_LONGLONG => {
            if col.is_unsigned() {
                let raw = cur.read_u64_le()?;
                let val = i64::try_from(raw).map_err(|_| DbError::new(ErrorKind::Overflow))?;
                Ok(Value::I64(val))
            } else {
                Ok(Value::I64(cur.read_i64_le()?))
            }
        }
        MYSQL_TYPE_BIT => {
            let raw = cur
                .read_lenenc_bytes()?
                .ok_or_else(|| DbError::new(ErrorKind::Decode))?;
            decode_bit_bytes(raw)
        }
        MYSQL_TYPE_FLOAT => {
            let v = f64::from(cur.read_f32_le()?);
            if !v.is_finite() {
                return Err(DbError::new(ErrorKind::Decode));
            }
            Ok(Value::F64(v))
        }
        MYSQL_TYPE_DOUBLE => {
            let v = cur.read_f64_le()?;
            if !v.is_finite() {
                return Err(DbError::new(ErrorKind::Decode));
            }
            Ok(Value::F64(v))
        }
        MYSQL_TYPE_ENUM => decode_utf8_lenenc(cur),
        MYSQL_TYPE_STRING
        | MYSQL_TYPE_VAR_STRING
        | MYSQL_TYPE_VARCHAR
        | MYSQL_TYPE_TINY_BLOB
        | MYSQL_TYPE_MEDIUM_BLOB
        | MYSQL_TYPE_LONG_BLOB
        | MYSQL_TYPE_BLOB => {
            if col.is_set() {
                return match policy {
                    DecodePolicy::StrictDbapi => Err(DbError::new(ErrorKind::Decode)),
                    DecodePolicy::Extended => decode_utf8_lenenc(cur),
                };
            }
            if col.is_enum() || !col.is_binary_charset() {
                decode_utf8_lenenc(cur)
            } else {
                let raw = cur
                    .read_lenenc_bytes()?
                    .ok_or_else(|| DbError::new(ErrorKind::Decode))?;
                Ok(Value::Bytes(raw.to_vec()))
            }
        }
        MYSQL_TYPE_SET => match policy {
            DecodePolicy::StrictDbapi => Err(DbError::new(ErrorKind::Decode)),
            DecodePolicy::Extended => decode_utf8_lenenc(cur),
        },
        MYSQL_TYPE_JSON => match policy {
            DecodePolicy::StrictDbapi => Err(DbError::new(ErrorKind::Decode)),
            DecodePolicy::Extended => {
                let raw = cur
                    .read_lenenc_bytes()?
                    .ok_or_else(|| DbError::new(ErrorKind::Decode))?;
                let text = std::str::from_utf8(raw).map_err(|_| DbError::new(ErrorKind::Decode))?;
                if validate_json_str(text) {
                    Ok(Value::Json(text.to_owned()))
                } else {
                    Err(DbError::new(ErrorKind::Decode))
                }
            }
        },
        MYSQL_TYPE_DECIMAL | MYSQL_TYPE_NEWDECIMAL => match policy {
            DecodePolicy::StrictDbapi => Err(DbError::new(ErrorKind::Decode)),
            DecodePolicy::Extended => {
                let raw = cur
                    .read_lenenc_bytes()?
                    .ok_or_else(|| DbError::new(ErrorKind::Decode))?;
                let text = std::str::from_utf8(raw).map_err(|_| DbError::new(ErrorKind::Decode))?;
                if validate_decimal_str(text) {
                    Ok(Value::Decimal(text.to_owned()))
                } else {
                    Err(DbError::new(ErrorKind::Decode))
                }
            }
        },
        MYSQL_TYPE_GEOMETRY => match policy {
            DecodePolicy::StrictDbapi => Err(DbError::new(ErrorKind::Decode)),
            DecodePolicy::Extended => {
                let raw = cur
                    .read_lenenc_bytes()?
                    .ok_or_else(|| DbError::new(ErrorKind::Decode))?;
                Ok(Value::Bytes(raw.to_vec()))
            }
        },
        MYSQL_TYPE_DATE | MYSQL_TYPE_NEWDATE | MYSQL_TYPE_DATETIME | MYSQL_TYPE_TIMESTAMP => {
            match policy {
                DecodePolicy::StrictDbapi => Err(DbError::new(ErrorKind::Decode)),
                DecodePolicy::Extended => {
                    let raw = cur
                        .read_lenenc_bytes()?
                        .ok_or_else(|| DbError::new(ErrorKind::Decode))?;
                    decode_binary_datetime(raw, col.column_type)
                }
            }
        }
        MYSQL_TYPE_TIME => match policy {
            DecodePolicy::StrictDbapi => Err(DbError::new(ErrorKind::Decode)),
            DecodePolicy::Extended => {
                let raw = cur
                    .read_lenenc_bytes()?
                    .ok_or_else(|| DbError::new(ErrorKind::Decode))?;
                decode_binary_time(raw)
            }
        },
        _ => Err(DbError::new(ErrorKind::Decode)),
    }
}

/// Decodes a MySQL text protocol result row (`COM_QUERY`).
pub(crate) fn decode_text_row(
    payload: &[u8],
    columns: &[ColumnDef],
    policy: DecodePolicy,
) -> Result<Row, DbError> {
    let mut cur = Cursor::new(payload);
    let mut cells = Vec::with_capacity(columns.len());
    for col in columns {
        let Some(raw) = cur.read_lenenc_bytes()? else {
            cells.push((col.name.clone(), Value::Null(col.null_db_type(policy)?)));
            continue;
        };
        let value = decode_text_cell(raw, col, policy)?;
        cells.push((col.name.clone(), value));
    }
    Row::new(cells)
}

fn decode_text_cell(raw: &[u8], col: &ColumnDef, policy: DecodePolicy) -> Result<Value, DbError> {
    match col.column_type {
        MYSQL_TYPE_NULL => Ok(Value::Null(DbType::Untyped)),
        MYSQL_TYPE_TINY | MYSQL_TYPE_SHORT | MYSQL_TYPE_INT24 | MYSQL_TYPE_LONG
        | MYSQL_TYPE_LONGLONG | MYSQL_TYPE_YEAR => {
            let s = std::str::from_utf8(raw).map_err(|_| DbError::new(ErrorKind::Decode))?;
            if col.is_unsigned() {
                let u = s
                    .parse::<u64>()
                    .map_err(|_| DbError::new(ErrorKind::Decode))?;
                let v = i64::try_from(u).map_err(|_| DbError::new(ErrorKind::Overflow))?;
                Ok(Value::I64(v))
            } else {
                let v = s
                    .parse::<i64>()
                    .map_err(|_| DbError::new(ErrorKind::Decode))?;
                Ok(Value::I64(v))
            }
        }
        MYSQL_TYPE_BIT => decode_bit_bytes(raw),
        MYSQL_TYPE_FLOAT | MYSQL_TYPE_DOUBLE => {
            let s = std::str::from_utf8(raw).map_err(|_| DbError::new(ErrorKind::Decode))?;
            let v = s
                .parse::<f64>()
                .map_err(|_| DbError::new(ErrorKind::Decode))?;
            if !v.is_finite() {
                return Err(DbError::new(ErrorKind::Decode));
            }
            Ok(Value::F64(v))
        }
        MYSQL_TYPE_ENUM => {
            let s = std::str::from_utf8(raw).map_err(|_| DbError::new(ErrorKind::Decode))?;
            Ok(Value::Text(s.to_owned()))
        }
        MYSQL_TYPE_STRING
        | MYSQL_TYPE_VAR_STRING
        | MYSQL_TYPE_VARCHAR
        | MYSQL_TYPE_TINY_BLOB
        | MYSQL_TYPE_MEDIUM_BLOB
        | MYSQL_TYPE_LONG_BLOB
        | MYSQL_TYPE_BLOB => {
            if col.is_set() {
                return match policy {
                    DecodePolicy::StrictDbapi => Err(DbError::new(ErrorKind::Decode)),
                    DecodePolicy::Extended => {
                        let s = std::str::from_utf8(raw)
                            .map_err(|_| DbError::new(ErrorKind::Decode))?;
                        Ok(Value::Text(s.to_owned()))
                    }
                };
            }
            if col.is_enum() || !col.is_binary_charset() {
                let s = std::str::from_utf8(raw).map_err(|_| DbError::new(ErrorKind::Decode))?;
                Ok(Value::Text(s.to_owned()))
            } else {
                Ok(Value::Bytes(raw.to_vec()))
            }
        }
        MYSQL_TYPE_SET
        | MYSQL_TYPE_TIME
        | MYSQL_TYPE_JSON
        | MYSQL_TYPE_DECIMAL
        | MYSQL_TYPE_NEWDECIMAL
        | MYSQL_TYPE_DATE
        | MYSQL_TYPE_NEWDATE
        | MYSQL_TYPE_DATETIME
        | MYSQL_TYPE_TIMESTAMP => decode_text_extended(raw, col.column_type, policy),
        MYSQL_TYPE_GEOMETRY => match policy {
            DecodePolicy::StrictDbapi => Err(DbError::new(ErrorKind::Decode)),
            DecodePolicy::Extended => Ok(Value::Bytes(raw.to_vec())),
        },
        _ => Err(DbError::new(ErrorKind::Decode)),
    }
}

fn decode_text_extended(
    raw: &[u8],
    column_type: u8,
    policy: DecodePolicy,
) -> Result<Value, DbError> {
    if policy == DecodePolicy::StrictDbapi {
        return Err(DbError::new(ErrorKind::Decode));
    }
    let s = std::str::from_utf8(raw).map_err(|_| DbError::new(ErrorKind::Decode))?;
    match column_type {
        MYSQL_TYPE_SET | MYSQL_TYPE_TIME => Ok(Value::Text(s.to_owned())),
        MYSQL_TYPE_JSON => {
            if validate_json_str(s) {
                Ok(Value::Json(s.to_owned()))
            } else {
                Err(DbError::new(ErrorKind::Decode))
            }
        }
        MYSQL_TYPE_DECIMAL | MYSQL_TYPE_NEWDECIMAL => {
            if validate_decimal_str(s) {
                Ok(Value::Decimal(s.to_owned()))
            } else {
                Err(DbError::new(ErrorKind::Decode))
            }
        }
        MYSQL_TYPE_DATE | MYSQL_TYPE_NEWDATE => parse_iso_date(s)
            .map(Value::Date)
            .ok_or_else(|| DbError::new(ErrorKind::Decode)),
        MYSQL_TYPE_DATETIME => parse_iso_timestamp(s)
            .map(Value::Timestamp)
            .ok_or_else(|| DbError::new(ErrorKind::Decode)),
        MYSQL_TYPE_TIMESTAMP => parse_iso_timestamptz(s)
            .map(Value::TimestampTz)
            .ok_or_else(|| DbError::new(ErrorKind::Decode)),
        _ => Err(DbError::new(ErrorKind::Decode)),
    }
}

fn decode_utf8_lenenc(cur: &mut Cursor<'_>) -> Result<Value, DbError> {
    let raw = cur
        .read_lenenc_bytes()?
        .ok_or_else(|| DbError::new(ErrorKind::Decode))?;
    let text = std::str::from_utf8(raw).map_err(|_| DbError::new(ErrorKind::Decode))?;
    Ok(Value::Text(text.to_owned()))
}

fn decode_bit_bytes(raw: &[u8]) -> Result<Value, DbError> {
    if raw.len() > 8 {
        return Err(DbError::new(ErrorKind::Overflow));
    }
    let mut padded = [0u8; 8];
    padded[8 - raw.len()..].copy_from_slice(raw);
    let u = u64::from_be_bytes(padded);
    let val = i64::try_from(u).map_err(|_| DbError::new(ErrorKind::Overflow))?;
    Ok(Value::I64(val))
}

fn decode_binary_datetime(raw: &[u8], column_type: u8) -> Result<Value, DbError> {
    let (year, month, day, hour, minute, second, micros) = match raw.len() {
        4 => (
            i32::from(u16::from_le_bytes([raw[0], raw[1]])),
            raw[2],
            raw[3],
            0,
            0,
            0,
            0u32,
        ),
        7 => (
            i32::from(u16::from_le_bytes([raw[0], raw[1]])),
            raw[2],
            raw[3],
            raw[4],
            raw[5],
            raw[6],
            0u32,
        ),
        11 => (
            i32::from(u16::from_le_bytes([raw[0], raw[1]])),
            raw[2],
            raw[3],
            raw[4],
            raw[5],
            raw[6],
            u32::from_le_bytes([raw[7], raw[8], raw[9], raw[10]]),
        ),
        _ => return Err(DbError::new(ErrorKind::Decode)),
    };
    let unix_days =
        unix_days_from_civil(year, month, day).ok_or_else(|| DbError::new(ErrorKind::Decode))?;
    if matches!(column_type, MYSQL_TYPE_DATE | MYSQL_TYPE_NEWDATE) {
        return Ok(Value::Date(unix_days));
    }
    if hour > 23 || minute > 59 || second > 59 || micros >= 1_000_000 {
        return Err(DbError::new(ErrorKind::Decode));
    }
    let total_secs = i64::from(unix_days)
        .checked_mul(86_400)
        .and_then(|d| {
            d.checked_add(i64::from(hour) * 3600 + i64::from(minute) * 60 + i64::from(second))
        })
        .ok_or_else(|| DbError::new(ErrorKind::Decode))?;
    let unix_micros = total_secs
        .checked_mul(1_000_000)
        .and_then(|us| us.checked_add(i64::from(micros)))
        .ok_or_else(|| DbError::new(ErrorKind::Decode))?;
    if column_type == MYSQL_TYPE_TIMESTAMP {
        Ok(Value::TimestampTz(unix_micros))
    } else {
        Ok(Value::Timestamp(unix_micros))
    }
}

fn decode_binary_time(raw: &[u8]) -> Result<Value, DbError> {
    use std::fmt::Write as _;
    let (is_negative, total_hours, minute, second, micros) = match raw.len() {
        0 => (false, 0u64, 0u8, 0u8, 0u32),
        8 => {
            let neg = raw[0] != 0;
            let days = u32::from_le_bytes([raw[1], raw[2], raw[3], raw[4]]);
            let hours = u64::from(days) * 24 + u64::from(raw[5]);
            (neg, hours, raw[6], raw[7], 0)
        }
        12 => {
            let neg = raw[0] != 0;
            let days = u32::from_le_bytes([raw[1], raw[2], raw[3], raw[4]]);
            let hours = u64::from(days) * 24 + u64::from(raw[5]);
            let micros = u32::from_le_bytes([raw[8], raw[9], raw[10], raw[11]]);
            (neg, hours, raw[6], raw[7], micros)
        }
        _ => return Err(DbError::new(ErrorKind::Decode)),
    };
    let mut out = String::new();
    if is_negative {
        out.push('-');
    }
    let _ = write!(out, "{total_hours:02}:{minute:02}:{second:02}");
    if micros > 0 {
        let _ = write!(out, ".{micros:06}");
    }
    Ok(Value::Text(out))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn col(name: &str, column_type: u8, flags: u16, charset: u16) -> ColumnDef {
        ColumnDef {
            name: name.to_owned(),
            charset,
            column_type,
            flags,
        }
    }

    #[test]
    fn binary_and_text_rows_decode_all_core_types() {
        let cols = vec![
            col("i8", MYSQL_TYPE_TINY, 0, 63),
            col("u64_ok", MYSQL_TYPE_LONGLONG, FLAG_UNSIGNED, 63),
            col("flt", MYSQL_TYPE_DOUBLE, 0, 63),
            col("txt", MYSQL_TYPE_VAR_STRING, 0, 45),
            col("bin", MYSQL_TYPE_BLOB, 0, CHARSET_BINARY),
            col("bit_col", MYSQL_TYPE_BIT, FLAG_UNSIGNED, 63),
            col("nul", MYSQL_TYPE_LONGLONG, 0, 63),
        ];

        // Text row
        let mut text_pkt = BytesMut::new();
        write_lenenc_bytes(&mut text_pkt, b"-5");
        write_lenenc_bytes(&mut text_pkt, b"42");
        write_lenenc_bytes(&mut text_pkt, b"1.5");
        write_lenenc_bytes(&mut text_pkt, b"hello");
        write_lenenc_bytes(&mut text_pkt, &[1, 2, 3]);
        write_lenenc_bytes(&mut text_pkt, &[0x0A]);
        text_pkt.put_u8(0xFB); // NULL

        let row = decode_text_row(&text_pkt, &cols, DecodePolicy::StrictDbapi).unwrap();
        assert_eq!(row.get::<i64>("i8").unwrap(), -5);
        assert_eq!(row.get::<i64>("u64_ok").unwrap(), 42);
        assert!((row.get::<f64>("flt").unwrap() - 1.5).abs() < f64::EPSILON);
        assert_eq!(row.get::<String>("txt").unwrap(), "hello");
        assert_eq!(row.get::<Vec<u8>>("bin").unwrap(), vec![1, 2, 3]);
        assert_eq!(row.get::<i64>("bit_col").unwrap(), 10);
        assert_eq!(row.get::<Option<i64>>("nul").unwrap(), None);

        // Binary row: header 0x00, 2-byte bitmap for 7 cols + 2 offset bits = bit index 8 -> byte 1 bit 0
        let mut bin_pkt = BytesMut::new();
        bin_pkt.put_u8(0x00);
        bin_pkt.put_u8(0x00);
        bin_pkt.put_u8(1u8 << ((6 + 2) % 8));
        bin_pkt.put_i8(-5);
        bin_pkt.put_u64_le(42);
        bin_pkt.put_f64_le(1.5);
        write_lenenc_bytes(&mut bin_pkt, b"hello");
        write_lenenc_bytes(&mut bin_pkt, &[1, 2, 3]);
        write_lenenc_bytes(&mut bin_pkt, &[0x0A]);

        let brow = decode_binary_row(&bin_pkt, &cols, DecodePolicy::StrictDbapi).unwrap();
        assert_eq!(brow.get::<i64>("i8").unwrap(), -5);
        assert_eq!(brow.get::<i64>("u64_ok").unwrap(), 42);
        assert!((brow.get::<f64>("flt").unwrap() - 1.5).abs() < f64::EPSILON);
        assert_eq!(brow.get::<String>("txt").unwrap(), "hello");
        assert_eq!(brow.get::<Vec<u8>>("bin").unwrap(), vec![1, 2, 3]);
        assert_eq!(brow.get::<i64>("bit_col").unwrap(), 10);
        assert_eq!(brow.get::<Option<i64>>("nul").unwrap(), None);
    }

    #[test]
    fn unsigned_overflow_and_strict_decimal_behave_as_specified() {
        let ucol = [col("u", MYSQL_TYPE_LONGLONG, FLAG_UNSIGNED, 63)];
        let mut pkt = BytesMut::new();
        pkt.put_u8(0x00);
        pkt.put_u8(0x00);
        pkt.put_u64_le(u64::MAX);
        assert_eq!(
            decode_binary_row(&pkt, &ucol, DecodePolicy::StrictDbapi)
                .unwrap_err()
                .kind(),
            ErrorKind::Overflow
        );

        let dcol = [col("d", MYSQL_TYPE_NEWDECIMAL, 0, 45)];
        let mut dpkt = BytesMut::new();
        dpkt.put_u8(0x00);
        dpkt.put_u8(0x00);
        write_lenenc_bytes(&mut dpkt, b"1.25");
        assert_eq!(
            decode_binary_row(&dpkt, &dcol, DecodePolicy::StrictDbapi)
                .unwrap_err()
                .kind(),
            ErrorKind::Decode
        );
        let ext = decode_binary_row(&dpkt, &dcol, DecodePolicy::Extended).unwrap();
        assert_eq!(
            ext.get::<neotales_dbapi::DbDecimal>("d").unwrap().as_str(),
            "1.25"
        );
    }

    #[test]
    fn extended_temporal_decoding_works() {
        let dt_col = [col("dt", MYSQL_TYPE_DATETIME, 0, 63)];
        let mut pkt = BytesMut::new();
        pkt.put_u8(0x00);
        pkt.put_u8(0x00);
        let year = 2026u16.to_le_bytes();
        write_lenenc_bytes(&mut pkt, &[year[0], year[1], 11, 29, 14, 5, 9]);
        let row = decode_binary_row(&pkt, &dt_col, DecodePolicy::Extended).unwrap();
        assert_eq!(
            row.get::<neotales_dbapi::DbTimestamp>("dt")
                .unwrap()
                .to_string(),
            "2026-11-29T14:05:09"
        );
    }

    #[test]
    fn encode_params_handles_all_supported_types_and_untyped_null() {
        let mut buf = BytesMut::new();
        let params = [
            Parameter::null_untyped(),
            Parameter::new(DbType::Bool, Value::Bool(true)).unwrap(),
            Parameter::new(DbType::I64, Value::I64(9)).unwrap(),
            Parameter::new(DbType::F64, Value::F64(1.25)).unwrap(),
            Parameter::new(DbType::Text, Value::Text("abc".into())).unwrap(),
            Parameter::new(DbType::Bytes, Value::Bytes(vec![1, 2])).unwrap(),
            Parameter::uuid([1u8; 16]),
            Parameter::date(19_782).unwrap(),
            Parameter::timestamp(1_709_210_096_125_000).unwrap(),
            Parameter::timestamp_tz(1_709_210_096_000_000).unwrap(),
            Parameter::decimal("99.95").unwrap(),
            Parameter::json(r#"{"k":1}"#).unwrap(),
        ];
        encode_execute_params(&mut buf, &params).unwrap();
        assert!(!buf.is_empty());
    }
}
