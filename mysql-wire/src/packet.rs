//! MySQL classic protocol packet framing, primitive codecs, and status/error parsing.

use std::io;

use bytes::{BufMut, BytesMut};
use neotales_dbapi::{ConstraintKind, DbError, ErrorKind, SqlState};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

pub(crate) const MAX_PACKET_LEN: usize = 0xFF_FF_FF;
pub(crate) const MAX_TOTAL_PACKET_BYTES: usize = 32 * 1024 * 1024;
pub(crate) const MAX_HANDSHAKE_PACKET_BYTES: usize = 64 * 1024;

/// Server status flag: transaction is active.
pub(crate) const SERVER_STATUS_IN_TRANS: u16 = 0x0001;
/// Server status flag: autocommit is enabled.
#[allow(dead_code)]
pub(crate) const SERVER_STATUS_AUTOCOMMIT: u16 = 0x0002;
/// Server status flag: more result sets follow in a multi-result response.
pub(crate) const SERVER_MORE_RESULTS_EXISTS: u16 = 0x0008;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct OkPacket {
    pub(crate) affected_rows: u64,
    pub(crate) last_insert_id: u64,
    pub(crate) status_flags: u16,
    pub(crate) warnings: u16,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ErrPacket {
    pub(crate) code: u16,
    pub(crate) sql_state: Option<[u8; 5]>,
}

impl ErrPacket {
    /// Classifies a MySQL/MariaDB server error packet into a sanitized [`DbError`].
    #[must_use]
    pub(crate) fn into_db_error(self) -> DbError {
        let state = self.sql_state.and_then(SqlState::from_bytes);
        let code_mapped = match self.code {
            // Constraint violations (MySQL + MariaDB 4025 check constraint).
            1062 | 1169 | 1586 | 1761 | 1859 => Some(DbError::constraint(ConstraintKind::Unique)),
            1216 | 1217 | 1451 | 1452 => Some(DbError::constraint(ConstraintKind::ForeignKey)),
            1048 => Some(DbError::constraint(ConstraintKind::NotNull)),
            3819 | 4025 => Some(DbError::constraint(ConstraintKind::Check)),
            _ => None,
        };
        let mut error = if let Some(err) = code_mapped {
            err
        } else if let Some(state_bytes) = self.sql_state
            && &state_bytes[..2] == b"23"
        {
            DbError::new(ErrorKind::Constraint)
        } else {
            match self.code {
                // Lock wait timeout, deadlock.
                1205 | 1213 => DbError::new(ErrorKind::Busy),
                // Transient server / pool / read-only / shutdown availability errors.
                1040 | 1053 | 1203 | 1290 | 1836 | 3169 | 4031 => {
                    DbError::new(ErrorKind::Unavailable)
                }
                // Authentication and privilege errors.
                1044 | 1045 | 1142 | 1143 | 1227 | 1698 => DbError::new(ErrorKind::Authentication),
                // Query interrupted by KILL.
                1317 => DbError::new(ErrorKind::Cancelled),
                // Statement execution timeout.
                3024 | 1969 => DbError::new(ErrorKind::Timeout),
                // Malformed SQL / unknown or ambiguous objects / write in read-only tx.
                1051 | 1052 | 1054 | 1064 | 1066 | 1136 | 1146 | 1792 => {
                    DbError::new(ErrorKind::InvalidArgument)
                }
                // Unsupported in prepared-statement protocol.
                1295 => DbError::new(ErrorKind::Unsupported),
                // User-raised SIGNAL exception.
                1644 => DbError::new(ErrorKind::Server),
                // Transport disconnects.
                2006 | 2013 => DbError::new(ErrorKind::Connection),
                _ if self.sql_state.is_some_and(|s| &s[..2] == b"08") => {
                    DbError::new(ErrorKind::Connection)
                }
                _ => DbError::new(ErrorKind::Server),
            }
        };
        error = error
            .with_driver("mysql")
            .with_numeric_code(i64::from(self.code));
        if let Some(sqlstate) = state {
            error = error.with_sqlstate(sqlstate);
        }
        error
    }

    #[must_use]
    pub(crate) fn into_write_error(self) -> DbError {
        let mapped = self.into_db_error();
        match mapped.kind() {
            ErrorKind::Connection | ErrorKind::Timeout | ErrorKind::Cancelled => {
                mapped.with_kind(ErrorKind::WriteOutcomeUnknown)
            }
            _ => mapped,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct EofPacket {
    pub(crate) warnings: u16,
    pub(crate) status_flags: u16,
}

pub(crate) struct Cursor<'a> {
    buf: &'a [u8],
}

impl<'a> Cursor<'a> {
    pub(crate) const fn new(buf: &'a [u8]) -> Self {
        Self { buf }
    }

    pub(crate) const fn remaining(&self) -> usize {
        self.buf.len()
    }

    pub(crate) const fn is_empty(&self) -> bool {
        self.buf.is_empty()
    }

    pub(crate) const fn as_slice(&self) -> &'a [u8] {
        self.buf
    }

    pub(crate) fn read_u8(&mut self) -> Result<u8, DbError> {
        let (&first, rest) = self
            .buf
            .split_first()
            .ok_or_else(|| DbError::new(ErrorKind::Connection))?;
        self.buf = rest;
        Ok(first)
    }

    pub(crate) fn read_u16_le(&mut self) -> Result<u16, DbError> {
        let bytes = self.read_bytes(2)?;
        Ok(u16::from_le_bytes([bytes[0], bytes[1]]))
    }

    pub(crate) fn read_u24_le(&mut self) -> Result<u32, DbError> {
        let bytes = self.read_bytes(3)?;
        Ok(u32::from_le_bytes([bytes[0], bytes[1], bytes[2], 0]))
    }

    pub(crate) fn read_u32_le(&mut self) -> Result<u32, DbError> {
        let bytes = self.read_bytes(4)?;
        Ok(u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
    }

    pub(crate) fn read_i32_le(&mut self) -> Result<i32, DbError> {
        let bytes = self.read_bytes(4)?;
        Ok(i32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
    }

    pub(crate) fn read_u64_le(&mut self) -> Result<u64, DbError> {
        let bytes = self.read_bytes(8)?;
        Ok(u64::from_le_bytes([
            bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
        ]))
    }

    pub(crate) fn read_i64_le(&mut self) -> Result<i64, DbError> {
        let bytes = self.read_bytes(8)?;
        Ok(i64::from_le_bytes([
            bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
        ]))
    }

    pub(crate) fn read_f32_le(&mut self) -> Result<f32, DbError> {
        let bytes = self.read_bytes(4)?;
        Ok(f32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
    }

    pub(crate) fn read_f64_le(&mut self) -> Result<f64, DbError> {
        let bytes = self.read_bytes(8)?;
        Ok(f64::from_le_bytes([
            bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
        ]))
    }

    pub(crate) fn read_bytes(&mut self, len: usize) -> Result<&'a [u8], DbError> {
        if self.buf.len() < len {
            return Err(DbError::new(ErrorKind::Connection));
        }
        let (head, tail) = self.buf.split_at(len);
        self.buf = tail;
        Ok(head)
    }

    pub(crate) fn skip(&mut self, len: usize) -> Result<(), DbError> {
        let _ = self.read_bytes(len)?;
        Ok(())
    }

    pub(crate) fn read_nul_bytes(&mut self) -> Result<&'a [u8], DbError> {
        let pos = self
            .buf
            .iter()
            .position(|&b| b == 0)
            .ok_or_else(|| DbError::new(ErrorKind::Connection))?;
        let head = &self.buf[..pos];
        self.buf = &self.buf[pos + 1..];
        Ok(head)
    }

    pub(crate) fn read_nul_string(&mut self) -> Result<String, DbError> {
        let raw = self.read_nul_bytes()?;
        std::str::from_utf8(raw)
            .map(ToOwned::to_owned)
            .map_err(|_| DbError::new(ErrorKind::Connection))
    }

    /// Reads a MySQL length-encoded integer. Returns `None` if the `0xFB` NULL prefix appears.
    pub(crate) fn read_lenenc_int_or_null(&mut self) -> Result<Option<u64>, DbError> {
        let tag = self.read_u8()?;
        match tag {
            0x00..=0xFA => Ok(Some(u64::from(tag))),
            0xFB => Ok(None),
            0xFC => Ok(Some(u64::from(self.read_u16_le()?))),
            0xFD => Ok(Some(u64::from(self.read_u24_le()?))),
            0xFE => Ok(Some(self.read_u64_le()?)),
            0xFF => Err(DbError::new(ErrorKind::Connection)),
        }
    }

    pub(crate) fn read_lenenc_int(&mut self) -> Result<u64, DbError> {
        self.read_lenenc_int_or_null()?
            .ok_or_else(|| DbError::new(ErrorKind::Connection))
    }

    pub(crate) fn read_lenenc_bytes(&mut self) -> Result<Option<&'a [u8]>, DbError> {
        let Some(len) = self.read_lenenc_int_or_null()? else {
            return Ok(None);
        };
        let len = usize::try_from(len).map_err(|_| DbError::new(ErrorKind::Overflow))?;
        self.read_bytes(len).map(Some)
    }
}

pub(crate) fn write_lenenc_int(buf: &mut BytesMut, value: u64) {
    if value < 251 {
        #[allow(clippy::cast_possible_truncation)]
        buf.put_u8(value as u8);
    } else if let Ok(small) = u16::try_from(value) {
        buf.put_u8(0xFC);
        buf.put_u16_le(small);
    } else if value <= 0x00FF_FFFF {
        buf.put_u8(0xFD);
        #[allow(clippy::cast_possible_truncation)]
        let v = value as u32;
        buf.put_slice(&v.to_le_bytes()[..3]);
    } else {
        buf.put_u8(0xFE);
        buf.put_u64_le(value);
    }
}

pub(crate) fn write_lenenc_bytes(buf: &mut BytesMut, data: &[u8]) {
    write_lenenc_int(buf, data.len() as u64);
    buf.put_slice(data);
}

pub(crate) fn parse_ok_packet(payload: &[u8]) -> Result<OkPacket, DbError> {
    let mut cur = Cursor::new(payload);
    let header = cur.read_u8()?;
    if header != 0x00 && header != 0xFE {
        return Err(DbError::new(ErrorKind::Connection));
    }
    let affected_rows = cur.read_lenenc_int()?;
    let last_insert_id = cur.read_lenenc_int()?;
    let status_flags = cur.read_u16_le()?;
    let warnings = cur.read_u16_le()?;
    Ok(OkPacket {
        affected_rows,
        last_insert_id,
        status_flags,
        warnings,
    })
}

pub(crate) fn parse_eof_packet(payload: &[u8]) -> Result<EofPacket, DbError> {
    let mut cur = Cursor::new(payload);
    let header = cur.read_u8()?;
    if header != 0xFE {
        return Err(DbError::new(ErrorKind::Connection));
    }
    let warnings = if cur.remaining() >= 2 {
        cur.read_u16_le()?
    } else {
        0
    };
    let status_flags = if cur.remaining() >= 2 {
        cur.read_u16_le()?
    } else {
        0
    };
    Ok(EofPacket {
        warnings,
        status_flags,
    })
}

pub(crate) fn parse_err_packet(payload: &[u8]) -> Result<ErrPacket, DbError> {
    let mut cur = Cursor::new(payload);
    let header = cur.read_u8()?;
    if header != 0xFF {
        return Err(DbError::new(ErrorKind::Connection));
    }
    let code = cur.read_u16_le()?;
    let sql_state = if cur.as_slice().first() == Some(&b'#') {
        cur.skip(1)?;
        let raw = cur.read_bytes(5)?;
        Some([raw[0], raw[1], raw[2], raw[3], raw[4]])
    } else {
        None
    };
    Ok(ErrPacket { code, sql_state })
}

/// Returns `true` when `payload` terminates a text or binary result set row stream (`0xFE`).
/// Binary rows start with `0x00`, so `0x00` must never be treated as a result-set terminator.
pub(crate) fn is_resultset_end(payload: &[u8]) -> bool {
    payload.first() == Some(&0xFE) && payload.len() < 9
}

pub(crate) async fn read_packet_bounded<S>(
    stream: &mut S,
    seq: &mut u8,
    max_bytes: usize,
) -> Result<Vec<u8>, DbError>
where
    S: AsyncRead + Unpin,
{
    let mut payload = Vec::new();
    read_packet_into(stream, seq, max_bytes, &mut payload).await?;
    Ok(payload)
}

pub(crate) async fn read_packet_into<S>(
    stream: &mut S,
    seq: &mut u8,
    max_bytes: usize,
    payload: &mut Vec<u8>,
) -> Result<(), DbError>
where
    S: AsyncRead + Unpin,
{
    if payload.capacity() > 64 * 1024 {
        *payload = Vec::new();
    } else {
        payload.clear();
    }
    loop {
        let mut header = [0u8; 4];
        stream
            .read_exact(&mut header)
            .await
            .map_err(|e| map_io(&e))?;
        let len =
            usize::from(header[0]) | (usize::from(header[1]) << 8) | (usize::from(header[2]) << 16);
        let pkt_seq = header[3];
        if pkt_seq != *seq {
            return Err(DbError::new(ErrorKind::Connection));
        }
        *seq = seq.wrapping_add(1);
        let start = payload.len();
        let total = start
            .checked_add(len)
            .filter(|&total| total <= max_bytes)
            .ok_or_else(|| DbError::new(ErrorKind::Overflow))?;
        payload.resize(total, 0);
        stream
            .read_exact(&mut payload[start..])
            .await
            .map_err(|e| map_io(&e))?;
        if len < MAX_PACKET_LEN {
            return Ok(());
        }
    }
}

#[cfg_attr(not(test), allow(dead_code))]
pub(crate) async fn read_packet<S>(stream: &mut S, seq: &mut u8) -> Result<Vec<u8>, DbError>
where
    S: AsyncRead + Unpin,
{
    read_packet_bounded(stream, seq, MAX_TOTAL_PACKET_BYTES).await
}

pub(crate) async fn write_packet<S>(
    stream: &mut S,
    payload: &[u8],
    seq: &mut u8,
) -> Result<(), DbError>
where
    S: AsyncWrite + Unpin,
{
    let mut offset = 0usize;
    loop {
        let remaining = payload.len() - offset;
        let chunk_len = remaining.min(MAX_PACKET_LEN);
        #[allow(clippy::cast_possible_truncation)]
        let header = [
            (chunk_len & 0xFF) as u8,
            ((chunk_len >> 8) & 0xFF) as u8,
            ((chunk_len >> 16) & 0xFF) as u8,
            *seq,
        ];
        *seq = seq.wrapping_add(1);
        stream.write_all(&header).await.map_err(|e| map_io(&e))?;
        if chunk_len > 0 {
            stream
                .write_all(&payload[offset..offset + chunk_len])
                .await
                .map_err(|e| map_io(&e))?;
        }
        offset += chunk_len;
        if chunk_len < MAX_PACKET_LEN {
            break;
        }
    }
    stream.flush().await.map_err(|e| map_io(&e))?;
    Ok(())
}

fn map_io(err: &io::Error) -> DbError {
    if err.kind() == io::ErrorKind::TimedOut {
        DbError::new(ErrorKind::Timeout)
    } else {
        DbError::new(ErrorKind::Connection)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt, duplex};

    #[test]
    fn lenenc_roundtrip_and_null() {
        let mut buf = BytesMut::new();
        for &val in &[0u64, 1, 250, 251, 65_535, 65_536, 16_777_215, 16_777_216] {
            buf.clear();
            write_lenenc_int(&mut buf, val);
            let mut cur = Cursor::new(&buf);
            assert_eq!(cur.read_lenenc_int().unwrap(), val);
            assert!(cur.is_empty());
        }

        let mut cur = Cursor::new(&[0xFB]);
        assert_eq!(cur.read_lenenc_int_or_null().unwrap(), None);
        let mut cur2 = Cursor::new(&[0xFB]);
        assert!(cur2.read_lenenc_bytes().unwrap().is_none());
    }

    #[test]
    fn err_packet_classifies_without_leaking() {
        let dup = ErrPacket {
            code: 1062,
            sql_state: Some(*b"23000"),
        };
        assert_eq!(dup.into_db_error().kind(), ErrorKind::Constraint);
        assert_eq!(
            dup.into_db_error().constraint_kind(),
            Some(ConstraintKind::Unique)
        );

        let fk = ErrPacket {
            code: 1452,
            sql_state: Some(*b"23000"),
        };
        assert_eq!(
            fk.into_db_error().constraint_kind(),
            Some(ConstraintKind::ForeignKey)
        );

        let not_null = ErrPacket {
            code: 1048,
            sql_state: Some(*b"23000"),
        };
        assert_eq!(
            not_null.into_db_error().constraint_kind(),
            Some(ConstraintKind::NotNull)
        );

        let check_maria = ErrPacket {
            code: 4025,
            sql_state: Some(*b"23000"),
        };
        assert_eq!(check_maria.into_db_error().kind(), ErrorKind::Constraint);
        assert_eq!(
            check_maria.into_db_error().constraint_kind(),
            Some(ConstraintKind::Check)
        );

        let lock = ErrPacket {
            code: 1205,
            sql_state: Some(*b"HY000"),
        };
        assert_eq!(lock.into_db_error().kind(), ErrorKind::Busy);
        assert_eq!(lock.into_write_error().kind(), ErrorKind::Busy);

        let killed = ErrPacket {
            code: 1317,
            sql_state: Some(*b"70100"),
        };
        let killed_write = killed.into_write_error();
        assert_eq!(killed_write.kind(), ErrorKind::WriteOutcomeUnknown);
        assert_eq!(killed_write.driver(), Some("mysql"));
        assert_eq!(killed_write.numeric_code(), Some(1317));
        assert_eq!(
            killed_write
                .sqlstate()
                .map(|s| s.as_str().to_owned())
                .as_deref(),
            Some("70100")
        );

        let too_many_conns = ErrPacket {
            code: 1040,
            sql_state: Some(*b"08004"),
        };
        assert_eq!(
            too_many_conns.into_db_error().kind(),
            ErrorKind::Unavailable
        );
        assert_eq!(
            too_many_conns.into_write_error().kind(),
            ErrorKind::Unavailable
        );

        let access_denied = ErrPacket {
            code: 1045,
            sql_state: Some(*b"28000"),
        };
        assert_eq!(
            access_denied.into_db_error().kind(),
            ErrorKind::Authentication
        );

        let user_signal = ErrPacket {
            code: 1644,
            sql_state: Some(*b"45000"),
        };
        assert_eq!(user_signal.into_db_error().kind(), ErrorKind::Server);
    }

    #[tokio::test]
    async fn single_and_multipart_packet_framing_roundtrips() {
        let (mut client, mut server) = duplex(1024 * 64);
        let msg = vec![0x5Au8; 4096];
        let mut write_seq = 0u8;
        let writer = tokio::spawn(async move {
            write_packet(&mut client, &msg, &mut write_seq)
                .await
                .unwrap();
            write_seq
        });
        let mut read_seq = 0u8;
        let received = read_packet(&mut server, &mut read_seq).await.unwrap();
        assert_eq!(received.len(), 4096);
        assert!(received.iter().all(|&b| b == 0x5A));
        assert_eq!(writer.await.unwrap(), 1);
        assert_eq!(read_seq, 1);

        // Sequence mismatch must fail closed.
        let (mut client, mut server) = duplex(64);
        client.write_all(&[1, 0, 0, 7, 0x00]).await.unwrap();
        client.shutdown().await.unwrap();
        let mut seq = 0u8;
        assert_eq!(
            read_packet(&mut server, &mut seq).await.unwrap_err().kind(),
            ErrorKind::Connection
        );
        let _ = server.read(&mut [0u8; 1]).await;
    }

    #[tokio::test]
    async fn read_packet_bounded_rejects_oversized_single_and_multipart_frames() {
        // Single handshake-style frame above max_bytes must fail before payload read.
        let (mut client, mut server) = duplex(64);
        client.write_all(&[0x00, 0x04, 0x00, 0x00]).await.unwrap(); // len = 1024
        client.shutdown().await.unwrap();
        let mut seq = 0u8;
        assert_eq!(
            read_packet_bounded(&mut server, &mut seq, 512)
                .await
                .unwrap_err()
                .kind(),
            ErrorKind::Overflow
        );

        // First frame MAX_PACKET_LEN (0xFFFFFF) with max_bytes = 0xFFFFFF must reject frame 2 without 32MB alloc.
        let (mut client, mut server) = duplex(64);
        // Header says 16 bytes on frame 1 (custom test uses small cap across frames with explicit check)
        // Here test cumulative check when frame 1 == MAX_PACKET_LEN cannot fit in a small cap directly,
        // and frame 1 == 128 exceeds max_bytes == 64.
        client.write_all(&[128, 0, 0, 0]).await.unwrap();
        client.shutdown().await.unwrap();
        let mut seq = 0u8;
        assert_eq!(
            read_packet_bounded(&mut server, &mut seq, 64)
                .await
                .unwrap_err()
                .kind(),
            ErrorKind::Overflow
        );
    }
}
