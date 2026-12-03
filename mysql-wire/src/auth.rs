//! Authentication scrambles and pure-Rust RFC 3174 SHA-1 for MySQL v10.

use neotales_dbapi::{DbError, ErrorKind};
use sha2::{Digest, Sha256};
use zeroize::Zeroizing;

/// Computes the `mysql_native_password` scramble:
/// `SHA1(password) XOR SHA1(seed || SHA1(SHA1(password)))`.
#[must_use]
pub(crate) fn scramble_native_password(password: &str, seed: &[u8]) -> Zeroizing<Vec<u8>> {
    if password.is_empty() {
        return Zeroizing::new(Vec::new());
    }
    let stage1 = Zeroizing::new(sha1_digest(password.as_bytes()));
    let stage2 = sha1_digest(&stage1[..]);
    let seed_prefix = if seed.len() > 20 { &seed[..20] } else { seed };
    let mut combined = Zeroizing::new(Vec::with_capacity(seed_prefix.len() + 20));
    combined.extend_from_slice(seed_prefix);
    combined.extend_from_slice(&stage2);
    let hash = Zeroizing::new(sha1_digest(&combined));
    let mut out = Zeroizing::new(vec![0u8; 20]);
    for i in 0..20 {
        out[i] = stage1[i] ^ hash[i];
    }
    out
}

/// Computes the `caching_sha2_password` scramble:
/// `XOR(SHA256(password), SHA256(SHA256(SHA256(password)) || seed))`.
#[must_use]
pub(crate) fn scramble_caching_sha2(password: &str, seed: &[u8]) -> Zeroizing<Vec<u8>> {
    if password.is_empty() {
        return Zeroizing::new(Vec::new());
    }
    let stage1 = Zeroizing::new(<[u8; 32]>::from(Sha256::digest(password.as_bytes())));
    let stage2 = Sha256::digest(&stage1[..]);
    let seed_prefix = if seed.len() > 20 { &seed[..20] } else { seed };
    let mut hasher = Sha256::new();
    hasher.update(stage2);
    hasher.update(seed_prefix);
    let hash = Zeroizing::new(<[u8; 32]>::from(hasher.finalize()));
    let mut out = Zeroizing::new(vec![0u8; 32]);
    for i in 0..32 {
        out[i] = stage1[i] ^ hash[i];
    }
    out
}

/// Computes the authentication response for an initial handshake or `AuthSwitchRequest`.
///
/// `mysql_clear_password` fails closed on plaintext connections.
pub(crate) fn auth_response_for_plugin(
    plugin: &str,
    password: Option<&str>,
    seed: &[u8],
    is_tls: bool,
) -> Result<Zeroizing<Vec<u8>>, DbError> {
    let pw = password.unwrap_or("");
    match plugin {
        "mysql_native_password" | "" => Ok(scramble_native_password(pw, seed)),
        "caching_sha2_password" => Ok(scramble_caching_sha2(pw, seed)),
        "mysql_clear_password" => {
            if !is_tls {
                return Err(DbError::new(ErrorKind::Unsupported));
            }
            let mut buf = Zeroizing::new(Vec::with_capacity(pw.len() + 1));
            buf.extend_from_slice(pw.as_bytes());
            buf.push(0);
            Ok(buf)
        }
        _ => Err(DbError::new(ErrorKind::Unsupported)),
    }
}

/// Compact pure-Rust RFC 3174 SHA-1 for `mysql_native_password` handshake scrambles only.
#[allow(clippy::many_single_char_names)]
fn sha1_digest(input: &[u8]) -> [u8; 20] {
    let mut state: [u32; 5] = [
        0x6745_2301,
        0xEFCD_AB89,
        0x98BA_DCFE,
        0x1032_5476,
        0xC3D2_E1F0,
    ];
    let bit_len = (input.len() as u64).wrapping_mul(8);
    let mut msg = input.to_vec();
    msg.push(0x80);
    while msg.len() % 64 != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&bit_len.to_be_bytes());

    let mut schedule = [0u32; 80];
    let (blocks, _) = msg.as_chunks::<64>();
    for block in blocks {
        let (words, _) = block.as_chunks::<4>();
        for (idx, chunk) in words.iter().enumerate() {
            schedule[idx] = u32::from_be_bytes(*chunk);
        }
        for idx in 16..80 {
            schedule[idx] =
                (schedule[idx - 3] ^ schedule[idx - 8] ^ schedule[idx - 14] ^ schedule[idx - 16])
                    .rotate_left(1);
        }
        let [mut a, mut b, mut c, mut d, mut e] = state;
        for (idx, &word) in schedule.iter().enumerate() {
            let (f, k) = match idx {
                0..=19 => ((b & c) | ((!b) & d), 0x5A82_7999u32),
                20..=39 => (b ^ c ^ d, 0x6ED9_EBA1u32),
                40..=59 => ((b & c) | (b & d) | (c & d), 0x8F1B_BCDCu32),
                _ => (b ^ c ^ d, 0xCA62_C1D6u32),
            };
            let temp = a
                .rotate_left(5)
                .wrapping_add(f)
                .wrapping_add(e)
                .wrapping_add(k)
                .wrapping_add(word);
            e = d;
            d = c;
            c = b.rotate_left(30);
            b = a;
            a = temp;
        }
        state[0] = state[0].wrapping_add(a);
        state[1] = state[1].wrapping_add(b);
        state[2] = state[2].wrapping_add(c);
        state[3] = state[3].wrapping_add(d);
        state[4] = state[4].wrapping_add(e);
    }

    let mut out = [0u8; 20];
    for (idx, word) in state.iter().enumerate() {
        out[idx * 4..idx * 4 + 4].copy_from_slice(&word.to_be_bytes());
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn to_hex(bytes: &[u8]) -> String {
        use std::fmt::Write as _;
        let mut s = String::with_capacity(bytes.len() * 2);
        for b in bytes {
            let _ = write!(s, "{b:02x}");
        }
        s
    }

    #[test]
    fn rfc3174_sha1_test_vectors() {
        assert_eq!(
            to_hex(&sha1_digest(b"abc")),
            "a9993e364706816aba3e25717850c26c9cd0d89d"
        );
        assert_eq!(
            to_hex(&sha1_digest(
                b"abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq"
            )),
            "84983e441c3bd26ebaae4aa1f95129e5e54670f1"
        );
    }

    #[test]
    fn empty_password_produces_empty_scrambles() {
        assert!(scramble_native_password("", &[1; 20]).is_empty());
        assert!(scramble_caching_sha2("", &[1; 20]).is_empty());
    }

    #[test]
    fn native_password_scramble_is_deterministic_20_bytes() {
        let seed = b"12345678901234567890";
        let scramble = scramble_native_password("secret", seed);
        assert_eq!(scramble.len(), 20);
        // XORing back with SHA1("secret") yields SHA1(seed || SHA1(SHA1("secret"))).
        let s1 = sha1_digest(b"secret");
        let s2 = sha1_digest(&s1);
        let mut combined = seed.to_vec();
        combined.extend_from_slice(&s2);
        let expected_rhs = sha1_digest(&combined);
        for i in 0..20 {
            assert_eq!(scramble[i] ^ s1[i], expected_rhs[i]);
        }
    }

    #[test]
    fn caching_sha2_scramble_is_deterministic_32_bytes() {
        let seed = b"abcdefghijklmnopqrst";
        let scramble = scramble_caching_sha2("hunter2", seed);
        assert_eq!(scramble.len(), 32);
        let s1 = Sha256::digest(b"hunter2");
        let s2 = Sha256::digest(s1);
        let mut h = Sha256::new();
        h.update(s2);
        h.update(seed);
        let expected_rhs = h.finalize();
        for i in 0..32 {
            assert_eq!(scramble[i] ^ s1[i], expected_rhs[i]);
        }
    }

    #[test]
    fn clear_password_fails_closed_without_tls() {
        let err = auth_response_for_plugin("mysql_clear_password", Some("pw"), b"123", false)
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::Unsupported);
        let ok =
            auth_response_for_plugin("mysql_clear_password", Some("pw"), b"123", true).unwrap();
        assert_eq!(&ok[..], b"pw\0");
    }
}
