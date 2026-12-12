//! Authentication scrambles and pure-Rust RFC 3174 SHA-1 for MySQL v10.

use neotales_dbapi::{DbError, ErrorKind};
use sha2::{Digest, Sha256};
use zeroize::{Zeroize, Zeroizing};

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
    msg.zeroize();
    schedule.zeroize();

    let mut out = [0u8; 20];
    for (idx, word) in state.iter().enumerate() {
        out[idx * 4..idx * 4 + 4].copy_from_slice(&word.to_be_bytes());
    }
    state.zeroize();
    out
}

/// Encrypts `password\0 XOR seed` using MySQL's `caching_sha2_password` RSAES-OAEP-SHA1 scheme
/// against the server's PEM-encoded `SubjectPublicKeyInfo` RSA public key.
pub(crate) fn encrypt_caching_sha2_rsa(
    pem: &[u8],
    password: &str,
    seed: &[u8],
) -> Result<Vec<u8>, DbError> {
    if seed.is_empty() {
        return Err(DbError::new(ErrorKind::Unsupported));
    }
    let der = parse_pem_public_key(pem)?;
    let (n_bytes, e_bytes) = parse_spki_rsa_public_key(&der)?;
    // Require 1024..=8192-bit RSA key with odd modulus and odd e >= 3.
    let k = n_bytes.len();
    if !(128..=1024).contains(&k) || (n_bytes[k - 1] & 1) == 0 {
        return Err(DbError::new(ErrorKind::Unsupported));
    }
    if e_bytes.is_empty() || e_bytes.len() > 8 || (e_bytes[e_bytes.len() - 1] & 1) == 0 {
        return Err(DbError::new(ErrorKind::Unsupported));
    }
    let e_val = u64_from_be_bytes(&e_bytes)?;
    if e_val < 3 {
        return Err(DbError::new(ErrorKind::Unsupported));
    }

    let pw = password.as_bytes();
    let mut xored = Zeroizing::new(Vec::with_capacity(pw.len() + 1));
    xored.extend_from_slice(pw);
    xored.push(0);
    for (idx, byte) in xored.iter_mut().enumerate() {
        *byte ^= seed[idx % seed.len()];
    }

    let em = oaep_sha1_encode(&xored, k)?;
    let n_limbs = BigUint::from_be_bytes(&n_bytes);
    let m_limbs = BigUint::from_be_bytes(&em);
    let c_limbs = m_limbs.mod_pow(&BigUint::from_u64(e_val), &n_limbs);
    Ok(c_limbs.to_be_bytes_padded(k))
}

fn parse_pem_public_key(pem: &[u8]) -> Result<Vec<u8>, DbError> {
    let trimmed = pem.strip_suffix(&[0]).unwrap_or(pem);
    let text = std::str::from_utf8(trimmed).map_err(|_| DbError::new(ErrorKind::Unsupported))?;
    let begin = "-----BEGIN PUBLIC KEY-----";
    let end = "-----END PUBLIC KEY-----";
    let start_idx = text
        .find(begin)
        .ok_or_else(|| DbError::new(ErrorKind::Unsupported))?
        + begin.len();
    let end_idx = text[start_idx..]
        .find(end)
        .ok_or_else(|| DbError::new(ErrorKind::Unsupported))?
        + start_idx;
    decode_base64(&text[start_idx..end_idx])
}

fn decode_base64(input: &str) -> Result<Vec<u8>, DbError> {
    let mut cleaned = Vec::with_capacity(input.len());
    for byte in input.bytes() {
        if !byte.is_ascii_whitespace() {
            cleaned.push(byte);
        }
    }
    if !cleaned.len().is_multiple_of(4) || cleaned.is_empty() {
        return Err(DbError::new(ErrorKind::Unsupported));
    }
    let mut out = Vec::with_capacity((cleaned.len() / 4) * 3);
    let (chunks, _) = cleaned.as_chunks::<4>();
    for (idx, chunk) in chunks.iter().enumerate() {
        let is_last = (idx + 1) * 4 == cleaned.len();
        let mut vals = [0u8; 4];
        let mut pad = 0usize;
        for (j, &b) in chunk.iter().enumerate() {
            if b == b'=' {
                if !is_last || j < 2 {
                    return Err(DbError::new(ErrorKind::Unsupported));
                }
                pad += 1;
                vals[j] = 0;
            } else {
                if pad > 0 {
                    return Err(DbError::new(ErrorKind::Unsupported));
                }
                vals[j] = match b {
                    b'A'..=b'Z' => b - b'A',
                    b'a'..=b'z' => b - b'a' + 26,
                    b'0'..=b'9' => b - b'0' + 52,
                    b'+' => 62,
                    b'/' => 63,
                    _ => return Err(DbError::new(ErrorKind::Unsupported)),
                };
            }
        }
        out.push((vals[0] << 2) | (vals[1] >> 4));
        if pad < 2 {
            out.push((vals[1] << 4) | (vals[2] >> 2));
        }
        if pad == 0 {
            out.push((vals[2] << 6) | vals[3]);
        }
    }
    Ok(out)
}

fn parse_spki_rsa_public_key(der: &[u8]) -> Result<(Vec<u8>, Vec<u8>), DbError> {
    const RSA_ENCRYPTION_OID: &[u8] = &[0x2A, 0x86, 0x48, 0x86, 0xF7, 0x0D, 0x01, 0x01, 0x01];
    let spki = expect_exact_tlv(der, 0x30)?;
    let (alg_bytes, rest) = read_tlv(spki, 0x30)?;
    let (oid_bytes, alg_rest) = read_tlv(alg_bytes, 0x06)?;
    if oid_bytes != RSA_ENCRYPTION_OID {
        return Err(DbError::new(ErrorKind::Unsupported));
    }
    if !alg_rest.is_empty() {
        let (null_bytes, rem) = read_tlv(alg_rest, 0x05)?;
        if !null_bytes.is_empty() || !rem.is_empty() {
            return Err(DbError::new(ErrorKind::Unsupported));
        }
    }
    let bit_string = expect_exact_tlv(rest, 0x03)?;
    if bit_string.first() != Some(&0x00) {
        return Err(DbError::new(ErrorKind::Unsupported));
    }
    let rsa_pub = expect_exact_tlv(&bit_string[1..], 0x30)?;
    let (n_raw, e_part) = read_tlv(rsa_pub, 0x02)?;
    let e_raw = expect_exact_tlv(e_part, 0x02)?;
    let n = trim_positive_asn1_int(n_raw)?;
    let e = trim_positive_asn1_int(e_raw)?;
    Ok((n, e))
}

fn expect_exact_tlv(input: &[u8], expected_tag: u8) -> Result<&[u8], DbError> {
    let (content, rest) = read_tlv(input, expected_tag)?;
    if !rest.is_empty() {
        return Err(DbError::new(ErrorKind::Unsupported));
    }
    Ok(content)
}

fn read_tlv(input: &[u8], expected_tag: u8) -> Result<(&[u8], &[u8]), DbError> {
    let (&tag, after_tag) = input
        .split_first()
        .ok_or_else(|| DbError::new(ErrorKind::Unsupported))?;
    if tag != expected_tag {
        return Err(DbError::new(ErrorKind::Unsupported));
    }
    let (&len_byte, after_len_byte) = after_tag
        .split_first()
        .ok_or_else(|| DbError::new(ErrorKind::Unsupported))?;
    let (len, content_start) = if len_byte < 0x80 {
        (usize::from(len_byte), after_len_byte)
    } else {
        let count = usize::from(len_byte & 0x7F);
        if count == 0 || count > 4 || after_len_byte.len() < count {
            return Err(DbError::new(ErrorKind::Unsupported));
        }
        let (len_bytes, rest) = after_len_byte.split_at(count);
        if len_bytes[0] == 0 {
            return Err(DbError::new(ErrorKind::Unsupported));
        }
        let mut len = 0usize;
        for &b in len_bytes {
            len = (len << 8) | usize::from(b);
        }
        if len < 0x80 {
            return Err(DbError::new(ErrorKind::Unsupported));
        }
        (len, rest)
    };
    if content_start.len() < len {
        return Err(DbError::new(ErrorKind::Unsupported));
    }
    Ok(content_start.split_at(len))
}

fn trim_positive_asn1_int(raw: &[u8]) -> Result<Vec<u8>, DbError> {
    if raw.is_empty() || (raw[0] & 0x80) != 0 {
        return Err(DbError::new(ErrorKind::Unsupported));
    }
    let trimmed = if raw.len() > 1 && raw[0] == 0x00 {
        if (raw[1] & 0x80) == 0 {
            return Err(DbError::new(ErrorKind::Unsupported));
        }
        &raw[1..]
    } else {
        raw
    };
    if trimmed.is_empty() || trimmed[0] == 0 {
        return Err(DbError::new(ErrorKind::Unsupported));
    }
    Ok(trimmed.to_vec())
}

fn u64_from_be_bytes(bytes: &[u8]) -> Result<u64, DbError> {
    if bytes.is_empty() || bytes.len() > 8 {
        return Err(DbError::new(ErrorKind::Unsupported));
    }
    let mut val = 0u64;
    for &b in bytes {
        val = (val << 8) | u64::from(b);
    }
    Ok(val)
}

fn oaep_sha1_encode(msg: &[u8], k: usize) -> Result<Zeroizing<Vec<u8>>, DbError> {
    const H_LEN: usize = 20;
    let max_msg_len = k
        .checked_sub(2 * H_LEN + 2)
        .ok_or_else(|| DbError::new(ErrorKind::Unsupported))?;
    if msg.len() > max_msg_len {
        return Err(DbError::new(ErrorKind::InvalidArgument));
    }
    let db_len = k - H_LEN - 1;
    let mut db = Zeroizing::new(vec![0u8; db_len]);
    let l_hash = sha1_digest(b"");
    db[..H_LEN].copy_from_slice(&l_hash);
    let ps_len = db_len - msg.len() - 1;
    db[ps_len] = 0x01;
    db[ps_len + 1..].copy_from_slice(msg);

    let mut seed = Zeroizing::new([0u8; H_LEN]);
    getrandom::fill(&mut *seed).map_err(|_| DbError::new(ErrorKind::Connection))?;

    let db_mask = mgf1_sha1(&*seed, db_len);
    for (b, m) in db.iter_mut().zip(db_mask.iter()) {
        *b ^= *m;
    }

    let seed_mask = mgf1_sha1(&db, H_LEN);
    let mut masked_seed = Zeroizing::new([0u8; H_LEN]);
    for i in 0..H_LEN {
        masked_seed[i] = seed[i] ^ seed_mask[i];
    }

    let mut em = Zeroizing::new(Vec::with_capacity(k));
    em.push(0x00);
    em.extend_from_slice(&*masked_seed);
    em.extend_from_slice(&db);
    Ok(em)
}

fn mgf1_sha1(seed: &[u8], out_len: usize) -> Zeroizing<Vec<u8>> {
    let mut out = Zeroizing::new(Vec::with_capacity(out_len));
    let mut buf = Zeroizing::new(Vec::with_capacity(seed.len() + 4));
    buf.extend_from_slice(seed);
    buf.extend_from_slice(&[0u8; 4]);
    let mut counter = 0u32;
    while out.len() < out_len {
        buf[seed.len()..].copy_from_slice(&counter.to_be_bytes());
        let digest = Zeroizing::new(sha1_digest(&buf));
        let take = (out_len - out.len()).min(digest.len());
        out.extend_from_slice(&digest[..take]);
        counter = counter.wrapping_add(1);
    }
    out
}

/// Minimal little-endian `u64`-limb unsigned integer supporting RSA modular exponentiation.
#[derive(Clone, Eq, PartialEq)]
struct BigUint {
    limbs: Vec<u64>,
}

impl Drop for BigUint {
    fn drop(&mut self) {
        self.limbs.zeroize();
    }
}

impl BigUint {
    fn from_u64(val: u64) -> Self {
        if val == 0 {
            Self { limbs: Vec::new() }
        } else {
            Self { limbs: vec![val] }
        }
    }

    fn from_be_bytes(bytes: &[u8]) -> Self {
        let mut limbs = Vec::with_capacity(bytes.len().div_ceil(8));
        for chunk in bytes.rchunks(8) {
            let mut val = 0u64;
            for &b in chunk {
                val = (val << 8) | u64::from(b);
            }
            limbs.push(val);
        }
        let mut res = Self { limbs };
        res.trim();
        res
    }

    fn to_be_bytes_padded(&self, len: usize) -> Vec<u8> {
        let mut out = vec![0u8; len];
        for (i, &limb) in self.limbs.iter().enumerate() {
            let be = Zeroizing::new(limb.to_be_bytes());
            let base_end = len.saturating_sub(i * 8);
            if base_end == 0 {
                break;
            }
            let base_start = len.saturating_sub((i + 1) * 8);
            let count = base_end - base_start;
            out[base_start..base_end].copy_from_slice(&be[8 - count..]);
        }
        out
    }

    fn trim(&mut self) {
        while self.limbs.last() == Some(&0) {
            self.limbs.pop();
        }
    }

    fn bit_len(&self) -> usize {
        match self.limbs.last() {
            None => 0,
            Some(&top) => (self.limbs.len() - 1) * 64 + (64 - top.leading_zeros() as usize),
        }
    }

    fn get_bit(&self, bit: usize) -> bool {
        let limb = bit / 64;
        let offset = bit % 64;
        self.limbs
            .get(limb)
            .is_some_and(|&w| ((w >> offset) & 1) != 0)
    }

    fn cmp_val(&self, other: &Self) -> std::cmp::Ordering {
        match self.limbs.len().cmp(&other.limbs.len()) {
            std::cmp::Ordering::Equal => {}
            ord => return ord,
        }
        for i in (0..self.limbs.len()).rev() {
            match self.limbs[i].cmp(&other.limbs[i]) {
                std::cmp::Ordering::Equal => {}
                ord => return ord,
            }
        }
        std::cmp::Ordering::Equal
    }

    fn shl1_add_bit(&mut self, bit: bool) {
        let mut carry = u64::from(bit);
        for w in &mut self.limbs {
            let next_carry = *w >> 63;
            *w = (*w << 1) | carry;
            carry = next_carry;
        }
        if carry != 0 {
            self.limbs.push(carry);
        }
    }

    #[allow(clippy::cast_possible_truncation)] // Masked/bounded to 64-bit limb arithmetic.
    fn sub_assign(&mut self, rhs: &Self) {
        let mut borrow = 0u128;
        for i in 0..self.limbs.len() {
            let a = u128::from(self.limbs[i]);
            let b = u128::from(rhs.limbs.get(i).copied().unwrap_or(0)) + borrow;
            if a >= b {
                self.limbs[i] = (a - b) as u64;
                borrow = 0;
            } else {
                self.limbs[i] = ((1u128 << 64) + a - b) as u64;
                borrow = 1;
            }
        }
        self.trim();
    }

    #[allow(clippy::cast_possible_truncation)] // Low/high 64-bit split of u128 limb product.
    fn mul(&self, rhs: &Self) -> Self {
        if self.limbs.is_empty() || rhs.limbs.is_empty() {
            return Self::from_u64(0);
        }
        let mut out = vec![0u64; self.limbs.len() + rhs.limbs.len()];
        for (i, &a) in self.limbs.iter().enumerate() {
            let mut carry = 0u128;
            for (j, &b) in rhs.limbs.iter().enumerate() {
                let prod = u128::from(a) * u128::from(b) + u128::from(out[i + j]) + carry;
                out[i + j] = prod as u64;
                carry = prod >> 64;
            }
            out[i + rhs.limbs.len()] = carry as u64;
        }
        let mut res = Self { limbs: out };
        res.trim();
        res
    }

    fn rem(&self, modulus: &Self) -> Self {
        if self.cmp_val(modulus) == std::cmp::Ordering::Less {
            return self.clone();
        }
        let mut r = Self::from_u64(0);
        for bit in (0..self.bit_len()).rev() {
            r.shl1_add_bit(self.get_bit(bit));
            if r.cmp_val(modulus) != std::cmp::Ordering::Less {
                r.sub_assign(modulus);
            }
        }
        r
    }

    fn mod_pow(&self, exp: &Self, modulus: &Self) -> Self {
        let mut base = self.rem(modulus);
        let mut acc = Self::from_u64(1);
        for bit in 0..exp.bit_len() {
            if exp.get_bit(bit) {
                acc = acc.mul(&base).rem(modulus);
            }
            if bit + 1 < exp.bit_len() {
                base = base.mul(&base).rem(modulus);
            }
        }
        acc
    }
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

    const TEST_RSA_PUB_PEM: &[u8] = b"-----BEGIN PUBLIC KEY-----\n\
MIGfMA0GCSqGSIb3DQEBAQUAA4GNADCBiQKBgQCEAAAAAAAAAAAAAAAAAAAAAAAA\n\
AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAIa8AAA\n\
AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA\n\
AAAAAAAAAAAAAAA+bQIDAQAB\n\
-----END PUBLIC KEY-----\n";

    const TEST_RSA_PRIV_D_HEX: &str = "\
49848a7b75848a7b75848a7b75848a7b75848a7b75848a7b75848a7b75848a7b\
75848a7b75848a7b75848a7b75848a7b75848a7b75848a7b75848a7b75848ba6\
d230adcf5230adcf5230adcf5230adcf5230adcf5230adcf5230adcf5230adcf\
5230adcf5230adcf5230adcf5230adcf5230adcf5230adcf5230adcf5230cee1";

    fn from_hex(hex: &str) -> Vec<u8> {
        let (chunks, _) = hex.as_bytes().as_chunks::<2>();
        chunks
            .iter()
            .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
            .collect()
    }

    fn oaep_sha1_decrypt_verify(em: &[u8]) -> Vec<u8> {
        assert_eq!(em[0], 0x00);
        let masked_seed = &em[1..21];
        let masked_db = &em[21..];
        let seed_mask = mgf1_sha1(masked_db, 20);
        let mut seed = [0u8; 20];
        for i in 0..20 {
            seed[i] = masked_seed[i] ^ seed_mask[i];
        }
        let db_mask = mgf1_sha1(&seed, masked_db.len());
        let mut db = Vec::with_capacity(masked_db.len());
        for i in 0..masked_db.len() {
            db.push(masked_db[i] ^ db_mask[i]);
        }
        assert_eq!(&db[..20], &sha1_digest(b""));
        let sep_idx = 20 + db[20..].iter().position(|&b| b != 0).unwrap();
        assert_eq!(db[sep_idx], 0x01);
        db[sep_idx + 1..].to_vec()
    }

    #[test]
    fn caching_sha2_rsa_oaep_round_trips_with_private_key() {
        let seed = b"0123456789abcdefghij";
        let password = "my-secret-password";
        let cipher = encrypt_caching_sha2_rsa(TEST_RSA_PUB_PEM, password, seed).unwrap();
        assert_eq!(cipher.len(), 128);

        let der = parse_pem_public_key(TEST_RSA_PUB_PEM).unwrap();
        let (n_bytes, _) = parse_spki_rsa_public_key(&der).unwrap();
        let d_bytes = from_hex(TEST_RSA_PRIV_D_HEX);

        let c_big = BigUint::from_be_bytes(&cipher);
        let d_big = BigUint::from_be_bytes(&d_bytes);
        let n_big = BigUint::from_be_bytes(&n_bytes);
        let em = c_big.mod_pow(&d_big, &n_big).to_be_bytes_padded(128);
        let recovered_xor = oaep_sha1_decrypt_verify(&em);

        let mut expected = password.as_bytes().to_vec();
        expected.push(0);
        for (i, b) in expected.iter_mut().enumerate() {
            *b ^= seed[i % seed.len()];
        }
        assert_eq!(recovered_xor, expected);
    }

    #[test]
    fn caching_sha2_rsa_rejects_malformed_or_small_keys() {
        assert_eq!(
            encrypt_caching_sha2_rsa(b"not a pem", "pw", b"123")
                .unwrap_err()
                .kind(),
            ErrorKind::Unsupported
        );
        assert_eq!(
            encrypt_caching_sha2_rsa(TEST_RSA_PUB_PEM, "pw", b"")
                .unwrap_err()
                .kind(),
            ErrorKind::Unsupported
        );
        // Message longer than 128 - 42 = 86 bytes fails cleanly.
        let long_pw = "a".repeat(90);
        assert_eq!(
            encrypt_caching_sha2_rsa(TEST_RSA_PUB_PEM, &long_pw, b"seed")
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidArgument
        );
    }
}
