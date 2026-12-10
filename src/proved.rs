//! The byte and integer work of the key layout, kept free of strings, closures and floats so
//! Charon and Aeneas translate it to Lean, where `proofs/` proves it. Uses nothing outside core
//! and alloc: `proofs/check.sh` translates this file alone.

const ESCAPE: u8 = b'%';
pub(crate) const SEP: u8 = b'#';

/// The shard of `shards` (at least 1) that holds the id `bytes`: FNV-1a (64 bit) of them.
pub fn shard(bytes: &[u8], shards: u16) -> u16 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    let mut i = 0;
    while i < bytes.len() {
        hash = (hash ^ bytes[i] as u64).wrapping_mul(0x0100_0000_01b3);
        i += 1;
    }
    (hash % shards as u64) as u16
}

/// A float's bits in an order that is its numeric order (sign and magnitude), `-0.0` aside.
pub fn float_order(bits: u64) -> u64 {
    // Negative floats' bits run against their order, so flip them all; for the others the
    // sign bit alone, which maps two's complement order onto unsigned order.
    if bits >> 63 == 1 {
        !bits
    } else {
        bits ^ 0x8000_0000_0000_0000
    }
}

/// `id` with `%` as `%25` and `#` as `%23`, so it holds no separator.
pub fn escape(id: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(id.len());
    let mut i = 0;
    while i < id.len() {
        let b = id[i];
        if b == ESCAPE || b == SEP {
            out.push(ESCAPE);
            out.push(b'2');
            out.push(if b == ESCAPE { b'5' } else { b'3' });
        } else {
            out.push(b);
        }
        i += 1;
    }
    out
}

/// The id [`escape`] made `text` from; `None` if no id escapes to it.
pub fn unescape(text: &[u8]) -> Option<Vec<u8>> {
    let mut out = Vec::with_capacity(text.len());
    let mut i = 0;
    while i < text.len() {
        let b = text[i];
        if b == SEP {
            return None;
        }
        if b == ESCAPE {
            if text.len() - i < 3 || text[i + 1] != b'2' {
                return None;
            }
            let c = text[i + 2];
            if c == b'5' {
                out.push(ESCAPE);
            } else if c == b'3' {
                out.push(SEP);
            } else {
                return None;
            }
            i += 3;
        } else {
            out.push(b);
            i += 1;
        }
    }
    Some(out)
}

/// The lower-case base-36 digit of `d` (below 36).
fn digit(d: u8) -> u8 {
    if d < 10 { b'0' + d } else { b'a' + (d - 10) }
}

/// A tree path component: `ordinal`'s base-36 digits, most significant first, led by their
/// count. Components sort as their ordinals and none is a prefix of another.
pub fn component(ordinal: u64) -> Vec<u8> {
    let mut digits = Vec::new();
    let mut n = ordinal;
    loop {
        digits.push(digit((n % 36) as u8));
        n /= 36;
        if n == 0 {
            break;
        }
    }
    let mut out = Vec::new();
    out.push(digit(digits.len() as u8));
    let mut i = digits.len();
    while i > 0 {
        i -= 1;
        out.push(digits[i]);
    }
    out
}
