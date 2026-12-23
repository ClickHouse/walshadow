//! Columnar frame-of-reference bitpacking of fixed-width index records. A
//! column stores its minimum and bit width, then each value less the minimum
//! at `i * width` bits, so one unaligned load reads any value

/// Encoding of one record field
#[derive(Clone, Copy)]
pub(super) enum Field {
    U8,
    Be16,
    Be32,
    Be64,
    Le32,
    Le64,
}

impl Field {
    /// Byte width and big-endianness
    fn shape(self) -> (usize, bool) {
        match self {
            Self::U8 => (1, true),
            Self::Be16 => (2, true),
            Self::Be32 => (4, true),
            Self::Be64 => (8, true),
            Self::Le32 => (4, false),
            Self::Le64 => (8, false),
        }
    }
}

/// Field at a byte offset of a record
pub(super) type Col = (usize, Field);

pub(super) struct Layout {
    pub(super) rec: usize,
    pub(super) cols: &'static [Col],
    /// Columns stored only for records whose byte at `.0` is `.1`, zero in
    /// the rest
    pub(super) sparse: (usize, u8, &'static [Col]),
}

/// Tail padding so the last value's 16-byte load stays in bounds
const PAD: usize = 16;
/// Column minimum and bit width
const HEAD: usize = 9;
/// Widest value an 8-byte load holds at any bit offset
const NARROW: usize = 57;

fn get(r: &[u8], (at, f): Col) -> u64 {
    let (n, be) = f.shape();
    let mut b = [0; 8];
    if be {
        b[8 - n..].copy_from_slice(&r[at..at + n]);
        u64::from_be_bytes(b)
    } else {
        b[..n].copy_from_slice(&r[at..at + n]);
        u64::from_le_bytes(b)
    }
}

fn pack(out: &mut Vec<u8>, vals: &[u64]) {
    let lo = vals.iter().copied().min().unwrap_or(0);
    let hi = vals.iter().copied().max().unwrap_or(0);
    let w = 64 - (hi - lo).leading_zeros() as usize;
    out.extend_from_slice(&lo.to_le_bytes());
    out.push(w as u8);
    let start = out.len();
    let len = (vals.len() * w).div_ceil(8);
    out.resize(start + len + PAD, 0);
    for (i, v) in vals.iter().enumerate() {
        let bit = i * w;
        let at = start + bit / 8;
        let cell: &mut [u8; 16] = (&mut out[at..at + 16]).try_into().unwrap();
        *cell = (u128::from_le_bytes(*cell) | u128::from(v - lo) << (bit % 8)).to_le_bytes();
    }
    out.truncate(start + len);
}

pub(super) fn encode(rows: &[u8], l: &Layout) -> Vec<u8> {
    let recs = || rows.chunks_exact(l.rec);
    let mut out = ((rows.len() / l.rec) as u32).to_le_bytes().to_vec();
    let mut vals = Vec::with_capacity(rows.len() / l.rec);
    let (tag, want, sparse) = l.sparse;
    for (&c, dense) in l
        .cols
        .iter()
        .map(|c| (c, true))
        .chain(sparse.iter().map(|c| (c, false)))
    {
        vals.clear();
        vals.extend(
            recs()
                .filter(|r| dense || r[tag] == want)
                .map(|r| get(r, c)),
        );
        pack(&mut out, &vals);
    }
    out.resize(out.len() + PAD, 0);
    out
}

/// Records of a block, none when corrupt or above `max` bytes
pub(super) fn decode(data: &[u8], l: &Layout, max: usize) -> Option<Vec<u8>> {
    let n = data
        .first_chunk()
        .map(|n| u32::from_le_bytes(*n) as usize)
        .filter(|n| n * l.rec <= max)?;
    let mut rows = vec![0; n * l.rec];
    let mut at = 4;
    for &c in l.cols {
        unpack(data, &mut at, &mut rows, l.rec, c, None)?;
    }
    let (tag, want, sparse) = l.sparse;
    if !sparse.is_empty() {
        let idx: Vec<u32> = (0..n as u32)
            .filter(|&i| rows[i as usize * l.rec + tag] == want)
            .collect();
        for &c in sparse {
            unpack(data, &mut at, &mut rows, l.rec, c, Some(&idx))?;
        }
    }
    Some(rows)
}

/// Write the column at `*at` into field `c` of the records `idx` names, or
/// of every record
fn unpack(
    data: &[u8],
    at: &mut usize,
    rows: &mut [u8],
    rec: usize,
    (off, f): Col,
    idx: Option<&[u32]>,
) -> Option<()> {
    match f {
        Field::U8 => scatter::<1, true>(data, at, rows, rec, off, idx),
        Field::Be16 => scatter::<2, true>(data, at, rows, rec, off, idx),
        Field::Be32 => scatter::<4, true>(data, at, rows, rec, off, idx),
        Field::Be64 => scatter::<8, true>(data, at, rows, rec, off, idx),
        Field::Le32 => scatter::<4, false>(data, at, rows, rec, off, idx),
        Field::Le64 => scatter::<8, false>(data, at, rows, rec, off, idx),
    }
}

/// Store successive `next` values at `off` of the records `idx` names, or of
/// every record
#[inline(always)]
fn fill<const N: usize>(
    rows: &mut [u8],
    rec: usize,
    off: usize,
    idx: Option<&[u32]>,
    mut next: impl FnMut() -> [u8; N],
) {
    if let Some(idx) = idx {
        for &i in idx {
            let r = i as usize * rec + off;
            rows[r..r + N].copy_from_slice(&next());
        }
    } else {
        for r in rows.chunks_exact_mut(rec) {
            r[off..off + N].copy_from_slice(&next());
        }
    }
}

/// Field width and endianness are constants, so the loop compiles to a
/// fixed-width store per value
#[inline(always)]
fn scatter<const N: usize, const BE: bool>(
    data: &[u8],
    at: &mut usize,
    rows: &mut [u8],
    rec: usize,
    off: usize,
    idx: Option<&[u32]>,
) -> Option<()> {
    let n = idx.map_or(rows.len() / rec, <[u32]>::len);
    let head = data.get(*at..*at + HEAD)?;
    let lo = u64::from_le_bytes(head[..8].try_into().unwrap());
    let w = usize::from(head[8]);
    let len = (n * w).div_ceil(8);
    let col = data
        .get(*at + HEAD..*at + HEAD + len + PAD)
        .filter(|_| w <= 64)?;
    let field = |v: u64| -> [u8; N] {
        let bytes = if BE { v.to_be_bytes() } else { v.to_le_bytes() };
        let src = if BE { &bytes[8 - N..] } else { &bytes[..N] };
        src.try_into().unwrap()
    };
    if w == 0 {
        let v = field(lo);
        fill(rows, rec, off, idx, || v);
    } else {
        let mask = u64::MAX >> (64 - w);
        let mut bit = 0;
        if w <= NARROW {
            fill(rows, rec, off, idx, || {
                let b = bit / 8;
                let x = u64::from_le_bytes(col[b..b + 8].try_into().unwrap()) >> (bit % 8);
                bit += w;
                field((x & mask).wrapping_add(lo))
            });
        } else {
            fill(rows, rec, off, idx, || {
                let b = bit / 8;
                let x = u128::from_le_bytes(col[b..b + 16].try_into().unwrap()) >> (bit % 8);
                bit += w;
                field((x as u64 & mask).wrapping_add(lo))
            });
        }
    }
    *at += HEAD + len;
    Some(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const L: Layout = Layout {
        rec: 24,
        cols: &[
            (0, Field::U8),
            (1, Field::Be16),
            (3, Field::Be32),
            (7, Field::Be64),
        ],
        sparse: (0, 1, &[(15, Field::Le32), (19, Field::Le32)]),
    };
    const WIDE: Layout = Layout {
        rec: 9,
        cols: &[(0, Field::U8), (1, Field::Le64)],
        sparse: (0, 1, &[]),
    };

    fn rec(tag: u8, a: u16, b: u32, c: u64, d: u32, e: u32) -> Vec<u8> {
        let (d, e) = if tag == 1 { (d, e) } else { (0, 0) };
        let mut r = vec![tag];
        r.extend_from_slice(&a.to_be_bytes());
        r.extend_from_slice(&b.to_be_bytes());
        r.extend_from_slice(&c.to_be_bytes());
        r.extend_from_slice(&d.to_le_bytes());
        r.extend_from_slice(&e.to_le_bytes());
        r.push(0);
        r
    }

    /// Sparse columns skip other tags, full 64-bit spans and empty blocks
    /// survive
    #[test]
    fn round_trips() {
        let rows: Vec<u8> = (0..300u32)
            .flat_map(|i| {
                rec(
                    u8::from(i % 3 == 0) + 1,
                    i as u16,
                    i * 7,
                    u64::from(i) << 40,
                    i,
                    5,
                )
            })
            .collect();
        let packed = encode(&rows, &L);
        assert!(packed.len() < rows.len() / 2);
        assert_eq!(decode(&packed, &L, rows.len()).unwrap(), rows);
        let deaths = [rec(2, 1, 2, 3, 0, 0), rec(2, 1, 2, 4, 0, 0)].concat();
        assert_eq!(decode(&encode(&deaths, &L), &L, 64).unwrap(), deaths);
        let wide: Vec<u8> = [0, u64::MAX, 1]
            .iter()
            .flat_map(|v| [&[1][..], &v.to_le_bytes()].concat())
            .collect();
        assert_eq!(decode(&encode(&wide, &WIDE), &WIDE, 64).unwrap(), wide);
        assert_eq!(decode(&encode(&[], &L), &L, 0).unwrap(), Vec::<u8>::new());
    }

    #[test]
    fn round_trips_every_width() {
        for w in 0..=64 {
            let top = u64::MAX.checked_shr(64 - w).unwrap_or(0);
            let rows: Vec<u8> = (0..17)
                .flat_map(|i| [&[1][..], &(top - top / 16 * i).to_le_bytes()].concat())
                .chain([1, 0, 0, 0, 0, 0, 0, 0, 0])
                .collect();
            let packed = encode(&rows, &WIDE);
            assert_eq!(decode(&packed, &WIDE, rows.len()).unwrap(), rows, "{w}");
        }
    }

    #[test]
    fn refuses_corrupt_blocks() {
        let rows = [rec(1, 1, 2, 3, 4, 5), rec(1, 6, 7, 8, 9, 10)].concat();
        let packed = encode(&rows, &L);
        let mut wide = packed.clone();
        wide[4 + 8] = 65;
        for bad in [&packed[..2], &packed[..packed.len() - 1], &wide[..]] {
            assert_eq!(decode(bad, &L, rows.len()), None);
        }
        assert_eq!(decode(&packed, &L, rows.len() - 1), None);
    }
}
