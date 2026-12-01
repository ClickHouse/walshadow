//! Append-only log of checksummed batches, and the manifest naming live runs

use std::fs::File;
use std::io::{self, BufReader, Read};
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::Arc;

use foldhash::HashMap;

use super::index::{Body, Branch, Meta, Op, Plan, Tid, branch, file_of, offset_of};
use super::run::corrupt;
use crate::manifest::SourceIdentity;
use crate::pos::{Floor, Pos};
use crate::toast::fetched::FetchedValue;
use crate::toast::{ChunkAssembler, ChunkStoreError, ToastRow};

/// Batch header fields are signature, nonzero body length and
/// CRC32C of the length and body.
const BATCH_HEAD: usize = 12;
const BATCH_MAGIC: u32 = 0x7462_6c32;
/// Entry header: kind, db, rel, blk, off, id, seq, lsn, body length
const HEAD: usize = 35;
const MANIFEST_MAGIC: &[u8; 4] = b"TOAD";
const MANIFEST_VERSION: u16 = 0;
const MANIFEST_HEAD: usize = 22;
const STAMP: usize = 28;
/// Coalesce reads across gaps up to this many bytes
const READ_GAP: u64 = 4096;

/// Log entry. A chunk with value ID 0 is a slot death
pub(super) enum Entry<'a> {
    Chunk(&'a ToastRow),
    Register {
        db: u32,
        rel: u32,
    },
    Truncate {
        db: u32,
        rel: u32,
    },
    TruncateAt {
        db: u32,
        rel: u32,
        lsn: u64,
    },
    Cover {
        source: &'a SourceIdentity,
        floor: Pos<Floor>,
    },
    /// Value entry of a birth a merge dropped
    Unlink {
        tid: Tid,
        generation: u32,
        id: u32,
        seq: u32,
        lsn: u64,
    },
    /// Release floor
    Done(u64),
    /// Log file whose live bodies moved to later files
    Forget(u32),
}

const CHUNK: u8 = 0;
const REGISTER: u8 = 1;
const TRUNCATE: u8 = 2;
const COVER: u8 = 3;
const TRUNCATE_AT: u8 = 4;
const UNLINK: u8 = 5;
const DONE: u8 = 6;
const FORGET: u8 = 7;

fn u16_at(b: &[u8], i: usize) -> u16 {
    u16::from_le_bytes([b[i], b[i + 1]])
}

fn u32_at(b: &[u8], i: usize) -> u32 {
    u32::from_le_bytes(b[i..i + 4].try_into().unwrap())
}

fn u64_at(b: &[u8], i: usize) -> u64 {
    u64::from_le_bytes(b[i..i + 8].try_into().unwrap())
}

fn encode_stamp(buf: &mut Vec<u8>, branch: Branch, floor: u64) {
    buf.extend_from_slice(&branch.0.to_le_bytes());
    buf.extend_from_slice(&branch.1.to_le_bytes());
    buf.extend_from_slice(&branch.2.to_le_bytes());
    buf.extend_from_slice(&floor.to_le_bytes());
}

fn decode_stamp(b: &[u8]) -> (Branch, u64) {
    ((u64_at(b, 0), u32_at(b, 8), u64_at(b, 12)), u64_at(b, 20))
}

fn head(buf: &mut Vec<u8>, kind: u8, t: Tid, id: u32, seq: u32, lsn: u64, body: &[u8]) {
    buf.push(kind);
    for v in [t.0, t.1, t.2] {
        buf.extend_from_slice(&v.to_le_bytes());
    }
    buf.extend_from_slice(&t.3.to_le_bytes());
    for v in [id, seq] {
        buf.extend_from_slice(&v.to_le_bytes());
    }
    buf.extend_from_slice(&lsn.to_le_bytes());
    buf.extend_from_slice(&(body.len() as u32).to_le_bytes());
    buf.extend_from_slice(body);
}

fn encode(buf: &mut Vec<u8>, e: &Entry<'_>) {
    let rel = |kind, db, rel, lsn| (kind, (db, rel, 0, 0), 0, 0, lsn, &[][..]);
    let gen_bytes;
    let (kind, t, id, seq, lsn, body) = match *e {
        Entry::Chunk(r) => (
            CHUNK,
            (r.db_oid, r.toast_relid, r.blkno, r.offnum),
            r.chunk_id,
            r.chunk_seq,
            r.lsn,
            &r.chunk_data[..],
        ),
        Entry::Cover { source, floor } => {
            buf.push(COVER);
            encode_stamp(buf, branch(source), floor.get());
            buf.extend_from_slice(&[0; HEAD - 1 - STAMP]);
            return;
        }
        Entry::Register { db, rel: r } => rel(REGISTER, db, r, 0),
        Entry::Truncate { db, rel: r } => rel(TRUNCATE, db, r, 0),
        Entry::TruncateAt { db, rel: r, lsn } => rel(TRUNCATE_AT, db, r, lsn),
        Entry::Unlink {
            tid,
            generation,
            id,
            seq,
            lsn,
        } => {
            gen_bytes = generation.to_le_bytes();
            (UNLINK, tid, id, seq, lsn, &gen_bytes[..])
        }
        Entry::Done(floor) => rel(DONE, 0, 0, floor),
        Entry::Forget(file) => rel(FORGET, file, 0, 0),
    };
    head(buf, kind, t, id, seq, lsn, body);
}

/// Index operation of an appended entry, taking a chunk's body address
/// from `ats`
pub(super) fn op(e: &Entry<'_>, ats: &mut impl Iterator<Item = u64>) -> Op {
    match *e {
        Entry::Chunk(r) => Op::Chunk {
            tid: (r.db_oid, r.toast_relid, r.blkno, r.offnum),
            id: r.chunk_id,
            seq: r.chunk_seq,
            lsn: r.lsn,
            body: Body {
                at: ats.next().expect("address per chunk"),
                len: r.chunk_data.len() as u32,
                crc: crc32c::crc32c(&r.chunk_data),
            },
        },
        Entry::Register { db, rel } => Op::Register(db, rel),
        Entry::Truncate { db, rel } => Op::Truncate(db, rel),
        Entry::TruncateAt { db, rel, lsn } => Op::TruncateAt(db, rel, lsn),
        Entry::Cover { source, floor } => Op::Cover(branch(source), floor.get()),
        Entry::Unlink {
            tid,
            generation,
            id,
            seq,
            lsn,
        } => Op::Unlink {
            tid,
            generation,
            id,
            seq,
            lsn,
        },
        Entry::Done(floor) => Op::Done(floor),
        Entry::Forget(file) => Op::Forget(file),
    }
}

fn batch_crc(len: [u8; 4], body: &[u8]) -> u32 {
    crc32c::crc32c_append(crc32c::crc32c(&len), body)
}

/// Append a batch and return the log address of each chunk's data.
/// Skip empty batches. Sync separately to make writes durable.
pub(super) fn append(file: &File, len: &mut u64, entries: &[Entry<'_>]) -> io::Result<Vec<u64>> {
    if entries.is_empty() {
        return Ok(Vec::new());
    }
    let mut buf = vec![0; BATCH_HEAD];
    let mut ats = Vec::with_capacity(entries.len());
    for e in entries {
        encode(&mut buf, e);
        if let Entry::Chunk(r) = e {
            ats.push(*len + (buf.len() - r.chunk_data.len()) as u64);
        }
    }
    let body = ((buf.len() - BATCH_HEAD) as u32).to_le_bytes();
    let crc = batch_crc(body, &buf[BATCH_HEAD..]);
    buf[..4].copy_from_slice(&BATCH_MAGIC.to_le_bytes());
    buf[4..8].copy_from_slice(&body);
    buf[8..12].copy_from_slice(&crc.to_le_bytes());
    file.write_all_at(&buf, offset_of(*len))?;
    *len += buf.len() as u64;
    Ok(ats)
}

pub(super) struct Scanned {
    /// Position after the last intact batch
    pub(super) end: u64,
    /// Why replay stopped early, if it did
    pub(super) broken: Option<String>,
}

/// Read complete, valid batches between `from` and `end`. Stop at the first
/// invalid batch. Callers check whether the intact log covers their restart
/// position, since a partial write and corruption can look the same.
pub(super) fn scan(
    file: &File,
    from: u64,
    end: u64,
    mut visit: impl FnMut(Op),
) -> io::Result<Scanned> {
    let mut r = BufReader::with_capacity(4 << 20, file);
    io::Seek::seek(&mut r, io::SeekFrom::Start(offset_of(from)))?;
    let mut pos = from;
    let mut head = [0u8; BATCH_HEAD];
    let mut body = Vec::new();
    let mut ops = Vec::new();
    let broken = loop {
        let left = end - pos;
        if left == 0 {
            break None;
        }
        if left < BATCH_HEAD as u64 {
            break Some("incomplete batch header".into());
        }
        r.read_exact(&mut head)?;
        let len = u32_at(&head, 4);
        if u32_at(&head, 0) != BATCH_MAGIC {
            break Some("invalid batch signature".into());
        }
        if len == 0 || u64::from(len) > left - BATCH_HEAD as u64 {
            break Some(format!("invalid batch body length {len}"));
        }
        body.resize(len as usize, 0);
        r.read_exact(&mut body)?;
        if batch_crc(head[4..8].try_into().unwrap(), &body) != u32_at(&head, 8) {
            break Some("batch checksum mismatch".into());
        }
        let base = pos + BATCH_HEAD as u64;
        if let Err(why) = decode_batch(&body, base, &mut ops) {
            break Some(why);
        }
        ops.drain(..).for_each(&mut visit);
        pos = base + u64::from(len);
    };
    Ok(Scanned {
        end: pos,
        broken: broken.map(|why| format!("{why} at {}", offset_of(pos))),
    })
}

fn decode_batch(body: &[u8], base: u64, ops: &mut Vec<Op>) -> Result<(), String> {
    ops.clear();
    let mut i = 0;
    while i < body.len() {
        let h = body.get(i..i + HEAD).ok_or("incomplete entry header")?;
        let tid = (u32_at(h, 1), u32_at(h, 5), u32_at(h, 9), u16_at(h, 13));
        let (id, seq, lsn, n) = (u32_at(h, 15), u32_at(h, 19), u64_at(h, 23), u32_at(h, 31));
        let data = body
            .get(i + HEAD..i + HEAD + n as usize)
            .ok_or("incomplete entry data")?;
        ops.push(match h[0] {
            CHUNK => Op::Chunk {
                tid,
                id,
                seq,
                lsn,
                body: Body {
                    at: base + (i + HEAD) as u64,
                    len: n,
                    crc: crc32c::crc32c(data),
                },
            },
            REGISTER => Op::Register(tid.0, tid.1),
            TRUNCATE => Op::Truncate(tid.0, tid.1),
            TRUNCATE_AT => Op::TruncateAt(tid.0, tid.1, lsn),
            COVER => {
                let (branch, floor) = decode_stamp(&h[1..]);
                Op::Cover(branch, floor)
            }
            UNLINK if n == 4 => Op::Unlink {
                tid,
                generation: u32_at(data, 0),
                id,
                seq,
                lsn,
            },
            DONE => Op::Done(lsn),
            FORGET => Op::Forget(tid.0),
            k => return Err(format!("invalid entry of kind {k}")),
        });
        i += HEAD + n as usize;
    }
    Ok(())
}

/// Read planned bodies in offset order and assemble each value
pub(super) fn read_plans(
    files: &HashMap<u32, Arc<File>>,
    plans: &[Plan],
    values: &[(u32, usize)],
) -> Result<Vec<FetchedValue>, ChunkStoreError> {
    let mut wanted: Vec<(u64, u32)> = plans.iter().flatten().map(|(_, b)| (b.at, b.len)).collect();
    wanted.sort_unstable();
    let mut runs: Vec<(u64, Vec<u8>)> = Vec::new();
    let mut i = 0;
    while i < wanted.len() {
        let start = wanted[i].0;
        let mut end = start + u64::from(wanted[i].1);
        let mut j = i + 1;
        while j < wanted.len() && wanted[j].0 <= end + READ_GAP {
            end = end.max(wanted[j].0 + u64::from(wanted[j].1));
            j += 1;
        }
        let mut buf = vec![0; (end - start) as usize];
        files[&file_of(start)].read_exact_at(&mut buf, offset_of(start))?;
        runs.push((start, buf));
        i = j;
    }
    let body = |b: &Body| {
        let (s, buf) = &runs[runs.partition_point(|(s, _)| *s <= b.at) - 1];
        let o = (b.at - s) as usize;
        let data = &buf[o..o + b.len as usize];
        verify(data, b)
    };
    plans
        .iter()
        .zip(values)
        .map(|(plan, &(_, expected))| {
            let mut asm = ChunkAssembler::new(expected);
            for (seq, b) in plan {
                asm.push(*seq, body(b)?).map_err(ChunkStoreError::Local)?;
            }
            Ok(asm.finish())
        })
        .collect()
}

pub(super) fn verify<'a>(data: &'a [u8], b: &Body) -> io::Result<&'a [u8]> {
    if crc32c::crc32c(data) != b.crc {
        return Err(corrupt(format!(
            "toastdb chunk data checksum mismatch at log address {}",
            b.at
        )));
    }
    Ok(data)
}

/// What a manifest records besides its name
#[derive(Clone, Default)]
pub(super) struct Manifest {
    /// Log position its runs and meta cover
    pub(super) covered: u64,
    /// Run ids, newest first
    pub(super) runs: Vec<u64>,
    pub(super) meta: Meta,
    /// Body bytes merges freed per log file
    pub(super) freed: HashMap<u32, u64>,
}

fn put_section<const N: usize>(buf: &mut Vec<u8>, records: Vec<[u8; N]>) {
    buf.extend_from_slice(&(records.len() as u64).to_le_bytes());
    for r in records {
        buf.extend_from_slice(&r);
    }
}

fn pair<A: AsRef<[u8]>, B: AsRef<[u8]>, const N: usize>(a: A, b: B) -> [u8; N] {
    let mut r = [0; N];
    let (a, b) = (a.as_ref(), b.as_ref());
    r[..a.len()].copy_from_slice(a);
    r[a.len()..].copy_from_slice(b);
    r
}

fn counts(m: &HashMap<u32, u64>) -> Vec<[u8; 12]> {
    m.iter()
        .map(|(f, n)| pair(f.to_le_bytes(), n.to_le_bytes()))
        .collect()
}

/// Write a manifest and publish it by rename
pub(super) fn write_manifest(dir: &Path, name: &str, m: &Manifest) -> io::Result<()> {
    let meta = &m.meta;
    let mut buf = MANIFEST_MAGIC.to_vec();
    buf.extend_from_slice(&MANIFEST_VERSION.to_le_bytes());
    buf.extend_from_slice(&m.covered.to_le_bytes());
    buf.extend_from_slice(&meta.retained.to_le_bytes());
    put_section(&mut buf, m.runs.iter().map(|id| id.to_le_bytes()).collect());
    let stamps = meta.coverage.0.iter().map(|(&b, &floor)| {
        let mut s = Vec::with_capacity(STAMP);
        encode_stamp(&mut s, b, floor);
        <[u8; STAMP]>::try_from(s).unwrap()
    });
    put_section(&mut buf, stamps.collect());
    let rel = |&(db, rel): &(u32, u32)| pair::<_, _, 8>(db.to_le_bytes(), rel.to_le_bytes());
    let cuts = meta
        .truncates
        .iter()
        .flat_map(|(r, cuts)| cuts.iter().map(|lsn| pair(rel(r), lsn.to_le_bytes())));
    put_section::<16>(&mut buf, cuts.collect());
    put_section(&mut buf, meta.mirrors.iter().map(rel).collect());
    let gens = meta.gens.iter().map(|(r, g)| pair(rel(r), g.to_le_bytes()));
    put_section::<12>(&mut buf, gens.collect());
    put_section(&mut buf, counts(&meta.added));
    put_section(&mut buf, counts(&m.freed));
    let crc = crc32c::crc32c(&buf);
    buf.extend_from_slice(&crc.to_le_bytes());
    let tmp = dir.join(format!("{name}.tmp"));
    let file = File::create(&tmp)?;
    file.write_all_at(&buf, 0)?;
    file.sync_all()?;
    std::fs::rename(&tmp, dir.join(name))?;
    File::open(dir)?.sync_all()
}

/// Manifest at `path`, empty when absent
pub(super) fn read_manifest(path: &Path) -> io::Result<Manifest> {
    let mut m = Manifest::default();
    let buf = match std::fs::read(path) {
        Ok(b) => b,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(m),
        Err(e) => return Err(e),
    };
    let bad = || corrupt(format!("toastdb manifest {} is corrupt", path.display()));
    let Some((body, crc)) = buf.split_last_chunk::<4>() else {
        return Err(bad());
    };
    if body.len() < MANIFEST_HEAD || crc32c::crc32c(body) != u32::from_le_bytes(*crc) {
        return Err(bad());
    }
    if !body.starts_with(MANIFEST_MAGIC) {
        return Err(bad());
    }
    let version = u16_at(body, 4);
    if version != MANIFEST_VERSION {
        return Err(corrupt(format!(
            "toastdb manifest {} has unsupported version {version}, expected {MANIFEST_VERSION}",
            path.display()
        )));
    }
    m.covered = u64_at(body, 6);
    m.meta.retained = u64_at(body, 14);
    let rest = &body[MANIFEST_HEAD..];
    let (runs, rest) = section::<8>(rest).ok_or_else(bad)?;
    m.runs = runs.iter().map(|r| u64_at(r, 0)).collect();
    let (stamps, rest) = section::<STAMP>(rest).ok_or_else(bad)?;
    for s in stamps {
        let (b, floor) = decode_stamp(s);
        m.meta.coverage.0.insert(b, floor);
    }
    let (cuts, rest) = section::<16>(rest).ok_or_else(bad)?;
    for c in cuts {
        let cuts = m.meta.truncates.entry((u32_at(c, 0), u32_at(c, 4)));
        cuts.or_default().insert(u64_at(c, 8));
    }
    let (mirrors, rest) = section::<8>(rest).ok_or_else(bad)?;
    m.meta.mirrors = mirrors
        .iter()
        .map(|r| (u32_at(r, 0), u32_at(r, 4)))
        .collect();
    let (gens, rest) = section::<12>(rest).ok_or_else(bad)?;
    let rel = |r: &[u8]| (u32_at(r, 0), u32_at(r, 4));
    m.meta.gens = gens.iter().map(|g| (rel(g), u32_at(g, 8))).collect();
    let (added, rest) = section::<12>(rest).ok_or_else(bad)?;
    m.meta.added = added.iter().map(|a| (u32_at(a, 0), u64_at(a, 4))).collect();
    let (freed, rest) = section::<12>(rest).ok_or_else(bad)?;
    m.freed = freed.iter().map(|a| (u32_at(a, 0), u64_at(a, 4))).collect();
    rest.is_empty().then_some(m).ok_or_else(bad)
}

fn section<const N: usize>(body: &[u8]) -> Option<(&[[u8; N]], &[u8])> {
    let (count, records) = body.split_first_chunk::<8>()?;
    let len = usize::try_from(u64::from_le_bytes(*count))
        .ok()?
        .checked_mul(N)?;
    let (section, rest) = records.split_at_checked(len)?;
    Some((section.as_chunks().0, rest))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::toastdb::index::Mem;
    use bytes::Bytes;

    #[test]
    fn manifest_round_trips_every_section() {
        let dir = tempfile::tempdir().unwrap();
        let mut m = Manifest {
            covered: 77,
            runs: vec![5, 3],
            ..Manifest::default()
        };
        let mut mem = Mem::default();
        for op in [
            Op::Cover((9, 2, 30), 40),
            Op::TruncateAt(1, 2, 50),
            Op::Truncate(1, 3),
            Op::Register(4, 5),
            Op::Done(20),
        ] {
            m.meta.apply(&mut mem, op);
        }
        m.meta.added.insert(6, 100);
        m.freed.insert(6, 60);
        write_manifest(dir.path(), "m", &m).unwrap();
        let path = dir.path().join("m");
        let bytes = std::fs::read(&path).unwrap();
        assert_eq!(&bytes[..6], b"TOAD\0\0");
        assert_eq!(&bytes[6..14], &m.covered.to_le_bytes());
        let back = read_manifest(&path).unwrap();
        assert_eq!((back.covered, back.runs), (77, vec![5, 3]));
        assert_eq!(back.meta.coverage.0, m.meta.coverage.0);
        assert_eq!(back.meta.truncates, m.meta.truncates);
        assert_eq!(back.meta.gens, m.meta.gens);
        assert_eq!(back.meta.mirrors, m.meta.mirrors);
        assert_eq!(back.meta.retained, 20);
        assert_eq!((back.meta.added, back.freed), (m.meta.added, m.freed));
    }

    /// Every entry kind decodes to the operation it was appended as
    #[test]
    fn entries_scan_back() {
        let file = tempfile::tempfile().unwrap();
        let row = ToastRow {
            db_oid: 1,
            toast_relid: 2,
            blkno: 3,
            offnum: 4,
            chunk_id: 5,
            chunk_seq: 6,
            chunk_data: Bytes::from_static(b"body"),
            lsn: 7,
        };
        let source = SourceIdentity {
            system_id: 9,
            timeline: 2,
            timeline_begin: Pos::new(30),
        };
        let entries = [
            Entry::Chunk(&row),
            Entry::Register { db: 1, rel: 2 },
            Entry::Truncate { db: 1, rel: 2 },
            Entry::TruncateAt {
                db: 1,
                rel: 2,
                lsn: 8,
            },
            Entry::Cover {
                source: &source,
                floor: Pos::new(40),
            },
            Entry::Unlink {
                tid: (1, 2, 3, 4),
                generation: 1,
                id: 5,
                seq: 6,
                lsn: 7,
            },
            Entry::Done(9),
            Entry::Forget(3),
        ];
        let mut len = 0;
        let ats = append(&file, &mut len, &entries).unwrap();
        let mut ats = ats.into_iter();
        let want: Vec<String> = entries
            .iter()
            .map(|e| format!("{:?}", op(e, &mut ats)))
            .collect();
        let mut got = Vec::new();
        let scanned = scan(&file, 0, len, |o| got.push(format!("{o:?}"))).unwrap();
        assert_eq!((scanned.end, scanned.broken), (len, None));
        assert_eq!(got, want);
        assert!(append(&file, &mut len, &[]).unwrap().is_empty());
        assert_eq!(file.metadata().unwrap().len(), len, "no empty batches");
    }
}
