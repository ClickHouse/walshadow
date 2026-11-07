//! Per-xact append-only spill backend.
//!
//! Mirrors PG `pg_replslot/<slot>/xid-*.snap`: one file per buffered xid
//! under `{data_dir}/spill/`. Buffer flushes its in-memory queue here once
//! `xact_buffer_max` breached; commit drain reads back in WAL order then
//! unlinks, abort just unlinks.
//!
//! Custom binary encoder over JSON: JSON inflates the bytea / chunk_data path
//! 3–4×, worst on the bulk INSERT/UPDATE workload. Manual length-prefixed
//! binary surfaces every decode failure as [`SpillError::Format`] with a
//! precise offset.
//!
//! ## On-disk layout
//!
//! ```text
//! [2 bytes "WS" magic] [u16 LE version] then repeating:
//! [u8 tag] [u32 len LE] [body of `len` bytes]
//!   TAG_TRUNCATE     (body = u32 dict id + u32 xid + u64 source_lsn)
//!   TAG_CHUNK        (body = encoded ToastChunk)
//!   TAG_TOAST_DELETE (body = encoded ToastDelete)
//!   TAG_RAW          (body = encoded RawRecord)
//!   TAG_DESCRIPTOR   (body = u64 valid_from + descriptor)
//!   TAG_INPUT        (body = u32 dict id + encoded HeapInput)
//! ```
//!
//! `TAG_DESCRIPTOR` never surfaces as an entry: each distinct `(rfn, valid_from)`
//! descriptor writes once before its first referencing entry, so spilled
//! inputs and truncates rehydrate the exact attached descriptor without a
//! live log lookup (file stays self-contained; capture landing mid-spill
//! can't reinterpret rows)
//!
//! Version bumps on any body-encoding change. Files don't survive a restart
//! (resume contract wipes the dir), so magic + version is self-check honesty:
//! a mid-restart format mismatch surfaces as [`SpillError::Format`] not a
//! silent misparse. Outer length lets [`SpillReader::next`] skip a malformed
//! body; reader propagates any malformation as Format since xact is
//! unrecoverable anyway.
//!
//! ## Eviction policy
//!
//! Largest-xact-first, mirroring PG `ReorderBufferLargestTXN`
//! (`src/backend/replication/logical/reorderbuffer.c`).
//! Buffer owns the policy; [`SpillStore`] just lays out files.
//!
//! ## Crash recovery
//!
//! Startup wipes the dir via [`SpillStore::clear`]. Cursor file commits
//! atomically post-drain, so on-disk state is always "drained-and-in-CH" or
//! "replayable-from-WAL-cursor"; re-streaming from cursor LSN is cheaper than
//! verifying spill integrity, so partial files aren't replayed.

use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use thiserror::Error;
use tokio::fs::{File, OpenOptions};
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tokio::task::JoinHandle;
use walrus::pg::walparser::RelFileNode;

use crate::catalog::desc_log::{decode_descriptor_bytes, encode_descriptor_bytes};
use crate::schema::RelDescriptor;
use foldhash::{HashMap, HashMapExt};

/// Heap tuples + TOAST chunks share the file: both flush at commit drain,
/// WAL-aligned ordering keeps the drain a single linear read
#[derive(Debug, Clone, PartialEq)]
pub enum SpillEntry {
    Truncate(Box<Truncate>),
    Chunk(Box<ToastChunk>),
    ToastDelete(Box<ToastDelete>),
    /// Undecoded record on a filenode invisible at record time (same-xact
    /// CREATE / TRUNCATE / rewrite generation); decoded at commit once
    /// `relation_at(rfn, commit_lsn)` resolves the survivor
    Raw(Box<RawRecord>),
    /// Ordinary heap record under a descriptor covering it at record time,
    /// decoded at commit against that version
    Input(Box<DescribedInput>),
}

impl SpillEntry {
    pub fn input(&self) -> Option<&DescribedInput> {
        if let Self::Input(i) = self {
            Some(i)
        } else {
            None
        }
    }

    pub fn into_input(self) -> Option<Box<DescribedInput>> {
        if let Self::Input(i) = self {
            Some(i)
        } else {
            None
        }
    }
}

/// TRUNCATE of one relation under its descriptor at the record
#[derive(Debug, Clone, PartialEq)]
pub struct Truncate {
    pub xid: u32,
    pub source_lsn: u64,
    pub descriptor: Arc<RelDescriptor>,
    pub descriptor_valid_from: u64,
}

/// Heap record bytes decode reads: `main_data` and block 0 registered data.
/// Block images and other blocks drop; `wal_level=logical` keeps tuple
/// data registered (`REGBUF_KEEP_DATA`)
#[derive(Debug, Clone, PartialEq)]
pub struct HeapInput {
    /// Writer xid from record header, a subxact's own under merge
    pub xid: u32,
    pub rm: u8,
    pub info: u8,
    pub source_lsn: u64,
    /// Tuples a decode yields, MULTI_INSERT fans out
    pub tuples: u16,
    /// `main_data` then block 0 data
    bytes: Box<[u8]>,
    main_len: u32,
    has_block: bool,
}

impl HeapInput {
    pub fn from_parsed(
        parsed: &walrus::pg::walparser::XLogRecord<'_>,
        source_lsn: u64,
        tuples: u16,
    ) -> Self {
        let block = parsed.blocks.first().map(|b| &b.data[..]);
        let mut bytes = Vec::with_capacity(parsed.main_data.len() + block.map_or(0, <[u8]>::len));
        bytes.extend_from_slice(&parsed.main_data);
        bytes.extend_from_slice(block.unwrap_or_default());
        Self {
            xid: parsed.header.xact_id,
            rm: parsed.header.resource_manager_id,
            info: parsed.header.info,
            source_lsn,
            tuples,
            bytes: bytes.into_boxed_slice(),
            main_len: parsed.main_data.len() as u32,
            has_block: block.is_some(),
        }
    }

    pub fn approx_bytes(&self) -> usize {
        std::mem::size_of::<Self>() + self.bytes.len()
    }

    /// Fields heap decode reads, borrowed without building a record
    pub fn record_bytes(&self) -> crate::decode::heap_decoder::HeapRecordBytes<'_> {
        let (main_data, data) = self.bytes.split_at(self.main_len as usize);
        crate::decode::heap_decoder::HeapRecordBytes {
            rm: self.rm,
            info: self.info,
            main_data,
            block: self.has_block.then_some(data),
        }
    }

    /// Borrowed record targeting `rfn` for the shared heap decoder
    pub fn to_xlog_record(&self, rfn: RelFileNode) -> walrus::pg::walparser::XLogRecord<'_> {
        use walrus::pg::walparser::{
            BlockLocation, XLogRecord, XLogRecordBlock, XLogRecordBlockHeader, XLogRecordHeader,
        };
        let (main_data, data) = self.bytes.split_at(self.main_len as usize);
        XLogRecord {
            header: XLogRecordHeader {
                xact_id: self.xid,
                info: self.info,
                resource_manager_id: self.rm,
                ..Default::default()
            },
            main_data_len: self.main_len,
            origin: 0,
            toplevel_xid: 0,
            blocks: self
                .has_block
                .then(|| XLogRecordBlock {
                    header: XLogRecordBlockHeader {
                        data_length: data.len() as u16,
                        location: BlockLocation {
                            rel: rfn,
                            block_no: 0,
                        },
                        ..Default::default()
                    },
                    image: std::borrow::Cow::Borrowed(&[]),
                    data: std::borrow::Cow::Borrowed(data),
                })
                .into_iter()
                .collect(),
            main_data: std::borrow::Cow::Borrowed(main_data),
        }
    }
}

/// [`HeapInput`] pinned to its record-time descriptor version
#[derive(Debug, Clone, PartialEq)]
pub struct DescribedInput {
    pub input: HeapInput,
    pub descriptor: Arc<RelDescriptor>,
    /// Log entry `valid_from` of `descriptor` at attach
    pub descriptor_valid_from: u64,
}

impl DescribedInput {
    #[cfg(any(test, feature = "test-support"))]
    /// Owned cells per tuple, through the cell adapter
    pub fn decode(
        &self,
    ) -> std::result::Result<
        crate::decode::heap_decoder::DecodedHeaps,
        crate::decode::heap_decoder::DecodeError,
    > {
        crate::decode::heap_decoder::decode_heap_record(
            &self.input.to_xlog_record(self.descriptor.rfn),
            self.input.source_lsn,
            &self.descriptor,
        )
    }

    pub fn approx_bytes(&self) -> usize {
        self.input.approx_bytes()
            + std::mem::size_of::<Arc<RelDescriptor>>()
            + std::mem::size_of::<u64>()
    }
}

const _: () = assert!(std::mem::size_of::<SpillEntry>() <= 16);

#[cfg(any(test, feature = "test-support"))]
impl TryFrom<crate::decode::heap_decoder::DescribedHeap> for DescribedInput {
    type Error = Truncate;

    /// WAL record bytes of an owned change, the inverse of [`Self::decode`].
    /// Partial new images carry an empty suffix-from-old
    fn try_from(
        h: crate::decode::heap_decoder::DescribedHeap,
    ) -> std::result::Result<Self, Truncate> {
        use crate::decode::heap_decoder::*;
        let d = &h.decoded;
        let attrs = &h.descriptor.attributes;
        let image =
            |t: &Option<DecodedTuple>| t.as_ref().map(|t| form_block_data(attrs, &t.columns));
        let (old, new) = (image(&d.old), image(&d.new));
        let (info, mut main, flag_at, old_flag) = match d.op {
            HeapOp::Insert => (XLOG_HEAP_INSERT, vec![0; SIZE_OF_HEAP_INSERT], None, 0),
            HeapOp::Update | HeapOp::HotUpdate => (
                if d.op == HeapOp::Update {
                    XLOG_HEAP_UPDATE
                } else {
                    XLOG_HEAP_HOT_UPDATE
                },
                vec![0; SIZE_OF_HEAP_UPDATE],
                Some(7),
                XLH_UPDATE_CONTAINS_OLD_TUPLE,
            ),
            HeapOp::Delete => (
                XLOG_HEAP_DELETE,
                vec![0; SIZE_OF_HEAP_DELETE],
                Some(7),
                XLH_DELETE_CONTAINS_OLD_TUPLE,
            ),
            HeapOp::Truncate => {
                return Err(Truncate {
                    xid: d.xid,
                    source_lsn: d.source_lsn,
                    descriptor: h.descriptor,
                    descriptor_valid_from: h.descriptor_valid_from,
                });
            }
        };
        let partial = d.new.as_ref().is_some_and(|t| t.partial);
        if let (Some(at), Some(old)) = (flag_at, &old) {
            main[at] |= old_flag;
            main.extend_from_slice(old);
        }
        if partial {
            main[7] |= XLH_UPDATE_SUFFIX_FROM_OLD;
        }
        let block = new.map(|t| {
            let mut b = if partial { vec![0, 0] } else { Vec::new() };
            b.extend_from_slice(&t);
            b
        });
        let main_len = main.len() as u32;
        let has_block = block.is_some();
        main.extend(block.unwrap_or_default());
        Ok(Self {
            input: HeapInput {
                xid: d.xid,
                rm: walrus::pg::walparser::RmId::Heap as u8,
                info,
                source_lsn: d.source_lsn,
                tuples: 1,
                bytes: main.into_boxed_slice(),
                main_len,
                has_block,
            },
            descriptor: h.descriptor,
            descriptor_valid_from: h.descriptor_valid_from,
        })
    }
}

/// Raw decode inputs for one WAL record, enough to re-run
/// [`crate::decode::heap_decoder::decode_heap_record`] after commit-time
/// resolution. Block images survive so an insert whose tuple lives only
/// in an FPI (`HEAP_INSERT_NO_LOGICAL` strips `REGBUF_KEEP_DATA`, PG
/// `src/backend/access/heap/heapam.c`) still decodes.
#[derive(Debug, Clone, PartialEq)]
pub struct RawRecord {
    /// Original writer xid from the record header — a subxact's own xid,
    /// surviving merge into the top-level stream, so raw-decoded rows keep
    /// the same `_xid` the live decode path would have emitted
    pub xid: u32,
    pub rm: u8,
    pub info: u8,
    pub source_lsn: u64,
    /// Selects PG-14 vs PG-15 FPI bit semantics for image restore
    pub page_magic: u16,
    pub main_data: Vec<u8>,
    pub blocks: Vec<RawBlock>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RawBlock {
    pub block_id: u8,
    pub fork_flags: u8,
    pub data_length: u16,
    pub image_length: u16,
    pub hole_offset: u16,
    pub hole_length: u16,
    pub bimg_info: u8,
    pub spc_node: u32,
    pub db_node: u32,
    pub rel_node: u32,
    pub block_no: u32,
    pub image: Vec<u8>,
    pub data: Vec<u8>,
}

impl RawRecord {
    pub fn from_parsed(
        parsed: &walrus::pg::walparser::XLogRecord<'_>,
        source_lsn: u64,
        page_magic: u16,
    ) -> Self {
        Self {
            xid: parsed.header.xact_id,
            rm: parsed.header.resource_manager_id,
            info: parsed.header.info,
            source_lsn,
            page_magic,
            main_data: parsed.main_data.to_vec(),
            blocks: parsed
                .blocks
                .iter()
                .map(|b| RawBlock {
                    block_id: b.header.block_id,
                    fork_flags: b.header.fork_flags,
                    data_length: b.header.data_length,
                    image_length: b.header.image_header.image_length,
                    hole_offset: b.header.image_header.hole_offset,
                    hole_length: b.header.image_header.hole_length,
                    bimg_info: b.header.image_header.info,
                    spc_node: b.header.location.rel.spc_node,
                    db_node: b.header.location.rel.db_node,
                    rel_node: b.header.location.rel.rel_node,
                    block_no: b.header.location.block_no,
                    image: b.image.to_vec(),
                    data: b.data.to_vec(),
                })
                .collect(),
        }
    }

    /// Rebuild a borrowed record for the shared heap decoder. `xact_id` is
    /// restored so decoded heaps keep the writer's `_xid`; CRC is
    /// irrelevant post-commit and stays zero.
    pub fn to_xlog_record(&self) -> walrus::pg::walparser::XLogRecord<'_> {
        use walrus::pg::walparser::{
            BlockLocation, XLogRecord, XLogRecordBlock, XLogRecordBlockHeader,
            XLogRecordBlockImageHeader, XLogRecordHeader,
        };
        XLogRecord {
            header: XLogRecordHeader {
                xact_id: self.xid,
                info: self.info,
                resource_manager_id: self.rm,
                ..Default::default()
            },
            main_data_len: self.main_data.len() as u32,
            origin: 0,
            toplevel_xid: 0,
            blocks: self
                .blocks
                .iter()
                .map(|b| XLogRecordBlock {
                    header: XLogRecordBlockHeader {
                        block_id: b.block_id,
                        fork_flags: b.fork_flags,
                        data_length: b.data_length,
                        image_header: XLogRecordBlockImageHeader {
                            image_length: b.image_length,
                            hole_offset: b.hole_offset,
                            hole_length: b.hole_length,
                            info: b.bimg_info,
                        },
                        location: BlockLocation {
                            rel: RelFileNode {
                                spc_node: b.spc_node,
                                db_node: b.db_node,
                                rel_node: b.rel_node,
                            },
                            block_no: b.block_no,
                        },
                    },
                    image: std::borrow::Cow::Borrowed(&b.image[..]),
                    data: std::borrow::Cow::Borrowed(&b.data[..]),
                })
                .collect(),
            main_data: std::borrow::Cow::Borrowed(&self.main_data[..]),
        }
    }

    /// Drop block images that decode can never read: a block carrying its
    /// own data decodes from that data, and the FPI-restore path
    /// (`decode_image_insert`, toast rewrite) only ever runs for a block
    /// with an image and no data. Clearing the flag too keeps the record
    /// self-consistent, so operation policy still reads it as data-carrying.
    /// Images are up to 8 KiB each; a dirty xact's COPY otherwise spills its
    /// whole WAL volume
    pub fn drop_redundant_images(&mut self) {
        for b in &mut self.blocks {
            if b.data_length == 0 || b.image_length == 0 {
                continue;
            }
            b.fork_flags &= !walrus::pg::walparser::BKP_BLOCK_HAS_IMAGE;
            b.image_length = 0;
            b.hole_offset = 0;
            b.hole_length = 0;
            b.bimg_info = 0;
            b.image = Vec::new();
        }
    }

    /// Target filenode: block 0's relation, matching decoder convention
    pub fn rfn(&self) -> Option<RelFileNode> {
        self.blocks.first().map(|b| RelFileNode {
            spc_node: b.spc_node,
            db_node: b.db_node,
            rel_node: b.rel_node,
        })
    }

    pub fn approx_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
            + self.main_data.capacity()
            + self.blocks.capacity() * std::mem::size_of::<RawBlock>()
            + self
                .blocks
                .iter()
                .map(|b| b.image.capacity() + b.data.capacity())
                .sum::<usize>()
    }
}

/// One chunk from a `pg_toast.pg_toast_<oid>` INSERT. PG `toast_save_datum`
/// writes `(chunk_id oid, chunk_seq int4, chunk_data bytea)`; buffer keys by
/// `(toast_relid, value_id)`, concatenates by `chunk_seq` at drain.
#[derive(Debug, Clone, PartialEq)]
pub struct ToastChunk {
    pub db_oid: u32,
    pub toast_relid: u32,
    pub value_id: u32,
    /// 0-based, PG writes sequentially
    pub chunk_seq: u32,
    pub source_lsn: u64,
    /// Invalid TID cannot enter mirror, but remains usable in transaction
    pub blkno: u32,
    pub offnum: u16,
    /// `TOAST_MAX_CHUNK_SIZE` ≈ 1996 bytes typical, last chunk shorter.
    /// Shared body: resolution map and mirror row hold one allocation
    pub chunk_data: bytes::Bytes,
}

/// Deleted TOAST tuple TID, one tombstone per chunk
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ToastDelete {
    pub db_oid: u32,
    pub toast_relid: u32,
    pub blkno: u32,
    pub offnum: u16,
    pub source_lsn: u64,
}

#[derive(Debug, Error)]
pub enum SpillError {
    #[error("io: {0}")]
    Io(#[from] io::Error),
    #[error("spill format at offset {offset}: {detail}")]
    Format { offset: usize, detail: String },
}

pub type Result<T> = std::result::Result<T, SpillError>;

/// ASCII for `xxd`-friendly debug
pub const SPILL_MAGIC: [u8; 2] = *b"WS";
/// v2 added `HeapOp::Truncate` body encoding. v3 added chunk TIDs and
/// `ToastDelete` entries. v4 added `TAG_RAW` stashed records. v5 added
/// the `TAG_DESCRIPTOR` dictionary (Heap bodies reference descriptors by dict
/// id). v6 added writer xid to heap + raw bodies. v7 added database OID to
/// chunk and `ToastDelete` bodies. v8 dropped heap rfn, restored from the
/// dict descriptor. v9 stored inet addr as fixed 16 bytes. v10 added
/// `TAG_INPUT` undecoded ordinary heap records. v11 replaced owned heap
/// bodies with `TAG_TRUNCATE`. `DrainEntry`
/// events (Catalog, ToastBarrier, Config/Signal) are drain-time, never
/// spilled, so they don't touch this format
pub const SPILL_VERSION: u16 = 11;

/// Wire tags, one block per tag space so encode and decode read off the same
/// table. Renumbering is a body-encoding change: bump [`SPILL_VERSION`]
///
/// Entry frames: [`SpillEntry`] variants plus the descriptor dictionary
const TAG_TRUNCATE: u8 = 0;
const TAG_CHUNK: u8 = 1;
const TAG_TOAST_DELETE: u8 = 2;
const TAG_RAW: u8 = 3;
const TAG_DESCRIPTOR: u8 = 4;
const TAG_INPUT: u8 = 5;

pub struct SpillStore {
    dir: PathBuf,
}

impl SpillStore {
    /// Synchronous: called once at daemon startup before the runtime is busy
    pub fn new(dir: PathBuf) -> Result<Self> {
        std::fs::create_dir_all(&dir)?;
        Ok(Self { dir })
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// Filename includes `first_lsn` so two streams reusing an xid value
    /// after a slot rotation don't collide on disk
    pub async fn writer(&self, xid: u32, first_lsn: u64) -> Result<SpillWriter> {
        let path = self.dir.join(format!("xid-{xid:010}-{first_lsn:016X}.bin"));
        let file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .read(true)
            .open(&path)
            .await?;
        let mut out = ChunkWriter::new(file.into_std().await, 0);
        out.buf.extend_from_slice(&SPILL_MAGIC);
        push_u16(&mut out.buf, SPILL_VERSION);
        Ok(SpillWriter {
            out,
            path,
            dict: HashMap::new(),
        })
    }

    /// Empty store directory. Data is already written to ClickHouse or can
    /// be replayed from cursor's `decoder_lsn`, so crash leftovers are safe to remove
    pub fn clear(&self) -> Result<()> {
        Ok(crate::fs::reset_dir(&self.dir)?)
    }
}

/// Positional range in one transaction body spool
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BodyRef {
    pub offset: u64,
    pub len: u32,
}

/// Read side of one commit drain's TOAST body spool. Consumers hold
/// `Arc<BodySpoolFile>`; unlink-while-open is safe, fd pins data until
/// last reader drops
#[derive(Debug)]
pub struct BodySpoolFile {
    file: std::fs::File,
    path: PathBuf,
    /// Disk accounting rides the shared handle, not the writer: unlink
    /// removes the pathname while open fds keep blocks allocated, so the
    /// spool-bytes gauge releases only when the last owner (writer or
    /// reader view) drops
    spool_bytes: Option<Arc<std::sync::atomic::AtomicU64>>,
    held_bytes: std::sync::atomic::AtomicU64,
}

impl BodySpoolFile {
    pub fn path(&self) -> &Path {
        &self.path
    }

    fn charge(&self, n: u64) {
        self.held_bytes
            .fetch_add(n, std::sync::atomic::Ordering::Relaxed);
        if let Some(gauge) = &self.spool_bytes {
            gauge.fetch_add(n, std::sync::atomic::Ordering::Relaxed);
        }
    }

    /// Positional read, no shared cursor: readers share one fd concurrently.
    /// Sync from async context; production wants spawn_blocking or a
    /// buffered pread layer for cold reads
    pub fn read_at(&self, offset: u64, out: &mut [u8]) -> io::Result<()> {
        use std::os::unix::fs::FileExt;
        self.file.read_exact_at(out, offset)
    }

    pub fn read(&self, r: BodyRef) -> io::Result<Vec<u8>> {
        let mut out = vec![0u8; r.len as usize];
        self.read_at(r.offset, &mut out)?;
        Ok(out)
    }
}

impl Drop for BodySpoolFile {
    fn drop(&mut self) {
        if let Some(gauge) = &self.spool_bytes {
            gauge.fetch_sub(
                self.held_bytes.load(std::sync::atomic::Ordering::Relaxed),
                std::sync::atomic::Ordering::Relaxed,
            );
        }
    }
}

/// Drain-owned append side of the xact body spool. Raw concatenated
/// bodies, no framing: [`BodyRef`]s are process-local and files never
/// survive restart ([`SpillStore::clear`])
pub struct BodySpoolWriter {
    shared: Arc<BodySpoolFile>,
    len: u64,
    buf: Vec<u8>,
}

impl BodySpoolWriter {
    /// Distinct prefix from xact spill; `commit_lsn` disambiguates xid reuse
    /// across slot rotations
    pub fn create(
        dir: &Path,
        xid: u32,
        commit_lsn: u64,
        spool_bytes: Option<Arc<std::sync::atomic::AtomicU64>>,
    ) -> Result<Self> {
        let path = dir.join(format!("toastbody-{xid:010}-{commit_lsn:016X}.bin"));
        let file = std::fs::OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&path)?;
        Ok(Self {
            shared: Arc::new(BodySpoolFile {
                file,
                path,
                spool_bytes,
                held_bytes: std::sync::atomic::AtomicU64::new(0),
            }),
            len: 0,
            buf: Vec::new(),
        })
    }

    pub fn append(&mut self, body: &[u8]) -> Result<BodyRef> {
        let len = u32::try_from(body.len()).map_err(io::Error::other)?;
        self.shared.charge(u64::from(len));
        let r = BodyRef {
            offset: self.len,
            len,
        };
        self.buf.extend_from_slice(body);
        self.len += u64::from(len);
        // Refs into buffered tail become readable at next flush
        if self.buf.len() >= IO_CHUNK {
            self.flush()?;
        }
        Ok(r)
    }

    pub fn flush(&mut self) -> Result<()> {
        if !self.buf.is_empty() {
            use std::io::Write;
            (&self.shared.file).write_all(&self.buf)?;
            self.buf.clear();
        }
        Ok(())
    }

    /// Reader handle for batch views; outlives writer and unlink
    pub fn shared(&self) -> &Arc<BodySpoolFile> {
        &self.shared
    }

    /// Post-dispatch cleanup; open reader views stay valid via fd
    pub fn unlink(self) -> Result<()> {
        match std::fs::remove_file(&self.shared.path) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(e.into()),
        }
    }
}

pub struct SpillWriter {
    out: ChunkWriter,
    path: PathBuf,
    /// Descriptor dictionary ids by log identity, assigned in first-use order
    dict: HashMap<(RelFileNode, u64), u32>,
}

impl SpillWriter {
    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn byte_count(&self) -> u64 {
        self.out.len()
    }

    pub async fn write_batch(&mut self, entries: Vec<SpillEntry>) -> Result<()> {
        for entry in entries {
            self.encode(&entry);
            self.out.maybe_flush().await?;
        }
        self.out.flush().await
    }

    /// Dictionary id for a descriptor version, framing it on first use
    fn dict_id(&mut self, descriptor: &RelDescriptor, valid_from: u64) -> u32 {
        let next_id = self.dict.len() as u32;
        let id = *self
            .dict
            .entry((descriptor.rfn, valid_from))
            .or_insert(next_id);
        if id == next_id {
            frame_into(&mut self.out.buf, TAG_DESCRIPTOR, |out| {
                push_u64(out, valid_from);
                encode_descriptor_bytes(out, descriptor);
            });
        }
        id
    }

    fn encode(&mut self, entry: &SpillEntry) {
        match entry {
            SpillEntry::Truncate(t) => {
                let id = self.dict_id(&t.descriptor, t.descriptor_valid_from);
                frame_into(&mut self.out.buf, TAG_TRUNCATE, |out| {
                    push_u32(out, id);
                    push_u32(out, t.xid);
                    push_u64(out, t.source_lsn);
                });
            }
            SpillEntry::Input(i) => {
                let id = self.dict_id(&i.descriptor, i.descriptor_valid_from);
                frame_into(&mut self.out.buf, TAG_INPUT, |out| {
                    push_u32(out, id);
                    encode_input_into(out, &i.input);
                });
            }
            SpillEntry::Chunk(c) => frame_into(&mut self.out.buf, TAG_CHUNK, |out| {
                encode_chunk_into(out, c)
            }),
            SpillEntry::ToastDelete(d) => frame_into(&mut self.out.buf, TAG_TOAST_DELETE, |out| {
                encode_toast_delete_into(out, d)
            }),
            SpillEntry::Raw(r) => {
                frame_into(&mut self.out.buf, TAG_RAW, |out| encode_raw_into(out, r))
            }
        }
    }

    /// Close, return a reader at the start. Caller drives `next()` to
    /// `Ok(None)` then `unlink()`. No fsync: restart wipes spill unread
    pub async fn finish(mut self) -> Result<SpillReader> {
        self.out.flush().await?;
        let chunk_size = self.out.len().min(IO_CHUNK as u64) as usize;
        drop(self.out);
        SpillReader::open(self.path, chunk_size).await
    }

    /// Abort path: drop the file unread
    pub async fn unlink(self) -> Result<()> {
        unlink_file(self.out, &self.path).await
    }
}

/// Coalesced file I/O size for spill, spool, and body spool files
pub(crate) const IO_CHUNK: usize = 256 << 10;

/// Append-only file writer: caller encodes into `buf`, a full buffer writes
/// on blocking pool while caller encodes next one
pub(crate) struct ChunkWriter {
    file: Arc<std::fs::File>,
    pub(crate) buf: Vec<u8>,
    pending: Option<JoinHandle<io::Result<Vec<u8>>>>,
    /// Bytes handed to `file`, starting from its length at open
    written: u64,
}

impl ChunkWriter {
    /// `file` positioned at its end, `len` bytes long
    pub(crate) fn new(file: std::fs::File, len: u64) -> Self {
        Self {
            file: Arc::new(file),
            buf: Vec::with_capacity(IO_CHUNK),
            pending: None,
            written: len,
        }
    }

    /// File length once buffered bytes land
    pub(crate) fn len(&self) -> u64 {
        self.written + self.buf.len() as u64
    }

    pub(crate) async fn maybe_flush(&mut self) -> Result<()> {
        if self.buf.len() >= IO_CHUNK {
            self.spawn_write().await?;
        }
        Ok(())
    }

    /// Write everything buffered and wait
    pub(crate) async fn flush(&mut self) -> Result<()> {
        if !self.buf.is_empty() {
            self.spawn_write().await?;
        }
        if let Some(write) = self.pending.take() {
            self.buf = wait_write(write).await?;
        }
        Ok(())
    }

    pub(crate) async fn sync_data(&mut self) -> Result<()> {
        self.flush().await?;
        let file = self.file.clone();
        tokio::task::spawn_blocking(move || file.sync_data())
            .await
            .map_err(io::Error::other)??;
        Ok(())
    }

    async fn spawn_write(&mut self) -> Result<()> {
        let spare = match self.pending.take() {
            Some(write) => wait_write(write).await?,
            None => Vec::with_capacity(IO_CHUNK),
        };
        let body = std::mem::replace(&mut self.buf, spare);
        self.written += body.len() as u64;
        let file = self.file.clone();
        self.pending = Some(tokio::task::spawn_blocking(move || {
            use std::io::Write;
            (&*file).write_all(&body)?;
            Ok(body)
        }));
        Ok(())
    }
}

async fn wait_write(write: JoinHandle<io::Result<Vec<u8>>>) -> Result<Vec<u8>> {
    let mut body = write.await.map_err(io::Error::other)??;
    body.clear();
    Ok(body)
}

/// `[tag][u32 len LE][body]`, length back-patched after `f` appends in place
fn frame_into(out: &mut Vec<u8>, tag: u8, f: impl FnOnce(&mut Vec<u8>)) {
    out.push(tag);
    let len_off = out.len();
    out.extend_from_slice(&[0u8; 4]);
    let inner_start = out.len();
    f(out);
    let inner_len = (out.len() - inner_start) as u32;
    out[len_off..len_off + 4].copy_from_slice(&inner_len.to_le_bytes());
}

/// Drop `file`, remove `path`, tolerating already-gone (abort races,
/// crash-cleanup re-runs)
async fn unlink_file<T>(file: T, path: &Path) -> Result<()> {
    drop(file);
    match tokio::fs::remove_file(path).await {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e.into()),
    }
}

pub struct SpillReader {
    path: PathBuf,
    chunks: ChunkReader,
    /// Descriptor dictionary rebuilt from tag-4 records in write order;
    /// heap bodies reference by index
    dict: Vec<(Arc<RelDescriptor>, u64)>,
}

impl SpillReader {
    async fn open(path: PathBuf, chunk_size: usize) -> Result<Self> {
        Ok(Self {
            chunks: ChunkReader::open(&path, SPILL_MAGIC, SPILL_VERSION, 0, chunk_size).await?,
            path,
            dict: Vec::new(),
        })
    }

    pub(crate) fn buffered_bytes(&self) -> usize {
        self.chunks.buffered_bytes()
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// One entry per call; `Ok(None)` at clean EOF. `TAG_DESCRIPTOR`
    /// records fold into `dict` and never surface
    pub async fn next(&mut self) -> Result<Option<SpillEntry>> {
        loop {
            if !self.chunks.fill(5).await? {
                if self.chunks.unread().is_empty() {
                    return Ok(None);
                }
                return Err(io::Error::from(io::ErrorKind::UnexpectedEof).into());
            }
            let head = self.chunks.unread();
            let tag = head[0];
            let len = u32::from_le_bytes(head[1..5].try_into().unwrap()) as usize;
            if !self.chunks.fill(5 + len).await? {
                return Err(io::Error::from(io::ErrorKind::UnexpectedEof).into());
            }
            let body = &self.chunks.consume(5 + len)[5..];
            let mut cur = Cursor::new(body);
            let described = |cur: &mut Cursor| {
                let dict_id = cur.u32()? as usize;
                self.dict
                    .get(dict_id)
                    .cloned()
                    .ok_or_else(|| SpillError::Format {
                        offset: cur.pos,
                        detail: format!(
                            "entry references dict id {dict_id}, only {} defined",
                            self.dict.len(),
                        ),
                    })
            };
            let entry = match tag {
                TAG_TRUNCATE => {
                    let (descriptor, valid_from) = described(&mut cur)?;
                    SpillEntry::Truncate(Box::new(Truncate {
                        xid: cur.u32()?,
                        source_lsn: cur.u64()?,
                        descriptor,
                        descriptor_valid_from: valid_from,
                    }))
                }
                TAG_INPUT => {
                    let (descriptor, valid_from) = described(&mut cur)?;
                    SpillEntry::Input(Box::new(DescribedInput {
                        input: decode_input(&mut cur)?,
                        descriptor,
                        descriptor_valid_from: valid_from,
                    }))
                }
                TAG_CHUNK => SpillEntry::Chunk(Box::new(decode_chunk(&mut cur)?)),
                TAG_TOAST_DELETE => {
                    SpillEntry::ToastDelete(Box::new(decode_toast_delete(&mut cur)?))
                }
                TAG_RAW => SpillEntry::Raw(Box::new(decode_raw(&mut cur)?)),
                TAG_DESCRIPTOR => {
                    let valid_from = cur.u64()?;
                    let (d, used) =
                        decode_descriptor_bytes(&body[cur.pos..]).map_err(|detail| {
                            SpillError::Format {
                                offset: cur.pos,
                                detail,
                            }
                        })?;
                    if cur.pos + used != len {
                        return Err(SpillError::Format {
                            offset: cur.pos + used,
                            detail: "descriptor body length mismatch".into(),
                        });
                    }
                    self.dict.push((Arc::new(d), valid_from));
                    continue;
                }
                other => {
                    return Err(SpillError::Format {
                        offset: 0,
                        detail: format!("unknown entry tag {other}"),
                    });
                }
            };
            return Ok(Some(entry));
        }
    }

    pub async fn unlink(self) -> Result<()> {
        unlink_file(self.chunks, &self.path).await
    }
}

/// Sequential file reader: next chunk reads on blocking pool while
/// caller decodes current one
pub(crate) struct ChunkReader {
    buf: Vec<u8>,
    pos: usize,
    chunk_size: usize,
    next_chunk: Option<ChunkRead>,
}

impl ChunkReader {
    /// Open past a checked `[magic][u16 LE version]` header plus `offset`
    /// bytes; stale formats fail with [`SpillError::Format`]
    pub(crate) async fn open(
        path: &Path,
        magic: [u8; 2],
        version: u16,
        offset: u64,
        chunk_size: usize,
    ) -> Result<Self> {
        let mut file = File::open(path).await?;
        let mut header = [0u8; 4];
        file.read_exact(&mut header).await?;
        if header[..2] != magic {
            return Err(SpillError::Format {
                offset: 0,
                detail: format!("bad magic {:02x?}, expected {magic:02x?}", &header[..2]),
            });
        }
        let found = u16::from_le_bytes([header[2], header[3]]);
        if found != version {
            return Err(SpillError::Format {
                offset: 2,
                detail: format!("unsupported version {found}, expected {version}"),
            });
        }
        file.seek(io::SeekFrom::Start(4 + offset)).await?;
        let file = file.into_std().await;
        Ok(Self {
            buf: Vec::new(),
            pos: 0,
            chunk_size,
            next_chunk: Some(read_chunk(file, Vec::new(), chunk_size)),
        })
    }

    pub(crate) fn buffered_bytes(&self) -> usize {
        2 * self.chunk_size
    }

    /// Buffer at least `n` unread bytes, false on EOF first
    pub(crate) async fn fill(&mut self, n: usize) -> Result<bool> {
        while self.buf.len() - self.pos < n {
            let Some(pending) = self.next_chunk.take() else {
                return Ok(false);
            };
            let (file, mut chunk) = pending.await.map_err(io::Error::other)??;
            if chunk.is_empty() {
                return Ok(false);
            }
            if self.pos == self.buf.len() {
                std::mem::swap(&mut self.buf, &mut chunk);
            } else {
                self.buf.drain(..self.pos);
                self.buf.extend_from_slice(&chunk);
            }
            self.pos = 0;
            self.next_chunk = Some(read_chunk(file, chunk, self.chunk_size));
        }
        Ok(true)
    }

    pub(crate) fn unread(&self) -> &[u8] {
        &self.buf[self.pos..]
    }

    /// Advance past `n` buffered bytes, returning them
    pub(crate) fn consume(&mut self, n: usize) -> &[u8] {
        let start = self.pos;
        self.pos += n;
        &self.buf[start..self.pos]
    }
}

type ChunkRead = JoinHandle<io::Result<(std::fs::File, Vec<u8>)>>;

fn read_chunk(mut file: std::fs::File, mut chunk: Vec<u8>, size: usize) -> ChunkRead {
    tokio::task::spawn_blocking(move || {
        use std::io::Read;
        chunk.resize(size, 0);
        let n = file.read(&mut chunk)?;
        chunk.truncate(n);
        Ok((file, chunk))
    })
}

// ── encoding ────────────────────────────────────────────────────────

pub(crate) fn push_u8(out: &mut Vec<u8>, v: u8) {
    out.push(v);
}
pub(crate) fn push_u16(out: &mut Vec<u8>, v: u16) {
    out.extend_from_slice(&v.to_le_bytes());
}
pub(crate) fn push_u32(out: &mut Vec<u8>, v: u32) {
    out.extend_from_slice(&v.to_le_bytes());
}
pub(crate) fn push_i32(out: &mut Vec<u8>, v: i32) {
    out.extend_from_slice(&v.to_le_bytes());
}
pub(crate) fn push_u64(out: &mut Vec<u8>, v: u64) {
    out.extend_from_slice(&v.to_le_bytes());
}
pub(crate) fn push_bytes(out: &mut Vec<u8>, b: &[u8]) {
    push_u32(out, b.len() as u32);
    out.extend_from_slice(b);
}

fn encode_chunk_into(out: &mut Vec<u8>, c: &ToastChunk) {
    out.reserve(44 + c.chunk_data.len());
    push_u32(out, c.db_oid);
    push_u32(out, c.toast_relid);
    push_u32(out, c.value_id);
    push_u32(out, c.chunk_seq);
    push_u64(out, c.source_lsn);
    push_u32(out, c.blkno);
    push_u16(out, c.offnum);
    push_bytes(out, &c.chunk_data);
}

fn encode_toast_delete_into(out: &mut Vec<u8>, d: &ToastDelete) {
    push_u32(out, d.db_oid);
    push_u32(out, d.toast_relid);
    push_u32(out, d.blkno);
    push_u16(out, d.offnum);
    push_u64(out, d.source_lsn);
}

fn encode_raw_into(out: &mut Vec<u8>, r: &RawRecord) {
    out.reserve(32 + r.approx_bytes());
    push_u32(out, r.xid);
    push_u8(out, r.rm);
    push_u8(out, r.info);
    push_u64(out, r.source_lsn);
    push_u16(out, r.page_magic);
    push_bytes(out, &r.main_data);
    push_u32(out, r.blocks.len() as u32);
    for b in &r.blocks {
        push_u8(out, b.block_id);
        push_u8(out, b.fork_flags);
        push_u16(out, b.data_length);
        push_u16(out, b.image_length);
        push_u16(out, b.hole_offset);
        push_u16(out, b.hole_length);
        push_u8(out, b.bimg_info);
        push_u32(out, b.spc_node);
        push_u32(out, b.db_node);
        push_u32(out, b.rel_node);
        push_u32(out, b.block_no);
        push_bytes(out, &b.image);
        push_bytes(out, &b.data);
    }
}

fn encode_input_into(out: &mut Vec<u8>, i: &HeapInput) {
    out.reserve(32 + i.bytes.len());
    push_u32(out, i.xid);
    push_u8(out, i.rm);
    push_u8(out, i.info);
    push_u64(out, i.source_lsn);
    push_u16(out, i.tuples);
    push_u32(out, i.main_len);
    push_u8(out, u8::from(i.has_block));
    push_bytes(out, &i.bytes);
}

// ── decoding ────────────────────────────────────────────────────────

pub(crate) struct Cursor<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Cursor<'a> {
    pub(crate) fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    pub(crate) fn need(&mut self, n: usize) -> Result<&'a [u8]> {
        if self.pos + n > self.buf.len() {
            return Err(SpillError::Format {
                offset: self.pos,
                detail: format!("short read: need {n}, have {}", self.buf.len() - self.pos),
            });
        }
        let s = &self.buf[self.pos..self.pos + n];
        self.pos += n;
        Ok(s)
    }

    fn take<const N: usize>(&mut self) -> Result<[u8; N]> {
        Ok(self.need(N)?.try_into().unwrap())
    }

    pub(crate) fn u8(&mut self) -> Result<u8> {
        self.take().map(|[b]| b)
    }
    pub(crate) fn u16(&mut self) -> Result<u16> {
        self.take().map(u16::from_le_bytes)
    }
    pub(crate) fn u32(&mut self) -> Result<u32> {
        self.take().map(u32::from_le_bytes)
    }
    pub(crate) fn i32(&mut self) -> Result<i32> {
        self.take().map(i32::from_le_bytes)
    }
    pub(crate) fn u64(&mut self) -> Result<u64> {
        self.take().map(u64::from_le_bytes)
    }
    pub(crate) fn bytes(&mut self) -> Result<Vec<u8>> {
        let n = self.u32()? as usize;
        Ok(self.need(n)?.to_vec())
    }
}

fn decode_chunk(c: &mut Cursor) -> Result<ToastChunk> {
    let db_oid = c.u32()?;
    let toast_relid = c.u32()?;
    let value_id = c.u32()?;
    let chunk_seq = c.u32()?;
    let source_lsn = c.u64()?;
    let blkno = c.u32()?;
    let offnum = c.u16()?;
    let chunk_data = bytes::Bytes::from(c.bytes()?);
    Ok(ToastChunk {
        db_oid,
        toast_relid,
        value_id,
        chunk_seq,
        source_lsn,
        blkno,
        offnum,
        chunk_data,
    })
}

fn decode_toast_delete(c: &mut Cursor) -> Result<ToastDelete> {
    Ok(ToastDelete {
        db_oid: c.u32()?,
        toast_relid: c.u32()?,
        blkno: c.u32()?,
        offnum: c.u16()?,
        source_lsn: c.u64()?,
    })
}

fn decode_input(c: &mut Cursor) -> Result<HeapInput> {
    let xid = c.u32()?;
    let rm = c.u8()?;
    let info = c.u8()?;
    let source_lsn = c.u64()?;
    let tuples = c.u16()?;
    let main_len = c.u32()?;
    let has_block = c.u8()? != 0;
    let bytes = c.bytes()?.into_boxed_slice();
    if main_len as usize > bytes.len() {
        return Err(SpillError::Format {
            offset: c.pos,
            detail: format!("input main_data {main_len} exceeds {} bytes", bytes.len()),
        });
    }
    Ok(HeapInput {
        xid,
        rm,
        info,
        source_lsn,
        tuples,
        bytes,
        main_len,
        has_block,
    })
}

fn decode_raw(c: &mut Cursor) -> Result<RawRecord> {
    let xid = c.u32()?;
    let rm = c.u8()?;
    let info = c.u8()?;
    let source_lsn = c.u64()?;
    let page_magic = c.u16()?;
    let main_data = c.bytes()?;
    let nblocks = c.u32()? as usize;
    let mut blocks = Vec::with_capacity(nblocks);
    for _ in 0..nblocks {
        blocks.push(RawBlock {
            block_id: c.u8()?,
            fork_flags: c.u8()?,
            data_length: c.u16()?,
            image_length: c.u16()?,
            hole_offset: c.u16()?,
            hole_length: c.u16()?,
            bimg_info: c.u8()?,
            spc_node: c.u32()?,
            db_node: c.u32()?,
            rel_node: c.u32()?,
            block_no: c.u32()?,
            image: c.bytes()?,
            data: c.bytes()?,
        });
    }
    Ok(RawRecord {
        xid,
        rm,
        info,
        source_lsn,
        page_magic,
        main_data,
        blocks,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::decode::datum::build;
    use tempfile::tempdir;

    fn sample_descriptor(rel_node: u32) -> Arc<RelDescriptor> {
        Arc::new(RelDescriptor {
            rfn: RelFileNode {
                spc_node: 1663,
                db_node: 5,
                rel_node,
            },
            oid: rel_node,
            toast_oid: 16400,
            namespace_oid: 2200,
            rel_name: crate::schema::RelName::new("public", "spill_t"),
            kind: b'r',
            persistence: b'p',
            ancestors: Vec::new(),
            replident: crate::schema::ReplIdent::Full {
                pk_attnums: Some(vec![1]),
            },
            attributes: vec![crate::schema::RelAttr {
                attnum: 1,
                name: "id".into(),
                type_oid: 23,
                typmod: -1,
                not_null: true,
                dropped: false,
                type_name: "int4".into(),
                type_byval: true,
                type_len: 4,
                type_align: b'i',
                type_storage: b'p',
                missing_default: None,
                domain_elem: None,
            }],
        })
    }

    /// Insert of one bytea cell, `body` bytes long
    fn sample_input(xid: u32, lsn: u64, body: usize) -> DescribedInput {
        use crate::decode::heap_decoder::*;
        DescribedHeap {
            decoded: DecodedHeap {
                rfn: RelFileNode::default(),
                xid,
                source_lsn: lsn,
                op: HeapOp::Insert,
                new: Some(DecodedTuple {
                    columns: vec![Some(build::bytes(vec![7; body]))],
                    partial: false,
                }),
                old: None,
            },
            descriptor: sample_descriptor(16385),
            descriptor_valid_from: 0x1000,
        }
        .try_into()
        .unwrap()
    }

    fn sample_chunk(value_id: u32, seq: u32, lsn: u64, body: &[u8]) -> ToastChunk {
        ToastChunk {
            db_oid: 0,
            toast_relid: 16400,
            value_id,
            chunk_seq: seq,
            source_lsn: lsn,
            blkno: 12,
            offnum: 4,
            chunk_data: bytes::Bytes::copy_from_slice(body),
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn batch_round_trip_across_buffers_and_descriptor_reuse() {
        let tmp = tempdir().unwrap();
        let store = SpillStore::new(tmp.path().to_path_buf()).unwrap();
        let mut writer = store.writer(42, 0x1000).await.unwrap();
        let mut expected = Vec::new();
        for i in 0..600 {
            let body = if i == 300 { IO_CHUNK + 17 } else { 1021 };
            let mut input = sample_input(42, 0x2000 + i, body);
            input.descriptor_valid_from += i % 2;
            expected.push(SpillEntry::Input(Box::new(input)));
        }
        writer.write_batch(Vec::new()).await.unwrap();
        for batch in expected.chunks(137) {
            writer.write_batch(batch.to_vec()).await.unwrap();
        }
        let bytes = writer.byte_count();
        assert_eq!(writer.dict.len(), 2);
        let mut reader = writer.finish().await.unwrap();
        assert_eq!(std::fs::metadata(reader.path()).unwrap().len(), bytes);
        for entry in expected {
            assert_eq!(reader.next().await.unwrap(), Some(entry));
        }
        assert!(reader.next().await.unwrap().is_none());
        assert!(reader.next().await.unwrap().is_none(), "EOF stays EOF");
        reader.unlink().await.unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn buffered_reader_rejects_truncated_frame() {
        let tmp = tempdir().unwrap();
        let store = SpillStore::new(tmp.path().to_path_buf()).unwrap();
        for remaining in [1, 3, 5, 31] {
            let mut writer = store.writer(42, remaining).await.unwrap();
            writer
                .write_batch(vec![SpillEntry::Chunk(Box::new(sample_chunk(
                    99,
                    0,
                    0x2000,
                    &vec![7; IO_CHUNK + 1],
                )))])
                .await
                .unwrap();
            let path = writer.finish().await.unwrap().path().to_path_buf();
            let file = OpenOptions::new().write(true).open(&path).await.unwrap();
            file.set_len(4 + remaining).await.unwrap();
            // Open after truncation so first chunk read sees short file
            let mut reader = SpillReader::open(path, IO_CHUNK).await.unwrap();
            assert!(matches!(
                reader.next().await,
                Err(SpillError::Io(e)) if e.kind() == io::ErrorKind::UnexpectedEof
            ));
            reader.unlink().await.unwrap();
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn round_trip_truncate_and_chunk() {
        let tmp = tempdir().unwrap();
        let store = SpillStore::new(tmp.path().to_path_buf()).unwrap();
        let mut w = store.writer(42, 0x1000).await.unwrap();
        let h = Truncate {
            xid: 42,
            source_lsn: 0x2000,
            descriptor: sample_descriptor(16385),
            descriptor_valid_from: 0x1000,
        };
        let c = sample_chunk(99, 0, 0x2100, &[0xDE, 0xAD, 0xBE, 0xEF]);
        w.write_batch(vec![SpillEntry::Truncate(Box::new(h.clone()))])
            .await
            .unwrap();
        w.write_batch(vec![SpillEntry::Chunk(Box::new(c.clone()))])
            .await
            .unwrap();
        let bc = w.byte_count();
        assert!(bc > 0);
        let mut r = w.finish().await.unwrap();
        let truncate = r.next().await.unwrap().unwrap();
        assert_eq!(truncate, SpillEntry::Truncate(Box::new(h)));
        assert!(truncate.into_input().is_none());
        assert_eq!(
            r.next().await.unwrap().unwrap(),
            SpillEntry::Chunk(Box::new(c))
        );
        assert!(r.next().await.unwrap().is_none(), "EOF expected");
        r.unlink().await.unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn round_trip_toast_delete() {
        let tmp = tempdir().unwrap();
        let store = SpillStore::new(tmp.path().to_path_buf()).unwrap();
        let mut w = store.writer(7, 0x100).await.unwrap();
        let d = ToastDelete {
            db_oid: 0,
            toast_relid: 16400,
            blkno: 3,
            offnum: 9,
            source_lsn: 0x2200,
        };
        w.write_batch(vec![SpillEntry::ToastDelete(Box::new(d))])
            .await
            .unwrap();
        let mut r = w.finish().await.unwrap();
        assert_eq!(
            r.next().await.unwrap().unwrap(),
            SpillEntry::ToastDelete(Box::new(d))
        );
        assert!(r.next().await.unwrap().is_none());
        r.unlink().await.unwrap();
    }

    /// Inputs keep only main data and block 0 data, share the descriptor
    /// dictionary, and decode identically after spill
    #[tokio::test(flavor = "current_thread")]
    async fn round_trip_heap_input() {
        let tmp = tempdir().unwrap();
        let store = SpillStore::new(tmp.path().to_path_buf()).unwrap();
        let mut w = store.writer(1, 0x300).await.unwrap();
        let descriptor = crate::xact::xact_buffer::raw_fixtures::int4_descriptor(16480);
        let raw =
            crate::xact::xact_buffer::raw_fixtures::multi_insert_raw(9, 0x4242, 16480, &[5, 6]);
        let input = DescribedInput {
            input: HeapInput::from_parsed(&raw.to_xlog_record(), raw.source_lsn, 2),
            descriptor: descriptor.clone(),
            descriptor_valid_from: 0x100,
        };
        let truncate = Truncate {
            xid: 9,
            source_lsn: 0x4243,
            descriptor,
            descriptor_valid_from: 0x100,
        };
        let entries = vec![
            SpillEntry::Input(Box::new(input.clone())),
            SpillEntry::Truncate(Box::new(truncate)),
            SpillEntry::Input(Box::new(input.clone())),
        ];
        w.write_batch(entries.clone()).await.unwrap();
        let mut r = w.finish().await.unwrap();
        for want in entries {
            let got = r.next().await.unwrap().unwrap();
            if let (SpillEntry::Input(a), SpillEntry::Input(b)) = (&got, &want) {
                assert_eq!(a.decode().unwrap(), b.decode().unwrap());
            }
            assert_eq!(got, want);
        }
        assert!(r.next().await.unwrap().is_none());
        assert_eq!(
            input.input.approx_bytes(),
            std::mem::size_of::<HeapInput>() + raw.main_data.len() + raw.blocks[0].data.len()
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn round_trip_raw_record() {
        let tmp = tempdir().unwrap();
        let store = SpillStore::new(tmp.path().to_path_buf()).unwrap();
        let mut w = store.writer(9, 0x300).await.unwrap();
        let raw = RawRecord {
            xid: 77,
            rm: 10,
            info: 0x80,
            source_lsn: 0x4242,
            page_magic: 0xD114,
            main_data: vec![1, 0, 8],
            blocks: vec![RawBlock {
                block_id: 0,
                fork_flags: 0x20,
                data_length: 4,
                image_length: 100,
                hole_offset: 24,
                hole_length: 7000,
                bimg_info: 0x05,
                spc_node: 1663,
                db_node: 5,
                rel_node: 24680,
                block_no: 3,
                image: vec![0xAB; 100],
                data: vec![1, 2, 3, 4],
            }],
        };
        w.write_batch(vec![SpillEntry::Raw(Box::new(raw.clone()))])
            .await
            .unwrap();
        let mut r = w.finish().await.unwrap();
        assert_eq!(
            r.next().await.unwrap().unwrap(),
            SpillEntry::Raw(Box::new(raw.clone()))
        );
        let rec = raw.to_xlog_record();
        assert_eq!(rec.header.xact_id, 77, "writer xid restored for _xid");
        assert_eq!(rec.header.resource_manager_id, 10);
        assert_eq!(rec.header.info, 0x80);
        assert_eq!(rec.blocks.len(), 1);
        assert_eq!(rec.blocks[0].header.location.block_no, 3);
        assert_eq!(rec.blocks[0].header.image_header.hole_length, 7000);
        assert_eq!(&*rec.main_data, &[1, 0, 8]);
        assert_eq!(
            raw.rfn(),
            Some(RelFileNode {
                spc_node: 1663,
                db_node: 5,
                rel_node: 24680,
            })
        );
        assert!(r.next().await.unwrap().is_none());
        r.unlink().await.unwrap();
    }

    #[test]
    fn drop_redundant_images_keeps_image_only_block() {
        let block = |data_length: u16, image_length: u16| RawBlock {
            block_id: 0,
            fork_flags: 0x10 | 0x20,
            data_length,
            image_length,
            hole_offset: 24,
            hole_length: 7000,
            bimg_info: 0x05,
            spc_node: 1663,
            db_node: 5,
            rel_node: 24681,
            block_no: 0,
            image: vec![0xAB; image_length as usize],
            data: vec![7; data_length as usize],
        };
        let mut raw = RawRecord {
            xid: 5,
            rm: 10,
            info: 0,
            source_lsn: 0x50,
            page_magic: 0xD114,
            main_data: vec![8],
            // block 0 carries both, block 1 image only (rewrite toast chunk)
            blocks: vec![block(4, 100), block(0, 100)],
        };
        let before = raw.approx_bytes();
        raw.drop_redundant_images();
        assert!(raw.blocks[0].image.is_empty(), "unread image dropped");
        assert_eq!(raw.blocks[0].image_length, 0);
        assert_eq!(raw.blocks[0].fork_flags & 0x10, 0, "HAS_IMAGE cleared");
        assert_eq!(raw.blocks[0].data, [7; 4], "decode input kept");
        assert_eq!(
            raw.blocks[1].image.len(),
            100,
            "image-only block is the FPI-restore path's only input",
        );
        assert!(raw.approx_bytes() < before);
        // Rebuilt record agrees: block 0 reads as data-carrying, block 1 not
        let rec = raw.to_xlog_record();
        assert!(!rec.blocks[0].header.has_image());
        assert!(rec.blocks[0].header.has_data());
        assert!(rec.blocks[1].header.has_image());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn clear_wipes_store_dir_only() {
        let tmp = tempdir().unwrap();
        let store = SpillStore::new(crate::fs::scratch_dir(tmp.path())).unwrap();
        let mut w1 = store.writer(1, 0).await.unwrap();
        w1.write_batch(vec![SpillEntry::Input(Box::new(sample_input(1, 0, 8)))])
            .await
            .unwrap();
        // Drop without finish() so file stays on disk
        drop(w1);
        let bystander = tmp.path().join("README");
        tokio::fs::write(&bystander, b"keep me").await.unwrap();
        store.clear().unwrap();
        assert!(bystander.exists(), "durable root file must survive clear()");
        assert_eq!(std::fs::read_dir(store.dir()).unwrap().count(), 0);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn unlink_on_writer_removes_file() {
        let tmp = tempdir().unwrap();
        let store = SpillStore::new(tmp.path().to_path_buf()).unwrap();
        let mut w = store.writer(7, 0).await.unwrap();
        w.write_batch(vec![SpillEntry::Input(Box::new(sample_input(7, 0, 8)))])
            .await
            .unwrap();
        let path = w.path().to_path_buf();
        assert!(path.exists());
        w.unlink().await.unwrap();
        assert!(!path.exists(), "writer.unlink() must remove file");
    }

    /// Already-gone files unlink clean, anything else surfaces
    #[tokio::test(flavor = "current_thread")]
    async fn unlink_tolerates_only_missing_files() {
        let tmp = tempdir().unwrap();
        let store = SpillStore::new(tmp.path().to_path_buf()).unwrap();
        let w = store.writer(7, 0).await.unwrap();
        std::fs::remove_file(w.path()).unwrap();
        w.unlink().await.unwrap();
        let w = store.writer(8, 0).await.unwrap();
        std::fs::remove_file(w.path()).unwrap();
        std::fs::create_dir(w.path()).unwrap();
        assert!(matches!(w.unlink().await, Err(SpillError::Io(_))));

        let w = BodySpoolWriter::create(tmp.path(), 9, 0x10, None).unwrap();
        std::fs::remove_file(w.shared().path()).unwrap();
        w.unlink().unwrap();
        let w = BodySpoolWriter::create(tmp.path(), 10, 0x10, None).unwrap();
        std::fs::remove_file(w.shared().path()).unwrap();
        std::fs::create_dir(w.shared().path()).unwrap();
        assert!(matches!(w.unlink(), Err(SpillError::Io(_))));
    }

    #[test]
    fn body_spool_flushes_at_io_chunk() {
        let tmp = tempdir().unwrap();
        let mut w = BodySpoolWriter::create(tmp.path(), 7, 0x1000, None).unwrap();
        let body = vec![3u8; IO_CHUNK];
        let r = w.append(&body).unwrap();
        let on_disk = |w: &BodySpoolWriter| std::fs::metadata(w.shared().path()).unwrap().len();
        assert_eq!(on_disk(&w), IO_CHUNK as u64);
        w.flush().unwrap();
        assert_eq!(on_disk(&w), IO_CHUNK as u64);
        assert_eq!(w.shared().read(r).unwrap(), body);
    }

    #[test]
    fn body_spool_appends_reads_and_survives_unlink() {
        let tmp = tempdir().unwrap();
        let mut w = BodySpoolWriter::create(tmp.path(), 7, 0x1000, None).unwrap();
        let a = w.append(b"hello").unwrap();
        let b = w.append(b"world!").unwrap();
        assert_eq!((a.offset, a.len), (0, 5));
        assert_eq!((b.offset, b.len), (5, 6));
        w.flush().unwrap();
        let shared = w.shared().clone();
        assert_eq!(shared.read(a).unwrap(), b"hello");
        assert_eq!(shared.read(b).unwrap(), b"world!");
        let name = shared
            .path()
            .file_name()
            .unwrap()
            .to_string_lossy()
            .into_owned();
        assert!(name.starts_with("toastbody-") && name.ends_with(".bin"));
        let path = shared.path().to_path_buf();
        w.unlink().unwrap();
        assert!(!path.exists(), "unlink removes the name");
        // Open fd pins data: readers holding the Arc stay valid
        assert_eq!(shared.read(b).unwrap(), b"world!");
    }

    /// Unlink drops the pathname only: the spool-bytes gauge stays
    /// charged while a reader view holds the fd (blocks stay allocated),
    /// releasing with the last owner
    #[tokio::test(flavor = "current_thread")]
    async fn spool_gauge_releases_with_last_reader() {
        let tmp = tempdir().unwrap();
        let gauge = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let mut w = BodySpoolWriter::create(tmp.path(), 5, 0x30, Some(gauge.clone())).unwrap();
        w.append(&[7u8; 48]).unwrap();
        w.flush().unwrap();
        let reader = w.shared().clone();
        w.unlink().unwrap();
        assert_eq!(
            gauge.load(std::sync::atomic::Ordering::Relaxed),
            48,
            "open reader pins disk bytes"
        );
        drop(reader);
        assert_eq!(gauge.load(std::sync::atomic::Ordering::Relaxed), 0);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn clear_wipes_body_spools_too() {
        let tmp = tempdir().unwrap();
        let store = SpillStore::new(tmp.path().to_path_buf()).unwrap();
        let mut w = BodySpoolWriter::create(tmp.path(), 3, 0x20, None).unwrap();
        w.append(b"x").unwrap();
        w.flush().unwrap();
        let path = w.shared().path().to_path_buf();
        // Simulate crash: writer dropped without unlink
        drop(w);
        assert!(path.exists());
        store.clear().unwrap();
        assert!(!path.exists(), "startup wipe reclaims body spools");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn malformed_tag_surfaces_format_error() {
        let tmp = tempdir().unwrap();
        let path = tmp.path().join("xid-0000000000-0000000000000000.bin");
        // Valid header + tag=255 + len=0 + no body; tag=255 trips entry dispatch
        let mut bytes = Vec::with_capacity(6 + 5);
        bytes.extend_from_slice(&SPILL_MAGIC);
        bytes.extend_from_slice(&SPILL_VERSION.to_le_bytes());
        bytes.extend_from_slice(&[255u8, 0u8, 0u8, 0u8, 0u8]);
        tokio::fs::write(&path, &bytes).await.unwrap();
        let mut r = SpillReader::open(path, IO_CHUNK).await.unwrap();
        let err = r.next().await.expect_err("must error on bad tag");
        match err {
            SpillError::Format { detail, .. } => {
                assert!(detail.contains("unknown entry tag"), "{detail}");
            }
            other => panic!("expected Format, got {other:?}"),
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn corrupt_dict_frames_surface_format_error() {
        let frame = |tag: u8, body: &[u8]| {
            let mut v = vec![tag];
            v.extend_from_slice(&(body.len() as u32).to_le_bytes());
            v.extend_from_slice(body);
            v
        };
        let mut descriptor = 0x40u64.to_le_bytes().to_vec();
        encode_descriptor_bytes(&mut descriptor, &sample_descriptor(16385));
        let mut trailing = descriptor.clone();
        trailing.push(0);
        let mut garbled = 0x40u64.to_le_bytes().to_vec();
        garbled.push(0xFF);
        let cases = [
            (
                frame(TAG_TRUNCATE, &0u32.to_le_bytes()),
                "dict id 0, only 0 defined",
            ),
            (frame(TAG_DESCRIPTOR, &garbled), "short read"),
            (
                frame(TAG_DESCRIPTOR, &trailing),
                "descriptor body length mismatch",
            ),
        ];
        let tmp = tempdir().unwrap();
        for (i, (body, want)) in cases.into_iter().enumerate() {
            let path = tmp.path().join(format!("xid-{i:010}-0000000000000000.bin"));
            let mut bytes = SPILL_MAGIC.to_vec();
            bytes.extend_from_slice(&SPILL_VERSION.to_le_bytes());
            bytes.extend_from_slice(&body);
            tokio::fs::write(&path, &bytes).await.unwrap();
            let mut r = SpillReader::open(path, IO_CHUNK).await.unwrap();
            let err = r.next().await.expect_err(want);
            assert!(
                matches!(&err, SpillError::Format { detail, .. } if detail.contains(want)),
                "{want}: {err:?}"
            );
        }
        let path = tmp.path().join("xid-0000000009-0000000000000000.bin");
        let mut bytes = SPILL_MAGIC.to_vec();
        bytes.extend_from_slice(&SPILL_VERSION.to_le_bytes());
        bytes.extend_from_slice(&frame(TAG_DESCRIPTOR, &descriptor));
        tokio::fs::write(&path, &bytes).await.unwrap();
        let mut r = SpillReader::open(path, IO_CHUNK).await.unwrap();
        assert!(r.next().await.unwrap().is_none());
        assert_eq!(r.dict.len(), 1);
    }

    #[test]
    fn cursor_short_read_surfaces_format_error() {
        let mut cur = Cursor::new(&[1u8, 2]);
        let err = cur.u32().unwrap_err();
        assert!(matches!(err, SpillError::Format { offset: 0, .. }));
    }

    #[test]
    fn input_main_len_past_bytes_surfaces_format_error() {
        let mut buf = Vec::new();
        encode_input_into(
            &mut buf,
            &HeapInput {
                xid: 1,
                rm: 10,
                info: 0,
                source_lsn: 2,
                tuples: 1,
                bytes: Box::new([0; 3]),
                main_len: 4,
                has_block: false,
            },
        );
        let err = decode_input(&mut Cursor::new(&buf)).unwrap_err();
        assert_eq!(
            err.to_string(),
            SpillError::Format {
                offset: buf.len(),
                detail: "input main_data 4 exceeds 3 bytes".into(),
            }
            .to_string()
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn writer_unlink_tolerates_already_gone() {
        let tmp = tempdir().unwrap();
        let store = SpillStore::new(tmp.path().to_path_buf()).unwrap();
        let w = store.writer(13, 0).await.unwrap();
        let path = w.path().to_path_buf();
        // Remove file out from under the writer; unlink() must swallow NotFound
        tokio::fs::remove_file(&path).await.unwrap();
        w.unlink().await.unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn reader_unlink_tolerates_already_gone() {
        let tmp = tempdir().unwrap();
        let store = SpillStore::new(tmp.path().to_path_buf()).unwrap();
        let mut w = store.writer(14, 0).await.unwrap();
        w.write_batch(vec![SpillEntry::Input(Box::new(sample_input(14, 0, 8)))])
            .await
            .unwrap();
        let r = w.finish().await.unwrap();
        tokio::fs::remove_file(r.path()).await.unwrap();
        r.unlink().await.unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn clear_returns_ok_when_dir_vanished() {
        let tmp = tempdir().unwrap();
        let store = SpillStore::new(tmp.path().to_path_buf()).unwrap();
        // read_dir returns NotFound, clear must absorb
        tokio::fs::remove_dir_all(tmp.path()).await.unwrap();
        store.clear().unwrap();
    }
}
