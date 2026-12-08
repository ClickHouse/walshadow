//! Streaming filter pipeline. Wraps `StreamingWalker` in a
//! segment-aligned accumulator consuming WAL byte chunks from wal-rus's
//! `START_REPLICATION` CopyData stream, dispatching to per-record +
//! per-segment sinks at record cadence.
//!
//! ```text
//!   wal-rus CopyData('w') chunks
//!              v
//!     +-----------------+
//!     |  WalStream::push|  base_lsn aligned to segment boundary
//!     +--------+--------+  extends StreamingWalker buffer
//!              | per record completing
//!              v
//!      Filter::decide_record
//!         /            \
//!        v              v
//!   noop_replace (ToDecoder)  rewrite_record
//!              |              (in place)
//!              v
//!         RecordBytesSink  (shadow wire — §3)
//!              v
//!         RecordSink       (BufferingDecoderSink, MetricsRecordSink, ...)
//!              |
//!              + segment fills (16 MiB accumulated)
//!              v
//!         SegmentSink       (DirSegmentSink — archive fallback + retention)
//! ```
//!
//! `CREATE TABLESPACE` keeps its route but loses its path
//! ([`blank_tablespace_path`]), landing in place on shadow.
//!
//! Per-record dispatch fires the moment a record's last byte arrives;
//! segment-level dispatch fires on segment boundary with already-filtered
//! bytes. No re-parse, no second walk.

use std::path::PathBuf;

use thiserror::Error;
use walrus::pg::wal::segment::SegmentName;
use walrus::pg::walparser::{
    ParseError, RmId, X_LOG_RECORD_ALIGNMENT, X_LOG_SWITCH, XLogRecord, parse_record_from_bytes,
};

use crate::filter::header_walk;
use crate::filter::rewrite::{blank_tablespace_path, is_tablespace_create, noop_replace};
use crate::filter::{Filter, Touch};
use crate::pos::{Floor, Pos};
#[cfg(test)]
use crate::record::{
    CollectingRecordSink, CollectingSegmentSink, CompositeRecordSink, MetricsRecordSink,
    WAL_SEG_SIZE,
};
use crate::record::{
    NoopBytesSink, Record, RecordBytesSink, RecordSink, Route, SegmentSink, SinkError,
};
use crate::source::resume_prefix::ResumePrefix;
#[cfg(test)]
use crate::source::segment_sink::{DirSegmentSink, SegFsync};
use crate::source::streaming_walker::{CompletedRecord, StreamingWalker, WalkError};

/// Staging bounds. Replay pushes whole segments, so without them a full
/// segment of records stages before shadow sees a byte; byte bound matches
/// walsender's `MAX_SEND_SIZE` so replay ships at streaming cadence
const STAGED_MAX_BYTES: usize = 128 * 1024;
const STAGED_MAX_RECORDS: usize = 4096;

/// How far past a command boundary to look in buffered WAL for proof that
/// no row needs its catalog read
const LOOKAHEAD_MAX_BYTES: usize = if cfg!(test) { 512 } else { 1024 * 1024 };
const LOOKAHEAD_MAX_RECORDS: usize = if cfg!(test) { 8 } else { 4096 };

/// Decoder routing needs a block or relation-naming main data, and the walker
/// hands over whole records, so a NOOP always fits
const NOOP_FITS: &str = "decoder-routed record too small for NOOP";

#[derive(Debug, Error)]
pub enum WalStreamError {
    #[error("walk segment {seg}: {source}")]
    Walk {
        seg: String,
        #[source]
        source: WalkError,
    },
    #[error("parse record at offset {offset}: {source}")]
    Parse {
        offset: usize,
        #[source]
        source: ParseError,
    },
    #[error("commit payload at offset {offset}: {source}")]
    Payload {
        offset: usize,
        #[source]
        source: crate::decode::wal_xact::XactPayloadError,
    },
    #[error("misaligned push: expected lsn {expected:#X}, got {got:#X}")]
    Misaligned { expected: u64, got: u64 },
    #[error("timeline {next_tli} does not follow {current_tli}")]
    TimelineNotAbove { current_tli: u32, next_tli: u32 },
    #[error("fork at {switch_lsn:#X} is above the consumed frontier {next_lsn:#X}")]
    ForkAboveFrontier { switch_lsn: u64, next_lsn: u64 },
    #[error("fork at {switch_lsn:#X} is behind bytes already dispatched through {dispatched:#X}")]
    ForkBehindDispatched { switch_lsn: u64, dispatched: u64 },
    #[error("base lsn {0:#X} not segment-aligned")]
    UnalignedBase(u64),
    #[error("segment size {0} is not a power of two")]
    SegSize(u64),
    #[error("sink: {0}")]
    Sink(#[from] SinkError),
    #[error("shadow replay eligibility: {0:#}")]
    ShadowRelations(#[source] anyhow::Error),
    #[error("resume continuation: {0:#}")]
    ResumePrefix(#[source] anyhow::Error),
    #[error("stream poisoned by prior error; create a fresh WalStream to resume")]
    Poisoned,
}

/// Segment-aligned record-cadence WAL filter.
///
/// Bytes pushed via [`push`](Self::push) must arrive in contiguous LSN
/// order from `base_lsn`. Owns the [`Filter`] so `CatalogTracker` state
/// (every `XLOG_RELMAP_UPDATE`, every decoded pg_class write) survives
/// segment boundaries, and the `StreamingWalker` so the per-page
/// parser carries pending state across `push` calls.
pub struct WalStream {
    timeline: u32,
    seg_size: u64,
    next_lsn: u64,
    /// LSN of `walker.buffer()[0]`. Always segment-aligned.
    current_lsn: u64,
    walker: StreamingWalker,
    filter: Filter,
    /// Defaults to [`NoopBytesSink`]; production swaps in
    /// [`crate::source::shadow_stream::ShadowStreamSink`].
    bytes_sink: Box<dyn RecordBytesSink + Send>,
    /// Segment-relative offset of the highest byte framed onto bytes_sink;
    /// reset to `0` at segment boundary.
    wire_offset: usize,
    /// Records parsed but not yet dispatched, and the segment-relative end
    /// of their bytes; shipped ahead of their dispatch
    staged: Vec<Staged>,
    staged_end: usize,
    /// Command boundaries in `staged` still looking ahead, in order
    windows: Vec<Window>,
    /// CRC32C of the raw source bytes consumed in the current segment,
    /// `[raw_crc_from, next_lsn)`. What a fork verify compares against: the
    /// walker buffer cannot answer, because every dropped record is rewritten
    /// in place, and retaining the raw bytes would mean a second copy of every
    /// segment.
    raw_crc: u32,
    raw_crc_from: u64,
    poisoned: bool,
    resume_prefix: Option<ResumePrefix>,
}

/// [`WalStream`] before its first push. Swapping the bytes sink mid-stream
/// would leave bytes already dispatched unreceived by the new sink, and filter
/// scope set late would misroute records already decided
pub struct WalStreamBuilder(WalStream);

impl WalStreamBuilder {
    /// Preserve continuation of a record already rewritten before resume.
    /// `dirs` rank by trust: the first holding the resume segment wins
    pub async fn preserve_resume_prefix(&mut self, dirs: &[PathBuf]) -> Result<(), WalStreamError> {
        let s = &mut self.0;
        s.resume_prefix = ResumePrefix::load(dirs, s.timeline, s.seg_size, s.next_lsn)
            .await
            .map_err(WalStreamError::ResumePrefix)?;
        if let Some(prefix) = &s.resume_prefix {
            tracing::info!(
                start_lsn = format_args!("{:#X}", s.next_lsn),
                end_lsn = format_args!("{:#X}", prefix.end_lsn()),
                "preserving filtered resume continuation"
            );
        }
        Ok(())
    }

    pub fn filter(&self) -> &Filter {
        &self.0.filter
    }

    pub fn filter_mut(&mut self) -> &mut Filter {
        &mut self.0.filter
    }

    pub fn set_bytes_sink(&mut self, sink: Box<dyn RecordBytesSink + Send>) {
        self.0.bytes_sink = sink;
    }

    pub fn start(self) -> WalStream {
        self.0
    }
}

struct Staged {
    record: Record<'static>,
    /// Segment-relative end of the record's bytes
    end: usize,
    parks: bool,
    touch: Touch,
}

/// Row writes seen after one staged command boundary
struct Window {
    /// Index into `staged`
    at: usize,
    rows: Vec<walrus::pg::walparser::RelFileNode>,
}

/// Digest of the ancestor bytes a descendant repeats, from
/// [`WalStream::fork_prefix`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ForkPrefix {
    /// Start of the segment the digest covers
    pub from: u64,
    /// One past the last byte digested
    pub through: u64,
    pub crc: u32,
}

impl WalStream {
    pub fn new(
        timeline: u32,
        seg_size: u64,
        start_lsn: Pos<Floor>,
    ) -> Result<Self, WalStreamError> {
        if !seg_size.is_power_of_two() {
            return Err(WalStreamError::SegSize(seg_size));
        }
        let start_lsn = start_lsn.get();
        if !start_lsn.is_multiple_of(seg_size) {
            return Err(WalStreamError::UnalignedBase(start_lsn));
        }
        Ok(Self {
            timeline,
            seg_size,
            next_lsn: start_lsn,
            current_lsn: start_lsn,
            walker: StreamingWalker::new(seg_size as usize),
            filter: Filter::new(),
            bytes_sink: Box::new(NoopBytesSink),
            wire_offset: 0,
            staged: Vec::new(),
            staged_end: 0,
            windows: Vec::new(),
            raw_crc: 0,
            raw_crc_from: start_lsn,
            poisoned: false,
            resume_prefix: None,
        })
    }

    /// Stream that needs a bytes sink, resume prefix, or filter scope, all of
    /// which are fixed before the first [`push`](Self::push)
    pub fn builder(
        timeline: u32,
        seg_size: u64,
        start_lsn: Pos<Floor>,
    ) -> Result<WalStreamBuilder, WalStreamError> {
        Self::new(timeline, seg_size, start_lsn).map(WalStreamBuilder)
    }

    /// Stats here are cumulative across every segment this stream processed.
    pub fn filter(&self) -> &Filter {
        &self.filter
    }

    pub fn filter_mut(&mut self) -> &mut Filter {
        &mut self.filter
    }

    pub fn align_down(lsn: u64, seg_size: u64) -> u64 {
        lsn - (lsn % seg_size)
    }

    /// Read cursor: where a restart of this stream resumes
    pub fn next_lsn(&self) -> Pos<Floor> {
        Pos::new(self.next_lsn)
    }

    /// LSN one past the end of the last `on_segment` call. Raw: read as the
    /// filter frontier, as a shadow-replay target, and as a wire offset
    pub fn dispatched_lsn(&self) -> u64 {
        self.current_lsn
    }

    /// Append bytes starting at LSN `lsn`. Per-record cadence:
    /// filter+rewrite → `bytes_sink` (shadow wire) → `record_sink`
    /// (decoder + observers). `segment_sink` fires at the 16 MiB
    /// boundary as the archive fallback artifact.
    pub async fn push(
        &mut self,
        lsn: u64,
        bytes: &[u8],
        record_sink: &mut (dyn RecordSink + Send),
        segment_sink: &mut (dyn SegmentSink + Send),
    ) -> Result<u64, WalStreamError> {
        if self.poisoned {
            return Err(WalStreamError::Poisoned);
        }
        if lsn != self.next_lsn {
            return Err(WalStreamError::Misaligned {
                expected: self.next_lsn,
                got: lsn,
            });
        }
        self.digest_raw(lsn, bytes);
        let mut data = bytes;
        let mut cur_lsn = lsn;
        let chunk_cap = self.seg_size as usize;
        while !data.is_empty() {
            // Bound extend by one seg so multi-seg push buf growth stays
            // predictable; spanning records may push buf past seg_size
            // until they complete + flush back down.
            let take = chunk_cap.min(data.len());
            let chunk = &data[..take];
            if let Some(prefix) = &self.resume_prefix {
                let mut spliced = chunk.to_vec();
                if let Err(error) = prefix.apply(cur_lsn, &mut spliced) {
                    self.poisoned = true;
                    return Err(WalStreamError::ResumePrefix(error));
                }
                self.walker.extend(&spliced);
                if cur_lsn + take as u64 >= prefix.end_lsn() {
                    self.resume_prefix = None;
                }
            } else {
                self.walker.extend(chunk);
            }
            cur_lsn += take as u64;
            data = &data[take..];

            // Drain again after sealing each segment. PostgreSQL may send
            // XLOG_SWITCH and a shutdown checkpoint in one final chunk,
            // leaving no later push to process records in next segment.
            loop {
                if let Err(e) = self.drain_records(record_sink).await {
                    self.poisoned = true;
                    return Err(e);
                }
                match self.try_flush_first_segment(segment_sink).await {
                    Ok(true) => continue,
                    Ok(false) => break,
                    Err(e) => {
                        self.poisoned = true;
                        return Err(e);
                    }
                }
            }
        }
        self.next_lsn = cur_lsn;
        Ok(cur_lsn)
    }

    /// Drain every now-completable record. Fires `bytes_sink` (shadow
    /// wire) before `record_sink` so the catalog gate clears against
    /// shadow's wire-driven apply LSN, not against `restore_command`
    /// segment landing.
    ///
    /// Records stage until one may park on shadow replay
    /// ([`RecordSink::may_park`]), staging crosses a bound, or the walker
    /// runs dry; then they dispatch in order, each run's bytes shipping
    /// ahead of it. A parking record ends its run, so no successor byte
    /// reaches the wire while it holds.
    ///
    /// A parking command boundary first looks ahead through buffered WAL
    /// for the next read covering its relations ([`Self::look_ahead`]).
    /// Nothing past it dispatches until that search ends
    async fn drain_records(
        &mut self,
        record_sink: &mut (dyn RecordSink + Send),
    ) -> Result<(), WalStreamError> {
        loop {
            let completed: CompletedRecord = match self.walker.try_next() {
                Some(Ok(r)) => r,
                Some(Err(source)) => {
                    let seg = self.segment_for_lsn(self.current_lsn).format();
                    return Err(WalStreamError::Walk { seg, source });
                }
                None => {
                    // Source may stay idle, so decide with the bytes at hand
                    self.windows.clear();
                    return self.dispatch_staged(record_sink).await;
                }
            };
            let start_offset = completed.start_offset;
            let page_magic = completed.page_magic;
            let byte_ranges = completed.byte_ranges.clone();
            let last_range = byte_ranges.last().copied().unwrap_or((0, 0));
            let source_lsn = self.current_lsn + start_offset as u64;
            let (record, touch) = if let Some(parsed) = self.filter.route_from_header(
                completed.logical_bytes(self.walker.buffer()),
                page_magic,
                source_lsn,
            ) {
                let record = Record {
                    next_lsn: self.end_rec_ptr(&last_range, &parsed),
                    defer_catalog_decode: self.filter.decide_from_header(&parsed, source_lsn),
                    parsed,
                    source_lsn,
                    page_magic,
                    route: Route::ToDecoder,
                    boundary_info: None,
                    aborted_tree: None,
                };
                (record, Touch::None)
            } else {
                self.decide(&completed, source_lsn, &last_range, record_sink)
                    .await?
            };
            if record.route == Route::ToDecoder {
                // `record` owns the original bytes the decoder reads, so
                // clobbering the buffer with the NOOP is safe.
                match completed.stitched_bytes {
                    // Cross-page: stitch → NOOP → scatter back across
                    // `byte_ranges`.
                    Some(mut bytes) => {
                        noop_replace(&mut bytes).expect(NOOP_FITS);
                        self.walker.rewrite_record(&byte_ranges, &bytes);
                    }
                    // Single-page: contiguous, NOOP in place.
                    None => {
                        let (off, len) = byte_ranges[0];
                        self.walker
                            .rewrite_record_in_place(off, len, noop_replace)
                            .expect(NOOP_FITS);
                    }
                }
            } else if is_tablespace_create(
                record.parsed.header.resource_manager_id,
                record.parsed.header.info,
            ) {
                let mut bytes = completed.logical_bytes(self.walker.buffer()).to_vec();
                if blank_tablespace_path(&mut bytes) {
                    self.walker.rewrite_record(&byte_ranges, &bytes);
                }
            }
            let end = last_range.0 + last_range.1;
            self.staged_end = self.staged_end.max(end);
            let parks = record_sink.may_park(&record);
            self.staged.push(Staged {
                record,
                end,
                parks,
                touch,
            });
            let looked = self.look_ahead();
            if self.windows.is_empty()
                && (parks
                    || looked
                    || self.staged.len() >= STAGED_MAX_RECORDS
                    || self.staged_end - self.wire_offset >= STAGED_MAX_BYTES)
            {
                self.dispatch_staged(record_sink).await?;
            }
        }
    }

    /// Feed the newest staged record to each open window, then open one if
    /// it is a parking command boundary whose own command WAL is known.
    ///
    /// A window ends with proof at a read covering its relations
    /// ([`BoundaryInfo::covers`](crate::record::BoundaryInfo::covers)),
    /// recording the rows written since in `following_rows` for capture to
    /// check. It ends without proof on a [`Touch::Unclear`] record or past
    /// the lookahead bounds, which keeps the read. Return whether any window
    /// was open
    fn look_ahead(&mut self) -> bool {
        let looked = !self.windows.is_empty();
        let newest = self.staged.len() - 1;
        let (end, touch) = (self.staged[newest].end, self.staged[newest].touch);
        let later = self.staged[newest].record.boundary_info.clone();
        let staged = &mut self.staged;
        self.windows.retain_mut(|w| {
            let from = &mut staged[w.at];
            if touch == Touch::Unclear
                || newest - w.at > LOOKAHEAD_MAX_RECORDS
                || end - from.end > LOOKAHEAD_MAX_BYTES
            {
                return false;
            }
            if let Touch::Row(rfn) = touch
                && !w.rows.contains(&rfn)
            {
                w.rows.push(rfn);
            }
            let info = from
                .record
                .boundary_info
                .as_mut()
                .expect("window on a boundary");
            if !later.as_ref().is_some_and(|l| l.covers(info)) {
                return true;
            }
            std::sync::Arc::make_mut(info).following_rows = Some(std::mem::take(&mut w.rows));
            false
        });
        let s = &self.staged[newest];
        if s.parks
            && s.record.boundary_info.as_ref().is_some_and(|b| {
                matches!(b.kind, crate::record::BoundaryKind::Command { .. })
                    && b.preceding_rows.is_some()
            })
        {
            self.windows.push(Window {
                at: newest,
                rows: Vec::new(),
            });
        }
        looked
    }

    /// Full parse and routing verdict of `completed`
    async fn decide(
        &mut self,
        completed: &CompletedRecord,
        source_lsn: u64,
        last_range: &(usize, usize),
        record_sink: &mut (dyn RecordSink + Send),
    ) -> Result<(Record<'static>, Touch), WalStreamError> {
        let offset = completed.start_offset;
        let page_magic = completed.page_magic;
        // Materialise to `'static` so the in-place NOOP can take
        // `&mut self.walker`, and the decoder reads the original bytes
        // after the shadow stream is clobbered. Skip the copy when
        // dispatch reads only the header
        let (record, touch) = {
            let parsed =
                parse_record_from_bytes(completed.logical_bytes(self.walker.buffer()), page_magic)
                    .map_err(|source| WalStreamError::Parse { offset, source })?;
            let verdict = self
                .filter
                .decide_record(&parsed, source_lsn, page_magic)
                .map_err(|source| WalStreamError::Payload { offset, source })?;
            let header = Record {
                parsed: header_walk::header_part(&parsed),
                next_lsn: self.end_rec_ptr(last_range, &parsed),
                source_lsn,
                page_magic,
                route: verdict.route,
                boundary_info: verdict.boundary,
                aborted_tree: verdict.aborted_tree,
                defer_catalog_decode: verdict.defer_catalog_decode,
            };
            let record = if record_sink.header_only(&header) {
                header
            } else {
                Record {
                    parsed: parsed.into_owned(),
                    ..header
                }
            };
            (record, verdict.touch)
        };
        self.filter
            .flush_shadow_rels()
            .await
            .map_err(WalStreamError::ShadowRelations)?;
        Ok((record, touch))
    }

    /// Hand staged records to `record_sink` in runs, each ending at a
    /// parking record, shipping a run's bytes ahead of it
    async fn dispatch_staged(
        &mut self,
        record_sink: &mut (dyn RecordSink + Send),
    ) -> Result<(), WalStreamError> {
        let staged = std::mem::take(&mut self.staged);
        let mut run_end = self.staged_end;
        let mut ends: Vec<usize> = staged
            .iter()
            .rev()
            .map(|s| {
                if s.parks {
                    run_end = s.end;
                }
                run_end
            })
            .collect();
        for s in staged {
            self.ship_through(ends.pop().expect("one end per record"))
                .await?;
            record_sink.on_record_owned(s.record).await?;
        }
        self.ship_through(self.staged_end).await
    }

    /// Frame buffer[wire_offset..end] as one chunk: covers page headers and
    /// inter-record padding so shadow's walreceiver sees a stream
    /// byte-identical to disk `restore_command`
    async fn ship_through(&mut self, end: usize) -> Result<(), WalStreamError> {
        if end > self.wire_offset {
            let chunk = &self.walker.buffer()[self.wire_offset..end];
            let start_lsn = self.current_lsn + self.wire_offset as u64;
            self.bytes_sink.on_wire_chunk(start_lsn, chunk).await?;
            self.wire_offset = end;
        }
        Ok(())
    }

    /// Flush the first `seg_size` bytes once a full segment accumulated
    /// AND no in-flight `pending` record straddles seg-0. Returns `true`
    /// if a seg shipped.
    ///
    /// Spanning case (pending seg-0 → seg-1): wait. Once the record
    /// completes, [`rewrite_record`](StreamingWalker::rewrite_record)
    /// applies the NOOP uniformly across both segs, then the next call
    /// ships seg-0 with rewritten partial bytes.
    async fn try_flush_first_segment(
        &mut self,
        segment_sink: &mut (dyn SegmentSink + Send),
    ) -> Result<bool, WalStreamError> {
        let seg_size = self.seg_size as usize;
        let Some(ready) = self.walker.first_segment_ready() else {
            return Ok(false);
        };
        let seg = self.segment_for_lsn(self.current_lsn);
        // Wire tail: if wire_offset < seg_size, the residual span
        // (alignment pad + page header + in-place-rewritten spanning bytes)
        // must ship before seg-0 closes.
        if self.wire_offset < seg_size {
            let trailing_start_lsn = self.current_lsn + self.wire_offset as u64;
            let trailing = &self.walker.buffer()[self.wire_offset..seg_size];
            self.bytes_sink
                .on_wire_chunk(trailing_start_lsn, trailing)
                .await?;
        }
        segment_sink
            .on_segment(seg, &self.walker.buffer()[..seg_size])
            .await?;
        self.walker.truncate_first_segment(ready);
        // Sink may still be writing this segment, so shadow's backfill keeps it
        self.bytes_sink.on_segment_retired(self.current_lsn).await?;
        self.current_lsn += self.seg_size;
        self.wire_offset = self.wire_offset.saturating_sub(seg_size);
        self.staged_end = self.staged_end.saturating_sub(seg_size);
        Ok(true)
    }

    /// Move the stream onto `next_tli`, forked at `switch_lsn`.
    ///
    /// Every complete segment still buffered seals under the ancestor name
    /// first: the fork segment is the only one whose identity changes, matching
    /// PostgreSQL, which copies the ancestor prefix into a descendant-named
    /// file (`XLogInitNewTimeline`). Bytes past the fork are dropped along with
    /// any partial record they carried — that record cannot replay on the new
    /// branch — and filter plus `CatalogTracker` state from complete records
    /// below the fork stands.
    ///
    /// Returns the fork segment's start LSN, where the descendant stream is
    /// requested so the repeated prefix can be verified.
    pub async fn transition_timeline(
        &mut self,
        next_tli: u32,
        switch_lsn: u64,
        segment_sink: &mut (dyn SegmentSink + Send),
    ) -> Result<u64, WalStreamError> {
        if self.poisoned {
            return Err(WalStreamError::Poisoned);
        }
        if next_tli <= self.timeline {
            return Err(WalStreamError::TimelineNotAbove {
                current_tli: self.timeline,
                next_tli,
            });
        }
        if switch_lsn > self.next_lsn {
            return Err(WalStreamError::ForkAboveFrontier {
                switch_lsn,
                next_lsn: self.next_lsn,
            });
        }
        if switch_lsn < self.current_lsn + self.wire_offset as u64 {
            return Err(WalStreamError::ForkBehindDispatched {
                switch_lsn,
                dispatched: self.current_lsn + self.wire_offset as u64,
            });
        }
        self.walker
            .truncate_to((switch_lsn - self.current_lsn) as usize);
        self.next_lsn = switch_lsn;
        // Dropping the partial record can unblock a segment the straddle held
        loop {
            match self.try_flush_first_segment(segment_sink).await {
                Ok(true) => continue,
                Ok(false) => break,
                Err(e) => {
                    self.poisoned = true;
                    return Err(e);
                }
            }
        }
        self.timeline = next_tli;
        Ok(Self::align_down(switch_lsn, self.seg_size))
    }

    /// Adopt a higher timeline at a segment boundary, preserving buffered WAL
    /// `XLogFileReadAnyTLI` (`access/transam/xlogrecovery.c`) reads fork segments
    /// from descendant files, which include ancestor prefixes
    pub fn adopt_timeline(&mut self, tli: u32) -> Result<(), WalStreamError> {
        if tli <= self.timeline {
            return Err(WalStreamError::TimelineNotAbove {
                current_tli: self.timeline,
                next_tli: tli,
            });
        }
        if !self.next_lsn.is_multiple_of(self.seg_size) {
            return Err(WalStreamError::UnalignedBase(self.next_lsn));
        }
        self.timeline = tli;
        Ok(())
    }

    /// Roll raw source bytes into the current segment's digest, restarting at
    /// every segment boundary the input crosses. Keyed off LSN rather than
    /// flush cadence, so a record straddling a boundary cannot shift it.
    fn digest_raw(&mut self, mut lsn: u64, mut bytes: &[u8]) {
        while !bytes.is_empty() {
            let seg_start = Self::align_down(lsn, self.seg_size);
            if self.raw_crc_from != seg_start {
                self.raw_crc = 0;
                self.raw_crc_from = seg_start;
            }
            let room = (seg_start + self.seg_size - lsn) as usize;
            let take = room.min(bytes.len());
            self.raw_crc = crc32c::crc32c_append(self.raw_crc, &bytes[..take]);
            lsn += take as u64;
            bytes = &bytes[take..];
        }
        // Landing exactly on a boundary closes that segment's digest here rather
        // than on the next push, so a fork at that LSN reports the empty segment
        // it belongs to: PostgreSQL creates the descendant's first segment
        // instead of copying an ancestor prefix into it
        // (`XLogInitNewTimeline`, `src/backend/access/transam/xlog.c`).
        if lsn.is_multiple_of(self.seg_size) {
            self.raw_crc = 0;
            self.raw_crc_from = lsn;
        }
    }

    /// Digest of raw ancestor bytes in the segment the stream is filling. Empty
    /// where the frontier sits on a segment boundary, which is the whole prefix
    /// a fork there repeats.
    pub fn fork_prefix(&self) -> ForkPrefix {
        ForkPrefix {
            from: self.raw_crc_from,
            through: self.next_lsn,
            crc: self.raw_crc,
        }
    }

    pub fn timeline(&self) -> u32 {
        self.timeline
    }

    pub fn seg_size(&self) -> u64 {
        self.seg_size
    }

    /// PG `XLogReaderState::EndRecPtr` for a record whose final byte range
    /// is `last_range` (walker-buffer offset + len, base `current_lsn`).
    ///
    /// Ports xlogreader.c's arithmetic: single-page records advance
    /// `RecPtr + MAXALIGN(xl_tot_len)`; page- and segment-spanning records
    /// advance `last_page_addr + page_header_size + MAXALIGN(rem_len)` —
    /// both collapse to aligning the final range's end, since a
    /// continuation range starts at its page's aligned data offset.
    /// `XLOG_SWITCH` pretends to extend to segment end.
    fn end_rec_ptr(&self, last_range: &(usize, usize), parsed: &XLogRecord) -> u64 {
        let (off, len) = *last_range;
        let aligned_len = (len + X_LOG_RECORD_ALIGNMENT - 1) & !(X_LOG_RECORD_ALIGNMENT - 1);
        let mut end = self.current_lsn + off as u64 + aligned_len as u64;
        if parsed.header.resource_manager_id == RmId::Xlog as u8
            && parsed.header.info & 0xF0 == X_LOG_SWITCH
        {
            end += self.seg_size - 1;
            end -= end % self.seg_size;
        }
        end
    }

    fn segment_for_lsn(&self, lsn: u64) -> SegmentName {
        SegmentName::from_lsn(self.timeline, lsn, self.seg_size)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::task_scope;
    use std::pin::Pin;
    use tokio::sync::mpsc;
    use walrus::pg::walparser::RmId;

    #[test]
    fn align_down_rounds_to_segment_boundary() {
        let s = WAL_SEG_SIZE;
        assert_eq!(WalStream::align_down(0, s), 0);
        assert_eq!(WalStream::align_down(s, s), s);
        assert_eq!(WalStream::align_down(s + 1, s), s);
        assert_eq!(WalStream::align_down(s * 2 - 1, s), s);
        assert_eq!(WalStream::align_down(s * 3, s), s * 3);
    }

    #[test]
    fn new_rejects_unaligned_base() {
        let r = WalStream::new(1, WAL_SEG_SIZE, Pos::new(0x1234));
        assert!(matches!(r, Err(WalStreamError::UnalignedBase(_))));
    }

    #[test]
    fn new_rejects_non_power_of_two_seg_size() {
        for seg_size in [0, 3 * 8192] {
            let r = WalStream::new(1, seg_size, Pos::ZERO);
            assert!(matches!(r, Err(WalStreamError::SegSize(s)) if s == seg_size));
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn push_misaligned_errors() {
        let mut ws = WalStream::new(1, WAL_SEG_SIZE, Pos::ZERO).unwrap();
        let mut rec = CollectingRecordSink::default();
        let mut seg = CollectingSegmentSink::default();
        let err = ws
            .push(0x100, &[0u8; 1], &mut rec, &mut seg)
            .await
            .expect_err("misaligned push must error");
        match err {
            WalStreamError::Misaligned { expected, got } => {
                assert_eq!(expected, 0);
                assert_eq!(got, 0x100);
            }
            _ => panic!("wrong error variant"),
        }
    }

    struct ErrSegmentSink;
    impl SegmentSink for ErrSegmentSink {
        fn on_segment<'a>(
            &'a mut self,
            _seg: SegmentName,
            _bytes: &'a [u8],
        ) -> Pin<Box<dyn Future<Output = Result<(), SinkError>> + Send + 'a>> {
            Box::pin(async { Err(SinkError::Other("synthetic segment-sink fail".into())) })
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn push_segment_sink_error_poisons_stream() {
        const SEG: u64 = 8192;
        let mut ws = WalStream::new(1, SEG, Pos::ZERO).unwrap();
        let mut rec = CollectingRecordSink::default();
        let mut seg = ErrSegmentSink;
        let bytes = [0u8; SEG as usize];
        let err = ws
            .push(0, &bytes, &mut rec, &mut seg)
            .await
            .expect_err("sink error must propagate");
        assert!(matches!(err, WalStreamError::Sink(_)), "{err:?}");
        let mut good_seg = CollectingSegmentSink::default();
        let err2 = ws
            .push(SEG, &[0u8; 1], &mut rec, &mut good_seg)
            .await
            .expect_err("subsequent push must short-circuit");
        assert!(matches!(err2, WalStreamError::Poisoned));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn push_walk_error_poisons_stream() {
        const SEG: u64 = 8192;
        let mut ws = WalStream::new(1, SEG, Pos::ZERO).unwrap();
        let mut rec = CollectingRecordSink::default();
        let mut seg = CollectingSegmentSink::default();
        let mut bytes = vec![0u8; SEG as usize];
        bytes[0] = 0xFF;
        bytes[1] = 0xFF;
        bytes[2] = 1;
        let err = ws
            .push(0, &bytes, &mut rec, &mut seg)
            .await
            .expect_err("walk error must propagate");
        assert!(matches!(err, WalStreamError::Walk { .. }), "{err:?}");
        let err2 = ws
            .push(SEG, &[0u8; 1], &mut rec, &mut seg)
            .await
            .expect_err("subsequent push must short-circuit");
        assert!(matches!(err2, WalStreamError::Poisoned));
    }

    fn synth_record(offset: u64, rmid: u8) -> Record<'static> {
        use walrus::pg::walparser::XLogRecordHeader;
        Record {
            parsed: XLogRecord {
                header: XLogRecordHeader {
                    resource_manager_id: rmid,
                    ..Default::default()
                },
                ..Default::default()
            },
            source_lsn: offset,
            page_magic: 0xD110,
            ..Default::default()
        }
    }

    struct SharedRmidLog(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

    impl RecordSink for SharedRmidLog {
        fn on_record<'a>(
            &'a mut self,
            r: &'a Record<'a>,
        ) -> Pin<Box<dyn Future<Output = Result<(), SinkError>> + Send + 'a>> {
            Box::pin(async move {
                self.0
                    .lock()
                    .unwrap()
                    .push(r.parsed.header.resource_manager_id);
                Ok(())
            })
        }
    }

    struct ErrAt {
        seen: std::sync::Arc<std::sync::atomic::AtomicU64>,
        fail_at: u64,
    }

    impl RecordSink for ErrAt {
        fn on_record<'a>(
            &'a mut self,
            _record: &'a Record<'a>,
        ) -> Pin<Box<dyn Future<Output = Result<(), SinkError>> + Send + 'a>> {
            Box::pin(async move {
                let i = self.seen.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                if i == self.fail_at {
                    Err(SinkError::Other(format!("synthetic fail at #{i}")))
                } else {
                    Ok(())
                }
            })
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn composite_record_sink_fans_out_to_all_inner_sinks_in_order() {
        let recs = [
            synth_record(0, RmId::Heap as u8),
            synth_record(64, RmId::Xact as u8),
            synth_record(128, RmId::RelMap as u8),
        ];
        let log_a = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let log_b = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let mut comp = CompositeRecordSink::new(vec![
            Box::new(SharedRmidLog(log_a.clone())),
            Box::new(SharedRmidLog(log_b.clone())),
        ]);
        for r in &recs {
            comp.on_record(r).await.unwrap();
        }
        let expected = [RmId::Heap as u8, RmId::Xact as u8, RmId::RelMap as u8];
        assert_eq!(*log_a.lock().unwrap(), expected);
        assert_eq!(*log_b.lock().unwrap(), expected);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn composite_record_sink_short_circuits_on_first_err() {
        use std::sync::atomic::{AtomicU64, Ordering};
        let rec = synth_record(0, RmId::Heap as u8);
        let log_before = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let err_seen = std::sync::Arc::new(AtomicU64::new(0));
        let log_after = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let mut comp = CompositeRecordSink::new(vec![
            Box::new(SharedRmidLog(log_before.clone())),
            Box::new(ErrAt {
                seen: err_seen.clone(),
                fail_at: 1,
            }),
            Box::new(SharedRmidLog(log_after.clone())),
        ]);
        comp.on_record(&rec).await.expect("first record succeeds");
        let err = comp
            .on_record(&rec)
            .await
            .expect_err("err propagates from inner sink");
        // `Io` renders with an "io: " prefix
        assert_eq!(err.to_string(), "synthetic fail at #1");
        assert_eq!(log_before.lock().unwrap().len(), 2);
        assert_eq!(err_seen.load(Ordering::Relaxed), 2);
        assert_eq!(log_after.lock().unwrap().len(), 1);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn metrics_sink_counts_per_rm_route_and_discards() {
        let mut sink = MetricsRecordSink::default();
        let mut heap_keep = synth_record(0, RmId::Heap as u8);
        heap_keep.route = Route::ToShadow;
        let mut heap_drop = synth_record(64, RmId::Heap as u8);
        heap_drop.route = Route::ToDecoder;
        let mut xact_keep = synth_record(128, RmId::Xact as u8);
        xact_keep.route = Route::ToShadow;
        for r in [&heap_keep, &heap_keep, &heap_drop, &xact_keep] {
            sink.on_record(r).await.unwrap();
        }
        assert_eq!(sink.total, 4);
        let counts: Vec<_> = sink.by_rm_route().collect();
        assert_eq!(
            counts,
            [
                (RmId::Xact as u8, Route::ToShadow, 1),
                (RmId::Heap as u8, Route::ToShadow, 2),
                (RmId::Heap as u8, Route::ToDecoder, 1),
            ]
        );
        let summary = sink.summary();
        assert!(summary.starts_with("total=4"), "got {summary:?}");
        assert!(summary.contains("heap/to_shadow=2"), "got {summary:?}");
        assert!(summary.contains("heap/to_decoder=1"), "got {summary:?}");
        assert!(summary.contains("xact/to_shadow=1"), "got {summary:?}");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn dir_sink_writes_segment_atomically() {
        let tmp = tempfile::tempdir().unwrap();
        let mut sink = DirSegmentSink::new(tmp.path().to_path_buf()).unwrap();
        let seg = SegmentName::parse("000000010000000000000003").unwrap();
        let bytes = [0xAAu8; 64];
        sink.on_segment(seg, &bytes).await.unwrap();
        let names: Vec<_> = std::fs::read_dir(tmp.path())
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert_eq!(
            names,
            [seg.format().as_str()],
            "segment alone, no temp or sidecar"
        );
        assert_eq!(std::fs::read(tmp.path().join(seg.format())).unwrap(), bytes);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn dir_sink_with_durability_writes_behind_and_enqueues_fsync() {
        let tmp = tempfile::tempdir().unwrap();
        let (tx, mut rx) = mpsc::channel::<SegFsync>(4);
        let io = tokio_util::task::TaskTracker::new();
        let mut sink =
            DirSegmentSink::with_durability(tmp.path().to_path_buf(), WAL_SEG_SIZE, tx, io)
                .unwrap();
        let seg = SegmentName::parse("000000010000000000000003").unwrap();
        let next = SegmentName::parse("000000010000000000000004").unwrap();
        let bytes = [0xAAu8; 64];
        sink.on_segment(seg, &bytes).await.unwrap();
        // Next segment reuses the buffer, so `seg` must be in place by now
        sink.on_segment(next, &[0xBBu8; 64]).await.unwrap();

        let seg_path = tmp.path().join(seg.format());
        assert_eq!(std::fs::read(&seg_path).unwrap(), bytes);
        let msg = rx.try_recv().expect("segment enqueued for fsync");
        assert_eq!(
            msg.end_lsn(),
            seg.start_lsn(WAL_SEG_SIZE) + bytes.len() as u64
        );
        assert_eq!(msg.seg_path(), seg_path);

        sink.close().await.unwrap();
        assert_eq!(
            std::fs::read(tmp.path().join(next.format())).unwrap(),
            [0xBBu8; 64]
        );
        assert_eq!(
            rx.recv().await.unwrap().seg_path(),
            tmp.path().join(next.format())
        );
        assert!(rx.recv().await.is_none(), "close drops the fsync sender");
    }

    /// Contract: a `RecordBytesSink` sees the full wire stream (record
    /// images + page headers + inter-record padding); chunks sum to
    /// seg_size exactly.
    #[tokio::test(flavor = "current_thread")]
    async fn bytes_sink_receives_full_wire_stream() {
        const SEG: u64 = 8192;
        let mut rec = CollectingRecordSink::default();
        let mut seg = CollectingSegmentSink::default();

        type WireLog = std::sync::Arc<std::sync::Mutex<Vec<(u64, Vec<u8>)>>>;
        let collector_chunks: WireLog = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        struct SharedCollector(WireLog);
        impl RecordBytesSink for SharedCollector {
            fn on_wire_chunk<'a>(
                &'a mut self,
                start_lsn: u64,
                bytes: &'a [u8],
            ) -> Pin<Box<dyn Future<Output = Result<(), SinkError>> + Send + 'a>> {
                Box::pin(async move {
                    self.0.lock().unwrap().push((start_lsn, bytes.to_vec()));
                    Ok(())
                })
            }
        }

        let page = synth_two_record_page();
        let mut ws = WalStream::builder(1, SEG, Pos::ZERO).unwrap();
        ws.set_bytes_sink(Box::new(SharedCollector(collector_chunks.clone())));
        let mut ws = ws.start();
        ws.push(0, &page, &mut rec, &mut seg).await.unwrap();
        assert!(!rec.records.is_empty(), "record_sink fired");

        let chunks = collector_chunks.lock().unwrap();
        let mut reconstructed = Vec::with_capacity(SEG as usize);
        let mut expected_lsn = 0u64;
        for (start, bytes) in chunks.iter() {
            assert_eq!(*start, expected_lsn, "wire chunks must be contiguous");
            reconstructed.extend_from_slice(bytes);
            expected_lsn = start + bytes.len() as u64;
        }
        assert_eq!(reconstructed.len(), SEG as usize, "covers full segment");
        let (_, seg_bytes) = &seg.segments[0];
        assert_eq!(&reconstructed, seg_bytes, "wire bytes match segment bytes");
    }

    fn synth_two_record_page() -> Vec<u8> {
        use walrus::pg::walparser::{
            WAL_PAGE_SIZE, X_LOG_RECORD_HEADER_SIZE, XLP_LONG_HEADER, XLP_PAGE_MAGIC_PG15,
            XLR_BLOCK_ID_DATA_SHORT,
        };
        const PAGE_SIZE: usize = WAL_PAGE_SIZE as usize;
        fn rec(rmid: u8) -> Vec<u8> {
            let body_len = 1 + 1 + 4; // short marker + len + 4-byte payload
            let total = X_LOG_RECORD_HEADER_SIZE + body_len;
            let mut v = Vec::with_capacity(total);
            v.extend_from_slice(&(total as u32).to_le_bytes());
            v.extend_from_slice(&0u32.to_le_bytes()); // xact
            v.extend_from_slice(&0u64.to_le_bytes()); // prev
            v.push(0); // info
            v.push(rmid);
            v.push(0);
            v.push(0);
            v.extend_from_slice(&0u32.to_le_bytes()); // crc placeholder
            v.push(XLR_BLOCK_ID_DATA_SHORT);
            v.push(4u8);
            v.extend_from_slice(&[0xDEu8; 4]);
            let crc = crate::filter::rewrite::compute_crc(&v);
            v[20..24].copy_from_slice(&crc.to_le_bytes());
            v
        }
        let r1 = rec(walrus::pg::walparser::RmId::Clog as u8);
        let r2 = rec(walrus::pg::walparser::RmId::Clog as u8);
        let mut page = Vec::with_capacity(PAGE_SIZE);
        page.extend_from_slice(&XLP_PAGE_MAGIC_PG15.to_le_bytes());
        page.extend_from_slice(&XLP_LONG_HEADER.to_le_bytes());
        page.extend_from_slice(&1u32.to_le_bytes()); // timeline
        page.extend_from_slice(&0u64.to_le_bytes()); // page_address
        page.extend_from_slice(&0u32.to_le_bytes()); // remaining_data_len
        page.extend_from_slice(&12345u64.to_le_bytes()); // sysid
        page.extend_from_slice(&(8192u32 * 1024).to_le_bytes()); // seg_size
        page.extend_from_slice(&8192u32.to_le_bytes()); // xlog_block_size
        page.extend_from_slice(&[0u8; 4]); // pad to 40
        for r in [&r1, &r2] {
            page.extend_from_slice(r);
            let pad = (8 - (page.len() % 8)) % 8;
            page.extend(std::iter::repeat_n(0u8, pad));
        }
        page.resize(PAGE_SIZE, 0);
        page
    }

    /// A single record that fills two full WAL pages, so it ends exactly on
    /// the second page's boundary. With one page per segment, this straddles
    /// the seg-0/seg-1 boundary and ends flush on the seg-1/seg-2 boundary —
    /// so both segment flushes see `wire_offset >= seg_size`.
    fn synth_two_page_spanning_record() -> (Vec<u8>, Vec<u8>) {
        use walrus::pg::walparser::{
            WAL_PAGE_SIZE, X_LOG_RECORD_HEADER_SIZE, XLP_LONG_HEADER, XLP_PAGE_MAGIC_PG15,
            XLR_BLOCK_ID_DATA_LONG,
        };
        const PAGE: usize = WAL_PAGE_SIZE as usize; // 8192
        const LONG_HDR: usize = 40;
        const SHORT_HDR: usize = 24;
        let p0_data = PAGE - LONG_HDR; // 8152
        let p1_data = PAGE - SHORT_HDR; // 8168
        let total = p0_data + p1_data; // 16320, record ends at end of page1
        let main_data_len = total - X_LOG_RECORD_HEADER_SIZE - 5; // 254 marker + u32 len

        let mut rec = Vec::with_capacity(total);
        rec.extend_from_slice(&(total as u32).to_le_bytes());
        rec.extend_from_slice(&0u32.to_le_bytes()); // xid
        rec.extend_from_slice(&0u64.to_le_bytes()); // prev
        rec.push(0); // info
        rec.push(walrus::pg::walparser::RmId::Xact as u8);
        rec.push(0);
        rec.push(0);
        rec.extend_from_slice(&0u32.to_le_bytes()); // crc (unvalidated)
        rec.push(XLR_BLOCK_ID_DATA_LONG);
        rec.extend_from_slice(&(main_data_len as u32).to_le_bytes());
        rec.resize(total, 0xAA);

        let mut page0 = Vec::with_capacity(PAGE);
        page0.extend_from_slice(&XLP_PAGE_MAGIC_PG15.to_le_bytes());
        page0.extend_from_slice(&XLP_LONG_HEADER.to_le_bytes());
        page0.extend_from_slice(&1u32.to_le_bytes()); // tli
        page0.extend_from_slice(&0u64.to_le_bytes()); // page_addr
        page0.extend_from_slice(&0u32.to_le_bytes()); // rem_len (record starts here)
        page0.extend_from_slice(&12345u64.to_le_bytes()); // sysid
        page0.extend_from_slice(&(8192u32 * 1024).to_le_bytes());
        page0.extend_from_slice(&8192u32.to_le_bytes());
        page0.extend_from_slice(&[0u8; 4]);
        page0.extend_from_slice(&rec[..p0_data]);
        assert_eq!(page0.len(), PAGE);

        let mut page1 = Vec::with_capacity(PAGE);
        page1.extend_from_slice(&XLP_PAGE_MAGIC_PG15.to_le_bytes());
        page1.extend_from_slice(&0u16.to_le_bytes()); // short header
        page1.extend_from_slice(&1u32.to_le_bytes()); // tli
        page1.extend_from_slice(&(PAGE as u64).to_le_bytes()); // page_addr
        page1.extend_from_slice(&(p1_data as u32).to_le_bytes()); // rem_len (continuation on this page)
        page1.extend_from_slice(&[0u8; 4]); // pad to 24
        page1.extend_from_slice(&rec[p0_data..]);
        assert_eq!(page1.len(), PAGE);

        (page0, page1)
    }

    /// General record-bytes builder: optional block ref (no data) +
    /// optional short main_data, CRC patched like `synth_xact_page`.
    fn raw_rec(
        rmid: u8,
        info: u8,
        xid: u32,
        block: Option<(u32, u32, u32)>,
        main_data: Option<&[u8]>,
    ) -> Vec<u8> {
        use walrus::pg::walparser::XLR_BLOCK_ID_DATA_SHORT;
        let mut v = Vec::new();
        v.extend_from_slice(&0u32.to_le_bytes()); // tot_len backpatched
        v.extend_from_slice(&xid.to_le_bytes());
        v.extend_from_slice(&0u64.to_le_bytes()); // prev
        v.push(info);
        v.push(rmid);
        v.push(0);
        v.push(0);
        v.extend_from_slice(&0u32.to_le_bytes()); // crc backpatched
        if let Some((spc, db, rel)) = block {
            v.push(0); // block_id 0
            v.push(0); // fork_flags: main fork, no image/data
            v.extend_from_slice(&0u16.to_le_bytes()); // data_length
            v.extend_from_slice(&spc.to_le_bytes());
            v.extend_from_slice(&db.to_le_bytes());
            v.extend_from_slice(&rel.to_le_bytes());
            v.extend_from_slice(&0u32.to_le_bytes()); // block_no
        }
        if let Some(md) = main_data {
            v.push(XLR_BLOCK_ID_DATA_SHORT);
            v.push(md.len() as u8);
            v.extend_from_slice(md);
        }
        let total = v.len() as u32;
        v[0..4].copy_from_slice(&total.to_le_bytes());
        let crc = crate::filter::rewrite::compute_crc(&v);
        v[20..24].copy_from_slice(&crc.to_le_bytes());
        v
    }

    fn page_of(records: &[Vec<u8>], page_len: usize) -> Vec<u8> {
        use walrus::pg::walparser::{XLP_LONG_HEADER, XLP_PAGE_MAGIC_PG15};
        let mut page = Vec::with_capacity(page_len);
        page.extend_from_slice(&XLP_PAGE_MAGIC_PG15.to_le_bytes());
        page.extend_from_slice(&XLP_LONG_HEADER.to_le_bytes());
        page.extend_from_slice(&1u32.to_le_bytes()); // timeline
        page.extend_from_slice(&0u64.to_le_bytes()); // page_address
        page.extend_from_slice(&0u32.to_le_bytes()); // remaining_data_len
        page.extend_from_slice(&12345u64.to_le_bytes()); // sysid
        page.extend_from_slice(&(page_len as u32).to_le_bytes()); // seg_size
        page.extend_from_slice(&8192u32.to_le_bytes()); // blcksz
        page.extend_from_slice(&[0u8; 4]); // pad to 40
        for r in records {
            page.extend_from_slice(r);
            let pad = (8 - (page.len() % 8)) % 8;
            page.extend(std::iter::repeat_n(0u8, pad));
        }
        page.resize(page_len, 0);
        page
    }

    #[tokio::test]
    async fn persist_admission_before_publishing_create() {
        use crate::filter::shadow_relations::ShadowRelations;
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };

        struct RejectWire(Arc<AtomicUsize>);
        impl RecordBytesSink for RejectWire {
            fn on_wire_chunk<'a>(
                &'a mut self,
                _: u64,
                _: &'a [u8],
            ) -> std::pin::Pin<
                Box<dyn std::future::Future<Output = Result<(), SinkError>> + Send + 'a>,
            > {
                Box::pin(async move {
                    self.0.fetch_add(1, Ordering::SeqCst);
                    Err(std::io::Error::other("stop after admission").into())
                })
            }
        }

        let md: Vec<_> = [1663u32, 5, 16456, 0]
            .into_iter()
            .flat_map(u32::to_le_bytes)
            .collect();
        let page = page_of(&[raw_rec(RmId::Smgr as u8, 0x10, 0, None, Some(&md))], 8192);
        for fail_persist in [false, true] {
            let tmp = tempfile::tempdir().unwrap();
            let mut stream = WalStream::builder(1, 8192, Pos::new(0u64)).unwrap();
            stream.filter_mut().keep_user_rels(Default::default(), 0);
            stream
                .filter_mut()
                .persist_shadow_rels(tmp.path())
                .await
                .unwrap();
            if fail_persist {
                let path = tmp.path().join("walshadow_relations.toml");
                std::fs::remove_file(&path).unwrap();
                std::fs::create_dir(&path).unwrap();
            }
            let calls = Arc::new(AtomicUsize::new(0));
            stream.set_bytes_sink(Box::new(RejectWire(calls.clone())));
            let mut records = CollectingRecordSink::default();
            let mut segments = CollectingSegmentSink::default();
            let mut stream = stream.start();
            let err = stream
                .push(0, &page, &mut records, &mut segments)
                .await
                .unwrap_err();
            if fail_persist {
                assert!(matches!(err, WalStreamError::ShadowRelations(_)), "{err}");
                assert_eq!(calls.load(Ordering::SeqCst), 0);
            } else {
                assert!(matches!(err, WalStreamError::Sink(_)), "{err}");
                assert_eq!(calls.load(Ordering::SeqCst), 1);
                assert!(
                    ShadowRelations::load(tmp.path())
                        .await
                        .unwrap()
                        .contains(&crate::filter::catalog_tracker::test_rfn(5, 16456))
                );
            }
            assert!(records.records.is_empty());
            assert!(segments.segments.is_empty());
            assert!(matches!(
                stream.push(0, &page, &mut records, &mut segments).await,
                Err(WalStreamError::Poisoned)
            ));
        }
    }

    /// The fork verify compares raw source bytes, so the digest must be taken
    /// off the input — the walker buffer answers for the filtered stream, whose
    /// dropped records are rewritten in place.
    #[tokio::test(flavor = "current_thread")]
    async fn fork_prefix_digests_raw_input_not_the_filtered_segment() {
        // Two pages per segment, so one page leaves the digest open mid-segment
        const SEG: u64 = 2 * 8192;
        // User heap insert in the followed db: dropped, so NOOP-rewritten
        let user = raw_rec(RmId::Heap as u8, 0x00, 8, Some((1663, 5, 50000)), None);
        let page = page_of(&[user], 8192);
        let mut ws = WalStream::builder(1, SEG, Pos::ZERO).unwrap();
        ws.filter_mut().set_target_db(5);
        let mut rec = CollectingRecordSink::default();
        let mut seg = CollectingSegmentSink::default();
        let mut ws = ws.start();
        ws.push(0, &page, &mut rec, &mut seg).await.unwrap();

        let prefix = ws.fork_prefix();
        assert_eq!((prefix.from, prefix.through), (0, page.len() as u64));
        assert_eq!(prefix.crc, crc32c::crc32c(&page), "digest is of raw input");
        assert_ne!(
            crc32c::crc32c(&ws.walker.buffer()[..page.len()]),
            prefix.crc,
            "the filtered stream differs, which is why it cannot verify a fork",
        );
    }

    /// Each segment digests on its own, keyed off LSN rather than flush
    /// cadence: the fork verify only ever needs the segment holding the fork.
    #[tokio::test(flavor = "current_thread")]
    async fn fork_prefix_restarts_at_every_segment() {
        const SEG: u64 = 2 * 8192;
        let mut ws = WalStream::new(1, SEG, Pos::ZERO).unwrap();
        let mut rec = CollectingRecordSink::default();
        let mut seg = CollectingSegmentSink::default();
        let filler = page_of(&[], 8192);
        let second = page_of(&[raw_rec(RmId::Clog as u8, 0, 0, None, None)], 8192);
        // One push spanning both segments: the split is the boundary, not the call
        let mut both = filler.clone();
        both.extend_from_slice(&filler);
        both.extend_from_slice(&second);
        ws.push(0, &both, &mut rec, &mut seg).await.unwrap();
        let prefix = ws.fork_prefix();
        assert_eq!((prefix.from, prefix.through), (SEG, SEG + 8192));
        assert_eq!(prefix.crc, crc32c::crc32c(&second));
    }

    /// A fork on a segment boundary repeats nothing: PostgreSQL creates the
    /// descendant's first segment there instead of copying an ancestor prefix
    /// into it, so the crossing must ask for an empty prefix rather than the
    /// segment that just ended.
    #[tokio::test(flavor = "current_thread")]
    async fn fork_prefix_is_empty_on_a_segment_boundary() {
        const SEG: u64 = 8192;
        let mut ws = WalStream::new(1, SEG, Pos::ZERO).unwrap();
        let mut rec = CollectingRecordSink::default();
        let mut seg = CollectingSegmentSink::default();
        ws.push(0, &page_of(&[], SEG as usize), &mut rec, &mut seg)
            .await
            .unwrap();
        assert_eq!(ws.next_lsn(), SEG);
        assert_eq!(
            ws.fork_prefix(),
            ForkPrefix {
                from: SEG,
                through: SEG,
                crc: 0,
            },
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn transition_drops_bytes_past_the_fork_and_renames_the_fork_segment() {
        // Two pages per segment, so one page leaves the fork mid-segment
        const SEG: u64 = 2 * 8192;
        let mut ws = WalStream::new(1, SEG, Pos::ZERO).unwrap();
        let mut rec = CollectingRecordSink::default();
        let mut seg = CollectingSegmentSink::default();
        ws.push(0, &synth_two_record_page(), &mut rec, &mut seg)
            .await
            .unwrap();
        assert_eq!(ws.next_lsn(), 8192, "whole page consumed");
        // Fork at the end of the last record, so the page's zero tail goes away
        let switch_lsn = 104;
        let seg_start = ws
            .transition_timeline(2, switch_lsn, &mut seg)
            .await
            .unwrap();
        assert_eq!(seg_start, 0, "fork segment starts at its own boundary");
        assert_eq!(ws.next_lsn(), switch_lsn, "bytes past the fork dropped");
        assert_eq!(ws.timeline(), 2);
        assert!(
            seg.segments.is_empty(),
            "the fork segment has not sealed yet"
        );

        // Descendant bytes continue from the fork, and the segment seals under
        // the descendant name
        let tail = vec![0u8; (SEG - switch_lsn) as usize];
        ws.push(switch_lsn, &tail, &mut rec, &mut seg)
            .await
            .unwrap();
        let (name, _) = &seg.segments[0];
        assert_eq!(name.timeline, 2, "fork segment carries the descendant name");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn adopt_relabels_segments_without_dropping_bytes() {
        const SEG: u64 = 8192;
        let mut ws = WalStream::new(1, SEG, Pos::ZERO).unwrap();
        let mut rec = CollectingRecordSink::default();
        let mut seg = CollectingSegmentSink::default();
        ws.push(0, &synth_two_record_page(), &mut rec, &mut seg)
            .await
            .unwrap();
        ws.adopt_timeline(2).unwrap();
        assert_eq!(ws.next_lsn(), SEG, "frontier untouched");
        assert_eq!(seg.segments[0].0.timeline, 1, "sealed under the ancestor");

        ws.push(SEG, &synth_two_record_page(), &mut rec, &mut seg)
            .await
            .unwrap();
        assert_eq!(seg.segments[1].0.timeline, 2);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn adopt_refuses_an_older_branch_or_a_mid_segment_position() {
        const SEG: u64 = 2 * 8192;
        let mut ws = WalStream::new(4, SEG, Pos::ZERO).unwrap();
        assert!(matches!(
            ws.adopt_timeline(4),
            Err(WalStreamError::TimelineNotAbove {
                current_tli: 4,
                next_tli: 4
            }),
        ));
        let mut rec = CollectingRecordSink::default();
        let mut seg = CollectingSegmentSink::default();
        ws.push(0, &synth_two_record_page(), &mut rec, &mut seg)
            .await
            .unwrap();
        assert!(matches!(
            ws.adopt_timeline(5),
            Err(WalStreamError::UnalignedBase(8192)),
        ));
        assert_eq!(ws.timeline(), 4, "a refused adoption changes nothing");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn transition_refuses_a_fork_it_cannot_honour() {
        const SEG: u64 = 8192;
        let mut rec = CollectingRecordSink::default();
        let mut seg = CollectingSegmentSink::default();
        let mut ws = WalStream::new(4, SEG, Pos::ZERO).unwrap();
        ws.push(0, &synth_two_record_page(), &mut rec, &mut seg)
            .await
            .unwrap();
        assert!(matches!(
            ws.transition_timeline(4, 64, &mut seg).await,
            Err(WalStreamError::TimelineNotAbove {
                current_tli: 4,
                next_tli: 4
            }),
        ));
        assert!(matches!(
            ws.transition_timeline(5, SEG + 8, &mut seg).await,
            Err(WalStreamError::ForkAboveFrontier { .. }),
        ));
        // Records through offset 104 already reached the shadow wire; a fork
        // below that would have published WAL the descendant never had
        assert!(matches!(
            ws.transition_timeline(5, 48, &mut seg).await,
            Err(WalStreamError::ForkBehindDispatched { .. }),
        ));
        assert_eq!(ws.timeline(), 4, "a refused fork changes nothing");
    }

    /// PG EndRecPtr: single-page records advance by MAXALIGN(xl_tot_len);
    /// an unaligned length (30 → 32) must not leak into `next_lsn`.
    #[tokio::test(flavor = "current_thread")]
    async fn next_lsn_advances_by_maxaligned_total_len() {
        const SEG: u64 = 8192;
        let mut ws = WalStream::new(1, SEG, Pos::ZERO).unwrap();
        let mut rec = CollectingRecordSink::default();
        let mut seg = CollectingSegmentSink::default();
        ws.push(0, &synth_two_record_page(), &mut rec, &mut seg)
            .await
            .unwrap();
        // synth records are 30 bytes at offsets 40 and 72
        assert_eq!(rec.records[0].source_lsn, 40);
        assert_eq!(rec.records[0].next_lsn, 72);
        assert_eq!(rec.records[1].source_lsn, 72);
        assert_eq!(rec.records[1].next_lsn, 104);
    }

    /// Page-spanning record: EndRecPtr = continuation-page data start +
    /// MAXALIGN(rem_len), NOT record start + MAXALIGN(total) (page header
    /// bytes intervene).
    #[tokio::test(flavor = "current_thread")]
    async fn next_lsn_cross_page_record_uses_continuation_page_arithmetic() {
        use walrus::pg::walparser::{WAL_PAGE_SIZE, X_LOG_RECORD_HEADER_SIZE, XLP_PAGE_MAGIC_PG15};
        const PAGE: usize = WAL_PAGE_SIZE as usize;
        const SEG: u64 = 2 * PAGE as u64; // both pages in one segment
        // 8200-byte record from page-0 offset 40: 8152 on page 0, 48 on
        // page 1 whose data starts at PAGE + 24 (short header)
        let total = 8200usize;
        let main_data_len = total - X_LOG_RECORD_HEADER_SIZE - 5;
        let mut record = Vec::with_capacity(total);
        record.extend_from_slice(&(total as u32).to_le_bytes());
        record.extend_from_slice(&0u32.to_le_bytes());
        record.extend_from_slice(&0u64.to_le_bytes());
        record.push(0);
        record.push(RmId::Xact as u8);
        record.push(0);
        record.push(0);
        record.extend_from_slice(&0u32.to_le_bytes());
        record.push(walrus::pg::walparser::XLR_BLOCK_ID_DATA_LONG);
        record.extend_from_slice(&(main_data_len as u32).to_le_bytes());
        record.resize(total, 0xAA);

        let p0_data = PAGE - 40;
        let mut page0 = page_of(&[], PAGE);
        page0.truncate(40);
        page0.extend_from_slice(&record[..p0_data]);

        let mut page1 = Vec::with_capacity(PAGE);
        page1.extend_from_slice(&XLP_PAGE_MAGIC_PG15.to_le_bytes());
        page1.extend_from_slice(&0u16.to_le_bytes()); // short header
        page1.extend_from_slice(&1u32.to_le_bytes());
        page1.extend_from_slice(&(PAGE as u64).to_le_bytes());
        page1.extend_from_slice(&((total - p0_data) as u32).to_le_bytes()); // rem_len = 48
        page1.extend_from_slice(&[0u8; 4]); // pad to 24
        page1.extend_from_slice(&record[p0_data..]);
        page1.resize(PAGE, 0);

        let mut ws = WalStream::new(1, SEG, Pos::ZERO).unwrap();
        let mut rec = CollectingRecordSink::default();
        let mut seg = CollectingSegmentSink::default();
        ws.push(0, &page0, &mut rec, &mut seg).await.unwrap();
        assert!(rec.records.is_empty());
        ws.push(PAGE as u64, &page1, &mut rec, &mut seg)
            .await
            .unwrap();
        assert_eq!(rec.records[0].source_lsn, 40);
        // PAGE + 24 (continuation data start) + MAXALIGN(48)
        assert_eq!(rec.records[0].next_lsn, PAGE as u64 + 24 + 48);
    }

    /// Segment-spanning record ending flush on a page boundary: EndRecPtr
    /// is exactly the boundary address.
    #[tokio::test(flavor = "current_thread")]
    async fn next_lsn_segment_spanning_record_ends_on_boundary() {
        const SEG: u64 = walrus::pg::walparser::WAL_PAGE_SIZE as u64;
        let mut ws = WalStream::new(1, SEG, Pos::ZERO).unwrap();
        let mut rec = CollectingRecordSink::default();
        let mut seg = CollectingSegmentSink::default();
        let (page0, page1) = synth_two_page_spanning_record();
        ws.push(0, &page0, &mut rec, &mut seg).await.unwrap();
        ws.push(SEG, &page1, &mut rec, &mut seg).await.unwrap();
        assert_eq!(rec.records.len(), 1);
        assert_eq!(rec.records[0].next_lsn, 2 * SEG);
    }

    /// XLOG_SWITCH pretends to extend to segment end.
    #[tokio::test(flavor = "current_thread")]
    async fn next_lsn_xlog_switch_advances_to_segment_end() {
        const SEG: u64 = 8192;
        let switch = raw_rec(RmId::Xlog as u8, X_LOG_SWITCH, 0, None, None);
        let page = page_of(&[switch], SEG as usize);
        let mut ws = WalStream::new(1, SEG, Pos::ZERO).unwrap();
        let mut rec = CollectingRecordSink::default();
        let mut seg = CollectingSegmentSink::default();
        ws.push(0, &page, &mut rec, &mut seg).await.unwrap();
        assert_eq!(rec.records[0].source_lsn, 40);
        assert_eq!(rec.records[0].next_lsn, SEG);
    }

    /// Process both records when one chunk contains XLOG_SWITCH and next
    /// segment's first record, as can happen in final WAL sent during shutdown.
    #[tokio::test(flavor = "current_thread")]
    async fn push_dispatches_records_past_a_segment_it_seals() {
        const SEG: u64 = 8192;
        let switch = raw_rec(RmId::Xlog as u8, X_LOG_SWITCH, 0, None, None);
        let mut bytes = page_of(std::slice::from_ref(&switch), SEG as usize);
        bytes.extend(page_of(&[switch], SEG as usize));
        let mut ws = WalStream::new(1, SEG, Pos::ZERO).unwrap();
        let mut rec = CollectingRecordSink::default();
        let mut seg = CollectingSegmentSink::default();
        ws.push(0, &bytes[..64], &mut rec, &mut seg).await.unwrap();
        ws.push(64, &bytes[64..SEG as usize + 64], &mut rec, &mut seg)
            .await
            .unwrap();
        assert_eq!(seg.segments.len(), 1, "first segment sealed");
        let starts: Vec<u64> = rec.records.iter().map(|r| r.source_lsn).collect();
        assert_eq!(starts, [40, SEG + 40], "record in next segment processed");
    }

    /// Bare-DDL commit (catalog write + commit, no replicated rows) parks
    /// the pump: successor bytes reach neither the shadow wire nor the
    /// segment sink until shadow's apply LSN passes the commit's
    /// `next_lsn`; then everything flows and the hold releases exactly once.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn catalog_commit_parks_pump_until_shadow_replay() {
        use crate::record::CountingRecordSink;
        use crate::source::boundary_hold::{
            BoundaryGateConfig, BoundaryHoldSink, CatalogBoundaryGate,
        };
        use crate::source::queueing_record_sink::QueueingRecordSink;
        use crate::source::shadow_stream::ShadowStreamState;
        use std::sync::Arc;
        use std::time::Duration;
        use tokio::sync::Mutex;

        const SEG: u64 = 8192;
        // A: catalog heap insert (pg_class) xid 7 — 44 bytes at 40
        let a = raw_rec(RmId::Heap as u8, 0x00, 7, Some((1663, 5, 1259)), None);
        assert_eq!(a.len(), 44);
        // B: commit xid 7 — 34 bytes at 88, EndRecPtr 128
        let b = raw_rec(RmId::Xact as u8, 0x00, 7, None, Some(&0i64.to_le_bytes()));
        assert_eq!(b.len(), 34);
        // C: user heap insert xid 8 — successor bytes that must hold
        let c = raw_rec(RmId::Heap as u8, 0x00, 8, Some((1663, 5, 50000)), None);
        let page = page_of(&[a, b, c], SEG as usize);
        let (b_wire_end, b_next_lsn, c_wire_end) = (40 + 44 + 4 + 34, 128u64, 128 + 44);

        let state = Arc::new(Mutex::new(ShadowStreamState::new(1, "sys".into(), 0, 1024)));
        let conn = state
            .lock()
            .await
            .register_connection(0, 1, None)
            .expect("current timeline");

        type Chunks = Arc<std::sync::Mutex<Vec<(u64, usize)>>>;
        let chunks: Chunks = Arc::default();
        struct SpanLog(Chunks);
        impl RecordBytesSink for SpanLog {
            fn on_wire_chunk<'a>(
                &'a mut self,
                start_lsn: u64,
                bytes: &'a [u8],
            ) -> Pin<Box<dyn Future<Output = Result<(), SinkError>> + Send + 'a>> {
                self.0.lock().unwrap().push((start_lsn, bytes.len()));
                Box::pin(std::future::ready(Ok(())))
            }
        }

        let mut ws = WalStream::builder(1, SEG, Pos::ZERO).unwrap();
        // Live wiring: catalog dirt is admitted only for the followed db
        ws.filter_mut().set_target_db(5);
        ws.set_bytes_sink(Box::new(SpanLog(chunks.clone())));
        let q = QueueingRecordSink::spawn(CountingRecordSink::default(), 64, 1024, None);
        let gate = CatalogBoundaryGate::new(
            state.clone(),
            BoundaryGateConfig {
                warn_after: Duration::from_secs(10),
                poll_interval: Duration::from_millis(1),
            },
        );
        let stats = gate.stats.clone();
        let mut sink = BoundaryHoldSink::new(q, gate);
        let mut ws = ws.start();
        let pump = task_scope::spawn(async move {
            let mut seg = CollectingSegmentSink::default();
            ws.push(0, &page, &mut sink, &mut seg).await.unwrap();
            (sink, seg.segments.len())
        });

        // Wait for the pump to park: commit B's wire chunk dispatched…
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        loop {
            let max_end = chunks
                .lock()
                .unwrap()
                .iter()
                .map(|(s, l)| s + *l as u64)
                .max()
                .unwrap_or(0);
            if max_end >= b_wire_end as u64 {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "commit bytes never reached the wire",
            );
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        // …and successor C's withheld while apply lags.
        tokio::time::sleep(Duration::from_millis(20)).await;
        let max_end = chunks
            .lock()
            .unwrap()
            .iter()
            .map(|(s, l)| s + *l as u64)
            .max()
            .unwrap();
        assert_eq!(
            max_end, b_wire_end as u64,
            "successor bytes published during hold",
        );
        assert_eq!(stats.holds.load(std::sync::atomic::Ordering::Relaxed), 0);

        // Shadow replays through the commit's EndRecPtr → release.
        state.lock().await.observe_status(
            conn,
            b_next_lsn,
            Pos::new(b_next_lsn),
            Pos::new(b_next_lsn),
        );
        let (sink, segs_shipped) = pump.await.unwrap();
        assert_eq!(stats.holds.load(std::sync::atomic::Ordering::Relaxed), 1);
        assert_eq!(stats.failures.load(std::sync::atomic::Ordering::Relaxed), 0);
        let max_end = chunks
            .lock()
            .unwrap()
            .iter()
            .map(|(s, l)| s + *l as u64)
            .max()
            .unwrap();
        assert!(
            max_end >= c_wire_end as u64,
            "successor flowed after release"
        );
        assert_eq!(segs_shipped, 1, "segment shipped only after release");
        sink.close().await.unwrap();
    }

    /// DML-only commit never parks: push completes with no walreceiver
    /// attached and no apply progress at all.
    #[tokio::test(flavor = "current_thread")]
    async fn dml_only_commit_does_not_park() {
        use crate::record::CountingRecordSink;
        use crate::source::boundary_hold::{
            BoundaryGateConfig, BoundaryHoldSink, CatalogBoundaryGate,
        };
        use crate::source::queueing_record_sink::QueueingRecordSink;
        use crate::source::shadow_stream::ShadowStreamState;
        use std::sync::Arc;
        use std::time::Duration;
        use tokio::sync::Mutex;

        const SEG: u64 = 8192;
        let ins = raw_rec(RmId::Heap as u8, 0x00, 8, Some((1663, 5, 50000)), None);
        let commit = raw_rec(RmId::Xact as u8, 0x00, 8, None, Some(&0i64.to_le_bytes()));
        let page = page_of(&[ins, commit], SEG as usize);

        let state = Arc::new(Mutex::new(ShadowStreamState::new(1, "sys".into(), 0, 1024)));
        let mut ws = WalStream::new(1, SEG, Pos::ZERO).unwrap();
        let q = QueueingRecordSink::spawn(CountingRecordSink::default(), 4, 16, None);
        let gate = CatalogBoundaryGate::new(state, BoundaryGateConfig::default());
        let stats = gate.stats.clone();
        let mut sink = BoundaryHoldSink::new(q, gate);
        let mut seg = CollectingSegmentSink::default();
        tokio::time::timeout(
            Duration::from_secs(5),
            ws.push(0, &page, &mut sink, &mut seg),
        )
        .await
        .expect("DML-only commit must not park")
        .unwrap();
        assert_eq!(stats.holds.load(std::sync::atomic::Ordering::Relaxed), 0);
        sink.close().await.unwrap();
    }

    #[tokio::test(flavor = "current_thread")]
    async fn shadow_wire_buf_bounded_when_record_straddles_segment() {
        use crate::source::shadow_stream::{ShadowStreamSink, ShadowStreamState};
        use std::sync::Arc;
        use tokio::sync::Mutex;

        const SEG: u64 = walrus::pg::walparser::WAL_PAGE_SIZE as u64;
        let state = Arc::new(Mutex::new(ShadowStreamState::new(
            1,
            "sys".into(),
            0,
            64 * 1024 * 1024,
        )));
        let mut ws = WalStream::builder(1, SEG, Pos::ZERO).unwrap();
        ws.set_bytes_sink(Box::new(ShadowStreamSink::new(state.clone())));
        let mut rec = CollectingRecordSink::default();
        let mut seg = CollectingSegmentSink::default();

        let (page0, page1) = synth_two_page_spanning_record();
        let mut ws = ws.start();
        ws.push(0, &page0, &mut rec, &mut seg).await.unwrap();
        ws.push(SEG, &page1, &mut rec, &mut seg).await.unwrap();

        let len = state.lock().await.wire_buf_len() as u64;
        assert!(
            len <= 2 * SEG,
            "wire_buf retained {len} bytes across a straddling boundary (> {})",
            2 * SEG,
        );
    }

    /// Push one segment of inert records packed exactly into pages, since
    /// walker reads a zero page tail as end of WAL. Returns
    /// `(wire chunk len, records dispatched after it)` per chunk and total
    /// record count
    async fn whole_segment_runs(seg: u64, record_len: usize) -> (Vec<(usize, usize)>, usize) {
        use walrus::pg::walparser::{WAL_PAGE_SIZE, XLP_PAGE_MAGIC_PG15};
        const PAGE: usize = WAL_PAGE_SIZE as usize;
        // Header 24 bytes, short data block 2 bytes
        let clog = |len: usize| {
            let data = (len > 24).then(|| vec![0; len - 26]);
            raw_rec(RmId::Clog as u8, 0, 0, None, data.as_deref())
        };
        let fill = |mut room: usize| {
            let mut records = Vec::new();
            while room > record_len + 64 {
                records.push(clog(record_len));
                room -= record_len;
            }
            while room > 64 {
                records.push(clog(24));
                room -= 24;
            }
            records.push(clog(room));
            records
        };
        let mut bytes = page_of(&fill(PAGE - 40), PAGE);
        bytes[24..28].copy_from_slice(&(seg as u32).to_le_bytes());
        let mut total = fill(PAGE - 40).len();
        for i in 1..seg as usize / PAGE {
            bytes.extend_from_slice(&XLP_PAGE_MAGIC_PG15.to_le_bytes());
            bytes.extend_from_slice(&0u16.to_le_bytes()); // short header
            bytes.extend_from_slice(&1u32.to_le_bytes()); // timeline
            bytes.extend_from_slice(&((i * PAGE) as u64).to_le_bytes());
            bytes.extend_from_slice(&0u32.to_le_bytes()); // remaining_data_len
            bytes.extend_from_slice(&[0u8; 4]); // pad to 24
            let records = fill(PAGE - 24);
            total += records.len();
            bytes.extend(records.concat());
        }
        assert_eq!(bytes.len(), seg as usize);

        type Runs = std::sync::Arc<std::sync::Mutex<Vec<(usize, usize)>>>;
        let runs: Runs = Runs::default();
        struct ChunkLog(Runs);
        impl RecordBytesSink for ChunkLog {
            fn on_wire_chunk<'a>(
                &'a mut self,
                _start_lsn: u64,
                bytes: &'a [u8],
            ) -> Pin<Box<dyn Future<Output = Result<(), SinkError>> + Send + 'a>> {
                self.0.lock().unwrap().push((bytes.len(), 0));
                Box::pin(std::future::ready(Ok(())))
            }
        }
        struct NeverParks(Runs);
        impl RecordSink for NeverParks {
            fn on_record<'a>(
                &'a mut self,
                _record: &'a Record<'a>,
            ) -> Pin<Box<dyn Future<Output = Result<(), SinkError>> + Send + 'a>> {
                self.0.lock().unwrap().last_mut().unwrap().1 += 1;
                Box::pin(std::future::ready(Ok(())))
            }

            fn may_park(&self, _record: &Record<'_>) -> bool {
                false
            }
        }

        let mut ws = WalStream::builder(1, seg, Pos::ZERO).unwrap();
        ws.set_bytes_sink(Box::new(ChunkLog(runs.clone())));
        let mut ws = ws.start();
        let mut segs = CollectingSegmentSink::default();
        ws.push(0, &bytes, &mut NeverParks(runs.clone()), &mut segs)
            .await
            .unwrap();
        assert_eq!(segs.segments.len(), 1);
        let runs = runs.lock().unwrap().clone();
        (runs, total)
    }

    /// Replay pushes a whole segment at once; staging must still dispatch
    /// in bounded runs rather than once at segment end. Small records trip
    /// record bound, large records byte bound
    #[tokio::test(flavor = "current_thread")]
    async fn whole_segment_push_dispatches_in_bounded_runs() {
        const SEG: u64 = 32 * 8192;
        for record_len in [24, 280] {
            let (runs, total) = whole_segment_runs(SEG, record_len).await;
            let dispatches: Vec<_> = runs.iter().filter(|(_, n)| *n > 0).collect();
            assert!(
                dispatches.len() > 1,
                "one dispatch for {record_len}B records"
            );
            assert_eq!(dispatches.iter().map(|(_, n)| n).sum::<usize>(), total);
            for &&(len, n) in &dispatches {
                assert!(n <= STAGED_MAX_RECORDS, "{n} records staged");
                assert!(len < STAGED_MAX_BYTES + record_len, "{len} bytes staged");
            }
        }
    }

    /// One-page segment, long header at `addr`, then `body`
    fn one_page_segment(addr: u64, remaining: u32, body: &[u8]) -> Vec<u8> {
        use walrus::pg::walparser::{WAL_PAGE_SIZE, XLP_LONG_HEADER, XLP_PAGE_MAGIC_PG15};
        let mut page = XLP_PAGE_MAGIC_PG15.to_le_bytes().to_vec();
        page.extend_from_slice(&XLP_LONG_HEADER.to_le_bytes());
        page.extend_from_slice(&1u32.to_le_bytes());
        page.extend_from_slice(&addr.to_le_bytes());
        page.extend_from_slice(&remaining.to_le_bytes());
        page.extend_from_slice(&[0; 4]);
        page.extend_from_slice(&12345u64.to_le_bytes());
        page.extend_from_slice(&(WAL_PAGE_SIZE as u32).to_le_bytes());
        page.extend_from_slice(&(WAL_PAGE_SIZE as u32).to_le_bytes());
        page.extend_from_slice(body);
        page.resize(WAL_PAGE_SIZE as usize, 0);
        page
    }

    /// `XLogRecord` header for `rmid`/`info`, then `body`
    fn record(rmid: RmId, info: u8, body: &[u8]) -> Vec<u8> {
        let mut r = ((24 + body.len()) as u32).to_le_bytes().to_vec();
        r.extend_from_slice(&[0; 12]);
        r.extend_from_slice(&[info, rmid as u8, 0, 0, 0, 0, 0, 0]);
        r.extend_from_slice(body);
        r
    }

    /// A fork inside a record straddling the segment boundary drops it, which
    /// releases the segment it held back
    #[tokio::test(flavor = "current_thread")]
    async fn fork_inside_a_straddling_record_seals_the_segment_it_held() {
        const SEG: u64 = 8192;
        let mut straddle = 9000u32.to_le_bytes().to_vec();
        straddle.resize(9000, 0xAA);
        let mut bytes = one_page_segment(0, 0, &straddle[..SEG as usize - 40]);
        let held = 9000 - (SEG as u32 - 40);
        bytes
            .extend_from_slice(&one_page_segment(SEG, held, &straddle[SEG as usize - 40..])[..140]);
        let mut rec = CollectingRecordSink::default();
        let fresh = async |rec: &mut CollectingRecordSink| {
            let mut ws = WalStream::new(1, SEG, Pos::ZERO).unwrap();
            let mut seg = CollectingSegmentSink::default();
            ws.push(0, &bytes, rec, &mut seg).await.unwrap();
            assert!(seg.segments.is_empty(), "straddle holds the segment");
            ws
        };
        let mut ws = fresh(&mut rec).await;
        let mut seg = CollectingSegmentSink::default();
        assert_eq!(
            ws.transition_timeline(2, SEG + 40, &mut seg).await.unwrap(),
            SEG
        );
        assert_eq!(seg.segments.len(), 1);
        assert_eq!(seg.segments[0].0.format(), "000000010000000000000000");
        assert_eq!(ws.timeline(), 2);

        let mut ws = fresh(&mut rec).await;
        let err = ws
            .transition_timeline(2, SEG + 40, &mut ErrSegmentSink)
            .await;
        assert!(matches!(err, Err(WalStreamError::Sink(_))));
        let again = ws.transition_timeline(2, SEG + 40, &mut seg).await;
        assert!(matches!(again, Err(WalStreamError::Poisoned)));
        assert!(rec.records.is_empty());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn unparseable_records_poison_with_their_offset() {
        const SEG: u64 = 8192;
        let mut commit_body = vec![255, 12];
        commit_body.extend_from_slice(&[0; 8]);
        commit_body.extend_from_slice(&1u32.to_le_bytes());
        let cases = [
            record(RmId::Heap, 0, &[0x7F, 0]),
            record(RmId::Xact, 0x80, &commit_body),
        ];
        for (body, parse) in cases.into_iter().zip([true, false]) {
            let mut ws = WalStream::new(1, SEG, Pos::ZERO).unwrap();
            let (mut rec, mut seg) = (
                CollectingRecordSink::default(),
                CollectingSegmentSink::default(),
            );
            let err = ws
                .push(0, &one_page_segment(0, 0, &body), &mut rec, &mut seg)
                .await;
            let parse_failed = matches!(err, Err(WalStreamError::Parse { offset: 40, .. }));
            let payload_failed = matches!(err, Err(WalStreamError::Payload { offset: 40, .. }));
            assert_eq!((parse_failed, payload_failed), (parse, !parse), "{err:?}");
        }
    }

    /// Highest wire byte shipped, and each dispatch with the wire then
    #[derive(Default)]
    struct Dispatches {
        wire: std::sync::Arc<std::sync::Mutex<u64>>,
        seen: Vec<(Record<'static>, u64)>,
    }

    struct WireMark(std::sync::Arc<std::sync::Mutex<u64>>);

    impl RecordBytesSink for WireMark {
        fn on_wire_chunk<'a>(
            &'a mut self,
            start_lsn: u64,
            bytes: &'a [u8],
        ) -> Pin<Box<dyn Future<Output = Result<(), SinkError>> + Send + 'a>> {
            *self.0.lock().unwrap() = start_lsn + bytes.len() as u64;
            Box::pin(std::future::ready(Ok(())))
        }
    }

    impl RecordSink for Dispatches {
        fn on_record<'a>(
            &'a mut self,
            record: &'a Record<'a>,
        ) -> Pin<Box<dyn Future<Output = Result<(), SinkError>> + Send + 'a>> {
            let wire = *self.wire.lock().unwrap();
            self.seen.push((record.to_static(), wire));
            Box::pin(std::future::ready(Ok(())))
        }

        fn may_park(&self, record: &Record<'_>) -> bool {
            record.boundary_info.is_some() || record.aborted_tree.is_some()
        }
    }

    impl Dispatches {
        /// `following_rows` of each command boundary, by relfilenode
        fn following(&self) -> Vec<Option<Vec<u32>>> {
            self.seen
                .iter()
                .filter_map(|(r, _)| r.boundary_info.as_ref())
                .filter(|b| matches!(b.kind, crate::record::BoundaryKind::Command { .. }))
                .map(|b| {
                    b.following_rows
                        .as_ref()
                        .map(|rows| rows.iter().map(|r| r.rel_node).collect())
                })
                .collect()
        }

        /// No parking record dispatched with bytes past it on the wire, and
        /// every record dispatched after its own bytes
        fn assert_wire_order(&self) {
            for (r, wire) in &self.seen {
                assert!(
                    *wire > r.source_lsn,
                    "record at {:#X} ahead of its bytes",
                    r.source_lsn
                );
                if self.may_park(r) {
                    assert!(
                        *wire <= r.next_lsn,
                        "bytes through {wire:#X} shipped before parker at {:#X}",
                        r.source_lsn
                    );
                }
            }
        }
    }

    const LOOK_SEG: u64 = 8192;

    fn catalog_write(xid: u32) -> Vec<u8> {
        raw_rec(RmId::Heap as u8, 0x00, xid, Some((1663, 5, 1259)), None)
    }

    fn row(xid: u32, rel: u32) -> Vec<u8> {
        raw_rec(RmId::Heap as u8, 0x00, xid, Some((1663, 5, rel)), None)
    }

    fn command(xid: u32, rel: u32) -> Vec<u8> {
        let mut md = 1i32.to_le_bytes().to_vec();
        let mut msg = [0u8; 16];
        msg[0] = -2i8 as u8;
        msg[4..8].copy_from_slice(&5u32.to_le_bytes());
        msg[8..12].copy_from_slice(&rel.to_le_bytes());
        md.extend_from_slice(&msg);
        raw_rec(RmId::Xact as u8, 0x60, xid, None, Some(&md))
    }

    fn xact_end(xid: u32, op: u8) -> Vec<u8> {
        raw_rec(RmId::Xact as u8, op, xid, None, Some(&0i64.to_le_bytes()))
    }

    fn smgr_create(rel: u32) -> Vec<u8> {
        let mut md = Vec::new();
        for v in [1663u32, 5, rel, 0] {
            md.extend_from_slice(&v.to_le_bytes());
        }
        raw_rec(RmId::Smgr as u8, 0x10, 0, None, Some(&md))
    }

    async fn look(records: &[Vec<u8>]) -> Dispatches {
        let page = page_of(records, LOOK_SEG as usize);
        let mut ws = WalStream::builder(1, LOOK_SEG, Pos::ZERO).unwrap();
        ws.filter_mut().set_target_db(5);
        ws.filter_mut().observe_from_xid(5);
        let mut sink = Dispatches::default();
        ws.set_bytes_sink(Box::new(WireMark(sink.wire.clone())));
        let mut ws = ws.start();
        let used = records
            .iter()
            .map(|r| r.len().next_multiple_of(8))
            .sum::<usize>()
            + 40;
        let mut seg = CollectingSegmentSink::default();
        ws.push(0, &page[..used], &mut sink, &mut seg)
            .await
            .unwrap();
        assert_eq!(sink.seen.len(), records.len());
        sink.assert_wire_order();
        sink
    }

    /// Each command defers to the next read naming its relations, here the
    /// next command and then the commit
    #[tokio::test]
    async fn lookahead_defers_catalog_only_commands_to_commit() {
        let sink = look(&[
            catalog_write(7),
            command(7, 16400),
            catalog_write(7),
            command(7, 16400),
            xact_end(7, 0x00),
            row(8, 16400),
        ])
        .await;
        assert_eq!(sink.following(), [Some(vec![]), Some(vec![])]);
    }

    #[tokio::test]
    async fn lookahead_collects_rows_until_the_covering_read() {
        let sink = look(&[
            catalog_write(7),
            command(7, 16400),
            row(8, 16500),
            row(7, 16400),
            row(7, 16400),
            command(9, 16400),
            xact_end(7, 0x00),
        ])
        .await;
        assert_eq!(
            sink.following(),
            [Some(vec![16500, 16400]), None],
            "another writer's boundary covers nothing, and nothing covers it",
        );
    }

    /// Storage creation and rollback leave unclear which descriptor rows need
    #[tokio::test]
    async fn lookahead_keeps_reads_past_unclear_records() {
        let sink = look(&[
            catalog_write(7),
            command(7, 16400),
            smgr_create(24000),
            xact_end(7, 0x00),
        ])
        .await;
        assert_eq!(sink.following(), [None]);
        let sink = look(&[
            catalog_write(7),
            command(7, 16400),
            xact_end(8, 0x20),
            xact_end(7, 0x00),
        ])
        .await;
        assert_eq!(sink.following(), [None]);
    }

    #[tokio::test]
    async fn lookahead_stops_at_its_bounds() {
        let mut records = vec![catalog_write(7), command(7, 16400)];
        records.extend((0..LOOKAHEAD_MAX_RECORDS).map(|_| row(8, 16500)));
        records.push(xact_end(7, 0x00));
        assert_eq!(look(&records).await.following(), [None], "record bound");
        let wide = raw_rec(
            RmId::Heap as u8,
            0x00,
            8,
            Some((1663, 5, 16500)),
            Some(&[0; 255]),
        );
        let records = [
            catalog_write(7),
            command(7, 16400),
            wide.clone(),
            wide,
            xact_end(7, 0x00),
        ];
        assert_eq!(look(&records).await.following(), [None], "byte bound");
    }

    /// Input ending before any covering read keeps the read
    #[tokio::test]
    async fn lookahead_decides_with_the_bytes_at_hand() {
        let sink = look(&[catalog_write(7), command(7, 16400), row(8, 16500)]).await;
        assert_eq!(sink.following(), [None]);
    }
}
