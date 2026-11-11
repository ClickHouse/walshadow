//! Per-record routing decision for the WAL rewriter: where each record
//! goes, not whether it survives. Records fed in source order.
//!
//! Route policy:
//! * `Special` rmgr → ToShadow (recovery plumbing shadow needs verbatim)
//! * `Catalog` → ToShadow
//! * `User` → ToDecoder (XLOG_NOOP placeholder on shadow; original bytes
//!   feed the heap decoder), or ToBoth for a relation in `shadow_rels`
//! * `Empty` → reclassify via `main_data::relation_for_empty` against
//!   `CatalogTracker`. Unrecognised → ToShadow: correctness over bytes,
//!   wrongly suppressing a catalog record breaks shadow.

use std::collections::VecDeque;
use std::path::Path;
use std::sync::{Arc, Mutex};

use walrus::pg::walparser::{
    RelFileNode, RmId, XLogRecord, XLogRecordBlock, read_xlog_record_header,
};

use crate::decode::heap_decoder::{XLOG_HEAP_INPLACE, XLOG_HEAP_OPMASK};
use crate::decode::wal_xact::{
    XLOG_XACT_ABORT, XLOG_XACT_ABORT_PREPARED, XLOG_XACT_ASSIGNMENT, XLOG_XACT_COMMIT,
    XLOG_XACT_COMMIT_PREPARED, XLOG_XACT_INVALIDATIONS, XLOG_XACT_OPMASK, XLOG_XACT_PREPARE,
    XactPayloadError, parse_xact_assignment, parse_xact_invalidations, parse_xact_payload,
};
use tokio_postgres::Client;

use crate::decode::decoder_sink::{DecoderStats, SkipReason};
use crate::filter::catalog_tracker::{CatalogTracker, SeedError};
use crate::filter::classify::{Class, XLOG_FPI, XLOG_FPI_FOR_HINT, classify};
use crate::filter::dirty_tree::{DirtyState, DirtyTree};
use crate::filter::header_walk;
use crate::filter::main_data;
use crate::filter::shadow_relations::ShadowRelations;
use crate::record::{AffectedOid, BoundaryInfo, BoundaryKind, Route, rmgr_label};
use crate::schema::FIRST_NORMAL_OBJECT_ID;
use crate::toast::horizon_pin::HorizonPin;
use crate::toast::xid_ceiling::{XidCeiling, follows};
use foldhash::{HashMap, HashSet, HashSetExt};

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct FilterStats {
    pub kept: u64,
    pub dropped: u64,
    pub kept_bytes: u64,
    pub dropped_bytes: u64,
    pub kept_catalog: u64,
    pub kept_user: u64,
    pub kept_special: u64,
    pub kept_empty: u64,
    /// Newest commit record `xact_time` (PG epoch µs) routed
    pub last_commit_ts: Option<i64>,
}

impl FilterStats {
    pub fn record(&mut self, class: Class, route: Route, bytes: u64) {
        match route {
            Route::ToShadow | Route::ToBoth => {
                self.kept += 1;
                self.kept_bytes += bytes;
                match class {
                    Class::Catalog => self.kept_catalog += 1,
                    Class::User => self.kept_user += 1,
                    Class::Special => self.kept_special += 1,
                    Class::Empty => self.kept_empty += 1,
                }
            }
            Route::ToDecoder => {
                self.dropped += 1;
                self.dropped_bytes += bytes;
            }
        }
    }
}

/// Full routing verdict for one record; see [`Filter::decide_record`].
#[derive(Debug, Clone)]
pub struct Verdict {
    pub route: Route,
    /// Capture input at a commit record of a catalog-mutating xact (top,
    /// subxact, or prepared xid wrote a catalog-touching record), or a command
    /// boundary inside one. Pump holds shadow publication here until replay
    /// passes the record's `next_lsn`
    pub boundary: Option<Arc<BoundaryInfo>>,
    /// Members of a catalog-dirty tree this record aborted
    pub aborted_tree: Option<Arc<Vec<u32>>>,
    /// User-route record whose xact tree wrote catalog state earlier in
    /// the stream: decoder must not decode with live descriptors, hold raw
    /// until commit-time capture publishes the final layout
    pub defer_catalog_decode: bool,
    pub touch: Touch,
}

/// What one record means for skipping a command-boundary catalog read
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Touch {
    #[default]
    None,
    /// Row data on a user relation of a followed database
    Row(RelFileNode),
    /// New storage, rollback, prepare or truncate. Which descriptor later
    /// rows need is unclear, so keep the read
    Unclear,
}

/// One transaction tree's row writes since its current command first wrote
/// the catalog. `CREATE TABLE AS` and rewrites write rows before their
/// command boundary, and those rows take the descriptor read there
#[derive(Debug, Default)]
struct CommandWindow {
    /// A boundary of this tree was seen, so all its later WAL is in view
    after_boundary: bool,
    /// Current command wrote the catalog
    open: bool,
    rows: Vec<RelFileNode>,
    unclear: bool,
}

impl CommandWindow {
    fn absorb(&mut self, other: Self) {
        self.after_boundary |= other.after_boundary;
        self.open |= other.open;
        self.unclear |= other.unclear;
        for rfn in other.rows {
            self.note_row(rfn);
        }
    }

    fn note_row(&mut self, rfn: RelFileNode) {
        if !self.rows.contains(&rfn) {
            self.rows.push(rfn);
        }
    }
}

/// What one `Xact` rmgr record did to the dirty tree
#[derive(Debug, Default)]
struct XactEnd {
    boundary: Option<Arc<BoundaryInfo>>,
    aborted_tree: Option<Arc<Vec<u32>>>,
}

/// Pump-side `XLOG_SMGR_CREATE` main-fork markers: physical rfn → creation
/// LSN, the sharpest bias-early valid_from for a rotated filenode. Keyed by
/// full rfn — relfilenumbers are unique only per (tablespace, database), and
/// capture resolves descriptor tablespace to physical so both sides carry
/// concrete spcOid. FIFO-capped like the worker-side map (which stays
/// separate for stash admission). Shared with descriptor capture, same
/// task — uncontended.
#[derive(Debug, Default)]
pub struct SmgrMarkers {
    map: HashMap<RelFileNode, u64>,
    order: VecDeque<(RelFileNode, u64)>,
}

/// Mirror of the worker-side marker backstop
const SMGR_MARKER_CAP: usize = 65536;

impl SmgrMarkers {
    fn insert(&mut self, rfn: RelFileNode, lsn: u64) {
        if self.map.insert(rfn, lsn) != Some(lsn) {
            self.order.push_back((rfn, lsn));
            while self.order.len() > SMGR_MARKER_CAP {
                if let Some((old, old_lsn)) = self.order.pop_front()
                    && self.map.get(&old) == Some(&old_lsn)
                {
                    self.map.remove(&old);
                }
            }
        }
    }

    pub fn get(&self, rfn: RelFileNode) -> Option<u64> {
        self.map.get(&rfn).copied()
    }
}

/// Routes against the *post-update* catalog set so an XLOG_RELMAP_UPDATE
/// introducing a new mapped-catalog filenumber immediately routes later
/// records on that filenumber to shadow.
pub struct Filter {
    tracker: CatalogTracker,
    stats: FilterStats,
    /// Catalog-dirty transaction trees: xids (top or sub) that wrote a
    /// catalog-touching record or logged a descriptor-relevant
    /// `XLOG_XACT_INVALIDATIONS` set, plus subxid → top links; drained at
    /// commit / abort
    dirty: DirtyTree,
    /// Command windows by dirty tree root
    commands: HashMap<u32, CommandWindow>,
    /// Transactions that wrote only statistics
    stats_writers: HashSet<u32>,
    /// First xid known to be fully visible to this run
    observed_from_xid: Option<u32>,
    smgr_markers: Arc<Mutex<SmgrMarkers>>,
    /// Databases that need table metadata updates, empty disables capture
    /// Continue routing WAL and tracking catalog files for all databases
    targets: Vec<u32>,
    creating_dbs: HashMap<u32, u32>,
    shadow_rels: Option<ShadowRelations>,
    /// Xid ceilings the shadow TOAST store reads. Absent for offline
    /// filters, which serve no reads
    xid_ceiling: Option<Arc<XidCeiling>>,
    /// Source xmin held for shadow TOAST reads, absent when not pinning
    horizon_pin: Option<HorizonPin>,
    skip_stats: Option<Arc<DecoderStats>>,
    header_routing: bool,
}

impl Filter {
    pub fn new() -> Self {
        Self {
            tracker: CatalogTracker::new(),
            stats: FilterStats::default(),
            dirty: DirtyTree::default(),
            commands: HashMap::default(),
            stats_writers: HashSet::new(),
            observed_from_xid: None,
            smgr_markers: Arc::new(Mutex::new(SmgrMarkers::default())),
            targets: Vec::new(),
            creating_dbs: HashMap::default(),
            shadow_rels: None,
            xid_ceiling: None,
            horizon_pin: None,
            skip_stats: None,
            header_routing: false,
        }
    }

    pub fn set_skip_stats(&mut self, stats: Arc<DecoderStats>) {
        self.skip_stats = Some(stats);
    }

    fn note_index_drop(&self, record: &XLogRecord, source_lsn: u64) {
        let Some(stats) = self
            .skip_stats
            .as_ref()
            .filter(|s| s.attribute_skips.load(std::sync::atomic::Ordering::Relaxed))
        else {
            return;
        };
        let rm = record.header.resource_manager_id;
        if !is_index_rmgr(rm) {
            return;
        }
        let rel = record
            .blocks
            .first()
            .map(|b| b.header.location.rel)
            .or_else(|| main_data::relation_for_empty(record))
            .unwrap_or_default();
        stats.skip(
            SkipReason::IndexDropped,
            &record.header,
            source_lsn,
            rel.db_node,
            rel.rel_node,
        );
    }

    /// Let [`route_from_header`](Self::route_from_header) skip the full parse.
    /// Only for record sinks that read nothing past the header of the
    /// records it answers
    pub fn enable_header_routing(&mut self) {
        self.header_routing = true;
    }

    /// Feed xid ceilings for shadow TOAST generation checks
    pub fn set_xid_ceiling(&mut self, ceiling: Arc<XidCeiling>) {
        self.xid_ceiling = Some(ceiling);
    }

    /// Sample running xacts into source horizon pin
    pub fn set_horizon_pin(&mut self, pin: HorizonPin) {
        self.horizon_pin = Some(pin);
    }

    pub fn horizon_pin_mut(&mut self) -> Option<&mut HorizonPin> {
        self.horizon_pin.as_mut()
    }

    /// Scope descriptor-capture input to the followed database. Live
    /// streams set this before the first record
    pub fn set_target_db(&mut self, db_oid: u32) {
        self.set_target_dbs([db_oid]);
    }

    /// [`set_target_db`](Self::set_target_db) for a multi-database stream
    pub fn set_target_dbs(&mut self, db_oids: impl IntoIterator<Item = u32>) {
        self.targets = db_oids.into_iter().collect();
    }

    /// Route `rels` and relations created at or after `from_lsn` to both paths
    ///
    /// `rels` lists files shadow already holds at `from_lsn`
    pub fn keep_user_rels(&mut self, rels: HashSet<RelFileNode>, from_lsn: u64) {
        self.shadow_rels = Some(ShadowRelations::new(rels, from_lsn));
    }

    /// Relations routed to shadow as well as decoder, `None` when off
    pub fn shadow_rels(&self) -> Option<&ShadowRelations> {
        self.shadow_rels.as_ref()
    }

    fn keeps_user_rel(&self, rel: RelFileNode, lsn: u64) -> bool {
        self.shadow_rels.as_ref().is_some_and(|s| s.keeps(rel, lsn))
    }

    fn user_rel_to_shadow(&self, record: &XLogRecord, lsn: u64) -> bool {
        record
            .blocks
            .iter()
            .any(|b| self.keeps_user_rel(b.header.location.rel, lsn))
    }

    pub async fn persist_shadow_rels(&mut self, dir: &Path) -> anyhow::Result<()> {
        if let Some(rels) = &mut self.shadow_rels {
            rels.persist(dir).await?;
        }
        Ok(())
    }

    pub async fn load_shadow_rels(&mut self, dir: &Path) -> anyhow::Result<()> {
        self.shadow_rels = Some(ShadowRelations::load(dir).await?);
        Ok(())
    }

    pub(crate) async fn flush_shadow_rels(&mut self) -> anyhow::Result<()> {
        if let Some(rels) = &mut self.shadow_rels {
            rels.flush().await?;
        }
        Ok(())
    }

    /// Capture reads rotation markers through this handle
    pub fn smgr_markers(&self) -> Arc<Mutex<SmgrMarkers>> {
        self.smgr_markers.clone()
    }

    /// Record an xid after which transactions are fully observed
    pub fn observe_from_xid(&mut self, xid: u32) {
        let earlier = match self.observed_from_xid {
            Some(have) if follows(xid, have) => have,
            _ => xid,
        };
        self.observed_from_xid = Some(earlier);
    }

    /// Seed observation state from source snapshot
    pub async fn seed_observed_from_source(&mut self, client: &Client) -> Result<u32, SeedError> {
        let next_xid = crate::pg::next_xid(client).await?.0 as u32;
        self.observe_from_xid(next_xid);
        Ok(next_xid)
    }

    pub fn tracker(&self) -> &CatalogTracker {
        &self.tracker
    }

    pub fn tracker_mut(&mut self) -> &mut CatalogTracker {
        &mut self.tracker
    }

    pub fn stats(&self) -> &FilterStats {
        &self.stats
    }

    /// Classify route and catalog boundary, reject incomplete commit metadata
    pub fn decide_record(
        &mut self,
        record: &XLogRecord,
        source_lsn: u64,
        page_magic: u16,
    ) -> Result<Verdict, XactPayloadError> {
        let obs = self.tracker.observe(record, page_magic);
        let class = classify(record);
        // `catalog_touch_db` names the database whose catalog this record
        // wrote: only paths proving a catalog relation was written yield
        // `Some`. `Empty`'s None → ToShadow safe default must not dirty
        // (would hold at unrelated commits). Route is database-blind:
        // foreign catalog records still replay on shadow
        let (route, catalog_touch_db) = match class {
            Class::Catalog => (Route::ToShadow, self.descriptor_touch_db(record)),
            // Relmap update (VACUUM FULL mapped catalog) is Special-class,
            // and carries its database in main_data
            Class::Special => (Route::ToShadow, obs.catalog_db_oid),
            Class::User => {
                if any_block_is_catalog(&self.tracker, &record.blocks) {
                    // tracker has filenodes the bootstrap classify rule misses
                    (Route::ToShadow, self.descriptor_touch_db(record))
                } else if self.user_rel_to_shadow(record, source_lsn) {
                    (Route::ToBoth, None)
                } else {
                    (Route::ToDecoder, None)
                }
            }
            Class::Empty => match main_data::relation_for_empty(record) {
                Some(rel) => {
                    if self.tracker.is_catalog(rel) {
                        let opaque = self.tracker.is_opaque_catalog(rel);
                        (Route::ToShadow, (!opaque).then_some(rel.db_node))
                    } else if self.keeps_user_rel(rel, source_lsn) {
                        (Route::ToBoth, None)
                    } else {
                        (Route::ToDecoder, None)
                    }
                }
                None => (Route::ToShadow, None), // safe default
            },
        };
        if record.header.resource_manager_id == RmId::Smgr as u8
            && record.header.info & 0xF0 == main_data::XLOG_SMGR_CREATE
            && let Some((rfn, fork)) = main_data::parse_xl_smgr_create(&record.main_data)
            && fork == main_data::MAIN_FORKNUM
        {
            self.smgr_markers
                .lock()
                .expect("smgr markers poisoned")
                .insert(rfn, source_lsn);
            // Ignore other databases because their values are never read
            if let Some(rels) = &mut self.shadow_rels
                && (self.targets.is_empty() || self.targets.contains(&rfn.db_node))
            {
                rels.admit(rfn, source_lsn);
            }
        }
        // Running-xacts records provide observation points during streaming
        if record.header.resource_manager_id == RmId::Standby as u8
            && record.header.info & 0xF0 == main_data::XLOG_RUNNING_XACTS
            && let Some(running) = main_data::parse_running_xacts(&record.main_data)
        {
            self.observe_from_xid(running.next_xid);
            if let Some(pin) = &mut self.horizon_pin {
                pin.observe(source_lsn, running.next_xid, running.oldest_running_xid);
            }
        }
        let xid = record.header.xact_id;
        if xid != 0
            && let Some(db) = created_database(record)
        {
            self.creating_dbs.insert(xid, db);
        }
        if let Some(copy) = moved_database(record)
            && let Some(rels) = &mut self.shadow_rels
            && (self.targets.is_empty() || self.targets.contains(&copy.db_id))
        {
            rels.learn_database_move(
                copy.db_id,
                copy.src_tablespace_id,
                copy.tablespace_id,
                source_lsn,
            );
        }
        if let Some(ceiling) = &self.xid_ceiling {
            ceiling.observe(source_lsn, xid);
        }
        // Subxid → top link rides the subxact's first record at
        // wal_level=logical (`XLR_BLOCK_ID_TOPLEVEL_XID`); learn before
        // touch and admission so both resolve the true root
        self.dirty.link(xid, record.toplevel_xid);
        if xid != 0 && self.is_stats_write(record) {
            self.stats_writers.insert(xid);
        }
        // Foreign and shared catalog writes route to shadow and update the
        // cluster-wide tracker above, but feed no descriptor of the
        // followed database, so they must not dirty its capture tree
        if let Some(db) = catalog_touch_db.filter(|db| {
            xid != 0 && self.is_target_db(*db) && self.creating_dbs.get(&xid) != Some(db)
        }) {
            let dirty = self.dirty.touch(xid, source_lsn);
            dirty.direct_write = true;
            if let Some(have) = dirty.db
                && have != db
            {
                dirty.db_other = Some(db);
            } else {
                dirty.db = Some(db);
            }
            if let Some(oid) = obs.pg_class_user_oid {
                dirty.oids.entry(oid).or_insert(source_lsn);
            }
            if record.blocks.iter().any(|b| {
                let r = b.header.location.rel;
                self.tracker.is_capture_all_catalog(r)
            }) {
                dirty.unenumerated = true;
            }
            let root = self.dirty.root(xid);
            self.commands.entry(root).or_default().open = true;
        }
        let touch = self.touch(record, route);
        self.note_touch(touch);
        let defer_catalog_decode = route == Route::ToDecoder && self.dirty.is_dirty(xid);
        let end = self.observe_xact_end(record, source_lsn, page_magic)?;
        self.stats
            .record(class, route, record.header.total_record_length as u64);
        if route == Route::ToDecoder {
            self.note_index_drop(record, source_lsn);
        }
        Ok(Verdict {
            route,
            boundary: end.boundary,
            aborted_tree: end.aborted_tree,
            defer_catalog_decode,
            touch,
        })
    }

    fn touch(&self, record: &XLogRecord, route: Route) -> Touch {
        use crate::decode::heap_decoder::{
            XLOG_HEAP_DELETE, XLOG_HEAP_HOT_UPDATE, XLOG_HEAP_INPLACE, XLOG_HEAP_INSERT,
            XLOG_HEAP_TRUNCATE, XLOG_HEAP_UPDATE, XLOG_HEAP2_MULTI_INSERT,
        };
        let rm = record.header.resource_manager_id;
        let op = record.header.info & XLOG_HEAP_OPMASK;
        let block = record.blocks.first().map(|b| b.header.location.rel);
        let target = block.is_some_and(|r| self.is_target_db(r.db_node));
        if rm == RmId::Smgr as u8 && record.header.info & 0xF0 == main_data::XLOG_SMGR_CREATE {
            let created = main_data::parse_xl_smgr_create(&record.main_data);
            return if created.is_none_or(|(rfn, _)| self.is_target_db(rfn.db_node)) {
                Touch::Unclear
            } else {
                Touch::None
            };
        }
        if rm == RmId::Xact as u8 {
            let op = record.header.info & XLOG_XACT_OPMASK;
            return if matches!(
                op,
                XLOG_XACT_ABORT | XLOG_XACT_ABORT_PREPARED | XLOG_XACT_PREPARE
            ) {
                Touch::Unclear
            } else {
                Touch::None
            };
        }
        if rm == RmId::Heap as u8 && op == XLOG_HEAP_TRUNCATE {
            return Touch::Unclear;
        }
        if route == Route::ToShadow || !target {
            return Touch::None;
        }
        let row = if rm == RmId::Heap as u8 {
            if op == XLOG_HEAP_INPLACE {
                return Touch::Unclear;
            }
            matches!(
                op,
                XLOG_HEAP_INSERT | XLOG_HEAP_DELETE | XLOG_HEAP_UPDATE | XLOG_HEAP_HOT_UPDATE
            )
        } else {
            rm == RmId::Heap2 as u8 && op == XLOG_HEAP2_MULTI_INSERT
        };
        match block {
            Some(rfn) if row => Touch::Row(rfn),
            _ => Touch::None,
        }
    }

    /// Feed every open command window, whichever transaction wrote the row
    fn note_touch(&mut self, touch: Touch) {
        let open = self.commands.values_mut().filter(|w| w.open);
        match touch {
            Touch::None => {}
            Touch::Row(rfn) => open.for_each(|w| w.note_row(rfn)),
            Touch::Unclear => open.for_each(|w| w.unclear = true),
        }
    }

    /// Close the command a boundary ends and start watching the next one.
    /// Return rows the command wrote, `None` when they are unknown
    fn close_command(&mut self, root: u32, writer: u32) -> Option<Vec<RelFileNode>> {
        let mut window = self.commands.remove(&root).unwrap_or_default();
        if let Some(other) = self.commands.remove(&writer) {
            window.absorb(other);
        }
        let known = window.after_boundary || self.fully_observed(root);
        self.commands.insert(
            root,
            CommandWindow {
                after_boundary: true,
                ..Default::default()
            },
        );
        (known && !window.unclear).then_some(window.rows)
    }

    /// Header-only stand-in for a record [`decide_record`](Self::decide_record)
    /// would route `ToDecoder` while changing nothing but xid state and
    /// stats: an index, sequence, generic or page-image record whose every
    /// block is a user relation outside `shadow_rels`. `None` asks for the
    /// full parse, as does a filter without
    /// [`enable_header_routing`](Self::enable_header_routing)
    pub fn route_from_header(
        &self,
        bytes: &[u8],
        page_magic: u16,
        source_lsn: u64,
    ) -> Option<XLogRecord<'static>> {
        if !self.header_routing {
            return None;
        }
        let header = read_xlog_record_header(&mut &*bytes).ok()?;
        let rm = header.resource_manager_id;
        let page_image =
            rm == RmId::Xlog as u8 && matches!(header.info & 0xF0, XLOG_FPI | XLOG_FPI_FOR_HINT);
        if !page_image && rm != RmId::Seq as u8 && !is_index_rmgr(rm) {
            return None;
        }
        // Skip attribution names an index record's relation from its parsed blocks
        if self
            .skip_stats
            .as_ref()
            .is_some_and(|s| s.attribute_skips.load(std::sync::atomic::Ordering::Relaxed))
        {
            return None;
        }
        let mut blocks = 0;
        let record = header_walk::walk(header, bytes, page_magic, |rel| {
            blocks += 1;
            rel.rel_node != 0
                && !self.tracker.is_catalog(rel)
                && !self.keeps_user_rel(rel, source_lsn)
        })?;
        (blocks > 0).then_some(record)
    }

    /// [`decide_record`](Self::decide_record) for a
    /// [`route_from_header`](Self::route_from_header) record. Returns its
    /// `defer_catalog_decode`
    pub fn decide_from_header(&mut self, record: &XLogRecord, source_lsn: u64) -> bool {
        let xid = record.header.xact_id;
        if let Some(ceiling) = &self.xid_ceiling {
            ceiling.observe(source_lsn, xid);
        }
        self.dirty.link(xid, record.toplevel_xid);
        self.stats.record(
            Class::User,
            Route::ToDecoder,
            record.header.total_record_length as u64,
        );
        self.dirty.is_dirty(xid)
    }

    /// Drain dirty xids at commit / abort. Commit of any dirty xid (top,
    /// listed subxact, or prepared xid) is a catalog boundary; abort clears
    /// without holding — rolled-back catalog changes never become visible
    /// in shadow. Commit records carry the full committed-subxact list
    /// (`xactGetCommittedChildren`), the authoritative boundary merge;
    /// ASSIGNMENT / inline-toplevel links only sharpen mid-xact admission.
    /// Defense: a commit carrying local relcache invals is a boundary even
    /// when the dirty tracker missed every write.
    fn observe_xact_end(
        &mut self,
        record: &XLogRecord,
        source_lsn: u64,
        page_magic: u16,
    ) -> Result<XactEnd, XactPayloadError> {
        if record.header.resource_manager_id != RmId::Xact as u8 {
            return Ok(XactEnd::default());
        }
        let info = record.header.info;
        let op = info & XLOG_XACT_OPMASK;
        if op == XLOG_XACT_INVALIDATIONS {
            return Ok(XactEnd {
                boundary: self.observe_xact_invals(record, source_lsn, page_magic)?,
                aborted_tree: None,
            });
        }
        if op == XLOG_XACT_ASSIGNMENT {
            // Batched subxid → top links (every PGPROC_MAX_CACHED_SUBXIDS
            // assignments). Silent loss would leave later child records
            // undeferred, so malformation poisons like commit payloads
            let (top, subs) = parse_xact_assignment(&record.main_data)
                .ok_or_else(|| XactPayloadError::new("xact assignment"))?;
            for sub in subs {
                self.dirty.link(sub, top);
            }
            return Ok(XactEnd::default());
        }
        let is_commit = op == XLOG_XACT_COMMIT || op == XLOG_XACT_COMMIT_PREPARED;
        let is_abort = op == XLOG_XACT_ABORT || op == XLOG_XACT_ABORT_PREPARED;
        if !is_commit && !is_abort {
            return Ok(XactEnd::default());
        }
        let payload = parse_xact_payload(info, &record.main_data, page_magic)?;
        if is_commit {
            self.stats.last_commit_ts = self.stats.last_commit_ts.max(Some(payload.xact_time));
        }
        let header_xid = record.header.xact_id;
        self.creating_dbs.remove(&header_xid);
        let (merged, members) =
            self.dirty
                .drain_tree(header_xid, payload.twophase_xid, &payload.subxacts);
        let root = payload.twophase_xid.unwrap_or(header_xid);
        for xid in members.iter().chain([&header_xid, &root]) {
            self.commands.remove(xid);
        }
        let stats_only = self.stats_only_tree(root, &members, merged.is_some());
        // Remove statistics markers for all transaction members
        self.forget_stats_writers(&members);
        self.forget_stats_writers(&[header_xid, root]);
        self.forget_stats_writers(&payload.subxacts);
        if !is_commit {
            // Speculative catalog state the tree wrote dies with it. Named
            // on the record so the drop lands on the pump, ahead of any
            // later boundary that would promote it
            return Ok(XactEnd {
                boundary: None,
                aborted_tree: merged.is_some().then(|| Arc::new(members)),
            });
        }
        // PostgreSQL transactions can write to only one database
        // Reject conflicting database IDs after removing transaction state
        if let Some(state) = merged.as_ref().filter(|state| state.direct_write) {
            let proved = state.db.unwrap_or(0);
            if let Some(second) = state.db_other {
                return Err(XactPayloadError::MixedScope {
                    first: proved,
                    second,
                });
            }
            if let Some(db_id) = payload.db_id
                && db_id != proved
            {
                return Err(XactPayloadError::ForeignScope {
                    db_id,
                    target: proved,
                });
            }
        }
        // Target relcache invals: second oid source + capture-all trigger.
        // db 0 = shared relation; user rels there are impossible, kept for
        // symmetry with is_target_or_shared
        let mut capture_all = false;
        let mut inval_oids: Vec<u32> = Vec::with_capacity(payload.invals.relcache.len());
        for inval in &payload.invals.relcache {
            if !self.is_target_or_shared(inval.db_id) {
                continue;
            }
            if inval.rel_id == 0 {
                capture_all = true;
            } else if inval.rel_id >= FIRST_NORMAL_OBJECT_ID {
                inval_oids.push(inval.rel_id);
            }
        }
        // Namespace catcache / whole-catalog inval: restart-safe capture-all
        // trigger. Commit records carry the xact tree's full inval set, so
        // classification holds even when the resume floor passed the
        // pg_namespace writes and the dirty tracker never saw them
        if payload
            .invals
            .namespace
            .hits(|db| self.is_target_or_shared(db))
        {
            capture_all = true;
        }
        // `ALTER DATABASE SET TABLESPACE` publishes through its pg_database
        // row, written from a session in another database. Default-placed
        // relations change tablespace with no pg_class write naming them
        let move_db = self
            .targets
            .iter()
            .copied()
            .find(|db| payload.force_sync && payload.invals.changes_database(*db));
        capture_all |= move_db.is_some();
        let dirty_hit = merged.is_some();
        // Statistics-only transactions do not need invalidation recapture
        let stats_only = stats_only && !capture_all;
        if stats_only {
            inval_oids.clear();
        }
        // Restart may lose statistics-only evidence, retain a durable empty batch
        if !dirty_hit && inval_oids.is_empty() && !capture_all && !stats_only {
            return Ok(XactEnd::default());
        }
        // Inval-only boundary (dirty tracker missed the writes): the
        // commit record itself is the only LSN at hand. Later than any
        // of the xact's rows, so its events order after them — safe for
        // descriptor bias (newer reader reads older tuples)
        let mut merged = merged.unwrap_or_else(|| DirtyState::new(source_lsn));
        // Use database from catalog writes or commit record
        // Zero requests catalog capture for every configured database
        let db_oid = merged
            .db
            .or(move_db)
            .or(payload.db_id.filter(|db| self.is_target_db(*db)))
            .unwrap_or(0);
        for oid in inval_oids {
            merged.oids.entry(oid).or_default();
        }
        let mut oids: Vec<AffectedOid> = merged
            .oids
            .into_iter()
            .map(|(oid, lsn)| AffectedOid {
                oid,
                pg_class_touch: (lsn != 0).then_some(lsn),
            })
            .collect();
        oids.sort_unstable_by_key(|a| a.oid);
        Ok(XactEnd {
            boundary: Some(Arc::new(BoundaryInfo {
                drain_xid: payload.twophase_xid.unwrap_or(header_xid),
                tree_first_touch: merged.first_touch,
                oids,
                capture_all: capture_all || merged.unenumerated,
                db_oid,
                kind: BoundaryKind::Commit,
                members,
                stats_only,
                preceding_rows: None,
                following_rows: None,
            })),
            aborted_tree: None,
        })
    }

    /// `XLOG_XACT_INVALIDATIONS`: command-boundary inval set logged
    /// mid-xact at `wal_level=logical`, i.e. at every
    /// `CommandCounterIncrement`. Re-dirties the writing xid so boundary
    /// classification survives a restart whose resume floor sits past the
    /// xact's catalog records. Only descriptor-relevant messages dirty — an
    /// entry with nothing to capture would hold publication at commit for
    /// nothing.
    ///
    /// Invalidation messages name every relation whose layout changed.
    /// On a cache flush or namespace change, also refresh names for
    /// relations already read in this transaction.
    fn observe_xact_invals(
        &mut self,
        record: &XLogRecord,
        source_lsn: u64,
        page_magic: u16,
    ) -> Result<Option<Arc<BoundaryInfo>>, XactPayloadError> {
        let xid = record.header.xact_id;
        if xid == 0 {
            return Ok(None);
        }
        let invals = parse_xact_invalidations(&record.main_data, page_magic)?;
        let namespace_hit = invals.namespace.hits(|db| self.is_target_or_shared(db));
        let mut flush = false;
        let mut inval_db: Option<u32> = None;
        let mut oids: Vec<u32> = Vec::with_capacity(invals.relcache.len());
        for inval in &invals.relcache {
            if !self.is_target_or_shared(inval.db_id) {
                continue;
            }
            if inval.db_id != 0 {
                inval_db = inval_db.or(Some(inval.db_id));
            }
            if inval.rel_id == 0 {
                flush = true;
            } else if inval.rel_id >= FIRST_NORMAL_OBJECT_ID {
                oids.push(inval.rel_id);
            }
        }
        if !namespace_hit && !flush && oids.is_empty() {
            return Ok(None);
        }
        let root = self.dirty.root(xid);
        // Skip invalidation-only work for statistics-only transactions
        if !namespace_hit && !flush && self.stats_only_tree(root, &[xid], self.dirty.is_dirty(xid))
        {
            return Ok(None);
        }
        let dirty = self.dirty.touch(xid, source_lsn);
        dirty.unenumerated |= namespace_hit || flush;
        let db_oid = dirty.db.or(inval_db).unwrap_or(0);
        for oid in &oids {
            // Inval record LSN sits at command end: after the command's
            // catalog writes, before commit — a live pg_class decode's
            // earlier touch wins via or_insert
            dirty.oids.entry(*oid).or_insert(source_lsn);
        }
        let tree_first_touch = dirty.first_touch;
        let touches: Vec<AffectedOid> = {
            let mut touches: Vec<AffectedOid> = oids
                .iter()
                .map(|oid| AffectedOid {
                    oid: *oid,
                    pg_class_touch: dirty.oids.get(oid).copied(),
                })
                .collect();
            touches.sort_unstable_by_key(|a| a.oid);
            touches.dedup_by_key(|a| a.oid);
            touches
        };
        let preceding_rows = self.close_command(root, xid);
        Ok(Some(Arc::new(BoundaryInfo {
            drain_xid: root,
            tree_first_touch,
            oids: touches,
            capture_all: namespace_hit || flush,
            db_oid,
            kind: BoundaryKind::Command { writer_xid: xid },
            members: Vec::new(),
            stats_only: false,
            preceding_rows,
            following_rows: None,
        })))
    }

    /// Return true for a statistics write in followed database
    fn is_stats_write(&self, record: &XLogRecord) -> bool {
        let Some(rel) = record.blocks.first().map(|b| b.header.location.rel) else {
            return false;
        };
        if !self.is_target_db(rel.db_node) {
            return false;
        }
        if self.tracker.is_opaque_catalog(rel) {
            return true;
        }
        record.header.resource_manager_id == RmId::Heap as u8
            && record.header.info & XLOG_HEAP_OPMASK == XLOG_HEAP_INPLACE
            && self.tracker.is_catalog(rel)
    }

    /// Return true when transaction history is fully observed
    fn fully_observed(&self, xid: u32) -> bool {
        self.observed_from_xid
            .is_some_and(|from| !follows(from, xid))
    }

    /// Return true when tree contains only fully observed statistics writes
    fn stats_only_tree(&self, root: u32, members: &[u32], dirty_hit: bool) -> bool {
        !dirty_hit
            && self.fully_observed(root)
            && (self.stats_writers.contains(&root)
                || members.iter().any(|m| self.stats_writers.contains(m)))
    }

    fn forget_stats_writers(&mut self, members: &[u32]) {
        for m in members {
            self.stats_writers.remove(m);
        }
    }

    /// Return database for catalog writes that affect descriptors
    fn descriptor_touch_db(&self, record: &XLogRecord) -> Option<u32> {
        let db = catalog_write_db(record)?;
        let rel = record.blocks.first()?.header.location.rel;
        (!self.tracker.is_opaque_catalog(rel)).then_some(db)
    }

    /// Check whether record belongs to a configured database
    fn is_target_db(&self, db: u32) -> bool {
        self.targets.contains(&db)
    }

    /// Invalidation-message scope: accept db in {0, followed}. PG uses
    /// `dbId == 0` for shared relations and whole-relcache scope
    /// (`src/include/storage/sinval.h`). An unwired filter proves nothing,
    /// so it admits nothing: shared scope is only shared relative to a
    /// followed database
    fn is_target_or_shared(&self, db: u32) -> bool {
        !self.targets.is_empty() && (db == 0 || self.targets.contains(&db))
    }

    pub fn rmgr_label(record: &XLogRecord) -> String {
        rmgr_label(record.header.resource_manager_id)
    }
}

impl Default for Filter {
    fn default() -> Self {
        Self::new()
    }
}

fn created_database(record: &XLogRecord) -> Option<u32> {
    if record.header.resource_manager_id != RmId::Dbase as u8 {
        return None;
    }
    let op = record.header.info & 0xF0;
    if op != main_data::XLOG_DBASE_CREATE_FILE_COPY && op != main_data::XLOG_DBASE_CREATE_WAL_LOG {
        return None;
    }
    let db = record.main_data.get(..4)?;
    Some(u32::from_le_bytes(db.try_into().ok()?))
}

/// `ALTER DATABASE SET TABLESPACE` copy, a database copied onto itself
fn moved_database(record: &XLogRecord) -> Option<main_data::DbaseFileCopy> {
    if record.header.resource_manager_id != RmId::Dbase as u8
        || record.header.info & 0xF0 != main_data::XLOG_DBASE_CREATE_FILE_COPY
    {
        return None;
    }
    let copy = main_data::parse_xl_dbase_create_file_copy(&record.main_data)?;
    (copy.src_db_id == copy.db_id).then_some(copy)
}

fn is_index_rmgr(rm: u8) -> bool {
    [
        RmId::Btree,
        RmId::Hash,
        RmId::Gin,
        RmId::Gist,
        RmId::Spgist,
        RmId::Brin,
        RmId::Generic,
    ]
    .into_iter()
    .any(|id| id as u8 == rm)
}

fn any_block_is_catalog(tracker: &CatalogTracker, blocks: &[XLogRecordBlock]) -> bool {
    blocks
        .iter()
        .any(|b| tracker.is_catalog(b.header.location.rel))
}

/// Catalog pages take physical writes from any backend — opportunistic
/// prune during a scan (PG `src/backend/access/heap/pruneheap.c`), tuple
/// locks, vacuum inplace stats — all stamped with the writer's xid and none
/// a logical catalog change. Only row mutations prove DDL; everything else
/// still routes ToShadow but must not dirty the writer's tree (a user xact
/// pruning a pg_class page would fence its own rows). Non-heap rmgrs
/// (catalog index writes) never dirty: their logical counterpart is the
/// heap record beside them
/// Database of a direct catalog write: block 0's locator, which PG stamps
/// with the writing backend's database (`0` for shared catalogs). A record
/// with no block reference proves no database and never dirties
fn catalog_write_db(record: &XLogRecord) -> Option<u32> {
    if !catalog_mutation(record) {
        return None;
    }
    Some(record.blocks.first()?.header.location.rel.db_node)
}

fn catalog_mutation(record: &XLogRecord) -> bool {
    use crate::decode::heap_decoder::{
        XLOG_HEAP_DELETE, XLOG_HEAP_HOT_UPDATE, XLOG_HEAP_INSERT, XLOG_HEAP_OPMASK,
        XLOG_HEAP_UPDATE, XLOG_HEAP2_MULTI_INSERT,
    };
    let op = record.header.info & XLOG_HEAP_OPMASK;
    let rm = record.header.resource_manager_id;
    if rm == RmId::Heap as u8 {
        matches!(
            op,
            XLOG_HEAP_INSERT | XLOG_HEAP_DELETE | XLOG_HEAP_UPDATE | XLOG_HEAP_HOT_UPDATE
        )
    } else {
        rm == RmId::Heap2 as u8 && op == XLOG_HEAP2_MULTI_INSERT
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::filter::catalog_tracker::test_rfn;
    use walrus::pg::walparser::{
        BlockLocation, RelFileNode, RmId, XLogRecordBlockHeader, XLogRecordHeader,
    };

    /// Followed database in these tests; 6 is the foreign one
    const TARGET_DB: u32 = 5;

    impl Filter {
        fn decide(&mut self, record: &XLogRecord) -> Route {
            self.decide_record(record, 0, 0xD116).unwrap().route
        }
    }

    /// Live wiring: the followed database is set before the first record
    fn target_filter() -> Filter {
        let mut f = Filter::new();
        f.set_target_db(TARGET_DB);
        f
    }

    /// Shadow receives chunk WAL while decoder emits row
    #[test]
    fn user_records_reach_both_sides_under_shadow_toast() {
        let mut f = target_filter();
        let user = rec(RmId::Heap, &[(TARGET_DB, 16500)]);
        assert_eq!(f.decide(&user), Route::ToDecoder, "off by default");
        assert!(f.shadow_rels().is_none());

        f.keep_user_rels([test_rfn(TARGET_DB, 16500)].into_iter().collect(), 0);
        assert_eq!(f.decide(&user), Route::ToBoth);
        // Listed relations only, keyed by database
        assert_eq!(
            f.decide(&rec(RmId::Heap, &[(TARGET_DB, 16501)])),
            Route::ToDecoder
        );
        assert_eq!(f.decide(&rec(RmId::Heap, &[(6, 16500)])), Route::ToDecoder);

        // Preserve existing route for catalog and special records
        assert_eq!(
            f.decide(&rec(RmId::Heap, &[(TARGET_DB, 1259)])),
            Route::ToShadow
        );
        assert_eq!(f.decide(&rec(RmId::Clog, &[])), Route::ToShadow);
    }

    /// Admit main-fork relations created while shadow is replaying WAL
    #[test]
    fn smgr_create_admits_relation_for_shadow() {
        let heap = |db, rel| rec(RmId::Heap, &[(db, rel)]);
        let mut f = target_filter();
        f.keep_user_rels(HashSet::default(), 10);
        assert_eq!(f.decide(&heap(TARGET_DB, 24000)), Route::ToDecoder);
        f.decide_record(&smgr_create(TARGET_DB, 24000, 0), 10, 0xD116)
            .unwrap();
        assert_eq!(
            f.decide_record(&heap(TARGET_DB, 24000), 10, 0xD116)
                .unwrap()
                .route,
            Route::ToBoth
        );

        // Created before shadow's recovery started: shadow has no file
        f.decide_record(&smgr_create(TARGET_DB, 23999, 0), 9, 0xD116)
            .unwrap();
        assert_eq!(f.decide(&heap(TARGET_DB, 23999)), Route::ToDecoder);

        // Init fork is not main storage
        f.decide_record(&smgr_create(TARGET_DB, 24001, 1), 11, 0xD116)
            .unwrap();
        assert_eq!(f.decide(&heap(TARGET_DB, 24001)), Route::ToDecoder);

        // Foreign database serves no value read
        f.decide_record(&smgr_create(FOREIGN_DB, 24002, 0), 12, 0xD116)
            .unwrap();
        assert_eq!(f.decide(&heap(FOREIGN_DB, 24002)), Route::ToDecoder);

        // Offline filter has no followed database and admits every one
        let mut offline = Filter::new();
        offline.keep_user_rels(HashSet::default(), 0);
        offline
            .decide_record(&smgr_create(FOREIGN_DB, 24002, 0), 12, 0xD116)
            .unwrap();
        assert_eq!(
            offline
                .decide_record(&heap(FOREIGN_DB, 24002), 12, 0xD116)
                .unwrap()
                .route,
            Route::ToBoth
        );

        // Off: creation changes nothing
        let mut off = target_filter();
        off.decide_record(&smgr_create(TARGET_DB, 24000, 0), 10, 0xD116)
            .unwrap();
        assert!(off.shadow_rels().is_none());
        assert_eq!(off.decide(&heap(TARGET_DB, 24000)), Route::ToDecoder);
    }

    #[tokio::test]
    async fn resume_uses_durable_routes_and_creation_lsn() {
        let tmp = tempfile::tempdir().unwrap();
        let mut bootstrap = target_filter();
        bootstrap.keep_user_rels([test_rfn(TARGET_DB, 17000)].into_iter().collect(), 100);
        bootstrap.persist_shadow_rels(tmp.path()).await.unwrap();
        bootstrap
            .decide_record(&smgr_create(TARGET_DB, 24000, 0), 120, 0xD116)
            .unwrap();
        bootstrap.flush_shadow_rels().await.unwrap();

        // SMGR redo can recreate storage for a heap omitted from backup
        let base = tmp.path().join("base/5");
        tokio::fs::create_dir_all(&base).await.unwrap();
        tokio::fs::write(base.join("16456"), []).await.unwrap();
        let mut resumed = target_filter();
        resumed.load_shadow_rels(tmp.path()).await.unwrap();
        for (rel, lsn, expected) in [
            (17000, 90, Route::ToBoth),
            (16456, 110, Route::ToDecoder),
            (24000, 119, Route::ToDecoder),
            (24000, 120, Route::ToBoth),
        ] {
            let record = rec(RmId::Heap, &[(TARGET_DB, rel)]);
            assert_eq!(
                resumed.decide_record(&record, lsn, 0xD116).unwrap().route,
                expected
            );
        }
        resumed
            .decide_record(&smgr_create(TARGET_DB, 16456, 0), 99, 0xD116)
            .unwrap();
        assert!(
            !resumed
                .shadow_rels()
                .unwrap()
                .contains(&test_rfn(TARGET_DB, 16456))
        );
        resumed
            .decide_record(&smgr_create(TARGET_DB, 25000, 0), 130, 0xD116)
            .unwrap();
        resumed.flush_shadow_rels().await.unwrap();
        let mut again = target_filter();
        again.load_shadow_rels(tmp.path()).await.unwrap();
        assert!(
            again
                .shadow_rels()
                .unwrap()
                .contains(&test_rfn(TARGET_DB, 25000))
        );
    }

    /// Keep `ToBoth` records unchanged so shadow receives original bytes
    #[test]
    fn to_both_counts_as_kept_not_dropped() {
        let mut stats = FilterStats::default();
        stats.record(Class::User, Route::ToBoth, 64);
        assert_eq!((stats.kept, stats.dropped), (1, 0));
        assert_eq!(stats.kept_bytes, 64);
        assert_eq!(stats.kept_user, 1);

        let mut dropped = FilterStats::default();
        dropped.record(Class::User, Route::ToDecoder, 64);
        assert_eq!((dropped.kept, dropped.dropped), (0, 1));
    }

    /// A record with no block refs whose relation resolves to a user relation
    /// takes the same route as one that names it in a block
    #[test]
    fn empty_class_user_relation_follows_the_setting() {
        let mut f = target_filter();
        let mut r = rec(RmId::Btree, &[]);
        r.header.info = main_data::XLOG_BTREE_REUSE_PAGE;
        let mut md = Vec::new();
        md.extend_from_slice(&1663u32.to_le_bytes());
        md.extend_from_slice(&TARGET_DB.to_le_bytes());
        md.extend_from_slice(&16500u32.to_le_bytes());
        md.extend_from_slice(&0u32.to_le_bytes());
        md.extend_from_slice(&0u64.to_le_bytes());
        md.push(0);
        r.main_data = md.into();
        assert_eq!(f.decide(&r), Route::ToDecoder);
        f.keep_user_rels([test_rfn(TARGET_DB, 16500)].into_iter().collect(), 0);
        assert_eq!(f.decide(&r), Route::ToBoth);
    }

    fn rec(rm: RmId, rels: &[(u32, u32)]) -> XLogRecord<'static> {
        XLogRecord {
            header: XLogRecordHeader {
                resource_manager_id: rm as u8,
                total_record_length: 64,
                ..Default::default()
            },
            blocks: rels
                .iter()
                .map(|&(db, rel)| XLogRecordBlock {
                    header: XLogRecordBlockHeader {
                        location: BlockLocation {
                            rel: test_rfn(db, rel),
                            block_no: 0,
                        },
                        ..Default::default()
                    },
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        }
    }

    #[test]
    fn catalog_record_is_kept() {
        let mut f = target_filter();
        let r = rec(RmId::Heap, &[(5, 1259)]);
        assert_eq!(f.decide(&r), Route::ToShadow);
    }

    #[test]
    fn user_record_is_dropped() {
        let mut f = target_filter();
        let r = rec(RmId::Heap, &[(5, 20000)]);
        assert_eq!(f.decide(&r), Route::ToDecoder);
    }

    #[test]
    fn dropped_index_record_lands_in_skip_ledger() {
        use crate::decode::decoder_sink::SkipKey;
        let mut f = target_filter();
        let stats = Arc::new(DecoderStats::default());
        stats
            .attribute_skips
            .store(true, std::sync::atomic::Ordering::Relaxed);
        f.set_skip_stats(stats.clone());
        assert_eq!(f.decide(&rec(RmId::Btree, &[(5, 20001)])), Route::ToDecoder);
        assert_eq!(f.decide(&rec(RmId::Btree, &[(5, 20001)])), Route::ToDecoder);
        assert_eq!(f.decide(&rec(RmId::Heap, &[(5, 20000)])), Route::ToDecoder);
        assert_eq!(f.decide(&rec(RmId::Btree, &[(5, 1259)])), Route::ToShadow);
        // Blockless REUSE_PAGE names its index in main data
        let mut reuse = rec(RmId::Btree, &[]);
        reuse.header.info = main_data::XLOG_BTREE_REUSE_PAGE;
        let locator = [1663u32, 5, 20002].map(u32::to_le_bytes).concat();
        reuse.main_data = std::borrow::Cow::Owned([&locator[..], &[0; 13]].concat());
        assert_eq!(f.decide(&reuse), Route::ToDecoder);
        let key = |rel_node| SkipKey {
            db_oid: 5,
            rel_node,
            op: "btree",
            reason: SkipReason::IndexDropped,
        };
        let mut skipped = stats.skipped_by_rel.snapshot();
        skipped.sort_by_key(|(k, _)| k.rel_node);
        assert_eq!(skipped, vec![(key(20001), 2), (key(20002), 1)]);
    }

    #[test]
    fn special_rmgr_is_kept() {
        let mut f = target_filter();
        let r = rec(RmId::Clog, &[]);
        assert_eq!(f.decide(&r), Route::ToShadow);
    }

    #[test]
    fn empty_unknown_is_kept_safe_default() {
        let mut f = target_filter();
        let r = rec(RmId::Heap, &[]);
        assert_eq!(f.decide(&r), Route::ToShadow);
    }

    #[test]
    fn tracker_promotes_user_to_catalog_post_relmap() {
        let mut f = target_filter();
        // Learned mapping: catalog on db 5 rewritten to filenode 50000.
        f.tracker.add(test_rfn(5, 50000));
        let r = rec(RmId::Heap, &[(5, 50000)]);
        assert_eq!(f.decide(&r), Route::ToShadow);
    }

    #[test]
    fn empty_class_with_known_relation_is_classified_against_tracker() {
        use crate::filter::main_data::XLOG_HEAP2_NEW_CID;
        // XLOG_HEAP2_NEW_CID carries a locator in main_data (Class::Empty).
        // Catalog filenode (oid < 16384) → Keep; user filenode → Drop.
        fn new_cid_main_data(db: u32, rel: u32) -> Vec<u8> {
            let mut md = Vec::with_capacity(34);
            md.extend_from_slice(&100u32.to_le_bytes()); // top_xid
            md.extend_from_slice(&1u32.to_le_bytes()); // cmin
            md.extend_from_slice(&2u32.to_le_bytes()); // cmax
            md.extend_from_slice(&0u32.to_le_bytes()); // combocid
            md.extend_from_slice(&1663u32.to_le_bytes()); // spc
            md.extend_from_slice(&db.to_le_bytes());
            md.extend_from_slice(&rel.to_le_bytes());
            md.extend_from_slice(&[0u8; 6]); // target_tid
            md
        }
        fn new_cid_record(db: u32, rel: u32) -> XLogRecord<'static> {
            XLogRecord {
                header: walrus::pg::walparser::XLogRecordHeader {
                    resource_manager_id: RmId::Heap2 as u8,
                    info: XLOG_HEAP2_NEW_CID,
                    total_record_length: 64,
                    ..Default::default()
                },
                main_data: std::borrow::Cow::Owned(new_cid_main_data(db, rel)),
                ..Default::default()
            }
        }
        let mut f = target_filter();
        // catalog filenode (1259 = pg_class) → Keep
        assert_eq!(f.decide(&new_cid_record(5, 1259)), Route::ToShadow);
        // user filenode → Drop
        assert_eq!(f.decide(&new_cid_record(5, 20000)), Route::ToDecoder);
    }

    #[test]
    fn default_matches_new_and_rmgr_label_round_trips() {
        let _: Filter = Filter::default();
        let r = rec(RmId::Heap, &[]);
        let label = Filter::rmgr_label(&r);
        assert!(!label.is_empty());
    }

    #[test]
    fn stats_track_kept_dropped() {
        let mut f = target_filter();
        f.decide(&rec(RmId::Heap, &[(5, 1259)]));
        f.decide(&rec(RmId::Heap, &[(5, 20000)]));
        f.decide(&rec(RmId::Heap, &[(5, 20001)]));
        assert_eq!(f.stats.kept, 1);
        assert_eq!(f.stats.dropped, 2);
    }

    fn rec_with_xid(rm: RmId, rels: &[(u32, u32)], xid: u32) -> XLogRecord<'static> {
        let mut r = rec(rm, rels);
        r.header.xact_id = xid;
        r
    }

    /// `xl_xact_commit` / `xl_xact_abort` main_data: xact_time, then
    /// optional xinfo + subxact / inval / twophase sections. Invals encode
    /// as 16-byte `SharedInvalidationMessage`s: `(id, dbId, relId)`.
    fn xact_end_full(
        op: u8,
        xid: u32,
        subxacts: &[u32],
        invals: &[(i8, u32, u32)],
        twophase: Option<u32>,
    ) -> XLogRecord<'static> {
        let mut info = op;
        let mut md: Vec<u8> = 0i64.to_le_bytes().to_vec();
        if !subxacts.is_empty() || twophase.is_some() || !invals.is_empty() {
            info |= XLOG_XACT_HAS_INFO;
            let mut xinfo = 0u32;
            if !subxacts.is_empty() {
                xinfo |= 1 << 1; // XACT_XINFO_HAS_SUBXACTS
            }
            if !invals.is_empty() {
                xinfo |= 1 << 3; // XACT_XINFO_HAS_INVALS
            }
            if twophase.is_some() {
                xinfo |= 1 << 4; // XACT_XINFO_HAS_TWOPHASE
            }
            md.extend_from_slice(&xinfo.to_le_bytes());
            if !subxacts.is_empty() {
                md.extend_from_slice(&(subxacts.len() as i32).to_le_bytes());
                for x in subxacts {
                    md.extend_from_slice(&x.to_le_bytes());
                }
            }
            if !invals.is_empty() {
                md.extend_from_slice(&(invals.len() as i32).to_le_bytes());
                for &(id, db, rel) in invals {
                    let mut msg = [0u8; 16];
                    msg[0] = id as u8;
                    msg[4..8].copy_from_slice(&db.to_le_bytes());
                    msg[8..12].copy_from_slice(&rel.to_le_bytes());
                    md.extend_from_slice(&msg);
                }
            }
            if let Some(x) = twophase {
                md.extend_from_slice(&x.to_le_bytes());
            }
        }
        let mut r = rec_with_xid(RmId::Xact, &[], xid);
        r.header.info = info;
        r.main_data = std::borrow::Cow::Owned(md);
        r
    }

    fn xact_end(op: u8, xid: u32, subxacts: &[u32], twophase: Option<u32>) -> XLogRecord<'static> {
        xact_end_full(op, xid, subxacts, &[], twophase)
    }

    use crate::decode::wal_xact::XLOG_XACT_HAS_INFO;

    #[test]
    fn catalog_commit_is_boundary_dml_commit_is_not() {
        let mut f = target_filter();
        f.decide_record(&rec_with_xid(RmId::Heap, &[(5, 1259)], 7), 0, 0xD116)
            .unwrap();
        f.decide_record(&rec_with_xid(RmId::Heap, &[(5, 20000)], 8), 0, 0xD116)
            .unwrap();
        // DML-only xid 8 commit: never parks
        let v = f
            .decide_record(&xact_end(XLOG_XACT_COMMIT, 8, &[], None), 0, 0xD116)
            .unwrap();
        assert!(v.boundary.is_none());
        // Catalog-dirty xid 7 commit: boundary, drained after
        let v = f
            .decide_record(&xact_end(XLOG_XACT_COMMIT, 7, &[], None), 0, 0xD116)
            .unwrap();
        assert!(v.boundary.is_some());
        let v = f
            .decide_record(&xact_end(XLOG_XACT_COMMIT, 7, &[], None), 0, 0xD116)
            .unwrap();
        assert!(v.boundary.is_none(), "dirty mark consumed once");
    }

    #[test]
    fn last_commit_ts_tracks_newest_commit_only() {
        let at = |op, xid, ts: i64| {
            let mut r = xact_end(op, xid, &[], None);
            r.main_data.to_mut()[..8].copy_from_slice(&ts.to_le_bytes());
            r
        };
        let mut f = target_filter();
        assert_eq!(f.stats().last_commit_ts, None);
        f.decide_record(&at(XLOG_XACT_ABORT, 6, 100), 0, 0xD116)
            .unwrap();
        assert_eq!(f.stats().last_commit_ts, None);
        f.decide_record(&at(XLOG_XACT_COMMIT, 7, 300), 0, 0xD116)
            .unwrap();
        // Backends stamp xact_time before inserting WAL, so commits can land out of order
        f.decide_record(&at(XLOG_XACT_COMMIT, 8, 200), 0, 0xD116)
            .unwrap();
        assert_eq!(f.stats().last_commit_ts, Some(300));
    }

    #[test]
    fn abort_clears_dirty_without_boundary() {
        let mut f = target_filter();
        f.decide_record(&rec_with_xid(RmId::Heap, &[(5, 1259)], 7), 0, 0xD116)
            .unwrap();
        let v = f
            .decide_record(&xact_end(XLOG_XACT_ABORT, 7, &[], None), 0, 0xD116)
            .unwrap();
        assert!(v.boundary.is_none(), "rolled-back DDL never holds");
        let v = f
            .decide_record(&xact_end(XLOG_XACT_COMMIT, 7, &[], None), 0, 0xD116)
            .unwrap();
        assert!(v.boundary.is_none(), "abort drained the mark");
    }

    #[test]
    fn subxact_catalog_write_marks_top_commit() {
        let mut f = target_filter();
        // DDL under savepoint: catalog record carries subxid 101
        f.decide_record(&rec_with_xid(RmId::Heap, &[(5, 1259)], 101), 0, 0xD116)
            .unwrap();
        let v = f
            .decide_record(
                &xact_end(XLOG_XACT_COMMIT, 100, &[101, 102], None),
                0,
                0xD116,
            )
            .unwrap();
        assert!(v.boundary.is_some());
    }

    #[test]
    fn defer_flag_tracks_dirty_tree() {
        let mut f = target_filter();
        f.decide_record(&rec_with_xid(RmId::Heap, &[(5, 1259)], 7), 100, 0xD116)
            .unwrap();
        let user = |f: &mut Filter, xid| {
            f.decide_record(&rec_with_xid(RmId::Heap, &[(5, 20000)], xid), 110, 0xD116)
                .unwrap()
        };
        assert!(user(&mut f, 7).defer_catalog_decode, "post-touch user row");
        assert!(!user(&mut f, 8).defer_catalog_decode, "interleaved xid");
        f.decide_record(&xact_end(XLOG_XACT_COMMIT, 7, &[], None), 200, 0xD116)
            .unwrap();
        assert!(!user(&mut f, 7).defer_catalog_decode, "commit clears");
    }

    #[test]
    fn inline_toplevel_defers_whole_tree_until_subxact_abort() {
        let mut f = target_filter();
        // Subxact's catalog write carries its top inline (logical WAL)
        let mut ddl = rec_with_xid(RmId::Heap, &[(5, 1259)], 101);
        ddl.toplevel_xid = 100;
        f.decide_record(&ddl, 100, 0xD116).unwrap();
        let user = |f: &mut Filter, xid| {
            f.decide_record(&rec_with_xid(RmId::Heap, &[(5, 20000)], xid), 110, 0xD116)
                .unwrap()
                .defer_catalog_decode
        };
        assert!(user(&mut f, 100), "top defers via dirty child");
        assert!(user(&mut f, 101));
        // ROLLBACK TO SAVEPOINT drops the child's dirt, top runs clean
        f.decide_record(&xact_end(XLOG_XACT_ABORT, 101, &[], None), 150, 0xD116)
            .unwrap();
        assert!(!user(&mut f, 100), "subxact abort clears its subtree");
        let v = f
            .decide_record(&xact_end(XLOG_XACT_COMMIT, 100, &[], None), 200, 0xD116)
            .unwrap();
        assert!(v.boundary.is_none(), "aborted child never bounds");
    }

    #[test]
    fn catalog_page_maintenance_never_dirties() {
        use crate::decode::heap_decoder::{XLOG_HEAP_INPLACE, XLOG_HEAP_LOCK};
        let mut f = target_filter();
        let user = |f: &mut Filter, xid| {
            f.decide_record(&rec_with_xid(RmId::Heap, &[(5, 20000)], xid), 110, 0xD116)
                .unwrap()
        };
        // Opportunistic prune on a pg_class page carries the scanning
        // xact's xid (PRUNE_ON_ACCESS = 0x10 on PG 17)
        let mut prune = rec_with_xid(RmId::Heap2, &[(5, 1259)], 7);
        prune.header.info = 0x10;
        assert_eq!(
            f.decide_record(&prune, 100, 0xD116).unwrap().route,
            Route::ToShadow,
            "maintenance still routes to shadow"
        );
        assert!(
            !user(&mut f, 7).defer_catalog_decode,
            "prune must not fence the pruner's own rows"
        );
        let v = f
            .decide_record(&xact_end(XLOG_XACT_COMMIT, 7, &[], None), 200, 0xD116)
            .unwrap();
        assert!(v.boundary.is_none(), "prune-only commit never bounds");
        // Tuple lock and vacuum inplace stats: same treatment
        for info in [XLOG_HEAP_LOCK, XLOG_HEAP_INPLACE] {
            let mut r = rec_with_xid(RmId::Heap, &[(5, 1259)], 8);
            r.header.info = info;
            f.decide_record(&r, 300, 0xD116).unwrap();
        }
        assert!(!user(&mut f, 8).defer_catalog_decode);
        // Real mutation still dirties
        f.decide_record(&rec_with_xid(RmId::Heap, &[(5, 1259)], 9), 400, 0xD116)
            .unwrap();
        assert!(user(&mut f, 9).defer_catalog_decode);
    }

    /// `xl_xact_assignment`: `(u32 xtop, i32 nsubxacts, subxids…)`
    fn xact_assignment(top: u32, subs: &[u32]) -> XLogRecord<'static> {
        let mut md = top.to_le_bytes().to_vec();
        md.extend_from_slice(&(subs.len() as i32).to_le_bytes());
        for s in subs {
            md.extend_from_slice(&s.to_le_bytes());
        }
        let mut r = rec_with_xid(RmId::Xact, &[], subs.first().copied().unwrap_or(0));
        r.header.info = XLOG_XACT_ASSIGNMENT;
        r.main_data = std::borrow::Cow::Owned(md);
        r
    }

    #[test]
    fn assignment_merges_retained_child_state() {
        let mut f = target_filter();
        // Child dirties without inline toplevel (replica-level WAL shape)
        f.decide_record(&rec_with_xid(RmId::Heap, &[(5, 1259)], 101), 100, 0xD116)
            .unwrap();
        let user = |f: &mut Filter, xid| {
            f.decide_record(&rec_with_xid(RmId::Heap, &[(5, 20000)], xid), 110, 0xD116)
                .unwrap()
                .defer_catalog_decode
        };
        assert!(user(&mut f, 101), "child defers after own touch");
        assert!(!user(&mut f, 100), "top unknown until assignment");
        f.decide_record(&xact_assignment(100, &[101, 102]), 120, 0xD116)
            .unwrap();
        assert!(user(&mut f, 100), "assignment merges retained state");
        assert!(user(&mut f, 102), "assigned sibling shares the tree");
        let v = f
            .decide_record(
                &xact_end(XLOG_XACT_COMMIT, 100, &[101, 102], None),
                200,
                0xD116,
            )
            .unwrap();
        assert!(v.boundary.is_some());
        assert!(!user(&mut f, 100), "commit clears the tree");
    }

    #[test]
    fn malformed_assignment_poisons() {
        let mut f = target_filter();
        let mut r = xact_assignment(100, &[101]);
        // Claim two subxids, carry one
        r.main_data.to_mut()[4..8].copy_from_slice(&2i32.to_le_bytes());
        assert!(f.decide_record(&r, 150, 0xD116).is_err());
    }

    #[test]
    fn commit_prepared_matches_prepared_xid() {
        let mut f = target_filter();
        f.decide_record(&rec_with_xid(RmId::Heap, &[(5, 1259)], 300), 0, 0xD116)
            .unwrap();
        // COMMIT PREPARED: header xid differs, prepared xid in payload
        let v = f
            .decide_record(
                &xact_end(XLOG_XACT_COMMIT_PREPARED, 0, &[], Some(300)),
                0,
                0xD116,
            )
            .unwrap();
        assert!(v.boundary.is_some());
    }

    #[test]
    fn relmap_update_marks_writing_xid() {
        use crate::filter::catalog_tracker::test_relmap_record as relmap;
        let mut f = target_filter();
        let mut r = relmap(5, &[(1259, 50000)]);
        r.header.xact_id = 9;
        f.decide_record(&r, 0, 0xD116).unwrap();
        let v = f
            .decide_record(&xact_end(XLOG_XACT_COMMIT, 9, &[], None), 0, 0xD116)
            .unwrap();
        assert!(
            v.boundary.is_some(),
            "VACUUM FULL relmap write holds at commit"
        );
    }

    #[test]
    fn empty_safe_default_route_does_not_dirty() {
        let mut f = target_filter();
        // Class::Empty, unrecognised main_data → ToShadow safe default
        let r = rec_with_xid(RmId::Heap, &[], 7);
        assert_eq!(
            f.decide_record(&r, 0, 0xD116).unwrap().route,
            Route::ToShadow
        );
        let v = f
            .decide_record(&xact_end(XLOG_XACT_COMMIT, 7, &[], None), 0, 0xD116)
            .unwrap();
        assert!(
            v.boundary.is_none(),
            "safe-default keep is not a catalog touch"
        );
    }

    #[test]
    fn tracker_promoted_user_record_dirties() {
        let mut f = target_filter();
        f.tracker.add(test_rfn(5, 50000)); // rotated mapped catalog above 16384
        f.decide_record(&rec_with_xid(RmId::Heap, &[(5, 50000)], 7), 0, 0xD116)
            .unwrap();
        let v = f
            .decide_record(&xact_end(XLOG_XACT_COMMIT, 7, &[], None), 0, 0xD116)
            .unwrap();
        assert!(v.boundary.is_some());
    }

    #[test]
    fn boundary_merges_inval_oids_and_first_touch() {
        let mut f = target_filter();
        f.decide_record(&rec_with_xid(RmId::Heap, &[(5, 1259)], 7), 100, 0xD116)
            .unwrap();
        // Commit carries relcache invals: local user rel + skippable ids
        let commit = xact_end_full(
            XLOG_XACT_COMMIT,
            7,
            &[],
            &[
                (7, 5, 0),      // catcache: skip
                (-2, 5, 16400), // relcache, local user rel
                (-2, 5, 1259),  // relcache on a catalog oid: filtered
                (-3, 5, 16400), // smgr: skip
                (-6, 5, 16400), // relsync (PG 18): skip
            ],
            None,
        );
        let v = f.decide_record(&commit, 200, 0xD116).unwrap();
        let b = v.boundary.expect("boundary");
        assert_eq!(b.drain_xid, 7);
        assert_eq!(b.tree_first_touch, 100);
        assert!(!b.capture_all);
        assert_eq!(b.oids.len(), 1);
        assert_eq!(b.oids[0].oid, 16400);
        assert_eq!(b.oids[0].pg_class_touch, None, "inval-sourced oid");
    }

    /// Build a running-xacts record
    fn running_xacts_rec(next_xid: u32) -> XLogRecord<'static> {
        let mut md = vec![0u8; 24];
        md[12..16].copy_from_slice(&next_xid.to_le_bytes());
        let mut r = rec(RmId::Standby, &[]);
        r.header.info = main_data::XLOG_RUNNING_XACTS;
        r.main_data = std::borrow::Cow::Owned(md);
        r
    }

    #[test]
    fn running_xacts_feed_horizon_pin() {
        let mut f = target_filter();
        f.set_horizon_pin(HorizonPin::seed(900, 500, None, None));
        let mut r = running_xacts_rec(800);
        r.main_data.to_mut()[16..20].copy_from_slice(&650u32.to_le_bytes());
        f.decide_record(&r, 10, 0xD116).unwrap();
        assert_eq!(f.horizon_pin_mut().unwrap().advance(10), 650);
    }

    /// Build an in-place pg_class statistics write
    fn pg_class_inplace(xid: u32) -> XLogRecord<'static> {
        let mut r = rec_with_xid(RmId::Heap, &[(5, 1259)], xid);
        r.header.info = XLOG_HEAP_INPLACE;
        r
    }

    /// Persist statistics-only commits for replay after observation state resets
    #[test]
    fn analyze_commit_retains_empty_boundary() {
        let mut f = target_filter();
        f.decide_record(&running_xacts_rec(700), 10, 0xD116)
            .unwrap();
        f.decide_record(&rec_with_xid(RmId::Heap, &[(5, 2619)], 746), 100, 0xD116)
            .unwrap();
        f.decide_record(&pg_class_inplace(746), 110, 0xD116)
            .unwrap();
        let invals = xact_invals_rec(746, &[(-2, 5, 16384), (-2, 5, 16389)]);
        assert!(
            f.decide_record(&invals, 120, 0xD116)
                .unwrap()
                .boundary
                .is_none(),
            "command boundary for a statistics-only transaction",
        );
        let commit = xact_end_full(
            XLOG_XACT_COMMIT,
            746,
            &[],
            &[(-2, 5, 16384), (-2, 5, 16389)],
            None,
        );
        let boundary = f
            .decide_record(&commit, 130, 0xD116)
            .unwrap()
            .boundary
            .unwrap();
        assert!(boundary.oids.is_empty());
        assert!(!boundary.capture_all);
        assert!(
            boundary.stats_only,
            "statistics-only commit should not wait for shadow replay"
        );
        assert_eq!(boundary.kind, BoundaryKind::Commit);

        let mut resumed = target_filter();
        resumed.observe_from_xid(900);
        resumed
            .decide_record(&pg_class_inplace(746), 110, 0xD116)
            .unwrap();
        resumed.decide_record(&invals, 120, 0xD116).unwrap();
        let replay = resumed
            .decide_record(&commit, 130, 0xD116)
            .unwrap()
            .boundary
            .unwrap();
        assert!(!replay.oids.is_empty());
        assert!(
            !replay.stats_only,
            "restart loses statistics-only evidence, so replay must use saved empty batch",
        );
        assert_eq!(boundary.drain_xid, replay.drain_xid);
    }

    #[test]
    fn analyze_before_the_running_xacts_watermark_keeps_its_boundary() {
        let mut f = target_filter();
        // Older transaction may have records before stream start
        f.decide_record(&running_xacts_rec(900), 10, 0xD116)
            .unwrap();
        f.decide_record(&rec_with_xid(RmId::Heap, &[(5, 2619)], 746), 100, 0xD116)
            .unwrap();
        f.decide_record(&pg_class_inplace(746), 110, 0xD116)
            .unwrap();
        let commit = xact_end_full(XLOG_XACT_COMMIT, 746, &[], &[(-2, 5, 16384)], None);
        let b = f
            .decide_record(&commit, 130, 0xD116)
            .unwrap()
            .boundary
            .expect("boundary");
        assert_eq!(b.oids[0].oid, 16384);
    }

    #[test]
    fn ddl_alongside_analyze_keeps_its_boundary() {
        let mut f = target_filter();
        f.decide_record(&running_xacts_rec(700), 10, 0xD116)
            .unwrap();
        // Keep boundary when DDL and ANALYZE share a transaction
        f.decide_record(&rec_with_xid(RmId::Heap, &[(5, 1249)], 746), 100, 0xD116)
            .unwrap();
        f.decide_record(&rec_with_xid(RmId::Heap, &[(5, 2619)], 746), 110, 0xD116)
            .unwrap();
        let commit = xact_end_full(XLOG_XACT_COMMIT, 746, &[], &[(-2, 5, 16384)], None);
        let b = f
            .decide_record(&commit, 130, 0xD116)
            .unwrap()
            .boundary
            .expect("boundary");
        assert_eq!(b.tree_first_touch, 100, "pg_attribute write dirtied first");
        assert_eq!(b.oids[0].oid, 16384);
    }

    #[test]
    fn statistics_writes_alone_never_dirty() {
        let mut f = target_filter();
        let stats = rec_with_xid(RmId::Heap, &[(5, 2619)], 7);
        assert_eq!(
            f.decide_record(&stats, 100, 0xD116).unwrap().route,
            Route::ToShadow,
            "statistics still replay on shadow",
        );
        let commit = xact_end(XLOG_XACT_COMMIT, 7, &[], None);
        assert!(
            f.decide_record(&commit, 200, 0xD116)
                .unwrap()
                .boundary
                .is_none(),
        );
    }

    #[test]
    fn inval_only_commit_is_boundary_defense() {
        let mut f = target_filter();
        // Dirty tracker saw nothing, but the commit proves catalog effects
        let commit = xact_end_full(XLOG_XACT_COMMIT, 9, &[], &[(-2, 5, 16500)], None);
        let v = f.decide_record(&commit, 300, 0xD116).unwrap();
        let b = v.boundary.expect("inval-only boundary");
        assert_eq!(b.tree_first_touch, 300, "commit lsn fallback");
        assert_eq!(b.oids[0].oid, 16500);
    }

    #[test]
    fn whole_relcache_inval_forces_capture_all() {
        let mut f = target_filter();
        let commit = xact_end_full(XLOG_XACT_COMMIT, 9, &[], &[(-2, 5, 0)], None);
        let v = f.decide_record(&commit, 300, 0xD116).unwrap();
        assert!(v.boundary.expect("boundary").capture_all);
    }

    #[test]
    fn pg_namespace_write_forces_capture_all() {
        let mut f = target_filter();
        // Namespace rename: pg_namespace heap write, zero relcache oids
        f.decide_record(&rec_with_xid(RmId::Heap, &[(5, 2615)], 7), 100, 0xD116)
            .unwrap();
        let v = f
            .decide_record(&xact_end(XLOG_XACT_COMMIT, 7, &[], None), 200, 0xD116)
            .unwrap();
        let b = v.boundary.expect("boundary");
        assert!(b.capture_all);
        assert!(b.oids.is_empty());
    }

    /// `xl_xact_invals`: `(i32 nmsgs, nmsgs × 16-byte msg)`, same message
    /// encoding as commit invals
    fn xact_invals_rec(xid: u32, invals: &[(i8, u32, u32)]) -> XLogRecord<'static> {
        let mut md = (invals.len() as i32).to_le_bytes().to_vec();
        for &(id, db, arg) in invals {
            let mut msg = [0u8; 16];
            msg[0] = id as u8;
            msg[4..8].copy_from_slice(&db.to_le_bytes());
            msg[8..12].copy_from_slice(&arg.to_le_bytes());
            md.extend_from_slice(&msg);
        }
        let mut r = rec_with_xid(RmId::Xact, &[], xid);
        r.header.info = XLOG_XACT_INVALIDATIONS;
        r.main_data = std::borrow::Cow::Owned(md);
        r
    }

    #[test]
    fn namespace_catcache_commit_is_capture_all_boundary() {
        let mut f = target_filter();
        // ALTER SCHEMA RENAME whose pg_namespace writes precede the resume
        // floor: commit carries only catcache invals (NAMESPACENAME = 35 on
        // PG 16-17)
        let commit = xact_end_full(XLOG_XACT_COMMIT, 9, &[], &[(35, 5, 0xBEEF)], None);
        let v = f.decide_record(&commit, 300, 0xD116).unwrap();
        let b = v.boundary.expect("namespace catcache boundary");
        assert!(b.capture_all);
        assert!(b.oids.is_empty());
        assert_eq!(b.tree_first_touch, 300, "commit lsn fallback");
    }

    #[test]
    fn namespace_catcache_ids_keyed_per_major() {
        let mut f = target_filter();
        // 35 is a different syscache on PG 18 (namespace ids shift to 37/38)
        let commit = xact_end_full(XLOG_XACT_COMMIT, 9, &[], &[(35, 5, 0)], None);
        assert!(
            f.decide_record(&commit, 300, 0xD118)
                .unwrap()
                .boundary
                .is_none()
        );
        let commit = xact_end_full(XLOG_XACT_COMMIT, 10, &[], &[(37, 5, 0)], None);
        let v = f.decide_record(&commit, 300, 0xD118).unwrap();
        assert!(v.boundary.expect("PG 18 namespace id").capture_all);
    }

    #[test]
    fn irrelevant_catcache_commit_is_not_boundary() {
        let mut f = target_filter();
        // STATRELATTINH (63): ANALYZE-rate churn must not bound
        let commit = xact_end_full(XLOG_XACT_COMMIT, 9, &[], &[(63, 5, 0xBEEF)], None);
        assert!(
            f.decide_record(&commit, 300, 0xD116)
                .unwrap()
                .boundary
                .is_none()
        );
    }

    #[test]
    fn unwired_filter_captures_nothing() {
        let mut f = Filter::new();
        // Mid-xact set mixing per-database, shared and whole-relcache scope
        let v = f
            .decide_record(
                &xact_invals_rec(7, &[(-2, 5, 16400), (-2, 0, 0), (35, 0, 0)]),
                150,
                0xD116,
            )
            .unwrap();
        assert!(v.boundary.is_none(), "no followed database to be in scope");
        let commit = xact_end_full(XLOG_XACT_COMMIT, 7, &[], &[(-2, 5, 16400)], None);
        let v = f.decide_record(&commit, 200, 0xD116).unwrap();
        assert!(v.boundary.is_none(), "unwired filter stays route-only");
        assert_eq!(v.route, Route::ToShadow, "routing stays database-blind");
    }

    #[test]
    fn namespace_catcache_foreign_db_filtered() {
        let mut f = target_filter();
        let commit = xact_end_full(XLOG_XACT_COMMIT, 9, &[], &[(35, 6, 0)], None);
        assert!(
            f.decide_record(&commit, 300, 0xD116)
                .unwrap()
                .boundary
                .is_none()
        );
    }

    #[test]
    fn catalog_inval_on_pg_namespace_forces_capture_all() {
        let mut f = target_filter();
        // VACUUM FULL pg_namespace: whole-catalog msg names catId directly
        let commit = xact_end_full(XLOG_XACT_COMMIT, 9, &[], &[(-1, 5, 2615)], None);
        let v = f.decide_record(&commit, 300, 0xD116).unwrap();
        assert!(v.boundary.expect("catalog inval boundary").capture_all);
        let commit = xact_end_full(XLOG_XACT_COMMIT, 10, &[], &[(-1, 5, 1259)], None);
        assert!(
            f.decide_record(&commit, 300, 0xD116)
                .unwrap()
                .boundary
                .is_none()
        );
    }

    #[test]
    fn midxact_invals_dirty_xid() {
        let mut f = target_filter();
        // Restart lost the pg_class write; command-end inval set re-dirties
        f.decide_record(&xact_invals_rec(7, &[(-2, 5, 16400)]), 150, 0xD116)
            .unwrap();
        let v = f
            .decide_record(&xact_end(XLOG_XACT_COMMIT, 7, &[], None), 200, 0xD116)
            .unwrap();
        let b = v.boundary.expect("boundary");
        assert_eq!(b.tree_first_touch, 150);
        assert!(!b.capture_all);
        assert_eq!(b.oids.len(), 1);
        assert_eq!(b.oids[0].oid, 16400);
        assert_eq!(b.oids[0].pg_class_touch, Some(150));
    }

    #[test]
    fn midxact_namespace_inval_forces_capture_all() {
        let mut f = target_filter();
        f.decide_record(&xact_invals_rec(7, &[(35, 5, 0xAB)]), 150, 0xD116)
            .unwrap();
        let v = f
            .decide_record(&xact_end(XLOG_XACT_COMMIT, 7, &[], None), 200, 0xD116)
            .unwrap();
        let b = v.boundary.expect("boundary");
        assert!(b.capture_all);
        assert_eq!(b.tree_first_touch, 150);
    }

    #[test]
    fn midxact_whole_relcache_flush_forces_capture_all() {
        let mut f = target_filter();
        f.decide_record(&xact_invals_rec(7, &[(-2, 5, 0)]), 150, 0xD116)
            .unwrap();
        let v = f
            .decide_record(&xact_end(XLOG_XACT_COMMIT, 7, &[], None), 200, 0xD116)
            .unwrap();
        assert!(v.boundary.expect("boundary").capture_all);
    }

    #[test]
    fn midxact_irrelevant_invals_do_not_dirty() {
        let mut f = target_filter();
        // Non-namespace catcache + relcache on a catalog oid: nothing to
        // capture, an entry would hold publication at commit for nothing
        f.decide_record(
            &xact_invals_rec(7, &[(63, 5, 0xAB), (-2, 5, 1259)]),
            150,
            0xD116,
        )
        .unwrap();
        let v = f
            .decide_record(&xact_end(XLOG_XACT_COMMIT, 7, &[], None), 200, 0xD116)
            .unwrap();
        assert!(v.boundary.is_none());
    }

    #[test]
    fn midxact_inval_foreign_db_filtered() {
        let mut f = target_filter();
        f.decide_record(
            &xact_invals_rec(7, &[(-2, 6, 16400), (35, 6, 0)]),
            150,
            0xD116,
        )
        .unwrap();
        let v = f
            .decide_record(&xact_end(XLOG_XACT_COMMIT, 7, &[], None), 200, 0xD116)
            .unwrap();
        assert!(v.boundary.is_none());
    }

    #[test]
    fn midxact_inval_abort_clears() {
        let mut f = target_filter();
        f.decide_record(&xact_invals_rec(7, &[(-2, 5, 16400)]), 150, 0xD116)
            .unwrap();
        let v = f
            .decide_record(&xact_end(XLOG_XACT_ABORT, 7, &[], None), 200, 0xD116)
            .unwrap();
        assert!(v.boundary.is_none());
        let v = f
            .decide_record(&xact_end(XLOG_XACT_COMMIT, 7, &[], None), 300, 0xD116)
            .unwrap();
        assert!(v.boundary.is_none(), "abort drained the mark");
    }

    #[test]
    fn midxact_inval_under_subxact_merges_at_top_commit() {
        let mut f = target_filter();
        f.decide_record(&xact_invals_rec(101, &[(-2, 5, 16400)]), 150, 0xD116)
            .unwrap();
        let v = f
            .decide_record(&xact_end(XLOG_XACT_COMMIT, 100, &[101], None), 200, 0xD116)
            .unwrap();
        assert_eq!(v.boundary.expect("boundary").oids[0].oid, 16400);
    }

    #[test]
    fn command_boundary_is_always_on_and_scopes_to_this_command_invals() {
        let mut f = target_filter();
        // Earlier command touched 16400; this one names 16500 only
        f.decide_record(&xact_invals_rec(7, &[(-2, 5, 16400)]), 150, 0xD116)
            .unwrap();
        let v = f
            .decide_record(&xact_invals_rec(7, &[(-2, 5, 16500)]), 250, 0xD116)
            .unwrap();
        let b = v.boundary.expect("command boundary");
        assert_eq!(b.kind, BoundaryKind::Command { writer_xid: 7 });
        assert_eq!(b.drain_xid, 7);
        assert_eq!(b.tree_first_touch, 150);
        let oids: Vec<u32> = b.oids.iter().map(|a| a.oid).collect();
        assert_eq!(oids, [16500], "a relation this command left alone");
        assert!(b.members.is_empty());
        // Commit still bounds, over the whole tree's oids
        let v = f
            .decide_record(&xact_end(XLOG_XACT_COMMIT, 7, &[], None), 300, 0xD116)
            .unwrap();
        let b = v.boundary.expect("commit boundary");
        assert_eq!(b.kind, BoundaryKind::Commit);
        assert_eq!(b.members, [7]);
        let oids: Vec<u32> = b.oids.iter().map(|a| a.oid).collect();
        assert_eq!(oids, [16400, 16500]);
    }

    #[test]
    fn command_boundary_under_subxact_names_the_known_root() {
        let mut f = target_filter();
        let mut sub = xact_invals_rec(101, &[(-2, 5, 16400)]);
        sub.toplevel_xid = 100;
        let v = f.decide_record(&sub, 150, 0xD116).unwrap();
        let b = v.boundary.expect("command boundary");
        assert_eq!(b.drain_xid, 100, "slots key under the tree root");
        assert_eq!(b.kind, BoundaryKind::Command { writer_xid: 101 });
    }

    #[test]
    fn capture_all_command_boundary_carries_the_flag() {
        let mut f = target_filter();
        let v = f
            .decide_record(&xact_invals_rec(7, &[(-2, 5, 0)]), 150, 0xD116)
            .unwrap();
        let b = v.boundary.expect("command boundary");
        assert!(b.capture_all, "whole-relcache flush names no relations");
        assert!(b.oids.is_empty());
    }

    #[test]
    fn abort_names_the_dirty_tree_for_pending_drop() {
        let mut f = target_filter();
        let mut sub = xact_invals_rec(101, &[(-2, 5, 16400)]);
        sub.toplevel_xid = 100;
        f.decide_record(&sub, 150, 0xD116).unwrap();
        // ROLLBACK TO SAVEPOINT: the subxact alone
        let v = f
            .decide_record(&xact_end(XLOG_XACT_ABORT, 101, &[], None), 200, 0xD116)
            .unwrap();
        let members = v.aborted_tree.expect("aborted members");
        assert_eq!(*members, [101]);
        // Clean tree: nothing speculative to drop
        let v = f
            .decide_record(&xact_end(XLOG_XACT_ABORT, 900, &[], None), 300, 0xD116)
            .unwrap();
        assert!(v.aborted_tree.is_none());
    }

    #[test]
    fn malformed_midxact_inval_record_poisons() {
        let mut f = target_filter();
        let mut r = xact_invals_rec(7, &[(-2, 5, 16400)]);
        // Claim two messages, carry one
        r.main_data.to_mut()[0..4].copy_from_slice(&2i32.to_le_bytes());
        assert!(f.decide_record(&r, 150, 0xD116).is_err());
    }

    #[test]
    fn inval_db_scope_filters_foreign_db() {
        let mut f = target_filter();
        let commit = xact_end_full(XLOG_XACT_COMMIT, 9, &[], &[(-2, 6, 16500)], None);
        let v = f.decide_record(&commit, 300, 0xD116).unwrap();
        assert!(v.boundary.is_none(), "foreign-db inval must not bound");
    }

    #[test]
    fn prepared_commit_boundary_drains_under_prepared_xid() {
        let mut f = target_filter();
        f.decide_record(&rec_with_xid(RmId::Heap, &[(5, 1259)], 300), 100, 0xD116)
            .unwrap();
        let v = f
            .decide_record(
                &xact_end(XLOG_XACT_COMMIT_PREPARED, 0, &[], Some(300)),
                400,
                0xD116,
            )
            .unwrap();
        assert_eq!(v.boundary.expect("boundary").drain_xid, 300);
    }

    #[test]
    fn unknown_sinval_id_poisons() {
        let mut f = target_filter();
        let commit = xact_end_full(XLOG_XACT_COMMIT, 9, &[], &[(-7, 5, 16500)], None);
        assert!(f.decide_record(&commit, 300, 0xD116).is_err());
    }

    /// `XLOG_SMGR_CREATE` of `rel` in `db`, default tablespace
    fn smgr_create(db: u32, rel: u32, fork: i32) -> XLogRecord<'static> {
        let mut md = Vec::new();
        md.extend_from_slice(&1663u32.to_le_bytes());
        md.extend_from_slice(&db.to_le_bytes());
        md.extend_from_slice(&rel.to_le_bytes());
        md.extend_from_slice(&fork.to_le_bytes());
        let mut r = rec(RmId::Smgr, &[]);
        r.header.info = main_data::XLOG_SMGR_CREATE;
        r.main_data = std::borrow::Cow::Owned(md);
        r
    }

    fn rfn(db: u32, rel: u32) -> RelFileNode {
        RelFileNode {
            spc_node: 1663,
            db_node: db,
            rel_node: rel,
        }
    }

    fn with_info(mut r: XLogRecord<'static>, info: u8) -> XLogRecord<'static> {
        r.header.info = info;
        r
    }

    #[test]
    fn touch_names_rows_and_unclear_records() {
        use crate::decode::heap_decoder::{
            XLOG_HEAP_DELETE, XLOG_HEAP_LOCK, XLOG_HEAP_TRUNCATE, XLOG_HEAP2_MULTI_INSERT,
        };
        let mut f = target_filter();
        let mut touch = |r: XLogRecord<'static>| f.decide_record(&r, 10, 0xD116).unwrap().touch;
        let user = (TARGET_DB, 16500);
        assert_eq!(
            touch(rec(RmId::Heap, &[user])),
            Touch::Row(rfn(TARGET_DB, 16500))
        );
        assert_eq!(
            touch(with_info(rec(RmId::Heap, &[user]), XLOG_HEAP_DELETE)),
            Touch::Row(rfn(TARGET_DB, 16500))
        );
        assert_eq!(
            touch(with_info(
                rec(RmId::Heap2, &[user]),
                XLOG_HEAP2_MULTI_INSERT
            )),
            Touch::Row(rfn(TARGET_DB, 16500))
        );
        assert_eq!(
            touch(rec(RmId::Heap2, &[user])),
            Touch::None,
            "page maintenance"
        );
        assert_eq!(
            touch(with_info(rec(RmId::Heap, &[user]), XLOG_HEAP_LOCK)),
            Touch::None
        );
        assert_eq!(touch(rec(RmId::Btree, &[user])), Touch::None);
        assert_eq!(touch(rec(RmId::Heap, &[(FOREIGN_DB, 16500)])), Touch::None);
        assert_eq!(
            touch(rec(RmId::Heap, &[(TARGET_DB, 1259)])),
            Touch::None,
            "catalog rows"
        );
        assert_eq!(touch(rec(RmId::Heap, &[])), Touch::None);
        assert_eq!(
            touch(with_info(rec(RmId::Heap, &[user]), XLOG_HEAP_INPLACE)),
            Touch::Unclear
        );
        assert_eq!(
            touch(with_info(rec(RmId::Heap, &[]), XLOG_HEAP_TRUNCATE)),
            Touch::Unclear
        );
        assert_eq!(touch(smgr_create(TARGET_DB, 24000, 0)), Touch::Unclear);
        assert_eq!(touch(smgr_create(FOREIGN_DB, 24000, 0)), Touch::None);
        assert_eq!(
            touch(with_info(rec(RmId::Smgr, &[]), main_data::XLOG_SMGR_CREATE)),
            Touch::Unclear,
            "unparsed creation"
        );
        assert_eq!(
            touch(xact_end(XLOG_XACT_ABORT, 9, &[], None)),
            Touch::Unclear
        );
        assert_eq!(
            touch(with_info(
                rec_with_xid(RmId::Xact, &[], 9),
                XLOG_XACT_PREPARE
            )),
            Touch::Unclear
        );
        assert_eq!(touch(xact_end(XLOG_XACT_COMMIT, 9, &[], None)), Touch::None);
    }

    fn preceding(f: &mut Filter, xid: u32, lsn: u64) -> Option<Vec<RelFileNode>> {
        f.decide_record(&xact_invals_rec(xid, &[(-2, 5, 16400)]), lsn, 0xD116)
            .unwrap()
            .boundary
            .expect("command boundary")
            .preceding_rows
            .clone()
    }

    #[test]
    fn command_rows_start_at_its_catalog_write() {
        let mut f = target_filter();
        f.observe_from_xid(5);
        let catalog = |xid| rec_with_xid(RmId::Heap, &[(TARGET_DB, 1259)], xid);
        let row = |xid, rel| rec_with_xid(RmId::Heap, &[(TARGET_DB, rel)], xid);
        f.decide_record(&catalog(7), 100, 0xD116).unwrap();
        f.decide_record(&row(7, 16500), 110, 0xD116).unwrap();
        f.decide_record(&row(8, 16501), 120, 0xD116).unwrap();
        f.decide_record(&row(8, 16501), 125, 0xD116).unwrap();
        assert_eq!(
            preceding(&mut f, 7, 130),
            Some(vec![rfn(TARGET_DB, 16500), rfn(TARGET_DB, 16501)]),
            "rows from any transaction after the command's catalog write",
        );
        f.decide_record(&row(7, 16502), 140, 0xD116).unwrap();
        assert_eq!(
            preceding(&mut f, 7, 150),
            Some(Vec::new()),
            "rows before the next command's catalog write use the last read",
        );
        f.decide_record(&catalog(7), 160, 0xD116).unwrap();
        f.decide_record(&smgr_create(TARGET_DB, 24000, 0), 170, 0xD116)
            .unwrap();
        assert_eq!(preceding(&mut f, 7, 180), None, "new storage");
        f.decide_record(&xact_end(XLOG_XACT_COMMIT, 7, &[], None), 190, 0xD116)
            .unwrap();
        assert!(f.commands.is_empty(), "commit drops its windows");
    }

    #[test]
    fn command_rows_before_view_are_unknown() {
        let mut f = target_filter();
        f.decide_record(
            &rec_with_xid(RmId::Heap, &[(TARGET_DB, 1259)], 7),
            100,
            0xD116,
        )
        .unwrap();
        assert_eq!(
            preceding(&mut f, 7, 110),
            None,
            "transaction may predate the stream"
        );
        assert_eq!(
            preceding(&mut f, 7, 120),
            Some(Vec::new()),
            "after a boundary all of the next command is in view",
        );
        f.decide_record(&xact_end(XLOG_XACT_ABORT, 7, &[], None), 130, 0xD116)
            .unwrap();
        assert!(f.commands.is_empty(), "abort drops its windows");
    }

    /// A subtransaction linked after its catalog write keeps the window it
    /// opened under its own key
    #[test]
    fn command_rows_follow_a_late_link() {
        let mut f = target_filter();
        f.observe_from_xid(5);
        f.decide_record(
            &rec_with_xid(RmId::Heap, &[(TARGET_DB, 1259)], 101),
            100,
            0xD116,
        )
        .unwrap();
        f.decide_record(
            &rec_with_xid(RmId::Heap, &[(TARGET_DB, 16500)], 101),
            110,
            0xD116,
        )
        .unwrap();
        f.decide_record(&xact_assignment(100, &[101]), 120, 0xD116)
            .unwrap();
        f.decide_record(
            &rec_with_xid(RmId::Heap, &[(TARGET_DB, 16500)], 100),
            125,
            0xD116,
        )
        .unwrap();
        assert_eq!(
            preceding(&mut f, 101, 130),
            Some(vec![rfn(TARGET_DB, 16500)])
        );
    }

    #[test]
    fn smgr_create_records_pump_marker() {
        let mut f = target_filter();
        f.decide_record(&smgr_create(5, 24000, 0), 777, 0xD116)
            .unwrap();
        let rfn = RelFileNode {
            spc_node: 1663,
            db_node: 5,
            rel_node: 24000,
        };
        assert_eq!(f.smgr_markers().lock().unwrap().get(rfn), Some(777));
        // Same (db, rel) under another tablespace is a distinct filenode
        assert_eq!(
            f.smgr_markers().lock().unwrap().get(RelFileNode {
                spc_node: 9999,
                ..rfn
            }),
            None
        );
    }

    const FOREIGN_DB: u32 = 6;

    /// Heap insert into `db`'s pg_class carrying a decodable row for `oid`
    fn pg_class_write(db: u32, xid: u32, oid: u32) -> XLogRecord<'static> {
        let mut data = Vec::new();
        data.extend_from_slice(&33u16.to_le_bytes()); // t_infomask2
        data.extend_from_slice(&0u16.to_le_bytes()); // t_infomask
        data.push(24); // t_hoff
        data.push(0); // MAXALIGN pad, offset 23 -> 24
        data.extend_from_slice(&oid.to_le_bytes());
        data.extend_from_slice(&[0u8; 84]); // relname + cols 3..7
        data.extend_from_slice(&(oid + 1).to_le_bytes()); // relfilenode
        let mut r = rec_with_xid(RmId::Heap, &[(db, 1259)], xid);
        r.blocks[0].data = std::borrow::Cow::Owned(data);
        r
    }

    /// Commit / abort carrying `xl_xact_dbinfo` (`Oid dbId; Oid tsId`), the
    /// committing backend's database
    fn xact_end_dbinfo(op: u8, xid: u32, db_id: u32) -> XLogRecord<'static> {
        use crate::decode::wal_xact::XACT_XINFO_HAS_DBINFO;
        let mut md: Vec<u8> = 0i64.to_le_bytes().to_vec();
        md.extend_from_slice(&XACT_XINFO_HAS_DBINFO.to_le_bytes());
        md.extend_from_slice(&db_id.to_le_bytes());
        md.extend_from_slice(&1663u32.to_le_bytes()); // tsId
        let mut r = rec_with_xid(RmId::Xact, &[], xid);
        r.header.info = op | XLOG_XACT_HAS_INFO;
        r.main_data = std::borrow::Cow::Owned(md);
        r
    }

    #[test]
    fn foreign_pg_class_write_never_dirties_target_capture() {
        let mut f = target_filter();
        // DDL in another database: still routes to shadow, but its oids
        // belong to a descriptor log this filter does not feed
        let v = f
            .decide_record(&pg_class_write(FOREIGN_DB, 7, 16400), 100, 0xD116)
            .unwrap();
        assert_eq!(v.route, Route::ToShadow);
        let user = f
            .decide_record(
                &rec_with_xid(RmId::Heap, &[(FOREIGN_DB, 20000)], 7),
                110,
                0xD116,
            )
            .unwrap();
        assert!(
            !user.defer_catalog_decode,
            "foreign DDL must not fence later rows"
        );
        let v = f
            .decide_record(
                &xact_end_dbinfo(XLOG_XACT_COMMIT, 7, FOREIGN_DB),
                200,
                0xD116,
            )
            .unwrap();
        assert!(v.boundary.is_none(), "foreign commit bounds nothing local");

        // Same oid in the followed database: dirt, fence, boundary, and a
        // first touch that owes nothing to the foreign write
        f.decide_record(&pg_class_write(TARGET_DB, 8, 16400), 300, 0xD116)
            .unwrap();
        let user = f
            .decide_record(
                &rec_with_xid(RmId::Heap, &[(TARGET_DB, 20000)], 8),
                310,
                0xD116,
            )
            .unwrap();
        assert!(user.defer_catalog_decode, "target DDL fences its own rows");
        let b = f
            .decide_record(
                &xact_end_dbinfo(XLOG_XACT_COMMIT, 8, TARGET_DB),
                400,
                0xD116,
            )
            .unwrap()
            .boundary
            .expect("target boundary");
        assert_eq!(b.oids.len(), 1);
        assert_eq!(b.oids[0].oid, 16400);
        assert_eq!(b.oids[0].pg_class_touch, Some(300), "target write's lsn");
    }

    #[test]
    fn foreign_pg_namespace_write_does_not_force_target_capture_all() {
        let mut f = target_filter();
        // Namespace rename in another database enumerates no relations
        // anywhere; capture-all here would rescan the followed catalog
        f.decide_record(
            &rec_with_xid(RmId::Heap, &[(FOREIGN_DB, 2615)], 7),
            100,
            0xD116,
        )
        .unwrap();
        let v = f
            .decide_record(
                &xact_end_dbinfo(XLOG_XACT_COMMIT, 7, FOREIGN_DB),
                200,
                0xD116,
            )
            .unwrap();
        assert!(v.boundary.is_none());
    }

    #[test]
    fn foreign_and_shared_relmap_track_without_dirtying_target() {
        use crate::filter::catalog_tracker::test_relmap_record as relmap;
        let mut f = target_filter();
        for (db, xid, filenode) in [(FOREIGN_DB, 9, 50000), (0, 10, 60000)] {
            let mut r = relmap(db, &[(1259, filenode)]);
            r.header.xact_id = xid;
            let v = f.decide_record(&r, 100, 0xD116).unwrap();
            assert_eq!(v.route, Route::ToShadow, "shadow replays every relmap");
            assert!(
                f.tracker().is_catalog(test_rfn(db, filenode)),
                "filenode tracking stays cluster-wide"
            );
            let v = f
                .decide_record(&xact_end_dbinfo(XLOG_XACT_COMMIT, xid, db), 200, 0xD116)
                .unwrap();
            assert!(v.boundary.is_none(), "db {db} relmap is not target dirt");
        }
    }

    #[test]
    fn shared_inval_bounds_and_drains_under_a_foreign_commit() {
        let mut f = target_filter();
        // dbId 0 = shared / whole-relcache scope, which does reach the
        // followed database
        f.decide_record(&xact_invals_rec(7, &[(-2, 0, 0)]), 150, 0xD116)
            .unwrap();
        let v = f
            .decide_record(
                &xact_end_dbinfo(XLOG_XACT_COMMIT, 7, FOREIGN_DB),
                200,
                0xD116,
            )
            .unwrap();
        assert!(
            v.boundary.expect("shared inval boundary").capture_all,
            "foreign dbId must not blanket-drop shared invalidations"
        );
        let v = f
            .decide_record(
                &xact_end_dbinfo(XLOG_XACT_COMMIT, 7, FOREIGN_DB),
                300,
                0xD116,
            )
            .unwrap();
        assert!(v.boundary.is_none(), "commit drained the tree");
    }

    fn dbase_create(db: u32, xid: u32) -> XLogRecord<'static> {
        let mut r = rec_with_xid(RmId::Dbase, &[], xid);
        r.header.info = main_data::XLOG_DBASE_CREATE_WAL_LOG;
        let mut md = db.to_le_bytes().to_vec();
        md.extend_from_slice(&1663u32.to_le_bytes());
        r.main_data = std::borrow::Cow::Owned(md);
        r
    }

    /// `XLOG_DBASE_CREATE_FILE_COPY` of `db` onto itself, xid-less as
    /// `movedb` logs it before its pg_database write
    fn dbase_move(db: u32, from: u32, to: u32) -> XLogRecord<'static> {
        let mut r = rec_with_xid(RmId::Dbase, &[], 0);
        r.header.info = main_data::XLOG_DBASE_CREATE_FILE_COPY;
        let md = [db, to, db, from]
            .iter()
            .flat_map(|v| v.to_le_bytes())
            .collect();
        r.main_data = std::borrow::Cow::Owned(md);
        r
    }

    /// Commit changing `db`'s pg_database row, `force_sync` as `movedb`
    /// commits. DATABASEOID is syscache 21 on PG 16-19
    fn database_commit(xid: u32, db: u32, force_sync: bool) -> XLogRecord<'static> {
        use crate::decode::wal_xact::{
            XACT_COMPLETION_FORCE_SYNC_COMMIT, XACT_XINFO_HAS_INVALS, murmurhash32,
        };
        let mut r = xact_end_full(
            XLOG_XACT_COMMIT,
            xid,
            &[],
            &[(21, 0, murmurhash32(db))],
            None,
        );
        if force_sync {
            let xinfo = XACT_XINFO_HAS_INVALS | XACT_COMPLETION_FORCE_SYNC_COMMIT;
            r.main_data.to_mut()[8..12].copy_from_slice(&xinfo.to_le_bytes());
        }
        r
    }

    /// Session in another database moves followed one. Commit alone names
    /// it, so a restart past the copy record still recaptures
    #[test]
    fn database_move_recaptures_moved_database_at_commit() {
        let mut f = target_filter();
        let v = f
            .decide_record(&database_commit(7, TARGET_DB, false), 107, 0xD116)
            .unwrap();
        assert!(v.boundary.is_none(), "rename or owner change");
        let v = f
            .decide_record(&database_commit(8, FOREIGN_DB, true), 120, 0xD116)
            .unwrap();
        assert!(v.boundary.is_none(), "another database moved");
        let v = f
            .decide_record(&database_commit(9, TARGET_DB, true), 140, 0xD116)
            .unwrap();
        let b = v.boundary.expect("move boundary");
        assert!(b.capture_all, "moved relations carry no pg_class write");
        assert_eq!(b.db_oid, TARGET_DB);
        assert_eq!(b.tree_first_touch, 140);
    }

    /// Moved relations keep their filenode under the new tablespace
    #[test]
    fn database_move_retargets_shadow_relations() {
        let mut f = target_filter();
        f.keep_user_rels([test_rfn(TARGET_DB, 16500)].into_iter().collect(), 50);
        let moved = |spc_node| {
            let mut r = rec(RmId::Heap, &[(TARGET_DB, 16500)]);
            r.blocks[0].header.location.rel.spc_node = spc_node;
            r
        };
        f.decide_record(&dbase_move(TARGET_DB, 1663, 16385), 100, 0xD116)
            .unwrap();
        f.decide_record(&dbase_move(FOREIGN_DB, 1663, 16386), 100, 0xD116)
            .unwrap();
        let route = |f: &mut Filter, spc_node, lsn| {
            f.decide_record(&moved(spc_node), lsn, 0xD116)
                .unwrap()
                .route
        };
        assert_eq!(route(&mut f, 16385, 90), Route::ToDecoder);
        assert_eq!(route(&mut f, 16385, 110), Route::ToBoth);
        assert_eq!(route(&mut f, 1663, 110), Route::ToBoth, "move can abort");
        assert_eq!(route(&mut f, 16386, 110), Route::ToDecoder);
    }

    #[test]
    fn foreign_database_move_or_create_is_no_target_dirt() {
        let mut f = target_filter();
        let mut create = dbase_move(FOREIGN_DB, 1663, 1663);
        create.main_data.to_mut()[8..12].copy_from_slice(&1u32.to_le_bytes());
        for r in [dbase_move(FOREIGN_DB, 1663, 16385), create] {
            f.decide_record(&r, 100, 0xD116).unwrap();
        }
        f.decide_record(&rec_with_xid(RmId::Heap, &[(0, 1262)], 9), 110, 0xD116)
            .unwrap();
        let v = f
            .decide_record(&xact_end(XLOG_XACT_COMMIT, 9, &[], None), 120, 0xD116)
            .unwrap();
        assert!(v.boundary.is_none());
    }

    /// `XLOG_DBASE_DROP` names a database too, but creates none
    #[test]
    fn only_create_records_name_a_created_database() {
        assert_eq!(
            created_database(&dbase_create(TARGET_DB, 7)),
            Some(TARGET_DB)
        );
        let mut dropped = dbase_create(TARGET_DB, 7);
        dropped.header.info = 0x20;
        assert_eq!(created_database(&dropped), None);
    }

    #[test]
    fn creating_the_target_database_is_not_a_foreign_scope() {
        let mut f = target_filter();
        f.decide_record(&dbase_create(TARGET_DB, 7), 50, 0xD116)
            .unwrap();
        f.decide_record(&pg_class_write(TARGET_DB, 7, 16400), 100, 0xD116)
            .unwrap();
        let v = f
            .decide_record(
                &xact_end_dbinfo(XLOG_XACT_COMMIT, 7, FOREIGN_DB),
                200,
                0xD116,
            )
            .unwrap();
        assert!(v.boundary.is_none());
        f.decide_record(&pg_class_write(TARGET_DB, 8, 16401), 300, 0xD116)
            .unwrap();
        let err = f
            .decide_record(
                &xact_end_dbinfo(XLOG_XACT_COMMIT, 8, FOREIGN_DB),
                400,
                0xD116,
            )
            .unwrap_err();
        assert!(
            matches!(err, XactPayloadError::ForeignScope { .. }),
            "{err}"
        );
    }

    #[test]
    fn foreign_dbinfo_contradicting_target_dirt_poisons() {
        let mut f = target_filter();
        f.decide_record(&pg_class_write(TARGET_DB, 7, 16400), 100, 0xD116)
            .unwrap();
        let err = f
            .decide_record(
                &xact_end_dbinfo(XLOG_XACT_COMMIT, 7, FOREIGN_DB),
                200,
                0xD116,
            )
            .unwrap_err();
        let want = XactPayloadError::ForeignScope {
            db_id: FOREIGN_DB,
            target: TARGET_DB,
        };
        assert_eq!(err.to_string(), want.to_string());
        let v = f
            .decide_record(&xact_end(XLOG_XACT_COMMIT, 7, &[], None), 300, 0xD116)
            .unwrap();
        assert!(v.boundary.is_none(), "drain ran before the scope check");
    }

    #[test]
    fn absent_dbinfo_leaves_record_scope_in_charge() {
        let mut f = target_filter();
        f.decide_record(&pg_class_write(TARGET_DB, 7, 16400), 100, 0xD116)
            .unwrap();
        let b = f
            .decide_record(&xact_end(XLOG_XACT_COMMIT, 7, &[], None), 200, 0xD116)
            .unwrap()
            .boundary
            .expect("boundary");
        assert_eq!(b.oids[0].oid, 16400);
    }

    #[test]
    fn one_xact_writing_two_followed_databases_poisons() {
        let mut f = Filter::new();
        f.set_target_dbs([TARGET_DB, FOREIGN_DB]);
        f.decide_record(&pg_class_write(TARGET_DB, 7, 16400), 100, 0xD116)
            .unwrap();
        f.decide_record(&pg_class_write(FOREIGN_DB, 7, 16401), 150, 0xD116)
            .unwrap();
        let err = f
            .decide_record(&xact_end(XLOG_XACT_COMMIT, 7, &[], None), 200, 0xD116)
            .unwrap_err();
        let want = XactPayloadError::MixedScope {
            first: TARGET_DB,
            second: FOREIGN_DB,
        };
        assert_eq!(err.to_string(), want.to_string());
    }

    #[test]
    fn smgr_markers_evict_oldest_unless_superseded() {
        let rfn = |rel_node| RelFileNode {
            spc_node: 1663,
            db_node: TARGET_DB,
            rel_node,
        };
        let cap = SMGR_MARKER_CAP as u32;
        let mut m = SmgrMarkers::default();
        m.insert(rfn(1), 10);
        m.insert(rfn(1), 20);
        m.insert(rfn(1), 20);
        for rel in 2..=cap {
            m.insert(rfn(rel), 30);
        }
        assert_eq!(m.get(rfn(1)), Some(20), "stale order entry leaves map");
        m.insert(rfn(cap + 1), 30);
        assert_eq!(m.get(rfn(1)), None);
        assert_eq!(m.get(rfn(2)), Some(30));
    }

    #[tokio::test]
    async fn persisting_without_shadow_rels_writes_nothing() {
        let tmp = tempfile::tempdir().unwrap();
        target_filter()
            .persist_shadow_rels(tmp.path())
            .await
            .unwrap();
        assert_eq!(std::fs::read_dir(tmp.path()).unwrap().count(), 0);
    }

    #[test]
    fn skip_attribution_takes_the_full_parse() {
        let mut bytes = vec![0; walrus::pg::walparser::X_LOG_RECORD_HEADER_SIZE];
        bytes[17] = RmId::Btree as u8;
        bytes.extend_from_slice(&[0, 0, 0, 0]);
        for v in [1663u32, TARGET_DB, 20001, 0] {
            bytes.extend_from_slice(&v.to_le_bytes());
        }
        let len = bytes.len() as u32;
        bytes[..4].copy_from_slice(&len.to_le_bytes());
        let mut f = target_filter();
        f.enable_header_routing();
        let routed = f.route_from_header(&bytes, 0xD116, 0).unwrap();
        // No toast xid ceiling to feed, clean xid defers nothing
        assert!(!f.decide_from_header(&routed, 0));
        let stats = Arc::new(DecoderStats::default());
        stats
            .attribute_skips
            .store(true, std::sync::atomic::Ordering::Relaxed);
        f.set_skip_stats(stats);
        assert!(f.route_from_header(&bytes, 0xD116, 0).is_none());
    }
}
