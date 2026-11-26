//! Transaction planner — the side-effect-free planning stage.
//!
//! Consumes committed-drain batches in walk order and streams them into a
//! [`plan_spool`](crate::emit::pipeline::plan_spool) plan: heaps detoast
//! and route at planning so the executor never re-resolves, control
//! entries pin their walk positions, mirror-row refs and truncate fences
//! carry through re-based to plan-global indices. Every input-derived
//! failure (descriptor, decode, toast, route) surfaces before the first
//! transaction side effect.
//!
//! Forbidden side effects are unrepresentable, not merely avoided: the
//! planner holds no ack handle, no batcher channel, no ClickHouse client,
//! and no config applicator. Route state folds into a
//! [`PlanRouteView`] the caller owns; the toast resolver is only read.
//! Any error drops the writer and the plan file unlinks — the transaction
//! emits nothing.
//!
//! Validation coverage, one enforcement point per plan-success guarantee:
//! - Look up each buffered record's descriptor by filenode and LSN.
//!   Stop on an ambiguity interval ([`XactBufferError::StashAmbiguous`]),
//!   a missing descriptor ([`XactBufferError::StashUncovered`]), or a
//!   missing commit-time lookup ([`XactBufferError::MissingStashResolution`]).
//! - operation supported with logical tuple data → raw operation policy
//!   ([`FailClosedReason`])
//! - decoded xid matches owning xact/subxact → merge ownership check
//!   (`XactBufferError::ForeignXid`)
//! - partial update reconstructs → [`PlanError::PartialUpdate`] here; no
//!   reconstruction path exists and PG only elides below
//!   `wal_level=logical`, so a routed partial fails the plan
//! - needed toast values resolve deterministically → detoast at planning
//! - mapped output columns encode → not checked here: memory-resident plans
//!   carry records to dispatch, where an encode job runs the codec and a
//!   failure is pipeline fatal; spilled plans encode at planning
//! - route snapshot complete → `RouteSnapshot::freeze` populates every
//!   field by construction; `None` is the counted unmapped discard, which
//!   skips detoast and codec validation entirely
//! - planned schema transition reproducible → control entries carry
//!   `SchemaEvent` values (old + new descriptors) into replay verbatim

use std::sync::Arc;

use crate::decode::datum::Datum;
use crate::decode::heap_decoder::{HeapImages, TupleView, view_heap_record};
use crate::emit::pipeline::plan_spool::{
    DEFAULT_PLAN_MEM_MAX, EncoderCache, PlanPath, PlanSpoolError, PlanWriter, SealedPlan,
    ViewChange,
};
use crate::emit::route::RouteSnapshot;
use crate::schema::RelDescriptor;
use crate::toast::{ChunkRefMap, ToastResolver};
use crate::xact::spill::{BodySpoolFile, DescribedInput};
use crate::xact::xact_buffer::{
    DrainEntry, DrainWalk, DrainedBatch, FailClosedReason, WalkStep, XactBufferError,
    detoast_sites, external_sites,
};

/// Planner's window onto route state. Implementations resolve from frozen
/// versions and fold in-walk control entries into their LOCAL view only —
/// global mapping/config/ClickHouse changes belong to the executor at
/// replay. `route_for` returning `None` is the deterministic unmapped
/// discard. A plan asks once per descriptor version between control
/// entries, and reports what it discarded through `unmapped` once sealed
pub trait PlanRouteView {
    fn route_for(&mut self, rel: &Arc<RelDescriptor>) -> Option<Arc<RouteSnapshot>>;
    /// `heaps` rows of `rel` a sealed plan discards as unmapped
    fn unmapped(&mut self, rel: &RelDescriptor, heaps: u64);
    /// Fold control entry into local view without mutating shared route state
    fn apply(
        &mut self,
        entry: &DrainEntry,
    ) -> impl std::future::Future<Output = Result<(), String>> + Send;
    /// Encoders an earlier plan compiled against routes this view still
    /// answers with
    fn take_encoders(&mut self) -> EncoderCache {
        EncoderCache::default()
    }
    fn keep_encoders(&mut self, _encoders: EncoderCache) {}
}

#[derive(Debug, thiserror::Error)]
pub enum PlanError {
    #[error("plan spool: {0}")]
    Spool(#[from] PlanSpoolError),
    #[error("planning detoast: {0}")]
    Detoast(#[from] XactBufferError),
    /// New-tuple prefix/suffix elision references a predecessor image no
    /// reconstruction path provides; PG only elides below wal_level=logical
    #[error("partial update at {lsn:#X} lacks reconstructable predecessor")]
    PartialUpdate { lsn: u64 },
    #[error("route view: {0}")]
    View(String),
}

impl PlanError {
    /// `reason=` label for `xact_plan_failures_total`
    pub fn reason(&self) -> &'static str {
        match self {
            Self::Spool(PlanSpoolError::Encode(_)) => "encode",
            Self::Spool(_) => "spool",
            Self::Detoast(e) => drain_reason(e),
            Self::PartialUpdate { .. } => "partial_update",
            Self::View(_) => "view",
        }
    }

    /// Reason label when this failure is a function of the WAL alone, so a
    /// restart from the same floor fails identically. `None` for spool,
    /// encode and route-view failures, which retry
    pub fn deterministic_reason(&self) -> Option<&'static str> {
        match self {
            Self::Detoast(e) => deterministic_reason(e),
            Self::PartialUpdate { .. } => Some("partial_update"),
            Self::Spool(_) | Self::View(_) => None,
        }
    }
}

/// Reason label for a drain error that fails closed on the WAL's own
/// content: replaying the same records from the same floor reaches the
/// same verdict, so a restart only loops. `None` for I/O, spill and detoast
/// store failures, which a restart can clear. [`XactBufferError::ForeignXid`]
/// shares `drain` with spill errors in [`drain_reason`]; here it gets its
/// own label, since buffer keys are rebuilt from WAL and drift repeats
pub fn deterministic_reason(e: &XactBufferError) -> Option<&'static str> {
    match e {
        XactBufferError::OrdinaryFailClosed { .. }
        | XactBufferError::StashAmbiguous { .. }
        | XactBufferError::IncompleteToastGeneration { .. }
        | XactBufferError::MissingStashResolution { .. } => Some(drain_reason(e)),
        XactBufferError::ForeignXid { .. } => Some("foreign_xid"),
        _ => None,
    }
}

/// `reason=` label for drain-side errors aborting a plan. Fail-closed
/// verdicts split by cause and the intentional sentinels get their own
/// labels: collapsing them into one bucket left an operator unable to tell
/// an unmodelled WAL op from a spill I/O error
pub fn drain_reason(e: &XactBufferError) -> &'static str {
    match e {
        XactBufferError::OrdinaryFailClosed { reason, .. } => match reason {
            FailClosedReason::ImageOnly => "fail_closed_image_only",
            FailClosedReason::Malformed(_) => "fail_closed_malformed",
            FailClosedReason::UnsupportedOperation => "fail_closed_unsupported_op",
            // Same class as PlanError::PartialUpdate, different stage
            FailClosedReason::PartialUpdate => "partial_update",
        },
        XactBufferError::StashAmbiguous { .. } => "stash_ambiguous",
        XactBufferError::StashUncovered { .. } => "stash_uncovered",
        XactBufferError::IncompleteToastGeneration { .. } => "incomplete_toast",
        XactBufferError::MissingStashResolution { .. } => "missing_stash_resolution",
        XactBufferError::Detoast(_) | XactBufferError::ValueTooLarge { .. } => "detoast",
        _ => "drain",
    }
}

/// Streams one committed transaction's walk into a sealed plan
pub struct Planner<'a, V> {
    writer: PlanWriter,
    view: &'a mut V,
    resolver: &'a ToastResolver,
    /// Mirror rows carried by earlier batches; batch-relative row indices
    /// re-base against this
    rows_base: usize,
    /// Chunk generations whose value ids the resolver already forgot
    generations_seen: usize,
    births_before: u64,
}

impl<'a, V: PlanRouteView> Planner<'a, V> {
    /// `segment` bounds rows and bytes dispatched as one seq
    pub fn create(
        path: impl Into<PlanPath>,
        disk_cap: u64,
        segment: (usize, usize),
        commit_ts: i64,
        view: &'a mut V,
        resolver: &'a ToastResolver,
    ) -> Self {
        Self {
            writer: PlanWriter::create(path, disk_cap, DEFAULT_PLAN_MEM_MAX)
                .deferring()
                .with_segment_limits(segment.0, segment.1)
                .for_commit(commit_ts)
                .with_encoders(view.take_encoders()),
            view,
            resolver,
            rows_base: 0,
            generations_seen: 0,
            births_before: u64::MAX,
        }
    }

    /// Births all precede commit, so reads reserved past it keep
    pub fn with_commit_lsn(mut self, commit_lsn: u64) -> Self {
        self.births_before = commit_lsn;
        self
    }

    /// Fold one drained batch. Chunk generations release with the batch —
    /// detoast happens here, the executor never re-resolves values
    pub async fn plan_batch(&mut self, batch: DrainedBatch) -> Result<(), PlanError> {
        let DrainWalk {
            steps,
            chunks,
            new_rows,
            is_final: _,
        } = batch.into_walk();
        let ref_maps: Vec<&ChunkRefMap> = chunks.iter().map(|g| g.map()).collect();
        // Chunks born here start a new value under their id
        for map in ref_maps.iter().skip(self.generations_seen) {
            self.resolver.forget_reads(map.keys(), self.births_before);
        }
        self.generations_seen = ref_maps.len();
        // One spool per xact; generations sealed before spooling carry None
        let spool = chunks.iter().find_map(|g| g.spool());
        // Batch-relative mirror rows sealed so far
        let mut cursor = 0usize;
        for step in steps {
            match step {
                WalkStep::Rows { upto } => cursor = cursor.max(upto),
                WalkStep::Event(e) => {
                    self.resolver.clear_reads();
                    // Boxed: rare, and deep enough to bloat every plan future
                    Box::pin(self.view.apply(&e))
                        .await
                        .map_err(PlanError::View)?;
                    self.writer.push_control(e, self.rows_base + cursor)?;
                }
                WalkStep::Truncate { truncate, upto } => {
                    self.resolver.clear_reads();
                    let rel = &truncate.descriptor;
                    let table = self.writer.table(rel, truncate.descriptor_valid_from, || {
                        self.view.route_for(rel)
                    });
                    self.writer
                        .push_truncate(*truncate, table, self.rows_base + upto)?;
                }
                WalkStep::Heap(input) => {
                    // Route before validation and detoast: unmapped rows
                    // discard without touching the resolver or codec checks
                    let rel = &input.descriptor;
                    let table = self.writer.table(rel, input.descriptor_valid_from, || {
                        self.view.route_for(rel)
                    });
                    if !self.writer.routed(table) {
                        self.writer.discard(table, u64::from(input.input.tuples));
                        continue;
                    }
                    self.plan_views(input, table, spool, &ref_maps).await?;
                }
            }
        }
        self.rows_base += new_rows.len();
        self.writer.push_rows(new_rows);
        Ok(())
    }

    /// Plan an input from tuple images in place. Records without external
    /// values plan synchronously; the rest detoast into per-image patches
    async fn plan_views(
        &mut self,
        input: Box<DescribedInput>,
        table: u32,
        spool: Option<&BodySpoolFile>,
        ref_maps: &[&ChunkRefMap],
    ) -> Result<(), PlanError> {
        let Some(input) = self.plan_inline(input, table)? else {
            return Ok(());
        };
        // Boxed: detoast state would bloat every commit future
        Box::pin(self.plan_detoasted(input, table, spool, ref_maps)).await
    }

    /// Plan `input` unless an image holds an external value, handing it back
    fn plan_inline(
        &mut self,
        input: Box<DescribedInput>,
        table: u32,
    ) -> Result<Option<Box<DescribedInput>>, PlanError> {
        let images = images(&input)?;
        if images
            .iter()
            .any(|h| !external_sites([h.new.as_ref(), h.old.as_ref()]).is_empty())
        {
            drop(images);
            return Ok(Some(input));
        }
        let rows = self.push_changes(&input, table, &images, &[])?;
        drop(images);
        self.carry(input, table, Vec::new(), rows)?;
        Ok(None)
    }

    async fn plan_detoasted(
        &mut self,
        input: Box<DescribedInput>,
        table: u32,
        spool: Option<&BodySpoolFile>,
        ref_maps: &[&ChunkRefMap],
    ) -> Result<(), PlanError> {
        let images = images(&input)?;
        let (db, lsn) = (input.descriptor.rfn.db_node, input.input.source_lsn);
        let mut patches = Vec::with_capacity(images.len());
        for h in &images {
            let mut patch: [Vec<(usize, Datum)>; 2] = Default::default();
            let sites = external_sites([h.new.as_ref(), h.old.as_ref()]);
            // Value permit drops once bytes land in the plan
            let (values, _permit) =
                detoast_sites(&sites, db, lsn, spool, ref_maps, self.resolver).await?;
            for (site, v) in sites.iter().zip(values) {
                patch[site.image].push((site.idx, v));
            }
            patches.push(patch);
        }
        let rows = self.push_changes(&input, table, &images, &patches)?;
        drop(images);
        self.carry(input, table, patches, rows)
    }

    /// Plan each image as one change with its patches. A deferring writer
    /// only counts them, returning rows the record encodes to
    fn push_changes(
        &mut self,
        input: &DescribedInput,
        table: u32,
        images: &[HeapImages<TupleView<'_>>],
        patches: &[[Vec<(usize, Datum)>; 2]],
    ) -> Result<Option<usize>, PlanError> {
        let defer = self.writer.defers();
        let mut rows = 0;
        for (i, h) in images.iter().enumerate() {
            let (new_patch, old_patch) = patches
                .get(i)
                .map_or((&[][..], &[][..]), |[n, o]| (&n[..], &o[..]));
            let change = ViewChange {
                op: h.op,
                xid: input.input.xid,
                source_lsn: input.input.source_lsn,
                new: h.new.as_ref(),
                old: h.old.as_ref(),
                new_patch,
                old_patch,
            };
            if defer {
                rows += self.writer.count_change(&change, table)?;
            } else {
                self.writer.push_views(change, table)?;
            }
        }
        Ok(defer.then_some(rows))
    }

    /// Carry a record [`Self::push_changes`] counted for deferred encoding
    fn carry(
        &mut self,
        input: Box<DescribedInput>,
        table: u32,
        patches: Vec<[Vec<(usize, Datum)>; 2]>,
        rows: Option<usize>,
    ) -> Result<(), PlanError> {
        if let Some(rows) = rows {
            self.writer.push_pending(table, input, patches, rows)?;
        }
        Ok(())
    }

    /// Freeze the validated plan for the executor
    pub fn seal(self, commit_lsn: u64, commit_ts: i64) -> Result<SealedPlan, PlanError> {
        let (plan, encoders) = self.writer.seal_keeping(commit_lsn, commit_ts)?;
        self.view.keep_encoders(encoders);
        for t in &plan.tables {
            if t.route.is_none() {
                self.view.unmapped(&t.descriptor, t.heaps);
            }
        }
        Ok(plan)
    }
}

/// Tuple images of `input`, failing closed on a malformed record or an
/// update whose new image elides a predecessor prefix or suffix
fn images(input: &DescribedInput) -> Result<ImageViews<'_>, PlanError> {
    let rel = &input.descriptor;
    let lsn = input.input.source_lsn;
    let images = view_heap_record(input.input.record_bytes(), rel).map_err(|e| {
        XactBufferError::OrdinaryFailClosed {
            relid: rel.oid,
            lsn,
            rm: input.input.rm,
            info: input.input.info,
            reason: FailClosedReason::Malformed(e.to_string()),
        }
    })?;
    if images
        .iter()
        .any(|h| h.new.as_ref().is_some_and(|t| t.partial))
    {
        return Err(PlanError::PartialUpdate { lsn });
    }
    Ok(images)
}

type ImageViews<'a> = smallvec::SmallVec<[HeapImages<TupleView<'a>>; 1]>;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::decode::datum::{Datum, ToastPointer, build};
    use crate::decode::heap_decoder::{DecodedHeap, DecodedTuple, DescribedHeap, HeapOp};
    use crate::emit::column::Wire;
    use crate::emit::pipeline::plan_spool::PlanItem;
    use crate::mapping::{TableMapping, TableTarget};
    use crate::schema::{INT4OID, RelAttr, RelDescriptor, RelName, SchemaEvent, TEXTOID};
    use crate::xact::xact_buffer::raw_fixtures::{int4_descriptor, multi_insert_raw};
    use crate::xact::xact_buffer::{FailClosedReason, StashResolved, XactBuffer, XactBufferConfig};
    use foldhash::{HashMap, HashMapExt, HashSet, HashSetExt};
    use walrus::pg::walparser::RelFileNode;

    /// Pins the `reason=` vocabulary `bump_plan_failure` and the metrics
    /// render both key on
    #[test]
    fn plan_error_reason_labels() {
        assert_eq!(
            PlanError::PartialUpdate { lsn: 1 }.reason(),
            "partial_update"
        );
        assert_eq!(PlanError::View("x".into()).reason(), "view");
        let spool = PlanSpoolError::DiskBudget { needed: 2, cap: 1 };
        assert_eq!(PlanError::Spool(spool).reason(), "spool");
        let encode = PlanSpoolError::Encode(crate::ch::EmitterError::Type("x".into()));
        assert_eq!(PlanError::Spool(encode).reason(), "encode");
        let fail_closed = |reason| XactBufferError::OrdinaryFailClosed {
            relid: 1,
            lsn: 2,
            rm: 10,
            info: 0,
            reason,
        };
        assert_eq!(
            drain_reason(&fail_closed(FailClosedReason::ImageOnly)),
            "fail_closed_image_only"
        );
        assert_eq!(
            drain_reason(&fail_closed(FailClosedReason::Malformed("x".into()))),
            "fail_closed_malformed"
        );
        assert_eq!(
            drain_reason(&fail_closed(FailClosedReason::UnsupportedOperation)),
            "fail_closed_unsupported_op"
        );
        // Drain-side partial update shares the planner's label
        assert_eq!(
            drain_reason(&fail_closed(FailClosedReason::PartialUpdate)),
            "partial_update"
        );
        assert_eq!(
            drain_reason(&XactBufferError::StashAmbiguous {
                rel_node: 1,
                lsn: 2,
                from_lsn: 1,
                through_lsn: 3,
            }),
            "stash_ambiguous"
        );
        assert_eq!(
            drain_reason(&XactBufferError::StashUncovered {
                rel_node: 1,
                lsn: 2,
            }),
            "stash_uncovered"
        );
        assert_eq!(
            drain_reason(&XactBufferError::IncompleteToastGeneration { relid: 1 }),
            "incomplete_toast"
        );
        assert_eq!(
            drain_reason(&XactBufferError::MissingStashResolution { top_xid: 7 }),
            "missing_stash_resolution"
        );
        assert_eq!(
            drain_reason(&XactBufferError::ForeignXid { xid: 1, top: 2 }),
            "drain"
        );
        assert_eq!(
            PlanError::Detoast(XactBufferError::Detoast("x".into())).reason(),
            "detoast"
        );
        assert_eq!(
            drain_reason(&XactBufferError::ForeignXid { xid: 1, top: 2 }),
            "drain"
        );
    }

    fn descriptor(rel_node: u32, type_oid: u32) -> Arc<RelDescriptor> {
        Arc::new(RelDescriptor {
            rfn: RelFileNode {
                spc_node: 1663,
                db_node: 5,
                rel_node,
            },
            oid: rel_node,
            toast_oid: 0,
            namespace_oid: 2200,
            rel_name: RelName::new("public", &format!("t{rel_node}")),
            kind: b'r',
            persistence: b'p',
            ancestors: Vec::new(),
            replident: crate::schema::ReplIdent::Full { pk_attnums: None },
            attributes: vec![RelAttr {
                attnum: 1,
                name: "v".into(),
                type_oid,
                typmod: -1,
                not_null: false,
                dropped: false,
                type_name: if type_oid == INT4OID { "int4" } else { "text" }.into(),
                type_byval: type_oid == INT4OID,
                type_len: if type_oid == INT4OID { 4 } else { -1 },
                type_align: b'i',
                type_storage: if type_oid == INT4OID { b'p' } else { b'x' },
                missing_default: None,
                domain_elem: None,
            }],
        })
    }

    /// Record cut short of its tuple fails closed before planning
    #[test]
    fn torn_record_fails_closed_malformed() {
        let d = descriptor(16600, INT4OID);
        let mut torn = DescribedInput::try_from(heap(&d, 0x100, build::int4(1))).expect("insert");
        // Insert body read as an update falls short of its main data
        torn.input.info = crate::decode::heap_decoder::XLOG_HEAP_UPDATE;
        let err = images(&torn).unwrap_err();
        assert_eq!(err.reason(), "fail_closed_malformed", "{err}");
    }

    fn heap(rel: &Arc<RelDescriptor>, lsn: u64, col: Datum) -> DescribedHeap {
        DescribedHeap {
            decoded: DecodedHeap {
                rfn: rel.rfn,
                xid: 1,
                source_lsn: lsn,
                op: HeapOp::Insert,
                new: Some(DecodedTuple {
                    columns: vec![Some(col)],
                    partial: false,
                }),
                old: None,
            },
            descriptor: rel.clone(),
            descriptor_valid_from: 0x40,
        }
    }

    fn route() -> Arc<RouteSnapshot> {
        RouteSnapshot::freeze(
            Arc::new(TableMapping {
                target: TableTarget::new("db", "t"),
                columns: Vec::new(),
                tees: Vec::new(),
            }),
            Arc::default(),
            Default::default(),
        )
    }

    /// Route carrying source column 1 as `Nullable(String)`
    fn text_route() -> Arc<RouteSnapshot> {
        RouteSnapshot::freeze(
            Arc::new(TableMapping {
                target: TableTarget::new("db", "t"),
                columns: vec![crate::mapping::ColumnMapping {
                    src_attnum: 1,
                    target_name: "v".into(),
                    target_type: "Nullable(String)".into(),
                    type_pinned: false,
                }],
                tees: Vec::new(),
            }),
            Arc::default(),
            Default::default(),
        )
    }

    fn planner<'a>(
        path: impl Into<PlanPath>,
        cap: u64,
        segment_rows: usize,
        view: &'a mut MapView,
        resolver: &'a ToastResolver,
    ) -> Planner<'a, MapView> {
        Planner::create(path, cap, (segment_rows, usize::MAX), 42, view, resolver)
    }

    /// Fixed-map view: routes by rel name until a Dropped event for the oid
    /// folds in, then unmapped. Records applied entries
    struct MapView {
        routes: HashMap<RelName, Arc<RouteSnapshot>>,
        dropped: HashSet<u32>,
        applied: Vec<u32>,
        unmapped: Vec<(u32, u64)>,
    }

    impl PlanRouteView for MapView {
        fn route_for(&mut self, rel: &Arc<RelDescriptor>) -> Option<Arc<RouteSnapshot>> {
            if self.dropped.contains(&rel.oid) {
                return None;
            }
            self.routes.get(&rel.rel_name).cloned()
        }

        fn unmapped(&mut self, rel: &RelDescriptor, heaps: u64) {
            self.unmapped.push((rel.oid, heaps));
        }

        async fn apply(&mut self, entry: &DrainEntry) -> Result<(), String> {
            if let DrainEntry::Catalog(SchemaEvent::Dropped { oid, .. }) = entry {
                self.dropped.insert(*oid);
                self.applied.push(*oid);
            }
            Ok(())
        }
    }

    fn cfg(dir: std::path::PathBuf) -> XactBufferConfig {
        XactBufferConfig {
            xact_buffer_max: 1024,
            ..XactBufferConfig::new(dir)
        }
    }

    /// Multi-batch drain plans in walk order: an in-walk Dropped event flips
    /// the local view so later heaps plan unmapped; replay reproduces the
    /// interleave with routes frozen at planning
    #[tokio::test(flavor = "current_thread")]
    async fn plans_drain_in_walk_order_with_view_updates() {
        let tmp = tempfile::tempdir().unwrap();
        let mut b = XactBuffer::new(cfg(tmp.path().to_path_buf())).unwrap();
        let rel = descriptor(16600, INT4OID);
        b.on_heap(heap(&rel, 100, build::int4(1))).await.unwrap();
        b.on_heap(heap(&rel, 120, build::int4(2))).await.unwrap();
        b.on_schema_event(
            1,
            150,
            SchemaEvent::Dropped {
                oid: 16600,
                rel_name: rel.rel_name.clone(),
                partition: None,
            },
        );
        b.on_heap(heap(&rel, 200, build::int4(3))).await.unwrap();

        let mut view = MapView {
            routes: HashMap::from_iter([(rel.rel_name.clone(), route())]),
            dropped: HashSet::new(),
            applied: Vec::new(),
            unmapped: Vec::new(),
        };
        let resolver = ToastResolver::disabled();
        let mut planner = planner(tmp.path().join("1.plan"), 1 << 20, 1, &mut view, &resolver);
        let mut drain = b
            .drain_committed(StashResolved::nothing_stashed(1), 42, 0x2000, &[], false)
            .await
            .unwrap();
        // 1-row slices force the multi-batch path
        while let Some(batch) = drain.next_batch(1, usize::MAX, None).await.unwrap() {
            let is_final = batch.is_final;
            planner.plan_batch(batch).await.unwrap();
            if is_final {
                break;
            }
        }
        drain.finish().await.unwrap();
        let plan = planner.seal(0x2000, 42).unwrap();
        assert_eq!(view.applied, [16600], "event folded into local view");
        assert_eq!(view.unmapped, [(16600, 1)], "discard counted at seal");
        assert_eq!((plan.commit_lsn, plan.commit_ts), (0x2000, 42));

        let mut rd = plan.replay().unwrap();
        let mut order = Vec::new();
        while let Some(item) = rd.next_item().unwrap() {
            if let PlanItem::Segment(s) = item {
                // Unmapped route: `_lsn` leads
                let chunks = s.chunks();
                order.extend(chunks.iter().map(|c| format!("{:?}", c.buffers[0].wire())));
            } else {
                assert!(
                    matches!(item, PlanItem::Control { .. }),
                    "no truncate planned"
                );
                order.push("e".to_string());
            }
        }
        let lsn = |v: u64| {
            let bytes = v.to_le_bytes();
            format!(
                "{:?}",
                Wire::Fixed {
                    width: 8,
                    bytes: &bytes
                }
            )
        };
        assert_eq!(
            order,
            [lsn(100), lsn(120), "e".into()],
            "heap after schema event has no mapping and is discarded"
        );
    }

    /// Unresolvable toast in the LAST row fails planning after earlier
    /// valid rows planned: nothing seals, so the executor never runs and
    /// the plan file unlinks with the abandoned writer. Store-backed
    /// resolver: disabled mode fills placeholders on miss instead
    #[tokio::test(flavor = "current_thread")]
    async fn detoast_failure_in_last_row_abandons_plan() {
        let tmp = tempfile::tempdir().unwrap();
        let mut b = XactBuffer::new(XactBufferConfig {
            drain_batch_rows: 1,
            ..cfg(tmp.path().to_path_buf())
        })
        .unwrap();
        let rel = descriptor(16601, TEXTOID);
        b.on_heap(heap(&rel, 90, build::text("ok"))).await.unwrap();
        b.on_heap(heap(
            &rel,
            100,
            Datum::External(ToastPointer {
                va_rawsize: 64,
                va_extinfo: 60,
                va_valueid: 9999,
                va_toastrelid: 16602,
            }),
        ))
        .await
        .unwrap();

        let mut view = MapView {
            routes: HashMap::from_iter([(rel.rel_name.clone(), route())]),
            dropped: HashSet::new(),
            applied: Vec::new(),
            unmapped: Vec::new(),
        };
        let resolver = ToastResolver::with_store(
            Arc::new(crate::toast::MemChunkStore::new()),
            Arc::new(crate::emit::stats::EmitterStats::default()),
        );
        let path = tmp.path().join("1.plan");
        let mut planner = planner(path.clone(), 1 << 20, usize::MAX, &mut view, &resolver);
        let mut drain = b
            .drain_committed(StashResolved::nothing_stashed(1), 42, 0x2000, &[], false)
            .await
            .unwrap();
        // 1-row slices: the valid row plans before the toast row fails
        let first = drain
            .next_batch(1, usize::MAX, None)
            .await
            .unwrap()
            .expect("valid row slice");
        planner.plan_batch(first).await.unwrap();
        let second = drain
            .next_batch(1, usize::MAX, None)
            .await
            .unwrap()
            .expect("toast row slice");
        let err = planner.plan_batch(second).await.unwrap_err();
        assert!(matches!(err, PlanError::Detoast(_)), "{err}");
        drain.finish().await.unwrap();
        drop(planner);
        assert!(!path.exists(), "failed plan unlinks");
    }

    /// Failing raw record LAST in the walk: earlier rows already planned,
    /// the drain's fold error surfaces before seal, so no `SealedPlan`
    /// exists for the executor — zero emitter calls for the whole xact
    #[tokio::test(flavor = "current_thread")]
    async fn failing_last_raw_after_planned_rows_abandons_plan() {
        let tmp = tempfile::tempdir().unwrap();
        let mut b = XactBuffer::new(cfg(tmp.path().to_path_buf())).unwrap();
        let rel = int4_descriptor(16610);
        b.stash_raw(1, multi_insert_raw(1, 100, 16610, &[1, 2]))
            .await
            .unwrap();
        let mut bad = multi_insert_raw(1, 120, 16610, &[3]);
        bad.main_data[0] = 0; // strip CONTAINS_NEW_TUPLE: ImageOnly on fold
        b.stash_raw(1, bad).await.unwrap();
        let stash = StashResolved::ordinary(1, rel.clone(), 0x50);

        let mut view = MapView {
            routes: HashMap::from_iter([(rel.rel_name.clone(), route())]),
            dropped: HashSet::new(),
            applied: Vec::new(),
            unmapped: Vec::new(),
        };
        let resolver = ToastResolver::disabled();
        let path = tmp.path().join("1.plan");
        let mut planner = planner(path.clone(), 1 << 20, usize::MAX, &mut view, &resolver);
        let mut drain = b
            .drain_committed(stash, 42, 0x2000, &[], false)
            .await
            .unwrap();
        let mut planned = 0usize;
        // 1-row slices: valid fanout rows plan before the bad record folds
        let err = loop {
            let batch = match drain.next_batch(1, usize::MAX, None).await {
                Ok(batch) => batch.expect("fold failure before EOF"),
                Err(e) => break e,
            };
            planned += batch.heaps.len();
            planner.plan_batch(batch).await.unwrap();
        };
        assert!(planned >= 1, "earlier valid rows planned before failure");
        let msg = err.to_string();
        assert!(
            msg.ends_with("failed closed: image-only operation"),
            "{msg}"
        );
        drop(planner);
        assert!(!path.exists(), "abandoned plan unlinks, nothing to execute");
    }

    /// Transaction larger than the buffer memory budget validates through
    /// disk spool end to end: xact rows spill at the 1 KiB budget, plan
    /// bytes cross the mem threshold into file mode, replay yields every
    /// row routed
    #[tokio::test(flavor = "current_thread")]
    async fn oversize_xact_validates_through_disk_spools() {
        let tmp = tempfile::tempdir().unwrap();
        let mut b = XactBuffer::new(cfg(tmp.path().to_path_buf())).unwrap();
        let rel = descriptor(16612, INT4OID);
        // Encoded rows of empty mappings cost about 21 bytes each
        const ROWS: usize = 64 * 1024;
        for i in 0..ROWS {
            b.on_heap(heap(&rel, 100 + i as u64, build::int4(i as i32)))
                .await
                .unwrap();
        }

        let mut view = MapView {
            routes: HashMap::from_iter([(rel.rel_name.clone(), route())]),
            dropped: HashSet::new(),
            applied: Vec::new(),
            unmapped: Vec::new(),
        };
        let resolver = ToastResolver::disabled();
        let mut planner = planner(
            tmp.path().join("1.plan"),
            1 << 30,
            4096,
            &mut view,
            &resolver,
        );
        let mut drain = b
            .drain_committed(StashResolved::nothing_stashed(1), 42, 0x2000, &[], false)
            .await
            .unwrap();
        while let Some(batch) = drain.next_batch(1024, usize::MAX, None).await.unwrap() {
            let is_final = batch.is_final;
            planner.plan_batch(batch).await.unwrap();
            if is_final {
                break;
            }
        }
        drain.finish().await.unwrap();
        let plan = planner.seal(0x2000, 42).unwrap();
        assert!(
            plan.path().is_some(),
            "plan crossed mem threshold into file spool"
        );
        let mut rd = plan.replay().unwrap();
        let mut rows = 0u64;
        // No controls planned, every row routed
        while let Some(PlanItem::Segment(s)) = rd.next_item().unwrap() {
            rows += s.rows;
            let want = s.rows;
            let encoded = s.chunks().iter().map(|c| c.rows() as u64).sum::<u64>();
            assert_eq!(want, encoded);
        }
        assert!(rd.next_item().unwrap().is_none(), "segments only");
        drop(rd);
        assert_eq!(rows, ROWS as u64);
    }

    /// Mirror-row refs and fences survive multi-batch planning re-based to
    /// plan-global indices: control `row_idx` and truncate cursors index
    /// the concatenation of carried batches
    #[tokio::test(flavor = "current_thread")]
    async fn mirror_rows_and_fences_rebase_globally() {
        use crate::xact::spill::ToastChunk;
        let tmp = tempfile::tempdir().unwrap();
        let mut b = XactBuffer::new(cfg(tmp.path().to_path_buf())).unwrap();
        let rel = descriptor(16605, INT4OID);
        for (seq, lsn) in [(0u32, 100u64), (1, 102)] {
            b.on_toast_chunk(
                ToastChunk {
                    db_oid: 0,
                    toast_relid: 16606,
                    value_id: 50,
                    chunk_seq: seq,
                    source_lsn: lsn,
                    blkno: 0,
                    offnum: 1 + seq as u16,
                    chunk_data: bytes::Bytes::from_static(b"abcd"),
                },
                1,
            )
            .await
            .unwrap();
            b.on_heap(heap(&rel, lsn + 1, build::int4(seq as i32)))
                .await
                .unwrap();
        }
        b.on_schema_event(
            1,
            104,
            SchemaEvent::Dropped {
                oid: 16699,
                rel_name: RelName::new("public", "other"),
                partition: None,
            },
        );
        let mut truncate = heap(&rel, 105, build::int4(0));
        truncate.decoded.op = HeapOp::Truncate;
        truncate.decoded.new = None;
        b.on_heap(truncate).await.unwrap();

        let mut view = MapView {
            routes: HashMap::from_iter([(rel.rel_name.clone(), route())]),
            dropped: HashSet::new(),
            applied: Vec::new(),
            unmapped: Vec::new(),
        };
        let resolver = ToastResolver::disabled();
        let mut planner = planner(
            tmp.path().join("1.plan"),
            1 << 20,
            usize::MAX,
            &mut view,
            &resolver,
        );
        let mut drain = b
            .drain_committed(StashResolved::nothing_stashed(1), 42, 0x2000, &[], true)
            .await
            .unwrap();
        while let Some(batch) = drain.next_batch(1, usize::MAX, None).await.unwrap() {
            let is_final = batch.is_final;
            planner.plan_batch(batch).await.unwrap();
            if is_final {
                break;
            }
        }
        drain.finish().await.unwrap();
        let plan = planner.seal(0x2000, 42).unwrap();
        let total_rows: usize = plan.row_batches.iter().map(|rb| rb.len()).sum();
        assert_eq!(total_rows, 2, "both chunk births carried");
        assert_eq!(plan.routed_count(), 3, "2 inserts + truncate");
        let mut rd = plan.replay().unwrap();
        let mut fences = Vec::new();
        while let Some(item) = rd.next_item().unwrap() {
            match item {
                PlanItem::Control { row_idx, .. } => fences.push(("event", row_idx)),
                PlanItem::Truncate { upto, .. } => fences.push(("truncate", upto)),
                PlanItem::Segment(_) => {}
            }
        }
        assert_eq!(
            fences,
            [("event", 2), ("truncate", 2)],
            "fences re-based to plan-global rows"
        );
    }

    /// Routed partial update fails the plan (no reconstruction path); the
    /// same row plans cleanly as an unmapped discard, matching the spec's
    /// "unmapped rows do not require validation for unreferenced columns"
    #[tokio::test(flavor = "current_thread")]
    async fn partial_update_fails_plan_only_when_routed() {
        for (routed, expect_err) in [(true, true), (false, false)] {
            let tmp = tempfile::tempdir().unwrap();
            let mut b = XactBuffer::new(cfg(tmp.path().to_path_buf())).unwrap();
            let rel = descriptor(16607, INT4OID);
            let mut partial = heap(&rel, 100, build::int4(1));
            partial.decoded.op = HeapOp::Update;
            partial.decoded.new.as_mut().unwrap().partial = true;
            b.on_heap(partial).await.unwrap();

            let mut view = MapView {
                routes: if routed {
                    HashMap::from_iter([(rel.rel_name.clone(), route())])
                } else {
                    HashMap::new()
                },
                dropped: HashSet::new(),
                applied: Vec::new(),
                unmapped: Vec::new(),
            };
            let resolver = ToastResolver::disabled();
            let path = tmp.path().join("1.plan");
            let mut planner = planner(path.clone(), 1 << 20, usize::MAX, &mut view, &resolver);
            let mut drain = b
                .drain_committed(StashResolved::nothing_stashed(1), 42, 0x2000, &[], false)
                .await
                .unwrap();
            let batch = drain
                .next_batch(8, usize::MAX, None)
                .await
                .unwrap()
                .expect("one slice");
            let res = planner.plan_batch(batch).await;
            drain.finish().await.unwrap();
            if expect_err {
                assert!(
                    matches!(res, Err(PlanError::PartialUpdate { lsn: 100 })),
                    "{res:?}"
                );
                drop(planner);
                assert!(!path.exists(), "failed plan unlinks");
            } else {
                res.unwrap();
                let plan = planner.seal(0x2000, 42).unwrap();
                assert_eq!(plan.routed_rows, 0, "unmapped partial heap is discarded");
                assert_eq!(plan.tables[0].heaps, 1);
            }
        }
    }

    /// Unmapped heaps skip the resolver entirely: the same unresolvable
    /// pointer plans cleanly when the view discards the relation
    #[tokio::test(flavor = "current_thread")]
    async fn unmapped_heap_skips_detoast() {
        let tmp = tempfile::tempdir().unwrap();
        let mut b = XactBuffer::new(cfg(tmp.path().to_path_buf())).unwrap();
        let rel = descriptor(16603, TEXTOID);
        b.on_heap(heap(
            &rel,
            100,
            Datum::External(ToastPointer {
                va_rawsize: 64,
                va_extinfo: 60,
                va_valueid: 9999,
                va_toastrelid: 16604,
            }),
        ))
        .await
        .unwrap();

        let mut view = MapView {
            routes: HashMap::new(),
            dropped: HashSet::new(),
            applied: Vec::new(),
            unmapped: Vec::new(),
        };
        let resolver = ToastResolver::disabled();
        let mut planner = planner(
            tmp.path().join("1.plan"),
            1 << 20,
            usize::MAX,
            &mut view,
            &resolver,
        );
        let mut drain = b
            .drain_committed(StashResolved::nothing_stashed(1), 42, 0x2000, &[], false)
            .await
            .unwrap();
        while let Some(batch) = drain.next_batch(8, usize::MAX, None).await.unwrap() {
            planner.plan_batch(batch).await.unwrap();
        }
        drain.finish().await.unwrap();
        let plan = planner.seal(0x2000, 42).unwrap();
        assert_eq!(
            plan.routed_rows, 0,
            "unmapped heap is counted without being stored"
        );
        assert_eq!(plan.tables[0].heaps, 1);
    }

    /// Model shadow, replayed ahead of planning: value bodies still in the
    /// toast index, dead or alive, with the LSN their chunks were born at.
    /// Chunks born after the referring row read as a later generation, as
    /// the xid ceiling judges them
    #[derive(Default)]
    struct ModelStore(std::sync::Mutex<HashMap<u32, (Vec<u8>, u64)>>);

    #[async_trait::async_trait]
    impl crate::toast::ChunkStore for ModelStore {
        async fn fetch_many(
            &self,
            _db_oid: u32,
            _toast_relid: u32,
            values: &[(u32, usize)],
            max_lsn: u64,
        ) -> Result<Vec<crate::toast::fetched::FetchedValue>, crate::toast::ChunkStoreError>
        {
            use crate::toast::fetched::FetchedValue;
            let index = self.0.lock().unwrap();
            Ok(values
                .iter()
                .map(|(id, _)| match index.get(id) {
                    Some((_, born)) if *born > max_lsn => FetchedValue::Generation,
                    Some((body, _)) => FetchedValue::Assembled(body.clone()),
                    None => FetchedValue::Missing,
                })
                .collect())
        }
    }

    /// Value of every planned row, in plan order
    async fn plan_values(
        b: &mut XactBuffer,
        xid: u32,
        rel: &Arc<RelDescriptor>,
        resolver: &ToastResolver,
        dir: &std::path::Path,
    ) -> Vec<Datum> {
        let mut view = MapView {
            routes: HashMap::from_iter([(rel.rel_name.clone(), text_route())]),
            dropped: HashSet::new(),
            applied: Vec::new(),
            unmapped: Vec::new(),
        };
        let path = dir.join(format!("{xid}.plan"));
        let commit = u64::from(xid) << 12 | 0x100;
        let mut planner =
            planner(path, 1 << 20, usize::MAX, &mut view, resolver).with_commit_lsn(commit);
        let stash = StashResolved::nothing_stashed(xid);
        let mut drain = b
            .drain_committed(stash, 0, commit, &[], false)
            .await
            .unwrap();
        let mut done = false;
        while !done && let Some(batch) = drain.next_batch(1, usize::MAX, None).await.unwrap() {
            done = batch.is_final;
            planner.plan_batch(batch).await.unwrap();
        }
        drain.finish().await.unwrap();
        let plan = planner.seal(commit, 0).unwrap();
        let mut rd = plan.replay().unwrap();
        let mut out = Vec::new();
        while let Some(item) = rd.next_item().unwrap() {
            let PlanItem::Segment(s) = item else { continue };
            for c in &s.chunks() {
                out.extend(c.cells().into_iter().flatten());
            }
        }
        out
    }

    /// Value ids come from a tiny wrapping OID space, as in PostgreSQL only
    /// once every chunk of the previous value is vacuumed, truncated or
    /// rewritten away; rewrites assign ids no WAL birth shows. Shadow and
    /// prescan run up to a few commits ahead of planning. Whatever the
    /// sequence, lead and budget, a row using read-ahead carries the value
    /// its pointer names at that commit whenever a store read at planning
    /// does, and NULL at worst
    #[tokio::test(flavor = "current_thread")]
    async fn read_ahead_plans_what_the_store_holds() {
        const TOAST: u32 = 16700;
        const OIDS: u32 = 5;
        let tmp = tempfile::tempdir().unwrap();
        let rel = descriptor(16699, TEXTOID);
        let text = |body: &[u8]| build::text(String::from_utf8(body.to_vec()).unwrap());
        let row = |xid, lsn, op, vid| {
            let t = Some(DecodedTuple {
                columns: vec![Some(Datum::External(ToastPointer {
                    va_rawsize: 12,
                    va_extinfo: 8,
                    va_valueid: vid,
                    va_toastrelid: TOAST,
                }))],
                partial: false,
            });
            let delete = op == HeapOp::Delete;
            DescribedHeap {
                decoded: DecodedHeap {
                    rfn: rel.rfn,
                    xid,
                    source_lsn: lsn,
                    op,
                    new: if delete { None } else { t.clone() },
                    old: if delete { t } else { None },
                },
                descriptor: rel.clone(),
                descriptor_valid_from: 0x40,
            }
        };
        let mut reads = 0;
        for seed in 1..=200u64 {
            let mut rng = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15);
            let mut below = |n: u64| {
                rng ^= rng << 13;
                rng ^= rng >> 7;
                rng ^= rng << 17;
                (rng % n) as u32
            };
            let store = Arc::new(ModelStore::default());
            let stats = Arc::new(crate::emit::stats::EmitterStats::default());
            let plain = ToastResolver::with_store(store.clone(), stats.clone());
            // Small and large speculative budgets
            let budget = [4096, 1 << 20][seed as usize % 2];
            let ahead = plain
                .clone()
                .with_budget(crate::budget::MemoryBudget::with_leaf_reserve(
                    budget,
                    budget / 2,
                ))
                .with_read_ahead();
            let lead = below(4) as usize;
            let dir = tmp.path().join(seed.to_string());
            std::fs::create_dir(&dir).unwrap();
            let mut bufs =
                [cfg(dir.clone()), cfg(dir.clone())].map(|c| XactBuffer::new(c).unwrap());
            let mut index: HashMap<u32, (Vec<u8>, u64)> = HashMap::new();
            let mut dead: HashSet<u32> = HashSet::new();
            let mut rows: Vec<u32> = Vec::new();
            let mut next_oid = 1;
            let mut queued = std::collections::VecDeque::new();
            for c in 0..80u32 {
                let (xid, lsn) = (c + 10, u64::from(c + 10) << 12);
                let mut new_oid = |index: &HashMap<u32, (Vec<u8>, u64)>, taken: &[u32]| {
                    (0..OIDS).find_map(|_| {
                        let o = next_oid;
                        next_oid = next_oid % OIDS + 1;
                        (!index.contains_key(&o) && !taken.contains(&o)).then_some(o)
                    })
                };
                let mut want = Vec::new();
                let mut events = Vec::new();
                let pick = (!rows.is_empty()).then(|| below(rows.len() as u64) as usize);
                match (below(10), pick) {
                    (0..=2, _) | (6, Some(_)) => {
                        let Some(vid) = new_oid(&index, &[]) else {
                            continue;
                        };
                        let body = format!("v{c:03}s{seed:03}").into_bytes();
                        index.insert(vid, (body.clone(), lsn));
                        want.push(text(&body));
                        events.push((Some((vid, body)), row(xid, lsn + 8, HeapOp::Insert, vid)));
                        match pick {
                            // Value change: old id dies with the update
                            Some(r) if below(2) == 0 => {
                                dead.insert(rows[r]);
                                events[0].1.decoded.op = HeapOp::Update;
                                rows[r] = vid;
                            }
                            _ => rows.push(vid),
                        }
                    }
                    (3..=5, Some(r)) => {
                        want.push(text(&index[&rows[r]].0));
                        events.push((None, row(xid, lsn, HeapOp::Update, rows[r])));
                    }
                    (7, Some(r)) => {
                        let vid = rows.swap_remove(r);
                        want.push(text(&index[&vid].0));
                        events.push((None, row(xid, lsn, HeapOp::Delete, vid)));
                        dead.insert(vid);
                    }
                    (8, _) => {
                        index.retain(|vid, _| !dead.contains(vid));
                        dead.clear();
                    }
                    (9, _) if below(2) == 0 => {
                        let mut t = row(xid, lsn, HeapOp::Truncate, 0);
                        t.decoded.new = None;
                        events.push((None, t));
                        index.clear();
                        dead.clear();
                        rows.clear();
                        // Rows a later TRUNCATE supersedes discard unplanned
                        while below(2) == 0
                            && let Some(vid) = new_oid(&index, &[])
                        {
                            index.insert(vid, (format!("t{c:03}v{vid:03}").into_bytes(), lsn));
                            rows.push(vid);
                        }
                    }
                    (9, _) => {
                        // Rewrite keeps live values, some under fresh ids
                        index.retain(|vid, _| !dead.contains(vid));
                        dead.clear();
                        for r in 0..rows.len() {
                            if below(2) == 0
                                && let Some(vid) = new_oid(&index, &rows)
                            {
                                let (body, _) = index.remove(&rows[r]).unwrap();
                                index.insert(vid, (body, lsn));
                                rows[r] = vid;
                            }
                        }
                        for b in &mut bufs {
                            b.on_toast_barrier(xid, lsn, TOAST, lsn);
                        }
                    }
                    _ => continue,
                }
                *store.0.lock().unwrap() = index.clone();
                // An update that aborts leaves its read ahead unconsumed
                if let Some(&vid) = rows.get(below(rows.len() as u64 * 4 + 1) as usize) {
                    let h = row(1_000_000 + c, lsn + 0x40, HeapOp::Update, vid);
                    for b in &mut bufs {
                        b.on_heap(h.clone()).await.unwrap();
                        b.abort(1_000_000 + c, crate::pos::Pos::new(lsn + 0x80), &[])
                            .await
                            .unwrap();
                    }
                    events.push((None, h));
                }
                for (born, h) in &events {
                    // Prescan reads ahead the values rows keep
                    if born.is_none()
                        && let Some(t) = h.decoded.new.as_ref().or(h.decoded.old.as_ref())
                        && let Some(Datum::External(p)) = t.columns[0]
                    {
                        ahead.read_ahead(rel.rfn.db_node, p, h.decoded.source_lsn);
                        tokio::task::yield_now().await;
                    }
                    if h.decoded.xid >= 1_000_000 {
                        continue;
                    }
                    for b in &mut bufs {
                        if let Some((vid, body)) = born {
                            let chunk = crate::xact::spill::ToastChunk {
                                db_oid: rel.rfn.db_node,
                                toast_relid: TOAST,
                                value_id: *vid,
                                chunk_seq: 0,
                                source_lsn: lsn,
                                blkno: 0,
                                offnum: 1,
                                chunk_data: body.clone().into(),
                            };
                            b.on_toast_chunk(chunk, xid).await.unwrap();
                        }
                        b.on_heap(h.clone()).await.unwrap();
                    }
                }
                queued.push_back((xid, want));
                while queued.len() > lead || (c == 79 && !queued.is_empty()) {
                    let (xid, want) = queued.pop_front().unwrap();
                    let [b0, b1] = &mut bufs;
                    let read = plan_values(b0, xid, &rel, &plain, &dir).await;
                    let served = plan_values(b1, xid, &rel, &ahead, &dir).await;
                    assert_eq!(read.len(), want.len());
                    assert_eq!(served.len(), want.len());
                    for ((w, r), s) in want.iter().zip(&read).zip(&served) {
                        assert!(
                            s == w || r != w && *s == Datum::Null,
                            "seed {seed} xid {xid}: {s:?} {r:?} {w:?}"
                        );
                    }
                }
            }
            reads += stats
                .toast_values_read_ahead
                .load(std::sync::atomic::Ordering::Relaxed);
        }
        assert!(reads > 1000, "{reads} speculative reads");
    }
}
