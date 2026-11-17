//! Per-source-database wiring: descriptor log, catalog capture, TOAST
//! resolver, and the decode chain each database owns.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::Context;
use foldhash::HashSet;
use tokio::sync::Mutex;
use walrus::pg::backup::format_pg_lsn;
use walshadow::config::{CliOverrides, ConfigResolver, ResolverBoot};
use walshadow::desc_log::{ANCESTRY_VERSION, DOMAIN_ELEM_VERSION, DescriptorLog};
use walshadow::emit::stats::EmitterStats;
use walshadow::emitter_config::{EmitterConfig, SourceConn};
use walshadow::mapping::InitialLoadMode;
use walshadow::pos::{Floor, Pos, RawStart};
use walshadow::schema::RelName;
use walshadow::shadow_catalog::ShadowCatalog;
use walshadow::source_db::{DbLink, SourceDb};
use walshadow::task_scope::TaskScope;

use crate::args::{Args, cli_base};
use crate::runtime_cfg::{apply_toml_initial_loads, load_runtime_config, refresh_mapping};
use crate::session::SessionTasks;

pub(crate) struct SourceDbInputs<'a> {
    pub(crate) args: &'a Args,
    pub(crate) conn: &'a DbLink,
    /// `conn`'s `[ch]` view
    pub(crate) cfg: EmitterConfig,
    /// `[source] dbname`: the one database a cluster backup can load
    pub(crate) primary: bool,
    /// Destinations every followed database has claimed
    pub(crate) desc_log: &'a Arc<DescriptorLog>,
    /// Backfill ledger lives here, beside this database's descriptor log
    pub(crate) spill_dir: PathBuf,
    pub(crate) source: &'a SourceConn,
    pub(crate) oracle: &'a Option<Arc<walshadow::oracle::Oracle>>,
    pub(crate) history_rx:
        tokio::sync::watch::Receiver<Arc<walshadow::source::timeline::TimelineHistory>>,
    pub(crate) budget: &'a walshadow::budget::MemoryBudget,
    pub(crate) stats: &'a Arc<EmitterStats>,
    pub(crate) source_major: u32,
    pub(crate) raw_start: Pos<RawStart>,
    /// Relations shadow can serve TOAST for, absent unless `[toast] mode = shadow`
    pub(crate) shadow_toast_held: Option<&'a walshadow::filter::shadow_relations::ShadowHeld>,
    pub(crate) system_id: u64,
    pub(crate) pending_rows: &'a walshadow::visibility_pending::SharedPendingLedger,
    pub(crate) tasks: &'a mut SessionTasks,
    pub(crate) backfills: &'a TaskScope,
    pub(crate) toastdb: Option<&'a walshadow::toastdb::ToastDb>,
    pub(crate) insert_gate: &'a Arc<walshadow::ch::InsertGate>,
    pub(crate) stages: &'a Arc<walshadow::ops::stages::Stages>,
}

pub(crate) struct BuiltSourceDb {
    pub(crate) db: Arc<SourceDb>,
    pub(crate) resolver: Arc<ConfigResolver>,
    pub(crate) applicator: walshadow::ch_ddl::DdlApplicator,
    pub(crate) backfiller: Arc<walshadow::copy_backfill::CopyBackfiller>,
}

/// Wire one database's routing map, config resolver, DDL applicator and
/// backfiller, then re-materialise its opt-in scope
pub(crate) async fn build_source_db(input: SourceDbInputs<'_>) -> anyhow::Result<BuiltSourceDb> {
    let args = input.args;
    let conn = input.conn;
    let desc_log = input.desc_log;
    let raw_start = input.raw_start;
    let mut cfg = input.cfg;
    // Live routing map shared by DDL applicator + route planning. The
    // refresher below rewrites it on every republished snapshot.
    let mapping = walshadow::mapping::mapping_handle(cfg.tables.clone());
    // Resolver merges CLI over TOML and publishes ResolvedConfig on
    // the watch substrate; SIGHUP re-reads TOML and republishes. The
    // mapping refresher + DDL applicator subscribe.
    let cli_overrides = CliOverrides {
        drop_table_strategy: args.drop_table_strategy,
        flush_timeout: args
            .ch_flush_timeout_ms
            .map(std::time::Duration::from_millis),
        source_slot: args.slot.clone(),
    };
    // Runtime-config overlay (§7): seed the resolver from this database's
    // config_* tables over a sidecar libpq connection. Post-seed writes
    // arrive live off the WAL stream. Refuse to start if the named schema is
    // not installed — explicit opt-in means the operator expects the overlay
    // present.
    let mut overlay = walshadow::runtime_config::ConfigOverlay::default();
    let mut seeded_table_rows: Vec<(RelName, walshadow::runtime_config::TableRow)> = Vec::new();
    if let Some(schema) = cfg.runtime_config_schema.clone() {
        let client = open_source_sql_client(input.source, &conn.name)
            .await
            .context("sidecar sql for runtime-config seed")?;
        (overlay, seeded_table_rows) = load_runtime_config(&client, &schema)
            .await
            .context("seed runtime config overlay")?;
    }
    let (resolver, config_rx) = ConfigResolver::new(
        &cfg,
        cli_overrides,
        args.ch_config.clone(),
        cli_base(args),
        mapping.clone(),
        ResolverBoot {
            overlay,
            shadow_toast: input.shadow_toast_held.cloned(),
        },
    );
    if let Some(held) = input.shadow_toast_held {
        // Check configured tables here because they bypass opt-in
        // Preserve exclusions across SIGHUP reloads
        let descs = conn
            .catalog
            .lock()
            .await
            .descriptors_by_name(cfg.tables.keys())
            .await?;
        for rel in
            walshadow::toast::shadow_landing::unserved_rels(&conn.catalog, held, &descs).await?
        {
            resolver.exclude_table(&rel).await;
        }
    }
    input.tasks.spawn(
        "mapping refresher",
        refresh_mapping(config_rx.clone(), mapping.clone()),
    );
    {
        let rc = config_rx.borrow();
        cfg.row_budget = rc.row_budget;
        cfg.byte_budget = rc.byte_budget;
        cfg.flush_timeout = rc.flush_timeout;
        cfg.compression = rc.compression;
        cfg.retry.max_attempts = rc.retry_max_attempts;
    }
    // DDL applicator owned by the reorder coordinator so ALTER /
    // CREATE / DROP / TRUNCATE apply inside the barrier, after
    // earlier data is durable. Seeds DDL config from the resolved
    // snapshot; refreshes per apply as the resolver republishes.
    let ddl_cfg = walshadow::ch_ddl::DdlConfig::from_resolved(
        &config_rx.borrow(),
        walshadow::ch_ddl::DdlBoot::from_emitter(&cfg),
    );
    let dest = walshadow::config::DestEmitter::new(Arc::new(cfg.clone()), Some(config_rx.clone()));
    let mut applicator = walshadow::ch_ddl::DdlApplicator::new(
        dest.clone(),
        ddl_cfg,
        mapping.clone(),
        config_rx.clone(),
    )
    .await
    .context("init DDL applicator")?
    .with_resolver(resolver.clone())
    .with_oracle(input.oracle.clone());
    // Backfiller for `initial_load` opt-ins (COPY / backup-sourced):
    // own source session + CH tail per backfill or pass, spill-dir
    // ledger dedups restarts. Wired whenever the emitter runs, since an
    // opt-in arriving later over the control socket or the overlay would
    // otherwise silently skip its backfill; idle it costs one ledger read.
    let mut pg = input.source.to_pg_config();
    pg.database = conn.name.clone();
    let backfiller = Arc::new(
        walshadow::copy_backfill::CopyBackfiller::new(
            pg,
            dest.clone(),
            input.insert_gate.clone(),
            input.toastdb.cloned(),
            mapping.clone(),
            input.stats.clone(),
            input.stages.clone(),
            conn.catalog.clone(),
            desc_log.clone(),
            &input.spill_dir,
            Some(config_rx.clone()),
            input.history_rx,
            Some(input.budget.clone()),
            input.oracle.clone(),
            input.source_major,
            input.system_id,
            input.pending_rows.clone(),
            input.backfills.clone(),
        )
        .await
        .context("load backfill ledger")?
        .with_backup_loads(input.primary),
    );
    let backfiller_effects: Arc<dyn walshadow::opt_in::Backfiller> = backfiller.clone();
    // Re-materialise per-table opt-in scope from the seeded config_table
    // rows. Live edits arrive off WAL via the reorder coordinator, but a
    // restart replays WAL from past these rows' commit LSN, so the seed
    // is the only chance to rebuild their scope (the CH tables persist).
    // `raw_start` is the backfill boundary S for a first-seen
    // `initial_load` row: COPY covers commits before it, WAL the rest;
    // the ledger resumes/no-ops rows seen on an earlier boot.
    for (rel, row) in &seeded_table_rows {
        if row.replicate.is_some() && !row.is_pattern() {
            walshadow::opt_in::apply_table_opt_in(
                &resolver,
                &mut applicator,
                &conn.catalog,
                &backfiller_effects,
                rel,
                row,
                raw_start.get(),
            )
            .await
            .context(format!("seed opt-in for {rel}"))?;
        }
    }
    for (rel, row) in &cfg.table_opt_ins {
        if row.replicate.is_some() {
            walshadow::opt_in::apply_table_opt_in(
                &resolver,
                &mut applicator,
                &conn.catalog,
                &backfiller_effects,
                rel,
                row,
                raw_start.get(),
            )
            .await
            .context(format!("config opt-in for {rel}"))?;
        }
    }
    let pattern_scoped: Vec<(RelName, walshadow::runtime_config::TableRow)> = {
        let snap = config_rx.borrow();
        let config_schema = cfg.runtime_config_schema.as_deref();
        snap.rules.pattern_scoped(
            || desc_log.user_rel_names_at(raw_start.get(), config_schema),
            |rel| snap.tables.contains_key(rel),
        )
    };
    for (rel, row) in &pattern_scoped {
        walshadow::opt_in::apply_table_opt_in(
            &resolver,
            &mut applicator,
            &conn.catalog,
            &backfiller_effects,
            rel,
            row,
            raw_start.get(),
        )
        .await
        .context(format!("pattern opt-in for {rel}"))?;
    }
    let sql_scoped_tables: HashSet<RelName> = seeded_table_rows
        .iter()
        .filter(|(_, row)| row.replicate.is_some() && !row.is_pattern())
        .chain(pattern_scoped.iter())
        .map(|(rel, _)| rel.clone())
        .collect();
    let active_tables: HashSet<RelName> = config_rx.borrow().tables.keys().cloned().collect();
    apply_toml_initial_loads(
        &conn.catalog,
        &backfiller,
        &cfg.table_initial_loads,
        &active_tables,
        &sql_scoped_tables,
        raw_start.get(),
    )
    .await?;
    // Baseline seeding suppresses the Added event for pinned mappings, so a
    // plain TOML mapping (no initial_load, no opt-in) would tail into a
    // missing CH table. Ensure those dests here; the others own their copy.
    let pinned = active_tables.iter().filter(|rel| {
        let has_initial_load = cfg
            .table_initial_loads
            .get(*rel)
            .is_some_and(|m| *m != InitialLoadMode::None);
        !sql_scoped_tables.contains(*rel) && !has_initial_load
    });
    let descs = conn
        .catalog
        .lock()
        .await
        .descriptors_by_name(pinned)
        .await
        .context("resolve descriptors for pinned mappings")?;
    for desc in descs {
        let what = format!("ensure CH dest for pinned mapping {}", desc.rel_name);
        applicator.add(&desc).await.context(what)?;
    }
    Ok(BuiltSourceDb {
        db: Arc::new(SourceDb::new(
            conn,
            desc_log.clone(),
            cfg,
            mapping,
            Some((resolver.clone(), config_rx)),
        )),
        resolver,
        applicator,
        backfiller,
    })
}

/// Without `[ch]` a database routes nothing, so it needs no mapping or resolver
pub(crate) fn metrics_only_db(conn: &DbLink, desc_log: &Arc<DescriptorLog>) -> SourceDb {
    SourceDb::new(
        conn,
        desc_log.clone(),
        EmitterConfig::default(),
        walshadow::mapping::mapping_handle(Default::default()),
        None,
    )
}

pub(crate) struct DescLogInputs<'a> {
    pub(crate) args: &'a Args,
    /// Spill subdirectory holding this database's log files
    pub(crate) dir: &'a Path,
    pub(crate) dbname: &'a str,
    pub(crate) catalog: &'a Arc<Mutex<ShadowCatalog>>,
    pub(crate) identity: walshadow::desc_log::DescLogIdentity,
    pub(crate) lineage: &'a [u32],
    pub(crate) manifest_present: bool,
    pub(crate) start_lsn_override: Option<Pos<RawStart>>,
    pub(crate) raw_start: Pos<RawStart>,
    pub(crate) aligned: Pos<Floor>,
}

/// Open one database's descriptor log, seeding a baseline when it is empty
pub(crate) async fn open_db_desc_log(
    input: DescLogInputs<'_>,
) -> anyhow::Result<Arc<DescriptorLog>> {
    let args = input.args;
    let dir = input.dir;
    // A resumed manifest implies prior progress whose records the log must
    // cover; an empty/missing log there means it was lost — decode would
    // read uncovered intervals. `--ignore-cursor` discards both.
    let log_files_present = dir.join(walshadow::desc_log::TAIL_FILE).exists()
        || dir.join(walshadow::desc_log::CKPT_FILE).exists();
    let attaching = dir.join(ATTACH_MARKER).exists();
    anyhow::ensure!(
        !input.manifest_present || log_files_present || attaching || args.ignore_cursor,
        "manifest present but descriptor log missing in {}; \
         re-bootstrap or pass --ignore-cursor",
        dir.display(),
    );
    if args.ignore_cursor {
        discard_desc_log(dir).await?;
    }
    let types = if DescriptorLog::predates(dir, DOMAIN_ELEM_VERSION).await? {
        Some(input.catalog.lock().await.type_rows().await?)
    } else {
        None
    };
    if DescriptorLog::predates(dir, ANCESTRY_VERSION).await?
        && let Some(d) = (input.catalog.lock().await.fetch_all_descriptors().await?.1)
            .into_iter()
            .find(|d| d.is_partition())
    {
        anyhow::bail!(
            "descriptor log for database {} predates partition routing and {} is a \
             partition; re-bootstrap",
            input.dbname,
            d.rel_name,
        );
    }
    let open = || async {
        DescriptorLog::open_on_branch(dir, input.identity.clone(), input.lineage, types.as_ref())
            .await
            .map(Arc::new)
            .context(format!("open descriptor log for database {}", input.dbname))
    };
    let desc_log = open().await?;
    if let Some(lsn) = input.start_lsn_override {
        check_start_lsn(lsn, desc_log.floor_at_write(), desc_log.head())?;
    }
    let desc_log = cover_start(
        desc_log,
        dir,
        input.dbname,
        input.aligned,
        input.manifest_present,
        open,
    )
    .await?;
    if desc_log.is_empty() {
        // Baseline snapshot: every eligible rel as of shadow's position,
        // valid from the aligned start so the prefix re-read decodes
        // (newest-shape reader of older tuples — the safe bias direction).
        // Boundaries at or below covered_through are baked in and skip.
        let (replay_lsn, descs) = input
            .catalog
            .lock()
            .await
            .fetch_all_descriptors()
            .await
            .context(format!("descriptor log boot seed for {}", input.dbname))?;
        let covered_through = input.raw_start.get().max(replay_lsn);
        let entries = descs
            .into_iter()
            .map(|d| {
                Arc::new(walshadow::desc_log::LogEntry {
                    valid_from: input.aligned.get(),
                    oid: d.oid,
                    rfn: d.rfn,
                    value: walshadow::desc_log::LogValue::Present(Arc::new(d)),
                })
            })
            .collect();
        desc_log
            .seed(
                walshadow::desc_log::BatchRecord {
                    captured_at: covered_through,
                    commit_lsn: 0,
                    observations: Vec::new(),
                    ambiguities: Vec::new(),
                    entries,
                },
                covered_through,
            )
            .await
            .context(format!("seed descriptor log for {}", input.dbname))?;
        tracing::info!(
            target: "walshadow::desc_log",
            dbname = %input.dbname,
            covered_through = format_pg_lsn(covered_through).to_string(),
            "descriptor log seeded",
        );
    }
    if attaching {
        tokio::fs::remove_file(dir.join(ATTACH_MARKER))
            .await
            .context(format!("clear attach marker in {}", dir.display()))?;
    }
    Ok(desc_log)
}

/// `--start-lsn` must land where the descriptor log holds shape history
fn check_start_lsn(lsn: Pos<RawStart>, floor: Pos<Floor>, head: u64) -> anyhow::Result<()> {
    anyhow::ensure!(
        lsn.get() >= floor.get(),
        "--start-lsn {lsn} below descriptor log floor {floor}; no shape history \
         survives there — --ignore-cursor or re-bootstrap",
    );
    let head_lsn = format_pg_lsn(head);
    anyhow::ensure!(
        head == 0 || lsn.get() <= head,
        "--start-lsn {lsn} beyond descriptor log head {head_lsn}; boundaries in \
         between were never captured — --ignore-cursor re-baselines",
    );
    Ok(())
}

/// Below the seed every seeded relation's record reads as not covered and
/// skips undecoded. With a manifest behind the log that is lost history, so
/// refuse; without one no run behind it made progress durable, so `Some`
/// asks for a re-seed at start
fn reseed_below_start(
    seeded: Option<u64>,
    start: Pos<Floor>,
    manifest_present: bool,
) -> anyhow::Result<Option<u64>> {
    let Some(seeded) = seeded.filter(|&s| start.get() < s) else {
        return Ok(None);
    };
    anyhow::ensure!(
        !manifest_present,
        "start {start} below descriptor log coverage from {}; records in between would \
         skip undecoded — --ignore-cursor re-seeds the log at the start, or re-bootstrap",
        format_pg_lsn(seeded),
    );
    Ok(Some(seeded))
}

/// Reopen `desc_log` empty when [`reseed_below_start`] asks for a re-seed
async fn cover_start<F: Future<Output = anyhow::Result<Arc<DescriptorLog>>>>(
    desc_log: Arc<DescriptorLog>,
    dir: &Path,
    dbname: &str,
    start: Pos<Floor>,
    manifest_present: bool,
    open: impl Fn() -> F,
) -> anyhow::Result<Arc<DescriptorLog>> {
    let Some(seeded) = reseed_below_start(desc_log.seed_valid_from(), start, manifest_present)
        .context(format!("descriptor log in {}", dir.display()))?
    else {
        return Ok(desc_log);
    };
    tracing::warn!(
        target: "walshadow::desc_log",
        dbname,
        %start,
        seeded_from = format_pg_lsn(seeded).to_string(),
        "descriptor log seeded above start with no manifest behind it; re-seeding",
    );
    drop(desc_log);
    discard_desc_log(dir).await?;
    open().await
}

async fn discard_desc_log(dir: &Path) -> anyhow::Result<()> {
    for f in [
        walshadow::desc_log::CKPT_FILE,
        walshadow::desc_log::TAIL_FILE,
    ] {
        let path = dir.join(f);
        match tokio::fs::remove_file(&path).await {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e).with_context(|| format!("discard {}", path.display())),
        }
    }
    Ok(())
}

pub(crate) const ATTACH_MARKER: &str = "attach-pending";

pub(crate) async fn list_databases(
    client: &tokio_postgres::Client,
) -> anyhow::Result<foldhash::HashMap<String, u32>> {
    let rows = client
        .query("SELECT datname, oid FROM pg_database", &[])
        .await?;
    Ok(rows.iter().map(|r| (r.get(0), r.get(1))).collect())
}

/// Source sidecar connection to one database, for config seeding and COPY
pub(crate) async fn open_source_sql_client(
    source: &SourceConn,
    dbname: &str,
) -> anyhow::Result<tokio_postgres::Client> {
    let mut cfg = source.to_pg_config();
    cfg.database = dbname.to_string();
    let client = walshadow::source_feed::open_sql_client(&cfg)
        .await
        .context(format!("open sql client for database {dbname}"))?;
    Ok(client)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn start_lsn_must_sit_inside_descriptor_history() {
        let (floor, head) = (Pos::new(0x100), 0x300);
        assert!(check_start_lsn(Pos::new(0x200), floor, head).is_ok());
        assert!(
            check_start_lsn(Pos::new(0x400), floor, 0).is_ok(),
            "empty log has no head"
        );
        let below = check_start_lsn(Pos::new(0x80), floor, head).unwrap_err();
        assert!(
            below.to_string().contains("below descriptor log floor"),
            "{below}"
        );
        let beyond = check_start_lsn(Pos::new(0x400), floor, head).unwrap_err();
        assert!(
            beyond
                .to_string()
                .contains("beyond descriptor log head 0/300"),
            "{beyond}"
        );
    }

    const SEED: u64 = 0x5FA_6B00_0000;

    #[test]
    fn start_at_or_above_seed_keeps_the_log() {
        for manifest in [false, true] {
            assert_eq!(
                reseed_below_start(Some(SEED), Pos::new(SEED), manifest).unwrap(),
                None
            );
            assert_eq!(
                reseed_below_start(Some(SEED), Pos::new(SEED + 1), manifest).unwrap(),
                None
            );
            assert_eq!(
                reseed_below_start(None, Pos::new(1), manifest).unwrap(),
                None
            );
        }
    }

    /// A restart that never wrote a manifest seeded at the source head; the
    /// operator's earlier `--start-lsn` must not decode against it
    #[test]
    fn start_below_seed_without_manifest_reseeds() {
        assert_eq!(
            reseed_below_start(Some(SEED), Pos::new(0x5AA_FF00_0000), false).unwrap(),
            Some(SEED)
        );
    }

    #[test]
    fn start_below_seed_with_manifest_is_refused() {
        let err = reseed_below_start(Some(SEED), Pos::new(0x5AA_FF00_0000), true).unwrap_err();
        let msg = format!("{err:#}");
        assert!(msg.contains("5FA/6B000000"), "{msg}");
        assert!(msg.contains("--ignore-cursor"), "{msg}");
    }

    async fn open_log(dir: &Path) -> anyhow::Result<Arc<DescriptorLog>> {
        let identity = walshadow::desc_log::DescLogIdentity {
            pg_major: 17,
            system_id: "7300000000000000001".into(),
            timeline: 1,
            db_oid: 5,
            wal_seg_size: walshadow::record::WAL_SEG_SIZE as u32,
        };
        Ok(Arc::new(DescriptorLog::open(dir, identity).await?))
    }

    #[tokio::test]
    async fn start_below_seed_without_manifest_reopens_empty() {
        use walshadow::desc_log::{BatchRecord, LogEntry, LogValue};
        let tmp = tempfile::tempdir().unwrap();
        let log = open_log(tmp.path()).await.unwrap();
        let entry = LogEntry {
            valid_from: SEED,
            oid: 16384,
            rfn: walrus::pg::walparser::RelFileNode {
                spc_node: 1663,
                db_node: 5,
                rel_node: 16384,
            },
            value: LogValue::Dropped,
        };
        let batch = BatchRecord {
            captured_at: SEED,
            commit_lsn: 0,
            observations: Vec::new(),
            ambiguities: Vec::new(),
            entries: vec![Arc::new(entry)],
        };
        log.seed(batch, SEED).await.unwrap();
        let open = || open_log(tmp.path());
        let log = cover_start(log, tmp.path(), "db", Pos::new(SEED), false, open)
            .await
            .unwrap();
        assert!(!log.is_empty());
        let log = cover_start(log, tmp.path(), "db", Pos::new(SEED - 1), false, open)
            .await
            .unwrap();
        assert!(log.is_empty());
        assert!(open_log(tmp.path()).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn discard_reports_undeletable_log_file() {
        let tmp = tempfile::tempdir().unwrap();
        std::fs::create_dir(tmp.path().join(walshadow::desc_log::CKPT_FILE)).unwrap();
        let err = discard_desc_log(tmp.path()).await.unwrap_err();
        assert!(format!("{err:#}").starts_with("discard "), "{err:#}");
    }
}
