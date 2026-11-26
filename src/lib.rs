//! Schema-only Postgres and WAL replay catalog mirror for CDC
//!
//! Keep WAL parsing internals private. Expose contract modules for schema,
//! records, mappings, PostgreSQL paths, ClickHouse transport, and backfill
//! requests

/// `<crate version> (<git sha>)`, what every binary prints for `--version`.
/// The sha comes from build.rs
pub const VERSION: &str = concat!(
    env!("CARGO_PKG_VERSION"),
    " (",
    env!("WALSHADOW_GIT_SHA"),
    ")"
);

/// `info_span!(target: "walshadow::trace", …)` when `$on`, else a no-op span
/// (fields unevaluated on the unsampled path).
macro_rules! trace_span {
    ($on:expr, $($span:tt)+) => {
        if $on {
            tracing::info_span!(target: "walshadow::trace", $($span)+)
        } else {
            tracing::Span::none()
        }
    };
}

pub mod ascii_buf;
#[macro_use]
pub mod atomic_stats;
pub mod backfill;
pub mod budget;
pub mod catalog;
pub mod ch;
pub mod column_rules;
pub mod config;
#[cfg(feature = "test-support")]
pub mod crash_test;
mod cursor;
pub mod decode;
pub mod dsn;
pub mod emit;
pub mod emitter_config;
pub mod filter;
pub mod fs;
mod label_class;
pub mod mapping;
#[doc(hidden)]
pub mod mimalloc;
pub mod ops;
pub mod pg;
pub mod pos;
pub mod record;
pub mod runtime_config;
pub mod schema;
pub mod source;
pub mod source_db;
pub mod table_rules;
pub mod task_scope;
pub mod ticker;
pub mod toast;
pub mod toastdb;
mod toml_de;
pub mod xact;

#[doc(hidden)]
pub use backfill::{
    backfill_bootstrap, backfill_staging, backfill_types, backup_backfill, backup_checkpoint,
    backup_page_walk, backup_sentinel, backup_source, backup_source_direct,
    backup_source_object_store, bootstrap_marker, bootstrap_window, copy_backfill, opt_in, pg_path,
    shadow_tablespaces, spool, visibility_gate, visibility_pending, wal_replay, walk_barrier,
};
#[doc(hidden)]
pub use catalog::{desc_log, pending, shadow, shadow_catalog, type_bridge};
#[doc(hidden)]
pub use decode::{codecs, datum, decoder_sink, fpi, heap_decoder, visibility, wal_xact};
#[doc(hidden)]
pub use emit::{ch_ddl, ch_emitter, pipeline};
#[doc(hidden)]
pub use filter::{catalog_tracker, classify, main_data, pg_class_decoder, rewrite};
#[doc(hidden)]
pub use ops::{
    bridge, control, ctl, fail_closed, init, introspect, log_events, metrics, oracle, preflight,
    retention, trace,
};
#[doc(hidden)]
pub use source::{
    archive, boundary_hold, catalog_capture, manifest, queueing_record_sink, segment_sink,
    shadow_stream, source_feed, timeline, transition, wal_stream,
};
#[doc(hidden)]
pub use toast::toast_retire;
#[doc(hidden)]
pub use xact::{spill, xact_buffer};

/// Enable every callsite so coverage runs evaluate tracing field expressions
#[cfg(test)]
#[ctor::ctor(unsafe)]
fn enable_tracing() {
    let _ = tracing::subscriber::set_global_default(tracing_subscriber::registry());
}
