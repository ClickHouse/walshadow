//! Inserter pool — N `BoxedAsyncClient` connections sending sealed batches.
//!
//! ClickHouse Cloud INSERT cost is mostly RTT + object-store part commit, so
//! throughput comes from keeping many INSERTs in flight. Each inserter pulls
//! `InsertBatch`es off the shared spmc queue (any idle inserter takes any
//! batch, so a hot table can use more than one connection), and runs one
//! `send_query`, a prepared Data packet per block, `send_data_end` and
//! drain-to-`EndOfStream` INSERT.
//!
//! Advance replication progress only after ClickHouse returns [`EndOfStream`]
//! for the batch. If the connection drops, resend the batch. `ReplacingMergeTree`
//! uses `_lsn` to keep the latest row version. Apply `retry_max_attempts` on
//! shutdown or if another pipeline stage fails.

use clickhouse_c::{QueryOpts, QuerySetting};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::ch::conn::ChConn;
use crate::ch::{EmitterError, EndOfStream, INSERT_GATE, drain_to_end_of_stream};
use crate::config::DestEmitter;
use crate::emit::pipeline::ack::AckHandle;
use crate::emit::pipeline::batcher::BatchMeta;
use crate::emit::pipeline::fatal::Fatal;
use crate::emit::pipeline::resolver::ResolvedBatch;
use crate::emit::pipeline::sealed::SealedBlock;
use crate::emit::stats::EmitterStats;
use crate::schema::TableKey;
use std::sync::Arc;
use std::sync::atomic::Ordering;

const IGNORE_VIEW_ERRORS: &[QuerySetting<'static>] =
    &[QuerySetting::new("materialized_views_ignore_errors", "1")];

struct Inserter {
    slot: usize,
    client: ChConn,
    ack: AckHandle,
    stats: Arc<EmitterStats>,
    fatal: Fatal,
    stop: CancellationToken,
}

impl Inserter {
    /// Reconnect and resend the same blocks in order on each retry
    async fn send_with_retry(
        &mut self,
        table: &TableKey,
        instance: Option<&str>,
        sql: &str,
        blocks: &[SealedBlock],
    ) -> Result<EndOfStream, EmitterError> {
        let started = std::time::Instant::now();
        let settings = if self.client.config().materialized_views_ignore_errors {
            IGNORE_VIEW_ERRORS
        } else {
            &[]
        };
        let (stop, fatal) = (&self.stop, &self.fatal);
        let stopping = async {
            tokio::select! {
                () = stop.cancelled() => {}
                _ = fatal.wait() => {}
            }
        };
        let result = self
            .client
            .retry_insert(
                stopping,
                |mut client| async move {
                    let _pass = INSERT_GATE.enter();
                    let result = async {
                        client
                            .send_query(sql, &QueryOpts::new().settings(settings))
                            .await?;
                        for sealed in blocks {
                            client.send_prepared(sealed.prepared()).await?;
                        }
                        client.send_data_end().await?;
                        drain_to_end_of_stream(&mut client).await
                    }
                    .await;
                    (client, result)
                },
                |e, _| {
                    self.stats.retries_attempted.fetch_add(1, Ordering::Relaxed);
                    self.stats
                        .insert_failures
                        .fail(self.slot, table, instance, e);
                },
            )
            .await;
        self.stats
            .reconnects
            .fetch_add(self.client.take_dials(), Ordering::Relaxed);
        self.stats
            .inserter_ch_nanos
            .fetch_add(started.elapsed().as_nanos() as u64, Ordering::Relaxed);
        result
    }

    /// Acknowledge after every destination receives batch. Failure can cause
    /// replay of entire batch, including rows already delivered
    async fn send_all(
        &mut self,
        meta: &BatchMeta,
        blocks: &[SealedBlock],
    ) -> Result<EndOfStream, EmitterError> {
        let mut durable = None;
        for query in &meta.inserts {
            let instance = query.instance.as_deref();
            self.client.select(instance)?;
            durable = Some(
                self.send_with_retry(&meta.table_key, instance, &query.sql, blocks)
                    .await?,
            );
            #[cfg(feature = "test-support")]
            crate::crash_test::hit(crate::crash_test::Point::AfterInsert, u64::MAX);
        }
        durable.ok_or_else(|| EmitterError::Config("batch has no INSERT target".into()))
    }

    async fn run(mut self, rx: async_channel::Receiver<ResolvedBatch>) {
        loop {
            let waiting = std::time::Instant::now();
            let Ok(batch) = rx.recv().await else {
                break;
            };
            self.stats
                .inserter_idle_nanos
                .fetch_add(waiting.elapsed().as_nanos() as u64, Ordering::Relaxed);
            self.client.force_compression(batch.compression);
            match self.send_all(&batch.meta, &batch.blocks).await {
                Ok(durable) => {
                    self.stats.insert_failures.clear(self.slot);
                    self.stats
                        .rows_emitted
                        .fetch_add(batch.n_rows as u64, Ordering::Relaxed);
                    batch
                        .meta
                        .rows_inserted
                        .fetch_add(batch.n_rows as u64, Ordering::Relaxed);
                    for col in &batch.meta.columns {
                        col.cells_inserted
                            .fetch_add(batch.n_rows as u64, Ordering::Relaxed);
                    }
                    self.stats
                        .blocks_sent
                        .fetch_add(batch.blocks.len() as u64, Ordering::Relaxed);
                    self.stats
                        .inserter_batches_in
                        .fetch_add(1, Ordering::Relaxed);
                    self.ack.acked(durable, batch.per_seq);
                }
                Err(e) => {
                    self.fatal.set(format!("inserter: {e}"));
                    break;
                }
            }
        }
    }
}

/// Connect `n` inserters and spawn drain loops
pub(crate) async fn spawn_pool(
    n: usize,
    dest: Arc<DestEmitter>,
    rx: async_channel::Receiver<ResolvedBatch>,
    ack: AckHandle,
    stats: Arc<EmitterStats>,
    fatal: Fatal,
    stop: CancellationToken,
) -> Result<Vec<JoinHandle<()>>, EmitterError> {
    let mut handles = Vec::with_capacity(n.max(1));
    for slot in 0..n.max(1) {
        let inserter = Inserter {
            slot,
            client: ChConn::connect(dest.clone()).await?,
            ack: ack.clone(),
            stats: stats.clone(),
            fatal: fatal.clone(),
            stop: stop.clone(),
        };
        handles.push(tokio::spawn(inserter.run(rx.clone())));
    }
    Ok(handles)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ch::CompressionChoice;
    use crate::emit::pipeline::ack;
    use crate::mimalloc;
    use clickhouse_c::{Allocator, BlockBuilder, ColumnBuilder, TypeAst};

    /// One uncompressed UInt8 column x holding one row 42
    fn one_row_block() -> SealedBlock {
        let alloc = Allocator::global(&mimalloc::MiMalloc);
        let ast = TypeAst::parse("UInt8", alloc).unwrap();
        let column = ColumnBuilder::fixed(&[42], 1, 1).unwrap();
        let mut bb = BlockBuilder::new();
        bb.append("x", ast.view(), &column).unwrap();
        SealedBlock::seal(&bb, CompressionChoice::None, None, alloc).unwrap()
    }

    fn inserter(client: ChConn, ack: AckHandle, stats: Arc<EmitterStats>) -> Inserter {
        Inserter {
            slot: 3,
            client,
            ack,
            stats,
            fatal: Fatal::new(),
            stop: CancellationToken::new(),
        }
    }

    /// Resend every block after a connection fails or idles out, even midway
    /// through the batch. Connect with the blocks' compression and limit
    /// retries on shutdown
    #[tokio::test]
    async fn insert_retry_preserves_payload_through_failed_reconnect() {
        let sql = "INSERT INTO retry_test (x) VALUES";
        let table = TableKey {
            db_oid: 5,
            rel: crate::schema::RelName::new("public", "t"),
        };
        for (retries, idle, blocks, cut, ignore_view_errors) in [
            (0, false, 1, None, false),
            (1, false, 1, None, false),
            (2, false, 1, None, false),
            (2, false, 3, None, false),
            (1, true, 2, None, false),
            (2, false, 3, Some(1), false),
            (2, false, 3, Some(2), false),
            (2, false, 1, None, true),
        ] {
            let settings: &[_] = if ignore_view_errors {
                &[("materialized_views_ignore_errors", "1")]
            } else {
                &[]
            };
            let (mut config, server) =
                crate::ch::test_support::retry_server(retries, sql, settings, blocks, idle, cut)
                    .await;
            config.compression = CompressionChoice::Lz4;
            config.materialized_views_ignore_errors = ignore_view_errors;
            let dest = DestEmitter::new(Arc::new(config), None);
            let mut client = ChConn::deferred(dest);
            client.force_compression(CompressionChoice::None);
            client.dial().await.unwrap();
            client.take_dials();
            let (ack, collector) = ack::spawn(Arc::default(), Fatal::new());
            let stats = Arc::new(EmitterStats::default());
            let mut inserter = inserter(client, ack, stats.clone());
            inserter.stop.cancel();
            let sealed: Vec<_> = (0..blocks).map(|_| one_row_block()).collect();
            assert_eq!(
                inserter
                    .send_with_retry(&table, Some("east"), sql, &sealed)
                    .await
                    .is_ok(),
                retries == 2 || idle
            );
            let failures = stats.insert_failures.snapshot();
            assert_eq!(failures.len(), usize::from(retries > 0));
            if let Some(f) = failures.first() {
                assert_eq!((&f.table, f.instance.as_deref()), (&table, Some("east")));
                assert_eq!(f.code, 0);
            }
            assert_eq!(
                stats.retries_attempted.load(Ordering::Relaxed),
                u64::from(retries)
            );
            assert_eq!(
                stats.reconnects.load(Ordering::Relaxed),
                u64::from(retries == 2 || idle)
            );
            server.await.unwrap();
            drop(inserter);
            collector.await.unwrap();
        }
    }

    /// Shutdown or a failure in another stage cuts the retry delay short
    #[tokio::test]
    async fn insert_retry_stops_on_teardown_or_fatal() {
        let sql = "INSERT INTO retry_test (x) VALUES";
        let table = TableKey {
            db_oid: 5,
            rel: crate::schema::RelName::new("public", "t"),
        };
        for teardown in [true, false] {
            let (mut config, server) =
                crate::ch::test_support::retry_server(1, sql, &[], 1, false, None).await;
            config.retry.max_attempts = 0;
            config.retry.initial_backoff = std::time::Duration::from_secs(3600);
            config.retry.max_backoff = config.retry.initial_backoff;
            let client = ChConn::deferred(DestEmitter::new(Arc::new(config), None));
            let (ack, collector) = ack::spawn(Arc::default(), Fatal::new());
            let stats = Arc::new(EmitterStats::default());
            let mut inserter = inserter(client, ack, stats.clone());
            let (stop, fatal) = (inserter.stop.clone(), inserter.fatal.clone());
            let sealed = [one_row_block()];
            let (result, ()) = tokio::join!(
                inserter.send_with_retry(&table, None, sql, &sealed),
                async {
                    while stats.retries_attempted.load(Ordering::Relaxed) == 0 {
                        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                    }
                    if teardown {
                        stop.cancel();
                    } else {
                        fatal.set("resolver failed".into());
                    }
                }
            );
            assert!(result.is_err());
            assert_eq!(stats.retries_attempted.load(Ordering::Relaxed), 1);
            server.await.unwrap();
            drop(inserter);
            collector.await.unwrap();
        }
    }
}
