//! Keeps blob storage within a size budget, from inside the server.
//!
//! Each pass asks the metadata store to run S3-FIFO until the store fits the
//! low-water mark (see `metadata::fifo`). That commit hides every victim, so
//! it reads as a miss and clients upload it again. Only then does the pass
//! delete the victims' objects and drop their last rows.

use futures_util::{StreamExt, stream};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use crate::{
    metadata::{EvictionTarget, MetadataStore, StoreUsage, Victim},
    storage::BlobStore,
};

/// Queue heads one eviction transaction examines.
const MAX_EXAMINED_PER_EVICTION: u32 = 2_000;
/// Evictions one pass runs before it waits for the next interval.
const MAX_EVICTIONS_PER_PASS: u32 = 16;
/// Object deletes in flight at once.
const DELETE_CONCURRENCY: usize = 8;
/// A pass starts no evictions and no deletes after this long.
const PASS_DEADLINE: Duration = Duration::from_secs(120);
/// The longest one delete may take.
const DELETE_TIMEOUT: Duration = Duration::from_secs(60);
/// When another pass may take over an eviction whose pass stopped. It must
/// exceed `PASS_DEADLINE` plus `DELETE_TIMEOUT`, so that no pass still
/// deletes an object another pass has deleted and an upload created again.
const STALE_EVICTION_AGE: Duration = Duration::from_secs(600);

/// How large the store may grow, and how far eviction shrinks it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Budget {
    /// A pass evicts once the store holds more than this.
    pub max_store_bytes: u64,
    /// The pass then evicts until the store holds at most this.
    pub evict_to_bytes: u64,
    /// The share of the budget for the small queue of new blobs.
    pub small_queue_bytes: u64,
}

/// What one pass did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PassReport {
    pub evicted_blobs: u64,
    pub evicted_bytes: u64,
    /// Objects of stopped evictions this pass deleted.
    pub restarted_blobs: u64,
    /// Victims whose objects are still to be deleted by a later pass.
    pub deferred_blobs: u64,
    pub usage: StoreUsage,
}

pub struct Evictor {
    pub blobs: Arc<dyn BlobStore>,
    pub metadata: Arc<dyn MetadataStore>,
    pub budget: Budget,
}

impl Evictor {
    /// Finish stopped evictions, then evict if the store is over budget.
    pub async fn pass(&self) -> anyhow::Result<PassReport> {
        let deadline = Instant::now() + PASS_DEADLINE;
        let mut report = PassReport::default();
        let stale = self
            .metadata
            .restart_stale_evictions(STALE_EVICTION_AGE, MAX_EXAMINED_PER_EVICTION)
            .await?;
        report.restarted_blobs = stale.len() as u64;
        report.deferred_blobs += self.delete(stale, deadline).await?;

        let mut usage = self.metadata.store_usage().await?;
        if usage.bytes() > self.budget.max_store_bytes {
            let target = EvictionTarget {
                store_bytes: self.budget.evict_to_bytes,
                small_queue_bytes: self.budget.small_queue_bytes,
                max_examined: MAX_EXAMINED_PER_EVICTION,
            };
            for _ in 0..MAX_EVICTIONS_PER_PASS {
                if Instant::now() >= deadline {
                    break;
                }
                let victims = self.metadata.evict(&target).await?;
                if victims.is_empty() {
                    break;
                }
                report.evicted_blobs += victims.len() as u64;
                report.evicted_bytes += victims.iter().map(|v| v.digest.size).sum::<u64>();
                report.deferred_blobs += self.delete(victims, deadline).await?;
                usage = self.metadata.store_usage().await?;
                if usage.bytes() <= self.budget.evict_to_bytes {
                    break;
                }
            }
        }
        report.usage = usage;
        Ok(report)
    }

    /// Delete the victims' objects, then forget the ones deleted. Returns how
    /// many are left for a later pass to take over.
    async fn delete(&self, victims: Vec<Victim>, deadline: Instant) -> anyhow::Result<u64> {
        let total = victims.len() as u64;
        let deleted = stream::iter(victims)
            .map(|victim| async move {
                if Instant::now() >= deadline {
                    return None;
                }
                match tokio::time::timeout(DELETE_TIMEOUT, self.blobs.delete(&victim.digest)).await
                {
                    Ok(Ok(())) => Some(victim),
                    Ok(Err(error)) => {
                        tracing::warn!(%error, hash = %victim.digest.hash, "could not delete an evicted blob");
                        None
                    }
                    Err(_) => {
                        tracing::warn!(hash = %victim.digest.hash, "deleting an evicted blob timed out");
                        None
                    }
                }
            })
            .buffer_unordered(DELETE_CONCURRENCY)
            .filter_map(std::future::ready)
            .collect::<Vec<_>>()
            .await;
        if !deleted.is_empty() {
            self.metadata.forget_evicted(&deleted).await?;
        }
        Ok(total - deleted.len() as u64)
    }
}

/// Run a pass every `interval` for as long as the server runs.
pub async fn run(evictor: Evictor, interval: Duration) {
    let mut ticks = tokio::time::interval(interval);
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        ticks.tick().await;
        match evictor.pass().await {
            Ok(report) => tracing::info!(
                store_bytes = report.usage.bytes(),
                max_store_bytes = evictor.budget.max_store_bytes,
                evict_to_bytes = evictor.budget.evict_to_bytes,
                small_queue_blobs = report.usage.small_blobs,
                small_queue_bytes = report.usage.small_bytes,
                main_queue_blobs = report.usage.main_blobs,
                main_queue_bytes = report.usage.main_bytes,
                ghost_blobs = report.usage.ghost_blobs,
                evicted_blobs = report.evicted_blobs,
                evicted_bytes = report.evicted_bytes,
                restarted_blobs = report.restarted_blobs,
                deferred_blobs = report.deferred_blobs,
                "eviction pass"
            ),
            Err(error) => tracing::warn!(%error, "eviction pass failed"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        metadata::{CommitOutcome, PostgresMetadata, RegisterOutcome},
        model::{ActionResult, Algorithm, Digest},
        storage::{FilesystemStore, PutOutcome},
    };
    use sqlx::Row;

    /// An isolated store, or `None` so a local run without a database skips.
    async fn store() -> Option<PostgresMetadata> {
        let store = PostgresMetadata::isolated_for_tests().await;
        if store.is_none() {
            assert!(
                std::env::var_os("CI").is_none(),
                "MBX_CACHE_TEST_DATABASE_URL must be set so CI exercises eviction"
            );
            eprintln!("skipping: set MBX_CACHE_TEST_DATABASE_URL to run the eviction tests");
        }
        store
    }

    fn blob(label: u32, size: u64) -> Digest {
        Digest {
            algorithm: Algorithm::Blake3.into(),
            hash: blake3::hash(&label.to_be_bytes()).to_hex().to_string(),
            size,
        }
    }

    fn target(store_bytes: u64, small_queue_bytes: u64) -> EvictionTarget {
        EvictionTarget {
            store_bytes,
            small_queue_bytes,
            max_examined: 1_000,
        }
    }

    async fn register(store: &PostgresMetadata, digest: &Digest) {
        assert_eq!(
            store
                .register_blob("test/eviction", digest, PutOutcome::Created)
                .await
                .unwrap(),
            RegisterOutcome::Registered
        );
    }

    /// The queue, uses and eviction state of a stored blob.
    async fn state(store: &PostgresMetadata, digest: &Digest) -> Option<(String, i16, bool)> {
        sqlx::query(
            "SELECT queue, uses, evicting_since IS NOT NULL AS evicting FROM stored_blobs \
             WHERE algorithm = $1 AND hash = $2 AND size = $3",
        )
        .bind(&digest.algorithm)
        .bind(&digest.hash)
        .bind(digest.size as i64)
        .fetch_optional(store.pool())
        .await
        .unwrap()
        .map(|row| (row.get("queue"), row.get("uses"), row.get("evicting")))
    }

    async fn ghosts(store: &PostgresMetadata) -> Vec<String> {
        sqlx::query_scalar("SELECT hash FROM ghost_blobs ORDER BY position")
            .fetch_all(store.pool())
            .await
            .unwrap()
    }

    fn hashes(victims: &[Victim]) -> Vec<&str> {
        victims.iter().map(|v| v.digest.hash.as_str()).collect()
    }

    /// The counters must equal what the tables hold.
    async fn assert_counted(store: &PostgresMetadata) {
        let row = sqlx::query(
            "SELECT \
               (SELECT count(*) FROM stored_blobs WHERE queue = 'small' AND evicting_since IS NULL) AS small_blobs, \
               (SELECT coalesce(sum(size), 0)::bigint FROM stored_blobs WHERE queue = 'small' AND evicting_since IS NULL) AS small_bytes, \
               (SELECT count(*) FROM stored_blobs WHERE queue = 'main' AND evicting_since IS NULL) AS main_blobs, \
               (SELECT coalesce(sum(size), 0)::bigint FROM stored_blobs WHERE queue = 'main' AND evicting_since IS NULL) AS main_bytes, \
               (SELECT count(*) FROM ghost_blobs) AS ghost_blobs",
        )
        .fetch_one(store.pool())
        .await
        .unwrap();
        let column = |name: &str| row.get::<i64, _>(name) as u64;
        assert_eq!(
            store.store_usage().await.unwrap(),
            StoreUsage {
                small_blobs: column("small_blobs"),
                small_bytes: column("small_bytes"),
                main_blobs: column("main_blobs"),
                main_bytes: column("main_bytes"),
                ghost_blobs: column("ghost_blobs"),
            }
        );
    }

    /// A blob in the main queue that eviction keeps, so the ghost queue,
    /// which holds no more keys than the main queue has blobs, has room.
    async fn resident(store: &PostgresMetadata) {
        let resident = blob(0, 10);
        register(store, &resident).await;
        sqlx::query("UPDATE stored_blobs SET queue = 'main', uses = 3 WHERE hash = $1")
            .bind(&resident.hash)
            .execute(store.pool())
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn an_unused_small_blob_is_evicted_and_its_key_becomes_a_ghost() {
        let Some(store) = store().await else { return };
        resident(&store).await;
        let digest = blob(1, 10);
        register(&store, &digest).await;
        assert_eq!(
            state(&store, &digest).await,
            Some(("small".into(), 0, false))
        );

        let victims = store.evict(&target(10, 0)).await.unwrap();
        assert_eq!(hashes(&victims), [digest.hash.as_str()]);
        assert_eq!(
            state(&store, &digest).await,
            Some(("small".into(), 0, true))
        );
        assert_eq!(ghosts(&store).await, std::slice::from_ref(&digest.hash));
        assert_counted(&store).await;
    }

    #[tokio::test]
    async fn an_insert_of_a_ghost_key_joins_the_main_queue() {
        let Some(store) = store().await else { return };
        resident(&store).await;
        let digest = blob(1, 10);
        register(&store, &digest).await;
        let victims = store.evict(&target(10, 0)).await.unwrap();
        assert_eq!(store.forget_evicted(&victims).await.unwrap(), 1);

        register(&store, &digest).await;
        assert_eq!(
            state(&store, &digest).await,
            Some(("main".into(), 0, false))
        );
        assert!(ghosts(&store).await.is_empty(), "the ghost is consumed");
        assert_counted(&store).await;
    }

    #[tokio::test]
    async fn a_used_small_blob_moves_to_the_main_queue() {
        let Some(store) = store().await else { return };
        let digest = blob(1, 10);
        register(&store, &digest).await;
        store
            .touch_blobs("test/eviction", std::slice::from_ref(&digest))
            .await
            .unwrap();
        assert_eq!(
            state(&store, &digest).await,
            Some(("small".into(), 1, false))
        );

        // One examination: the head moves, and nothing is evicted.
        let victims = store
            .evict(&EvictionTarget {
                max_examined: 1,
                ..target(0, 0)
            })
            .await
            .unwrap();
        assert!(victims.is_empty());
        assert_eq!(
            state(&store, &digest).await,
            Some(("main".into(), 0, false))
        );
        assert_counted(&store).await;
    }

    #[tokio::test]
    async fn a_used_main_blob_rotates_with_one_use_fewer_and_an_unused_one_is_evicted() {
        let Some(store) = store().await else { return };
        let (used, unused) = (blob(1, 10), blob(2, 10));
        register(&store, &used).await;
        register(&store, &unused).await;
        sqlx::query("UPDATE stored_blobs SET queue = 'main'")
            .execute(store.pool())
            .await
            .unwrap();
        sqlx::query("UPDATE stored_blobs SET uses = 2 WHERE hash = $1")
            .bind(&used.hash)
            .execute(store.pool())
            .await
            .unwrap();

        let victims = store.evict(&target(10, 0)).await.unwrap();
        assert_eq!(hashes(&victims), [unused.hash.as_str()]);
        assert_eq!(state(&store, &used).await, Some(("main".into(), 1, false)));
        assert!(
            ghosts(&store).await.is_empty(),
            "main evictions leave no ghost"
        );
        assert_counted(&store).await;
    }

    #[tokio::test]
    async fn hits_saturate_at_three_uses() {
        let Some(store) = store().await else { return };
        let digest = blob(1, 10);
        register(&store, &digest).await;
        for _ in 0..5 {
            store
                .touch_blobs("test/eviction", std::slice::from_ref(&digest))
                .await
                .unwrap();
        }
        assert_eq!(
            state(&store, &digest).await,
            Some(("small".into(), 3, false))
        );
    }

    #[tokio::test]
    async fn a_one_hit_blob_leaves_before_a_reused_one() {
        let Some(store) = store().await else { return };
        // The reused blob is older, so plain FIFO would evict it first.
        let (reused, one_hit) = (blob(1, 10), blob(2, 10));
        register(&store, &reused).await;
        register(&store, &one_hit).await;
        store
            .touch_blobs("test/eviction", std::slice::from_ref(&reused))
            .await
            .unwrap();

        let victims = store.evict(&target(10, 0)).await.unwrap();
        assert_eq!(hashes(&victims), [one_hit.hash.as_str()]);
        assert_eq!(
            store
                .visible_blobs("test/eviction", &[reused.clone(), one_hit.clone()])
                .await
                .unwrap(),
            [reused]
        );
    }

    #[tokio::test]
    async fn the_ghost_queue_holds_no_more_keys_than_the_main_queue() {
        let Some(store) = store().await else { return };
        let resident = blob(0, 10);
        register(&store, &resident).await;
        sqlx::query("UPDATE stored_blobs SET queue = 'main', uses = 3")
            .execute(store.pool())
            .await
            .unwrap();
        for label in 1..=3 {
            register(&store, &blob(label, 10)).await;
        }

        let victims = store.evict(&target(10, 0)).await.unwrap();
        assert_eq!(victims.len(), 3);
        assert_eq!(
            ghosts(&store).await,
            [blob(3, 10).hash],
            "the newest ghost stays"
        );
        assert_counted(&store).await;
    }

    #[tokio::test]
    async fn an_evicted_blob_and_the_results_naming_it_read_as_misses() {
        let Some(store) = store().await else { return };
        let namespace = "test/eviction";
        let (metadata, action) = (blob(1, 10), blob(2, 20));
        register(&store, &metadata).await;
        let result = ActionResult {
            action: action.clone(),
            metadata: Some(metadata.clone()),
            output_root: None,
            version: 1,
        };
        assert_eq!(
            store.commit(namespace, &action, &result).await.unwrap(),
            CommitOutcome::Created
        );

        let victims = store.evict(&target(0, 0)).await.unwrap();
        assert!(!store.blob_visible(namespace, &metadata).await.unwrap());
        assert!(store.get(namespace, &action).await.unwrap().is_none());
        assert_eq!(
            store.commit(namespace, &action, &result).await.unwrap(),
            CommitOutcome::MissingBlob,
            "a result cannot name a blob eviction hid after the request checked it"
        );

        // Until the object goes, an upload that found it must try again.
        assert_eq!(
            store
                .register_blob(namespace, &metadata, PutOutcome::AlreadyExists)
                .await
                .unwrap(),
            RegisterOutcome::Evicting
        );
        store.forget_evicted(&victims).await.unwrap();
        register(&store, &metadata).await;
        assert!(store.blob_visible(namespace, &metadata).await.unwrap());
        assert_counted(&store).await;
    }

    #[tokio::test]
    async fn an_upload_that_recreates_an_evicting_blob_reclaims_it() {
        let Some(store) = store().await else { return };
        resident(&store).await;
        let digest = blob(1, 10);
        register(&store, &digest).await;
        let victims = store.evict(&target(10, 0)).await.unwrap();

        // The object was deleted and created again before the row went.
        register(&store, &digest).await;
        assert_eq!(
            state(&store, &digest).await,
            Some(("main".into(), 0, false))
        );
        assert_eq!(
            store.forget_evicted(&victims).await.unwrap(),
            0,
            "finishing the old eviction leaves the new row"
        );
        assert_counted(&store).await;
    }

    #[tokio::test]
    async fn a_stopped_eviction_is_taken_over_with_a_new_mark() {
        let Some(store) = store().await else { return };
        register(&store, &blob(1, 10)).await;
        let victims = store.evict(&target(0, 0)).await.unwrap();

        let restarted = store
            .restart_stale_evictions(Duration::ZERO, 10)
            .await
            .unwrap();
        assert_eq!(restarted.len(), 1);
        assert_ne!(restarted[0].position, victims[0].position);
        assert_eq!(store.forget_evicted(&victims).await.unwrap(), 0);
        assert_eq!(store.forget_evicted(&restarted).await.unwrap(), 1);
    }

    #[tokio::test]
    async fn the_queues_survive_a_restart() {
        let Some(store) = store().await else { return };
        let digest = blob(1, 10);
        register(&store, &digest).await;
        store
            .touch_blobs("test/eviction", std::slice::from_ref(&digest))
            .await
            .unwrap();
        let schema: String = sqlx::query_scalar("SELECT current_schema()")
            .fetch_one(store.pool())
            .await
            .unwrap();
        let usage = store.store_usage().await.unwrap();
        drop(store);

        let url = std::env::var("MBX_CACHE_TEST_DATABASE_URL").unwrap();
        let restarted = PostgresMetadata::in_schema(&url, &schema).await;
        assert_eq!(restarted.store_usage().await.unwrap(), usage);
        assert_eq!(
            state(&restarted, &digest).await,
            Some(("small".into(), 1, false))
        );
    }

    /// Upload as the server does: put, register, and put again while the
    /// blob is under eviction.
    async fn upload(
        blobs: &FilesystemStore,
        metadata: &PostgresMetadata,
        namespace: &str,
        bytes: &[u8],
    ) -> Digest {
        let digest = Digest {
            algorithm: Algorithm::Blake3.into(),
            hash: blake3::hash(bytes).to_hex().to_string(),
            size: bytes.len() as u64,
        };
        let source = tempfile::NamedTempFile::new().unwrap();
        tokio::fs::write(source.path(), bytes).await.unwrap();
        loop {
            let outcome = blobs.put(&digest, source.path()).await.unwrap();
            match metadata
                .register_blob(namespace, &digest, outcome)
                .await
                .unwrap()
            {
                RegisterOutcome::Registered => return digest,
                RegisterOutcome::Evicting => tokio::time::sleep(Duration::from_millis(5)).await,
            }
        }
    }

    fn budget(max_store_bytes: u64, evict_to_bytes: u64) -> Budget {
        Budget {
            max_store_bytes,
            evict_to_bytes,
            small_queue_bytes: max_store_bytes / 10,
        }
    }

    /// Every visible blob has its object and a live stored row, and the
    /// counters match the tables.
    async fn assert_consistent(blobs: &FilesystemStore, store: &PostgresMetadata) {
        let visible = sqlx::query(
            "SELECT DISTINCT blobs.algorithm, blobs.hash, blobs.size, \
                    stored.evicting_since IS NULL AS live \
             FROM namespace_blobs AS blobs \
             LEFT JOIN stored_blobs AS stored USING (algorithm, hash, size)",
        )
        .fetch_all(store.pool())
        .await
        .unwrap();
        for row in visible {
            let digest = Digest {
                algorithm: row.get("algorithm"),
                hash: row.get("hash"),
                size: row.get::<i64, _>("size") as u64,
            };
            assert_eq!(row.get::<Option<bool>, _>("live"), Some(true), "{digest:?}");
            assert!(blobs.get(&digest).await.unwrap().is_some(), "{digest:?}");
        }
        assert_counted(store).await;
    }

    #[tokio::test]
    async fn the_budget_holds_under_inserts() {
        let Some(store) = store().await else { return };
        let store = Arc::new(store);
        let directory = tempfile::tempdir().unwrap();
        let blobs = Arc::new(FilesystemStore::new(directory.path()).await.unwrap());
        let evictor = Evictor {
            blobs: blobs.clone(),
            metadata: store.clone(),
            budget: budget(1_000, 800),
        };

        let mut evicted = 0;
        for label in 0..60_u32 {
            upload(&blobs, &store, "test/eviction", &[label as u8; 50]).await;
            let report = evictor.pass().await.unwrap();
            assert!(report.usage.bytes() <= 1_000, "{report:?}");
            assert_eq!(report.deferred_blobs, 0);
            evicted += report.evicted_blobs;
        }
        assert!(evicted > 0);
        assert_consistent(&blobs, &store).await;
        let files = walk(directory.path().join("blobs"));
        assert_eq!(
            files as u64,
            store.store_usage().await.unwrap().small_blobs
                + store.store_usage().await.unwrap().main_blobs
        );
    }

    /// Files under a directory, without recursion.
    fn walk(root: std::path::PathBuf) -> usize {
        let mut pending = vec![root];
        let mut files = 0;
        while let Some(directory) = pending.pop() {
            for entry in std::fs::read_dir(directory).unwrap() {
                let entry = entry.unwrap();
                if entry.file_type().unwrap().is_dir() {
                    pending.push(entry.path());
                } else {
                    files += 1;
                }
            }
        }
        files
    }

    #[tokio::test]
    async fn concurrent_uploads_and_two_evicting_replicas_stay_consistent() {
        let Some(store) = store().await else { return };
        let schema: String = sqlx::query_scalar("SELECT current_schema()")
            .fetch_one(store.pool())
            .await
            .unwrap();
        let url = std::env::var("MBX_CACHE_TEST_DATABASE_URL").unwrap();
        let replicas = [
            Arc::new(store),
            Arc::new(PostgresMetadata::in_schema(&url, &schema).await),
        ];
        let directory = tempfile::tempdir().unwrap();
        let blobs = Arc::new(FilesystemStore::new(directory.path()).await.unwrap());

        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mut evictors = Vec::new();
        for replica in &replicas {
            let evictor = Evictor {
                blobs: blobs.clone(),
                metadata: replica.clone(),
                budget: budget(2_000, 1_500),
            };
            let stop = stop.clone();
            evictors.push(tokio::spawn(async move {
                while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                    evictor.pass().await.unwrap();
                }
            }));
        }

        // Writers overlap on a small set of blobs, so uploads race evictions
        // of the same blob; readers count hits.
        let mut writers = Vec::new();
        for writer in 0..8_u32 {
            let (blobs, metadata) = (blobs.clone(), replicas[writer as usize % 2].clone());
            writers.push(tokio::spawn(async move {
                let namespace = format!("test/writer-{}", writer % 3);
                for round in 0..40_u32 {
                    let label = (round * 7 + writer) % 50;
                    let digest = upload(&blobs, &metadata, &namespace, &[label as u8; 100]).await;
                    if round % 3 == 0 {
                        metadata.touch_blobs(&namespace, &[digest]).await.unwrap();
                    }
                }
            }));
        }
        for writer in writers {
            writer.await.unwrap();
        }
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        for evictor in evictors {
            evictor.await.unwrap();
        }

        let report = Evictor {
            blobs: blobs.clone(),
            metadata: replicas[0].clone(),
            budget: budget(2_000, 1_500),
        }
        .pass()
        .await
        .unwrap();
        assert!(report.usage.bytes() <= 2_000, "{report:?}");
        assert_consistent(&blobs, &replicas[0]).await;
    }
}
