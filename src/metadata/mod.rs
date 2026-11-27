mod fifo;
mod memory;
mod postgres;

use crate::model::{ActionResult, Digest, TaskActionManifest};
use crate::storage::PutOutcome;
use async_trait::async_trait;

pub use fifo::{EvictionTarget, Fifo, Head, Queue, Verdict};
pub use memory::MemoryMetadata;
pub use postgres::PostgresMetadata;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CommitOutcome {
    Created,
    AlreadyExists,
    Conflict,
    /// A blob the result names at its top level was evicted after the
    /// request checked it.
    MissingBlob,
}

/// What recording an uploaded blob found.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RegisterOutcome {
    Registered,
    /// Eviction has removed the blob's rows and has yet to delete its object,
    /// so the object the put found may vanish. Put it again once the eviction
    /// has deleted it; that put creates the object and registers.
    Evicting,
}

/// What blob storage holds, by eviction queue, as metadata counts it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StoreUsage {
    pub small_blobs: u64,
    pub small_bytes: u64,
    pub main_blobs: u64,
    pub main_bytes: u64,
    pub ghost_blobs: u64,
}

impl StoreUsage {
    pub fn bytes(&self) -> u64 {
        self.small_bytes + self.main_bytes
    }
}

/// A blob whose rows eviction has removed and whose object must go next.
///
/// `position` marks this eviction: a blob put again after its object went
/// gets a new position, so finishing a stale eviction cannot drop its row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Victim {
    pub digest: Digest,
    pub position: i64,
}

pub struct ManifestRecord {
    pub etag: String,
    pub manifest: TaskActionManifest,
}

/// What a metadata sweep removed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SweepOutcome {
    pub blobs: u64,
    pub action_results: u64,
    pub manifests: u64,
}

/// Connections of a metadata pool, read when metrics are scraped.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PoolStats {
    pub max: u32,
    pub open: u32,
    pub idle: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ManifestCommitOutcome {
    Created,
    Updated,
    PreconditionFailed,
}

#[async_trait]
pub trait MetadataStore: Send + Sync {
    async fn visible_blobs(
        &self,
        namespace: &str,
        digests: &[Digest],
    ) -> anyhow::Result<Vec<Digest>>;
    async fn blob_visible(&self, namespace: &str, digest: &Digest) -> anyhow::Result<bool> {
        Ok(!self
            .visible_blobs(namespace, std::slice::from_ref(digest))
            .await?
            .is_empty())
    }
    /// Record that a namespace holds this blob.
    ///
    /// `stored` is what the upload did to the object, and it decides whether
    /// the recorded age restarts. A `Created` object's age in storage starts
    /// now; an `AlreadyExists` one keeps the age it already had, because the
    /// put was refused and the object was not rewritten. Moving metadata
    /// forward for an object that did not move is what leaves a row outliving
    /// the object a lifecycle rule expires.
    ///
    /// A store that evicts also counts the upload as a use of the blob, and
    /// answers `Evicting` for an object that eviction is about to delete.
    async fn register_blob(
        &self,
        namespace: &str,
        digest: &Digest,
        stored: PutOutcome,
    ) -> anyhow::Result<RegisterOutcome>;
    /// Forget that a namespace holds a blob storage no longer has.
    ///
    /// A lifecycle rule or an operator can delete an object while its row
    /// still says it is there, and a client told a blob exists never uploads
    /// it again. Dropping the row makes the next missing-blob query report it,
    /// whatever the retention and sweep ages are.
    async fn forget_blob(&self, namespace: &str, digest: &Digest) -> anyhow::Result<()>;
    /// Record that these blobs were served to a client.
    ///
    /// `namespace_blobs.last_accessed_at` otherwise only ever holds the time a
    /// blob was uploaded, which would make a future garbage collector evict the
    /// blobs a build depends on most. Recording an access is best-effort and
    /// must never fail a read; stores without durable metadata do nothing.
    async fn touch_blobs(&self, _namespace: &str, _digests: &[Digest]) -> anyhow::Result<()> {
        Ok(())
    }
    async fn get(&self, namespace: &str, action: &Digest) -> anyhow::Result<Option<ActionResult>>;
    /// Look up several action results at once, returning only the ones held.
    ///
    /// A client asking about a whole build's actions would otherwise cost one
    /// query per action. The default implementation is the loop that describes,
    /// which a store with no way to ask for many rows at once cannot improve on.
    async fn get_batch(
        &self,
        namespace: &str,
        actions: &[Digest],
    ) -> anyhow::Result<Vec<ActionResult>> {
        let mut results = Vec::new();
        for action in actions {
            if let Some(result) = self.get(namespace, action).await? {
                results.push(result);
            }
        }
        Ok(results)
    }
    async fn commit(
        &self,
        namespace: &str,
        action: &Digest,
        result: &ActionResult,
    ) -> anyhow::Result<CommitOutcome>;
    async fn get_manifest(
        &self,
        namespace: &str,
        key: &Digest,
    ) -> anyhow::Result<Option<ManifestRecord>>;
    async fn commit_manifest(
        &self,
        namespace: &str,
        key: &Digest,
        expected_etag: Option<&str>,
        etag: &str,
        manifest: &TaskActionManifest,
    ) -> anyhow::Result<ManifestCommitOutcome>;
    /// Drop metadata for objects storage has already expired.
    ///
    /// Stores without durable metadata have nothing to sweep.
    async fn sweep(&self, _older_than_days: u32) -> anyhow::Result<SweepOutcome> {
        Ok(SweepOutcome::default())
    }
    /// The bytes and blobs each eviction queue holds.
    async fn store_usage(&self) -> anyhow::Result<StoreUsage> {
        anyhow::bail!("this metadata store cannot evict blobs; use PostgreSQL")
    }
    /// Run S3-FIFO until the store would hold at most `target.store_bytes`,
    /// or until `target.max_examined` queue heads have been examined.
    ///
    /// In one transaction, it drops the victims' namespace rows and the action
    /// results that name them at their top level, so from its commit each
    /// victim reads as a miss. Their objects still exist: delete each, then
    /// call `forget_evicted`. Returns nothing while another replica evicts.
    async fn evict(&self, _target: &EvictionTarget) -> anyhow::Result<Vec<Victim>> {
        anyhow::bail!("this metadata store cannot evict blobs; use PostgreSQL")
    }
    /// Take over evictions begun at least `older_than` ago, whose pass
    /// stopped before it deleted their objects.
    ///
    /// Each comes back with a new mark, so no two passes finish the same one.
    /// `older_than` must exceed the time a pass may spend deleting.
    async fn restart_stale_evictions(
        &self,
        _older_than: std::time::Duration,
        _limit: u32,
    ) -> anyhow::Result<Vec<Victim>> {
        anyhow::bail!("this metadata store cannot evict blobs; use PostgreSQL")
    }
    /// Drop the rows of victims whose objects are deleted.
    async fn forget_evicted(&self, _victims: &[Victim]) -> anyhow::Result<u64> {
        anyhow::bail!("this metadata store cannot evict blobs; use PostgreSQL")
    }
    /// Stores without a connection pool have nothing to report.
    fn pool_stats(&self) -> Option<PoolStats> {
        None
    }
}

pub async fn from_url(
    url: &str,
    max_connections: u32,
    acquire_timeout: std::time::Duration,
    max_lifetime: Option<std::time::Duration>,
) -> anyhow::Result<std::sync::Arc<dyn MetadataStore>> {
    if url == "memory://" {
        Ok(std::sync::Arc::new(MemoryMetadata::default()))
    } else {
        Ok(std::sync::Arc::new(
            PostgresMetadata::connect(url, max_connections, acquire_timeout, max_lifetime).await?,
        ))
    }
}
