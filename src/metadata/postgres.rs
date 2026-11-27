use async_trait::async_trait;
use sqlx::{
    PgConnection, PgExecutor, PgPool, Row,
    postgres::{PgConnectOptions, PgPoolOptions},
};

use super::{
    CommitOutcome, EvictionTarget, Fifo, Head, ManifestCommitOutcome, ManifestRecord,
    MetadataStore, PoolStats, Queue, RegisterOutcome, StoreUsage, SweepOutcome, Verdict, Victim,
    fifo::MAX_USES,
};
use crate::model::{ActionResult, Digest, TaskActionManifest};
use crate::storage::PutOutcome;

static MIGRATOR: sqlx::migrate::Migrator = sqlx::migrate!();

/// How stale a blob's recorded access has to be before a read refreshes it.
const ACCESS_REFRESH_INTERVAL: &str = "1 hour";

pub struct PostgresMetadata {
    pool: PgPool,
}

impl PostgresMetadata {
    pub async fn connect(
        url: &str,
        max_connections: u32,
        acquire_timeout: std::time::Duration,
        max_lifetime: Option<std::time::Duration>,
    ) -> anyhow::Result<Self> {
        Self::connect_with(url.parse()?, max_connections, acquire_timeout, max_lifetime).await
    }

    async fn connect_with(
        connect: PgConnectOptions,
        max_connections: u32,
        acquire_timeout: std::time::Duration,
        max_lifetime: Option<std::time::Duration>,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            max_connections > 0,
            "database max connections must be at least 1"
        );
        let mut options = PgPoolOptions::new()
            .max_connections(max_connections)
            .acquire_timeout(acquire_timeout)
            // A request that finds an expired connection opens the next one itself, and
            // sqlx's SCRAM handshake can outlast the acquire timeout on a busy runtime
            // (see `a_new_connection_opens_quickly_on_a_busy_runtime`). sqlx's reaper
            // would close them in batches, so only the hook below closes connections.
            .idle_timeout(None)
            .max_lifetime(None);
        if let Some(lifetime) = max_lifetime {
            // sqlx's own `max_lifetime` would close every connection opened in one
            // burst at the same time, and the requests that follow would all reconnect.
            // One retirement per acquire timeout keeps that to one slow connect at a time.
            let retirement = Retirement::new(lifetime, acquire_timeout);
            options = options.after_release(move |_, meta| {
                let keep = !retirement.should_retire(meta.age);
                Box::pin(async move { Ok(keep) })
            });
        }
        let pool = options.connect_with(connect).await?;
        MIGRATOR.run(&pool).await?;
        Ok(Self { pool })
    }
}

#[cfg(test)]
impl PostgresMetadata {
    /// A store in a fresh schema of the test database, so that its eviction
    /// sees no other test's blobs. `None` without a test database.
    pub async fn isolated_for_tests() -> Option<Self> {
        static SCHEMAS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let url = std::env::var("MBX_CACHE_TEST_DATABASE_URL").ok()?;
        let schema = format!(
            "test_{}_{}",
            std::process::id(),
            SCHEMAS.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        );
        let shared = PgPool::connect(&url).await.expect("test database");
        sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
            .execute(&shared)
            .await
            .expect("create a test schema");
        Some(Self::in_schema(&url, &schema).await)
    }

    /// Another connection pool on the schema of an isolated store, as a
    /// second replica or a restarted server would open.
    pub async fn in_schema(url: &str, schema: &str) -> Self {
        let options = url
            .parse::<PgConnectOptions>()
            .expect("test database URL")
            .options([("search_path", schema)]);
        Self::connect_with(options, 8, std::time::Duration::from_secs(30), None)
            .await
            .expect("connect to the test schema")
    }

    pub fn pool(&self) -> &PgPool {
        &self.pool
    }
}

/// Picks connections past their lifetime to close, at most one per `spacing`.
struct Retirement {
    lifetime: std::time::Duration,
    spacing: std::time::Duration,
    last: std::sync::Mutex<Option<std::time::Instant>>,
}

impl Retirement {
    fn new(lifetime: std::time::Duration, spacing: std::time::Duration) -> Self {
        Self {
            lifetime,
            spacing,
            last: std::sync::Mutex::new(None),
        }
    }

    fn should_retire(&self, age: std::time::Duration) -> bool {
        if age < self.lifetime {
            return false;
        }
        let mut last = self
            .last
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if last.is_some_and(|at| at.elapsed() < self.spacing) {
            return false;
        }
        *last = Some(std::time::Instant::now());
        true
    }
}

/// The class of the advisory lock that lets one replica at a time choose
/// victims. The lock's other key is the schema, which the replicas share.
const EVICTION_LOCK: i32 = 0x6d62_7865;

/// Queue heads fetched per query while evicting.
const HEAD_BATCH: u32 = 256;

/// The key columns of some digests, to bind as arrays for `UNNEST`.
fn digest_columns<'a>(
    digests: impl IntoIterator<Item = &'a Digest>,
) -> (Vec<String>, Vec<String>, Vec<i64>) {
    let mut columns = (Vec::new(), Vec::new(), Vec::new());
    for digest in digests {
        columns.0.push(digest.algorithm.to_string());
        columns.1.push(digest.hash.clone());
        columns.2.push(digest.size as i64);
    }
    columns
}

fn row_digest(row: &sqlx::postgres::PgRow) -> anyhow::Result<Digest> {
    Ok(Digest {
        algorithm: row.try_get("algorithm")?,
        hash: row.try_get("hash")?,
        size: u64::try_from(row.try_get::<i64, _>("size")?)?,
    })
}

fn row_victim(row: &sqlx::postgres::PgRow) -> anyhow::Result<Victim> {
    Ok(Victim {
        digest: row_digest(row)?,
        position: row.try_get("position")?,
    })
}

async fn read_usage(executor: impl PgExecutor<'_>) -> anyhow::Result<StoreUsage> {
    let rows = sqlx::query(
        "SELECT queue, sum(blobs)::bigint AS blobs, sum(bytes)::bigint AS bytes \
         FROM store_usage GROUP BY queue",
    )
    .fetch_all(executor)
    .await?;
    let mut usage = StoreUsage::default();
    for row in rows {
        let blobs = u64::try_from(row.try_get::<i64, _>("blobs")?)?;
        let bytes = u64::try_from(row.try_get::<i64, _>("bytes")?)?;
        match row.try_get::<String, _>("queue")?.as_str() {
            "small" => (usage.small_blobs, usage.small_bytes) = (blobs, bytes),
            "main" => (usage.main_blobs, usage.main_bytes) = (blobs, bytes),
            _ => usage.ghost_blobs = blobs,
        }
    }
    Ok(usage)
}

/// Remove a key from the ghost queue, and name the queue its insert joins.
async fn take_ghost(connection: &mut PgConnection, digest: &Digest) -> anyhow::Result<Queue> {
    let ghost = sqlx::query(
        "DELETE FROM ghost_blobs WHERE algorithm = $1 AND hash = $2 AND size = $3 RETURNING 1",
    )
    .bind(digest.algorithm.to_string())
    .bind(&digest.hash)
    .bind(digest.size as i64)
    .fetch_optional(&mut *connection)
    .await?;
    Ok(if ghost.is_some() {
        Queue::Main
    } else {
        Queue::Small
    })
}

/// Count an upload as a use of its stored blob, or insert the blob.
///
/// A blob that eviction has marked keeps its mark when the put found its
/// object, since the object may be deleted at any moment. A put that created
/// the object ran after the eviction deleted the old one, so the blob enters
/// the cache again as a new insert.
async fn claim_stored_blob(
    connection: &mut PgConnection,
    digest: &Digest,
    stored: PutOutcome,
) -> anyhow::Result<RegisterOutcome> {
    let key = (
        digest.algorithm.to_string(),
        &digest.hash,
        digest.size as i64,
    );
    // A row another upload inserts between the lookup and the insert is
    // locked by the second lookup.
    for _ in 0..2 {
        let evicting: Option<bool> = sqlx::query_scalar(
            "SELECT evicting_since IS NOT NULL FROM stored_blobs \
             WHERE algorithm = $1 AND hash = $2 AND size = $3 FOR UPDATE",
        )
        .bind(&key.0)
        .bind(key.1)
        .bind(key.2)
        .fetch_optional(&mut *connection)
        .await?;
        match evicting {
            Some(false) => {
                sqlx::query(
                    "UPDATE stored_blobs SET uses = uses + 1 \
                     WHERE algorithm = $1 AND hash = $2 AND size = $3 AND uses < $4",
                )
                .bind(&key.0)
                .bind(key.1)
                .bind(key.2)
                .bind(MAX_USES)
                .execute(&mut *connection)
                .await?;
                return Ok(RegisterOutcome::Registered);
            }
            Some(true) if stored == PutOutcome::AlreadyExists => {
                return Ok(RegisterOutcome::Evicting);
            }
            Some(true) => {
                let queue = take_ghost(connection, digest).await?;
                sqlx::query(
                    "UPDATE stored_blobs \
                     SET evicting_since = NULL, queue = $4, uses = 0, \
                         position = nextval('stored_blob_positions') \
                     WHERE algorithm = $1 AND hash = $2 AND size = $3",
                )
                .bind(&key.0)
                .bind(key.1)
                .bind(key.2)
                .bind(queue.as_str())
                .execute(&mut *connection)
                .await?;
                return Ok(RegisterOutcome::Registered);
            }
            None => {
                // Insert before consuming the ghost, so the ghost is only
                // ever locked by the transaction that holds the new row.
                let inserted = sqlx::query(
                    "INSERT INTO stored_blobs (algorithm, hash, size, queue, position) \
                     VALUES ($1, $2, $3, 'small', nextval('stored_blob_positions')) \
                     ON CONFLICT DO NOTHING",
                )
                .bind(&key.0)
                .bind(key.1)
                .bind(key.2)
                .execute(&mut *connection)
                .await?
                .rows_affected();
                if inserted == 0 {
                    continue;
                }
                if take_ghost(connection, digest).await? == Queue::Main {
                    sqlx::query(
                        "UPDATE stored_blobs SET queue = 'main' \
                         WHERE algorithm = $1 AND hash = $2 AND size = $3",
                    )
                    .bind(&key.0)
                    .bind(key.1)
                    .bind(key.2)
                    .execute(&mut *connection)
                    .await?;
                }
                return Ok(RegisterOutcome::Registered);
            }
        }
    }
    anyhow::bail!("stored blob row kept changing during registration")
}

/// The oldest heads of a queue, locked for this eviction.
///
/// A head another transaction holds is skipped rather than waited for; it
/// stays at the head for the next eviction.
async fn queue_heads(
    connection: &mut PgConnection,
    queue: Queue,
    limit: u32,
) -> anyhow::Result<Vec<(Digest, Head)>> {
    let rows = sqlx::query(
        "SELECT algorithm, hash, size, uses FROM stored_blobs \
         WHERE queue = $1 AND evicting_since IS NULL \
         ORDER BY position LIMIT $2 FOR UPDATE SKIP LOCKED",
    )
    .bind(queue.as_str())
    .bind(i64::from(limit))
    .fetch_all(&mut *connection)
    .await?;
    rows.iter()
        .map(|row| {
            let digest = row_digest(row)?;
            let head = Head {
                size: digest.size,
                uses: row.try_get("uses")?,
            };
            Ok((digest, head))
        })
        .collect()
}

/// Move judged heads to their queue's tail with the given assignments, in
/// the order they were judged. Returns the rows it moved.
async fn requeue(
    connection: &mut PgConnection,
    digests: &[Digest],
    assignments: &str,
) -> anyhow::Result<Vec<sqlx::postgres::PgRow>> {
    if digests.is_empty() {
        return Ok(Vec::new());
    }
    let (algorithms, hashes, sizes) = digest_columns(digests);
    let statement = format!(
        "WITH ordered AS ( \
             SELECT algorithm, hash, size, nextval('stored_blob_positions') AS position \
             FROM UNNEST($1::text[], $2::text[], $3::bigint[]) WITH ORDINALITY \
                  AS judged(algorithm, hash, size, ordinality) \
             ORDER BY ordinality \
         ) \
         UPDATE stored_blobs AS blobs SET position = ordered.position, {assignments} \
         FROM ordered \
         WHERE blobs.algorithm = ordered.algorithm \
           AND blobs.hash = ordered.hash \
           AND blobs.size = ordered.size \
         RETURNING blobs.algorithm, blobs.hash, blobs.size, blobs.position"
    );
    Ok(sqlx::query(sqlx::AssertSqlSafe(statement))
        .bind(algorithms)
        .bind(hashes)
        .bind(sizes)
        .fetch_all(&mut *connection)
        .await?)
}

/// Apply one queue's verdicts, and return the victims they mark.
async fn apply_verdicts(
    connection: &mut PgConnection,
    queue: Queue,
    verdicts: &[(Digest, Verdict)],
) -> anyhow::Result<Vec<Victim>> {
    let with = |wanted: Verdict| {
        verdicts
            .iter()
            .filter(move |(_, verdict)| *verdict == wanted)
            .map(|(digest, _)| digest.clone())
            .collect::<Vec<_>>()
    };
    requeue(
        connection,
        &with(Verdict::Promote),
        "queue = 'main', uses = 0",
    )
    .await?;
    requeue(connection, &with(Verdict::Rotate), "uses = blobs.uses - 1").await?;

    let evicted = with(Verdict::Evict);
    let victims = requeue(connection, &evicted, "evicting_since = now()")
        .await?
        .iter()
        .map(row_victim)
        .collect::<anyhow::Result<Vec<_>>>()?;
    if queue == Queue::Small && !evicted.is_empty() {
        let (algorithms, hashes, sizes) = digest_columns(&evicted);
        sqlx::query(
            "INSERT INTO ghost_blobs (algorithm, hash, size, position) \
             SELECT algorithm, hash, size, nextval('stored_blob_positions') \
             FROM UNNEST($1::text[], $2::text[], $3::bigint[]) WITH ORDINALITY \
                  AS evicted(algorithm, hash, size, ordinality) \
             ORDER BY ordinality \
             ON CONFLICT (algorithm, hash, size) DO UPDATE SET position = EXCLUDED.position",
        )
        .bind(algorithms)
        .bind(hashes)
        .bind(sizes)
        .execute(&mut *connection)
        .await?;
    }
    Ok(victims)
}

/// Make victims read as misses: drop their namespace rows and the action
/// results that name them at their top level.
async fn hide_victims(connection: &mut PgConnection, victims: &[Victim]) -> anyhow::Result<()> {
    let (algorithms, hashes, sizes) = digest_columns(victims.iter().map(|victim| &victim.digest));
    // Lock in key order, as a committing action result does, so the two
    // cannot deadlock.
    sqlx::query(
        "SELECT 1 FROM namespace_blobs AS blobs \
         JOIN UNNEST($1::text[], $2::text[], $3::bigint[]) AS victim(algorithm, hash, size) \
           ON blobs.algorithm = victim.algorithm \
          AND blobs.hash = victim.hash \
          AND blobs.size = victim.size \
         ORDER BY blobs.namespace, blobs.algorithm, blobs.hash, blobs.size \
         FOR UPDATE OF blobs",
    )
    .bind(&algorithms)
    .bind(&hashes)
    .bind(&sizes)
    .execute(&mut *connection)
    .await?;
    sqlx::query(
        "DELETE FROM namespace_blobs AS blobs \
         USING UNNEST($1::text[], $2::text[], $3::bigint[]) AS victim(algorithm, hash, size) \
         WHERE blobs.algorithm = victim.algorithm \
           AND blobs.hash = victim.hash \
           AND blobs.size = victim.size",
    )
    .bind(&algorithms)
    .bind(&hashes)
    .bind(&sizes)
    .execute(&mut *connection)
    .await?;

    // One statement per reference, so each can use its expression index.
    for reference in ["output_root", "metadata"] {
        let statement = format!(
            "DELETE FROM action_results AS results \
             USING UNNEST($1::text[], $2::text[], $3::bigint[]) AS victim(algorithm, hash, size) \
             WHERE results.result -> '{reference}' ->> 'hash' = victim.hash \
               AND results.result -> '{reference}' ->> 'algorithm' = victim.algorithm \
               AND (results.result -> '{reference}' ->> 'size')::bigint = victim.size"
        );
        sqlx::query(sqlx::AssertSqlSafe(statement))
            .bind(&algorithms)
            .bind(&hashes)
            .bind(&sizes)
            .execute(&mut *connection)
            .await?;
    }
    Ok(())
}

/// Keep no more ghost keys than the main queue has blobs, oldest out first.
///
/// A ghost an upload is consuming is skipped, since waiting for it could
/// deadlock with that upload's counter update.
async fn trim_ghosts(connection: &mut PgConnection) -> anyhow::Result<()> {
    let usage = read_usage(&mut *connection).await?;
    let excess = usage.ghost_blobs.saturating_sub(usage.main_blobs);
    if excess == 0 {
        return Ok(());
    }
    sqlx::query(
        "DELETE FROM ghost_blobs WHERE (algorithm, hash, size) IN ( \
             SELECT algorithm, hash, size FROM ghost_blobs ORDER BY position LIMIT $1 \
             FOR UPDATE SKIP LOCKED \
         )",
    )
    .bind(i64::try_from(excess)?)
    .execute(&mut *connection)
    .await?;
    Ok(())
}

/// Times a transaction that PostgreSQL ended as a deadlock is tried again.
const MAX_DEADLOCK_RETRIES: u32 = 3;

fn is_deadlock(error: &anyhow::Error) -> bool {
    error
        .downcast_ref::<sqlx::Error>()
        .and_then(|error| error.as_database_error())
        .and_then(|error| error.code())
        .is_some_and(|code| code == "40P01")
}

impl PostgresMetadata {
    /// One attempt of `evict`, in one transaction.
    async fn try_evict(&self, target: &EvictionTarget) -> anyhow::Result<Vec<Victim>> {
        let mut transaction = self.pool.begin().await?;
        let locked: bool =
            sqlx::query_scalar("SELECT pg_try_advisory_xact_lock($1, hashtext(current_schema()))")
                .bind(EVICTION_LOCK)
                .fetch_one(&mut *transaction)
                .await?;
        if !locked {
            return Ok(Vec::new());
        }

        let mut fifo = Fifo::new(read_usage(&mut *transaction).await?, *target);
        let mut victims = Vec::new();
        while let Some(queue) = fifo.next_queue() {
            let limit = fifo.remaining().min(HEAD_BATCH);
            let heads = queue_heads(&mut transaction, queue, limit).await?;
            if heads.is_empty() {
                fifo.drained(queue);
                continue;
            }
            let mut verdicts = Vec::with_capacity(heads.len());
            for (digest, head) in heads {
                if fifo.next_queue() != Some(queue) {
                    break;
                }
                verdicts.push((digest, fifo.judge(queue, head)));
            }
            victims.extend(apply_verdicts(&mut transaction, queue, &verdicts).await?);
        }

        if !victims.is_empty() {
            hide_victims(&mut transaction, &victims).await?;
            trim_ghosts(&mut transaction).await?;
        }
        transaction.commit().await?;
        Ok(victims)
    }

    /// One attempt of `register_blob`, in one transaction.
    async fn try_register_blob(
        &self,
        namespace: &str,
        digest: &Digest,
        stored: PutOutcome,
    ) -> anyhow::Result<RegisterOutcome> {
        let mut transaction = self.pool.begin().await?;
        if claim_stored_blob(&mut transaction, digest, stored).await? == RegisterOutcome::Evicting {
            return Ok(RegisterOutcome::Evicting);
        }
        sqlx::query(
            "INSERT INTO namespace_blobs (namespace, algorithm, hash, size) \
             VALUES ($1, $2, $3, $4) \
             ON CONFLICT (namespace, algorithm, hash, size) DO UPDATE \
             SET created_at = CASE WHEN $5 THEN now() ELSE namespace_blobs.created_at END, \
                 last_accessed_at = now()",
        )
        .bind(namespace)
        .bind(digest.algorithm.to_string())
        .bind(&digest.hash)
        .bind(digest.size as i64)
        .bind(matches!(stored, PutOutcome::Created))
        .execute(&mut *transaction)
        .await?;
        transaction.commit().await?;
        Ok(RegisterOutcome::Registered)
    }
}

/// Whether a commit repeats the result already held or contradicts it.
fn compare_results(
    existing: &ActionResult,
    encoded: &serde_json::Value,
) -> anyhow::Result<CommitOutcome> {
    Ok(if serde_json::to_value(existing)? == *encoded {
        CommitOutcome::AlreadyExists
    } else {
        CommitOutcome::Conflict
    })
}

fn representable_digests(digests: &[Digest]) -> Vec<(&Digest, i64)> {
    digests
        .iter()
        .filter_map(|digest| i64::try_from(digest.size).ok().map(|size| (digest, size)))
        .collect()
}

#[async_trait]
impl MetadataStore for PostgresMetadata {
    async fn visible_blobs(
        &self,
        namespace: &str,
        digests: &[Digest],
    ) -> anyhow::Result<Vec<Digest>> {
        let digests = representable_digests(digests);
        if digests.is_empty() {
            return Ok(Vec::new());
        }
        let algorithms = digests
            .iter()
            .map(|(digest, _)| digest.algorithm.to_string())
            .collect::<Vec<_>>();
        let hashes = digests
            .iter()
            .map(|(digest, _)| digest.hash.clone())
            .collect::<Vec<_>>();
        let sizes = digests.iter().map(|(_, size)| *size).collect::<Vec<_>>();
        let rows = sqlx::query(
            "SELECT requested.ordinality \
             FROM UNNEST($2::text[], $3::text[], $4::bigint[]) WITH ORDINALITY \
                  AS requested(algorithm, hash, size, ordinality) \
             JOIN namespace_blobs AS blobs \
               ON blobs.algorithm = requested.algorithm \
              AND blobs.hash = requested.hash \
              AND blobs.size = requested.size \
             WHERE blobs.namespace = $1 \
             ORDER BY requested.ordinality",
        )
        .bind(namespace)
        .bind(algorithms)
        .bind(hashes)
        .bind(sizes)
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter()
            .map(|row| {
                let ordinal: i64 = row.try_get("ordinality")?;
                let index = usize::try_from(ordinal - 1)?;
                digests
                    .get(index)
                    .map(|(digest, _)| (*digest).clone())
                    .ok_or_else(|| anyhow::anyhow!("database returned an invalid blob ordinal"))
            })
            .collect()
    }

    async fn sweep(&self, older_than_days: u32) -> anyhow::Result<SweepOutcome> {
        let age = format!("{older_than_days} days");
        // One transaction, so no reader sees a result whose blobs this sweep
        // has already removed. Blobs go first; the dangling query below then
        // observes the post-delete state.
        let mut transaction = self.pool.begin().await?;
        let blobs =
            sqlx::query("DELETE FROM namespace_blobs WHERE created_at < now() - $1::interval")
                .bind(&age)
                .execute(&mut *transaction)
                .await?
                .rows_affected();

        // A result whose objects are gone can only produce a miss, and it costs
        // a wasted round trip every time a client asks for it. Only the
        // top-level objects are checked: a directory that lost a nested object
        // still restores as a miss, which is safe.
        let action_results = sqlx::query(
            "DELETE FROM action_results AS results \
             WHERE EXISTS ( \
               SELECT 1 \
               FROM (VALUES (results.result -> 'metadata'), \
                            (results.result -> 'output_root')) AS referenced(digest) \
               WHERE jsonb_typeof(referenced.digest) = 'object' \
                 AND NOT EXISTS ( \
                   SELECT 1 FROM namespace_blobs AS blobs \
                   WHERE blobs.namespace = results.namespace \
                     AND blobs.algorithm = referenced.digest ->> 'algorithm' \
                     AND blobs.hash = referenced.digest ->> 'hash' \
                     AND blobs.size = (referenced.digest ->> 'size')::bigint \
                 ) \
             )",
        )
        .execute(&mut *transaction)
        .await?
        .rows_affected();

        // Manifests only predict actions, so an old one costs a cold prefetch
        // rather than a wrong answer. They are aged out on their own use.
        let manifests =
            sqlx::query("DELETE FROM action_manifests WHERE updated_at < now() - $1::interval")
                .bind(&age)
                .execute(&mut *transaction)
                .await?
                .rows_affected();

        transaction.commit().await?;
        Ok(SweepOutcome {
            blobs,
            action_results,
            manifests,
        })
    }

    async fn store_usage(&self) -> anyhow::Result<StoreUsage> {
        read_usage(&self.pool).await
    }

    async fn evict(&self, target: &EvictionTarget) -> anyhow::Result<Vec<Victim>> {
        // An eviction and an upload update the same counters in different
        // orders, so PostgreSQL may end one of them as a deadlock.
        let mut attempts = 0;
        loop {
            match self.try_evict(target).await {
                Err(error) if attempts < MAX_DEADLOCK_RETRIES && is_deadlock(&error) => {
                    attempts += 1;
                }
                result => return result,
            }
        }
    }

    async fn restart_stale_evictions(
        &self,
        older_than: std::time::Duration,
        limit: u32,
    ) -> anyhow::Result<Vec<Victim>> {
        sqlx::query(
            "UPDATE stored_blobs AS blobs \
             SET evicting_since = now(), position = nextval('stored_blob_positions') \
             FROM ( \
                 SELECT algorithm, hash, size FROM stored_blobs \
                 WHERE evicting_since < now() - make_interval(secs => $1) \
                 ORDER BY evicting_since LIMIT $2 \
                 FOR UPDATE SKIP LOCKED \
             ) AS stale \
             WHERE blobs.algorithm = stale.algorithm \
               AND blobs.hash = stale.hash \
               AND blobs.size = stale.size \
             RETURNING blobs.algorithm, blobs.hash, blobs.size, blobs.position",
        )
        .bind(older_than.as_secs_f64())
        .bind(i64::from(limit))
        .fetch_all(&self.pool)
        .await?
        .iter()
        .map(row_victim)
        .collect()
    }

    async fn forget_evicted(&self, victims: &[Victim]) -> anyhow::Result<u64> {
        let (algorithms, hashes, sizes) =
            digest_columns(victims.iter().map(|victim| &victim.digest));
        let positions = victims
            .iter()
            .map(|victim| victim.position)
            .collect::<Vec<_>>();
        Ok(sqlx::query(
            "DELETE FROM stored_blobs AS blobs \
             USING UNNEST($1::text[], $2::text[], $3::bigint[], $4::bigint[]) \
                   AS victim(algorithm, hash, size, position) \
             WHERE blobs.algorithm = victim.algorithm \
               AND blobs.hash = victim.hash \
               AND blobs.size = victim.size \
               AND blobs.position = victim.position \
               AND blobs.evicting_since IS NOT NULL",
        )
        .bind(algorithms)
        .bind(hashes)
        .bind(sizes)
        .bind(positions)
        .execute(&self.pool)
        .await?
        .rows_affected())
    }

    fn pool_stats(&self) -> Option<PoolStats> {
        Some(PoolStats {
            max: self.pool.options().get_max_connections(),
            open: self.pool.size(),
            idle: self.pool.num_idle(),
        })
    }

    async fn touch_blobs(&self, namespace: &str, digests: &[Digest]) -> anyhow::Result<()> {
        let digests = representable_digests(digests);
        if digests.is_empty() {
            return Ok(());
        }
        let algorithms = digests
            .iter()
            .map(|(digest, _)| digest.algorithm.to_string())
            .collect::<Vec<_>>();
        let hashes = digests
            .iter()
            .map(|(digest, _)| digest.hash.clone())
            .collect::<Vec<_>>();
        let sizes = digests.iter().map(|(_, size)| *size).collect::<Vec<_>>();
        // Skip blobs touched recently so a frequently served blob costs at most
        // one write per interval rather than one per read. Rows another
        // transaction holds, such as an eviction, are skipped too: an access
        // is best-effort, and waiting could deadlock with that transaction.
        sqlx::query(
            "UPDATE namespace_blobs AS blobs \
             SET last_accessed_at = now() \
             FROM ( \
                 SELECT blobs.namespace, blobs.algorithm, blobs.hash, blobs.size \
                 FROM namespace_blobs AS blobs \
                 JOIN UNNEST($2::text[], $3::text[], $4::bigint[]) \
                      AS requested(algorithm, hash, size) \
                   ON blobs.algorithm = requested.algorithm \
                  AND blobs.hash = requested.hash \
                  AND blobs.size = requested.size \
                 WHERE blobs.namespace = $1 \
                   AND blobs.last_accessed_at < now() - $5::interval \
                 FOR UPDATE OF blobs SKIP LOCKED \
             ) AS stale \
             WHERE blobs.namespace = stale.namespace \
               AND blobs.algorithm = stale.algorithm \
               AND blobs.hash = stale.hash \
               AND blobs.size = stale.size",
        )
        .bind(namespace)
        .bind(&algorithms)
        .bind(&hashes)
        .bind(&sizes)
        .bind(ACCESS_REFRESH_INTERVAL)
        .execute(&self.pool)
        .await?;

        // A hit on the stored blob, for eviction. Reads arrive here batched
        // per flush, and a blob already at the most uses costs no write.
        sqlx::query(
            "UPDATE stored_blobs AS blobs \
             SET uses = blobs.uses + 1 \
             FROM ( \
                 SELECT blobs.algorithm, blobs.hash, blobs.size \
                 FROM stored_blobs AS blobs \
                 JOIN UNNEST($1::text[], $2::text[], $3::bigint[]) \
                      AS requested(algorithm, hash, size) \
                   ON blobs.algorithm = requested.algorithm \
                  AND blobs.hash = requested.hash \
                  AND blobs.size = requested.size \
                 WHERE blobs.uses < $4 AND blobs.evicting_since IS NULL \
                 FOR UPDATE OF blobs SKIP LOCKED \
             ) AS used \
             WHERE blobs.algorithm = used.algorithm \
               AND blobs.hash = used.hash \
               AND blobs.size = used.size",
        )
        .bind(&algorithms)
        .bind(&hashes)
        .bind(&sizes)
        .bind(MAX_USES)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn register_blob(
        &self,
        namespace: &str,
        digest: &Digest,
        stored: PutOutcome,
    ) -> anyhow::Result<RegisterOutcome> {
        // `created_at` has to track the object's age in storage, since that is
        // what a lifecycle rule expires and what `sweep` follows. An upload
        // that wrote the object restarts both, so the row follows it; one
        // refused because the object was already there restarts neither, and
        // moving the row forward would leave it visible long after the
        // lifecycle deleted the object it names.
        //
        // A first registration of an object another namespace uploaded earlier
        // is the one case this cannot get right: the row starts at now() while
        // the object is already partway to its expiry, so it can outlive the
        // object by up to the retention window. The next sweep after that
        // removes it.
        //
        // The stored row goes first and stays locked to the commit, so an
        // eviction cannot hide the blob between the two writes.
        //
        // An eviction locks counters, then ghosts; a registration may lock a
        // ghost, then a counter. PostgreSQL ends such a deadlock by failing
        // one transaction, and a failed registration tries again.
        let mut attempts = 0;
        loop {
            match self.try_register_blob(namespace, digest, stored).await {
                Err(error) if attempts < MAX_DEADLOCK_RETRIES && is_deadlock(&error) => {
                    attempts += 1;
                }
                result => return result,
            }
        }
    }

    async fn forget_blob(&self, namespace: &str, digest: &Digest) -> anyhow::Result<()> {
        sqlx::query(
            "DELETE FROM namespace_blobs \
             WHERE namespace = $1 AND algorithm = $2 AND hash = $3 AND size = $4",
        )
        .bind(namespace)
        .bind(digest.algorithm.to_string())
        .bind(&digest.hash)
        .bind(digest.size as i64)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn get(&self, namespace: &str, action: &Digest) -> anyhow::Result<Option<ActionResult>> {
        let row = sqlx::query("SELECT result FROM action_results WHERE namespace = $1 AND algorithm = $2 AND hash = $3 AND size = $4")
            .bind(namespace).bind(action.algorithm.to_string()).bind(&action.hash).bind(action.size as i64)
            .fetch_optional(&self.pool).await?;
        row.map(|row| serde_json::from_value(row.get("result")).map_err(Into::into))
            .transpose()
    }

    async fn get_batch(
        &self,
        namespace: &str,
        actions: &[Digest],
    ) -> anyhow::Result<Vec<ActionResult>> {
        let actions = representable_digests(actions);
        if actions.is_empty() {
            return Ok(Vec::new());
        }
        let algorithms = actions
            .iter()
            .map(|(digest, _)| digest.algorithm.to_string())
            .collect::<Vec<_>>();
        let hashes = actions
            .iter()
            .map(|(digest, _)| digest.hash.clone())
            .collect::<Vec<_>>();
        let sizes = actions.iter().map(|(_, size)| *size).collect::<Vec<_>>();
        // Keep this as one round trip, but make every requested digest an
        // explicit primary-key probe. A join against the whole action-results
        // relation can turn into a hash join as a namespace grows, scanning and
        // decoding every cached row to answer a few hundred requested keys.
        // The correlated scalar subquery is unique by the primary key and keeps
        // the cost proportional to the request instead of the namespace.
        let rows = sqlx::query(
            "SELECT ( \
                 SELECT results.result \
                 FROM action_results AS results \
                 WHERE results.namespace = $1 \
                   AND results.algorithm = requested.algorithm \
                   AND results.hash = requested.hash \
                   AND results.size = requested.size \
             ) AS result \
             FROM UNNEST($2::text[], $3::text[], $4::bigint[]) WITH ORDINALITY \
                  AS requested(algorithm, hash, size, ordinality) \
             ORDER BY requested.ordinality",
        )
        .bind(namespace)
        .bind(algorithms)
        .bind(hashes)
        .bind(sizes)
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter()
            .filter_map(
                |row| match row.try_get::<Option<serde_json::Value>, _>("result") {
                    Ok(Some(result)) => Some(serde_json::from_value(result).map_err(Into::into)),
                    Ok(None) => None,
                    Err(error) => Some(Err(error.into())),
                },
            )
            .collect()
    }

    async fn commit(
        &self,
        namespace: &str,
        action: &Digest,
        result: &ActionResult,
    ) -> anyhow::Result<CommitOutcome> {
        let encoded = serde_json::to_value(result)?;
        if let Some(existing) = self.get(namespace, action).await? {
            return compare_results(&existing, &encoded);
        }

        // The request checked every blob the result names, but an eviction
        // may have hidden one since. Locking the top-level ones' rows makes
        // an eviction wait for this commit, which it then sees and removes,
        // or makes this commit see the eviction.
        let mut references = [result.metadata.as_ref(), result.output_root.as_ref()]
            .into_iter()
            .flatten()
            .collect::<Vec<_>>();
        references
            .sort_by(|a, b| (&a.algorithm, &a.hash, a.size).cmp(&(&b.algorithm, &b.hash, b.size)));
        references.dedup();
        let mut transaction = self.pool.begin().await?;
        if !references.is_empty() {
            let (algorithms, hashes, sizes) = digest_columns(references.iter().copied());
            let held = sqlx::query(
                "SELECT 1 FROM namespace_blobs AS blobs \
                 JOIN UNNEST($2::text[], $3::text[], $4::bigint[]) AS referenced(algorithm, hash, size) \
                   ON blobs.algorithm = referenced.algorithm \
                  AND blobs.hash = referenced.hash \
                  AND blobs.size = referenced.size \
                 WHERE blobs.namespace = $1 \
                 ORDER BY blobs.namespace, blobs.algorithm, blobs.hash, blobs.size \
                 FOR KEY SHARE OF blobs",
            )
            .bind(namespace)
            .bind(algorithms)
            .bind(hashes)
            .bind(sizes)
            .fetch_all(&mut *transaction)
            .await?
            .len();
            if held < references.len() {
                return Ok(CommitOutcome::MissingBlob);
            }
        }
        let inserted = sqlx::query("INSERT INTO action_results (namespace, algorithm, hash, size, result) VALUES ($1, $2, $3, $4, $5) ON CONFLICT DO NOTHING")
            .bind(namespace).bind(action.algorithm.to_string()).bind(&action.hash).bind(action.size as i64).bind(&encoded)
            .execute(&mut *transaction).await?.rows_affected();
        transaction.commit().await?;
        if inserted == 1 {
            return Ok(CommitOutcome::Created);
        }
        // Another commit won the race; an eviction may also have removed
        // its result since, which leaves a miss.
        let Some(existing) = self.get(namespace, action).await? else {
            return Ok(CommitOutcome::MissingBlob);
        };
        compare_results(&existing, &encoded)
    }

    async fn get_manifest(
        &self,
        namespace: &str,
        key: &Digest,
    ) -> anyhow::Result<Option<ManifestRecord>> {
        let row = sqlx::query("SELECT etag, manifest FROM action_manifests WHERE namespace = $1 AND algorithm = $2 AND hash = $3 AND size = $4")
            .bind(namespace).bind(key.algorithm.to_string()).bind(&key.hash).bind(key.size as i64)
            .fetch_optional(&self.pool).await?;
        row.map(|row| {
            Ok(ManifestRecord {
                etag: row.get("etag"),
                manifest: serde_json::from_value(row.get("manifest"))?,
            })
        })
        .transpose()
    }

    async fn commit_manifest(
        &self,
        namespace: &str,
        key: &Digest,
        expected_etag: Option<&str>,
        etag: &str,
        manifest: &TaskActionManifest,
    ) -> anyhow::Result<ManifestCommitOutcome> {
        let manifest = serde_json::to_value(manifest)?;
        let rows = if let Some(expected_etag) = expected_etag {
            sqlx::query("UPDATE action_manifests SET etag = $5, manifest = $6, updated_at = now() WHERE namespace = $1 AND algorithm = $2 AND hash = $3 AND size = $4 AND etag = $7")
                .bind(namespace).bind(key.algorithm.to_string()).bind(&key.hash).bind(key.size as i64)
                .bind(etag).bind(&manifest).bind(expected_etag)
                .execute(&self.pool).await?.rows_affected()
        } else {
            sqlx::query("INSERT INTO action_manifests (namespace, algorithm, hash, size, etag, manifest) VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT DO NOTHING")
                .bind(namespace).bind(key.algorithm.to_string()).bind(&key.hash).bind(key.size as i64)
                .bind(etag).bind(&manifest)
                .execute(&self.pool).await?.rows_affected()
        };
        Ok(if rows == 0 {
            ManifestCommitOutcome::PreconditionFailed
        } else if expected_etag.is_some() {
            ManifestCommitOutcome::Updated
        } else {
            ManifestCommitOutcome::Created
        })
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::Duration;

    use super::*;
    use crate::model::Algorithm;

    /// Connect to the database CI provides for the tests below.
    ///
    /// A local run without one skips them, but CI must never skip silently:
    /// these are the only coverage this backend has.
    async fn store() -> Option<PostgresMetadata> {
        match std::env::var("MBX_CACHE_TEST_DATABASE_URL") {
            Ok(url) => Some(
                PostgresMetadata::connect(&url, 4, Duration::from_secs(30), None)
                    .await
                    .expect("the test database should accept connections"),
            ),
            Err(_) => {
                assert!(
                    std::env::var_os("CI").is_none(),
                    "MBX_CACHE_TEST_DATABASE_URL must be set so CI exercises this backend"
                );
                eprintln!(
                    "skipping: set MBX_CACHE_TEST_DATABASE_URL to run the PostgreSQL metadata tests"
                );
                None
            }
        }
    }

    #[tokio::test]
    async fn an_empty_connection_pool_is_rejected_before_connecting() {
        let error = PostgresMetadata::connect(
            "postgres://unreachable.invalid/cache",
            0,
            Duration::from_secs(30),
            None,
        )
        .await
        .err()
        .expect("a zero-sized pool must be rejected");
        assert_eq!(
            error.to_string(),
            "database max connections must be at least 1"
        );
    }

    #[test]
    fn retires_expired_connections_one_per_spacing() {
        let retirement = Retirement::new(Duration::from_secs(60), Duration::from_millis(50));
        let expired = Duration::from_secs(61);

        assert!(!retirement.should_retire(Duration::from_secs(59)));
        assert!(retirement.should_retire(expired));
        assert!(!retirement.should_retire(expired));
        std::thread::sleep(Duration::from_millis(60));
        assert!(retirement.should_retire(expired));
    }

    #[tokio::test]
    async fn a_released_connection_past_its_lifetime_is_closed_one_at_a_time() {
        if store().await.is_none() {
            return;
        }
        let url = std::env::var("MBX_CACHE_TEST_DATABASE_URL").unwrap();
        let spacing = Duration::from_millis(500);
        let store = PostgresMetadata::connect(&url, 2, spacing, Some(Duration::from_millis(1)))
            .await
            .unwrap();
        let first = store.pool.acquire().await.unwrap();
        let second = store.pool.acquire().await.unwrap();
        // Releasing the migration's connection already took one retirement.
        tokio::time::sleep(spacing).await;

        drop(first);
        drop(second);
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while (store.pool.size() > 1 || store.pool.num_idle() == 0)
            && std::time::Instant::now() < deadline
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        assert_eq!(store.pool.size(), 1);
        assert_eq!(store.pool.num_idle(), 1);
    }

    #[tokio::test]
    async fn reports_connections_in_use() {
        let Some(store) = store().await else {
            return;
        };
        let _held = store.pool.acquire().await.unwrap();

        let stats = store.pool_stats().unwrap();

        assert_eq!(stats.max, 4);
        assert!(stats.open >= 1);
        assert!((stats.idle as u32) < stats.open);
    }

    #[tokio::test]
    async fn a_request_gives_up_on_a_full_pool_after_the_acquire_timeout() {
        if store().await.is_none() {
            return;
        }
        let url = std::env::var("MBX_CACHE_TEST_DATABASE_URL").unwrap();
        let timeout = Duration::from_millis(200);
        let store = PostgresMetadata::connect(&url, 1, timeout, None)
            .await
            .unwrap();
        let _held = store.pool.acquire().await.unwrap();

        let started = std::time::Instant::now();
        let error = store
            .visible_blobs("test/full-pool", &[test_digest("a", 1)])
            .await
            .expect_err("the only connection is held");

        assert!(matches!(
            error.downcast_ref::<sqlx::Error>(),
            Some(sqlx::Error::PoolTimedOut)
        ));
        assert!(
            started.elapsed() < timeout * 10,
            "took {:?}",
            started.elapsed()
        );
    }

    /// sqlx's SCRAM `hi()` calls `yield_now` every 5 of its 4096 PBKDF2
    /// iterations. Tokio wakes a yielded task only on the worker's next driver
    /// tick (every 61 polls when busy), so a connect costs about
    /// 819 × 61 × (one poll of the other tasks): 10s here, past the 30s
    /// acquire timeout once polls take about 600µs.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "fails until sqlx stops yielding per PBKDF2 round; needs a SCRAM-authenticated MBX_CACHE_TEST_DATABASE_URL"]
    async fn a_new_connection_opens_quickly_on_a_busy_runtime() {
        let url = std::env::var("MBX_CACHE_TEST_DATABASE_URL")
            .expect("set MBX_CACHE_TEST_DATABASE_URL to run this reproduction");
        let pool = PgPoolOptions::new().connect_lazy(&url).unwrap();
        let busy = (0..4)
            .map(|_| {
                tokio::spawn(async {
                    loop {
                        let slice = std::time::Instant::now();
                        while slice.elapsed() < Duration::from_micros(200) {
                            std::hint::spin_loop();
                        }
                        // Unlike `yield_now`, a direct wake requeues the task at once.
                        let mut woken = false;
                        std::future::poll_fn(|cx| {
                            if std::mem::replace(&mut woken, true) {
                                std::task::Poll::Ready(())
                            } else {
                                cx.waker().wake_by_ref();
                                std::task::Poll::Pending
                            }
                        })
                        .await;
                    }
                })
            })
            .collect::<Vec<_>>();

        let started = std::time::Instant::now();
        // Spawned, because the test body runs outside the runtime's workers.
        let opened = tokio::spawn(async move { pool.acquire().await.map(drop) })
            .await
            .unwrap();
        let elapsed = started.elapsed();
        busy.iter().for_each(tokio::task::JoinHandle::abort);

        opened.unwrap();
        assert!(elapsed < Duration::from_secs(2), "connect took {elapsed:?}");
    }

    /// A namespace no other test shares, so one database serves them all.
    fn namespace(label: &str) -> String {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        format!(
            "test/{label}/{}/{}",
            std::process::id(),
            COUNTER.fetch_add(1, Ordering::Relaxed)
        )
    }

    fn test_digest(fill: &str, size: u64) -> Digest {
        Digest {
            algorithm: Algorithm::Blake3.into(),
            hash: fill.repeat(64),
            size,
        }
    }

    fn action_result(action: &Digest, metadata: Option<&Digest>) -> ActionResult {
        ActionResult {
            action: action.clone(),
            metadata: metadata.cloned(),
            output_root: None,
            version: 1,
        }
    }

    /// The recorded access as text, so a test can assert it did not move.
    async fn access_timestamp(store: &PostgresMetadata, namespace: &str) -> String {
        sqlx::query(
            "SELECT last_accessed_at::text AS stamp FROM namespace_blobs WHERE namespace = $1",
        )
        .bind(namespace)
        .fetch_one(&store.pool)
        .await
        .expect("the blob row should exist")
        .try_get::<String, _>("stamp")
        .expect("stamp should be text")
    }

    async fn access_age_seconds(store: &PostgresMetadata, namespace: &str) -> f64 {
        sqlx::query(
            "SELECT EXTRACT(EPOCH FROM (now() - last_accessed_at))::float8 AS age \
             FROM namespace_blobs WHERE namespace = $1",
        )
        .bind(namespace)
        .fetch_one(&store.pool)
        .await
        .expect("the blob row should exist")
        .try_get::<f64, _>("age")
        .expect("age should be a float")
    }

    #[test]
    fn embedded_migration_versions_are_unique() {
        let mut versions = BTreeSet::new();
        for migration in MIGRATOR.iter() {
            assert!(
                versions.insert(migration.version),
                "migration version {} is duplicated",
                migration.version
            );
        }
    }

    #[test]
    fn unrepresentable_blob_sizes_are_not_queried() {
        let representable = Digest {
            algorithm: Algorithm::Blake3.into(),
            hash: "0".repeat(64),
            size: i64::MAX as u64,
        };
        let unrepresentable = Digest {
            algorithm: Algorithm::Blake3.into(),
            hash: "1".repeat(64),
            size: i64::MAX as u64 + 1,
        };

        assert_eq!(
            representable_digests(&[representable.clone(), unrepresentable]),
            vec![(&representable, i64::MAX)]
        );
    }
    /// A sweep deletes across every namespace, so tests that age rows and count
    /// what went have to take turns.
    static SWEEP: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    /// Age a namespace's rows so the sweep sees them as expired.
    async fn backdate(store: &PostgresMetadata, namespace: &str, days: u32) {
        for statement in [
            "UPDATE namespace_blobs SET created_at = now() - ($2 || ' days')::interval WHERE namespace = $1",
            "UPDATE action_results SET created_at = now() - ($2 || ' days')::interval WHERE namespace = $1",
            "UPDATE action_manifests SET updated_at = now() - ($2 || ' days')::interval WHERE namespace = $1",
        ] {
            sqlx::query(statement)
                .bind(namespace)
                .bind(days.to_string())
                .execute(&store.pool)
                .await
                .expect("backdating should succeed");
        }
    }

    #[tokio::test]
    async fn a_sweep_leaves_recent_metadata_alone() {
        let Some(store) = store().await else { return };
        let _serialized = SWEEP.lock().await;
        let namespace = namespace("sweep-recent");
        let action = test_digest("2", 10);
        store
            .register_blob(&namespace, &action, PutOutcome::Created)
            .await
            .unwrap();
        store
            .commit(&namespace, &action, &action_result(&action, None))
            .await
            .unwrap();

        let swept = store.sweep(30).await.unwrap();

        assert_eq!(swept.blobs, 0, "a fresh blob is not expired");
        assert!(store.blob_visible(&namespace, &action).await.unwrap());
        assert!(store.get(&namespace, &action).await.unwrap().is_some());
        let _ = swept.manifests;
    }

    #[tokio::test]
    async fn a_sweep_drops_expired_blobs_and_the_results_left_dangling() {
        let Some(store) = store().await else { return };
        let _serialized = SWEEP.lock().await;
        let namespace = namespace("sweep-expired");
        let action = test_digest("3", 20);
        let metadata = test_digest("4", 30);
        store
            .register_blob(&namespace, &action, PutOutcome::Created)
            .await
            .unwrap();
        store
            .register_blob(&namespace, &metadata, PutOutcome::Created)
            .await
            .unwrap();
        store
            .commit(
                &namespace,
                &action,
                &action_result(&action, Some(&metadata)),
            )
            .await
            .unwrap();
        backdate(&store, &namespace, 40).await;

        let swept = store.sweep(30).await.unwrap();

        assert_eq!(swept.blobs, 2, "both expired blobs go");
        assert_eq!(
            swept.action_results, 1,
            "the result referencing them cannot survive them"
        );
        assert!(!store.blob_visible(&namespace, &action).await.unwrap());
        assert!(store.get(&namespace, &action).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn a_sweep_keeps_a_blob_that_was_uploaded_again() {
        let Some(store) = store().await else { return };
        let _serialized = SWEEP.lock().await;
        let namespace = namespace("sweep-reuploaded");
        let blob = test_digest("9", 70);
        store
            .register_blob(&namespace, &blob, PutOutcome::Created)
            .await
            .unwrap();
        backdate(&store, &namespace, 40).await;

        // Storage expired the object and the upload wrote it again, so its age
        // there restarted and the row has to follow.
        store
            .register_blob(&namespace, &blob, PutOutcome::Created)
            .await
            .unwrap();

        assert_eq!(
            store.sweep(30).await.unwrap().blobs,
            0,
            "a re-uploaded object is not expired"
        );
        assert!(store.blob_visible(&namespace, &blob).await.unwrap());
    }

    #[tokio::test]
    async fn a_sweep_expires_a_blob_the_upload_did_not_rewrite() {
        let Some(store) = store().await else { return };
        let _serialized = SWEEP.lock().await;
        let namespace = namespace("sweep-upload-refused");
        let blob = test_digest("9", 80);
        store
            .register_blob(&namespace, &blob, PutOutcome::Created)
            .await
            .unwrap();
        backdate(&store, &namespace, 40).await;

        // The put was refused because the object was already there, so its age
        // in storage did not move and neither may the row's. Refreshing here
        // would keep the row past the lifecycle rule that deletes the object.
        store
            .register_blob(&namespace, &blob, PutOutcome::AlreadyExists)
            .await
            .unwrap();

        assert_eq!(
            store.sweep(30).await.unwrap().blobs,
            1,
            "an upload that rewrote nothing does not extend the row"
        );
        assert!(!store.blob_visible(&namespace, &blob).await.unwrap());
    }

    #[tokio::test]
    async fn a_sweep_keeps_a_result_whose_objects_are_still_there() {
        let Some(store) = store().await else { return };
        let _serialized = SWEEP.lock().await;
        let namespace = namespace("sweep-live-result");
        let action = test_digest("5", 40);
        let metadata = test_digest("6", 50);
        store
            .register_blob(&namespace, &action, PutOutcome::Created)
            .await
            .unwrap();
        store
            .register_blob(&namespace, &metadata, PutOutcome::Created)
            .await
            .unwrap();
        store
            .commit(
                &namespace,
                &action,
                &action_result(&action, Some(&metadata)),
            )
            .await
            .unwrap();
        // Age only the result. Its objects are current, so it is still useful.
        sqlx::query(
            "UPDATE action_results SET created_at = now() - interval '40 days' WHERE namespace = $1",
        )
        .bind(&namespace)
        .execute(&store.pool)
        .await
        .unwrap();

        let swept = store.sweep(30).await.unwrap();

        assert_eq!(
            swept.action_results, 0,
            "age alone does not expire a result"
        );
        assert!(store.get(&namespace, &action).await.unwrap().is_some());
    }

    #[tokio::test]
    async fn a_sweep_expires_manifests_by_their_last_update() {
        let Some(store) = store().await else { return };
        let _serialized = SWEEP.lock().await;
        let namespace = namespace("sweep-manifests");
        let key = test_digest("7", 60);
        let manifest = TaskActionManifest {
            predictions: Vec::new(),
            task: "8".repeat(64),
            version: 1,
        };
        store
            .commit_manifest(&namespace, &key, None, "etag-1", &manifest)
            .await
            .unwrap();

        assert_eq!(store.sweep(30).await.unwrap().manifests, 0);
        backdate(&store, &namespace, 40).await;
        assert_eq!(store.sweep(30).await.unwrap().manifests, 1);
        assert!(
            store
                .get_manifest(&namespace, &key)
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn blobs_are_visible_only_inside_their_namespace() {
        let Some(store) = store().await else { return };
        let mine = namespace("blobs-mine");
        let theirs = namespace("blobs-theirs");
        let present = test_digest("a", 10);
        let absent = test_digest("b", 20);

        store
            .register_blob(&mine, &present, PutOutcome::Created)
            .await
            .unwrap();

        assert_eq!(
            store
                .visible_blobs(&mine, &[present.clone(), absent.clone()])
                .await
                .unwrap(),
            vec![present.clone()],
            "only the registered blob is visible"
        );
        assert!(
            store
                .visible_blobs(&theirs, std::slice::from_ref(&present))
                .await
                .unwrap()
                .is_empty(),
            "another namespace must not see it"
        );
        assert!(store.blob_visible(&mine, &present).await.unwrap());
        assert!(!store.blob_visible(&mine, &absent).await.unwrap());
    }

    #[tokio::test]
    async fn serving_a_blob_refreshes_a_stale_access_time() {
        let Some(store) = store().await else { return };
        let namespace = namespace("touch-stale");
        let blob = test_digest("c", 30);
        store
            .register_blob(&namespace, &blob, PutOutcome::Created)
            .await
            .unwrap();
        sqlx::query(
            "UPDATE namespace_blobs SET last_accessed_at = now() - interval '3 days' \
             WHERE namespace = $1",
        )
        .bind(&namespace)
        .execute(&store.pool)
        .await
        .unwrap();
        assert!(access_age_seconds(&store, &namespace).await > 86_400.0);

        let before = access_timestamp(&store, &namespace).await;

        store.touch_blobs(&namespace, &[blob]).await.unwrap();

        assert_ne!(
            before,
            access_timestamp(&store, &namespace).await,
            "a served blob should record the access"
        );
        assert!(
            access_age_seconds(&store, &namespace).await < 60.0,
            "and the recorded access should be recent"
        );
    }

    #[tokio::test]
    async fn serving_a_blob_again_leaves_a_fresh_access_time_alone() {
        let Some(store) = store().await else { return };
        let namespace = namespace("touch-fresh");
        let blob = test_digest("d", 40);
        // Registration already recorded now(), so a read is inside the refresh
        // interval and must not write.
        store
            .register_blob(&namespace, &blob, PutOutcome::Created)
            .await
            .unwrap();

        let before = access_timestamp(&store, &namespace).await;
        tokio::time::sleep(std::time::Duration::from_millis(1_100)).await;
        store.touch_blobs(&namespace, &[blob]).await.unwrap();
        let after = access_timestamp(&store, &namespace).await;

        assert_eq!(
            before, after,
            "a blob served inside the refresh interval must cost no write"
        );
    }

    #[tokio::test]
    async fn an_action_result_commits_once_and_reports_conflicts() {
        let Some(store) = store().await else { return };
        let elsewhere = namespace("actions-elsewhere");
        let namespace = namespace("actions");
        let action = test_digest("e", 50);
        let result = action_result(&action, None);

        assert_eq!(
            store.commit(&namespace, &action, &result).await.unwrap(),
            CommitOutcome::Created
        );
        assert_eq!(
            store.commit(&namespace, &action, &result).await.unwrap(),
            CommitOutcome::AlreadyExists,
            "committing identical bytes is not a conflict"
        );
        assert_eq!(
            store
                .commit(
                    &namespace,
                    &action,
                    &action_result(&action, Some(&test_digest("f", 60)))
                )
                .await
                .unwrap(),
            CommitOutcome::Conflict,
            "a different result for the same action is a conflict"
        );

        let stored = store.get(&namespace, &action).await.unwrap().unwrap();
        assert_eq!(stored.action, action);
        assert!(stored.metadata.is_none(), "the first commit wins");
        assert!(
            store.get(&elsewhere, &action).await.unwrap().is_none(),
            "action results do not leak across namespaces"
        );
    }

    #[tokio::test]
    async fn a_batched_lookup_returns_only_the_results_a_namespace_holds() {
        let Some(store) = store().await else { return };
        let elsewhere = namespace("action-batch-elsewhere");
        let namespace = namespace("action-batch");
        let first = test_digest("1", 51);
        let second = test_digest("2", 52);
        let absent = test_digest("3", 53);
        for action in [&first, &second] {
            store
                .commit(&namespace, action, &action_result(action, None))
                .await
                .unwrap();
        }
        // Held by another namespace, so this one must not see it.
        store
            .commit(&elsewhere, &absent, &action_result(&absent, None))
            .await
            .unwrap();

        let results = store
            .get_batch(
                &namespace,
                &[first.clone(), absent.clone(), second.clone(), first.clone()],
            )
            .await
            .unwrap();

        let found: Vec<&Digest> = results.iter().map(|result| &result.action).collect();
        assert_eq!(found, vec![&first, &second, &first]);
        assert!(
            store
                .get_batch(&namespace, &[absent])
                .await
                .unwrap()
                .is_empty(),
            "a batch answers for nothing it does not hold"
        );
        assert!(
            store.get_batch(&namespace, &[]).await.unwrap().is_empty(),
            "an empty batch asks the database nothing"
        );
    }

    #[tokio::test]
    async fn manifest_commits_respect_the_expected_etag() {
        let Some(store) = store().await else { return };
        let namespace = namespace("manifests");
        let key = test_digest("1", 70);
        let manifest = TaskActionManifest {
            predictions: Vec::new(),
            task: "2".repeat(64),
            version: 1,
        };

        assert_eq!(
            store
                .commit_manifest(&namespace, &key, None, "etag-1", &manifest)
                .await
                .unwrap(),
            ManifestCommitOutcome::Created
        );
        assert_eq!(
            store
                .commit_manifest(&namespace, &key, Some("etag-1"), "etag-2", &manifest)
                .await
                .unwrap(),
            ManifestCommitOutcome::Updated
        );
        assert_eq!(
            store
                .commit_manifest(&namespace, &key, Some("etag-1"), "etag-3", &manifest)
                .await
                .unwrap(),
            ManifestCommitOutcome::PreconditionFailed,
            "a stale etag must not overwrite a newer manifest"
        );

        assert_eq!(
            store
                .get_manifest(&namespace, &key)
                .await
                .unwrap()
                .unwrap()
                .etag,
            "etag-2"
        );
    }
}
