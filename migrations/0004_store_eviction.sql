-- One row per object in blob storage, whatever namespaces hold it. Eviction
-- runs S3-FIFO over these rows: `queue` names the small or the main FIFO,
-- `position` orders each queue (lowest first out), and `uses` counts hits
-- since the blob entered or last rotated through its queue, saturating at 3.
-- A row with `evicting_since` set has lost its namespace rows and waits for
-- its object to be deleted.
CREATE TABLE IF NOT EXISTS stored_blobs (
    algorithm TEXT NOT NULL CHECK (algorithm IN ('blake3', 'sha256')),
    hash TEXT NOT NULL,
    size BIGINT NOT NULL CHECK (size >= 0),
    queue TEXT NOT NULL CHECK (queue IN ('small', 'main')),
    position BIGINT NOT NULL,
    uses SMALLINT NOT NULL DEFAULT 0 CHECK (uses BETWEEN 0 AND 3),
    evicting_since TIMESTAMPTZ,
    PRIMARY KEY (algorithm, hash, size)
);

CREATE INDEX IF NOT EXISTS stored_blobs_fifo
    ON stored_blobs (queue, position) WHERE evicting_since IS NULL;
CREATE INDEX IF NOT EXISTS stored_blobs_evicting
    ON stored_blobs (evicting_since) WHERE evicting_since IS NOT NULL;

CREATE SEQUENCE IF NOT EXISTS stored_blob_positions;

-- Keys recently evicted from the small queue. An insert of one of them goes
-- straight to the main queue. Eviction keeps no more of them than the main
-- queue has blobs.
CREATE TABLE IF NOT EXISTS ghost_blobs (
    algorithm TEXT NOT NULL,
    hash TEXT NOT NULL,
    size BIGINT NOT NULL,
    position BIGINT NOT NULL,
    PRIMARY KEY (algorithm, hash, size)
);

CREATE INDEX IF NOT EXISTS ghost_blobs_fifo ON ghost_blobs (position);

-- The blobs and bytes of each queue, kept by the triggers below so that no
-- pass has to sum the tables. Rows are split by the first hex digit of the
-- hash, so concurrent uploads rarely wait on the same counter row.
CREATE TABLE IF NOT EXISTS store_usage (
    queue TEXT NOT NULL CHECK (queue IN ('small', 'main', 'ghost')),
    shard TEXT NOT NULL,
    blobs BIGINT NOT NULL,
    bytes BIGINT NOT NULL,
    PRIMARY KEY (queue, shard)
);

-- Every counter row exists from the start, so a counter update never waits
-- on another transaction's insert of the same row.
INSERT INTO store_usage (queue, shard, blobs, bytes)
SELECT queue, shard, 0, 0
FROM unnest(ARRAY['small', 'main', 'ghost']) AS queue,
     unnest(string_to_array('0123456789abcdef', NULL)) AS shard
ON CONFLICT DO NOTHING;

CREATE OR REPLACE FUNCTION add_store_usage(name TEXT, hash TEXT, blobs BIGINT, bytes BIGINT)
RETURNS void LANGUAGE sql AS $$
    INSERT INTO store_usage (queue, shard, blobs, bytes)
    VALUES (name, left(hash, 1), blobs, bytes)
    ON CONFLICT (queue, shard) DO UPDATE
    SET blobs = store_usage.blobs + EXCLUDED.blobs,
        bytes = store_usage.bytes + EXCLUDED.bytes
$$;

-- A row counts toward its queue while it is not being evicted.
CREATE OR REPLACE FUNCTION count_stored_blobs() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP IN ('UPDATE', 'DELETE') AND OLD.evicting_since IS NULL THEN
        PERFORM add_store_usage(OLD.queue, OLD.hash, -1, -OLD.size);
    END IF;
    IF TG_OP IN ('UPDATE', 'INSERT') AND NEW.evicting_since IS NULL THEN
        PERFORM add_store_usage(NEW.queue, NEW.hash, 1, NEW.size);
    END IF;
    RETURN NULL;
END
$$;

CREATE OR REPLACE FUNCTION count_ghost_blobs() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        PERFORM add_store_usage('ghost', OLD.hash, -1, -OLD.size);
    ELSE
        PERFORM add_store_usage('ghost', NEW.hash, 1, NEW.size);
    END IF;
    RETURN NULL;
END
$$;

-- Only a change of queue or of eviction state moves a counter, so a hit that
-- bumps `uses` costs no counter write.
DROP TRIGGER IF EXISTS stored_blobs_usage ON stored_blobs;
CREATE TRIGGER stored_blobs_usage
    AFTER INSERT OR DELETE OR UPDATE OF queue, evicting_since ON stored_blobs
    FOR EACH ROW EXECUTE FUNCTION count_stored_blobs();

DROP TRIGGER IF EXISTS ghost_blobs_usage ON ghost_blobs;
CREATE TRIGGER ghost_blobs_usage
    AFTER INSERT OR DELETE ON ghost_blobs
    FOR EACH ROW EXECUTE FUNCTION count_ghost_blobs();

-- Blobs uploaded before this migration join the main queue, least recently
-- used first, since they have already stayed in the cache.
INSERT INTO stored_blobs (algorithm, hash, size, queue, position)
SELECT algorithm, hash, size, 'main',
       row_number() OVER (ORDER BY last_use, hash)
FROM (
    SELECT algorithm, hash, size, max(last_accessed_at) AS last_use
    FROM namespace_blobs
    GROUP BY algorithm, hash, size
) AS held
ON CONFLICT DO NOTHING;

SELECT setval('stored_blob_positions', (SELECT coalesce(max(position), 0) + 1 FROM stored_blobs), false);

-- Eviction removes the results that name an evicted blob at their top level.
-- These indexes let it find them without reading every result.
CREATE INDEX IF NOT EXISTS action_results_output_root
    ON action_results ((result -> 'output_root' ->> 'hash'));
CREATE INDEX IF NOT EXISTS action_results_metadata
    ON action_results ((result -> 'metadata' ->> 'hash'));
