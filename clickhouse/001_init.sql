-- ClickHouse schema for queue health, match balance, and fencing forensics.

CREATE DATABASE IF NOT EXISTS matchplane;

CREATE TABLE IF NOT EXISTS matchplane.match_events (
    event_time     DateTime64(3, 'UTC'),
    event_type     LowCardinality(String),
    entity_id      String,
    pool_id        LowCardinality(String),
    pool_shard_id  LowCardinality(String),
    lease_epoch    Int64,
    config_epoch   Int64,
    reason         LowCardinality(String),
    wait_ms        Int64,
    mmr_spread     Int32,
    team_mmr_delta Int32
) ENGINE = MergeTree()
PARTITION BY toYYYYMMDD(event_time)
ORDER BY (pool_shard_id, event_type, event_time);

-- Optional Kafka ingestion pipeline from mm.audit.v1 inside Docker network.
CREATE TABLE IF NOT EXISTS matchplane.kafka_audit_raw (
    schema_version Int32,
    event_id       String,
    event_type     String,
    event_time_ms  Int64,
    payload        String
) ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:29092',
    kafka_topic_list = 'mm.audit.v1',
    kafka_group_name = 'clickhouse-audit-v1',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 1;

CREATE MATERIALIZED VIEW IF NOT EXISTS matchplane.mv_audit_to_events
TO matchplane.match_events AS
SELECT
    fromUnixTimestamp64Milli(event_time_ms) AS event_time,
    event_type,
    coalesce(JSONExtractString(payload, 'match_id'), JSONExtractString(payload, 'proposal_id')) AS entity_id,
    JSONExtractString(payload, 'pool_id') AS pool_id,
    JSONExtractString(payload, 'pool_shard_id') AS pool_shard_id,
    JSONExtractInt(payload, 'lease_epoch') AS lease_epoch,
    JSONExtractInt(payload, 'config_epoch') AS config_epoch,
    JSONExtractString(payload, 'reason') AS reason,
    JSONExtractInt(payload, 'wait_ms') AS wait_ms,
    JSONExtractInt(payload, 'mmr_spread') AS mmr_spread,
    JSONExtractInt(payload, 'team_mmr_delta') AS team_mmr_delta
FROM matchplane.kafka_audit_raw;

-- Live queue-health rollup (wait percentiles and starvation signal per shard/minute).
CREATE VIEW IF NOT EXISTS matchplane.v_queue_health AS
SELECT
    pool_shard_id,
    toStartOfMinute(event_time) AS bucket_min,
    countIf(event_type = 'MatchCommitted') AS commits,
    countIf(event_type = 'MatchAborted') AS aborts,
    countIf(event_type = 'MatchAborted' AND reason = 'stale_lease_epoch') AS stale_epoch_rejects,
    countIf(event_type = 'MatchAborted' AND reason = 'player_already_claimed') AS double_book_rejects,
    round(quantileTDigest(0.5)(wait_ms)) AS wait_p50_ms,
    round(quantileTDigest(0.95)(wait_ms)) AS wait_p95_ms,
    round(quantileTDigest(0.99)(wait_ms)) AS wait_p99_ms,
    round(avg(mmr_spread)) AS avg_mmr_spread
FROM matchplane.match_events
GROUP BY pool_shard_id, bucket_min;
