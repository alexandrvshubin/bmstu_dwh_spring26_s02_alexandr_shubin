CREATE DATABASE IF NOT EXISTS homework_data ON CLUSTER homework_cluster;

CREATE OR REPLACE VIEW homework_data.push_events_source_local ON CLUSTER homework_cluster AS
SELECT
    event_dt,
    event_id, user_id, message_id, platform, status, latency_ms
FROM file(
    'push_events.tsv.gz', 'TabSeparated',
    'event_dt DateTime, event_id UInt64, user_id UInt64, message_id UInt64,
     platform LowCardinality(String), status LowCardinality(String), latency_ms UInt32'
)
WHERE cityHash64(user_id) % 2 + 1 = toUInt8(getMacro('shard'));

CREATE TABLE IF NOT EXISTS homework_data.push_events_source ON CLUSTER homework_cluster
AS homework_data.push_events_source_local
ENGINE = Distributed(homework_cluster, homework_data, push_events_source_local, cityHash64(user_id));
