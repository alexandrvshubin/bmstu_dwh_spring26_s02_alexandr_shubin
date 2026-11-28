CREATE TABLE IF NOT EXISTS incoming (
    event_id String,
    event_time String,
    user_id UInt64,
    event_type String,
    content_id Nullable(UInt64),
    watch_time_seconds Nullable(UInt64),
    query Nullable(String),
    available_at String
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:9092',
    kafka_topic_list = 'cinema.events',
    kafka_group_name = 'cinema-live',
    kafka_format = 'JSONEachRow';

CREATE TABLE IF NOT EXISTS view_events (
    event_id String,
    ts DateTime('UTC'),
    content_id UInt64,
    seconds UInt64
)
ENGINE = ReplacingMergeTree
ORDER BY event_id;

CREATE MATERIALIZED VIEW IF NOT EXISTS take_views TO view_events AS
SELECT
    event_id,
    parseDateTimeBestEffort(event_time, 'UTC') AS ts,
    assumeNotNull(content_id) AS content_id,
    assumeNotNull(watch_time_seconds) AS seconds
FROM incoming
WHERE event_type = 'view'
  AND content_id IS NOT NULL
  AND watch_time_seconds IS NOT NULL;

CREATE VIEW IF NOT EXISTS live_minute AS
SELECT
    toStartOfMinute(ts) AS minute,
    content_id,
    count() AS views,
    sum(seconds) AS watch_seconds
FROM view_events FINAL
GROUP BY minute, content_id;


CREATE TABLE IF NOT EXISTS marts (
    period_start Date,
    period_end Date DEFAULT period_start + 1,
    run_id String,
    processed_at DateTime('UTC') DEFAULT now(),
    kind String,
    minute DateTime('UTC'),
    content_id UInt64,
    country String,
    subscription_tier String,
    position UInt8,
    word String,
    views UInt64,
    watch_seconds UInt64,
    frequency UInt64
)
ENGINE = MergeTree
PARTITION BY period_start
ORDER BY (kind, minute, content_id, country, subscription_tier, word);

CREATE TABLE IF NOT EXISTS marts_stage AS marts
ENGINE = MergeTree
PARTITION BY period_start
ORDER BY (kind, minute, content_id, country, subscription_tier, word);

CREATE VIEW IF NOT EXISTS report AS
SELECT minute, content_id, views, watch_seconds,
       if(kind = 'minute', 'batch', 'live') AS layer
FROM (
    SELECT *,
           max(if(kind = 'closed', period_end, toDate('2026-01-01'))) OVER () AS t
    FROM (
        SELECT kind, period_end, minute, content_id, views, watch_seconds
        FROM marts
        WHERE kind IN ('minute', 'closed')

        UNION ALL

        SELECT 'live', toDate('2026-01-01'), minute, content_id, views, watch_seconds
        FROM live_minute
    )
)
WHERE (kind = 'minute' AND toDate(minute) < t)
   OR (kind = 'live' AND toDate(minute) >= t);