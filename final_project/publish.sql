TRUNCATE TABLE marts_stage;

INSERT INTO marts_stage
    (period_start, run_id, kind, minute, content_id, views, watch_seconds)
SELECT period_start, run_id, 'minute', minute, content_id, views, watch_seconds
FROM s3(concat({base:String}, '/minute/*.parquet'), 'cinema', 'password', 'Parquet');

INSERT INTO marts_stage
    (period_start, run_id, kind, country, subscription_tier, views, watch_seconds)
SELECT period_start, run_id, 'daily', country, subscription_tier, views, watch_seconds
FROM s3(concat({base:String}, '/daily/*.parquet'), 'cinema', 'password', 'Parquet');

INSERT INTO marts_stage
    (period_start, run_id, kind, position, content_id, views)
SELECT period_start, run_id, 'top', position, content_id, views
FROM s3(concat({base:String}, '/top/*.parquet'), 'cinema', 'password', 'Parquet');

INSERT INTO marts_stage
    (period_start, run_id, kind, word, frequency)
SELECT period_start, run_id, 'words', word, frequency
FROM s3(concat({base:String}, '/words/*.parquet'), 'cinema', 'password', 'Parquet');

SELECT throwIf(
    count() != uniqExact(tuple(kind, minute, content_id, country, subscription_tier, word)),
    'Duplicate mart key'
)
FROM marts_stage;

SELECT throwIf(count() > 0, 'Overlapping profile intervals')
FROM (
    SELECT valid_from, valid_to,
           leadInFrame(toNullable(valid_from)) OVER (
               PARTITION BY user_id ORDER BY valid_from
               ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING
           ) AS next_start
    FROM s3(concat({base:String}, '/scd2/*.parquet'), 'cinema', 'password', 'Parquet')
)
WHERE valid_to <= valid_from
   OR (next_start IS NOT NULL AND (valid_to IS NULL OR valid_to > next_start));

SELECT throwIf(
    {day:Date} > coalesce(maxOrNull(period_start) + 1, toDate('2026-01-01')),
    'Previous day is still open'
)
FROM marts
WHERE kind = 'closed';

INSERT INTO marts_stage (period_start, run_id, kind)
VALUES ({day:Date}, {run:String}, 'closed');

ALTER TABLE marts REPLACE PARTITION {day:Date} FROM marts_stage;