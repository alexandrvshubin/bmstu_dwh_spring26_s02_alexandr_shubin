import json
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from operator import add
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

from store import BUCKET, read, snapshot


def start_spark():
    jars = ",".join(str(path) for path in Path("/opt/airflow-jars").glob("*.jar"))

    return (
        SparkSession.builder
        .appName("cinema-batch")
        .master("local[2]")
        .config("spark.jars", jars)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.hadoop.fs.s3a.endpoint", "http://s3:9000")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "com.amazonaws.auth.EnvironmentVariableCredentialsProvider",
        )
        .getOrCreate()
    )



def load_inputs(spark, snapshot_name, day):
    manifest = json.loads(read(f"snapshots/{snapshot_name}.json"))

    def load(name, schema):
        paths = [f"s3a://{BUCKET}/{key}" for key in manifest[name]]
        return spark.read.schema(schema).option("mode", "FAILFAST").json(paths)

    events = load(
        "events",
        "event_id string, event_time timestamp, user_id long, "
        "event_type string, content_id long, watch_time_seconds long, query string",
    )
    profiles = load(
        "profiles",
        "change_id string, user_id long, effective_at timestamp, "
        "country string, subscription_tier string",
    )
    catalogue = load(
        "catalogue",
        "content_id long, category string, duration_seconds long",
    )

    events = (
        events.dropna(subset=["event_id", "event_time", "user_id"])
        .where(F.to_date("event_time") == F.lit(day))
        .dropDuplicates(["event_id"])
    )
    profiles = profiles.dropna().dropDuplicates(["change_id"])
    catalogue = catalogue.dropna().where("duration_seconds > 0")

    return events, profiles, catalogue

def build_history(profiles):
    timeline = Window.partitionBy("user_id").orderBy("effective_at")
    state = F.struct("country", "subscription_tier")

    changes = profiles.withColumn("previous_state", F.lag(state).over(timeline))
    changes = changes.where(
        F.col("previous_state").isNull() | (state != F.col("previous_state"))
    )

    return (
        changes.withColumn("valid_to", F.lead("effective_at").over(timeline))
        .withColumnRenamed("effective_at", "valid_from")
        .select("user_id", "country", "subscription_tier", "valid_from", "valid_to")
    )

def join_views(events, catalogue, history):
    views = (
        events.where("event_type = 'view'")
        .where("content_id IS NOT NULL AND watch_time_seconds >= 0")
        .alias("v")
    )
    films = catalogue.alias("c")
    profiles = history.alias("p")

    active_profile = (
        (F.col("v.user_id") == F.col("p.user_id"))
        & (F.col("v.event_time") >= F.col("p.valid_from"))
        & (F.col("p.valid_to").isNull() | (F.col("v.event_time") < F.col("p.valid_to")))
    )

    joined = (
        views.join(films, F.col("v.content_id") == F.col("c.content_id"), "left")
        .join(profiles, active_profile, "left")
        .select(
            "v.event_id", "v.event_time", "v.user_id", "v.content_id",
            "v.watch_time_seconds", "c.category", "c.duration_seconds",
            "p.country", "p.subscription_tier",
        )
    )

    if joined.where("category IS NULL OR country IS NULL").take(1):
        raise ValueError("Missing catalogue or profile match")

    if joined.groupBy("event_id").count().where("count != 1").take(1):
        raise ValueError("Multiple matches for one view")

    return joined


def build_marts(events, joined):
    minute = (
        joined.withColumn("minute", F.date_trunc("minute", "event_time"))
        .groupBy("minute", "content_id")
        .agg(
            F.count("*").alias("views"),
            F.sum("watch_time_seconds").alias("watch_seconds"),
        )
    )

    counts = joined.groupBy("content_id").agg(F.count("*").alias("views"))
    ranking = Window.orderBy(F.desc("views"), F.asc("content_id"))
    top = counts.withColumn("position", F.row_number().over(ranking))
    top = top.where(F.col("position") <= 5)

    searches = events.where("event_type = 'search'").select("query")
    words = (
        searches.select(
            F.explode(F.split(F.lower("query"), r"(?U)\s+")).alias("word")
        )
        .where(F.length("word") > 4)
        .groupBy("word")
        .agg(F.count("*").alias("frequency"))
    )

    return minute, top, words

def check_rdd(events, joined, top, words):
    rdd_top = (
        joined.select("content_id").rdd
        .map(lambda row: (row.content_id, 1))
        .reduceByKey(add)
        .takeOrdered(5, key=lambda pair: (-pair[1], pair[0]))
    )

    searches = events.where("event_type = 'search'").select("query").rdd
    rdd_words = (
        searches.flatMap(lambda row: row.query.lower().split())
        .filter(lambda word: len(word) > 4)
        .map(lambda word: (word, 1))
        .reduceByKey(add)
        .sortByKey()
        .collect()
    )

    df_top = [
        (row.content_id, row.views)
        for row in top.orderBy("position").collect()
    ]
    df_words = [
        (row.word, row.frequency)
        for row in words.orderBy("word").collect()
    ]

    if rdd_top != df_top:
        raise ValueError("Top-5 mismatch")
    if rdd_words != df_words:
        raise ValueError("Word counts mismatch")

def main():
    day = date.fromisoformat(sys.argv[1])
    snapshot_name = sys.argv[2]
    run_id = sys.argv[3]
    base = f"s3a://{BUCKET}/runs/{day}/{run_id}"
    processed_at = datetime.now(timezone.utc)

    def save(frame, name):
        (
            frame.withColumn("run_id", F.lit(run_id))
            .withColumn("period_start", F.lit(day))
            .withColumn("period_end", F.lit(day + timedelta(days=1)))
            .withColumn("processed_at", F.lit(processed_at))
            .withColumn("snapshot", F.lit(snapshot_name))
            .write.mode("overwrite").parquet(f"{base}/{name}")
        )
    stages = ["prepare", "scd2", "join", "marts", "validate"]
    selected = [sys.argv[4]] if len(sys.argv) > 4 else stages

    if selected == ["freeze"]:
        snapshot(snapshot_name)
        return

    spark = start_spark()

    def load(name):
        return spark.read.parquet(f"{base}/{name}")

    try:
        for stage in selected:
            if stage == "prepare":
                events, profiles, catalogue = load_inputs(spark, snapshot_name, day)
                save(events, "events")
                save(profiles, "profiles")
                save(catalogue, "catalogue")

            elif stage == "scd2":
                save(build_history(load("profiles")), "scd2")

            elif stage == "join":
                joined = join_views(load("events"), load("catalogue"), load("scd2"))
                save(joined, "joined")

            elif stage == "marts":
                joined = load("joined")
                daily = joined.groupBy("country", "subscription_tier").agg(
                    F.count("*").alias("views"),
                    F.sum("watch_time_seconds").alias("watch_seconds"),
                )
                minute, top, words = build_marts(load("events"), joined)
                save(daily, "daily")
                save(minute, "minute")
                save(top, "top")
                save(words, "words")

            elif stage == "validate":
                check_rdd(load("events"), load("joined"), load("top"), load("words"))

            else:
                raise ValueError(stage)
    finally:
        spark.stop()

    


if __name__ == "__main__":
    main()