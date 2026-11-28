import json

import boto3


BUCKET = "cinema"
s3 = boto3.client("s3", endpoint_url="http://s3:9000")


def keys(prefix):
    pages = s3.get_paginator("list_objects_v2").paginate(
        Bucket=BUCKET,
        Prefix=prefix,
    )
    return sorted(
        obj["Key"]
        for page in pages
        for obj in page.get("Contents", [])
    )


def read(key):
    return s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()


def snapshot(name):
    key = f"snapshots/{name}.json"
    if key in keys("snapshots/"):
        return

    catalogue = "source/catalogue.jsonl"
    s3.head_object(Bucket=BUCKET, Key=catalogue)

    files = {
        "events": keys("raw/events/"),
        "profiles": keys("raw/profile_changes/"),
        "catalogue": [catalogue],
    }
    if not files["events"] or not files["profiles"]:
        raise ValueError("Empty input")

    s3.put_object(
        Bucket=BUCKET,
        Key=key,
        Body=json.dumps(files).encode("utf-8"),
    )