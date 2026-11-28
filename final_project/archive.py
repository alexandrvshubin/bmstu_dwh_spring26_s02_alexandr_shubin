import json
from datetime import datetime, timezone
from uuid import uuid4

import boto3
from confluent_kafka import Consumer, KafkaException


s3 = boto3.client("s3", endpoint_url="http://s3:9000")

consumer = Consumer({
    "bootstrap.servers": "kafka:9092",
    "group.id": "cinema-archive",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
})

consumer.subscribe(["cinema.events", "cinema.profile_changes"])

def save_batch(topic, partition, messages):
    stream = topic.split(".")[1]
    key = f"raw/{stream}/{partition}/{uuid4().hex}.jsonl"

    lines = []
    for message in messages:
        row = json.loads(message.value())
        row["_partition"] = partition
        row["_offset"] = message.offset()
        row["_loaded_at"] = datetime.now(timezone.utc).isoformat()
        lines.append(json.dumps(row, ensure_ascii=False))

    body = "\n".join(lines).encode("utf-8")
    s3.put_object(Bucket="cinema", Key=key, Body=body)

try:
    while True:
        groups = {}

        for message in consumer.consume(500, timeout=1):
            if message.error():
                raise KafkaException(message.error())

            key = (message.topic(), message.partition())
            groups.setdefault(key, []).append(message)

        for (topic, partition), messages in groups.items():
            save_batch(topic, partition, messages)
            consumer.commit(message=messages[-1], asynchronous=False)
finally:
    consumer.close()