"""Run inside storage-cleanup on the disposable E2E broker."""

import json
import os
import time
from contextlib import closing
from tempfile import TemporaryDirectory
from uuid import uuid4

from confluent_kafka import Consumer, Producer

from internal.repositories.kafka.object_deleted import Inbox, process
from internal.repositories.kafka.topics import ensure_topic


def run():
    servers = os.environ["KAFKA_BOOTSTRAP"]
    topic = f"test-replay-{uuid4()}"
    ensure_topic(servers, topic)
    producer = Producer({"bootstrap.servers": servers})
    generation = str(uuid4())
    event = dict(
        event_id=str(uuid4()), generation=generation, object_id=generation,
        version_id=str(uuid4()), blob_id=str(uuid4()), retire_object=False,
    )
    old = event | dict(event_id=str(uuid4()), version_id=str(uuid4()), blob_id=str(uuid4()))
    for payload in (event, old, event):
        producer.produce(topic, key=generation, value=json.dumps(payload))
    assert producer.flush(15) == 0
    consumer = Consumer({
        "bootstrap.servers": servers, "group.id": topic,
        "auto.offset.reset": "earliest", "enable.auto.commit": False,
    })
    consumer.subscribe([topic])
    effects = []
    try:
        with TemporaryDirectory() as directory:
            received = 0
            deadline = time.monotonic() + 30
            while received < 3 and time.monotonic() < deadline:
                message = consumer.poll(1)
                if message is None:
                    continue
                assert not message.error(), message.error()
                with closing(Inbox(f"{directory}/inbox.db")) as inbox:
                    process(consumer, message, lambda cmd: effects.append(cmd.blob_id), inbox)
                received += 1
            assert received == 3 and effects == [event["blob_id"], old["blob_id"]], effects
    finally:
        consumer.close()
    print("PASS Kafka duplicate and reordered cleanup after reopening inbox")


if __name__ == "__main__":
    run()
