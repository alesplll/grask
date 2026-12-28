"""Read immutable GC commands. Neither consumer resolves a mutable bucket/key."""

import json
import logging
import os
import sqlite3
from contextlib import closing
from dataclasses import dataclass
from uuid import UUID

from confluent_kafka import Consumer, KafkaException

from internal.repositories.kafka.topics import ensure_topic

log = logging.getLogger(__name__)


def canonical_id(value: object) -> str:
    if not isinstance(value, str) or str(UUID(value)) != value:
        raise ValueError("expected canonical UUID")
    return value


@dataclass(frozen=True)
class Deletion:
    event_id: str
    generation: str
    version_id: str | None
    blob_id: str | None
    retire_object: bool

    @classmethod
    def parse(cls, raw: bytes) -> "Deletion":
        data = json.loads(raw)
        if not isinstance(data, dict):
            raise ValueError("invalid deletion")
        event_id = canonical_id(data.get("event_id"))
        generation = canonical_id(data.get("generation"))
        if (
            generation != data.get("object_id")
            or type(data.get("retire_object")) is not bool
        ):
            raise ValueError("invalid generation or retirement flag")
        if "version_id" not in data or "blob_id" not in data:
            raise ValueError("incomplete cleanup command")
        version, blob = data.get("version_id"), data.get("blob_id")
        if version is not None:
            canonical_id(version)
        if blob is not None:
            canonical_id(blob)
            canonical_id(version)
        elif not data["retire_object"]:
            raise ValueError("empty cleanup command")
        return cls(event_id, generation, version, blob, data["retire_object"])


class Inbox:
    """One local receipt database per cleanup consumer group."""

    def __init__(self, path: str):
        self.db = sqlite3.connect(path, isolation_level=None, timeout=30)
        self.db.execute(
            "CREATE TABLE IF NOT EXISTS completed(event_id TEXT PRIMARY KEY)"
        )

    def close(self):
        self.db.close()

    def apply(self, command: Deletion, handler):
        # Serialize duplicate deliveries on this volume. If the process dies
        # after the external effect but before COMMIT, replay is safe by UUID.
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            receipt = self.db.execute(
                "INSERT OR IGNORE INTO completed VALUES (?)", (command.event_id,)
            )
            if receipt.rowcount:
                handler(command)


def process(consumer, message, handler, inbox: Inbox):
    try:
        command = Deletion.parse(message.value() or b"")
    except ValueError:
        # Legacy events lack a generation and cannot authorize destructive cleanup.
        log.warning(
            "Ignoring unsafe deletion at %s:%s", message.partition(), message.offset()
        )
    else:
        inbox.apply(command, handler)
        log.info("Processed deletion at %s:%s", message.partition(), message.offset())
    # No later offset may be committed if the downstream operation failed.
    for partition in consumer.commit(message=message, asynchronous=False) or []:
        if partition.error:
            raise KafkaException(partition.error)


def consume(servers: str, topic: str, target: str, handler) -> None:
    ensure_topic(servers, topic)
    consumer = Consumer(
        {
            "bootstrap.servers": servers,
            "group.id": f"object-cleanup-{target}-v1",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
        }
    )
    consumer.subscribe([topic])
    try:
        path = os.path.join(os.getenv("CLEANUP_STATE_DIR", "."), f"{target}.sqlite3")
        with closing(Inbox(path)) as inbox:
            while True:
                msg = consumer.poll(1)
                if msg is None:
                    continue
                if msg.error():
                    raise KafkaException(msg.error())
                process(consumer, msg, handler, inbox)
    finally:
        consumer.close()
