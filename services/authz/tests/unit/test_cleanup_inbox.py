"""Integration with a real on-disk inbox and a redelivered Kafka payload."""

import json
from contextlib import closing
from unittest.mock import MagicMock
from uuid import uuid4

import pytest

from internal.repositories.kafka.object_deleted import Inbox, process


def test_replay_after_offset_failure_and_restart(tmp_path):
    generation = str(uuid4())
    event = dict(
        event_id=str(uuid4()),
        generation=generation,
        object_id=generation,
        version_id=str(uuid4()),
        blob_id=str(uuid4()),
        retire_object=False,
    )
    consumer, msg = MagicMock(), MagicMock()
    msg.value.return_value = json.dumps(event).encode()
    consumer.commit.side_effect = [RuntimeError("lost offset"), None, None, None]
    effects = []

    def handle(command):
        effects.append(command.blob_id)

    path = str(tmp_path / "storage.sqlite3")
    with (
        closing(Inbox(path)) as inbox,
        pytest.raises(RuntimeError, match="lost offset"),
    ):
        process(consumer, msg, handle, inbox)
    with closing(Inbox(path)) as inbox:
        process(consumer, msg, handle, inbox)
        older = event | dict(
            event_id=str(uuid4()), blob_id=str(uuid4()), version_id=str(uuid4())
        )
        msg.value.return_value = json.dumps(older).encode()
        process(consumer, msg, handle, inbox)
    assert effects == [event["blob_id"], older["blob_id"]]
    with closing(Inbox(str(tmp_path / "authz.sqlite3"))) as other:
        process(consumer, msg, handle, other)
    assert effects[-2:] == [older["blob_id"], older["blob_id"]]
    assert consumer.commit.call_count == 4
