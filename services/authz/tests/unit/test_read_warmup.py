"""Gateway readiness depends on both queries completing successfully."""

from unittest.mock import create_autospec

import pytest

from internal.repositories.neo4j.store import Neo4jStore


def test_warmup_uses_gateway_labels_and_propagates_graph_failure():
    store = create_autospec(Neo4jStore, instance=True)
    store.check.side_effect = RuntimeError("graph unavailable")

    with pytest.raises(RuntimeError, match="graph unavailable"):
        Neo4jStore.warm_up_object_read(store)

    store.version.assert_called_once()
    subject, resource = store.version.call_args.args
    assert subject.startswith("user:")
    assert resource.startswith("object:")
    store.check.assert_called_once_with(subject, "read", resource)
