"""PostgreSQL integration test. Requires the Compose PostgreSQL service."""
import os
import uuid
import pytest
from ipfs_node.storage import PostgresStorage


@pytest.mark.integration
def test_postgres_persists_and_isolates_nodes():
    dsn = os.getenv("TEST_DATABASE_URL", "postgresql://ipfs:ipfs@localhost:5432/ipfs")
    suffix = uuid.uuid4().hex
    node_a = PostgresStorage(dsn, f"test-a-{suffix}")
    node_b = PostgresStorage(dsn, f"test-b-{suffix}")
    payload = b"postgres persistence test"
    cid = node_a.put_block(payload)
    manifest = {"name": "test.bin", "size": len(payload), "chunk_size": 1024, "chunks": [cid]}
    manifest_cid = node_a.put_manifest(manifest)

    assert node_a.get_block(cid) == payload
    assert node_a.get_manifest(manifest_cid) == manifest
    # A different replica has its own namespace until replication imports the data.
    assert node_b.get_block(cid) is None
    assert node_b.get_manifest(manifest_cid) is None
