"""Integration: start a late replica, replicate to it, then survive node-1 loss."""
import os
import subprocess
import time
import uuid
import httpx
import pytest

BASE_1 = os.getenv("IPFS_NODE_1", "http://localhost:8000")
BASE_2 = os.getenv("IPFS_NODE_2", "http://localhost:8002")
BASE_3 = os.getenv("IPFS_NODE_3", "http://localhost:8003")
REGISTRY = os.getenv("IPFS_REGISTRY", "http://localhost:8010")


def wait_for(url, predicate=None, timeout=60):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            response = httpx.get(url, timeout=2)
            if response.status_code == 200 and (predicate is None or predicate(response.json())):
                return response
            last = response
        except httpx.HTTPError as exc:
            last = exc
        time.sleep(1)
    raise AssertionError(f"Timed out waiting for {url}; last result: {last}")


@pytest.mark.integration
def test_dynamic_replica_discovery_and_failover():
    try:
        wait_for(f"{BASE_1}/health", timeout=5)
        wait_for(f"{BASE_2}/health", timeout=5)
        wait_for(f"{REGISTRY}/health", timeout=5)
    except Exception:
        pytest.skip("Start the default Docker Compose stack before integration tests")

    started = subprocess.run(
        ["docker", "compose", "--profile", "extra-replica", "up", "-d", "ipfs-node-3"],
        capture_output=True, text=True,
    )
    assert started.returncode == 0, started.stderr
    wait_for(f"{BASE_3}/health", timeout=90)
    wait_for(f"{BASE_1}/peers", lambda x: "node-3" in x["peers"], timeout=60)
    wait_for(f"{BASE_3}/peers", lambda x: "node-1" in x["peers"] and "node-2" in x["peers"], timeout=60)

    original = ("dynamic-replica-test-" + str(uuid.uuid4())).encode()
    uploaded = httpx.put(f"{BASE_1}/files", files={"file": ("replication.txt", original)}, timeout=30)
    uploaded.raise_for_status()
    cid = uploaded.json()["cid"]

    wait_for(f"{BASE_2}/manifests/{cid}", timeout=30)
    wait_for(f"{BASE_3}/manifests/{cid}", timeout=30)

    stopped = subprocess.run(["docker", "compose", "stop", "ipfs-node-1"], capture_output=True, text=True)
    assert stopped.returncode == 0, stopped.stderr
    try:
        downloaded = httpx.get(f"{BASE_2}/files/{cid}", timeout=20)
        downloaded.raise_for_status()
        assert downloaded.content == original
        downloaded_3 = httpx.get(f"{BASE_3}/files/{cid}", timeout=20)
        downloaded_3.raise_for_status()
        assert downloaded_3.content == original
    finally:
        subprocess.run(["docker", "compose", "start", "ipfs-node-1"], capture_output=True, text=True)
