"""Content-addressed storage primitives and PostgreSQL backend."""
from __future__ import annotations
import hashlib
import json
from pathlib import Path
from typing import Callable


CHUNK_SIZE = 256 * 1024


def calculate_cid(data: bytes) -> str:
    """Simplified CID: lowercase SHA-256 hexadecimal digest."""
    return hashlib.sha256(data).hexdigest()


def split_into_chunks(data: bytes, chunk_size: int = CHUNK_SIZE) -> list[bytes]:
    if chunk_size <= 0:
        raise ValueError("chunk_size must be positive")
    return [data[i:i + chunk_size] for i in range(0, len(data), chunk_size)]


def canonical_json(value: dict) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode("utf-8")


class PostgresStorage:
    """PostgreSQL-backed store. node_id isolates the contents of each replica."""
    def __init__(self, dsn: str, node_id: str):
        self.dsn = dsn
        self.node_id = node_id
        self.initialize()

    def connect(self):
        import psycopg
        from psycopg.rows import dict_row
        return psycopg.connect(self.dsn, row_factory=dict_row, connect_timeout=5)

    def initialize(self) -> None:
        with self.connect() as conn:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS blocks (
                    node_id TEXT NOT NULL,
                    cid CHAR(64) NOT NULL,
                    data BYTEA NOT NULL,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    PRIMARY KEY (node_id, cid)
                )
            """)
            conn.execute("""
                CREATE TABLE IF NOT EXISTS manifests (
                    node_id TEXT NOT NULL,
                    cid CHAR(64) NOT NULL,
                    data JSONB NOT NULL,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    PRIMARY KEY (node_id, cid)
                )
            """)

    def put_block(self, data: bytes) -> str:
        cid = calculate_cid(data)
        with self.connect() as conn:
            conn.execute(
                "INSERT INTO blocks(node_id,cid,data) VALUES (%s,%s,%s) ON CONFLICT DO NOTHING",
                (self.node_id, cid, data),
            )
        return cid

    def get_block(self, cid: str) -> bytes | None:
        with self.connect() as conn:
            row = conn.execute(
                "SELECT data FROM blocks WHERE node_id=%s AND cid=%s",
                (self.node_id, cid),
            ).fetchone()
        return bytes(row["data"]) if row else None

    def put_manifest(self, manifest: dict) -> str:
        raw = canonical_json(manifest)
        cid = calculate_cid(raw)
        with self.connect() as conn:
            conn.execute(
                "INSERT INTO manifests(node_id,cid,data) VALUES (%s,%s,%s) ON CONFLICT DO NOTHING",
                (self.node_id, cid, json.dumps(manifest)),
            )
        return cid

    def get_manifest(self, cid: str) -> dict | None:
        with self.connect() as conn:
            row = conn.execute(
                "SELECT data FROM manifests WHERE node_id=%s AND cid=%s",
                (self.node_id, cid),
            ).fetchone()
        if not row:
            return None
        value = row["data"]
        return value if isinstance(value, dict) else json.loads(value)

    def list_manifests(self) -> list[tuple[str, dict]]:
        """Return all manifests stored by this node for backfilling a new peer."""
        with self.connect() as conn:
            rows = conn.execute(
                "SELECT cid, data FROM manifests WHERE node_id=%s ORDER BY created_at",
                (self.node_id,),
            ).fetchall()
        result = []
        for row in rows:
            value = row["data"]
            manifest = value if isinstance(value, dict) else json.loads(value)
            result.append((row["cid"].strip(), manifest))
        return result

    def import_replica(self, manifest: dict, blocks: dict[str, bytes]) -> str:
        for expected_cid, data in blocks.items():
            if calculate_cid(data) != expected_cid:
                raise ValueError(f"Block hash mismatch: {expected_cid}")
            self.put_block(data)
        cid = self.put_manifest(manifest)
        if cid != manifest.get("cid", cid):
            raise ValueError("Manifest CID mismatch")
        return cid

class FileStorage:
    def __init__(self, root: str | Path):
        self.root = Path(root)
        self.blocks_dir = self.root / "blocks"
        self.manifests_dir = self.root / "manifests"
        self.blocks_dir.mkdir(parents=True, exist_ok=True)
        self.manifests_dir.mkdir(parents=True, exist_ok=True)

    def put_block(self, data: bytes) -> str:
        cid = calculate_cid(data)
        path = self.blocks_dir / cid
        if not path.exists(): path.write_bytes(data)
        return cid

    def get_block(self, cid: str) -> bytes | None:
        path = self.blocks_dir / cid
        return path.read_bytes() if path.is_file() else None

    def put_manifest(self, manifest: dict) -> str:
        raw = canonical_json(manifest); cid = calculate_cid(raw)
        path = self.manifests_dir / cid
        if not path.exists(): path.write_bytes(raw)
        return cid

    def get_manifest(self, cid: str) -> dict | None:
        path = self.manifests_dir / cid
        return json.loads(path.read_text("utf-8")) if path.is_file() else None


def assemble_file(manifest: dict, get_block: Callable[[str], bytes | None]) -> bytes:
    chunks = []
    for cid in manifest["chunks"]:
        block = get_block(cid)
        if block is None: raise FileNotFoundError(f"Missing block: {cid}")
        if calculate_cid(block) != cid: raise ValueError(f"Corrupted block: {cid}")
        chunks.append(block)
    result = b"".join(chunks)
    if len(result) != manifest["size"]: raise ValueError("Assembled file size does not match manifest")
    return result
