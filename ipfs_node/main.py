from __future__ import annotations
import asyncio
import base64
import os
from contextlib import asynccontextmanager, suppress
from typing import Any

import httpx
from fastapi import FastAPI, File, HTTPException, UploadFile
from fastapi.responses import Response
from pydantic import BaseModel

from .storage import PostgresStorage, CHUNK_SIZE, split_into_chunks, calculate_cid, canonical_json

NODE_ID = os.getenv("NODE_ID", "node-1")
NODE_URL = os.getenv("NODE_URL", "http://ipfs-node-1:8000").rstrip("/")
REGISTRY_URL = os.getenv("REGISTRY_URL", "http://registry:8010").rstrip("/")
DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://ipfs:ipfs@postgres:5432/ipfs")
PEER_REFRESH_SECONDS = float(os.getenv("PEER_REFRESH_SECONDS", "5"))
storage = PostgresStorage(DATABASE_URL, NODE_ID)
peers: dict[str, str] = {}


class ReplicaPayload(BaseModel):
    cid: str
    manifest: dict[str, Any]
    blocks: dict[str, str]


async def refresh_peers_once() -> None:
    async with httpx.AsyncClient(timeout=5) as client:
        await client.post(f"{REGISTRY_URL}/register", json={"node_id": NODE_ID, "url": NODE_URL})
        response = await client.get(f"{REGISTRY_URL}/peers", params={"exclude": NODE_ID})
        response.raise_for_status()
        discovered = {p["node_id"]: p["url"].rstrip("/") for p in response.json()["peers"]}
        new_peers = {peer_id: url for peer_id, url in discovered.items() if peer_id not in peers}
        peers.clear()
        peers.update(discovered)
        # Backfill existing content when a previously unknown replica joins.
        for peer_id, peer_url in new_peers.items():
            await sync_existing_data(peer_id, peer_url)


async def sync_existing_data(peer_id: str, peer_url: str) -> None:
    """Copy this node's existing manifests and blocks to a newly discovered peer."""
    async with httpx.AsyncClient(timeout=30) as client:
        for cid, manifest in storage.list_manifests():
            encoded_blocks = {}
            for block_cid in manifest.get("chunks", []):
                block = storage.get_block(block_cid)
                if block is not None:
                    encoded_blocks[block_cid] = base64.b64encode(block).decode("ascii")
            try:
                await client.post(
                    f"{peer_url}/internal/replicate",
                    json={"cid": cid, "manifest": manifest, "blocks": encoded_blocks},
                )
            except httpx.HTTPError:
                # The normal heartbeat will retry discovery; future uploads also retry replication.
                return


async def peer_discovery_loop() -> None:
    while True:
        try:
            await refresh_peers_once()
        except (httpx.HTTPError, KeyError, ValueError):
            # Registry may still be starting; retry on the next heartbeat.
            pass
        await asyncio.sleep(PEER_REFRESH_SECONDS)


@asynccontextmanager
async def lifespan(app: FastAPI):
    task = asyncio.create_task(peer_discovery_loop())
    yield
    task.cancel()
    with suppress(asyncio.CancelledError):
        await task


app = FastAPI(
    title="Mini IPFS Node", version="2.0.0",
    description="Content-addressed storage with PostgreSQL and automatic peer discovery",
    lifespan=lifespan,
)


async def fetch_block_from_peers(cid: str) -> bytes | None:
    async with httpx.AsyncClient(timeout=10) as client:
        for peer_url in list(peers.values()):
            try:
                response = await client.get(f"{peer_url}/blocks/{cid}")
                if response.status_code == 200 and calculate_cid(response.content) == cid:
                    storage.put_block(response.content)
                    return response.content
            except httpx.HTTPError:
                continue
    return None


async def replicate_to_peers(cid: str, manifest: dict, chunk_cids: list[str]) -> dict:
    blocks = {}
    for block_cid in chunk_cids:
        block = storage.get_block(block_cid)
        if block is not None:
            blocks[block_cid] = base64.b64encode(block).decode("ascii")
    results = {}
    async with httpx.AsyncClient(timeout=30) as client:
        for peer_id, peer_url in list(peers.items()):
            try:
                response = await client.post(
                    f"{peer_url}/internal/replicate",
                    json={"cid": cid, "manifest": manifest, "blocks": blocks},
                )
                response.raise_for_status()
                results[peer_id] = "replicated"
            except httpx.HTTPError:
                results[peer_id] = "unavailable"
    return results


@app.get("/health")
async def health():
    return {"status": "ok", "node_id": NODE_ID, "peers": peers}


@app.get("/peers")
async def list_peers():
    return {"node_id": NODE_ID, "peers": peers}


@app.put("/files")
async def upload_file(file: UploadFile = File(...)):
    data = await file.read()
    chunks = split_into_chunks(data, CHUNK_SIZE)
    chunk_cids = [storage.put_block(chunk) for chunk in chunks]
    manifest = {
        "name": file.filename or "file", "size": len(data),
        "chunk_size": CHUNK_SIZE, "chunks": chunk_cids,
    }
    cid = storage.put_manifest(manifest)
    replication = await replicate_to_peers(cid, manifest, chunk_cids)
    return {"cid": cid, "filename": file.filename, "size": len(data),
            "chunks": len(chunks), "replication": replication}


@app.post("/internal/replicate")
async def receive_replica(payload: ReplicaPayload):
    expected = calculate_cid(canonical_json(payload.manifest))
    if payload.cid != expected:
        raise HTTPException(status_code=400, detail="Invalid manifest CID")
    try:
        decoded = {block_cid: base64.b64decode(value, validate=True)
                   for block_cid, value in payload.blocks.items()}
        for block_cid in payload.manifest["chunks"]:
            if block_cid not in decoded and storage.get_block(block_cid) is None:
                raise ValueError(f"Missing replicated block {block_cid}")
        for block_cid, block in decoded.items():
            if calculate_cid(block) != block_cid:
                raise ValueError(f"Invalid block {block_cid}")
            storage.put_block(block)
        if storage.put_manifest(payload.manifest) != expected:
            raise ValueError("Manifest CID mismatch")
    except (ValueError, KeyError) as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return {"status": "replicated", "cid": expected, "node_id": NODE_ID}


@app.get("/manifests/{cid}")
async def get_manifest(cid: str):
    manifest = storage.get_manifest(cid)
    if manifest is None:
        raise HTTPException(status_code=404, detail="Manifest not found")
    return manifest


@app.get("/blocks/{cid}")
async def get_block(cid: str):
    block = storage.get_block(cid)
    if block is None:
        block = await fetch_block_from_peers(cid)
    if block is None:
        raise HTTPException(status_code=404, detail="Block not found")
    return Response(content=block, media_type="application/octet-stream")


@app.get("/files/{cid}")
async def download_file(cid: str):
    manifest = storage.get_manifest(cid)
    if manifest is None:
        raise HTTPException(status_code=404, detail="Manifest not found")
    chunks = []
    for block_cid in manifest["chunks"]:
        block = storage.get_block(block_cid)
        if block is None:
            block = await fetch_block_from_peers(block_cid)
        if block is None:
            raise HTTPException(status_code=502, detail=f"Block unavailable: {block_cid}")
        if calculate_cid(block) != block_cid:
            raise HTTPException(status_code=500, detail=f"Corrupted block: {block_cid}")
        chunks.append(block)
    data = b"".join(chunks)
    if len(data) != manifest["size"]:
        raise HTTPException(status_code=500, detail="File size mismatch")
    return Response(content=data, media_type="application/octet-stream", headers={
        "Content-Disposition": f'attachment; filename="{manifest.get("name", "download")}"'
    })
