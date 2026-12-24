from ipfs_node.storage import calculate_cid, split_into_chunks, assemble_file, FileStorage
import pytest


def test_split_into_chunks():
    assert split_into_chunks(b"abcdefgh", 3) == [b"abc", b"def", b"gh"]
    assert split_into_chunks(b"", 3) == []
    with pytest.raises(ValueError):
        split_into_chunks(b"x", 0)


def test_calculate_cid_is_sha256():
    assert calculate_cid(b"hello") == "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824"
    assert calculate_cid(b"hello") != calculate_cid(b"Hello")


def test_assemble_file_from_manifest():
    first, second = b"hello ", b"world"
    blocks = {calculate_cid(first): first, calculate_cid(second): second}
    manifest = {"chunks": list(blocks), "size": 11}
    assert assemble_file(manifest, blocks.get) == b"hello world"


def test_storage_persists_blocks_and_manifests(tmp_path):
    storage = FileStorage(tmp_path)
    block_cid = storage.put_block(b"payload")
    manifest = {"chunks": [block_cid], "size": 7}
    cid = storage.put_manifest(manifest)
    reopened = FileStorage(tmp_path)
    assert reopened.get_block(block_cid) == b"payload"
    assert reopened.get_manifest(cid) == manifest
