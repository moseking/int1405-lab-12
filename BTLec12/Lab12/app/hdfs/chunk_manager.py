"""Bounded binary chunk slicing and checksums."""

from hashlib import sha256

from app.common.config import MAX_CHUNKS, MAX_FILE
from app.common.errors import DFSError


def checksum(data):
    return sha256(data).hexdigest()


def slices(data, chunk_size):
    if type(chunk_size) is not int or not 1 <= chunk_size <= MAX_FILE:
        raise ValueError("Invalid chunk size")
    if not isinstance(data, bytes) or len(data) > MAX_FILE:
        raise DFSError("file_too_large", "Expected a bounded binary file")
    count = (len(data) + chunk_size - 1) // chunk_size
    if count > MAX_CHUNKS:
        raise DFSError("too_many_chunks", "Choose a larger chunk size")
    return [data[offset:offset + chunk_size] for offset in range(0, len(data), chunk_size)]

