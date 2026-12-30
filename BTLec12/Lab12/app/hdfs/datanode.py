"""Physical chunk replicas in one simulated DataNode directory."""

from pathlib import Path
import os
import tempfile

from app.common.errors import DFSError
from app.hdfs.chunk_manager import checksum


def write_atomic(path, data, verify=None):
    descriptor, filename = tempfile.mkstemp(dir=path.parent, prefix=".pending-")
    temporary = Path(filename)
    try:
        with os.fdopen(descriptor, "wb") as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        if verify is not None:
            verify(temporary.read_bytes())
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)


class DataNode:
    def __init__(self, root, name):
        self.name = name
        self.root = root / name.lower()
        self.root.mkdir(parents=True, exist_ok=True)

    def path(self, chunk_id):
        if type(chunk_id) is not int or chunk_id < 1:
            raise ValueError("invalid chunk id")
        return self.root / f"chunk_{chunk_id:06d}.bin"

    @staticmethod
    def verify(data, chunk):
        if len(data) != chunk.size or checksum(data) != chunk.checksum:
            raise DFSError("checksum_mismatch", "Replica differs from its recorded checksum or size")
        return data

    def fetch(self, chunk):
        return self.verify(self.path(chunk.chunk_id).read_bytes(), chunk)

    def put(self, chunk, data):
        self.verify(data, chunk)
        write_atomic(self.path(chunk.chunk_id), data, lambda written: self.verify(written, chunk))

