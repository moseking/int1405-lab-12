from dataclasses import dataclass

from app.common.protocol import pack_bytes


@dataclass(frozen=True)
class VfsFile:
    handle: str
    path: str
    mtime: int
    content: bytes

    def attributes(self):
        return {"handle": self.handle, "path": self.path, "size": len(self.content),
                "mtime": self.mtime, "exists": True}

    def snapshot(self):
        return {**self.attributes(), "content": pack_bytes(self.content)}


@dataclass(frozen=True)
class Chunk:
    chunk_id: int
    size: int
    checksum: str
    nodes: tuple[str, ...]

    def record(self):
        return {"chunk_id": self.chunk_id, "size": self.size, "checksum": self.checksum,
                "nodes": list(self.nodes)}

