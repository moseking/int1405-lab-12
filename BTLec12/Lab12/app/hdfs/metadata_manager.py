"""Atomically persist HDFS file-to-chunk metadata and node availability."""

import json

from app.common.models import Chunk
from app.hdfs.datanode import write_atomic


class Manifest:
    def __init__(self, path, nodes, factor, chunk_size, first_chunk):
        self.path = path
        self.config = {"factor": factor, "chunk_size": chunk_size, "version": 1}
        self.nodes = frozenset(nodes)
        if path.exists():
            data = json.loads(path.read_text(encoding="utf-8"))
            if data["config"] != self.config:
                raise ValueError("Storage already uses a different factor or chunk size")
            online = set(data["online"])
            if not online <= self.nodes:
                raise ValueError("Manifest contains unknown DataNodes")
            files = {name: tuple(Chunk(c["chunk_id"], c["size"], c["checksum"], tuple(c["nodes"]))
                                 for c in chunks)
                     for name, chunks in data["files"].items()}
            self.online, self.files, self.next_id = online, files, data["next_id"]
        else:
            self.save(set(nodes), {}, first_chunk)

    def save(self, online, files, next_id):
        document = {"config": self.config, "online": sorted(online), "next_id": next_id,
                    "files": {name: [chunk.record() for chunk in chunks] for name, chunks in files.items()}}
        write_atomic(self.path, (json.dumps(document, sort_keys=True, indent=2) + "\n").encode("utf-8"))
        self.online, self.files, self.next_id = online, files, next_id

