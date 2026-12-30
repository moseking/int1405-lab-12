"""Place verified chunks and restore replicas after a DataNode is marked unavailable."""

from dataclasses import replace
from pathlib import Path
import re
from threading import RLock

from app.common.config import MAX_FILE, NODES
from app.common.errors import DFSError
from app.common.logger import log
from app.common.models import Chunk
from app.hdfs.chunk_manager import checksum, slices
from app.hdfs.datanode import DataNode
from app.hdfs.metadata_manager import Manifest

NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,79}\Z", re.ASCII)


class ReplicationManager:
    def __init__(self, root: Path, chunk_size, factor, first_chunk=1):
        if type(factor) is not int or not 1 <= factor <= len(NODES):
            raise ValueError("Replication factor must be between 1 and 3")
        if type(chunk_size) is not int or not 1 <= chunk_size <= MAX_FILE:
            raise ValueError("Invalid chunk size")
        if type(first_chunk) is not int or first_chunk < 1:
            raise ValueError("First chunk ID must be positive")
        root.mkdir(parents=True, exist_ok=True)
        self.nodes = {name: DataNode(root, name) for name in NODES}
        self.chunk_size = chunk_size
        self.factor = factor
        self.lock = RLock()
        self.manifest = Manifest(root / "metadata.json", self.nodes, factor, chunk_size, first_chunk)

    @staticmethod
    def validate_name(name):
        if not isinstance(name, str) or not NAME.fullmatch(name):
            raise DFSError("invalid_name", "Expected a logical HDFS name without path separators")

    def _get(self, name):
        self.validate_name(name)
        try:
            return self.manifest.files[name]
        except KeyError as exc:
            raise DFSError("not_found", "HDFS file does not exist") from exc

    def stat(self, name):
        with self.lock:
            chunks = self._get(name)
            return {"name": name, "size": sum(chunk.size for chunk in chunks), "replication_factor": self.factor,
                    "online": sorted(self.manifest.online), "chunks": [c.record() for c in chunks]}

    def upload(self, name, data):
        self.validate_name(name)
        blocks = slices(data, self.chunk_size)
        with self.lock:
            state = self.manifest
            if name in state.files:
                raise DFSError("already_exists", "HDFS file already exists")
            online = sorted(state.online)
            if len(online) < self.factor:
                raise DFSError("insufficient_nodes", "Too few DataNodes for the requested replica count")
            chunks, created = [], []
            try:
                for index, payload in enumerate(blocks):
                    locations = tuple(online[(index + j) % len(online)] for j in range(self.factor))
                    chunk = Chunk(state.next_id + index, len(payload), checksum(payload), locations)
                    for location in locations:
                        node = self.nodes[location]
                        node.put(chunk, payload)
                        created.append(node.path(chunk.chunk_id))
                    chunks.append(chunk)
                state.save(state.online, {**state.files, name: tuple(chunks)}, state.next_id + len(chunks))
            except (OSError, DFSError):
                for path in created:
                    try:
                        path.unlink(missing_ok=True)
                    except OSError:
                        log("HDFS_MASTER", "staged_cleanup_failed", replica=path.name)
                raise
            log("CHUNK_MANAGER", "file_sliced", file=name, size=len(data), chunks=len(chunks),
                chunk_size=self.chunk_size)
            for chunk in chunks:
                log("HDFS_MASTER", "chunk_stored", chunk=chunk.chunk_id, size=chunk.size,
                    nodes=list(chunk.nodes), checksum_verified=True)
            return self.stat(name)

    def _verified(self, chunk):
        candidates = []
        for location in chunk.nodes:
            if location in self.manifest.online:
                try:
                    candidates.append((location, self.nodes[location].fetch(chunk)))
                except (OSError, DFSError):
                    log("HDFS_MASTER", "replica_invalid", chunk=chunk.chunk_id, node=location)
        return candidates

    def read(self, name):
        with self.lock:
            data = bytearray()
            for chunk in self._get(name):
                verified = self._verified(chunk)
                if not verified:
                    raise DFSError("no_valid_replica", f"No verified replica for chunk {chunk.chunk_id}")
                data.extend(verified[0][1])
            return bytes(data)

    def fail(self, node):
        with self.lock:
            if not isinstance(node, str) or node not in self.nodes:
                raise DFSError("unknown_node", "Unknown DataNode")
            state = self.manifest
            if node in state.online:
                affected = [c.chunk_id for chunks in state.files.values() for c in chunks if node in c.nodes]
                # Persist availability and replica membership together, even if repair is interrupted.
                online = state.online - {node}
                files = {
                    name: tuple(replace(c, nodes=tuple(n for n in c.nodes if n in online))
                                for c in chunks)
                    for name, chunks in state.files.items()
                }
                state.save(online, files, state.next_id)
                log("HDFS_MASTER", "datanode_failed", node=node, affected=affected)
            result = self.recover()
            return {"failed": node, **result}

    def recover(self):
        with self.lock:
            state = self.manifest
            stored, copies, missing, under = {}, [], [], []
            for name, chunks in state.files.items():
                repaired = []
                for chunk in chunks:
                    sources = self._verified(chunk)
                    locations = {location for location, _ in sources}
                    if len(locations) < self.factor:
                        missing.append({"chunk_id": chunk.chunk_id, "replicas": len(locations)})
                        log("HDFS_MASTER", "under_replicated", chunk=chunk.chunk_id, replicas=len(locations),
                            target=self.factor)
                    for target in sorted(state.online - locations):
                        if not sources or len(locations) >= self.factor:
                            break
                        origin, payload = sources[0]
                        try:
                            self.nodes[target].put(chunk, payload)
                        except (OSError, DFSError):
                            log("HDFS_MASTER", "copy_failed", chunk=chunk.chunk_id, target=target)
                            continue
                        locations.add(target)
                        copies.append({"chunk_id": chunk.chunk_id, "source": origin, "target": target,
                                       "checksum_verified": True})
                    if len(locations) < self.factor:
                        under.append(chunk.chunk_id)
                    repaired.append(replace(chunk, nodes=tuple(sorted(locations))))
                stored[name] = tuple(repaired)
            state.save(state.online, stored, state.next_id)
            for entry in copies:
                log("HDFS_MASTER", "replica_copied", **entry)
            log("HDFS_MASTER", "replication_status", factor=self.factor, restored=not under,
                under_replicated=under)
            return {"online": sorted(state.online), "missing_before": missing, "copied": copies,
                    "restored": not under, "under_replicated": under}

