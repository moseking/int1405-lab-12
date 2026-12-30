"""In-memory namespace, stable file handles and atomic file snapshots."""

from dataclasses import replace
from pathlib import PurePosixPath
from threading import RLock
import time
from uuid import uuid4

from app.common.config import MAX_FILE
from app.common.errors import DFSError
from app.common.models import VfsFile


def virtual_path(value):
    if not isinstance(value, str) or len(value) > 240 or any(ord(c) < 32 for c in value):
        raise DFSError("invalid_path", "Expected a canonical absolute virtual file path")
    path = PurePosixPath(value)
    if not path.is_absolute() or path.anchor != "/" or path == PurePosixPath("/") or str(path) != value or ".." in path.parts:
        raise DFSError("invalid_path", "Expected a canonical absolute virtual file path")
    return value


class FileMetadata:
    def __init__(self, clock=time.time_ns):
        self.clock = clock
        self.lock = RLock()
        self.by_path = {}
        self.by_handle = {}

    def seed(self, path, content, mtime=None):
        path = virtual_path(path)
        with self.lock:
            if path in self.by_path:
                raise DFSError("already_exists", "Virtual path already exists")
            handle = uuid4().hex
            while handle in self.by_handle:
                handle = uuid4().hex
            file = VfsFile(handle, path, self.clock() if mtime is None else mtime, content)
            self.by_handle[handle] = file
            self.by_path[path] = handle
            return file

    def lookup(self, path):
        path = virtual_path(path)
        with self.lock:
            handle = self.by_path.get(path)
            if handle is None:
                raise DFSError("not_found", "Virtual file does not exist")
            return self.by_handle[handle]

    def _get(self, handle):
        if not isinstance(handle, str) or handle not in self.by_handle:
            raise DFSError("invalid_handle", "File handle does not exist")
        return self.by_handle[handle]

    def get(self, handle):
        with self.lock:
            return self._get(handle)

    def write(self, handle, content):
        if not isinstance(content, bytes) or len(content) > MAX_FILE:
            raise DFSError("invalid_content", "Expected bounded binary file content")
        with self.lock:
            old = self._get(handle)
            updated = replace(old, content=content, mtime=max(old.mtime + 1, self.clock()))
            self.by_handle[handle] = updated
            return updated

