"""Monotonic TTL and validation for one client's private cache."""

from dataclasses import dataclass, replace
import math
import time

from app.common.protocol import unpack_bytes


@dataclass(frozen=True)
class Entry:
    handle: str
    content: bytes
    mtime: int
    last_validation: float
    ttl: float

    def fresh(self, now):
        return now - self.last_validation < self.ttl


class Cache:
    def __init__(self, ttl, clock=time.monotonic):
        if not math.isfinite(ttl) or ttl < 0:
            raise ValueError("TTL must be finite and nonnegative")
        self.ttl = ttl
        self.clock = clock
        self.entries = {}

    def store(self, snapshot):
        handle = snapshot["handle"]
        entry = Entry(handle, unpack_bytes(snapshot["content"]), snapshot["mtime"], self.clock(), self.ttl)
        self.entries[handle] = entry
        return entry

    def fresh(self, handle):
        entry = self.entries.get(handle)
        return entry is not None and entry.fresh(self.clock())

    def refresh_if_unchanged(self, handle, mtime):
        entry = self.entries[handle]
        if entry.mtime != mtime:
            self.invalidate(handle)
            return False
        self.entries[handle] = replace(entry, last_validation=self.clock())
        return True

    def invalidate(self, handle):
        self.entries.pop(handle, None)

