"""TCP client, including Close-to-Open and TTL attribute revalidation."""

import socket

from app.client.cache_manager import Cache
from app.common.errors import DFSError
from app.common.logger import log
from app.common.protocol import pack_bytes, read_frame, send_frame


class RpcClient:
    def __init__(self, host, port, name):
        self.name = name
        self.conn = socket.create_connection((host, port), timeout=5)
        self.conn.settimeout(10)
        self.sequence = 0
        try:
            self.call("HELLO", name=name)
        except BaseException:
            self.conn.close()
            raise

    def call(self, op, **args):
        self.sequence += 1
        summary = {key: value for key, value in args.items() if key != "content"}
        log(self.name, "rpc_request", op=op, id=self.sequence, **summary)
        try:
            send_frame(self.conn, {"id": self.sequence, "op": op, "args": args})
            response = read_frame(self.conn)
        except (OSError, DFSError, UnicodeError) as exc:
            self.conn.close()
            raise DFSError("connection_error", "TCP request failed") from exc
        if response is None or response.get("id") != self.sequence or type(response.get("ok")) is not bool:
            self.conn.close()
            raise DFSError("invalid_response", "Missing or mismatched TCP response")
        if not response["ok"]:
            err = response["error"]
            log(self.name, "rpc_response", op=op, id=self.sequence, ok=False, code=err["code"])
            raise DFSError(err["code"], err["message"])
        result = response["result"]
        fields = {key: result[key] for key in ("handle", "mtime", "size") if key in result}
        log(self.name, "rpc_response", op=op, id=self.sequence, ok=True, **fields)
        return result

    def close(self):
        self.conn.close()


class NfsClient:
    def __init__(self, rpc, ttl, clock=None):
        self.rpc = rpc
        self.cache = Cache(ttl) if clock is None else Cache(ttl, clock)
        self.opened = set()

    def lookup(self, path):
        return self.rpc.call("LOOKUP", path=path)

    def open(self, handle):
        metadata = self.rpc.call("OPEN", handle=handle)
        old = self.cache.entries.get(handle)
        entry = self.cache.store(metadata)
        self.opened.add(handle)
        fields = {"handle": handle, "mtime": entry.mtime}
        if old and old.mtime != entry.mtime:
            log(self.rpc.name, "open_revalidated", old_mtime=old.mtime, **fields)
        log(self.rpc.name, "cached_locally", **fields)
        return metadata

    def _check_open(self, handle):
        if not isinstance(handle, str) or handle not in self.opened:
            raise DFSError("not_open", "OPEN the file in this client first")

    def read(self, handle):
        self._check_open(handle)
        old = self.cache.entries.get(handle)
        if self.cache.fresh(handle):
            log(self.rpc.name, "cache_hit", handle=handle, mtime=old.mtime)
            return old, "cache_hit"
        if old is not None:
            log(self.rpc.name, "ttl_expired", handle=handle, cached_mtime=old.mtime)
            attrs = self.rpc.call("GETATTR", handle=handle)
            if self.cache.refresh_if_unchanged(handle, attrs["mtime"]):
                log(self.rpc.name, "cache_validated", handle=handle, mtime=old.mtime)
                return self.cache.entries[handle], "validated"
            log(self.rpc.name, "cache_invalidated", handle=handle,
                old_mtime=old.mtime, server_mtime=attrs["mtime"])
        entry = self.cache.store(self.rpc.call("READ", handle=handle))
        log(self.rpc.name, "fetched_latest", handle=handle, mtime=entry.mtime, size=len(entry.content))
        return entry, "fetched"

    def write(self, handle, content):
        self._check_open(handle)
        attrs = self.rpc.call("WRITE", handle=handle, content=pack_bytes(content))
        self.cache.store({**attrs, "content": pack_bytes(content)})
        return attrs

    def close(self, handle):
        self._check_open(handle)
        result = self.rpc.call("CLOSE", handle=handle)
        self.opened.remove(handle)
        return result

