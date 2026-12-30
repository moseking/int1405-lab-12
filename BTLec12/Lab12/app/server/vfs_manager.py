"""VFS operations for one TCP session."""

from app.common.errors import DFSError
from app.common.protocol import request_fields, unpack_bytes

OPS = frozenset({"LOOKUP", "OPEN", "READ", "WRITE", "CLOSE", "GETATTR"})


class VfsSession:
    def __init__(self, catalog):
        self.catalog = catalog
        self.opened = set()

    def call(self, op, args):
        if op == "LOOKUP":
            request_fields(args, "path")
            return self.catalog.lookup(args["path"]).attributes()

        request_fields(args, "handle", "content") if op == "WRITE" else request_fields(args, "handle")
        file = self.catalog.get(args["handle"])
        if op == "GETATTR":
            return file.attributes()
        if op == "OPEN":
            if file.handle in self.opened:
                raise DFSError("already_open", "File is already open in this session")
            self.opened.add(file.handle)
            return file.snapshot()
        if file.handle not in self.opened:
            raise DFSError("not_open", "OPEN the file in this session first")
        if op == "READ":
            return file.snapshot()
        if op == "WRITE":
            return self.catalog.write(file.handle, unpack_bytes(args["content"])).attributes()
        if op == "CLOSE":
            self.opened.remove(file.handle)
            return {**file.attributes(), "closed": True}
        raise DFSError("unknown_operation", "Unsupported VFS operation")

