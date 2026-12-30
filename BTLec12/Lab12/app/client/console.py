"""Interactive commands and the line-oriented console used by the demo harness."""

import json
import os
from pathlib import Path
import shlex
import sys

from app.client.nfs_client import NfsClient, RpcClient
from app.common.config import MAX_FILE
from app.common.errors import DFSError
from app.common.logger import log
from app.common.protocol import pack_bytes, unpack_bytes


def file_bytes(path):
    with Path(path).open("rb") as source:
        data = source.read(MAX_FILE + 1)
    if len(data) > MAX_FILE:
        raise DFSError("file_too_large", "Input file exceeds the simulator limit")
    return data


def execute(nfs, cmd):
    op = cmd["op"]
    if op == "lookup":
        return nfs.lookup(cmd["path"])
    if op == "open":
        return nfs.open(cmd["handle"])
    if op == "read":
        entry, source = nfs.read(cmd["handle"])
        return {"mtime": entry.mtime, "content": pack_bytes(entry.content), "source": source}
    if op == "write":
        data = unpack_bytes(cmd["content"]) if "content" in cmd else cmd["text"].encode("utf-8")
        return nfs.write(cmd["handle"], data)
    if op == "close":
        return nfs.close(cmd["handle"])
    if op == "getattr":
        return nfs.rpc.call("GETATTR", handle=cmd["handle"])
    if op == "hput":
        return nfs.rpc.call("HDFS_PUT", name=cmd["name"], content=pack_bytes(file_bytes(cmd["path"])))
    if op == "hget":
        result = nfs.rpc.call("HDFS_GET", name=cmd["name"])
        if "path" in cmd:
            with Path(cmd["path"]).open("xb") as output:
                output.write(unpack_bytes(result["content"]))
            return {"size": result["size"], "path": cmd["path"]}
        return result
    if op == "hstat":
        return nfs.rpc.call("HDFS_STAT", name=cmd["name"])
    if op == "hfail":
        return nfs.rpc.call("HDFS_FAIL", node=cmd["node"])
    if op == "hrecover":
        return nfs.rpc.call("HDFS_RECOVER")
    raise DFSError("invalid_command", "Invalid command")


def parse_command(line):
    tokens = shlex.split(line, posix=False)
    tokens = [s[1:-1] if len(s) >= 2 and s[0] == s[-1] and s[0] in ("'", '"') else s for s in tokens]
    if not tokens:
        return None
    op, *args = tokens
    fields = {
        "lookup": ("path",), "open": ("handle",), "read": ("handle",), "getattr": ("handle",),
        "write": ("handle", "text"), "close": ("handle",), "hput": ("name", "path"),
        "hget": ("name", "path") if len(args) == 2 else ("name",),
        "hstat": ("name",), "hfail": ("node",), "hrecover": (), "quit": (),
    }
    if op not in fields or len(args) != len(fields[op]):
        raise DFSError("invalid_command",
                       "Use lookup/open/read/write/close/getattr, hput/hget/hstat/hfail/hrecover, or quit")
    return {"op": op, **dict(zip(fields[op], args))}


def run_client(host, port, name, ttl, json_mode=False):
    def respond(payload):
        print(json.dumps(payload, ensure_ascii=True, separators=(",", ":")), flush=True)

    rpc = RpcClient(host, port, name)
    try:
        nfs = NfsClient(rpc, ttl)
        log(name, "client_ready", pid=os.getpid(), host=host, port=port, ttl=ttl)
        respond({"ok": True, "event": "ready", "name": name, "pid": os.getpid()})
        for line in sys.stdin:
            try:
                cmd = json.loads(line) if json_mode else parse_command(line)
                if cmd is None:
                    continue
                if cmd["op"] == "quit":
                    return
                result = execute(nfs, cmd)
                if not json_mode and cmd["op"] == "read":
                    result["text"] = unpack_bytes(result["content"]).decode("utf-8", errors="replace")
                respond({"ok": True, "result": result})
            except DFSError as exc:
                respond({"ok": False, "error": {"code": exc.code, "message": str(exc)}})
                if exc.code == "connection_error":
                    return
            except (OSError, ValueError, KeyError, TypeError) as exc:
                respond({"ok": False, "error": {"code": "local_error", "message": str(exc)}})
    finally:
        rpc.close()

