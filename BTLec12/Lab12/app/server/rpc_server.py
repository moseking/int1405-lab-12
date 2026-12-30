"""Threaded TCP dispatch. File operations remain inside the server process."""

import re
import socketserver

from app.common.errors import DFSError
from app.common.logger import log
from app.common.protocol import IdleTimeout, pack_bytes, read_frame, request_fields, send_frame, unpack_bytes
from app.server.vfs_manager import OPS, VfsSession

CLIENT_NAME = re.compile(r"[A-Za-z][A-Za-z0-9_-]{0,31}\Z", re.ASCII)


class Dispatcher:
    def __init__(self, catalog, hdfs):
        self.catalog = catalog
        self.hdfs = hdfs

    def call(self, session, op, args):
        if op in OPS:
            return session.call(op, args)
        if op == "HDFS_PUT":
            request_fields(args, "name", "content")
            return self.hdfs.upload(args["name"], unpack_bytes(args["content"]))
        if op in ("HDFS_STAT", "HDFS_GET"):
            request_fields(args, "name")
            if op == "HDFS_STAT":
                return self.hdfs.stat(args["name"])
            data = self.hdfs.read(args["name"])
            return {"name": args["name"], "size": len(data), "content": pack_bytes(data)}
        if op == "HDFS_FAIL":
            request_fields(args, "node")
            return self.hdfs.fail(args["node"])
        if op == "HDFS_RECOVER":
            request_fields(args)
            return self.hdfs.recover()
        raise DFSError("unknown_operation", "Unsupported RPC operation")


def error_response(request_id, error):
    return {"id": request_id, "ok": False, "error": {"code": error.code, "message": str(error)}}


def envelope(frame):
    request_fields(frame, "id", "op", "args")
    if (type(frame["id"]) is not int or not 1 <= frame["id"] < 2**63
            or not isinstance(frame["op"], str) or len(frame["op"]) > 32 or not isinstance(frame["args"], dict)):
        raise DFSError("invalid_request", "Invalid RPC envelope")
    return frame["id"], frame["op"], frame["args"]


class RpcHandler(socketserver.BaseRequestHandler):
    def handle(self):
        self.request.settimeout(5)
        identity = None
        session = VfsSession(self.server.dispatcher.catalog)
        try:
            while True:
                try:
                    frame = read_frame(self.request)
                except IdleTimeout:
                    continue
                except (DFSError, UnicodeError) as exc:
                    error = exc if isinstance(exc, DFSError) else DFSError("invalid_json", "Frame is not UTF-8")
                    log("SERVER", "frame_rejected", client=identity, code=error.code)
                    send_frame(self.request, error_response(None, error))
                    break
                if frame is None:
                    break
                request_id, op = None, None
                try:
                    request_id, op, args = envelope(frame)
                    summary = {k: args[k] for k in ("path", "handle", "name", "node") if isinstance(args.get(k), str)}
                    log("SERVER", "rpc_request", client=identity, id=request_id, op=op, **summary)
                    if op == "HELLO":
                        request_fields(args, "name")
                        if identity is not None or not isinstance(args["name"], str) or not CLIENT_NAME.fullmatch(args["name"]):
                            raise DFSError("invalid_client", "Expected one valid HELLO per connection")
                        identity = args["name"]
                        log("SERVER", "client_connected", client=identity, peer_port=self.client_address[1])
                        result = {"name": identity}
                    else:
                        if identity is None:
                            raise DFSError("identify_first", "Send HELLO before accessing files")
                        result = self.server.dispatcher.call(session, op, args)
                    response = {"id": request_id, "ok": True, "result": result}
                except DFSError as exc:
                    response = error_response(request_id, exc)
                except OSError as exc:
                    log("SERVER", "storage_error", op=op, reason=exc.__class__.__name__)
                    response = error_response(request_id, DFSError("storage_error", "Storage operation failed"))
                send_frame(self.request, response)
                if response["ok"]:
                    fields = {key: result[key] for key in ("handle", "mtime", "size") if key in result}
                else:
                    fields = {"code": response["error"]["code"]}
                log("SERVER", "rpc_response", client=identity, id=request_id, op=op, ok=response["ok"], **fields)
        except (OSError, DFSError) as exc:
            log("SERVER", "connection_error", client=identity, reason=exc.__class__.__name__)
        finally:
            if identity:
                log("SERVER", "client_disconnected", client=identity)


class RpcServer(socketserver.ThreadingTCPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, addr, catalog, hdfs):
        self.dispatcher = Dispatcher(catalog, hdfs)
        super().__init__(addr, RpcHandler)

