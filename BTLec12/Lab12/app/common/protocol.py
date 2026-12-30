"""TCP framing, JSON envelopes and binary representations."""

import base64
import binascii
import json
import socket
import struct

from app.common.config import MAX_FILE, MAX_FRAME
from app.common.errors import DFSError


class IdleTimeout(TimeoutError):
    pass


def pack_bytes(data):
    return base64.b64encode(data).decode("ascii")


def unpack_bytes(value):
    if not isinstance(value, str) or len(value) > 4 * ((MAX_FILE + 2) // 3):
        raise DFSError("invalid_content", "Expected bounded Base64 content")
    try:
        data = base64.b64decode(value, validate=True)
    except (ValueError, binascii.Error) as exc:
        raise DFSError("invalid_content", "Malformed Base64 content") from exc
    if len(data) > MAX_FILE:
        raise DFSError("file_too_large", "The file exceeds the simulator limit")
    return data


def _unique_fields(pairs):
    value = {}
    for key, item in pairs:
        if key in value:
            raise ValueError("duplicate JSON field")
        value[key] = item
    return value


def _no_constant(value):
    raise ValueError(f"unsupported JSON constant {value}")


def parse_object(data):
    try:
        result = json.loads(data, object_pairs_hook=_unique_fields, parse_constant=_no_constant)
    except (ValueError, UnicodeError, RecursionError) as exc:
        raise DFSError("invalid_json", "Expected one UTF-8 JSON object") from exc
    if not isinstance(result, dict):
        raise DFSError("invalid_json", "Expected one UTF-8 JSON object")
    return result


def request_fields(message, *required):
    if set(message) != set(required):
        raise DFSError("invalid_request", "Unexpected or missing request fields")


def send_frame(conn, message):
    data = json.dumps(message, ensure_ascii=True, allow_nan=False, separators=(",", ":")).encode("utf-8")
    if not 0 < len(data) <= MAX_FRAME:
        raise DFSError("invalid_frame", "Frame length outside supported range")
    conn.sendall(struct.pack("!I", len(data)) + data)


def _receive_exact(conn, amount):
    data = bytearray()
    while len(data) < amount:
        part = conn.recv(amount - len(data))
        if not part:
            raise DFSError("truncated_frame", "Connection closed inside a frame")
        data.extend(part)
    return bytes(data)


def read_frame(conn):
    try:
        first = conn.recv(1)
    except socket.timeout as exc:
        raise IdleTimeout("No frame started") from exc
    if not first:
        return None
    size = struct.unpack("!I", first + _receive_exact(conn, 3))[0]
    if not 0 < size <= MAX_FRAME:
        raise DFSError("invalid_frame", "Frame length outside supported range")
    return parse_object(_receive_exact(conn, size).decode("utf-8", errors="strict"))

