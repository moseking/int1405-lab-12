from concurrent.futures import ThreadPoolExecutor
import json
import socket
import struct
import unittest

from app.client.cache_manager import Cache
from app.common.config import MAX_FRAME
from app.common.errors import DFSError
from app.common.protocol import pack_bytes, parse_object, read_frame, send_frame, unpack_bytes
from app.server.metadata_manager import FileMetadata
from app.server.vfs_manager import VfsSession


class VfsTests(unittest.TestCase):
    def setUp(self):
        self.catalog = FileMetadata(clock=lambda: 100)
        self.file = self.catalog.seed("/docs/a.txt", b"old")
        self.session = VfsSession(self.catalog)
        self.handle = self.file.handle

    def test_unique_and_stable_non_path_handle(self):
        other = self.catalog.seed("/docs/b.txt", b"extra")
        first = self.session.call("LOOKUP", {"path": "/docs/a.txt"})
        self.assertEqual(first["handle"], self.handle)
        self.assertNotEqual(self.handle, other.handle)
        self.assertNotEqual(self.handle, first["path"])
        self.assertTrue(first["exists"])

    def test_lookup_missing_and_path_invalid(self):
        for path, code in (("/missing", "not_found"), ("/docs/../a.txt", "invalid_path"),
                           ("relative", "invalid_path"), ("//docs/a.txt", "invalid_path")):
            with self.subTest(path=path), self.assertRaises(DFSError) as context:
                self.catalog.lookup(path)
            self.assertEqual(context.exception.code, code)

    def test_open_unknown_handle(self):
        with self.assertRaises(DFSError) as context:
            self.session.call("OPEN", {"handle": "unknown"})
        self.assertEqual(context.exception.code, "invalid_handle")

    def test_open_read_write_getattr_close(self):
        args = {"handle": self.handle}
        first = self.session.call("OPEN", args)
        self.assertEqual(unpack_bytes(first["content"]), b"old")
        after = self.session.call("WRITE", {**args, "content": pack_bytes(b"new file")})
        self.assertEqual((after["size"], after["mtime"]), (8, 101))
        self.assertEqual(self.session.call("GETATTR", args), after)
        self.assertEqual(unpack_bytes(self.session.call("READ", args)["content"]), b"new file")
        self.assertTrue(self.session.call("CLOSE", args)["closed"])

    def test_read_and_close_require_session_open(self):
        for op in ("READ", "CLOSE", "WRITE"):
            args = {"handle": self.handle}
            if op == "WRITE":
                args["content"] = ""
            with self.subTest(op=op), self.assertRaises(DFSError) as context:
                self.session.call(op, args)
            self.assertEqual(context.exception.code, "not_open")

    def test_mtime_increases_even_under_equal_clock_and_concurrency(self):
        with ThreadPoolExecutor(max_workers=3) as pool:
            writes = list(pool.map(lambda n: self.catalog.write(self.handle, bytes([n])), range(3)))
        self.assertEqual(sorted(file.mtime for file in writes), [101, 102, 103])
        self.assertEqual(self.catalog.get(self.handle), max(writes, key=lambda f: f.mtime))


class CacheTests(unittest.TestCase):
    def setUp(self):
        self.now = 5.0
        self.cache = Cache(0.5, lambda: self.now)
        self.cache.store({"handle": "abc", "mtime": 10, "content": pack_bytes(b"old")})

    def test_ttl_expires_at_exact_boundary(self):
        self.now = 5.49
        self.assertTrue(self.cache.fresh("abc"))
        self.now = 5.5
        self.assertFalse(self.cache.fresh("abc"))

    def test_same_mtime_refreshes_ttl_and_preserves_contents(self):
        self.now = 6
        self.assertTrue(self.cache.refresh_if_unchanged("abc", 10))
        self.assertTrue(self.cache.fresh("abc"))
        self.assertEqual(self.cache.entries["abc"].content, b"old")

    def test_changed_mtime_invalidates_and_new_snapshot_can_be_loaded(self):
        self.now = 6
        self.assertFalse(self.cache.refresh_if_unchanged("abc", 11))
        self.assertNotIn("abc", self.cache.entries)
        new = self.cache.store({"handle": "abc", "mtime": 11, "content": pack_bytes(b"new")})
        self.assertEqual((new.content, new.mtime), (b"new", 11))

    def test_zero_ttl_requires_validation(self):
        cache = Cache(0, lambda: 0)
        cache.store({"handle": "abc", "mtime": 1, "content": ""})
        self.assertFalse(cache.fresh("abc"))


class ProtocolTests(unittest.TestCase):
    def sockets(self):
        left, right = socket.socketpair()
        self.addCleanup(left.close)
        self.addCleanup(right.close)
        left.settimeout(2)
        right.settimeout(2)
        return left, right

    def test_two_frames_and_binary_round_trip(self):
        left, right = self.sockets()
        original = bytes(range(256))
        msg = {"id": 1, "content": pack_bytes(original)}
        send_frame(left, msg)
        send_frame(left, {"id": 2})
        self.assertEqual(unpack_bytes(read_frame(right)["content"]), original)
        self.assertEqual(read_frame(right), {"id": 2})

    def test_hand_written_length_and_payload(self):
        left, right = self.sockets()
        data = json.dumps({"op": "GETATTR"}).encode()
        for chunk in (struct.pack("!I", len(data))[:2], struct.pack("!I", len(data))[2:], data[:3], data[3:]):
            left.sendall(chunk)
        self.assertEqual(read_frame(right), {"op": "GETATTR"})

    def test_invalid_json_and_base64(self):
        for value in (b"[]", b'{"x":1,"x":2}', b'{"x":NaN}', b"{"):
            with self.subTest(value=value), self.assertRaises(DFSError):
                parse_object(value)
        with self.assertRaises(DFSError):
            unpack_bytes("////?")

    def test_bad_length_and_truncated_are_rejected(self):
        for frame, code in ((struct.pack("!I", MAX_FRAME + 1), "invalid_frame"),
                            (struct.pack("!I", 8) + b"{}", "truncated_frame")):
            left, right = self.sockets()
            left.sendall(frame)
            left.shutdown(socket.SHUT_WR)
            with self.subTest(code=code), self.assertRaises(DFSError) as context:
                read_frame(right)
            self.assertEqual(context.exception.code, code)

