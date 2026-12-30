from contextlib import ExitStack
import json
from pathlib import Path
import socket
import tempfile
import time
import unittest

from app.common.config import DEMO_PATH, INITIAL_CONTENT
from app.common.protocol import read_frame, send_frame, unpack_bytes
from app.hdfs.chunk_manager import checksum
from tools.processes import cluster

TTL = 0.40


class TcpTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        folder = Path(cls.enterClassContext(tempfile.TemporaryDirectory()))
        cls.folder, cls.storage, cls.logs = folder, folder / "storage", folder / "logs"
        stack = cls.enterClassContext(ExitStack())
        cls.server, cls.clients = cluster(stack, folder, cls.storage, cls.logs, ttl=TTL)
        cls.c1, cls.c2, cls.c3 = cls.clients

    def test_01_live_connections_and_shared_file_handle(self):
        pids = {self.server.pid, *(client.pid for client in self.clients)}
        self.assertEqual(len(pids), 4)
        results = [client.ok("lookup", path=DEMO_PATH) for client in self.clients]
        self.assertEqual(len({r["handle"] for r in results}), 1)
        self.assertEqual(results[0]["mtime"], 17000000)
        events = [json.loads(l) for l in self.server.log.read_text(encoding="utf-8").splitlines()]
        self.assertEqual({e["client"] for e in events if e["event"] == "client_connected"},
                         {"CLIENT_1", "CLIENT_2", "CLIENT_3"})

    def test_02_close_to_open_and_two_ttl_outcomes(self):
        handle = self.c1.ok("lookup", path=DEMO_PATH)["handle"]
        baseline = self.c1.ok("open", handle=handle)
        try:
            self.assertEqual(unpack_bytes(baseline["content"]), INITIAL_CONTENT)
            self.assertEqual(self.c1.ok("read", handle=handle)["source"], "cache_hit")
            self.c3.ok("open", handle=handle)
            self.c3.ok("close", handle=handle)
            self.c2.ok("open", handle=handle)
            update = self.c2.ok("write", handle=handle, text="network update")
            ack = self.c2.ok("close", handle=handle)
            self.assertEqual((update["mtime"], ack["mtime"], ack["closed"]), (17000050, 17000050, True))
            opened = self.c3.ok("open", handle=handle)
            self.assertEqual(unpack_bytes(opened["content"]), b"network update")
            self.assertEqual(opened["mtime"], update["mtime"])
            self.c3.ok("close", handle=handle)
            time.sleep(TTL + 0.05)
            read = self.c1.ok("read", handle=handle)
            self.assertEqual((read["source"], read["mtime"], unpack_bytes(read["content"])),
                             ("fetched", 17000050, b"network update"))
            time.sleep(TTL + 0.05)
            same = self.c1.ok("read", handle=handle)
            self.assertEqual((same["source"], unpack_bytes(same["content"])), ("validated", b"network update"))
            trace = self.c1.log.read_text(encoding="utf-8")
            for event in ('"event":"cache_hit"', '"event":"ttl_expired"', '"op":"GETATTR"',
                          '"event":"cache_invalidated"', '"event":"fetched_latest"', '"event":"cache_validated"'):
                self.assertIn(event, trace)
        finally:
            self.c1.ok("close", handle=handle)

    def test_03_nfs_errors_are_structured(self):
        for op, kwargs, code in (("lookup", {"path": "/not-found"}, "not_found"),
                                  ("open", {"handle": "bad"}, "invalid_handle")):
            with self.subTest(op=op):
                response = self.c3.ask(op, **kwargs)
                self.assertFalse(response["ok"])
                self.assertEqual(response["error"]["code"], code)
        self.assertTrue(self.c3.ask("lookup", path=DEMO_PATH)["ok"])

    def test_04_malformed_envelope_and_unknown_op(self):
        with socket.create_connection(("127.0.0.1", self.server.port), timeout=5) as connection:
            send_frame(connection, {"bad": True})
            self.assertEqual(read_frame(connection)["error"]["code"], "invalid_request")
            send_frame(connection, {"id": 1, "op": "HELLO", "args": {"name": "CHECKER"}})
            self.assertTrue(read_frame(connection)["ok"])
            send_frame(connection, {"id": 2, "op": "MISSING", "args": {}})
            self.assertEqual(read_frame(connection)["error"]["code"], "unknown_operation")

    def test_05_hdfs_binary_rpc_physical_replication_and_recovery(self):
        data = bytes(range(21))
        source = self.folder / "upload.bin"
        source.write_bytes(data)
        result = self.c3.ok("hput", name="network.bin", path=str(source))
        chunks = result["chunks"]
        self.assertEqual([c["size"] for c in chunks], [8, 8, 5])
        self.assertEqual(chunks[0]["nodes"], ["DataNode_1", "DataNode_2"])
        for chunk in chunks:
            self.assertEqual(len(chunk["nodes"]), 2)
            for node in chunk["nodes"]:
                path = self.storage / node.lower() / f"chunk_{chunk['chunk_id']:06d}.bin"
                self.assertEqual(checksum(path.read_bytes()), chunk["checksum"])

        reply = self.c3.ok("hfail", node="DataNode_2")
        self.assertNotIn("DataNode_2", reply["online"])
        self.assertIn({"chunk_id": 104, "replicas": 1}, reply["missing_before"])
        self.assertTrue(reply["restored"])
        self.assertIn({"chunk_id": 104, "source": "DataNode_1", "target": "DataNode_3",
                       "checksum_verified": True}, reply["copied"])
        after = self.c3.ok("hstat", name="network.bin")
        persisted = json.loads((self.storage / "metadata.json").read_text(encoding="utf-8"))
        self.assertEqual(after["chunks"], persisted["files"]["network.bin"])
        for chunk in after["chunks"]:
            self.assertEqual(chunk["nodes"], ["DataNode_1", "DataNode_3"])
            for node in chunk["nodes"]:
                path = self.storage / node.lower() / f"chunk_{chunk['chunk_id']:06d}.bin"
                self.assertEqual(checksum(path.read_bytes()), chunk["checksum"])
        self.assertEqual(unpack_bytes(self.c3.ok("hget", name="network.bin")["content"]), data)

    def test_write_through_before_close_and_open_with_fresh_cache(self):
        with tempfile.TemporaryDirectory() as tmp, ExitStack() as stack:
            work = Path(tmp)
            _, (reader, writer, observer) = cluster(
                stack, work, work / "storage", work / "logs", ttl=60, fixture=False)
            handle = writer.ok("lookup", path=DEMO_PATH)["handle"]
            before = reader.ok("open", handle=handle)
            writer.ok("open", handle=handle)
            update = writer.ok("write", handle=handle, text="before close")
            self.assertGreater(update["mtime"], before["mtime"])
            observed = observer.ok("open", handle=handle)
            self.assertEqual(observed["mtime"], update["mtime"])
            self.assertEqual(unpack_bytes(observed["content"]), b"before close")
            self.assertTrue(writer.ok("close", handle=handle)["closed"])
            cached = reader.ok("read", handle=handle)
            self.assertEqual(cached["source"], "cache_hit")
            self.assertEqual(unpack_bytes(cached["content"]), INITIAL_CONTENT)
            reader.ok("close", handle=handle)
            fresh = reader.ok("open", handle=handle)
            self.assertEqual(unpack_bytes(fresh["content"]), b"before close")
            self.assertEqual(fresh["mtime"], update["mtime"])
            reader.ok("close", handle=handle)
            observer.ok("close", handle=handle)

    def test_06_hdfs_unknown_file_and_failed_node(self):
        self.assertEqual(self.c3.ask("hstat", name="missing.bin")["error"]["code"], "not_found")
        self.assertEqual(self.c3.ask("hfail", node="unknown")["error"]["code"], "unknown_node")

