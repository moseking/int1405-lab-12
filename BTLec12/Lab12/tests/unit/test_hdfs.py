import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from app.common.errors import DFSError
from app.common.models import Chunk
from app.hdfs.chunk_manager import checksum, slices
from app.hdfs.datanode import DataNode
from app.hdfs.replication_manager import ReplicationManager

DATA = bytes(range(21))


class HdfsTests(unittest.TestCase):
    def setUp(self):
        self.storage = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.hdfs = ReplicationManager(self.storage, 8, 2, 104)

    def test_binary_slicing_and_short_final_chunk(self):
        pieces = slices(DATA, 8)
        self.assertEqual([len(piece) for piece in pieces], [8, 8, 5])
        self.assertEqual(b"".join(pieces), DATA)
        self.assertEqual(slices(b"", 8), [])

    def test_sha256_known_value_and_invalid_replica(self):
        digest = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        self.assertEqual(checksum(b"abc"), digest)
        chunk = Chunk(1, 3, digest, ("DataNode_1",))
        node = DataNode(self.storage, "DataNode_1")
        node.put(chunk, b"abc")
        self.assertEqual(node.fetch(chunk), b"abc")
        node.path(1).write_bytes(b"xyz")
        with self.assertRaises(DFSError) as context:
            node.fetch(chunk)
        self.assertEqual(context.exception.code, "checksum_mismatch")

    def test_placement_records_two_distinct_real_copies(self):
        result = self.hdfs.upload("file.bin", DATA)
        self.assertEqual([c["chunk_id"] for c in result["chunks"]], [104, 105, 106])
        self.assertEqual(result["chunks"][0]["nodes"], ["DataNode_1", "DataNode_2"])
        for chunk in result["chunks"]:
            self.assertEqual(len(set(chunk["nodes"])), 2)
            for node in chunk["nodes"]:
                block = self.hdfs.nodes[node].path(chunk["chunk_id"]).read_bytes()
                self.assertEqual((len(block), checksum(block)), (chunk["size"], chunk["checksum"]))
        self.assertEqual(self.hdfs.read("file.bin"), DATA)

    def test_failed_datanode_recovers_and_persists(self):
        self.hdfs.upload("file.bin", DATA)
        result = self.hdfs.fail("DataNode_2")
        self.assertEqual(result["missing_before"], [{"chunk_id": 104, "replicas": 1}, {"chunk_id": 105, "replicas": 1}])
        self.assertTrue(result["restored"])
        self.assertTrue(any(x["chunk_id"] == 104 and x["target"] == "DataNode_3" for x in result["copied"]))
        loaded = ReplicationManager(self.storage, 8, 2)
        self.assertNotIn("DataNode_2", loaded.stat("file.bin")["online"])
        self.assertEqual(loaded.read("file.bin"), DATA)
        self.assertEqual(loaded.recover()["copied"], [])

    def test_restart_between_offline_mark_and_repair(self):
        self.hdfs.upload("file.bin", DATA)
        # Interrupt only the repair step. The metadata and all chunk files are real.
        with patch.object(self.hdfs, "recover", side_effect=OSError("repair interrupted")):
            with self.assertRaisesRegex(OSError, "interrupted"):
                self.hdfs.fail("DataNode_2")
        restarted = ReplicationManager(self.storage, 8, 2)
        status = restarted.stat("file.bin")
        self.assertNotIn("DataNode_2", status["online"])
        for chunk in status["chunks"]:
            self.assertTrue(set(chunk["nodes"]) <= set(status["online"]))
        self.assertEqual([len(c["nodes"]) for c in status["chunks"]], [1, 1, 2])
        self.assertTrue(restarted.recover()["restored"])
        self.assertEqual(restarted.read("file.bin"), DATA)

    def test_repair_corruption_and_missing_file_on_online_nodes(self):
        self.hdfs.upload("file.bin", DATA)
        first = self.hdfs.nodes["DataNode_1"].path(104)
        second = self.hdfs.nodes["DataNode_2"].path(105)
        first.write_bytes(b"bad-data")
        second.unlink()
        self.assertEqual(self.hdfs.read("file.bin"), DATA)
        report = self.hdfs.recover()
        self.assertTrue(report["restored"])
        self.assertEqual([c["chunk_id"] for c in report["copied"]], [104, 105])
        # A replacement may be on any live target, including a different directory.
        chunks = self.hdfs.stat("file.bin")["chunks"]
        for index, chunk in enumerate(chunks):
            self.assertEqual(len(set(chunk["nodes"])), 2)
            for node in chunk["nodes"]:
                path = self.hdfs.nodes[node].path(chunk["chunk_id"])
                self.assertEqual(path.read_bytes(), DATA[index * 8:(index + 1) * 8])
        for copied in report["copied"]:
            chunk = next(c for c in chunks if c["chunk_id"] == copied["chunk_id"])
            self.assertIn(copied["target"], chunk["nodes"])
            self.assertNotEqual(copied["target"], copied["source"])
        self.assertEqual(self.hdfs.recover()["copied"], [])

    def test_unrecoverable_replica_is_reported_and_read_fails(self):
        self.hdfs.upload("small.bin", b"test")
        self.hdfs.nodes["DataNode_1"].path(104).write_bytes(b"oops")
        failure = self.hdfs.fail("DataNode_2")
        self.assertFalse(failure["restored"])
        self.assertEqual(failure["under_replicated"], [104])
        self.assertFalse(self.hdfs.nodes["DataNode_3"].path(104).exists())
        with self.assertRaises(DFSError) as context:
            self.hdfs.read("small.bin")
        self.assertEqual(context.exception.code, "no_valid_replica")

    def test_upload_with_insufficient_nodes_has_no_metadata(self):
        self.hdfs.fail("DataNode_2")
        self.hdfs.fail("DataNode_1")
        with self.assertRaises(DFSError) as context:
            self.hdfs.upload("blocked.bin", DATA)
        self.assertEqual(context.exception.code, "insufficient_nodes")
        index = json.loads((self.storage / "metadata.json").read_text(encoding="utf-8"))
        self.assertEqual(index["files"], {})
        self.assertEqual(list(self.storage.glob("*/*.bin")), [])

    def test_names_and_ids_are_stable_across_restart(self):
        first = self.hdfs.upload("file.bin", b"1")
        with self.assertRaises(DFSError):
            self.hdfs.upload("file.bin", b"duplicate")
        with self.assertRaises(DFSError):
            self.hdfs.upload("../escape.bin", b"invalid path")
        restarted = ReplicationManager(self.storage, 8, 2)
        second = restarted.upload("new.bin", b"2")
        self.assertNotEqual(first["chunks"][0]["chunk_id"], second["chunks"][0]["chunk_id"])

