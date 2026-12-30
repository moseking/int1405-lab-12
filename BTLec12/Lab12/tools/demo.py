"""Run both lab demonstrations against the real server and three clients."""

from contextlib import ExitStack
from pathlib import Path
import tempfile
import time

from app.common.config import DEMO_PATH, INITIAL_CONTENT
from app.common.protocol import unpack_bytes
from app.hdfs.chunk_manager import checksum
from tools.processes import cluster

TTL = 0.40
CHUNK_SIZE = 8


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def nfs_demo(clients, trace):
    c1, c2, c3 = clients
    lookup = c1.ok("lookup", path=DEMO_PATH)
    handle = lookup["handle"]
    require(c2.ok("lookup", path=DEMO_PATH)["handle"] == handle, "LOOKUP handles must match")
    trace(f"[CLIENT_1] LOOKUP {DEMO_PATH} -> FileHandle={handle}")
    opened = c1.ok("open", handle=handle)
    require(opened["mtime"] == 17000000 and unpack_bytes(opened["content"]) == INITIAL_CONTENT,
            "Unexpected first OPEN")
    trace(f"[CLIENT_1] OPEN -> cached locally, mtime={opened['mtime']}, size={opened['size']}")
    fresh = c1.ok("read", handle=handle)
    require(fresh["source"] == "cache_hit", "Expected a fresh cache hit before writing")
    trace(f"[CLIENT_1] READ -> cache_hit, mtime={fresh['mtime']}")

    c2.ok("open", handle=handle)
    update = "updated by CLIENT_2\n"
    written = c2.ok("write", handle=handle, text=update)
    visible = c3.ok("getattr", handle=handle)
    require(visible["mtime"] == written["mtime"], "WRITE was not visible before CLOSE")
    trace(f"[CLIENT_2] WRITE -> mtime={written['mtime']} (write-through)")
    trace(f"[CLIENT_3] GETATTR before CLIENT_2 CLOSE -> mtime={visible['mtime']}")
    closed = c2.ok("close", handle=handle)
    require(written["mtime"] == 17000050 and closed["mtime"] == written["mtime"] and closed["closed"],
            "WRITE was not visible at CLOSE")
    trace(f"[CLIENT_2] CLOSE acknowledged, mtime={closed['mtime']}")
    reopened = c3.ok("open", handle=handle)
    require(unpack_bytes(reopened["content"]) == update.encode() and reopened["mtime"] == written["mtime"],
            "Client 3 did not observe the committed write on OPEN")
    c3.ok("close", handle=handle)
    trace(f"[CLIENT_3] OPEN -> latest committed data, mtime={reopened['mtime']}")

    time.sleep(TTL + 0.04)
    read = c1.ok("read", handle=handle)
    require(read["source"] == "fetched" and read["mtime"] == written["mtime"]
            and unpack_bytes(read["content"]) == update.encode(), "Revalidation did not fetch updated content")
    trace(f"[CLIENT_1] READ after TTL -> GETATTR reported {read['mtime']} != {fresh['mtime']}; "
          "cache invalidated")
    trace(f"[CLIENT_1] READ RPC -> loaded and checked latest content: {update.strip()!r}")
    time.sleep(TTL + 0.04)
    unchanged = c1.ok("read", handle=handle)
    require(unchanged["source"] == "validated" and unchanged["mtime"] == read["mtime"],
            "Unchanged attributes should retain cache")
    trace(f"[CLIENT_1] READ after TTL -> GETATTR mtime unchanged ({unchanged['mtime']}); cache retained")
    c1.ok("close", handle=handle)


def hdfs_demo(client, work, storage, trace):
    sample = bytes(range(21))
    source = work / "input.bin"
    source.write_bytes(sample)
    uploaded = client.ok("hput", name="example.bin", path=str(source))
    require([c["size"] for c in uploaded["chunks"]] == [8, 8, 5], "Unexpected chunk slicing")
    trace(f"[CHUNK_MANAGER] example.bin ({uploaded['size']} bytes) -> "
          f"{[c['size'] for c in uploaded['chunks']]} bytes, block size {CHUNK_SIZE}")
    for c in uploaded["chunks"]:
        require(len(set(c["nodes"])) == 2, "Expected two distinct DataNodes")
        for node in c["nodes"]:
            path = storage / node.lower() / f"chunk_{c['chunk_id']:06d}.bin"
            require(checksum(path.read_bytes()) == c["checksum"], "Initial replica verification failed")
        trace(f"[HDFS_MASTER] Chunk {c['chunk_id']} -> {' + '.join(c['nodes'])}; both SHA-256 checks passed")
    require(uploaded["chunks"][0]["chunk_id"] == 104 and uploaded["chunks"][0]["nodes"] == ["DataNode_1", "DataNode_2"],
            "Expected fixture chunk 104 on DataNode_1 and DataNode_2")

    failure = client.ok("hfail", node="DataNode_2")
    require("DataNode_2" not in failure["online"] and failure["failed"] == "DataNode_2", "Node remains online")
    trace("[HDFS_MASTER] DataNode_2 failed; marked unavailable")
    for missing in failure["missing_before"]:
        trace(f"[HDFS_MASTER] Chunk {missing['chunk_id']} had {missing['replicas']} live replica before repair")
    for copied in failure["copied"]:
        require(copied["checksum_verified"], "New replica was not verified")
        trace(f"[HDFS_MASTER] Chunk {copied['chunk_id']} copied {copied['source']} -> {copied['target']}; "
              "SHA-256 verified")
    require(any(x["chunk_id"] == 104 and x["target"] == "DataNode_3" for x in failure["copied"]),
            "Chunk 104 was not restored on DataNode_3")
    restored = client.ok("hstat", name="example.bin")
    require(failure["restored"] and not failure["under_replicated"], "Replica count not restored")
    replicas = {node: bytearray() for node in restored["online"]}
    for c in restored["chunks"]:
        require(set(c["nodes"]) == {"DataNode_1", "DataNode_3"}, "Metadata names the wrong replicas")
        for node in c["nodes"]:
            path = storage / node.lower() / f"chunk_{c['chunk_id']:06d}.bin"
            block = path.read_bytes()
            require(checksum(block) == c["checksum"], "Restored replica verification failed")
            replicas[node].extend(block)
    for node, content in replicas.items():
        require(content == sample, "On-disk reconstruction differs from input")
        trace(f"[{node}] On-disk reconstruction: {len(content)} bytes, SHA-256={checksum(content)}")
    download = client.ok("hget", name="example.bin")
    require(unpack_bytes(download["content"]) == sample, "Reassembled file differs from input")
    trace("[HDFS_MASTER] Replication factor 2 restored; HDFS_GET reassembled all 21 original bytes")


def run_demo(mode, logs, storage):
    if storage is not None:
        storage = storage.resolve()
        if storage.exists() and any(storage.iterdir()):
            raise ValueError("Choose empty storage for the deterministic demo")
    logs.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="lab12-demo-") as folder, ExitStack() as stack:
        work = Path(folder)
        storage = storage or work / "storage"
        server, clients = cluster(stack, work, storage, logs, ttl=TTL, chunk_size=CHUNK_SIZE)
        start = [f"[SERVER] Listening on 127.0.0.1:{server.port}, PID={server.pid}"]
        start.extend(f"[{c.name}] HELLO accepted over TCP, PID={c.pid}" for c in clients)
        nfs, hdfs = [], []
        if mode in ("demo", "demo-nfs"):
            nfs_demo(clients, nfs.append)
        if mode in ("demo", "demo-hdfs"):
            hdfs_demo(clients[2], work, storage, hdfs.append)
    sections = [(f"{mode}.log", start + nfs + hdfs)]
    if mode == "demo":
        sections.extend([("demo-nfs.log", start + nfs), ("demo-hdfs.log", start + hdfs)])
    for name, lines in sections:
        (logs / name).write_text("\n".join(lines) + "\n", encoding="utf-8")
    print("\n".join(sections[0][1]))

