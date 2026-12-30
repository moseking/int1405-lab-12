"""Shared defaults for the local DFS simulator."""

HOST = "127.0.0.1"
PORT = 9012
TTL = 1.0
CHUNK_SIZE = 128
REPLICATION = 2
MAX_FILE = 512 * 1024
MAX_FRAME = 2 * 1024 * 1024
MAX_CHUNKS = 1024
NODES = ("DataNode_1", "DataNode_2", "DataNode_3")
DEMO_PATH = "/docs/file.txt"
INITIAL_CONTENT = b"original content\n"

