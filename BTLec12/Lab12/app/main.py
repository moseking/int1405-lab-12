"""Run a TCP server, one client, or the combined NFS/HDFS demo."""

import argparse
from ipaddress import IPv4Address
from itertools import count
from pathlib import Path
import os
import sys
import time

from app.client.console import run_client
from app.common.config import CHUNK_SIZE, DEMO_PATH, HOST, INITIAL_CONTENT, PORT, REPLICATION, TTL
from app.common.errors import DFSError
from app.common.logger import log
from app.hdfs.replication_manager import ReplicationManager
from app.server.metadata_manager import FileMetadata
from app.server.rpc_server import RpcServer


def local_host(value):
    try:
        ip = IPv4Address(value)
        if ip.is_loopback:
            return str(ip)
    except ValueError:
        pass
    raise argparse.ArgumentTypeError("Bind and connect only to IPv4 loopback")


def port_number(value):
    try:
        port = int(value)
        if 0 <= port <= 65535:
            return port
    except ValueError:
        pass
    raise argparse.ArgumentTypeError("Expected a TCP port in 0..65535")


def run_server(args):
    clock = count(17000050, 50).__next__ if args.fixture_clock else time.time_ns
    catalog = FileMetadata(clock)
    catalog.seed(DEMO_PATH, INITIAL_CONTENT, mtime=17000000 if args.fixture_clock else None)
    storage = ReplicationManager(args.storage, args.chunk_size, args.replication, args.first_chunk)
    with RpcServer((args.host, args.port), catalog, storage) as server:
        log("SERVER", "listening", pid=os.getpid(), host=args.host, port=server.server_address[1],
            chunk_size=args.chunk_size, replication=args.replication, storage=str(args.storage))
        try:
            if args.stop_file:
                server.timeout = 0.05
                while not args.stop_file.exists():
                    server.handle_request()
            else:
                server.serve_forever()
        except KeyboardInterrupt:
            pass
    log("SERVER", "stopped", pid=os.getpid())


def setup():
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_subparsers(dest="mode", required=True)
    server = modes.add_parser("server")
    client = modes.add_parser("client")
    for command in (server, client):
        command.add_argument("--host", default=HOST, type=local_host)
        command.add_argument("--port", default=PORT, type=port_number)
    server.add_argument("--storage", type=Path, default=Path("storage"))
    server.add_argument("--chunk-size", type=int, default=CHUNK_SIZE)
    server.add_argument("--replication", type=int, default=REPLICATION)
    server.add_argument("--first-chunk", type=int, default=1, help="initial ID in new storage")
    server.add_argument("--fixture-clock", action="store_true", help="deterministic mtime for the slide demonstration")
    server.add_argument("--stop-file", type=Path, help=argparse.SUPPRESS)
    client.add_argument("--name", required=True)
    client.add_argument("--ttl", type=float, default=TTL)
    client.add_argument("--json", action="store_true", help=argparse.SUPPRESS)
    for mode in ("demo", "demo-nfs", "demo-hdfs"):
        demo = modes.add_parser(mode)
        demo.add_argument("--logs", type=Path, default=Path("logs"))
        demo.add_argument("--storage", type=Path, help="retain data in this empty directory")
    return parser


def main():
    args = setup().parse_args()
    try:
        if args.mode == "server":
            run_server(args)
        elif args.mode == "client":
            run_client(args.host, args.port, args.name, args.ttl, args.json)
        else:
            from tools.demo import run_demo
            run_demo(args.mode, args.logs, args.storage)
    except (DFSError, OSError, ValueError, RuntimeError) as exc:
        print(f"{exc.__class__.__name__}: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

