"""Launch the real server and clients as child processes, including Windows venvs."""

from contextlib import ExitStack
import json
import os
from pathlib import Path
from queue import Empty, Queue
import subprocess
import sys
import threading
import time

ROOT = Path(__file__).resolve().parents[1]
FLAGS = subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0


def _launch(mode, *args, **kwargs):
    return subprocess.Popen([sys.executable, "-B", "-m", "app.main", mode, *map(str, args)],
                            cwd=ROOT, creationflags=FLAGS, **kwargs)


def _finish(process):
    try:
        process.wait(timeout=7)
    except subprocess.TimeoutExpired:
        if os.name == "nt" and process.poll() is None:
            subprocess.run(["taskkill.exe", "/PID", str(process.pid), "/T", "/F"],
                           creationflags=FLAGS, capture_output=True, timeout=5)
        if process.poll() is None:
            process.kill()
        process.wait(timeout=5)
        raise RuntimeError("Lab child failed to stop normally")


class ServerProcess:
    def __init__(self, work, storage, logs, chunk_size, fixture=True, first_chunk=104):
        self.stop_file = work / "stop-server.flag"
        self.log = logs / "server.log"
        self.options = ["--port", 0, "--storage", storage, "--chunk-size", chunk_size,
                        "--first-chunk", first_chunk, "--stop-file", self.stop_file]
        if fixture:
            self.options.append("--fixture-clock")

    def __enter__(self):
        self.stop_file.unlink(missing_ok=True)
        with self.log.open("wb") as record:
            self.process = _launch("server", *self.options, stdout=record, stderr=subprocess.STDOUT)
        try:
            deadline = time.monotonic() + 12
            while time.monotonic() < deadline and self.process.poll() is None:
                for line in self.log.read_text(encoding="utf-8").splitlines():
                    try:
                        record = json.loads(line)
                    except ValueError:
                        continue
                    if record.get("event") == "listening":
                        self.port = record["port"]
                        self.pid = record["pid"]
                        return self
                time.sleep(0.025)
            raise RuntimeError("Server failed to listen: " + self.log.read_text(encoding="utf-8")[-1200:])
        except BaseException:
            self.__exit__()
            raise

    def __exit__(self, *_args):
        self.stop_file.touch()
        _finish(self.process)


class ClientProcess:
    def __init__(self, port, name, ttl, logs):
        self.port, self.name, self.ttl = port, name, ttl
        self.log = logs / f"{name.lower()}.log"

    def __enter__(self):
        self.inbox = Queue()
        with self.log.open("wb") as trace:
            self.process = _launch("client", "--port", self.port, "--name", self.name, "--ttl", self.ttl,
                                   "--json", stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=trace,
                                   text=True, encoding="utf-8")
        self.reader = threading.Thread(target=self._read, daemon=True)
        self.reader.start()
        try:
            ready = self._reply()
            if ready.get("event") != "ready":
                raise RuntimeError(f"{self.name} did not complete HELLO")
            self.pid = ready["pid"]
            return self
        except BaseException:
            self.__exit__()
            raise

    def _read(self):
        for line in self.process.stdout:
            self.inbox.put(line)
        self.inbox.put(None)

    def _reply(self):
        try:
            line = self.inbox.get(timeout=10)
        except Empty as exc:
            raise RuntimeError(f"Timed out waiting for {self.name}") from exc
        if line is None:
            raise RuntimeError(f"{self.name} exited: {self.log.read_text(encoding='utf-8')[-1200:]}")
        return json.loads(line)

    def ask(self, op, **fields):
        self.process.stdin.write(json.dumps({"op": op, **fields}, ensure_ascii=True) + "\n")
        self.process.stdin.flush()
        return self._reply()

    def ok(self, op, **fields):
        reply = self.ask(op, **fields)
        if not reply["ok"]:
            raise RuntimeError(f"{self.name} {op}: {reply['error']}")
        return reply["result"]

    def __exit__(self, *_args):
        try:
            self.process.stdin.close()
            _finish(self.process)
        finally:
            self.reader.join(timeout=2)
            self.process.stdout.close()


def cluster(stack: ExitStack, work, storage, logs, ttl=0.35, chunk_size=8, fixture=True):
    logs.mkdir(parents=True, exist_ok=True)
    server = stack.enter_context(ServerProcess(work, storage, logs, chunk_size, fixture))
    clients = [stack.enter_context(ClientProcess(server.port, f"CLIENT_{i}", ttl, logs)) for i in range(1, 4)]
    if len({server.pid, *(c.pid for c in clients)}) != 4:
        raise RuntimeError("Expected four separate process IDs")
    return server, clients

