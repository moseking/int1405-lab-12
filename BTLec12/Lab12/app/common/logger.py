"""One structured event per line. Payload bytes never appear in RPC traces."""

import json
import sys
import threading

_console_lock = threading.Lock()


def log(actor, event, **fields):
    line = json.dumps({"actor": actor, "event": event, **fields}, ensure_ascii=True, separators=(",", ":"))
    with _console_lock:
        print(line, file=sys.stderr, flush=True)

