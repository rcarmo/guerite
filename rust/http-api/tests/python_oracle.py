#!/usr/bin/env python3
"""Black-box oracle that runs Guerite's real HttpServer with mocked state."""

from __future__ import annotations

import argparse
import signal
import socket
import time
from pathlib import Path
from threading import Event
from types import SimpleNamespace

REPOSITORY = Path(__file__).resolve().parents[3]
import sys

sys.path.insert(0, str(REPOSITORY))

from guerite import monitor


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", required=True)
    parser.add_argument("--port", required=True, type=int)
    parser.add_argument("--port-file", required=True, type=Path)
    parser.add_argument("--trigger-file", required=True, type=Path)
    parser.add_argument("--token")
    parser.add_argument("--metrics", choices=("yes", "no"), required=True)
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    settings = SimpleNamespace(
        http_api_host=args.host,
        http_api_port=args.port,
        http_api_token=args.token,
        http_api_metrics=args.metrics == "yes",
    )
    monitor.metrics_snapshot = lambda: {
        "scans_total": 1,
        "scans_skipped": 2,
        "containers_scanned": 3,
        "containers_updated": 4,
        "containers_failed": 5,
    }
    wake = Event()
    trigger = Event()
    server = monitor.HttpServer(settings, wake, trigger)
    stopping = Event()
    previous = signal.signal(signal.SIGTERM, lambda _signal, _frame: stopping.set())
    server.start()
    try:
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            try:
                with socket.create_connection((args.host, args.port), timeout=0.1):
                    break
            except OSError:
                time.sleep(0.01)
        else:
            raise RuntimeError("Guerite HttpServer did not bind in time")
        args.port_file.write_text(str(args.port), encoding="ascii")
        wrote_trigger = False
        while not stopping.wait(0.01):
            if not wrote_trigger and wake.is_set() and trigger.is_set():
                args.trigger_file.write_text("1", encoding="ascii")
                wrote_trigger = True
    finally:
        server.stop()
        signal.signal(signal.SIGTERM, previous)


if __name__ == "__main__":
    main()
