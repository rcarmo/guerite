#!/usr/bin/env python3
"""Start Guerite against a private, process-local fake Docker Engine."""

from __future__ import annotations

import argparse
import ctypes
import json
import os
import signal
import subprocess
import sys
import tempfile
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import NoReturn
from urllib.parse import urlsplit

# This is a public fixture credential, not a workspace or deployment secret.
HTTP_TOKEN = "guerite-fixture-token"


def _die_with_parent() -> None:
    """Ask Linux to terminate this launcher if its front door dies abruptly."""
    if not sys.platform.startswith("linux"):
        return
    libc = ctypes.CDLL(None, use_errno=True)
    pr_set_pdeathsig = 1
    if libc.prctl(pr_set_pdeathsig, signal.SIGTERM, 0, 0, 0) != 0:
        error = ctypes.get_errno()
        raise OSError(error, "prctl(PR_SET_PDEATHSIG) failed")


class FakeDockerHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, format: str, *args: object) -> None:
        return

    def _path(self) -> str:
        path = urlsplit(self.path).path
        marker = "/v"
        if path.startswith(marker):
            slash = path.find("/", 2)
            if slash >= 0 and path[2:slash].replace(".", "").isdigit():
                path = path[slash:]
        return path

    def _json(self, status: int, value: object) -> None:
        payload = json.dumps(value, separators=(",", ":")).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(payload)

    def do_GET(self) -> None:
        path = self._path()
        if path in {"/_ping", "/ping"}:
            body = b"OK"
            self.send_response(200)
            self.send_header("Content-Type", "text/plain")
            self.send_header("API-Version", "1.45")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Connection", "close")
            self.end_headers()
            self.wfile.write(body)
            return
        if path == "/version":
            self._json(
                200,
                {
                    "ApiVersion": "1.45",
                    "MinAPIVersion": "1.24",
                    "Version": "25.0.0-fixture",
                    "Os": "linux",
                    "Arch": "amd64",
                },
            )
            return
        if path == "/containers/json":
            self._json(200, [])
            return
        if path == "/events":
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Transfer-Encoding", "chunked")
            self.end_headers()
            # Keep the SDK event listener open without sending fabricated events.
            threading.Event().wait(300)
            return
        self._json(404, {"message": f"fake Docker endpoint not implemented: {path}"})

    def do_POST(self) -> None:
        self._json(
            404, {"message": f"fake Docker endpoint not implemented: {self._path()}"}
        )


def _free_port_error() -> NoReturn:
    raise RuntimeError(
        "PORT must name an available local TCP port for Guerite's HTTP API"
    )


def main() -> int:
    _die_with_parent()
    parser = argparse.ArgumentParser(
        description="Launch Python Guerite or an explicitly supplied native binary against private Docker"
    )
    parser.add_argument("--native-binary", type=Path)
    args = parser.parse_args()
    repo = Path(__file__).resolve().parents[2]
    raw_port = os.environ.get("PORT")
    if not raw_port:
        _free_port_error()
    try:
        app_port = int(raw_port)
    except ValueError:
        _free_port_error()

    docker = ThreadingHTTPServer(("127.0.0.1", 0), FakeDockerHandler)
    docker.daemon_threads = True
    docker_thread = threading.Thread(target=docker.serve_forever, daemon=True)
    docker_thread.start()

    with tempfile.TemporaryDirectory(prefix="guerite-rust-fixture-") as state_dir:
        # Do not inherit deployment settings, credentials, or proxy routing.
        # Keep only process-local variables required to locate executables and the
        # repository; every Guerite setting below is explicitly fixture-owned.
        env = {
            key: value
            for key, value in os.environ.items()
            if key in {"LANG", "LC_ALL", "PATH", "TMPDIR"}
        }
        fixture_home = Path(state_dir) / "home"
        fixture_home.mkdir()
        env.update(
            {
                "DOCKER_HOST": f"tcp://127.0.0.1:{docker.server_port}",
                "GUERITE_DOCKER_CONNECT_RETRIES": "0",
                "HOME": str(fixture_home),
                "GUERITE_HTTP_API": "true",
                "GUERITE_HTTP_API_HOST": "127.0.0.1",
                "GUERITE_HTTP_API_PORT": str(app_port),
                "GUERITE_HTTP_API_TOKEN": HTTP_TOKEN,
                "GUERITE_HTTP_API_METRICS": "true",
                "GUERITE_NOTIFICATIONS": "none",
                "GUERITE_STATE_FILE": str(Path(state_dir) / "state.json"),
                "PYTHONUNBUFFERED": "1",
            }
        )
        venv_python = repo / ".venv" / "bin" / "python"
        python = str(venv_python) if venv_python.exists() else sys.executable
        native_value = args.native_binary or os.environ.get("GUERITE_NATIVE_BINARY")
        if native_value:
            native_binary = Path(native_value).expanduser().resolve()
            if not native_binary.is_file():
                raise RuntimeError(f"native binary is not a file: {native_binary}")
            if not os.access(native_binary, os.X_OK):
                raise RuntimeError(f"native binary is not executable: {native_binary}")
            command = [str(native_binary)]
        else:
            command = [python, "-m", "guerite"]
        env["PYTHONPATH"] = str(repo)
        process = subprocess.Popen(command, cwd=repo, env=env, start_new_session=True)

        def stop_process(_signum: int, _frame: object) -> None:
            if process.poll() is None:
                os.killpg(process.pid, signal.SIGTERM)

        signal.signal(signal.SIGTERM, stop_process)
        signal.signal(signal.SIGINT, stop_process)
        try:
            return process.wait()
        finally:
            if process.poll() is None:
                os.killpg(process.pid, signal.SIGTERM)
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    os.killpg(process.pid, signal.SIGKILL)
                    process.wait(timeout=5)
            docker.shutdown()
            docker.server_close()
            docker_thread.join(timeout=5)


if __name__ == "__main__":
    raise SystemExit(main())
