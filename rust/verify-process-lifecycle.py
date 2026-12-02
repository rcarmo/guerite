"""Verify that killing the fallback front door cannot leak fixture processes."""

from __future__ import annotations

import os
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path


def descendants(pid: int) -> set[int]:
    children: dict[int, list[int]] = {}
    for entry in Path("/proc").iterdir():
        if not entry.name.isdigit():
            continue
        try:
            status = (entry / "status").read_text(encoding="utf-8")
            parent = int(
                next(line for line in status.splitlines() if line.startswith("PPid:"))
                .split()[1]
            )
        except (FileNotFoundError, ProcessLookupError, StopIteration, ValueError):
            continue
        children.setdefault(parent, []).append(int(entry.name))

    found: set[int] = set()
    queue = list(children.get(pid, []))
    while queue:
        child = queue.pop()
        if child in found:
            continue
        found.add(child)
        queue.extend(children.get(child, []))
    return found


def wait_until(predicate, timeout: float, description: str) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.05)
    raise SystemExit(f"timed out waiting for {description}")


def run_case(repo: Path, binary: Path, before: set[Path], abrupt: bool) -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]

    env = {
        key: value
        for key, value in os.environ.items()
        if key in {"HOME", "LANG", "LC_ALL", "PATH", "TMPDIR", "VIRTUAL_ENV"}
    }
    env["PORT"] = str(port)
    process = subprocess.Popen([binary], cwd=repo, env=env)
    tracked: set[int] = set()
    try:
        def started() -> bool:
            nonlocal tracked
            tracked = descendants(process.pid)
            if not tracked:
                return False
            try:
                with socket.create_connection(("127.0.0.1", port), timeout=0.1):
                    return True
            except OSError:
                return False

        wait_until(started, 15, "front door and launcher readiness")
        if abrupt:
            process.kill()  # Linux PR_SET_PDEATHSIG must clean this path.
        else:
            process.terminate()
        process.wait(timeout=15)
        wait_until(
            lambda: all(not Path(f"/proc/{pid}").exists() for pid in tracked),
            10,
            "fixture descendants to exit",
        )
        wait_until(
            lambda: set(Path(tempfile.gettempdir()).glob("guerite-rust-fixture-*")) <= before,
            10,
            "temporary fixture state to be removed",
        )
        return len(tracked)
    finally:
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)


def main() -> int:
    if not sys.platform.startswith("linux"):
        raise SystemExit("process lifecycle verification currently requires Linux prctl semantics")

    repo = Path(__file__).resolve().parents[1]
    binary = Path(sys.argv[1]).resolve()
    if not binary.is_file():
        raise SystemExit(f"missing front-door binary: {binary}")

    before = set(Path(tempfile.gettempdir()).glob("guerite-rust-fixture-*"))
    graceful = run_case(repo, binary, before, abrupt=False)
    abrupt = run_case(repo, binary, before, abrupt=True)
    print(
        f"process lifecycle: graceful {graceful} descendants and "
        f"abrupt {abrupt} descendants cleaned"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
