"""Verify that killing the fallback front door cannot leak fixture processes."""

from __future__ import annotations

import argparse
import os
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path


def descendants(pid: int, proc: Path = Path("/proc")) -> set[int]:
    children: dict[int, list[int]] = {}
    for entry in proc.iterdir():
        if not entry.name.isdigit():
            continue
        try:
            status = (entry / "status").read_text(encoding="utf-8")
            parent = int(
                next(line for line in status.splitlines() if line.startswith("PPid:"))
                .split()[1]
            )
        except (FileNotFoundError, ProcessLookupError, PermissionError, StopIteration, ValueError):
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


def run_case(repo: Path, binary: Path, fixture_dir: Path, abrupt: bool) -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]

    env = {
        key: value
        for key, value in os.environ.items()
        if key in {"HOME", "LANG", "LC_ALL", "PATH", "VIRTUAL_ENV"}
    }
    env["PORT"] = str(port)
    env["TMPDIR"] = str(fixture_dir)
    process = subprocess.Popen([binary], cwd=repo, env=env)
    tracked: set[int] = set()
    try:
        def started() -> bool:
            nonlocal tracked
            if process.poll() is not None:
                raise SystemExit(f"front door exited before readiness: {process.returncode}")
            tracked = descendants(process.pid)
            if not tracked or not any(fixture_dir.glob("guerite-rust-fixture-*")):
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
            lambda: not any(fixture_dir.glob("guerite-rust-fixture-*")),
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


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    args = parser.parse_args(argv)
    if not sys.platform.startswith("linux"):
        raise SystemExit("process lifecycle verification currently requires Linux prctl semantics")

    repo = Path(__file__).resolve().parents[1]
    binary = args.binary.resolve()
    if not binary.is_file():
        raise SystemExit(f"missing front-door binary: {binary}")

    with tempfile.TemporaryDirectory(prefix="guerite-lifecycle-check-") as temporary:
        fixture_dir = Path(temporary)
        graceful = run_case(repo, binary, fixture_dir, abrupt=False)
        abrupt = run_case(repo, binary, fixture_dir, abrupt=True)
    print(
        f"process lifecycle: graceful {graceful} descendants and "
        f"abrupt {abrupt} descendants cleaned"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
