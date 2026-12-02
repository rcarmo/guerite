"""Finite in-process workload for Rust Anything's Python profiler."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from guerite.__main__ import is_monitored_event
from guerite.config import Settings

# Keep the bridgeable pilot free of file, Docker, thread, and network effects.
# Settings is a frozen dataclass of scalar configuration values and the event is
# JSON-shaped Docker event data, so recording remains finite and deterministic.
settings = Settings()
events = [
    {"Type": "container", "Action": "start", "Actor": {"Attributes": {settings.update_label: "true"}}},
    {"Type": "container", "Action": "stop", "Actor": {"Attributes": {settings.health_label: "true"}}},
    {"Type": "image", "Action": "pull", "Actor": {"Attributes": {}}},
]
for index in range(100_000):
    is_monitored_event(events[index % len(events)], settings)

raise SystemExit(pytest.main(["-q", str(ROOT / "tests")]))
