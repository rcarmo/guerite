#!/usr/bin/env python3
"""Isolated oracle bridge for the guerite-state Rust integration tests."""

from datetime import datetime, timezone
import json
from pathlib import Path
import sys

REPOSITORY = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(REPOSITORY))

from guerite import monitor  # noqa: E402


def reset_persistent_state() -> None:
    monitor._HEALTH_BACKOFF.clear()
    monitor._HEALTH_BACKOFF_LOADED = False
    monitor._KNOWN_CONTAINERS.clear()
    monitor._KNOWN_CONTAINER_NAMES.clear()
    monitor._KNOWN_INITIALIZED = False
    monitor._KNOWN_CONTAINERS_LOADED = False
    monitor._UPGRADE_STATE.clear()
    monitor._UPGRADE_STATE_LOADED = False
    monitor._UPGRADE_STATE_FILE = None


def command_write(state_file: str) -> None:
    reset_persistent_state()
    monitor._HEALTH_BACKOFF.update(
        {
            "python-health": datetime(2030, 4, 5, 6, 7, 8, 123456, timezone.utc),
            "expired": datetime(2020, 1, 1, tzinfo=timezone.utc),
        }
    )
    monitor._KNOWN_CONTAINERS.update({"known-id", "second-id"})
    monitor._KNOWN_CONTAINER_NAMES.update({"known-app", "second-app"})
    monitor._KNOWN_INITIALIZED = True
    monitor._UPGRADE_STATE["upgrade-id"] = monitor.UpgradeState(
        original_image_id="sha256:python-old",
        target_image_id="sha256:python-new",
        started_at=datetime(2030, 4, 5, 6, 7, 8, 654321, timezone.utc),
        status="in-progress",
        base_name="python-app",
    )
    monitor._save_health_backoff(state_file)
    monitor._save_upgrade_state(state_file)
    monitor._save_known_containers(state_file)


def command_read(state_file: str) -> None:
    reset_persistent_state()
    monitor._ensure_health_backoff_loaded(state_file)
    monitor._ensure_known_containers_loaded(state_file)
    monitor._ensure_upgrade_state_loaded(state_file)
    upgrades = {}
    for container_id, state in monitor._UPGRADE_STATE.items():
        upgrades[container_id] = {
            "status": state.status,
            "original_image_id": state.original_image_id,
            "target_image_id": state.target_image_id,
            "started_at": state.started_at.isoformat() if state.started_at else None,
            "base_name": state.base_name,
        }
    print(
        json.dumps(
            {
                "health_backoff": {
                    key: value.isoformat()
                    for key, value in sorted(monitor._HEALTH_BACKOFF.items())
                },
                "known_container_ids": sorted(monitor._KNOWN_CONTAINERS),
                "known_container_names": sorted(monitor._KNOWN_CONTAINER_NAMES),
                "known_initialized": monitor._KNOWN_INITIALIZED,
                "upgrades": upgrades,
            },
            sort_keys=True,
        )
    )


def command_recovery(name: str) -> None:
    parsed = monitor._parse_recovery_info_from_name(name)
    if parsed is None:
        print("null")
        return
    print(
        json.dumps(
            {
                "base_name": parsed["base_name"],
                "recovery_type": parsed["recovery_type"],
                "suffix": parsed["suffix"],
                "timestamp": str(parsed["timestamp"])
                if parsed["timestamp"] is not None
                else None,
                "fail_count": str(parsed["fail_count"])
                if parsed["fail_count"] is not None
                else None,
            },
            sort_keys=True,
        )
    )


def main() -> None:
    commands = {"write", "read", "recovery"}
    if len(sys.argv) != 3 or sys.argv[1] not in commands:
        raise SystemExit("usage: python_oracle.py (write|read|recovery) VALUE")
    if sys.argv[1] == "write":
        command_write(sys.argv[2])
    elif sys.argv[1] == "read":
        command_read(sys.argv[2])
    else:
        command_recovery(sys.argv[2])


if __name__ == "__main__":
    main()
