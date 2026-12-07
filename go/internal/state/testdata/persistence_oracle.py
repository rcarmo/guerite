"""Read and write only the disposable state files supplied by the Go test."""

import json
import sys
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[4]))
from guerite import monitor  # noqa: E402

op, primary = sys.argv[1:]
if op == "write":
    at = datetime.fromisoformat("2026-01-02T03:04:05.123456+03:30")
    monitor._HEALTH_BACKOFF["a"] = at
    monitor._KNOWN_CONTAINERS.update({"a", "b"})
    monitor._KNOWN_CONTAINER_NAMES.add("web")
    monitor._UPGRADE_STATE["a"] = monitor.UpgradeState(
        original_image_id="image:old", target_image_id="image:new",
        base_name="web", status="in-progress", started_at=at,
    )
    monitor._save_health_backoff(primary)
    monitor._save_known_containers(primary)
    monitor._save_upgrade_state(primary)
elif op == "read":
    monitor._ensure_health_backoff_loaded(primary)
    monitor._ensure_known_containers_loaded(primary)
    monitor._ensure_upgrade_state_loaded(primary)
    upgraded = monitor._UPGRADE_STATE["b"]
    print(json.dumps({
        "health": monitor._HEALTH_BACKOFF["b"].isoformat(),
        "ids": sorted(monitor._KNOWN_CONTAINERS),
        "names": sorted(monitor._KNOWN_CONTAINER_NAMES),
        "status": upgraded.status,
        "original": upgraded.original_image_id,
        "target": upgraded.target_image_id,
        "base": upgraded.base_name,
        "started": upgraded.started_at.isoformat(),
    }))
else:
    raise ValueError(f"unknown operation: {op}")
