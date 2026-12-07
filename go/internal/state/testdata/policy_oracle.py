"""Evaluate the shared policy timelines with the unchanged Python monitor."""

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
import sys
from types import SimpleNamespace
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[4]))
from guerite import monitor  # noqa: E402

ORIGIN = datetime(2026, 1, 1, tzinfo=timezone.utc)


def run_step(step):
    op = step["op"]
    container_id, name = step.get("id", ""), step.get("base", "")
    now = ORIGIN + timedelta(seconds=step.get("at", 0))
    settings = SimpleNamespace(
        action_cooldown_seconds=step.get("seconds", 0),
        health_backoff_seconds=step.get("seconds", 0),
        restart_retry_limit=step.get("limit", 0),
        update_label="guerite.update",
        recreate_label="guerite.recreate",
    )
    if op == "health":
        return monitor._health_allowed(container_id, name, now, settings)
    if op == "defer_health":
        # Seed the same health-map input the monitor loads or records.
        monitor._HEALTH_BACKOFF[container_id] = now
    elif op == "restart":
        return monitor._restart_allowed(container_id, name, now, settings)
    elif op == "action":
        return monitor._action_allowed(name, now, settings)
    elif op == "mark":
        monitor._mark_action(name, now)
    elif op == "clear":
        monitor._clear_in_flight(name)
    elif op == "failure":
        with patch.object(monitor, "now_utc", return_value=now):
            monitor._register_restart_failure(
                container_id, name, False, [], settings, RuntimeError("synthetic"),
                action=step.get("intent"),
            )
        key = name or container_id
        if not key:
            # Python stores no entry when both keys are empty.
            assert not monitor._RESTART_FAIL_COUNT.get("")
            assert "" not in monitor._RESTART_BACKOFF
            return None
        return [
            monitor._RESTART_FAIL_COUNT[key],
            int((monitor._RESTART_BACKOFF[key] - ORIGIN).total_seconds()),
        ]
    elif op == "retry":
        labels = {}
        if step.get("update"):
            labels[settings.update_label] = "false"
        if step.get("recreate"):
            labels[settings.recreate_label] = ""
        return monitor._pending_retry_action(
            SimpleNamespace(id=container_id, labels=labels), name, now, settings
        )
    else:
        raise ValueError(f"unknown operation: {op}")
    return None


def run_case(case):
    for mapping in (
        monitor._HEALTH_BACKOFF, monitor._RESTART_BACKOFF, monitor._RESTART_FAIL_COUNT,
        monitor._RESTART_FAIL_ACTION, monitor._LAST_ACTION, monitor._IN_FLIGHT,
    ):
        mapping.clear()
    return [run_step(step) for step in case["steps"]]


if __name__ == "__main__":
    cases = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))
    print(json.dumps([run_case(case) for case in cases]))
