"""Run unchanged Python recovery selection with in-memory stand-ins for effects."""

import json
import logging
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[4]))
from guerite import monitor  # noqa: E402

NOW = datetime(2026, 1, 1, tzinfo=timezone.utc)
logging.getLogger(monitor.__name__).setLevel(logging.CRITICAL)


def encoded_name(name):
    info = monitor._parse_recovery_info_from_name(name)
    if info is None:
        return None
    return [
        info["base_name"],
        info["recovery_type"],
        info["suffix"],
        str(info["timestamp"]) if info["timestamp"] is not None else None,
        str(info["fail_count"]) if info["fail_count"] is not None else None,
    ]


def select_recovery(case):
    container_id = case["id"]
    container = SimpleNamespace(id=container_id, name=case.get("live", ""))
    stalled = case["op"] == "stalled"
    monitor._UPGRADE_STATE_FILE = None
    monitor._UPGRADE_STATE.clear()
    monitor._UPGRADE_STATE[container_id] = monitor.UpgradeState(
        original_image_id=case.get("original"),
        target_image_id=case.get("target"),
        base_name=case.get("base"),
        status="in-progress" if stalled else "failed",
        started_at=NOW - timedelta(seconds=2),
    )

    def inspect(requested_id):
        assert requested_id == container_id
        if stalled and "live" not in case:
            raise monitor.DockerException("synthetic inspect failure")
        return container

    client = SimpleNamespace(containers=SimpleNamespace(get=inspect))
    with patch.object(monitor, "_atomic_write_json") as write:
        if stalled:
            clock = patch.object(monitor, "now_utc", return_value=NOW)
            orphans = patch.object(monitor, "_recover_orphaned_temp_containers")
            effect = patch.object(monitor, "_attempt_stalled_rollback", return_value=False)
            with clock, orphans, effect as rollback:
                settings = SimpleNamespace(upgrade_stall_timeout_seconds=1, state_file=None)
                monitor._recover_stalled_upgrades(client, settings, [], False)
                assert rollback.call_count == 1
                result = rollback.call_args.args[1]
        else:
            with patch.object(monitor, "current_image_id", return_value=case.get("current")):
                events = []
                monitor._reconcile_failed_upgrades(client, {}, events, True)
                if container_id in monitor._UPGRADE_STATE:
                    assert events == []
                    result = None
                else:
                    assert len(events) == 1
                    prefix = "Detected manual upgrade for "
                    suffix = "; clearing failed upgrade state"
                    assert events[0].startswith(prefix) and events[0].endswith(suffix)
                    result = events[0][len(prefix):-len(suffix)]
        write.assert_not_called()
    return result


def run_case(case):
    op = case["op"]
    if op == "parse":
        name = case["name"]
        return [encoded_name(name), monitor._strip_guerite_suffix(name)]
    if op == "format":
        return monitor._generate_recovery_name(
            case["base"], case["kind"], case["suffix"], case["count"], case["timestamp"]
        )
    if op in {"stalled", "manual"}:
        return select_recovery(case)
    if op == "paths":
        primary = case["primary"]
        with patch.object(monitor, "_atomic_write_json") as write:
            monitor._save_health_backoff(primary)
            monitor._save_known_containers(primary)
            monitor._save_upgrade_state(primary)
        return [call.args[0] for call in write.call_args_list]
    raise ValueError(f"unknown operation: {op}")


if __name__ == "__main__":
    cases = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))
    print(json.dumps([run_case(case) for case in cases]))
