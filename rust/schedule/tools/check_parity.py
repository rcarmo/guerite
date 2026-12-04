"""Generate and verify deterministic Python-vs-Rust schedule cases."""

from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from zoneinfo import ZoneInfo

CRATE = Path(__file__).resolve().parents[1]
REPOSITORY = CRATE.parents[1]
CASES = CRATE / "parity" / "cases.json"

sys.path.insert(0, str(REPOSITORY))
from guerite import monitor
from guerite.config import Settings


def instant(text: str) -> int:
    return int(datetime.fromisoformat(text).timestamp())


def clock(text: str, zone: str) -> dict[str, object]:
    return {"unix_seconds": instant(text), "timezone": zone}


def zoned(unix_seconds: int, zone_name: str, requested: str | None = None, fallback: bool = False) -> dict[str, object]:
    zone = ZoneInfo(zone_name)
    value = datetime.fromtimestamp(unix_seconds, timezone.utc).astimezone(zone)
    return {
        "requested_timezone": requested or zone_name,
        "timezone": zone_name,
        "fell_back_to_utc": fallback,
        "unix_seconds": unix_seconds,
        "iso8601": value.isoformat(),
    }


REQUESTS: list[dict[str, object]] = []


def add(request: dict[str, object]) -> None:
    REQUESTS.append(request)


def schedule_entries() -> list[dict[str, str]]:
    return [
        {"name": "worker", "label": "guerite.update", "expression": "0 12 * * *"},
        {"name": "api", "label": "guerite.restart", "expression": "30 12 * * * *"},
        {"name": "invalid", "label": "guerite.health_check", "expression": "bad cron"},
        {"name": "db", "label": "guerite.recreate", "expression": "15 12 * * 1-5"},
    ]


for expression, at, zone in [
    ("0 12 * * *", "2025-01-01T12:00:00+00:00", "UTC"),
    ("0 12 * * * 30", "2025-01-01T12:00:30+00:00", "UTC"),
    ("0 12 * JAN MON", "2025-01-06T12:00:00+00:00", "UTC"),
    ("@hourly", "2025-01-01T12:00:00+00:00", "UTC"),
    ("@daily", "2025-01-01T00:00:00+00:00", "UTC"),
    ("@weekly", "2025-01-05T00:00:00+00:00", "UTC"),
    ("@monthly", "2025-01-01T00:00:00+00:00", "UTC"),
    ("@yearly", "2025-01-01T00:00:00+00:00", "UTC"),
    ("@annually", "2025-01-01T00:00:00+00:00", "UTC"),
    ("@midnight", "2025-01-01T00:00:00+00:00", "UTC"),
    ("0 0 L * *", "2025-01-31T00:00:00+00:00", "UTC"),
    ("0 0 * * MON#2", "2025-01-13T00:00:00+00:00", "UTC"),
    ("0 0 15W * *", "2025-01-15T00:00:00+00:00", "UTC"),
    ("0 12 * * *", "2025-01-01T12:00:59+00:00", "UTC"),
    ("@daily", "2025-01-01T00:00:59+00:00", "UTC"),
    ("0 0 * * 5-1", "2025-01-04T00:00:00+00:00", "UTC"),
    ("1/2 * * * *", "2025-01-01T12:01:22+00:00", "UTC"),
    ("0 0 * * L5", "2025-01-31T00:00:00+00:00", "UTC"),
    ("0 0 * * 5L", "2025-01-31T00:00:00+00:00", "UTC"),
    ("0 0 * * LW", "2025-01-31T00:00:00+00:00", "UTC"),
    ("0 0 * * * 0 2025", "2025-01-01T00:00:00+00:00", "UTC"),
    ("0 0 * * * 0 2025", "2026-01-01T00:00:00+00:00", "UTC"),
    ("'", "2025-01-01T12:00:00+00:00", "UTC"),
    ("bad cron", "2025-01-01T12:00:00+00:00", "UTC"),
]:
    add({"op": "match", "expression": expression, "clock": clock(at, zone)})
add({"op": "match", "expression": None, "clock": clock("2025-01-01T12:00:00+00:00", "UTC")})

for expression, at, zone in [
    ("0 12 * * *", "2025-01-01T12:34:56+00:00", "UTC"),
    ("30 12 * * * *", "2025-01-01T12:34:56+00:00", "UTC"),
    ("30 2 * * *", "2024-03-09T12:00:00-05:00", "America/New_York"),
    ("30 1 * * *", "2024-11-02T12:00:00-04:00", "America/New_York"),
    ("30 1 * * *", "2024-10-26T12:00:00+01:00", "Europe/Lisbon"),
    ("@daily", "2025-01-01T12:00:00+00:00", "UTC"),
    ("@midnight", "2025-01-01T12:00:00+00:00", "UTC"),
    ("0 0 L * *", "2025-01-30T12:00:00+00:00", "UTC"),
    ("0 0 * * MON#2", "2025-01-01T12:00:00+00:00", "UTC"),
    ("30 1 * * *", "2024-11-03T01:45:00-04:00", "America/New_York"),
    ("15,45 1 * * *", "2024-11-03T01:50:00-04:00", "America/New_York"),
    ("15,45 1 * * *", "2024-11-03T01:20:00-04:00", "America/New_York"),
    ("30 2 * * *", "2024-03-10T01:30:00-05:00", "America/New_York"),
    ("0 2 * * * 0 2025", "2024-03-09T12:00:00-05:00", "America/New_York"),
    ("0 0 * * 5-1", "2025-01-01T00:00:00+00:00", "UTC"),
    ("1/2 * * * *", "2025-01-01T00:00:00+00:00", "UTC"),
    ("0 0 * * L5", "2025-01-01T00:00:00+00:00", "UTC"),
]:
    add({"op": "next", "expression": expression, "clock": clock(at, zone)})
add({"op": "next", "expression": "bad cron", "clock": clock("2025-01-01T12:00:00+00:00", "UTC")})

for zone in ["UTC", "America/New_York", "Europe/Lisbon", "Not/A_Timezone"]:
    add({"op": "clock", "unix_seconds": instant("2024-11-03T05:30:00+00:00"), "timezone": zone, "fallback": True})

reference = "2025-01-01T11:45:00+00:00"
settings = {"default_wakeup_seconds": 300, "summary_limit": 10}
add({"op": "wakeup", "entries": schedule_entries(), "clock": clock(reference, "UTC"), "settings": settings})
add({"op": "summary", "entries": schedule_entries(), "clock": clock(reference, "UTC"), "settings": settings})
add({"op": "wakeup", "entries": [{"name": "broken", "label": "custom", "expression": "bad"}], "clock": clock(reference, "UTC"), "settings": settings})

add({
    "op": "prune",
    "expression": "30 1 * * *",
    "clocks": [
        {"unix_seconds": 1730611800, "timezone": "America/New_York"},
        {"unix_seconds": 1730615400, "timezone": "America/New_York"},
    ],
    "next": {"unix_seconds": 1730615400, "timezone": "America/New_York"},
})

for expression in [None, "* * * * *", "0 12 * * *", "  [ '0 12 * * *' ]  ", "bad cron", "'"]:
    add({
        "op": "prune",
        "expression": expression,
        "clocks": [
            clock("2025-01-01T12:00:00+00:00", "UTC"),
            clock("2025-01-01T12:00:12+00:00", "UTC"),
            clock("2025-01-01T12:01:00+00:00", "UTC"),
        ],
        "next": clock("2025-01-01T12:34:56+00:00", "UTC"),
    })

add({
    "op": "prune",
    "expression": "0 12 * * *",
    "clocks": [
        clock("2025-01-01T12:00:12+00:00", "UTC"),
        clock("2025-01-01T12:00:59+00:00", "UTC"),
        clock("2025-01-01T12:01:00+00:00", "UTC"),
    ],
    "next": clock("2025-01-01T12:00:12+00:00", "UTC"),
})
add({
    "op": "prune",
    "expression": "@daily",
    "clocks": [
        clock("2025-01-01T00:00:59+00:00", "UTC"),
        clock("2025-01-02T00:00:01+00:00", "UTC"),
    ],
    "next": clock("2025-01-01T00:00:59+00:00", "UTC"),
})


def python_results(requests: list[dict[str, object]]) -> list[object]:
    results: list[object] = []
    for request in requests:
        operation = request["op"]
        request_clock = request.get("clock")
        if request_clock:
            unix = int(request_clock["unix_seconds"])
            zone = str(request_clock["timezone"])
            reference_time = datetime.fromtimestamp(unix, timezone.utc).astimezone(ZoneInfo(zone))
        if operation == "clock":
            try:
                zone_name = str(request["timezone"])
                ZoneInfo(zone_name)
                result = {"ok": zoned(int(request["unix_seconds"]), zone_name)}
            except (KeyError, ValueError, OverflowError):
                result = {"ok": zoned(int(request["unix_seconds"]), "UTC", str(request["timezone"]), True)}
            results.append(result)
        elif operation == "match":
            container = SimpleNamespace(name="case", labels={})
            expression = request["expression"]
            if expression is not None:
                container.labels["label"] = expression
            results.append({"matches": monitor._cron_matches(container, "label", reference_time)})
        elif operation == "next":
            settings = Settings(prune_cron=request["expression"])
            previous = monitor._PRUNE_CRON_INVALID
            monitor._PRUNE_CRON_INVALID = False
            try:
                value = monitor.next_prune_time(settings, reference_time)
                results.append({"ok": None if value is None else zoned(int(value.timestamp()), zone)})
            finally:
                monitor._PRUNE_CRON_INVALID = previous
        elif operation in {"wakeup", "summary"}:
            entries = request["entries"]
            containers = [
                SimpleNamespace(
                    name=entry["name"],
                    labels={entry["label"]: entry["expression"]},
                )
                for entry in entries
            ]
            settings = Settings()
            if operation == "wakeup":
                value, name, label = monitor.next_wakeup(containers, settings, reference=reference_time)
                results.append({
                    "clock": zoned(int(value.timestamp()), zone),
                    "name": name,
                    "label": label,
                })
            else:
                lines = monitor.schedule_summary(containers, settings, reference=reference_time)
                # Recompute the neutral clocks from the same schedule, preserving source order.
                from croniter import croniter
                events = []
                for container in containers:
                    for entry in entries:
                        if entry["name"] != container.name:
                            continue
                        try:
                            iterator = croniter(entry["expression"], reference_time, ret_type=datetime)
                            events.append((iterator.get_next(datetime), entry))
                        except (ValueError, KeyError):
                            pass
                events.sort(key=lambda item: item[0])
                results.append([
                    {
                        "rendered": rendered,
                        "clock": zoned(int(next_time.timestamp()), zone),
                        "name": entry["name"],
                        "label": entry["label"],
                    }
                    for rendered, (next_time, entry) in zip(lines, events[:10])
                ])
        elif operation == "prune":
            monitor._PRUNE_CRON_INVALID = False
            monitor._LAST_PRUNE = None
            settings = Settings(prune_cron=request["expression"])
            due = []
            for item in request["clocks"]:
                timestamp = datetime.fromtimestamp(int(item["unix_seconds"]), timezone.utc).astimezone(ZoneInfo(item["timezone"]))
                due.append({"due": monitor._prune_due(settings, timestamp), "invalid": monitor._PRUNE_CRON_INVALID})
            if request["next"] is None:
                next_value = None
            else:
                next_clock = request["next"]
                next_reference = datetime.fromtimestamp(int(next_clock["unix_seconds"]), timezone.utc).astimezone(ZoneInfo(next_clock["timezone"]))
                next_time = monitor.next_prune_time(settings, next_reference)
                next_value = None if next_time is None else zoned(int(next_time.timestamp()), next_clock["timezone"])
            results.append({
                "due": due,
                "state": {
                    "last_tick_wall_seconds": None if monitor._LAST_PRUNE is None else int(monitor._LAST_PRUNE.replace(tzinfo=timezone.utc).timestamp()),
                    "invalid": monitor._PRUNE_CRON_INVALID,
                },
                "next": next_value,
            })
    return results


def cargo_binary() -> Path:
    cargo = os.environ.get("CARGO") or shutil.which("cargo") or str(Path.home() / ".cargo/bin/cargo")
    completed = subprocess.run(
        [cargo, "build", "--locked", "--example", "schedule_json", "--message-format=json-render-diagnostics"],
        cwd=CRATE,
        env=os.environ,
        check=True,
        stdout=subprocess.PIPE,
        text=True,
    )
    executables = []
    for line in completed.stdout.splitlines():
        message = json.loads(line)
        if message.get("reason") == "compiler-artifact" and message.get("target", {}).get("name") == "schedule_json" and message.get("executable"):
            executables.append(Path(message["executable"]))
    if len(executables) != 1:
        raise SystemExit(f"Cargo reported {len(executables)} schedule_json executables")
    return executables[0]


def same_json(actual: object, expected: object) -> bool:
    return json.dumps(actual, sort_keys=True) == json.dumps(expected, sort_keys=True)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--update",
        action="store_true",
        help="replace tracked parity/cases.json with freshly generated Python results",
    )
    args = parser.parse_args(argv)

    if args.update:
        requests = REQUESTS
        expected = python_results(requests)
    else:
        tracked = json.loads(CASES.read_text(encoding="utf-8"))
        requests = tracked["requests"]
        expected = python_results(requests)
        if not same_json(expected, tracked["expected"]):
            raise SystemExit("tracked Python oracle results no longer match the pinned croniter")

    binary = cargo_binary()
    completed = subprocess.run(
        [binary],
        cwd=CRATE,
        env={key: value for key, value in os.environ.items() if key not in {"DOCKER_HOST"}},
        input=json.dumps(requests),
        check=True,
        stdout=subprocess.PIPE,
        text=True,
    )
    actual = json.loads(completed.stdout)
    if not isinstance(actual, list) or len(actual) != len(expected):
        raise SystemExit("Rust output must be an array with one record per Python case")
    for index, (left, right) in enumerate(zip(actual, expected)):
        if not same_json(left, right):
            raise SystemExit(
                f"case {index} mismatch ({requests[index]['op']}):\nRust: {left}\nPython: {right}"
            )
    if args.update:
        exported = {"requests": requests, "expected": expected}
        CASES.parent.mkdir(parents=True, exist_ok=True)
        CASES.write_text(
            json.dumps(exported, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
        )
    print(f"schedule parity OK ({len(expected)} cases)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
