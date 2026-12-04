#!/usr/bin/env python3
"""Compare pure monitor policy decisions with real Python Guerite functions."""

import importlib.util
import json
import os
import subprocess
import sys
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import Mock, patch

if __package__:
    from .check_parity import REPOSITORY, build_example
else:
    from check_parity import REPOSITORY, build_example

VENV_PYTHON = REPOSITORY / ".venv" / "bin" / "python"
REEXEC_GUARD = "GUERITE_NATIVE_PARITY_REEXEC"
if importlib.util.find_spec("croniter") is None:
    if os.environ.get(REEXEC_GUARD) == "1":
        raise SystemExit(
            "Python oracle dependencies are still unavailable after venv re-exec; "
            "run `make deps PYTHON=.venv/bin/python` in the Guerite checkout"
        )
    if not VENV_PYTHON.is_file():
        raise SystemExit(
            "Python oracle dependencies are unavailable and .venv is missing; "
            "run `python3 -m venv .venv && .venv/bin/pip install -e '.[dev]'`"
        )
    environment = os.environ.copy()
    environment[REEXEC_GUARD] = "1"
    os.execve(str(VENV_PYTHON), [str(VENV_PYTHON), *sys.argv], environment)

sys.path.insert(0, str(REPOSITORY))
from docker.errors import DockerException

from guerite import monitor
from guerite.__main__ import is_monitored_event
from guerite.config import Settings

PILOT_PACKAGE = REPOSITORY / "rust" / "is-monitored-event-rs" / "python"
pilot_is_monitored_event = None
pilot_binary = next(
    PILOT_PACKAGE.joinpath("is_monitored_event_rs").glob("_native*.so"), None
)
if pilot_binary is not None:
    sys.path.insert(0, str(PILOT_PACKAGE))
    from is_monitored_event_rs import is_monitored_event as pilot_is_monitored_event
else:
    print(
        "pilot unavailable (ignored PyO3 binary not built); checking native event policy against Python oracle only",
        file=sys.stderr,
    )


def view_container(value: dict) -> SimpleNamespace:
    links = value.get("links") or []
    common = {
        "id": value.get("id", ""),
        "name": value.get("name", ""),
        "labels": value.get("labels", {}),
        "image": SimpleNamespace(
            id=value.get("image_id"),
            tags=value.get("image_tags", []),
        ),
    }
    class Attrs(dict):
        def get(self, key, default=None):
            if key == "State" and value.get("running_inspection_failed"):
                raise DockerException("state inspect failed")
            return super().get(key, default)

    return SimpleNamespace(
        **common,
        attrs=Attrs(
            {
                "Config": {
                    "Image": value.get("config_image"),
                },
                "HostConfig": {"Links": links},
                "State": {
                    "Health": {"Status": value.get("health_status")}
                    if value.get("health_status") is not None
                    else {},
                    "StartedAt": value.get("started_at"),
                    "Running": value.get("running"),
                },
            }
        ),
    )


def settings_for(request: dict) -> Settings:
    settings = Settings()
    for key in ("monitor_only", "no_pull", "no_restart"):
        if key in request:
            object.__setattr__(settings, key, request[key])
    return settings


def python_result(request: dict):
    operation = request["op"]
    if operation == "modes":
        settings = settings_for(request)
        return monitor._resolve_container_modes(
            view_container({"labels": request.get("labels", {})}), settings
        )
    if operation == "action-gates":
        now = datetime.fromtimestamp(request["now_us"] / 1_000_000, timezone.utc)
        base = "parity-container"
        monitor._IN_FLIGHT.clear()
        monitor._LAST_ACTION.clear()
        monitor._RESTART_BACKOFF.clear()
        if request.get("in_flight"):
            monitor._IN_FLIGHT.add(base)
        if request.get("last_action_us") is not None:
            monitor._LAST_ACTION[base] = datetime.fromtimestamp(
                request["last_action_us"] / 1_000_000, timezone.utc
            )
        container_id = "sha256:parity"
        if request.get("next_allowed_us") is not None:
            monitor._RESTART_BACKOFF[container_id] = datetime.fromtimestamp(
                request["next_allowed_us"] / 1_000_000, timezone.utc
            )
        settings = Settings()
        object.__setattr__(
            settings, "action_cooldown_seconds", request["cooldown_us"] / 1_000_000
        )
        try:
            return {
                "action": monitor._action_allowed(base, now, settings),
                "backoff": monitor._restart_allowed(container_id, base, now, settings),
            }
        finally:
            monitor._IN_FLIGHT.clear()
            monitor._LAST_ACTION.clear()
            monitor._RESTART_BACKOFF.clear()
    if operation == "images":
        container = view_container(request["container"])
        class ContainerImage:
            @property
            def id(self):
                if request.get("current_inspect_error"):
                    raise DockerException("container image inspect failed")
                return request.get("current_id")

        class PulledImage:
            @property
            def id(self):
                if request.get("pulled_inspect_error"):
                    raise DockerException("pulled image inspect failed")
                return request.get("pulled_id")

        return {
            "short_id": monitor._short_id(request.get("id")),
            "reference": monitor.get_image_reference(container),
            "display": monitor._image_display_name(
                container,
                request.get("image_ref"),
                request.get("image_id"),
            ),
            "needs_update": monitor.needs_update(
                SimpleNamespace(name="parity-image", image=ContainerImage()),
                PulledImage(),
            ),
            "inspect_error": bool(
                request.get("current_inspect_error")
                or request.get("pulled_inspect_error")
            ),
            "base_name": monitor._base_name(container),
        }
    if operation == "cron":
        return monitor._clean_cron_expression(request.get("value"))
    if operation == "dependencies":
        container = view_container(request["container"])
        labels = monitor._label_dependencies(container, Settings())
        links = monitor._link_targets(container)
        monitored = [container]
        monitored.extend(view_container(item) for item in request["monitored"])
        pull = Mock(return_value=SimpleNamespace(id="sha256:same"))

        def scheduled(container_value, label_key, _timestamp):
            return container_value is container and label_key == Settings().update_label

        with (
            patch.object(monitor, "_ensure_health_backoff_loaded"),
            patch.object(monitor, "_ensure_upgrade_state_loaded"),
            patch.object(monitor, "_ensure_known_containers_loaded"),
            patch.object(monitor, "_track_new_containers"),
            patch.object(monitor, "_recover_stalled_upgrades"),
            patch.object(monitor, "_check_for_manual_intervention"),
            patch.object(monitor, "_reconcile_failed_upgrades"),
            patch.object(monitor, "_cron_matches", side_effect=scheduled),
            patch.object(monitor, "get_image_reference", return_value="repo/app:test"),
            patch.object(monitor, "pull_image", pull),
            patch.object(monitor, "needs_update", return_value=False),
            patch.object(monitor, "_prune_due", return_value=False),
            patch.object(monitor, "_action_allowed", return_value=True),
        ):
            monitor.run_once(
                Mock(),
                Settings(),
                timestamp=datetime(2025, 1, 1, tzinfo=timezone.utc),
                containers=monitored,
            )
        return {"label": sorted(labels), "links": sorted(links), "ready": pull.called}
    if operation == "toposort":
        return monitor._toposort(
            set(request["names"]),
            {key: set(value) for key, value in request["dependencies"].items()},
        )
    if operation == "order":
        settings = Settings()
        containers = [view_container(value) for value in request["containers"]]
        return [item.name for item in monitor._order_by_compose(containers, settings)]
    if operation == "health":
        container = view_container(
            {"health_status": request.get("status"), "started_at": request.get("started_at")}
        )
        status = request.get("status")
        return {
            "class": (
                "unknown"
                if status is None
                else "healthy"
                if status.lower() == "healthy"
                else "starting"
                if status.lower() == "starting"
                else "unhealthy"
            ),
            "unhealthy": monitor._is_unhealthy(container),
            "started_recently": monitor._started_recently(
                container,
                datetime.fromisoformat(request["now"]),
                request["grace"],
            ),
        }
    if operation == "suffix":
        return monitor._strip_guerite_suffix(request["name"])
    if operation == "event":
        return is_monitored_event(request["event"], Settings())
    raise AssertionError(f"unknown parity operation: {operation}")


CASES = [
    {
        "op": "modes",
        "labels": {
            "guerite.monitor_only": " YeS ",
            "guerite.no_pull": "not-a-bool",
            "guerite.no_restart": "false",
        },
        "monitor_only": False,
        "no_pull": True,
        "no_restart": False,
    },
    {"op": "modes", "labels": {"guerite.no_pull": "0"}, "no_pull": True},
    {
        "op": "action-gates",
        "in_flight": False,
        "last_action_us": 100_000_001,
        "next_allowed_us": 100_050_001,
        "now_us": 100_050_000,
        "cooldown_us": 60_000,
    },
    {
        "op": "action-gates",
        "in_flight": True,
        "last_action_us": 1,
        "next_allowed_us": 100_000_000,
        "now_us": 100_000_000,
        "cooldown_us": 60_000_000,
    },
    {
        "op": "images",
        "id": "sha256:1234567890abcdef",
        "container": {
            "name": "api-guerite-old-deadbeef",
            "image_id": "sha256:old",
            "image_tags": ["repo/api:v2"],
            "config_image": "repo/api:config",
        },
        "current_id": "sha256:old",
        "pulled_id": "sha256:new",
        "image_id": "sha256:display",
    },
    {
        "op": "images",
        "container": {"name": "", "image_tags": [], "config_image": "sha256:digest"},
        "id": None,
        "current_id": None,
        "pulled_id": "sha256:new",
    },
    {
        "op": "images",
        "container": {"name": "api", "image_tags": [], "config_image": ""},
        "id": "",
        "image_id": "",
        "current_id": "sha256:old",
        "pulled_id": "sha256:new",
        "current_inspect_error": True,
    },
    {"op": "cron", "value": " [ ' 0 3 * * * ' ] "},
    {"op": "cron", "value": " [ ] "},
    {"op": "cron", "value": None},
    {"op": "cron", "value": "'"},
    {
        "op": "dependencies",
        "container": {
            "name": "api",
            "labels": {"guerite.depends_on": "db, cache-guerite-new-face"},
            "links": ["/db:database", "invalid", "/cache:cache"],
        },
        "monitored": [
            {"name": "db", "running": True},
            {"name": "cache", "running": False},
        ],
    },
    {
        "op": "dependencies",
        "container": {"labels": {"guerite.depends_on": " , "}, "links": []},
        "monitored": [],
    },
    {
        "op": "dependencies",
        "container": {
            "name": "api",
            "labels": {"guerite.depends_on": "external"},
            "links": None,
        },
        "monitored": [],
    },
    {
        "op": "dependencies",
        "container": {
            "name": "api",
            "labels": {"guerite.depends_on": "db"},
        },
        "monitored": [{"name": "db", "running_inspection_failed": True}],
    },
    {
        "op": "toposort",
        "names": ["db", "cache", "api"],
        "dependencies": {"api": ["db", "cache"], "cache": ["db"], "db": []},
    },
    {"op": "toposort", "names": ["a", "b"], "dependencies": {"a": ["b"], "b": ["a"]}},
    {
        "op": "order",
        "containers": [
            {
                "name": "api",
                "labels": {
                    "guerite.depends_on": "db",
                    "com.docker.compose.project": "stack",
                },
            },
            {
                "name": "db",
                "labels": {"com.docker.compose.project": "stack"},
            },
            {"name": "solo", "labels": {}},
        ],
    },
    {
        "op": "health",
        "status": "STARTING",
        "started_at": "2025-01-01T00:00:00.123456789Z",
        "now": "2025-01-01T00:00:09+00:00",
        "grace": 10,
    },
    {
        "op": "health",
        "status": "healthy",
        "started_at": "2025-01-01T00:00:00.0000009Z",
        "now": "2025-01-01T00:00:00Z",
        "grace": 0,
    },
    {
        "op": "health",
        "status": "unhealthy",
        "started_at": "not-a-timestamp",
        "now": "2025-01-01T00:00:09Z",
        "grace": 10,
    },
    {
        "op": "health",
        "status": "starting",
        "started_at": "+025-01-01T00:00:00Z",
        "now": "2025-01-01T00:00:01Z",
        "grace": 10,
    },
    {
        "op": "health",
        "status": "starting",
        "started_at": "2025--1-01T00:00:00Z",
        "now": "2025-01-01T00:00:01Z",
        "grace": 10,
    },
    {"op": "suffix", "name": "app-guerite-old-deadbeef-guerite-new-12345678"},
    {
        "op": "suffix",
        "name": "app-guerite-old-abc-guerite-new-def-1700000000-2",
    },
    {"op": "suffix", "name": "app-guerite-unknown-deadbeef"},
    {
        "op": "event",
        "event": {"Type": "container", "Action": "start", "Actor": {"Attributes": {"guerite.update": "*"}}},
    },
    {
        "op": "event",
        "event": {"Type": "container", "Action": "exec", "Actor": {"Attributes": {"guerite.update": "*"}}},
    },
    {"op": "event", "event": {"Type": "image", "Action": "start", "Actor": {"Attributes": {"guerite.update": "*"}}}},
]


def equivalent_topology(expected: list[str], actual: object, request: dict) -> bool:
    if not isinstance(actual, list) or not all(isinstance(name, str) for name in actual):
        return False
    if sorted(expected) != sorted(actual):
        return False
    dependencies = {key: set(value) for key, value in request["dependencies"].items()}
    positions = {name: index for index, name in enumerate(actual)}
    return all(
        positions[dependency] < positions[name]
        for name, values in dependencies.items()
        for dependency in values
        if name in positions and dependency in positions
    )


def verify_probe_rejects_malformed(binary) -> None:
    completed = subprocess.run(
        [binary],
        check=False,
        cwd=REPOSITORY,
        input='{"op":"images","container":{"links":42}}\n',
        text=True,
        capture_output=True,
    )
    if completed.returncode != 2 or "invalid container fixture" not in completed.stderr:
        raise SystemExit("policy probe swallowed a malformed typed container fixture")


def main() -> int:
    binary = build_example("policy_probe")
    verify_probe_rejects_malformed(binary)
    payload = "".join(json.dumps(request) + "\n" for request in CASES)
    environment = os.environ.copy()
    completed = subprocess.run(
        [binary],
        check=True,
        cwd=REPOSITORY,
        env=environment,
        input=payload,
        text=True,
        capture_output=True,
    )
    actual = [json.loads(line) for line in completed.stdout.splitlines()]
    if len(actual) != len(CASES):
        raise SystemExit(f"expected {len(CASES)} Rust records, got {len(actual)}")

    for request, rust_result in zip(CASES, actual, strict=True):
        python = python_result(request)
        # Python considers bool a subtype of int; Rust JSON must keep the distinction.
        same = json.dumps(python, sort_keys=True) == json.dumps(rust_result, sort_keys=True)
        if request["op"] == "event" and pilot_is_monitored_event is not None:
            pilot = pilot_is_monitored_event(request["event"], Settings())
            if pilot != python:
                print(f"FAIL event pilot: Python={python!r}, pilot={pilot!r}")
                return 1
        if request["op"] == "toposort" and not same:
            same = equivalent_topology(python, rust_result, request)
            # Python's cycle fallback is sorted and must remain exact.
            if same and any(
                request["dependencies"].get(name, []) and name in values
                for name, values in request["dependencies"].items()
            ):
                same = python == rust_result
        if not same:
            print(f"FAIL {request['op']}: Python={python!r}, Rust={rust_result!r}")
            return 1
        print(f"{request['op']}: parity OK")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
