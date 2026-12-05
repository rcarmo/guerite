#!/usr/bin/env python3
"""Reusable private Docker Engine and notification transcript harness."""

from __future__ import annotations

import argparse
import collections
import copy
import hashlib
import json
import os
import pathlib
import re
import shutil
import signal
import socket
import socketserver
import subprocess
import tempfile
import threading
import time
import urllib.parse
from collections.abc import Iterable
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

API_VERSION = "1.45"
VERSION_PREFIX = re.compile(r"^/v\d+\.\d+")
DEFAULT_REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
SUPPORTED_API_VERSION = "1.45"
PROVENANCE_SCHEMA = "guerite-scenarios-v3"
ORACLE_ROLE = "oracle"
CANDIDATE_ROLE = "candidate"
REQUIRED_EXPECTATIONS = {
    "expected_reads",
    "expected_mutations",
    "expected_mutation_requests",
    "expected_notifications",
    "expected_model",
    "expected_state_files",
}
ALLOWED_SKIPPED_COVERAGE = {"reads", "notifications", "model", "state_files"}

ALLOWED_SCENARIO_ENVIRONMENT = {
    "GUERITE_DOCKER_CONNECT_RETRIES",
    "GUERITE_NOTIFICATIONS",
    "GUERITE_TZ",
    "GUERITE_UPDATE_LABEL",
    "GUERITE_RESTART_LABEL",
    "GUERITE_RECREATE_LABEL",
    "GUERITE_HEALTH_CHECK_LABEL",
    "GUERITE_HEALTH_CHECK_BACKOFF_SECONDS",
    "GUERITE_HEALTH_CHECK_TIMEOUT_SECONDS",
    "GUERITE_PRUNE_TIMEOUT_SECONDS",
    "GUERITE_DRY_RUN",
    "GUERITE_MONITOR_ONLY",
    "GUERITE_NO_PULL",
    "GUERITE_NO_RESTART",
    "GUERITE_MONITOR_ONLY_LABEL",
    "GUERITE_NO_PULL_LABEL",
    "GUERITE_NO_RESTART_LABEL",
    "GUERITE_SCOPE",
    "GUERITE_SCOPE_LABEL",
    "GUERITE_INCLUDE_CONTAINERS",
    "GUERITE_EXCLUDE_CONTAINERS",
    "GUERITE_ROLLING_RESTART",
    "GUERITE_STOP_TIMEOUT_SECONDS",
    "GUERITE_HOOK_TIMEOUT_SECONDS",
    "GUERITE_RESTART_RETRY_LIMIT",
    "GUERITE_ACTION_COOLDOWN_SECONDS",
    "GUERITE_LOG_LEVEL",
    "GUERITE_HTTP_API",
    "GUERITE_HTTP_API_HOST",
    "GUERITE_HTTP_API_PORT",
}
PROHIBITED_ENVIRONMENT_MARKERS = (
    "TOKEN",
    "PASSWORD",
    "SECRET",
    "CREDENTIAL",
    "PROXY",
    "CERT_PATH",
    "TLS_VERIFY",
)


def _canonical_path(raw_path: str) -> tuple[str, dict[str, str]]:
    parsed = urllib.parse.urlsplit(raw_path)
    version_match = VERSION_PREFIX.match(parsed.path)
    if version_match and version_match.group()[2:] != SUPPORTED_API_VERSION:
        raise ValueError(f"unsupported Docker API version {version_match.group()[2:]}")
    path = VERSION_PREFIX.sub("", parsed.path) or "/"
    query = urllib.parse.parse_qs(parsed.query, keep_blank_values=True)
    if any(len(values) != 1 for values in query.values()):
        raise ValueError("duplicate Docker query parameter")
    return path, {key: values[0] for key, values in query.items()}


def _bool_query(query: dict[str, str], key: str, default: bool = False) -> bool:
    value = query.get(key)
    if value is None:
        return default
    normalized = value.lower()
    if normalized in {"1", "true"}:
        return True
    if normalized in {"0", "false"}:
        return False
    raise ValueError(f"invalid boolean query {key}={value!r}")


def _json_bytes(value: Any) -> bytes:
    return json.dumps(value, separators=(",", ":"), sort_keys=True).encode()


def _stable_json(value: Any) -> str:
    return json.dumps(value, indent=2, sort_keys=True) + "\n"


def _sanitize_fixture_value(value: Any, key: str = "") -> Any:
    sensitive = any(
        marker in key.upper()
        for marker in (
            "TOKEN",
            "PASSWORD",
            "SECRET",
            "CREDENTIAL",
            "AUTH",
            "PROXY",
            "CERT",
        )
    )
    if key.casefold() == "env":
        return ["<redacted>"] if isinstance(value, list) else "<redacted>"
    if sensitive and value is not None:
        return "<redacted>"
    if isinstance(value, dict):
        return {
            str(item_key): _sanitize_fixture_value(item_value, str(item_key))
            for item_key, item_value in value.items()
        }
    if isinstance(value, list):
        return [_sanitize_fixture_value(item) for item in value]
    return value


@dataclass
class EngineModel:
    containers: dict[str, dict[str, Any]]
    images: dict[str, dict[str, Any]]
    events: list[dict[str, Any]] = field(default_factory=list)

    @classmethod
    def from_spec(cls, spec: dict[str, Any]) -> EngineModel:
        containers = {}
        for item in spec.get("containers", []):
            container = copy.deepcopy(item)
            container_id = str(container["id"])
            container.setdefault("name", container_id)
            container.setdefault("image", "example.invalid/image:latest")
            container.setdefault("image_id", "sha256:old")
            container.setdefault("labels", {})
            container.setdefault("state", "running")
            containers[container_id] = container
        images = {}
        for item in spec.get("images", []):
            image = copy.deepcopy(item)
            images[str(image["id"])] = image
        for container in containers.values():
            images.setdefault(
                str(container["image_id"]),
                {
                    "id": str(container["image_id"]),
                    "tags": [str(container["image"])],
                },
            )
        return cls(containers, images, copy.deepcopy(spec.get("events", [])))

    def list_summary(self) -> list[dict[str, Any]]:
        return [self.summary(container) for container in self.containers.values()]

    def summary(self, container: dict[str, Any]) -> dict[str, Any]:
        image_id = str(container["image_id"])
        return {
            "Id": str(container["id"]),
            "Names": ["/" + str(container["name"])],
            "Image": str(container["image"]),
            "ImageID": image_id,
            "Command": "test-command",
            "Created": 1_700_000_000,
            "State": str(container["state"]),
            "Status": "Up 1 minute"
            if container["state"] == "running"
            else "Exited (0)",
            "Ports": [],
            "Labels": copy.deepcopy(container.get("labels", {})),
            "Mounts": [],
            "NetworkSettings": {"Networks": {}},
            "HostConfig": {"NetworkMode": "default"},
        }

    def inspect_container(self, container_id: str) -> dict[str, Any]:
        container = self.containers[container_id]
        running = container["state"] == "running"
        healthcheck = container.get("healthcheck")
        labels = copy.deepcopy(container.get("labels", {}))
        config: dict[str, Any] = {
            "Image": container["image"],
            "Labels": labels,
            "Env": copy.deepcopy(container.get("env", [])),
            "Cmd": copy.deepcopy(container.get("command", ["test-command"])),
            "Entrypoint": copy.deepcopy(container.get("entrypoint")),
            "WorkingDir": container.get("working_dir", ""),
            "User": container.get("user", ""),
            "Hostname": container["name"],
            "Domainname": "",
            "ExposedPorts": {},
            "Volumes": None,
            "StopSignal": "SIGTERM",
            "OpenStdin": False,
            "Tty": False,
            "AttachStdin": False,
            "AttachStdout": True,
            "AttachStderr": True,
            "Healthcheck": copy.deepcopy(healthcheck),
        }
        mounts = copy.deepcopy(container.get("mounts", []))
        networks = copy.deepcopy(container.get("networks", {}))
        host_config = {
            "NetworkMode": "default",
            "PortBindings": {},
            "Binds": None,
            "Links": [],
            "Tmpfs": {},
            "RestartPolicy": {"Name": "no"},
            "Privileged": False,
            "ReadonlyRootfs": False,
            "CapAdd": None,
            "CapDrop": None,
            "Devices": [],
            "Dns": [],
            "DnsOptions": [],
            "DnsSearch": [],
            "ExtraHosts": [],
            "GroupAdd": [],
            "SecurityOpt": [],
            "ShmSize": 0,
            "LogConfig": {"Type": "json-file", "Config": {}},
        }
        host_config.update(copy.deepcopy(container.get("host_config", {})))
        return {
            "Id": str(container["id"]),
            "Name": "/" + str(container["name"]),
            "Image": container["image_id"],
            "Created": "2023-01-01T00:00:00Z",
            "State": {
                "Status": container["state"],
                "Running": running,
                "Paused": False,
                "Restarting": False,
                "OOMKilled": False,
                "Dead": False,
                "Pid": 42 if running else 0,
                "ExitCode": 0,
                "StartedAt": "2025-01-01T00:00:00.000000000Z",
                "FinishedAt": "0001-01-01T00:00:00Z",
                "Health": copy.deepcopy(container.get("health", {"Status": ""})),
            },
            "Config": config,
            "HostConfig": host_config,
            "Mounts": mounts,
            "NetworkSettings": {"Networks": networks, "Ports": {}},
        }

    def inspect_image(self, image_ref: str) -> dict[str, Any]:
        image = self._find_image(image_ref)
        return {
            "Id": image["id"],
            "RepoTags": copy.deepcopy(image.get("tags", [])),
            "RepoDigests": copy.deepcopy(image.get("digests", [])),
            "Config": {},
            "ContainerConfig": {},
            "Architecture": "amd64",
            "Os": "linux",
            "Size": image.get("size", 1),
        }

    def _find_image(self, image_ref: str) -> dict[str, Any]:
        if image_ref in self.images:
            return self.images[image_ref]
        for image in self.images.values():
            if image_ref in image.get("tags", []):
                return image
        raise KeyError(image_ref)

    def public_snapshot(self) -> dict[str, Any]:
        return {
            "containers": [
                {
                    key: copy.deepcopy(value)
                    for key, value in container.items()
                    if key
                    in {
                        "id",
                        "name",
                        "image",
                        "image_id",
                        "labels",
                        "state",
                    }
                }
                for container in sorted(
                    self.containers.values(), key=lambda item: item["id"]
                )
            ],
            "images": [
                {"id": image["id"], "tags": copy.deepcopy(image.get("tags", []))}
                for image in sorted(self.images.values(), key=lambda item: item["id"])
            ],
        }


class ThreadingUnixServer(socketserver.ThreadingMixIn, socketserver.UnixStreamServer):
    daemon_threads = True
    allow_reuse_address = True


class Transcript:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.reads: list[str] = []
        self.mutations: list[str] = []
        self.mutation_requests: list[dict[str, Any]] = []
        self.rejected_mutations: list[dict[str, Any]] = []
        self.notifications: list[dict[str, Any]] = []
        self.errors: list[str] = []

    def add_read(self, operation: str) -> None:
        with self._lock:
            self.reads.append(operation)

    def add_mutation(self, operation: str, request: dict[str, Any]) -> None:
        with self._lock:
            self.mutations.append(operation)
            self.mutation_requests.append(copy.deepcopy(request))

    def reject_mutation(
        self, operation: str, request: dict[str, Any], reason: str, expected: Any = None
    ) -> None:
        with self._lock:
            self.rejected_mutations.append(
                {
                    "operation": operation,
                    "request": _sanitize_fixture_value(request),
                    "reason": reason,
                    "expected": _sanitize_fixture_value(expected),
                }
            )

    def add_notification(self, value: dict[str, Any]) -> None:
        with self._lock:
            self.notifications.append(value)

    def add_error(self, value: str) -> None:
        with self._lock:
            self.errors.append(value)

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {
                "reads": list(self.reads),
                "mutations": list(self.mutations),
                "mutation_requests": copy.deepcopy(self.mutation_requests),
                "rejected_mutations": copy.deepcopy(self.rejected_mutations),
                "notifications": copy.deepcopy(self.notifications),
                "errors": list(self.errors),
            }


class FakeEngine:
    def __init__(self, spec: dict[str, Any], socket_path: pathlib.Path) -> None:
        self.spec = copy.deepcopy(spec)
        self.model = EngineModel.from_spec(spec)
        self.socket_path = socket_path
        self.transcript = Transcript()
        self.expected_mutations = list(spec.get("expected_mutations", []))
        self.expected_mutation_requests = list(
            spec.get("expected_mutation_requests", [])
        )
        if len(self.expected_mutation_requests) != len(self.expected_mutations):
            raise ValueError(
                "expected_mutation_requests must have exactly one entry for each mutation"
            )
        self.failures = copy.deepcopy(spec.get("inject_failures", {}))
        self.next_id = 1
        self.server: ThreadingUnixServer | None = None
        self.thread: threading.Thread | None = None

    def __enter__(self) -> FakeEngine:  # noqa: PYI034
        handler = self._handler_type()
        self.server = ThreadingUnixServer(str(self.socket_path), handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        return self

    def __exit__(self, *_args: object) -> None:
        if self.server is not None:
            self.server.shutdown()
            self.server.server_close()
        if self.thread is not None:
            self.thread.join(timeout=5)
        self.socket_path.unlink(missing_ok=True)

    def _handler_type(self):
        engine = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"
            server_version = "GueriteFakeEngine/1"

            def log_message(self, _format: str, *_args: object) -> None:
                return

            def do_GET(self) -> None:
                engine.handle_get(self)

            def do_POST(self) -> None:
                engine.handle_post(self)

            def do_DELETE(self) -> None:
                engine.handle_delete(self)

        return Handler

    def _respond(
        self,
        handler: BaseHTTPRequestHandler,
        status: int,
        value: Any = None,
        *,
        content_type: str = "application/json",
    ) -> None:
        body = (
            value
            if isinstance(value, bytes)
            else _json_bytes(value)
            if value is not None
            else b""
        )
        handler.send_response(status)
        handler.send_header("Content-Type", content_type)
        handler.send_header("Content-Length", str(len(body)))
        handler.send_header("Connection", "close")
        handler.end_headers()
        if body:
            handler.wfile.write(body)
        handler.close_connection = True

    def _body(self, handler: BaseHTTPRequestHandler) -> bytes:
        length = int(handler.headers.get("Content-Length", "0"))
        return handler.rfile.read(length) if length else b""

    def _unexpected(self, handler: BaseHTTPRequestHandler, operation: str) -> None:
        message = f"unexpected request: {handler.command} {operation}"
        self.transcript.add_error(message)
        self._respond(handler, 500, {"message": message})

    def _mutation_allowed(self, operation: str, request: dict[str, Any]) -> bool:
        index = len(self.transcript.mutations)
        if index >= len(self.expected_mutations):
            reason = f"unexpected mutation: {operation}"
            self.transcript.add_error(reason)
            self.transcript.reject_mutation(operation, request, reason)
            return False
        expected = self.expected_mutations[index]
        if expected != operation:
            reason = f"mutation mismatch at {index}: expected {expected!r}, got {operation!r}"
            self.transcript.add_error(reason)
            self.transcript.reject_mutation(operation, request, reason, expected)
            return False
        expected_request = self.expected_mutation_requests[index]
        if _normalize_protocol_mutation_request(
            operation, request
        ) != _normalize_protocol_mutation_request(operation, expected_request):
            reason = f"mutation request mismatch at {index} for {operation}"
            self.transcript.add_error(reason)
            self.transcript.reject_mutation(
                operation, request, reason, expected_request
            )
            return False
        self.transcript.add_mutation(operation, request)
        return True

    def _injected(self, operation: str) -> tuple[int, dict[str, Any]] | None:
        failures = self.failures.get(operation)
        if not failures:
            return None
        failure = failures.pop(0)
        if isinstance(failure, int):
            return failure, {"message": f"injected {failure} for {operation}"}
        return int(failure.get("status", 500)), {
            "message": str(failure.get("message", f"injected failure for {operation}"))
        }

    def handle_get(self, handler: BaseHTTPRequestHandler) -> None:
        try:
            path, query = _canonical_path(handler.path)
        except ValueError as error:
            self.transcript.add_error(str(error))
            self._respond(handler, 400, {"message": str(error)})
            return
        if path == "/version":
            self.transcript.add_read("version")
            self._respond(
                handler,
                200,
                {
                    "ApiVersion": API_VERSION,
                    "MinAPIVersion": "1.24",
                    "Version": "25.0.0",
                },
            )
            return
        if path == "/_ping":
            self.transcript.add_read("ping")
            self._respond(handler, 200, b"OK")
            return
        if path == "/events":
            self.transcript.add_read("events")
            body = b"".join(_json_bytes(event) + b"\n" for event in self.model.events)
            self._respond(handler, 200, body, content_type="application/json")
            return
        if path == "/containers/json":
            raw_filter = query.get("filters", "{}")
            try:
                filters = json.loads(raw_filter)
                raw_labels = filters.get("label", [])
                labels = (
                    [str(raw_labels)]
                    if isinstance(raw_labels, str)
                    else list(raw_labels)
                )
            except (TypeError, ValueError):
                self._unexpected(handler, f"containers/list?filters={raw_filter}")
                return
            label = labels[0] if labels else "all"
            self.transcript.add_read(f"list:{label}")
            try:
                include_stopped = _bool_query(query, "all")
            except ValueError as error:
                self.transcript.add_error(str(error))
                self._respond(handler, 400, {"message": str(error)})
                return
            result = self.model.list_summary()
            if not include_stopped:
                result = [item for item in result if item["State"] == "running"]
            if labels:
                result = [
                    item
                    for item in result
                    if all(name in item["Labels"] for name in labels)
                ]
            self._respond(handler, 200, result)
            return
        match = re.fullmatch(r"/containers/([^/]+)/json", path)
        if match:
            container_id = urllib.parse.unquote(match.group(1))
            self.transcript.add_read(f"inspect:{container_id}")
            if container_id not in self.model.containers:
                self._respond(
                    handler, 404, {"message": f"No such container: {container_id}"}
                )
            else:
                self._respond(handler, 200, self.model.inspect_container(container_id))
            return
        match = re.fullmatch(r"/images/([^/]+)/json", path)
        if match:
            image_ref = urllib.parse.unquote(match.group(1))
            self.transcript.add_read(f"inspect-image:{image_ref}")
            try:
                self._respond(handler, 200, self.model.inspect_image(image_ref))
            except KeyError:
                self._respond(handler, 404, {"message": f"No such image: {image_ref}"})
            return
        self._unexpected(handler, handler.path)

    def handle_post(self, handler: BaseHTTPRequestHandler) -> None:
        try:
            path, query = _canonical_path(handler.path)
        except ValueError as error:
            self.transcript.add_error(str(error))
            self._respond(handler, 400, {"message": str(error)})
            return
        body = self._body(handler)
        match = re.fullmatch(r"/containers/([^/]+)/restart", path)
        if match:
            container_id = urllib.parse.unquote(match.group(1))
            operation = f"restart:{container_id}"
            request = {"method": "POST", "query": query, "body": None}
            if not self._mutation_allowed(operation, request):
                self._unexpected(handler, operation)
                return
            failure = self._injected(operation)
            if failure:
                self._respond(handler, *failure)
                return
            container = self.model.containers.get(container_id)
            if container is None:
                self._respond(handler, 404, {"message": "container missing"})
                return
            container["state"] = "running"
            self._respond(handler, 204)
            return
        match = re.fullmatch(r"/containers/([^/]+)/rename", path)
        if match:
            container_id = urllib.parse.unquote(match.group(1))
            name = query.get("name", "")
            operation = f"rename:{container_id}:{name}"
            request = {"method": "POST", "query": query, "body": None}
            if not self._mutation_allowed(operation, request):
                self._unexpected(handler, operation)
                return
            failure = self._injected(operation)
            if failure:
                self._respond(handler, *failure)
                return
            container = self.model.containers.get(container_id)
            if container is None:
                self._respond(handler, 404, {"message": "container missing"})
                return
            container["name"] = name
            self._respond(handler, 204)
            return
        if path == "/containers/create":
            try:
                payload = json.loads(body or b"{}")
                if not isinstance(payload, dict):
                    raise TypeError("container create body must be an object")
            except (TypeError, ValueError) as error:
                self.transcript.add_error(f"invalid create body: {error}")
                self._respond(handler, 400, {"message": "invalid create body"})
                return
            name = query.get("name", f"created-{self.next_id}")
            operation = f"create:{name}"
            request = {"method": "POST", "query": query, "body": payload}
            if not self._mutation_allowed(operation, request):
                self._unexpected(handler, operation)
                return
            failure = self._injected(operation)
            if failure:
                self._respond(handler, *failure)
                return
            container_id = f"new-{self.next_id}"
            self.next_id += 1
            config = payload.get("Config", {}) or payload
            self.model.containers[container_id] = {
                "id": container_id,
                "name": name,
                "image": config.get("Image", "example.invalid/image:latest"),
                "image_id": config.get("Image", "sha256:old"),
                "labels": copy.deepcopy(config.get("Labels") or {}),
                "state": "created",
                "healthcheck": copy.deepcopy(config.get("Healthcheck")),
                "networks": copy.deepcopy(
                    (payload.get("NetworkingConfig") or {}).get("EndpointsConfig") or {}
                ),
            }
            self._respond(handler, 201, {"Id": container_id, "Warnings": []})
            return
        match = re.fullmatch(r"/containers/([^/]+)/stop", path)
        if match:
            container_id = urllib.parse.unquote(match.group(1))
            operation = f"stop:{container_id}"
            request = {"method": "POST", "query": query, "body": None}
            if not self._mutation_allowed(operation, request):
                self._unexpected(handler, operation)
                return
            failure = self._injected(operation)
            if failure:
                self._respond(handler, *failure)
                return
            container = self.model.containers.get(container_id)
            if container is None:
                self._respond(handler, 404, {"message": "container missing"})
                return
            container["state"] = "exited"
            self._respond(handler, 204)
            return
        match = re.fullmatch(r"/containers/([^/]+)/start", path)
        if match:
            container_id = urllib.parse.unquote(match.group(1))
            operation = f"start:{container_id}"
            request = {"method": "POST", "query": query, "body": None}
            if not self._mutation_allowed(operation, request):
                self._unexpected(handler, operation)
                return
            failure = self._injected(operation)
            if failure:
                self._respond(handler, *failure)
                return
            container = self.model.containers.get(container_id)
            if container is None:
                self._respond(handler, 404, {"message": "container missing"})
                return
            container["state"] = "running"
            self._respond(handler, 204)
            return
        if path == "/images/create":
            image_ref = query.get("fromImage", "")
            tag = query.get("tag")
            reference = (
                f"{image_ref}:{tag}" if tag and ":" not in image_ref else image_ref
            )
            operation = f"pull:{reference}"
            request = {"method": "POST", "query": query, "body": body.decode() or None}
            if not self._mutation_allowed(operation, request):
                self._unexpected(handler, operation)
                return
            failure = self._injected(operation)
            if failure:
                self._respond(handler, *failure)
                return
            self._respond(handler, 200, {}, content_type="application/json")
            return
        if path == "/images/prune":
            self._unexpected(handler, "images/prune")
            return
        self._unexpected(handler, handler.path)

    def handle_delete(self, handler: BaseHTTPRequestHandler) -> None:
        try:
            path, query = _canonical_path(handler.path)
        except ValueError as error:
            self.transcript.add_error(str(error))
            self._respond(handler, 400, {"message": str(error)})
            return
        match = re.fullmatch(r"/containers/([^/]+)", path)
        if match:
            container_id = urllib.parse.unquote(match.group(1))
            try:
                force = _bool_query(query, "force")
            except ValueError as error:
                self.transcript.add_error(str(error))
                self._respond(handler, 400, {"message": str(error)})
                return
            operation = f"remove:{container_id}:force={str(force).lower()}"
            request = {"method": "DELETE", "query": query, "body": None}
            if not self._mutation_allowed(operation, request):
                self._unexpected(handler, operation)
                return
            failure = self._injected(operation)
            if failure:
                self._respond(handler, *failure)
                return
            self.model.containers.pop(container_id, None)
            self._respond(handler, 204)
            return
        match = re.fullmatch(r"/images/([^/]+)", path)
        if match:
            image_ref = urllib.parse.unquote(match.group(1))
            operation = f"image-remove:{image_ref}"
            request = {"method": "DELETE", "query": query, "body": None}
            if not self._mutation_allowed(operation, request):
                self._unexpected(handler, operation)
                return
            failure = self._injected(operation)
            if failure:
                self._respond(handler, *failure)
                return
            self._respond(handler, 200, [{"Deleted": image_ref}])
            return
        self._unexpected(handler, handler.path)


class FakeWebhookServer(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self, address: tuple[str, int], transcript: Transcript) -> None:
        self.scenario_transcript = transcript
        super().__init__(address, self.handler_type())

    @staticmethod
    def handler_type():
        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, _format: str, *_args: object) -> None:
                return

            def do_POST(self) -> None:
                length = int(self.headers.get("Content-Length", "0"))
                raw = self.rfile.read(length)
                try:
                    value = json.loads(raw or b"{}")
                except ValueError:
                    value = {"invalid_json": raw.decode("utf-8", "replace")}
                self.server.scenario_transcript.add_notification(  # type: ignore[attr-defined]
                    {
                        "path": self.path,
                        "content_type": self.headers.get("Content-Type"),
                        "body": value,
                    }
                )
                self.send_response(200)
                self.send_header("Content-Length", "0")
                self.send_header("Connection", "close")
                self.end_headers()
                self.close_connection = True

        return Handler


class FakeNotificationSink:
    def __init__(self, transcript: Transcript) -> None:
        self.transcript = transcript
        self.server: FakeWebhookServer | None = None
        self.thread: threading.Thread | None = None

    def __enter__(self) -> FakeNotificationSink:  # noqa: PYI034
        self.server = FakeWebhookServer(("127.0.0.1", 0), self.transcript)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        return self

    @property
    def url(self) -> str:
        assert self.server is not None
        host, port = self.server.server_address
        return f"http://{host}:{port}/webhook"

    def __exit__(self, *_args: object) -> None:
        assert self.server is not None
        self.server.shutdown()
        self.server.server_close()
        if self.thread is not None:
            self.thread.join(timeout=5)


def _load_state(directory: pathlib.Path) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for path in sorted(directory.glob("state*.json")):
        try:
            value = json.loads(path.read_text())
        except (OSError, ValueError) as error:
            result[path.name] = {"parse_error": str(error)}
        else:
            result[path.name] = value
    return result


def _validate_scenario_expectations(scenario: dict[str, Any]) -> None:
    missing = REQUIRED_EXPECTATIONS - scenario.keys()
    skipped = set(map(str, scenario.get("skipped_coverage", [])))
    unknown_skipped = skipped - ALLOWED_SKIPPED_COVERAGE
    if unknown_skipped:
        raise ValueError(
            "scenario skipped_coverage contains unknown checks: "
            + ", ".join(sorted(unknown_skipped))
        )
    coverage_name = {
        "expected_reads": "reads",
        "expected_notifications": "notifications",
        "expected_model": "model",
        "expected_state_files": "state_files",
    }
    actionable_missing = sorted(
        key for key in missing if coverage_name.get(key, key) not in skipped
    )
    if actionable_missing:
        raise ValueError(
            "scenario is missing expectations (declare explicit skipped_coverage only when intentional): "
            + ", ".join(actionable_missing)
        )
    if "repo_root" in scenario:
        raise ValueError(
            "scenario repo_root override is not permitted; repository root is pinned"
        )


def _build_environment(
    scenario: dict[str, Any],
    socket_path: pathlib.Path,
    webhook_url: str,
    state_file: pathlib.Path,
) -> dict[str, str]:
    if "repo_root" in scenario:
        raise ValueError("scenario repo_root override is not permitted")
    extra = scenario.get("environment", {})
    if not isinstance(extra, dict):
        raise TypeError("scenario environment must be an object")
    unknown = set(map(str, extra)) - ALLOWED_SCENARIO_ENVIRONMENT
    if unknown:
        raise ValueError(
            "scenario environment contains non-allowlisted keys: "
            + ", ".join(sorted(unknown))
        )
    prohibited = {
        str(key)
        for key in extra
        if any(marker in str(key).upper() for marker in PROHIBITED_ENVIRONMENT_MARKERS)
    }
    if prohibited:
        raise ValueError(
            "scenario environment attempts to provide proxy/deployment settings: "
            + ", ".join(sorted(prohibited))
        )
    env = {
        "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
        "HOME": str(state_file.parent / "home"),
        "LANG": "C.UTF-8",
        "LC_ALL": "C.UTF-8",
        "TZ": "UTC",
        "PYTHONDONTWRITEBYTECODE": "1",
        "DOCKER_HOST": f"unix://{socket_path}",
        "GUERITE_TZ": "UTC",
        "GUERITE_RUN_ONCE": "true",
        "GUERITE_STATE_FILE": str(state_file),
        "GUERITE_WEBHOOK_URL": webhook_url
        if scenario.get("notifications", True)
        else "",
        "GUERITE_NOTIFICATIONS": scenario.get("notification_events", "all"),
        "GUERITE_DOCKER_CONNECT_RETRIES": "0",
        "GUERITE_LIFECYCLE_HOOKS": "false",
        "GUERITE_LIFECYCLE_HOOKS_ENABLED": "false",
        "GUERITE_HTTP_API": "false",
        "GUERITE_HTTP_API_HOST": "127.0.0.1",
        "GUERITE_LOG_LEVEL": "CRITICAL",
    }
    pathlib.Path(env["HOME"]).mkdir(parents=True, exist_ok=True)
    for key, value in extra.items():
        env[str(key)] = str(value)
    # Safety invariants win over scenario extensions.
    env["DOCKER_HOST"] = f"unix://{socket_path}"
    env["GUERITE_RUN_ONCE"] = "true"
    env["GUERITE_STATE_FILE"] = str(state_file)
    env["GUERITE_LIFECYCLE_HOOKS"] = "false"
    env["GUERITE_LIFECYCLE_HOOKS_ENABLED"] = "false"
    env["GUERITE_HTTP_API_HOST"] = "127.0.0.1"
    env["GUERITE_WEBHOOK_URL"] = (
        webhook_url if scenario.get("notifications", True) else ""
    )
    if env.get("GUERITE_HTTP_API", "false").strip().lower() not in {
        "0",
        "false",
        "no",
        "off",
    }:
        env["GUERITE_HTTP_API_HOST"] = "127.0.0.1"
    env["PYTHONPATH"] = str(DEFAULT_REPO_ROOT)
    return env


def run_scenario(
    scenario_path: pathlib.Path,
    command: Iterable[str],
    *,
    role: str = CANDIDATE_ROLE,
    work_root: pathlib.Path | None = None,
) -> dict[str, Any]:
    scenario_path = scenario_path.resolve()
    scenario_bytes = scenario_path.read_bytes()
    scenario = json.loads(scenario_bytes)
    _validate_scenario_expectations(scenario)
    command = list(command)
    role = str(role)
    if role not in {ORACLE_ROLE, CANDIDATE_ROLE}:
        raise ValueError(f"unsupported run role {role!r}")
    interpreter = str(command[0])
    provenance = {
        "schema": PROVENANCE_SCHEMA,
        "scenario": scenario.get("name", scenario_path.stem),
        "sha256": hashlib.sha256(scenario_bytes).hexdigest(),
        "role": role,
        "interpreter": interpreter,
        "command": command,
        "repository": str(DEFAULT_REPO_ROOT),
    }
    if not command:
        raise ValueError("a command is required after --")
    root = work_root or pathlib.Path(tempfile.mkdtemp(prefix="guerite-scenarios-"))
    root.mkdir(parents=True, exist_ok=True)
    socket_path = root / "docker.sock"
    state_file = root / "state.json"
    with (
        FakeEngine(scenario, socket_path) as engine,
        FakeNotificationSink(engine.transcript) as sink,
    ):
        env = _build_environment(scenario, socket_path, sink.url, state_file)
        started = time.monotonic()
        process = subprocess.Popen(
            command,
            cwd=root,
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            start_new_session=True,
        )
        try:
            stdout, stderr = process.communicate(
                timeout=float(scenario.get("timeout_seconds", 20))
            )
            timed_out = False
        except subprocess.TimeoutExpired:
            timed_out = True
            os.killpg(process.pid, signal.SIGTERM)
            try:
                stdout, stderr = process.communicate(timeout=2)
            except subprocess.TimeoutExpired:
                os.killpg(process.pid, signal.SIGKILL)
                stdout, stderr = process.communicate(timeout=2)
        completed = subprocess.CompletedProcess(
            command,
            process.returncode if process.returncode is not None else 124,
            stdout=stdout or "",
            stderr=stderr or "",
        )
        duration = time.monotonic() - started
        transcript = engine.transcript.snapshot()
        expected_mutations = list(scenario.get("expected_mutations", []))
        expected_reads_present = "expected_reads" in scenario
        expected_reads = list(scenario.get("expected_reads", []))
        skipped_coverage = set(map(str, scenario.get("skipped_coverage", [])))
        expected_notifications = json.loads(
            json.dumps(list(scenario.get("expected_notifications", []))).replace(
                "{hostname}", socket.gethostname()
            )
        )
        expected_state = scenario.get("expected_model")
        expected_state_files = scenario.get("expected_state_files")
        state_files = _load_state(root)
        model = engine.model.public_snapshot()
        expected_exit = int(scenario.get("expected_exit_code", 0))
        checks = {
            "exit_code": completed.returncode == expected_exit,
            "mutations": transcript["mutations"] == expected_mutations,
            "reads": "reads" in skipped_coverage
            or (
                expected_reads_present
                and collections.Counter(_normalize_protocol_reads(transcript["reads"]))
                == collections.Counter(_normalize_protocol_reads(expected_reads))
            ),
            "notifications": "notifications" in skipped_coverage
            or _matches(transcript["notifications"], expected_notifications),
            "model": "model" in skipped_coverage
            or (expected_state is not None and model == expected_state),
            "state_files": "state_files" in skipped_coverage
            or (
                expected_state_files is not None and state_files == expected_state_files
            ),
            "transcript_errors": not transcript["errors"],
            "all_expected_mutations_attempted": len(transcript["mutations"])
            == len(expected_mutations),
            "not_timed_out": not timed_out,
        }
        comparison = {
            "model": model,
            "state_files": state_files,
            "transcript": {
                "reads": transcript["reads"],
                "mutations": transcript["mutations"],
                "mutation_requests": transcript["mutation_requests"],
                "rejected_mutations": transcript["rejected_mutations"],
                "notifications": _normalize_matches(
                    transcript["notifications"], expected_notifications
                ),
                "errors": transcript["errors"],
            },
        }
        result = {
            "scenario": scenario.get("name", scenario_path.stem),
            "provenance": provenance,
            "command": command,
            "passed": all(checks.values()),
            "checks": checks,
            "coverage": {"skipped": sorted(skipped_coverage)},
            "exit_code": completed.returncode,
            "duration_seconds": round(duration, 3),
            "model": model,
            "state_files": state_files,
            "transcript": transcript,
            "comparison": comparison,
            "stdout": completed.stdout,
            "stderr": completed.stderr,
        }
        if work_root is None:
            # root is a fresh harness-owned tempfile prefix; never follow links or recurse into
            # a caller-supplied path.
            if root.parent == pathlib.Path(tempfile.gettempdir()):
                shutil.rmtree(root)
            else:
                raise RuntimeError(
                    "refusing to remove a non-temporary auto-created work root"
                )
        return result


def _matches(actual: Any, expected: Any) -> bool:
    if isinstance(expected, str) and expected.startswith("regex:"):
        return (
            isinstance(actual, str)
            and re.fullmatch(expected[6:], actual, re.DOTALL) is not None
        )
    if isinstance(expected, dict):
        return (
            isinstance(actual, dict)
            and actual.keys() == expected.keys()
            and all(_matches(actual[key], value) for key, value in expected.items())
        )
    if isinstance(expected, list):
        return (
            isinstance(actual, list)
            and len(actual) == len(expected)
            and all(
                _matches(actual_value, expected_value)
                for actual_value, expected_value in zip(actual, expected, strict=True)
            )
        )
    return actual == expected


def _normalize_matches(actual: Any, expected: Any) -> Any:
    if isinstance(expected, str) and expected.startswith("regex:"):
        return expected if _matches(actual, expected) else actual
    if isinstance(expected, dict) and isinstance(actual, dict):
        return {
            key: _normalize_matches(actual[key], value)
            for key, value in expected.items()
            if key in actual
        }
    if isinstance(expected, list) and isinstance(actual, list):
        if len(actual) != len(expected):
            return actual
        return [
            _normalize_matches(actual_value, expected_value)
            for actual_value, expected_value in zip(actual, expected, strict=True)
        ]
    return actual


def _canonical_image_id(operation: str) -> str:
    if operation.startswith("inspect-image:"):
        return "inspect-image:" + operation.removeprefix("inspect-image:").removeprefix(
            "sha256:"
        )
    return operation


def _normalize_protocol_reads(reads: list[str]) -> list[str]:
    normalized = [read for read in reads if read != "version" and read != "list:all"]
    canonical: list[str] = []
    if any(read == "version" for read in reads):
        canonical.append("version")
    canonical.extend(_canonical_image_id(read) for read in normalized)
    # Repeated object inspection is a cache/SDK difference only. Preserve operation/object sets
    # and ordering of each first observation; no other extra read category is removed.
    deduplicated: list[str] = []
    for read in canonical:
        if read.startswith(("inspect:", "inspect-image:")) and read in deduplicated:
            continue
        deduplicated.append(read)
    return deduplicated


def _normalize_protocol_mutation_request(operation: str, request: Any) -> Any:
    if not isinstance(request, dict) or request.get("method") != "DELETE":
        return request
    if not operation.startswith(("remove:", "image-remove:")):
        return request
    normalized = copy.deepcopy(request)
    query = normalized.get("query")
    if isinstance(query, dict):
        for key in ("force", "v", "link"):
            if key not in query:
                continue
            value = str(query[key]).lower()
            if value in {"true", "false"}:
                query[key] = value
        for key in ("v", "link"):
            if query.get(key) == "false":
                query.pop(key)
    return normalized


def _normalize_protocol_mutation_requests(
    mutations: list[str], requests: list[dict[str, Any]]
) -> list[Any]:
    if len(mutations) != len(requests):
        return []
    return [
        _normalize_protocol_mutation_request(operation, request)
        for operation, request in zip(mutations, requests, strict=True)
    ]


def compare_results(left: dict[str, Any], right: dict[str, Any]) -> bool:
    if not left.get("passed") or not right.get("passed"):
        return False
    left_provenance = left.get("provenance")
    right_provenance = right.get("provenance")
    if not isinstance(left_provenance, dict) or not isinstance(right_provenance, dict):
        return False
    if left_provenance.get("schema") != PROVENANCE_SCHEMA:
        return False
    for key in ("scenario", "sha256", "schema", "repository"):
        if left_provenance.get(key) != right_provenance.get(key):
            return False
    roles = {left_provenance.get("role"), right_provenance.get("role")}
    if roles != {ORACLE_ROLE, CANDIDATE_ROLE}:
        return False
    for provenance in (left_provenance, right_provenance):
        if not isinstance(provenance.get("interpreter"), str) or not provenance.get(
            "interpreter"
        ):
            return False
        if not isinstance(provenance.get("command"), list) or not provenance.get(
            "command"
        ):
            return False
    left_comparison = left.get("comparison")
    right_comparison = right.get("comparison")
    if left_comparison is None or right_comparison is None:
        return False
    if (
        left_comparison["model"] != right_comparison["model"]
        or left_comparison["state_files"] != right_comparison["state_files"]
    ):
        return False
    left_transcript = left_comparison["transcript"]
    right_transcript = right_comparison["transcript"]
    return (
        left_transcript["mutations"] == right_transcript["mutations"]
        and _normalize_protocol_mutation_requests(
            left_transcript["mutations"], left_transcript["mutation_requests"]
        )
        == _normalize_protocol_mutation_requests(
            right_transcript["mutations"], right_transcript["mutation_requests"]
        )
        and left_transcript["notifications"] == right_transcript["notifications"]
        and left_transcript["errors"] == right_transcript["errors"]
        and collections.Counter(_normalize_protocol_reads(left_transcript["reads"]))
        == collections.Counter(_normalize_protocol_reads(right_transcript["reads"]))
        and not left_transcript.get("rejected_mutations")
        and not right_transcript.get("rejected_mutations")
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Run a strict fake Docker scenario against a Python or Rust command"
    )
    parser.add_argument("--scenario", required=True, type=pathlib.Path)
    parser.add_argument("--work-root", type=pathlib.Path)
    parser.add_argument("--output", type=pathlib.Path)
    parser.add_argument(
        "--role",
        choices=(ORACLE_ROLE, CANDIDATE_ROLE),
        default=CANDIDATE_ROLE,
        help="Provenance role; use oracle only for the Python source command",
    )
    parser.add_argument(
        "--reference-output",
        type=pathlib.Path,
        help="A prior runner JSON result to compare model, state and transcript against",
    )
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args(argv)
    command = args.command[1:] if args.command[:1] == ["--"] else args.command
    result = run_scenario(
        args.scenario, command, role=args.role, work_root=args.work_root
    )
    if args.reference_output:
        reference = json.loads(args.reference_output.read_text())
        reference_match = compare_results(reference, result)
        result["reference_match"] = reference_match
        result["passed"] = bool(result["passed"] and reference_match)
    rendered = _stable_json(result)
    if args.output:
        args.output.write_text(rendered)
    else:
        print(rendered, end="")
    return 0 if result["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
