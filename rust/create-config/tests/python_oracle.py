#!/usr/bin/env python3
"""Private Docker-SDK serialization oracle for create-config."""

from pathlib import Path
import json
import inspect
import sys

REPOSITORY = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(REPOSITORY))

from docker.api.container import ContainerApiMixin  # noqa: E402
from docker.types import ContainerConfig, EndpointConfig, NetworkingConfig  # noqa: E402
from guerite import monitor  # noqa: E402

API_VERSION = "1.45"


class FakeApi:
    def create_endpoint_config(self, *args, **kwargs):
        return EndpointConfig(API_VERSION, *args, **kwargs)

    def create_networking_config(self, *args, **kwargs):
        return NetworkingConfig(*args, **kwargs)


class FakeContainer:
    def __init__(self, attrs):
        self.attrs = attrs


def build(attrs, image, name):
    kwargs = monitor._build_create_kwargs(FakeContainer(attrs), image, name, type("C", (), {"api": FakeApi()})())
    shell_rejected = None
    try:
        inspect.signature(ContainerApiMixin.create_container).bind(object(), **kwargs)
    except TypeError as error:
        shell_rejected = str(error)

    serializable = dict(kwargs)
    serializable.pop("shell", None)
    serializable.pop("name", None)
    networking = serializable.pop("networking_config", None)
    host_config = serializable.pop("host_config", None)
    runtime = serializable.pop("runtime", None)
    body = ContainerConfig(
        API_VERSION,
        image=serializable.pop("image"),
        command=serializable.pop("command", None),
        hostname=serializable.pop("hostname", None),
        user=serializable.pop("user", None),
        detach=False,
        stdin_open=serializable.pop("stdin_open", False),
        tty=serializable.pop("tty", False),
        ports=serializable.pop("ports", None),
        environment=serializable.pop("environment", None),
        volumes=serializable.pop("volumes", None),
        network_disabled=serializable.pop("network_disabled", False),
        entrypoint=serializable.pop("entrypoint", None),
        working_dir=serializable.pop("working_dir", None),
        domainname=serializable.pop("domainname", None),
        host_config=host_config,
        mac_address=serializable.pop("mac_address", None),
        labels=serializable.pop("labels", None),
        stop_signal=serializable.pop("stop_signal", None),
        networking_config=networking,
        healthcheck=serializable.pop("healthcheck", None),
        stop_timeout=serializable.pop("stop_timeout", None),
        runtime=runtime,
    )
    if serializable:
        raise AssertionError(f"unhandled kwargs: {serializable}")
    return {"engine": body, "shell_rejected": shell_rejected, "kwargs": kwargs}


def preflight(attrs, notify):
    mounts = attrs.get("Mounts") or []
    events = []
    original = monitor.exists
    monitor.exists = lambda _path: False
    try:
        monitor._preflight_mounts(
            attrs.get("Name", "fixture").lstrip("/"), mounts, notify, events
        )
    finally:
        monitor.exists = original
    return {"events": events}


def main():
    payload = json.load(sys.stdin)
    if payload["command"] == "build":
        result = build(payload["attrs"], payload.get("image", "repo:new"), payload.get("name", "temp"))
    elif payload["command"] == "preflight":
        result = preflight(payload["attrs"], payload.get("notify", False))
    else:
        raise SystemExit("unknown command")
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
