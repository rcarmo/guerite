#!/usr/bin/env python3
"""Compare Python Guerite settings with the native Rust environment loader."""

import json
import os
import shutil
import subprocess
import sys
from dataclasses import fields
from pathlib import Path

CRATE = Path(__file__).resolve().parents[1]
REPOSITORY = CRATE.parents[1]
ENV_KEYS = {
    "DOCKER_HOST",
    "GUERITE_UPDATE_LABEL",
    "GUERITE_RESTART_LABEL",
    "GUERITE_RECREATE_LABEL",
    "GUERITE_HEALTH_CHECK_LABEL",
    "GUERITE_HEALTH_CHECK_BACKOFF_SECONDS",
    "GUERITE_HEALTH_CHECK_TIMEOUT_SECONDS",
    "GUERITE_PRUNE_TIMEOUT_SECONDS",
    "GUERITE_NOTIFICATIONS",
    "GUERITE_TZ",
    "GUERITE_PUSHOVER_TOKEN",
    "GUERITE_PUSHOVER_USER",
    "GUERITE_PUSHOVER_API",
    "GUERITE_WEBHOOK_URL",
    "GUERITE_DRY_RUN",
    "GUERITE_LOG_LEVEL",
    "GUERITE_STATE_FILE",
    "GUERITE_PRUNE_CRON",
    "GUERITE_ROLLBACK_GRACE_SECONDS",
    "GUERITE_RESTART_RETRY_LIMIT",
    "GUERITE_DEPENDS_LABEL",
    "GUERITE_ACTION_COOLDOWN_SECONDS",
    "GUERITE_UPGRADE_STALL_TIMEOUT_SECONDS",
    "GUERITE_DOCKER_CONNECT_RETRIES",
    "GUERITE_DOCKER_CONNECT_BACKOFF_SECONDS",
    "GUERITE_MONITOR_ONLY",
    "GUERITE_NO_PULL",
    "GUERITE_NO_RESTART",
    "GUERITE_MONITOR_ONLY_LABEL",
    "GUERITE_NO_PULL_LABEL",
    "GUERITE_NO_RESTART_LABEL",
    "GUERITE_SCOPE_LABEL",
    "GUERITE_SCOPE",
    "GUERITE_INCLUDE_CONTAINERS",
    "GUERITE_EXCLUDE_CONTAINERS",
    "GUERITE_ROLLING_RESTART",
    "GUERITE_STOP_TIMEOUT_SECONDS",
    "GUERITE_LIFECYCLE_HOOKS",
    "GUERITE_HOOK_TIMEOUT_SECONDS",
    "GUERITE_PRE_CHECK_LABEL",
    "GUERITE_PRE_UPDATE_LABEL",
    "GUERITE_POST_UPDATE_LABEL",
    "GUERITE_POST_CHECK_LABEL",
    "GUERITE_PRE_UPDATE_TIMEOUT_LABEL",
    "GUERITE_POST_UPDATE_TIMEOUT_LABEL",
    "GUERITE_HTTP_API",
    "GUERITE_HTTP_API_HOST",
    "GUERITE_HTTP_API_PORT",
    "GUERITE_HTTP_API_TOKEN",
    "GUERITE_HTTP_API_METRICS",
    "GUERITE_RUN_ONCE",
}

CASES = {
    "defaults": {},
    "explicit": {
        "DOCKER_HOST": "unix:///run/custom-docker.sock",
        "GUERITE_UPDATE_LABEL": "custom.update",
        "GUERITE_RESTART_LABEL": "custom.restart",
        "GUERITE_RECREATE_LABEL": "custom.recreate",
        "GUERITE_HEALTH_CHECK_LABEL": "custom.health",
        "GUERITE_HEALTH_CHECK_BACKOFF_SECONDS": " 1_200 ",
        "GUERITE_HEALTH_CHECK_TIMEOUT_SECONDS": "+90",
        "GUERITE_PRUNE_TIMEOUT_SECONDS": "0",
        "GUERITE_NOTIFICATIONS": "Update, HEALTH,update",
        "GUERITE_TZ": "Europe/Lisbon",
        "GUERITE_PUSHOVER_TOKEN": " token with spaces ",
        "GUERITE_PUSHOVER_USER": " synthetic-user ",
        "GUERITE_PUSHOVER_API": "https://example.test/pushover",
        "GUERITE_WEBHOOK_URL": "  https://example.test/hook  ",
        "GUERITE_DRY_RUN": " YeS ",
        "GUERITE_LOG_LEVEL": "debug",
        "GUERITE_STATE_FILE": "/tmp/custom-state.json",
        "GUERITE_PRUNE_CRON": "  */5 * * * *  ",
        "GUERITE_ROLLBACK_GRACE_SECONDS": "7200",
        "GUERITE_RESTART_RETRY_LIMIT": "7",
        "GUERITE_DEPENDS_LABEL": "custom.depends",
        "GUERITE_ACTION_COOLDOWN_SECONDS": "91",
        "GUERITE_UPGRADE_STALL_TIMEOUT_SECONDS": "1900",
        "GUERITE_DOCKER_CONNECT_RETRIES": "8",
        "GUERITE_DOCKER_CONNECT_BACKOFF_SECONDS": "9",
        "GUERITE_MONITOR_ONLY": "on",
        "GUERITE_NO_PULL": "true",
        "GUERITE_NO_RESTART": "yes",
        "GUERITE_MONITOR_ONLY_LABEL": "custom.monitor_only",
        "GUERITE_NO_PULL_LABEL": "custom.no_pull",
        "GUERITE_NO_RESTART_LABEL": "custom.no_restart",
        "GUERITE_SCOPE_LABEL": "custom.scope",
        "GUERITE_SCOPE": "  production  ",
        "GUERITE_INCLUDE_CONTAINERS": "api,worker jobs,api",
        "GUERITE_EXCLUDE_CONTAINERS": "legacy audit",
        "GUERITE_ROLLING_RESTART": "1",
        "GUERITE_STOP_TIMEOUT_SECONDS": "45",
        "GUERITE_LIFECYCLE_HOOKS": "true",
        "GUERITE_HOOK_TIMEOUT_SECONDS": "65",
        "GUERITE_PRE_CHECK_LABEL": "custom.pre_check",
        "GUERITE_PRE_UPDATE_LABEL": "custom.pre_update",
        "GUERITE_POST_UPDATE_LABEL": "custom.post_update",
        "GUERITE_POST_CHECK_LABEL": "custom.post_check",
        "GUERITE_PRE_UPDATE_TIMEOUT_LABEL": "custom.pre_timeout",
        "GUERITE_POST_UPDATE_TIMEOUT_LABEL": "custom.post_timeout",
        "GUERITE_HTTP_API": "true",
        "GUERITE_HTTP_API_HOST": "127.0.0.1",
        "GUERITE_HTTP_API_PORT": "9000",
        "GUERITE_HTTP_API_TOKEN": " secret ",
        "GUERITE_HTTP_API_METRICS": "yes",
        "GUERITE_RUN_ONCE": "ON",
    },
    "fallbacks-and-empty-values": {
        "DOCKER_HOST": "",
        "GUERITE_HEALTH_CHECK_BACKOFF_SECONDS": "not-an-int",
        "GUERITE_PRUNE_TIMEOUT_SECONDS": "-1",
        "GUERITE_NOTIFICATIONS": " , , ",
        "GUERITE_WEBHOOK_URL": "   ",
        "GUERITE_DRY_RUN": "enabled",
        "GUERITE_INCLUDE_CONTAINERS": "   ",
        "GUERITE_EXCLUDE_CONTAINERS": "",
        "GUERITE_SCOPE": "",
        "GUERITE_STOP_TIMEOUT_SECONDS": "invalid",
    },
    "all-notifications": {"GUERITE_NOTIFICATIONS": "custom, ALL"},
    "python-c0-whitespace": {
        "GUERITE_WEBHOOK_URL": "\x1c https://example.test/control \x1f",
        "GUERITE_DRY_RUN": "\x1cyes\x1f",
        "GUERITE_NOTIFICATIONS": "\x1crestart\x1f,\x1dhealth\x1e",
        "GUERITE_INCLUDE_CONTAINERS": "alpha\x1cbeta,\x1fgamma",
        "GUERITE_SCOPE": "\x1c production \x1f",
        "GUERITE_HTTP_API_PORT": "\x1c9001\x1f",
    },
}


def hex_text(value: str) -> str:
    return value.encode("utf-8").hex()


def encoded(value: object) -> str:
    if value is None:
        return "n"
    if isinstance(value, bool):
        return f"b{int(value)}"
    if isinstance(value, int):
        return f"i{value}"
    if isinstance(value, str):
        return f"s{hex_text(value)}"
    if isinstance(value, (set, frozenset)):
        return "l" + ",".join(hex_text(item) for item in sorted(value))
    raise TypeError(f"unsupported settings value: {value!r}")


def python_record(values: dict[str, str]) -> dict[str, str]:
    sys.path.insert(0, str(REPOSITORY))
    from guerite.config import Settings, load_settings

    previous = {key: os.environ.get(key) for key in ENV_KEYS}
    try:
        for key in ENV_KEYS:
            os.environ.pop(key, None)
        os.environ.update(values)
        settings = load_settings()
        return {field.name: encoded(getattr(settings, field.name)) for field in fields(Settings)}
    finally:
        for key, value in previous.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value


def rust_record(binary: Path, values: dict[str, str]) -> dict[str, str]:
    clean_env = os.environ.copy()
    for key in list(clean_env):
        if key.startswith("GUERITE_NATIVE_PARITY_") or key in ENV_KEYS:
            clean_env.pop(key)
    clean_env["GUERITE_NATIVE_PARITY_DUMP"] = "1"
    clean_env.update({f"GUERITE_NATIVE_PARITY_{key}": value for key, value in values.items()})
    output = subprocess.check_output([binary], cwd=REPOSITORY, env=clean_env, text=True)
    return dict(line.split("\t", 1) for line in output.splitlines())


def cargo_command() -> str:
    cargo = os.environ.get("CARGO") or shutil.which("cargo")
    cargo_home_fallback = Path.home() / ".cargo" / "bin" / "cargo"
    if cargo is None and cargo_home_fallback.is_file():
        cargo = str(cargo_home_fallback)
    if cargo is None:
        raise SystemExit("cargo is not available; expected it at $HOME/.cargo/bin/cargo")
    return cargo


def build_example(example: str = "dump_settings") -> Path:
    cargo = cargo_command()
    rustc = os.environ.get("RUSTC") or shutil.which("rustc")
    rustc_home_fallback = Path.home() / ".cargo" / "bin" / "rustc"
    if rustc is None and rustc_home_fallback.is_file():
        rustc = str(rustc_home_fallback)
    if rustc is None:
        raise SystemExit("rustc is not available; expected it at $HOME/.cargo/bin/rustc")
    version_verbose = subprocess.check_output([rustc, "-vV"], text=True)
    host = next(
        (line.partition(":")[2].strip() for line in version_verbose.splitlines() if line.startswith("host:")),
        None,
    )
    if host is None:
        raise SystemExit("rustc did not report a host triple")

    completed = subprocess.run(
        [
            cargo,
            "build",
            "--locked",
            "--target",
            host,
            "--example",
            example,
            "--message-format=json-render-diagnostics",
        ],
        cwd=CRATE,
        check=True,
        stdout=subprocess.PIPE,
        text=True,
    )
    executables = []
    for line in completed.stdout.splitlines():
        message = json.loads(line)
        if (
            message.get("reason") == "compiler-artifact"
            and message.get("target", {}).get("name") == example
            and "example" in message.get("target", {}).get("kind", [])
            and message.get("executable")
        ):
            executables.append(Path(message["executable"]))
    if len(executables) != 1:
        raise SystemExit(
            f"Cargo JSON reported {len(executables)} {example} executables; expected one"
        )
    return executables[0]


def verify_dump_refuses_live_environment(binary: Path) -> None:
    marker = "do-not-print-this-synthetic-secret"
    environment = os.environ.copy()
    environment.pop("GUERITE_NATIVE_PARITY_DUMP", None)
    environment["GUERITE_PUSHOVER_TOKEN"] = marker
    completed = subprocess.run(
        [binary],
        check=False,
        cwd=REPOSITORY,
        env=environment,
        text=True,
        capture_output=True,
    )
    if completed.returncode != 2 or marker in completed.stdout + completed.stderr:
        raise SystemExit("dump_settings did not safely refuse the live environment")


def main() -> int:
    missing = ENV_KEYS - CASES["explicit"].keys()
    extra = CASES["explicit"].keys() - ENV_KEYS
    if missing or extra:
        raise SystemExit(
            f"explicit parity case does not cover the environment exactly: missing={sorted(missing)}, extra={sorted(extra)}"
        )
    binary = build_example()
    verify_dump_refuses_live_environment(binary)
    for name, values in CASES.items():
        expected = python_record(values)
        actual = rust_record(binary, values)
        if actual != expected:
            differences = sorted(
                key for key in expected.keys() | actual.keys() if expected.get(key) != actual.get(key)
            )
            for key in differences:
                print(f"{name}: {key}: Python={expected.get(key)!r}, Rust={actual.get(key)!r}")
            return 1
        print(f"{name}: parity OK ({len(expected)} fields)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
