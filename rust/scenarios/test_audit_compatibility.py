#!/usr/bin/env python3
"""Executable checks for Python/native differences found in the parity audit.

Every request goes to the private Unix-socket Engine fake. The registry,
credential helper and proxy data are synthetic; no real user config is read.
"""

import argparse
import base64
import json
import subprocess
import sys
import tempfile
from pathlib import Path
from urllib.parse import unquote

import harness

ROOT = Path(__file__).resolve().parents[2]
REGISTRY = "registry.invalid"
REF = f"{REGISTRY}/example/demo:latest"
ORIGINAL = "audit-container-0001"
PROXY = "http://proxy.invalid:8080"
USER, DUMMY_SECRET = "fixture-user", "fixture-secret-not-a-credential"
HEALTH_CASES = {
    "health-recovers": ("unhealthy", "healthy"),
    "health-degrades": ("healthy", "unhealthy"),
    "health-stays-unhealthy": ("unhealthy", "unhealthy"),
}
AUTH_CASES = {"registry-auth", "registry-helper", "registry-credential-store"}
PULL_CASES = AUTH_CASES | {
    "registry-other-host",
    "public-registry",
    "pull-stream-error",
    "oversized-pull-record",
    "empty-pull-response",
    "pull-http-error",
}
RESTART_CASES = {"restart-http-error", "sidecar-write-failure"}


class LabEngine(harness.FakeEngine):
    def __init__(self, path, case):
        label = (
            "guerite.update"
            if case in PULL_CASES
            else "guerite.restart"
            if case in RESTART_CASES
            else "guerite.recreate"
        )
        settings = {
            "id": ORIGINAL,
            "name": "demo",
            "image": REF,
            "image_id": "sha256:old",
            "labels": {label: "* * * * *"},
            "env": ["ORIGINAL=kept"],
        }
        if case in HEALTH_CASES:
            settings["labels"] = {
                "guerite.update": "invalid-cron",
                "guerite.health_check": "* * * * *",
            }
            settings["healthcheck"] = {"Test": ["CMD", "true"]}
        if case == "proxy-overrides":
            settings["env"].append("HTTP_PROXY=http://explicit.invalid")
        if case == "sidecar-write-failure":
            settings["labels"]["guerite.expected.restart"] = "true"
        cached = case in (
            "pull-stream-error",
            "oversized-pull-record",
            "empty-pull-response",
        )
        images = [
            {"id": "sha256:old", "tags": [] if cached else [REF]},
            {"id": "sha256:new", "tags": [REF] if cached else []},
        ]
        super().__init__({"containers": [settings], "images": images}, path)
        self.case = case
        self.auth = []
        self.health_inspections = []
        self.write_failure_injected = False

    def _mutation_allowed(self, operation, request):
        # Allow every recognised fixture endpoint, then verify the exact trace.
        self.transcript.add_mutation(operation, request)
        return True

    def handle_get(self, handler):
        path, query = harness._canonical_path(handler.path)
        if (
            self.case == "sidecar-write-failure"
            and path == "/containers/json"
            and query.get("all") in ("true", "1", "True")
            and not self.write_failure_injected
        ):
            (self.socket_path.parent / "state_expected.json").mkdir()
            self.write_failure_injected = True
        if path == f"/containers/{ORIGINAL}/json" and self.case in HEALTH_CASES:
            status = HEALTH_CASES[self.case][min(len(self.health_inspections), 1)]
            self.health_inspections.append(status)
            result = self.model.inspect_container(ORIGINAL)
            result["State"]["Health"] = {"Status": status}
            self.transcript.add_read(f"inspect:{ORIGINAL}")
            return self._respond(handler, 200, result)
        if path == "/containers/new-1/json" and self.case in HEALTH_CASES:
            result = self.model.inspect_container("new-1")
            result["State"]["Health"] = {"Status": "healthy"}
            self.transcript.add_read("inspect:new-1")
            return self._respond(handler, 200, result)
        if path.startswith("/images/") and path.endswith("/json"):
            reference = unquote(path[len("/images/") : -len("/json")])
            self.transcript.add_read(f"inspect-image:{reference}")
            if reference in ("old", "new"):
                reference = f"sha256:{reference}"
            try:
                body = self.model.inspect_image(reference)
            except KeyError:
                return self._respond(handler, 404, {"message": "fixture image missing"})
            return self._respond(handler, 200, body)
        return super().handle_get(handler)

    def handle_post(self, handler):
        path, query = harness._canonical_path(handler.path)
        if self.case == "restart-http-error" and path.endswith("/restart"):
            self.transcript.add_mutation(
                f"restart:{ORIGINAL}", {"method": "POST", "query": query, "body": None}
            )
            return self._respond(
                handler, 500, {"message": f"synthetic restart rejected: {DUMMY_SECRET}"}
            )
        if path != "/images/create" or self.case not in PULL_CASES:
            return super().handle_post(handler)
        header = handler.headers.get("X-Registry-Auth")
        decoded = (
            json.loads(base64.urlsafe_b64decode(header + "=" * (-len(header) % 4)))
            if header
            else {}
        )
        auth = {key.lower(): value for key, value in decoded.items()}
        accepted = auth.get("username") == USER and auth.get("password") == DUMMY_SECRET
        self.auth.append({"sent": bool(header), "matches_fixture": accepted})
        self.transcript.add_mutation(
            f"pull:{query.get('fromImage')}",
            {"method": "POST", "query": query, "body": None},
        )
        if self.case == "pull-http-error":
            return self._respond(
                handler,
                503,
                {"message": f"synthetic registry unavailable: {DUMMY_SECRET}"},
            )
        if self.case == "pull-stream-error":
            # The cached tag has not changed; it points somewhere other than the running image.
            return self._respond(
                handler, 200, {"errorDetail": {"message": DUMMY_SECRET}}
            )
        if self.case == "oversized-pull-record":
            return self._respond(handler, 200, {"status": "x" * (1024 * 1024)})
        if self.case == "empty-pull-response":
            return self._respond(handler, 200)
        if self.case in AUTH_CASES and not accepted:
            return self._respond(
                handler, 401, {"message": "fixture registry requires authentication"}
            )
        self.model.images["sha256:old"]["tags"] = []
        self.model.images["sha256:new"]["tags"] = [REF]
        return self._respond(handler, 200, {"status": "fixture updated tag"})


def run(case, command):
    with tempfile.TemporaryDirectory(prefix="g-audit-") as name:
        folder = Path(name)
        home = folder / "home"
        docker_config = home / ".docker"
        docker_config.mkdir(parents=True)
        executable_dir = folder / "bin"
        executable_dir.mkdir()
        settings = {}
        if case in ("registry-auth", "registry-other-host"):
            registry = REGISTRY if case == "registry-auth" else "elsewhere.invalid"
            settings["auths"] = {
                registry: {
                    "auth": base64.b64encode(f"{USER}:{DUMMY_SECRET}".encode()).decode()
                }
            }
        if case in ("registry-helper", "registry-credential-store"):
            if case == "registry-helper":
                settings["credHelpers"] = {REGISTRY: "fixture"}
            else:
                settings["credsStore"] = "fixture"
            helper = executable_dir / "docker-credential-fixture"
            response = json.dumps({"Username": USER, "Secret": DUMMY_SECRET})
            helper.write_text(f"""#!/bin/sh
[ "$1" = get ] && [ "$(cat)" = '{REGISTRY}' ] || exit 1
printf '%s' '{response}'
""")
            helper.chmod(0o700)
        if case in ("proxy-defaults", "proxy-overrides"):
            settings["proxies"] = {"default": {"httpProxy": PROXY}}
        (docker_config / "config.json").write_text(json.dumps(settings))
        sidecar = folder / "state_expected.json"
        if case == "malformed-expected-sidecar":
            sidecar.write_text("{invalid fixture")
        if case == "malformed-upgrade-ledger":
            (folder / "state_upgrade.json").write_text("{invalid fixture")
        socket_path = folder / "engine.sock"
        env = {
            "PATH": f"{executable_dir}:/usr/bin:/bin",
            "HOME": str(home),
            "DOCKER_CONFIG": str(docker_config),
            "DOCKER_HOST": f"unix://{socket_path}",
            "GUERITE_STATE_FILE": str(folder / "state.json"),
            "GUERITE_RUN_ONCE": "true",
            "GUERITE_HTTP_API": "false",
            "GUERITE_DOCKER_CONNECT_RETRIES": "0",
            "GUERITE_LOG_LEVEL": "INFO",
            "GUERITE_HEALTH_CHECK_TIMEOUT_SECONDS": "3",
            "TZ": "UTC",
            "PYTHONPATH": str(ROOT),
            "PYTHONDONTWRITEBYTECODE": "1",
            "PYTHONHASHSEED": "0",
        }
        with LabEngine(socket_path, case) as engine:
            process = subprocess.run(
                command,
                check=False,
                cwd=folder,
                env=env,
                text=True,
                capture_output=True,
                timeout=16,
            )
        trace = engine.transcript.snapshot()
        assert not trace["errors"], (case, trace["errors"])
        create_env = next(
            (
                req["body"].get("Env")
                for req in trace["mutation_requests"]
                if isinstance(req.get("body"), dict) and "Env" in req["body"]
            ),
            None,
        )
        return {
            "exit": process.returncode,
            "reads": trace["reads"],
            "mutations": trace["mutations"],
            "create_env": create_env,
            "authorization": engine.auth,
            "health": engine.health_inspections,
            "output": process.stdout + process.stderr,
            "sidecar": sidecar.read_text() if sidecar.is_file() else None,
            "sidecar_is_dir": sidecar.is_dir(),
            "write_failure_injected": engine.write_failure_injected,
        }


def verify(candidate, receipts):
    oracle = [sys.executable, "-m", "guerite"]
    results = {}

    def compare(case):
        python, rust = run(case, oracle), run(case, [str(candidate)])
        results[case] = {"python": python, "rust": rust}
        return python, rust

    for case in (
        "registry-auth",
        "registry-helper",
        "registry-credential-store",
        "registry-other-host",
        "public-registry",
    ):
        python, rust = compare(case)
        assert (
            python["exit"] == rust["exit"] == 0
            and python["mutations"] == rust["mutations"]
        ), case
        assert len(rust["mutations"]) == 8
        authenticated = case in AUTH_CASES
        assert (
            python["authorization"]
            == rust["authorization"]
            == [{"sent": authenticated, "matches_fixture": authenticated}]
        ), case
    for case in ("plain-recreate", "proxy-defaults", "proxy-overrides"):
        python, rust = compare(case)
        assert (
            python["exit"] == rust["exit"] == 0
            and python["mutations"] == rust["mutations"]
        ), case
        assert len(rust["mutations"]) == 6, case
        # Docker-py may prepend both defaults even when the explicit Env list
        # later overrides a key. The candidate sends each added key only once.
        assert dict(item.split("=", 1) for item in rust["create_env"]) == dict(
            item.split("=", 1) for item in python["create_env"]
        ), case
        if case.startswith("proxy-"):
            expected = "http://explicit.invalid" if case == "proxy-overrides" else PROXY
            assert (
                f"HTTP_PROXY={expected}" in rust["create_env"]
                and f"http_proxy={PROXY}" in rust["create_env"]
            )
    for case, observations in HEALTH_CASES.items():
        python, rust = compare(case)
        assert python["exit"] == rust["exit"] == 0 and python["health"] == rust[
            "health"
        ] == list(observations)
        assert python["mutations"] == rust["mutations"] and len(rust["mutations"]) == (
            0 if observations[1] == "healthy" else 6
        ), case
    for case, diagnostic in [
        ("pull-http-error", "Docker image pull failed"),
        ("restart-http-error", "Docker restart failed"),
    ]:
        python, rust = compare(case)
        assert (
            python["exit"] == rust["exit"] == 0
            and python["mutations"] == rust["mutations"]
        ), case
        assert diagnostic in rust["output"] and DUMMY_SECRET not in rust["output"], case
    python, rust = compare("malformed-expected-sidecar")
    assert (
        python["exit"] == rust["exit"] == 0
        and python["mutations"] == rust["mutations"]
        and len(rust["mutations"]) == 6
    )
    assert (
        rust["sidecar"] == "{invalid fixture"
        and "list:all" not in rust["reads"]
        and "monitoring disabled" in rust["output"]
    )
    python, rust = compare("malformed-upgrade-ledger")
    assert python["exit"] == 0 and rust["exit"] == 1 and not rust["mutations"]
    rust = results["sidecar-write-failure"] = run(
        "sidecar-write-failure", [str(candidate)]
    )
    assert (
        rust["exit"] == 0
        and rust["mutations"] == [f"restart:{ORIGINAL}"]
        and rust["write_failure_injected"]
    )
    assert (
        rust["sidecar_is_dir"]
        and "disabled after a reconciliation error" in rust["output"]
    )
    for case in ("pull-stream-error", "oversized-pull-record", "empty-pull-response"):
        # Native safety deliberately differs from the Python SDK for an HTTP 200 progress failure.
        python, rust = compare(case)
        assert python["exit"] == rust["exit"] == 0 and len(python["mutations"]) == 8
        assert (
            rust["mutations"] == [f"pull:{REGISTRY}/example/demo"]
            and f"inspect-image:{REF}" not in rust["reads"]
        )
        assert (
            "Docker image pull failed" in rust["output"]
            and DUMMY_SECRET not in rust["output"]
        )
    for result in results.values():
        for observation in result.values() if "python" in result else (result,):
            observation["output"] = observation["output"].replace(
                DUMMY_SECRET, "[fixture-body-redacted]"
            )
    receipts.write_text(json.dumps(results, indent=2) + "\n")
    print(f"{len(results)} audit compatibility cases passed")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--candidate", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    verify(args.candidate.resolve(strict=True), args.output)


if __name__ == "__main__":
    main()
