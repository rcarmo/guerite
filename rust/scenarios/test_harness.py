from __future__ import annotations

import json
import os
import pathlib
import socket
import subprocess
import tempfile
import unittest
import urllib.parse

from harness import (
    CANDIDATE_ROLE,
    ORACLE_ROLE,
    PROVENANCE_SCHEMA,
    FakeEngine,
    FakeNotificationSink,
    Transcript,
    _build_environment,
    compare_results,
    run_scenario,
)

HERE = pathlib.Path(__file__).resolve().parent
REPOSITORY = HERE.parents[1]
PYTHON = REPOSITORY / ".venv" / "bin" / "python"


def unix_request(
    socket_path: pathlib.Path,
    method: str,
    path: str,
    body: bytes = b"",
    headers: dict[str, str] | None = None,
) -> tuple[int, dict[str, str], bytes]:
    connection = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    connection.settimeout(5)
    connection.connect(str(socket_path))
    request_headers = {"Host": "localhost", "Connection": "close", **(headers or {})}
    request = [f"{method} {path} HTTP/1.1"]
    if body:
        request_headers["Content-Length"] = str(len(body))
    request.extend(f"{key}: {value}" for key, value in request_headers.items())
    connection.sendall("\r\n".join(request).encode() + b"\r\n\r\n" + body)
    received = b""
    while True:
        part = connection.recv(65536)
        if not part:
            break
        received += part
    connection.close()
    header, payload = received.split(b"\r\n\r\n", 1)
    lines = header.decode().split("\r\n")
    status = int(lines[0].split()[1])
    response_headers = {}
    for line in lines[1:]:
        if ":" in line:
            name, value = line.split(":", 1)
            response_headers[name.lower()] = value.strip()
    return status, response_headers, payload


def base_spec() -> dict:
    return {
        "containers": [
            {
                "id": "app-0001",
                "name": "app",
                "image": "example.invalid/app:stable",
                "image_id": "sha256:app-v1",
                "labels": {"guerite.restart": "* * * * *"},
                "state": "running",
            },
            {
                "id": "plain-0001",
                "name": "plain",
                "image": "example.invalid/plain:stable",
                "image_id": "sha256:plain-v1",
                "labels": {},
                "state": "running",
            },
        ],
        "images": [
            {"id": "sha256:app-v1", "tags": ["example.invalid/app:stable"]},
            {"id": "sha256:plain-v1", "tags": ["example.invalid/plain:stable"]},
        ],
    }


class FakeEngineProtocolTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.socket_path = pathlib.Path(self.temp.name) / "docker.sock"

    def tearDown(self) -> None:
        self.temp.cleanup()

    def request(self, method: str, path: str, body: bytes = b""):
        return unix_request(self.socket_path, method, path, body)

    def test_negotiation_label_filter_inspect_image_and_events(self) -> None:
        spec = base_spec()
        spec["events"] = [
            {
                "Type": "container",
                "Action": "restart",
                "id": "app-0001",
                "Actor": {
                    "ID": "app-0001",
                    "Attributes": {"name": "app", "guerite.restart": "* * * * *"},
                },
            }
        ]
        with FakeEngine(spec, self.socket_path) as engine:
            status, _, payload = self.request("GET", "/v1.45/version")
            self.assertEqual(status, 200)
            self.assertEqual(json.loads(payload)["ApiVersion"], "1.45")

            status, _, payload = self.request("GET", "/v1.45/_ping")
            self.assertEqual(status, 200)
            self.assertEqual(payload, b"OK")

            filters = urllib.parse.quote(
                json.dumps({"label": "guerite.restart"}), safe=""
            )
            status, _, payload = self.request(
                "GET", f"/v1.45/containers/json?filters={filters}"
            )
            self.assertEqual(status, 200)
            self.assertEqual([item["Id"] for item in json.loads(payload)], ["app-0001"])

            status, _, payload = self.request("GET", "/v1.45/containers/app-0001/json")
            self.assertEqual(status, 200)
            self.assertEqual(
                json.loads(payload)["Config"]["Image"], "example.invalid/app:stable"
            )

            status, _, payload = self.request("GET", "/v1.45/images/sha256:app-v1/json")
            self.assertEqual(status, 200)
            self.assertEqual(
                json.loads(payload)["RepoTags"], ["example.invalid/app:stable"]
            )

            status, _, payload = self.request("GET", "/v1.45/events")
            self.assertEqual(status, 200)
            event = json.loads(payload.splitlines()[0])
            self.assertEqual(event["Action"], "restart")
            self.assertEqual(
                engine.transcript.snapshot()["reads"],
                [
                    "version",
                    "ping",
                    "list:guerite.restart",
                    "inspect:app-0001",
                    "inspect-image:sha256:app-v1",
                    "events",
                ],
            )

    def test_pull_is_an_authorized_mutation_and_failure_is_transcribed(self) -> None:
        spec = base_spec()
        spec["expected_mutations"] = ["pull:example.invalid/new:stable"]
        spec["expected_mutation_requests"] = [
            {
                "method": "POST",
                "query": {"fromImage": "example.invalid/new", "tag": "stable"},
                "body": None,
            }
        ]
        spec["inject_failures"] = {"pull:example.invalid/new:stable": [500]}
        with FakeEngine(spec, self.socket_path) as engine:
            status, _, _ = self.request(
                "POST",
                "/v1.45/images/create?fromImage=example.invalid/new&tag=stable",
            )
            self.assertEqual(status, 500)
            transcript = engine.transcript.snapshot()
            self.assertEqual(transcript["reads"], [])
            self.assertEqual(
                transcript["mutations"], ["pull:example.invalid/new:stable"]
            )

    def test_unsupported_api_version_is_rejected(self) -> None:
        with FakeEngine(base_spec(), self.socket_path) as engine:
            status, _, payload = self.request("GET", "/v1.99/containers/json")
            self.assertEqual(status, 400)
            self.assertIn(
                "unsupported Docker API version", json.loads(payload)["message"]
            )
            self.assertTrue(engine.transcript.snapshot()["errors"])

    def test_list_excludes_stopped_unless_all_is_true(self) -> None:
        spec = base_spec()
        spec["containers"][1]["state"] = "exited"
        with FakeEngine(spec, self.socket_path):
            filters = urllib.parse.quote(json.dumps({"label": []}), safe="")
            status, _, payload = self.request(
                "GET", f"/v1.45/containers/json?filters={filters}&all=0"
            )
            self.assertEqual(status, 200)
            self.assertEqual([item["Id"] for item in json.loads(payload)], ["app-0001"])
            status, _, payload = self.request(
                "GET", f"/v1.45/containers/json?filters={filters}&all=1"
            )
            self.assertEqual(status, 200)
            self.assertEqual(
                {item["Id"] for item in json.loads(payload)},
                {"app-0001", "plain-0001"},
            )

    def test_duplicate_query_keys_are_not_normalized_away(self) -> None:
        with FakeEngine(base_spec(), self.socket_path) as engine:
            status, _, payload = self.request(
                "GET", "/v1.45/containers/json?all=true&%61ll=false"
            )
            self.assertEqual(status, 400)
            self.assertEqual(
                json.loads(payload)["message"], "duplicate Docker query parameter"
            )
            self.assertTrue(engine.transcript.snapshot()["errors"])

    def test_restart_mutation_and_unexpected_mutation_are_fail_closed(self) -> None:
        spec = base_spec()
        spec["expected_mutations"] = ["restart:app-0001"]
        spec["expected_mutation_requests"] = [
            {"method": "POST", "query": {"t": "10"}, "body": None}
        ]
        with FakeEngine(spec, self.socket_path) as engine:
            status, _, _ = self.request(
                "POST", "/v1.45/containers/app-0001/restart?t=10"
            )
            self.assertEqual(status, 204)
            status, _, payload = self.request(
                "POST", "/v1.45/containers/app-0001/stop?t=10"
            )
            self.assertEqual(status, 500)
            self.assertIn("unexpected request", json.loads(payload)["message"])
            snapshot = engine.transcript.snapshot()
            self.assertEqual(snapshot["mutations"], ["restart:app-0001"])
            self.assertTrue(snapshot["errors"])

    def test_invalid_create_payload_is_recorded_and_not_applied(self) -> None:
        spec = base_spec()
        spec["expected_mutations"] = ["create:new-app"]
        spec["expected_mutation_requests"] = [
            {"method": "POST", "query": {"name": "new-app"}, "body": {}}
        ]
        with FakeEngine(spec, self.socket_path) as engine:
            status, _, payload = self.request(
                "POST", "/v1.45/containers/create?name=new-app", b"not-json"
            )
            self.assertEqual(status, 400)
            self.assertEqual(json.loads(payload)["message"], "invalid create body")
            transcript = engine.transcript.snapshot()
            self.assertEqual(transcript["mutations"], [])
            self.assertTrue(transcript["errors"])

    def test_rejected_mutation_captures_sanitized_private_request(self) -> None:
        spec = base_spec()
        spec["expected_mutations"] = ["create:new-app"]
        spec["expected_mutation_requests"] = [
            {
                "method": "POST",
                "query": {"name": "new-app"},
                "body": {"Image": "expected"},
            }
        ]
        with FakeEngine(spec, self.socket_path) as engine:
            status, _, _ = self.request(
                "POST",
                "/v1.45/containers/create?name=new-app",
                json.dumps(
                    {
                        "Image": "fixture-image",
                        "Env": ["DEPLOYMENT_TOKEN=not-a-real-secret"],
                        "Labels": {"auth": "private"},
                    }
                ).encode(),
            )
            self.assertEqual(status, 500)
            rejected = engine.transcript.snapshot()["rejected_mutations"]
            self.assertEqual(rejected[0]["request"]["body"]["Env"], ["<redacted>"])
            self.assertEqual(
                rejected[0]["request"]["body"]["Labels"]["auth"], "<redacted>"
            )
            self.assertEqual(rejected[0]["request"]["body"]["Image"], "fixture-image")

    def test_mutation_payload_mismatch_fails_before_effect(self) -> None:
        spec = base_spec()
        spec["expected_mutations"] = ["restart:app-0001"]
        spec["expected_mutation_requests"] = [
            {"method": "POST", "query": {"t": "99"}, "body": None}
        ]
        with FakeEngine(spec, self.socket_path) as engine:
            status, _, payload = self.request(
                "POST", "/v1.45/containers/app-0001/restart?t=10"
            )
            self.assertEqual(status, 500)
            self.assertIn("unexpected request", json.loads(payload)["message"])
            transcript = engine.transcript.snapshot()
            self.assertEqual(transcript["mutations"], [])
            self.assertTrue(transcript["errors"])

    def test_mutation_expectations_require_matching_request_entries(self) -> None:
        spec = base_spec()
        spec["expected_mutations"] = ["restart:app-0001"]
        with self.assertRaisesRegex(ValueError, "exactly one entry"):
            FakeEngine(spec, self.socket_path)

    def test_recreate_failure_rolls_model_back_in_required_order(self) -> None:
        spec = base_spec()
        spec["expected_mutations"] = [
            "rename:app-0001:app-guerite-old-app-0001",
            "create:app-guerite-new-app-0001",
            "stop:app-0001",
            "start:new-1",
            "remove:new-1:force=true",
            "rename:app-0001:app",
            "start:app-0001",
        ]
        spec["expected_mutation_requests"] = [
            {
                "method": "POST",
                "query": {"name": "app-guerite-old-app-0001"},
                "body": None,
            },
            {
                "method": "POST",
                "query": {"name": "app-guerite-new-app-0001"},
                "body": {
                    "Image": "example.invalid/app:stable",
                    "Labels": {},
                    "NetworkingConfig": {
                        "EndpointsConfig": {"private": {"Aliases": ["app"]}}
                    },
                },
            },
            {"method": "POST", "query": {"t": "20"}, "body": None},
            {"method": "POST", "query": {}, "body": None},
            {
                "method": "DELETE",
                "query": {"force": "True", "link": "False", "v": "False"},
                "body": None,
            },
            {
                "method": "POST",
                "query": {"name": "app"},
                "body": None,
            },
            {"method": "POST", "query": {}, "body": None},
        ]
        spec["inject_failures"] = {"start:new-1": [500]}
        with FakeEngine(spec, self.socket_path) as engine:
            self.assertEqual(
                self.request(
                    "POST",
                    "/v1.45/containers/app-0001/rename?name=app-guerite-old-app-0001",
                )[0],
                204,
            )
            status, _, payload = self.request(
                "POST",
                "/v1.45/containers/create?name=app-guerite-new-app-0001",
                json.dumps(
                    {
                        "Image": "example.invalid/app:stable",
                        "Labels": {},
                        "NetworkingConfig": {
                            "EndpointsConfig": {"private": {"Aliases": ["app"]}}
                        },
                    }
                ).encode(),
            )
            self.assertEqual(status, 201)
            self.assertEqual(json.loads(payload)["Id"], "new-1")
            self.assertEqual(
                engine.model.containers["new-1"]["networks"],
                {"private": {"Aliases": ["app"]}},
            )
            self.assertEqual(
                self.request("POST", "/v1.45/containers/app-0001/stop?t=20")[0], 204
            )
            self.assertEqual(
                self.request("POST", "/v1.45/containers/new-1/start")[0], 500
            )
            self.assertEqual(
                self.request(
                    "DELETE", "/v1.45/containers/new-1?force=True&link=False&v=False"
                )[0],
                204,
            )
            self.assertEqual(
                self.request("POST", "/v1.45/containers/app-0001/rename?name=app")[0],
                204,
            )
            self.assertEqual(
                self.request("POST", "/v1.45/containers/app-0001/start")[0], 204
            )
            model = engine.model.public_snapshot()
            restored = next(
                item for item in model["containers"] if item["id"] == "app-0001"
            )
            self.assertEqual(restored["name"], "app")
            self.assertEqual(restored["state"], "running")
            self.assertEqual(
                engine.transcript.snapshot()["mutations"], spec["expected_mutations"]
            )


class EnvironmentSafetyTests(unittest.TestCase):
    def build(self, scenario: dict) -> dict[str, str]:
        with tempfile.TemporaryDirectory() as temporary:
            root = pathlib.Path(temporary)
            return _build_environment(
                scenario,
                root / "docker.sock",
                "http://127.0.0.1:9/private",
                root / "state.json",
            )

    def test_environment_is_allowlisted_and_runtime_safety_keys_win(self) -> None:
        env = self.build(
            {
                "environment": {
                    "GUERITE_NOTIFICATIONS": "restart",
                    "GUERITE_HTTP_API": "true",
                    "GUERITE_HTTP_API_HOST": "0.0.0.0",
                }
            }
        )
        self.assertEqual(env["GUERITE_NOTIFICATIONS"], "restart")
        self.assertEqual(env["GUERITE_HTTP_API_HOST"], "127.0.0.1")
        self.assertEqual(env["GUERITE_LIFECYCLE_HOOKS"], "false")
        self.assertFalse(any("PROXY" in key.upper() for key in env))

    def test_json_cannot_override_repository_root(self) -> None:
        with self.assertRaisesRegex(ValueError, "repo_root override"):
            self.build({"repo_root": "/tmp/untrusted-repository"})

    def test_fixture_launcher_rejects_missing_native_binary(self) -> None:
        launcher = REPOSITORY / "rust" / "fixtures" / "guerite_launcher.py"
        completed = subprocess.run(
            [str(PYTHON), str(launcher), "--native-binary", "/missing/native"],
            cwd=REPOSITORY,
            env={"PATH": os.environ.get("PATH", ""), "PORT": "38081"},
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
        self.assertNotEqual(completed.returncode, 0)
        self.assertIn("native binary is not a file", completed.stderr)

    def test_native_launcher_child_receives_only_fixture_environment(self) -> None:
        launcher = REPOSITORY / "rust" / "fixtures" / "guerite_launcher.py"
        with tempfile.TemporaryDirectory() as temporary:
            output = pathlib.Path(temporary) / "environment.json"
            native = pathlib.Path(temporary) / "native-probe"
            native.write_text(
                "#!/bin/sh\n"
                "python3 -c 'import json,os,sys; "
                'json.dump(dict(os.environ), open(sys.argv[1], "w"))\' '
                f"'{output}'\n"
            )
            native.chmod(0o755)
            completed = subprocess.run(
                [str(PYTHON), str(launcher), "--native-binary", str(native)],
                cwd=REPOSITORY,
                env={
                    "PATH": os.environ.get("PATH", ""),
                    "PORT": "38082",
                    "HTTPS_PROXY": "http://deployed.invalid",
                    "GUERITE_PUSHOVER_TOKEN": "secret",
                },
                capture_output=True,
                text=True,
                timeout=10,
                check=False,
            )
            self.assertEqual(completed.returncode, 0, completed.stderr)
            child_env = json.loads(output.read_text())
            self.assertNotIn("HTTPS_PROXY", child_env)
            self.assertNotIn("GUERITE_PUSHOVER_TOKEN", child_env)
            self.assertTrue(child_env["DOCKER_HOST"].startswith("tcp://127.0.0.1:"))
            self.assertEqual(child_env["PYTHONPATH"], str(REPOSITORY))
            self.assertNotEqual(child_env["HOME"], os.environ.get("HOME"))

    def test_environment_rejects_unknown_proxy_secret_and_transport_keys(self) -> None:
        for key in [
            "HTTPS_PROXY",
            "DEPLOYMENT_TOKEN",
            "GUERITE_PUSHOVER_TOKEN",
            "GUERITE_WEBHOOK_URL",
            "DOCKER_HOST",
            "GUERITE_LIFECYCLE_HOOKS",
        ]:
            with (
                self.subTest(key=key),
                self.assertRaisesRegex(ValueError, "non-allowlisted"),
            ):
                self.build({"environment": {key: "unsafe"}})


class NotificationSinkTests(unittest.TestCase):
    def test_loopback_webhook_records_only_payload_and_headers(self) -> None:
        transcript = Transcript()
        with FakeNotificationSink(transcript) as sink:
            body = b'{"x":"y"}'
            request = (
                "POST /webhook HTTP/1.1\r\n"
                "Host: localhost\r\n"
                "Content-Type: application/json\r\n"
                f"Content-Length: {len(body)}\r\n"
                "Connection: close\r\n\r\n"
            ).encode() + body
            parsed = urllib.parse.urlsplit(sink.url)
            connection = socket.create_connection(
                (parsed.hostname, parsed.port), timeout=5
            )
            connection.sendall(request)
            connection.recv(4096)
            connection.close()
        self.assertEqual(
            transcript.snapshot()["notifications"],
            [
                {
                    "path": "/webhook",
                    "content_type": "application/json",
                    "body": {"x": "y"},
                }
            ],
        )


class ResultComparisonTests(unittest.TestCase):
    @staticmethod
    def comparison_fixture() -> tuple[dict, dict]:
        provenance = {
            "schema": PROVENANCE_SCHEMA,
            "scenario": "example",
            "sha256": "0" * 64,
            "repository": str(REPOSITORY),
            "role": ORACLE_ROLE,
            "interpreter": str(PYTHON),
            "command": [str(PYTHON), "-m", "guerite"],
        }
        transcript = {
            "reads": ["version", "list:all", "inspect:app", "inspect-image:app-v1"],
            "mutations": ["remove:old"],
            "mutation_requests": [
                {
                    "method": "DELETE",
                    "query": {"force": "true", "v": "False", "link": "False"},
                    "body": None,
                }
            ],
            "rejected_mutations": [],
            "notifications": [],
            "errors": [],
        }

        def result(role: str) -> dict:
            copied_transcript = json.loads(json.dumps(transcript))
            value = {
                "passed": True,
                "provenance": {**provenance, "role": role},
                "model": {},
                "state_files": {},
                "transcript": copied_transcript,
            }
            value["comparison"] = {
                "model": {},
                "state_files": {},
                "transcript": json.loads(json.dumps(transcript)),
            }
            return value

        return result(ORACLE_ROLE), result(CANDIDATE_ROLE)

    def test_remove_force_false_is_never_normalized_as_true(self) -> None:
        left, right = self.comparison_fixture()
        right["comparison"]["transcript"]["mutation_requests"][0]["query"] = {
            "force": "false",
            "v": "False",
            "link": "False",
        }
        self.assertFalse(compare_results(left, right))

    def test_non_boolean_remove_query_values_are_not_normalized(self) -> None:
        left, right = self.comparison_fixture()
        right["comparison"]["transcript"]["mutation_requests"][0]["query"] = {
            "force": "1",
        }
        self.assertFalse(compare_results(left, right))

    def test_remove_volume_true_is_never_normalized_as_absent(self) -> None:
        left, right = self.comparison_fixture()
        right["comparison"]["transcript"]["mutation_requests"][0]["query"] = {
            "force": "true",
            "v": "true",
        }
        self.assertFalse(compare_results(left, right))

    def test_only_reviewed_protocol_differences_normalize(self) -> None:
        left, right = self.comparison_fixture()
        right["comparison"]["transcript"]["reads"] = [
            "version",
            "version",
            "list:all",
            "inspect:app",
            "inspect:app",
            "inspect-image:sha256:app-v1",
        ]
        right["comparison"]["transcript"]["mutation_requests"][0]["query"] = {
            "force": "true"
        }
        self.assertTrue(compare_results(left, right))

    def test_normalization_cannot_hide_effect_state_payload_or_hostname_changes(
        self,
    ) -> None:
        left, right = self.comparison_fixture()
        baseline = json.loads(json.dumps(right))
        for mutator in [
            lambda value: value["comparison"]["model"].update({"changed": True}),
            lambda value: value["comparison"]["state_files"].update({"state.json": {}}),
            lambda value: value["comparison"]["transcript"]["mutations"].append(
                "start:new"
            ),
            lambda value: (
                value["comparison"]["transcript"]["mutation_requests"][0][
                    "body"
                ].update({})
                if False
                else value["comparison"]["transcript"]["mutation_requests"][
                    0
                ].__setitem__("body", {"Image": "wrong"})
            ),
            lambda value: value["comparison"]["transcript"]["notifications"].append(
                {"body": {"title": "Guerite on native-host"}}
            ),
            lambda value: value["comparison"]["transcript"]["reads"].append(
                "list:other"
            ),
            lambda value: value["comparison"]["transcript"][
                "rejected_mutations"
            ].append({"operation": "create:x"}),
        ]:
            value = json.loads(json.dumps(baseline))
            mutator(value)
            self.assertFalse(compare_results(left, value))

    def test_comparison_orders_mutations_but_ignores_concurrent_read_order(
        self,
    ) -> None:
        provenance = {
            "schema": PROVENANCE_SCHEMA,
            "scenario": "example",
            "sha256": "0" * 64,
            "repository": str(REPOSITORY),
            "role": ORACLE_ROLE,
            "interpreter": str(PYTHON),
            "command": [str(PYTHON), "-m", "guerite"],
        }
        left = {
            "passed": True,
            "provenance": provenance,
            "model": {},
            "state_files": {},
            "transcript": {
                "reads": ["version", "events"],
                "mutations": ["restart:app-0001"],
                "mutation_requests": [
                    {"method": "POST", "query": {"t": "10"}, "body": None}
                ],
                "notifications": [],
                "errors": [],
            },
        }
        right = {
            "passed": True,
            "provenance": {
                **provenance,
                "role": CANDIDATE_ROLE,
                "interpreter": "/tmp/guerite-rust",
                "command": ["/tmp/guerite-rust"],
            },
            "model": {},
            "state_files": {},
            "transcript": {
                "reads": ["events", "version"],
                "mutations": ["restart:app-0001"],
                "mutation_requests": [
                    {"method": "POST", "query": {"t": "10"}, "body": None}
                ],
                "notifications": [],
                "errors": [],
            },
        }
        left["comparison"] = {
            "model": left["model"],
            "state_files": left["state_files"],
            "transcript": left["transcript"],
        }
        right["comparison"] = {
            "model": right["model"],
            "state_files": right["state_files"],
            "transcript": right["transcript"],
        }
        self.assertTrue(compare_results(left, right))
        same_role = {
            **right,
            "provenance": {**right["provenance"], "role": ORACLE_ROLE},
        }
        self.assertFalse(compare_results(left, same_role))
        right["transcript"]["mutations"] = []
        self.assertFalse(compare_results(left, right))
        right["transcript"]["mutations"] = ["restart:app-0001"]
        right["passed"] = False
        self.assertFalse(compare_results(left, right))
        right["passed"] = True
        right["provenance"]["sha256"] = "1" * 64
        self.assertFalse(compare_results(left, right))


class ScenarioRunnerSafetyTests(unittest.TestCase):
    def write_scenario(self, root: pathlib.Path, **overrides) -> pathlib.Path:
        scenario = {
            "name": "runner-negative",
            "containers": [],
            "images": [],
            "expected_reads": [],
            "expected_state_files": {},
            "expected_mutations": [],
            "expected_mutation_requests": [],
            "expected_notifications": [],
            "expected_model": {"containers": [], "images": []},
            **overrides,
        }
        path = root / "scenario.json"
        path.write_text(json.dumps(scenario))
        return path

    def test_missing_expectations_require_explicit_skip(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            scenario = self.write_scenario(pathlib.Path(temporary))
            data = json.loads(scenario.read_text())
            data.pop("expected_model")
            scenario.write_text(json.dumps(data))
            with self.assertRaisesRegex(ValueError, "missing expectations"):
                run_scenario(scenario, [str(PYTHON), "-c", "pass"])
            data["skipped_coverage"] = ["model"]
            scenario.write_text(json.dumps(data))
            result = run_scenario(scenario, [str(PYTHON), "-c", "pass"])
            self.assertTrue(result["checks"]["model"])

    def test_timeout_kills_entire_private_process_group(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = pathlib.Path(temporary)
            scenario = self.write_scenario(root, timeout_seconds=0.15)
            command = [
                str(PYTHON),
                "-c",
                (
                    "import subprocess,pathlib; "
                    "p=subprocess.Popen(['sh','-c','echo ready > grandchild-ready; exec sleep 60']); "
                    "pathlib.Path('grandchild-pid').write_text(str(p.pid)); "
                    "p.wait()"
                ),
            ]
            result = run_scenario(scenario, command, work_root=root / "work")
            self.assertFalse(result["checks"]["not_timed_out"])
            pid = int((root / "work" / "grandchild-pid").read_text())
            with self.assertRaises(ProcessLookupError):
                os.kill(pid, 0)

    def test_missing_expected_mutation_fails(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            scenario = self.write_scenario(
                pathlib.Path(temporary),
                expected_mutations=["restart:app-0001"],
                expected_mutation_requests=[
                    {"method": "POST", "query": {"t": "10"}, "body": None}
                ],
            )
            result = run_scenario(scenario, [str(PYTHON), "-c", "pass"])
            self.assertFalse(result["passed"])
            self.assertFalse(result["checks"]["all_expected_mutations_attempted"])

    def test_empty_expected_reads_is_strict_but_missing_is_unspecified(self) -> None:
        probe = (
            "import os; from docker import DockerClient; "
            "DockerClient(base_url=os.environ['DOCKER_HOST']).version()"
        )
        with tempfile.TemporaryDirectory() as temporary:
            root = pathlib.Path(temporary)
            strict = self.write_scenario(root, expected_reads=[])
            result = run_scenario(strict, [str(PYTHON), "-c", probe])
            self.assertFalse(result["passed"])
            self.assertFalse(result["checks"]["reads"])
            unspecified_data = json.loads(strict.read_text())
            unspecified_data.pop("expected_reads")
            unspecified_data["skipped_coverage"] = ["reads"]
            unspecified = root / "unspecified.json"
            unspecified.write_text(json.dumps(unspecified_data))
            result = run_scenario(unspecified, [str(PYTHON), "-c", probe])
            self.assertTrue(result["checks"]["reads"])


class PythonOracleScenarioTests(unittest.TestCase):
    def test_bundled_python_oracle_scenarios(self) -> None:
        command = [str(PYTHON), "-m", "guerite"]
        for scenario in sorted((HERE / "scenarios").glob("*.json")):
            with self.subTest(scenario=scenario.name):
                result = run_scenario(scenario, command, role=ORACLE_ROLE)
                self.assertTrue(
                    result["passed"],
                    json.dumps(result, indent=2, sort_keys=True),
                )


if __name__ == "__main__":
    unittest.main()
