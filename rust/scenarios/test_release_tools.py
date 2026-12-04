"""Check failure and cleanup behavior of the migration verification tools."""

import importlib.util
import json
import shlex
import subprocess
import unittest
from contextlib import redirect_stdout
from io import StringIO
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from rust.native.tools import check_monitor_parity as monitor_parity
from rust.schedule.tools import check_parity as schedule_parity

PROCESS_CHECK = Path(__file__).resolve().parents[1] / "verify-process-lifecycle.py"
process_spec = importlib.util.spec_from_file_location("process_lifecycle", PROCESS_CHECK)
process_check = importlib.util.module_from_spec(process_spec)
process_spec.loader.exec_module(process_check)


def command_output(stdout="", stderr="", status=0):
    return subprocess.CompletedProcess(["fixture"], status, stdout, stderr)


class MonitorParityTests(unittest.TestCase):
    def test_numeric_result_does_not_match_python_event_bool(self):
        request = {"op": "event", "event": {"Type": "network", "Action": "connect"}}
        self.assertIs(monitor_parity.python_result(request), False)
        output = StringIO()
        with (
            patch.object(monitor_parity, "CASES", [request]),
            patch.object(monitor_parity, "build_example", return_value="unused"),
            patch.object(monitor_parity.subprocess, "run", side_effect=[
                command_output(stderr="invalid container fixture", status=2),
                command_output(stdout="0\n"),
            ]),
            redirect_stdout(output),
        ):
            self.assertEqual(monitor_parity.main(), 1)
        self.assertIn("Python=False, Rust=0", output.getvalue())

    def test_malformed_probe_must_fail_with_a_diagnostic(self):
        with patch.object(monitor_parity.subprocess, "run", return_value=command_output()):
            with self.assertRaisesRegex(SystemExit, "swallowed a malformed"):
                monitor_parity.verify_probe_rejects_malformed("unused")

    def test_topology_accepts_ties_but_rejects_dependency_reversal_and_bad_types(self):
        expected = ["db", "cache", "app"]
        request = {"dependencies": {"app": ["db", "cache"]}}
        self.assertTrue(monitor_parity.equivalent_topology(expected, ["cache", "db", "app"], request))
        self.assertFalse(monitor_parity.equivalent_topology(expected, ["app", "db", "cache"], request))
        self.assertFalse(monitor_parity.equivalent_topology(expected, ["db", False, "app"], request))


class ScheduleParityTests(unittest.TestCase):
    def test_update_only_writes_after_the_rust_probe_matches_types(self):
        request = {
            "op": "match",
            "expression": "* * * * *",
            "clock": schedule_parity.clock("2025-01-01T00:00:00+00:00", "UTC"),
        }
        self.assertEqual(schedule_parity.python_results([request]), [{"matches": True}])
        with TemporaryDirectory() as temp:
            path = Path(temp) / "cases.json"
            path.write_text("original\n", encoding="utf-8")
            with (
                patch.object(schedule_parity, "CASES", path),
                patch.object(schedule_parity, "REQUESTS", [request]),
                patch.object(schedule_parity, "cargo_binary", return_value=Path("unused")),
                patch.object(schedule_parity.subprocess, "run", side_effect=[
                    command_output(stdout='[{"matches":1}]'),
                    command_output(stdout='[{"matches":true}]'),
                ]),
                redirect_stdout(StringIO()),
            ):
                with self.assertRaisesRegex(SystemExit, "case 0 mismatch"):
                    schedule_parity.main(["--update"])
                self.assertEqual(path.read_text(encoding="utf-8"), "original\n")
                self.assertEqual(schedule_parity.main(["--update"]), 0)
            self.assertIs(json.loads(path.read_text(encoding="utf-8"))["expected"][0]["matches"], True)

    def test_cargo_output_requires_one_executable(self):
        artifact = {"reason": "compiler-artifact", "target": {"name": "schedule_json"}, "executable": "/tmp/probe"}
        with patch.object(schedule_parity.subprocess, "run", return_value=command_output(stdout=json.dumps(artifact))):
            self.assertEqual(schedule_parity.cargo_binary(), Path("/tmp/probe"))
        with patch.object(schedule_parity.subprocess, "run", return_value=command_output(stdout=(json.dumps(artifact) + "\n") * 2)):
            with self.assertRaisesRegex(SystemExit, "reported 2"):
                schedule_parity.cargo_binary()


class ProcessLifecycleTests(unittest.TestCase):
    def test_descendants_follow_only_the_selected_tree(self):
        with TemporaryDirectory() as temp:
            proc = Path(temp)
            for pid, parent in [(2, 1), (3, 2), (4, 1)]:
                entry = proc / str(pid)
                entry.mkdir()
                (entry / "status").write_text(f"Name:\tfixture\nPPid:\t{parent}\n", encoding="utf-8")
            (proc / "5").mkdir()  # A PID may vanish during enumeration.
            self.assertEqual(process_check.descendants(2, proc), {3})

    def test_real_child_exit_reports_status_and_receives_fixture_owned_tmpdir(self):
        with TemporaryDirectory() as temp:
            root = Path(temp)
            fixture = root / "fixture"
            fixture.mkdir()
            observed = root / "observed-tmpdir"
            binary = root / "exit-early"
            binary.write_text(f'#!/bin/sh\nprintf "%s" "$TMPDIR" > {shlex.quote(str(observed))}\nexit 7\n', encoding="utf-8")
            binary.chmod(0o700)
            with self.assertRaisesRegex(SystemExit, "exited before readiness: 7"):
                process_check.run_case(root, binary, fixture, abrupt=False)
            self.assertEqual(observed.read_text(encoding="utf-8"), str(fixture))

    def test_main_checks_both_shutdown_modes_in_a_private_directory(self):
        with TemporaryDirectory() as temp:
            binary = Path(temp) / "fixture"
            binary.touch()
            output = StringIO()
            with patch.object(process_check, "run_case", side_effect=[2, 3]) as run, redirect_stdout(output):
                self.assertEqual(process_check.main([str(binary)]), 0)
            self.assertEqual([call.kwargs["abrupt"] for call in run.call_args_list], [False, True])
            self.assertEqual(run.call_args_list[0].args[2], run.call_args_list[1].args[2])
            self.assertFalse(run.call_args_list[0].args[2].exists())
            self.assertIn("graceful 2 descendants and abrupt 3 descendants cleaned", output.getvalue())
