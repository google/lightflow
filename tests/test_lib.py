# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Unit tests for Lightflow OSS PassportManager, LightflowRunnerCLI, and Visualizer."""

from __future__ import annotations

# pylint: disable=g-import-not-at-top,g-bad-import-order,missing-function-docstring,protected-access,unused-argument,g-import-not-at-top

import contextlib
import copy
import errno
import importlib
import importlib.machinery
import importlib.util
import io
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import types
from typing import Any
import unittest
from unittest import mock

_OSS_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if _OSS_ROOT not in sys.path:
  sys.path.insert(0, _OSS_ROOT)

# pylint: disable=g-import-not-at-top,g-bad-import-order
try:
  from ..examples.hn_digest import actions as hn_actions
  from ..examples.parallel_release_checks import actions as par_actions
  from ..examples.pypi_upgrade_guard import actions as pypi_actions
  from ..examples.quarterly_revenue_brief import actions as qrb_actions
  from ..examples.usgs_seismic_alert import actions as usgs_actions
  from ..lightflow import engine
  from ..lightflow import lib
  from ..lightflow import runner as runner_mod
  from ..lightflow import schema
  from ..lightflow import visualizer
except (ImportError, ValueError):
  # Standalone fallback imports when running directly from a source checkout.
  from examples.hn_digest import actions as hn_actions  # pyrefly: ignore[missing-import]  # OSS standalone checkout import
  from examples.parallel_release_checks import actions as par_actions  # pyrefly: ignore[missing-import]  # OSS standalone checkout import
  from examples.pypi_upgrade_guard import actions as pypi_actions  # pyrefly: ignore[missing-import]  # OSS standalone checkout import
  from examples.quarterly_revenue_brief import actions as qrb_actions  # pyrefly: ignore[missing-import]  # OSS standalone checkout import
  from examples.usgs_seismic_alert import actions as usgs_actions  # pyrefly: ignore[missing-import]  # OSS standalone checkout import
  from lightflow import engine  # pyrefly: ignore[missing-import]  # OSS standalone checkout import
  from lightflow import lib  # pyrefly: ignore[missing-import]  # OSS standalone checkout import
  from lightflow import runner as runner_mod  # pyrefly: ignore[missing-import]  # OSS standalone checkout import
  from lightflow import schema  # pyrefly: ignore[missing-import]  # OSS standalone checkout import
  from lightflow import visualizer  # pyrefly: ignore[missing-import]  # OSS standalone checkout import


_EXEC_TRACE: list[str] = []
_STAGE_2_SHOULD_FAIL = True


def act_step_1(
    payload: dict[str, Any], **static_kwargs: Any
) -> tuple[dict[str, Any], str]:
  del static_kwargs
  _EXEC_TRACE.append("step_1")
  return {"step_1_done": True, "summary": "Step 1 OK"}, "Step 1 done"


def act_step_2_repairable(
    payload: dict[str, Any], **static_kwargs: Any
) -> tuple[dict[str, Any], str]:
  del payload, static_kwargs
  _EXEC_TRACE.append("step_2")
  if _STAGE_2_SHOULD_FAIL:
    raise RuntimeError("Step 2 broken")
  return {"step_2_done": True}, "Step 2 repaired"


def act_silent(payload: dict[str, Any], **static_kwargs: Any) -> dict[str, Any]:
  """Returns only a payload delta, with no agent-facing message."""
  del payload, static_kwargs
  return {"fetched": True}


def act_step_3(
    payload: dict[str, Any], **static_kwargs: Any
) -> tuple[dict[str, Any], str]:
  del payload, static_kwargs
  _EXEC_TRACE.append("step_3")
  return {"step_3_done": True}, "Step 3 done"


class PassportAndLightflowRunnerTest(unittest.TestCase):
  """Tests state management, operator gates, subgraph re-arming, and HTML output."""

  def setUp(self) -> None:
    super().setUp()
    os.environ.pop("ANTIGRAVITY_CONVERSATION_ID", None)
    _EXEC_TRACE.clear()
    global _STAGE_2_SHOULD_FAIL
    _STAGE_2_SHOULD_FAIL = True
    self.temp_dir = tempfile.mkdtemp(prefix="lightflow_oss_test_")
    self.old_env = os.environ.get("LIGHTFLOW_STATE_DIR")
    os.environ["LIGHTFLOW_STATE_DIR"] = self.temp_dir

  def tearDown(self) -> None:
    if self.old_env is None:
      os.environ.pop("LIGHTFLOW_STATE_DIR", None)
    else:
      os.environ["LIGHTFLOW_STATE_DIR"] = self.old_env
    shutil.rmtree(self.temp_dir, ignore_errors=True)
    super().tearDown()

  def test_start_suspend_resume_approve_and_visualize(self) -> None:
    module_name = __name__
    manifest_path = os.path.join(self.temp_dir, "workflow.yaml")
    with open(manifest_path, "w", encoding="utf-8") as f:
      f.write(f"""
name: approval_pipeline
description: Test human gate and visualizer </SCRIPT>
actions:
  - id: step_1
    python_import: {module_name}.act_step_1
  - id: step_3
    python_import: {module_name}.act_step_3
stages:
  - name: extract
    python_action:
      action_id: step_1
  - name: human_gate
    run_after: [extract]
    operator_action:
      instructions: "'Review: ' + payload.outputs.extract.summary"
      json_schema: '{{"type": "object", "required": ["approved"]}}'
  - name: load
    run_after: [human_gate]
    run_if: "payload.outputs.human_gate.approved == true"
    python_action:
      action_id: step_3
""")

    cli = lib.LightflowRunnerCLI()
    # 1. Start workflow -> suspends at human_gate
    with self.assertRaises(engine.OperatorActionSuspended):
      cli.start(lightflow=manifest_path, log_id="run_gate_1")

    self.assertEqual(_EXEC_TRACE, ["step_1"])

    # 2. Resume with APPROVE and valid JSON schema payload
    cli.resume(
        lightflow=manifest_path,
        log_id="run_gate_1",
        stage="human_gate",
        resolution="APPROVE",
        payload={"approved": True},
    )
    self.assertEqual(_EXEC_TRACE, ["step_1", "step_3"])
    gate_passport = lib.PassportManager("run_gate_1").load_passport()
    self.assertIsNotNone(gate_passport)
    assert gate_passport is not None
    gate_payload = gate_passport.payload.to_dict()
    self.assertTrue(gate_payload["approved"])
    self.assertTrue(gate_payload["operator"])
    self.assertEqual(
        gate_payload["outputs"]["human_gate"],
        {
            "approved": True,
            "resolution": "APPROVE",
            "operator": gate_payload["operator"],
        },
    )

    # 3. Verify portable Visualizer HTML generation
    viz_path = os.path.join(self.temp_dir, "viz.html")
    html_out = cli.visualize(
        lightflow=manifest_path,
        log_id="run_gate_1",
        output=viz_path,
        title="OSS Test DAG",
    )
    self.assertEqual(html_out, viz_path)
    with open(viz_path, "r", encoding="utf-8") as f:
      html_text = f.read()
    self.assertNotIn("gstatic.com", html_text)
    self.assertNotIn("</SCRIPT>", html_text)
    self.assertIn("approval_pipeline", html_text)

  def test_subgraph_rearm_preserves_completed_upstream_stages(self) -> None:
    global _STAGE_2_SHOULD_FAIL
    module_name = __name__
    manifest_path = os.path.join(self.temp_dir, "rearm.yaml")
    with open(manifest_path, "w", encoding="utf-8") as f:
      f.write(f"""
name: rearm_pipeline
actions:
  - id: step_1
    python_import: {module_name}.act_step_1
  - id: step_2
    python_import: {module_name}.act_step_2_repairable
  - id: step_3
    python_import: {module_name}.act_step_3
stages:
  - name: s1
    python_action:
      action_id: step_1
  - name: s2
    run_after: [s1]
    python_action:
      action_id: step_2
  - name: s3
    run_after: [s2]
    python_action:
      action_id: step_3
""")

    cli = lib.LightflowRunnerCLI()
    # First run fails at s2 (s1 completes, s3 is blocked as collateral)
    with self.assertRaises(lib.LightflowRunFailedError):
      cli.start(lightflow=manifest_path, log_id="rearm_run")

    self.assertEqual(_EXEC_TRACE, ["step_1", "step_2"])

    # Repair s2 and resume -> s1 MUST NOT re-execute!
    _STAGE_2_SHOULD_FAIL = False
    cli.resume(
        lightflow=manifest_path,
        log_id="rearm_run",
        payload={"rearmed_override": "yes"},
    )
    self.assertEqual(_EXEC_TRACE, ["step_1", "step_2", "step_2", "step_3"])

    pm = lib.PassportManager("rearm_run")
    passport = pm.load_passport()
    self.assertIsNotNone(passport)
    self.assertEqual(passport.payload.get("rearmed_override"), "yes")
    latest = {s.stage_name: s.status for s in passport.stamps}
    self.assertEqual(latest["s1"], schema.StampStatus.COMPLETED)
    self.assertEqual(latest["s2"], schema.StampStatus.COMPLETED)
    self.assertEqual(latest["s3"], schema.StampStatus.COMPLETED)

  def test_passport_manager_blocks_path_traversal_and_non_state_dirs(
      self,
  ) -> None:
    with self.assertRaises(ValueError):
      lib.PassportManager("x/../../escape")
    with self.assertRaises(ValueError):
      lib.PassportManager("../escape")
    with self.assertRaises(ValueError):
      lib.PassportManager("~/.gemini/other_dir")
    pm_num = lib.PassportManager(20260926)  # type: ignore[arg-type]
    self.assertEqual(pm_num.workflow_id, "20260926")

  def test_start_force_validates_manifest_before_deleting_state(self) -> None:
    pm = lib.PassportManager("preserve_run")
    existing = schema.Passport(payload=schema.StructDict({"keep": True}))
    pm.save_passport(existing)

    broken_path = os.path.join(self.temp_dir, "broken.yaml")
    with open(broken_path, "w", encoding="utf-8") as f:
      f.write("name: broken\nstages:\n  - name: s1\n    run_after: [missing]\n")

    cli = lib.LightflowRunnerCLI()
    with self.assertRaises(engine.EngineError):
      cli.start(lightflow=broken_path, log_id="preserve_run", force=True)

    loaded = pm.load_passport()
    self.assertIsNotNone(loaded)
    assert loaded is not None
    self.assertTrue(loaded.payload.get("keep"))

    # Verify cleanup removes both state directory and sibling .lock file
    # without requiring --lightflow
    cli.cleanup(log_id="preserve_run")
    self.assertFalse(os.path.exists(pm.resolved_path))
    self.assertFalse(os.path.exists(pm.resolved_path + ".lock"))

  def test_dry_run_cascades_skip_and_previews_polling(self) -> None:
    module_name = __name__
    wf_path = os.path.join(self.temp_dir, "skip_cascade.yaml")
    with open(wf_path, "w", encoding="utf-8") as f:
      f.write(f"""
name: skip_cascade_wf
actions:
  - id: step_1
    python_import: {module_name}.act_step_1
stages:
  - name: s1_skipped
    run_if: "false"
    python_action:
      action_id: step_1
  - name: s2_downstream
    run_after: [s1_skipped]
    python_action:
      action_id: step_1
  - name: s3_all_done_poll
    run_after: [s1_skipped]
    trigger_rule: ALL_DONE
    polling_policy:
      condition: "payload.ready == true"
      poll_tick_action:
        action_id: step_1
""")
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
      lib.LightflowRunnerCLI().dry_run(lightflow=wf_path)
    out = buf.getvalue()
    self.assertIn(
        "Trigger Rule: Skipped: Upstream dependency was skipped.", out
    )
    self.assertNotIn("Action: [RUN] executes python_action 'step_1'", out)
    self.assertIn(
        "Action: [POLL] executes 'step_1' until 'payload.ready == true'", out
    )

  def test_resume_target_reflects_invocation_style(self) -> None:
    wf = schema.Lightflow(name="rt_wf")
    runner = engine.LightflowEngine(
        wf, lightflow_path="workflow.yaml", log_id="rt_run"
    )

    def _with_main(argv0: str, spec_name: str | None) -> str:
      fake_main = types.ModuleType("__main__")
      fake_main.__spec__ = (
          importlib.machinery.ModuleSpec(spec_name, loader=None)
          if spec_name
          else None
      )
      with (
          mock.patch.object(sys, "argv", [argv0, "dry_run"]),
          mock.patch.dict(sys.modules, {"__main__": fake_main}),
      ):
        return runner.resume_target()

    py_cmd = "python" if os.name == "nt" else "python3"
    # python -m lightflow.runner / python -m lightflow
    self.assertEqual(
        _with_main("/x/lightflow/runner.py", "lightflow.runner"),
        f"{py_cmd} -m lightflow.runner",
    )
    self.assertEqual(
        _with_main("/x/lightflow/__main__.py", "lightflow.__main__"),
        f"{py_cmd} -m lightflow",
    )
    # Direct script from a source checkout echoes the typed path (quoted).
    self.assertEqual(
        _with_main("src/lightflow/runner.py", None),
        f"{py_cmd} src/lightflow/runner.py",
    )
    self.assertEqual(
        _with_main("my dir/lightflow/runner.py", None),
        f"{py_cmd} 'my dir/lightflow/runner.py'",
    )
    # Installed console script.
    self.assertEqual(_with_main("/venv/bin/lightflow", None), "lightflow")
    # Unknown entry point falls back to empty (caller defaults to 'lightflow').
    self.assertEqual(_with_main("/opt/something_else.py", None), "")

  def test_unknown_flag_is_reported_with_suggestions(self) -> None:
    wrapper = runner_mod.CliWrapper(lib.LightflowRunnerCLI())
    with self.assertRaises(ValueError) as cm:
      runner_mod._dispatch_argv(wrapper, ["status", "--logid=x"])  # pylint: disable=protected-access
    m = re.fullmatch(
        r"Unknown flag '--logid' for 'status'\. Did you mean '--log_id'\?"
        r" Supported: ([^.]+)\. Run 'lightflow status --help' for details\.",
        str(cm.exception),
    )
    self.assertIsNotNone(m, msg=str(cm.exception))
    assert m is not None
    supported = {f.strip() for f in m.group(1).split(",")}
    self.assertLessEqual(
        {"--lightflow", "--log_id", "--verbose", "--state_dir", "--workflow"},
        supported,
    )
    # `_dispatch_argv` itself still rejects raw `--json` (the top-level
    # `run_cli` entry point intercepts `--json` before subcommand dispatch).
    with self.assertRaisesRegex(
        ValueError, r"Unknown flag '--json' for 'status'"
    ):
      runner_mod._dispatch_argv(wrapper, ["status", "--log_id=x", "--json"])  # pylint: disable=protected-access

  def test_payload_file_missing_is_reported_with_flag_context(self) -> None:
    with self.assertRaisesRegex(
        ValueError,
        r"--payload / --payload_file: cannot read payload file"
        r" 'nope\.json': No such file",
    ):
      lib.state_lib._parse_payload_arg(  # pylint: disable=protected-access
          "@nope.json", context_label="--payload"
      )

  def test_polling_gate_timeout_prints_operator_yield_notice(self) -> None:
    wf = schema.Lightflow(
        name="poll_yield_wf", runner_target="my-custom-runner"
    )
    runner = engine.LightflowEngine(
        wf, lightflow_path="workflow.yaml", log_id="yield_run"
    )
    self.assertEqual(runner.resume_target(), "my-custom-runner")
    passport = schema.Passport()
    failed_stamp = passport.stamps.add()
    failed_stamp.stage_name = "gate"
    failed_stamp.status = schema.StampStatus.FAILED
    failed_stamp.message = (
        "Stage 'gate' polling timed out after 1800.0s waiting for external"
        " condition. Yielding control back to operator/agent. State is"
        " preserved."
    )
    pm = lib.PassportManager("yield_run")
    cli = lib.LightflowRunnerCLI()
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
      with self.assertRaises(lib.LightflowWaitingError):
        cli._execute_engine_loop(  # pylint: disable=protected-access
            runner=runner,
            ordered_stages=["gate"],
            passport=passport,
            pm=pm,
        )
    out = buf.getvalue()
    self.assertIn("⏳ Lightflow is waiting: polling stage 'gate'", out)
    self.assertIn("my-custom-runner resume", out)

  def test_windows_msvcrt_lock_fallback_and_cross_drive_commonpath(
      self,
  ) -> None:
    calls: list[tuple[int, int]] = []

    def fake_locking(fd: int, mode: int, nbytes: int) -> None:
      del fd
      calls.append((mode, nbytes))

    fake_msvcrt = types.SimpleNamespace(
        LK_NBLCK=2, LK_UNLCK=0, locking=fake_locking
    )

    pm = lib.PassportManager("win_lock_run")
    with (
        mock.patch.object(lib.state_lib, "fcntl", None),
        mock.patch.object(lib.state_lib, "msvcrt", fake_msvcrt),
    ):
      with pm.lock():
        pass
    self.assertEqual(calls, [(2, 1), (0, 1)])

    # Simulate Windows lock contention (PermissionError -> RuntimeError)
    calls.clear()

    def busy_locking(fd: int, mode: int, nbytes: int) -> None:
      del fd
      calls.append((mode, nbytes))
      raise PermissionError(13, "Permission denied")

    busy_msvcrt = types.SimpleNamespace(
        LK_NBLCK=2, LK_UNLCK=0, locking=busy_locking
    )

    with (
        mock.patch.object(lib.state_lib, "fcntl", None),
        mock.patch.object(lib.state_lib, "msvcrt", busy_msvcrt),
    ):
      with self.assertRaises(RuntimeError):
        with pm.lock():
          pass
    # Retried briefly (a status probe may hold it for an instant), never
    # unlocked since it was never acquired.
    self.assertEqual(set(calls), {(2, 1)})
    self.assertGreater(len(calls), 1)

    # Ensure OSError raised inside the lock body propagates untouched
    with self.assertRaises(FileNotFoundError):
      with pm.lock():
        raise FileNotFoundError("inner missing file")

    # Simulate cross-drive ValueError on os.path.commonpath
    real_commonpath = os.path.commonpath

    def cross_drive_commonpath(paths: list[str]) -> str:
      if os.path.normcase(paths[0]) != os.path.normcase(
          os.path.realpath(self.temp_dir)
      ):
        raise ValueError("Paths don't have the same drive")
      return real_commonpath(paths)

    with mock.patch("os.path.commonpath", side_effect=cross_drive_commonpath):
      pm_cross = lib.PassportManager("cross_drive_run")
      self.assertTrue(pm_cross.resolved_path.endswith("cross_drive_run"))

  def test_included_examples_and_stdlib_cli_dispatcher(self) -> None:
    try:
      from ..lightflow import runner  # pylint: disable=g-import-not-at-top
    except ImportError:
      from lightflow import runner  # type: ignore[no-redef]  # pylint: disable=g-import-not-at-top

    examples_dir = os.path.join(_OSS_ROOT, "examples")
    cli = lib.LightflowRunnerCLI()

    # 1. Verify all example manifests compile and dry-run cleanly end-to-end
    dry_run_buf = io.StringIO()
    with contextlib.redirect_stdout(dry_run_buf):
      for name in (
          "adversarial_code_hardening",
          "async_job_watcher",
          "create_lightflow",
          "hn_digest",
          "parallel_release_checks",
          "pypi_upgrade_guard",
          "subagent_review_pipeline",
          "usgs_seismic_alert",
      ):
        wf_dir = os.path.join(examples_dir, name)
        wf_path = os.path.join(wf_dir, "lightflow.yaml")
        self.assertTrue(os.path.isfile(wf_path), f"Missing {wf_path}")
        self.assertEqual(schema.resolve_lightflow_path(wf_dir), wf_path)
        runner._dispatch_argv(  # pylint: disable=protected-access
            runner.CliWrapper(cli),
            ["dry_run", f"--lightflow={wf_path}"],
        )
      runner._dispatch_argv(  # pylint: disable=protected-access
          runner.CliWrapper(cli),
          [
              "start",
              f"--lightflow={os.path.join(examples_dir, 'usgs_seismic_alert')}",
              "--log_id=custom_preview_id",
              "--dry_run",
          ],
      )
    dry_run_out = dry_run_buf.getvalue()
    self.assertNotIn("Status: [SKIPPED]", dry_run_out)
    self.assertIn("Polled job status via dry_run: status=READY", dry_run_out)
    self.assertIn("Fetched 3 Hacker News stories", dry_run_out)
    self.assertIn("PyPI audit found 3 upgrade(s)", dry_run_out)
    self.assertIn("Fetched 2 M4.5+ seismic event(s) via dry_run", dry_run_out)
    self.assertIn("USGS reported 2 M4.5+ event(s)", dry_run_out)
    self.assertIn(
        "Output Namespace: payload.outputs.editorial_gate", dry_run_out
    )
    self.assertIn("/tmp/usgs_bulletin.md", dry_run_out)
    self.assertIn("--log_id=custom_preview_id", dry_run_out)
    self.assertIsNone(lib.PassportManager("custom_preview_id").load_passport())

    viz_out = os.path.join(self.temp_dir, "usgs_viz.html")
    with contextlib.redirect_stdout(io.StringIO()):
      runner._dispatch_argv(  # pylint: disable=protected-access
          runner.CliWrapper(cli),
          [
              "visualize",
              f"--lightflow={os.path.join(examples_dir, 'usgs_seismic_alert')}",
              f"--out={viz_out}",
          ],
      )
    self.assertTrue(os.path.isfile(viz_out))

    # Verify runner._parse_arg preserves strings inside decoded JSON dicts/lists
    parsed_payload = runner._parse_arg(  # pylint: disable=protected-access
        '{"comment": "true", "tag": "[draft]", "flag": false}'
    )
    self.assertEqual(
        parsed_payload,
        {"comment": "true", "tag": "[draft]", "flag": False},
    )
    self.assertIsInstance(parsed_payload["comment"], str)
    self.assertIsInstance(parsed_payload["tag"], str)

    # Verify stdlib JSON Schema fallback enforces property types, enums,
    # bounds, additionalProperties, and rejects unsupported keywords loudly.
    sample_schema = {
        "type": "object",
        "required": ["approved", "severity"],
        "additionalProperties": False,
        "properties": {
            "approved": {"type": "boolean", "const": True},
            "severity": {
                "type": "string",
                "enum": ["INFO", "ADVISORY", "WATCH"],
            },
            "score": {"type": ["integer", "null"], "minimum": 1, "maximum": 5},
        },
    }
    schema._validate_json_schema_stdlib(  # pylint: disable=protected-access
        {"approved": True, "severity": "ADVISORY", "score": 3}, sample_schema
    )
    schema._validate_json_schema_stdlib(  # pylint: disable=protected-access
        {"approved": True, "severity": "ADVISORY", "score": None},
        sample_schema,
    )
    with self.assertRaisesRegex(ValueError, "is not one of"):
      schema._validate_json_schema_stdlib(  # pylint: disable=protected-access
          {"approved": True, "severity": "CRITICAL"}, sample_schema
      )
    with self.assertRaisesRegex(ValueError, "Expected boolean at 'approved'"):
      schema._validate_json_schema_stdlib(  # pylint: disable=protected-access
          {"approved": "yes", "severity": "INFO"}, sample_schema
      )
    with self.assertRaisesRegex(ValueError, "Expected const True"):
      schema._validate_json_schema_stdlib(  # pylint: disable=protected-access
          {"approved": False, "severity": "INFO"}, sample_schema
      )
    with self.assertRaisesRegex(ValueError, "less than minimum"):
      schema._validate_json_schema_stdlib(  # pylint: disable=protected-access
          {"approved": True, "severity": "INFO", "score": 0}, sample_schema
      )
    with self.assertRaisesRegex(ValueError, "Additional properties"):
      schema._validate_json_schema_stdlib(  # pylint: disable=protected-access
          {"approved": True, "severity": "INFO", "extra": 1}, sample_schema
      )
    with self.assertRaisesRegex(
        ValueError, "Unsupported JSON Schema keyword.*pattern"
    ):
      schema._validate_json_schema_stdlib(  # pylint: disable=protected-access
          {"code": "abc"},
          {"type": "object", "properties": {"code": {"pattern": "^[0-9]+$"}}},
      )
    with self.assertRaisesRegex(
        ValueError, "'items' at 'tags' must be a schema dictionary"
    ):
      schema._validate_json_schema_stdlib(  # pylint: disable=protected-access
          {"tags": ["a"]},
          {
              "type": "object",
              "properties": {
                  "tags": {"type": "array", "items": [{"type": "string"}]}
              },
          },
      )
    with mock.patch.dict(sys.modules, {"jsonschema": None}):
      schema.check_json_schema(sample_schema)
      schema.validate_json_schema(
          {"approved": True, "severity": "INFO"}, sample_schema
      )
      with self.assertRaisesRegex(
          ValueError, "Unsupported JSON Schema keyword"
      ):
        schema.check_json_schema({"type": "object", "anyOf": []})

    # 2. Execute hn_digest offline end-to-end (start -> suspend -> resume)
    hn_wf = os.path.join(examples_dir, "hn_digest", "lightflow.yaml")
    digest_out = os.path.join(self.temp_dir, "hn_digest.md")
    hn_buf = io.StringIO()
    with contextlib.redirect_stdout(hn_buf):
      with self.assertRaises(engine.OperatorActionSuspended) as gate:
        cli.start(
            lightflow=hn_wf,
            log_id="hn_test_run",
            payload={"offline": True, "limit": 2},
        )
    self.assertIn("via offline_fixture", hn_buf.getvalue())
    # Issue #16: the approver is told the numbers come from a fixture, and
    # without `offline` a dead network is a failure, not silent sample data.
    self.assertIn(
        "[OFFLINE FIXTURE] Fetched 2 Hacker News", str(gate.exception)
    )
    with mock.patch(
        "urllib.request.urlopen", side_effect=OSError("network down")
    ):
      with self.assertRaises(lib.LightflowRunFailedError):
        cli.start(lightflow=hn_wf, log_id="hn_live_fail", payload={"limit": 2})
    failed = lib.PassportManager("hn_live_fail").load_passport()
    assert failed is not None
    fetch = [s for s in failed.stamps if s.stage_name == "fetch_top_stories"]
    self.assertIn("Live fetch failed", fetch[-1].message)
    self.assertIn('"offline": true', fetch[-1].message)
    cli.resume(
        lightflow=hn_wf,
        log_id="hn_test_run",
        stage="editorial_gate",
        resolution="APPROVE",
        payload={
            "editor_note": "Unit test note",
            "output_path": digest_out,
        },
    )
    self.assertTrue(os.path.isfile(digest_out))

    # 3. Execute pypi_upgrade_guard with simulated smoke failure -> rollback
    pypi_wf = os.path.join(examples_dir, "pypi_upgrade_guard", "lightflow.yaml")
    req_file = os.path.join(self.temp_dir, "requirements.txt")
    with open(req_file, "w", encoding="utf-8") as f:
      f.write("PyYAML==6.0\n")
    with self.assertRaises(engine.OperatorActionSuspended):
      cli.start(
          lightflow=pypi_wf,
          log_id="pypi_test_run",
          payload={"offline": True, "pinned_packages": {"PyYAML": "6.0"}},
      )
    fail_buf = io.StringIO()
    with contextlib.redirect_stdout(fail_buf):
      with self.assertRaises(lib.LightflowRunFailedError):
        cli.resume(
            lightflow=pypi_wf,
            log_id="pypi_test_run",
            stage="approve_upgrades",
            resolution="APPROVE",
            payload={
                "requirements_path": req_file,
                "simulate_smoke_failure": True,
            },
        )
    self.assertIn(
        "Resume after fixing the root cause (preserves completed stages):",
        fail_buf.getvalue(),
    )
    self.assertIn("apply_and_smoke_test: ", fail_buf.getvalue())
    self.assertIn(" · rolled back", fail_buf.getvalue())
    with open(req_file, "r", encoding="utf-8") as f:
      self.assertEqual(f.read().strip(), "PyYAML==6.0")
    status_buf = io.StringIO()
    with contextlib.redirect_stdout(status_buf):
      with self.assertRaises(lib.LightflowRunFailedError):
        cli.status(lightflow=pypi_wf, log_id="pypi_test_run", verbose=True)
    self.assertIn("[rolled back]", status_buf.getvalue())

    # 3b. Case/separator-insensitive upgrade merge & Windows /tmp/ mapping
    case_req = os.path.join(self.temp_dir, "case_requirements.txt")
    with open(case_req, "w", encoding="utf-8") as f:
      f.write("requests==2.28.0\npyyaml==5.4.1\nmy_pkg==1.0\n")

    out_payload, _ = pypi_actions.apply_and_smoke_test({
        "requirements_path": case_req,
        "outputs": {
            "audit_pypi_versions": {
                "pinned": {"PyYAML": "6.0", "my-pkg": "1.0"},
                "upgrades": [
                    {"package": "PyYAML", "from": "6.0", "to": "6.0.4"},
                    {"package": "my-pkg", "from": "1.0", "to": "1.2"},
                ],
            },
            "approve_upgrades": {"approved": True},
        },
    })
    self.assertEqual(
        out_payload["updated_versions"],
        {"requests": "2.28.0", "pyyaml": "6.0.4", "my_pkg": "1.2"},
    )
    with open(case_req, "r", encoding="utf-8") as f:
      self.assertEqual(
          f.read().splitlines(),
          ["requests==2.28.0", "pyyaml==6.0.4", "my_pkg==1.2"],
      )
    with (
        mock.patch.object(pypi_actions.os, "name", "nt"),
        mock.patch.object(
            pypi_actions.tempfile, "gettempdir", return_value=self.temp_dir
        ),
    ):
      win_path = pypi_actions._resolve_requirements_path(  # pylint: disable=protected-access
          "/tmp/lightflow_demo_requirements.txt"
      )
      self.assertEqual(
          win_path,
          os.path.abspath(
              os.path.join(self.temp_dir, "lightflow_demo_requirements.txt")
          ),
      )

    # 4. Dry-run and execute 22-stage tenant_gitops_onboarding across all paths
    tenant_wf = os.path.join(
        examples_dir, "tenant_gitops_onboarding", "lightflow.yaml"
    )
    self.assertTrue(os.path.isfile(tenant_wf))
    tenant_dry_buf = io.StringIO()
    with contextlib.redirect_stdout(tenant_dry_buf):
      runner._dispatch_argv(  # pylint: disable=protected-access
          runner.CliWrapper(cli),
          ["dry_run", f"--lightflow={tenant_wf}"],
      )
    self.assertIn(
        "Stage: wait_argocd_mesh_sync",
        tenant_dry_buf.getvalue(),
    )
    sandbox_dir = os.path.join(self.temp_dir, "tenant_sandbox")
    with contextlib.redirect_stdout(io.StringIO()):
      # 4a. Rejecting Gate #2 skips wait_iam_role_ready and Phases 3-4
      with self.assertRaises(engine.OperatorActionSuspended):
        cli.start(
            lightflow=tenant_wf,
            log_id="tenant_reject_run",
            payload={
                "alias": "payments-eu",
                "sandbox_dir": sandbox_dir,
                "require_manual_quota_override": True,
            },
        )
      with self.assertRaises(engine.OperatorActionSuspended):
        cli.resume(
            lightflow=tenant_wf,
            log_id="tenant_reject_run",
            stage="verify_spec",
            resolution="APPROVE",
            payload={"approved": True},
        )
      with self.assertRaisesRegex(
          lib.LightflowRunFailedError,
          r"🛑 Lightflow stopped: operator gate 'prompt_iam_quota_override'",
      ):
        cli.resume(
            lightflow=tenant_wf,
            log_id="tenant_reject_run",
            stage="prompt_iam_quota_override",
            resolution="REJECT",
        )
      rej_passport = lib.PassportManager("tenant_reject_run").load_passport()
      assert rej_passport is not None
      rej_stamps = {s.stage_name: s.status for s in rej_passport.stamps}
      self.assertEqual(
          rej_stamps["prompt_iam_quota_override"], schema.StampStatus.FAILED
      )
      self.assertEqual(
          rej_stamps["wait_iam_role_ready"], schema.StampStatus.SKIPPED
      )
      self.assertEqual(
          rej_stamps["wait_argocd_mesh_sync"], schema.StampStatus.SKIPPED
      )

      # 4b. Full 2-gate PCI approval path (dedicated KMS key branch)
      with self.assertRaises(engine.OperatorActionSuspended) as ctx1:
        cli.start(
            lightflow=tenant_wf,
            log_id="tenant_test_run",
            payload={
                "alias": "payments-eu",
                "compliance_tier": "pci",
                "sandbox_dir": sandbox_dir,
                "require_manual_quota_override": True,
            },
        )
      self.assertIn("verify_spec", str(ctx1.exception))
      with self.assertRaises(engine.OperatorActionSuspended) as ctx2:
        cli.resume(
            lightflow=tenant_wf,
            log_id="tenant_test_run",
            stage="verify_spec",
            resolution="APPROVE",
            payload={"approved": True},
        )
      self.assertIn("prompt_iam_quota_override", str(ctx2.exception))
      cli.resume(
          lightflow=tenant_wf,
          log_id="tenant_test_run",
          stage="prompt_iam_quota_override",
          resolution="APPROVE",
          payload={"approved": True, "quota_override_approved": True},
      )

      # 4c. Non-admin requester early handoff branch
      with self.assertRaises(engine.OperatorActionSuspended):
        cli.start(
            lightflow=tenant_wf,
            log_id="tenant_non_admin_run",
            payload={
                "alias": "payments-eu",
                "sandbox_dir": sandbox_dir,
                "simulate_non_admin": True,
            },
        )
      cli.resume(
          lightflow=tenant_wf,
          log_id="tenant_non_admin_run",
          stage="verify_spec",
          resolution="APPROVE",
          payload={"approved": True},
      )

      # 4d. Standard compliance tier (shared KMS branch) + auto-IAM (ALL_DONE
      #     bypass) + artifact failure rollback + surgical resume
      with self.assertRaises(engine.OperatorActionSuspended):
        cli.start(
            lightflow=tenant_wf,
            log_id="tenant_rollback_run",
            payload={
                "alias": "analytics-us",
                "compliance_tier": "standard",
                "sandbox_dir": sandbox_dir,
                "simulate_artifact_failure": True,
            },
        )
      with self.assertRaises(lib.LightflowRunFailedError):
        cli.resume(
            lightflow=tenant_wf,
            log_id="tenant_rollback_run",
            stage="verify_spec",
            resolution="APPROVE",
            payload={"approved": True},
        )
      cli.resume(
          lightflow=tenant_wf,
          log_id="tenant_rollback_run",
          stage="provision_external_resources",
          payload={"simulate_artifact_failure": False},
      )

    tenant_passport = lib.PassportManager("tenant_test_run").load_passport()
    self.assertIsNotNone(tenant_passport)
    assert tenant_passport is not None
    stamps_by_stage = {s.stage_name: s.status for s in tenant_passport.stamps}
    self.assertEqual(len(stamps_by_stage), 22)
    self.assertEqual(
        stamps_by_stage["provision_dedicated_kms_key"],
        schema.StampStatus.COMPLETED,
    )
    self.assertEqual(
        stamps_by_stage["apply_shared_kms_policy"], schema.StampStatus.SKIPPED
    )
    self.assertEqual(
        stamps_by_stage["wait_argocd_mesh_sync"], schema.StampStatus.COMPLETED
    )
    self.assertEqual(
        stamps_by_stage["stop_non_admin_stage"], schema.StampStatus.SKIPPED
    )
    self.assertEqual(
        stamps_by_stage["fail_on_iam_failed"], schema.StampStatus.SKIPPED
    )

    na_passport = lib.PassportManager("tenant_non_admin_run").load_passport()
    assert na_passport is not None
    na_stamps = {s.stage_name: s.status for s in na_passport.stamps}
    self.assertEqual(
        na_stamps["stop_non_admin_stage"], schema.StampStatus.COMPLETED
    )
    self.assertEqual(
        na_stamps["wait_argocd_mesh_sync"], schema.StampStatus.SKIPPED
    )

    rb_passport = lib.PassportManager("tenant_rollback_run").load_passport()
    assert rb_passport is not None
    rb_stamps = {s.stage_name: s.status for s in rb_passport.stamps}
    self.assertEqual(
        rb_stamps["prompt_iam_quota_override"], schema.StampStatus.SKIPPED
    )
    self.assertEqual(
        rb_stamps["wait_iam_role_ready"], schema.StampStatus.COMPLETED
    )
    self.assertEqual(
        rb_stamps["provision_dedicated_kms_key"], schema.StampStatus.SKIPPED
    )
    self.assertEqual(
        rb_stamps["apply_shared_kms_policy"], schema.StampStatus.COMPLETED
    )
    self.assertEqual(
        rb_stamps["wait_argocd_mesh_sync"], schema.StampStatus.COMPLETED
    )

    # 5. Dry-run and execute 6-stage quarterly_revenue_brief across both gates
    qrb_wf = os.path.join(
        examples_dir, "quarterly_revenue_brief", "lightflow.yaml"
    )
    qrb_report = os.path.join(self.temp_dir, "q3_revenue_brief.md")
    with contextlib.redirect_stdout(io.StringIO()):
      cli.dry_run(lightflow=qrb_wf)
      with self.assertRaises(engine.OperatorActionSuspended) as g1:
        cli.start(
            lightflow=qrb_wf,
            log_id="qrb_test_run",
            payload={"output_path": qrb_report},
        )
      self.assertIn("draft_commentary", str(g1.exception))
      with self.assertRaises(engine.OperatorActionSuspended) as g2:
        cli.resume(
            log_id="qrb_test_run",
            stage="draft_commentary",
            resolution="APPROVE",
            payload={
                "approved": True,
                "commentary": (
                    "Q3 revenue grew +12.4% QoQ led by NA/APAC; EMEA trailed"
                    " plan by 6.2% on Q4 renewal timing (closed Oct 4)."
                ),
            },
        )
      self.assertIn("approve_send", str(g2.exception))
      cli.resume(
          log_id="qrb_test_run",
          stage="approve_send",
          resolution="APPROVE",
      )
    self.assertTrue(os.path.isfile(qrb_report))
    self.assertTrue(os.path.isfile(f"{qrb_report}.receipt.json"))
    with open(qrb_report, encoding="utf-8") as f:
      report_body = f.read()
    self.assertIn("Total $14.2M (+12.4% QoQ)", report_body)
    self.assertIn("closed Oct 4", report_body)

    # 6. Parallel fan-out / fan-in example: prove 3-way concurrency via a
    # deterministic Barrier (zero sleep flakiness) + selective resume.
    par_wf = os.path.join(
        examples_dir, "parallel_release_checks", "lightflow.yaml"
    )
    par_out = os.path.join(self.temp_dir, "par_release_out")
    par_barrier = threading.Barrier(3, timeout=5.0)
    orig_sleep = time.sleep

    def barrier_sleep(secs: float) -> None:
      if abs(secs - 0.123) < 1e-6:
        par_barrier.wait()
      else:
        orig_sleep(secs)

    with (
        mock.patch.object(time, "sleep", side_effect=barrier_sleep),
        contextlib.redirect_stdout(io.StringIO()),
    ):
      cli.dry_run(lightflow=par_wf)
      with self.assertRaises(engine.OperatorActionSuspended) as pg1:
        cli.start(
            lightflow=par_wf,
            log_id="par_rel_run",
            payload={
                "output_dir": par_out,
                "check_delay_seconds": 0.123,
            },
        )
      self.assertIn("release_gate", str(pg1.exception))
      cli.resume(
          log_id="par_rel_run",
          stage="release_gate",
          resolution="APPROVE",
      )
    receipt_path = os.path.join(par_out, "release_receipt.json")
    self.assertTrue(os.path.isfile(receipt_path))
    with open(receipt_path, encoding="utf-8") as rf:
      receipt = json.load(rf)
    self.assertEqual(receipt["unit_tests"], "PASS")
    self.assertEqual(receipt["security_scan"], "PASS")
    self.assertEqual(receipt["schema_compat"], "PASS")
    # Intermediate check files were cleaned by ALL_DONE cleanup_staging.
    self.assertFalse(os.path.exists(os.path.join(par_out, "unit_tests.json")))

    # Verify deterministic speedup_x arithmetic, resumed-across-runs phrasing,
    # and release_id=".." path-traversal hardening directly on the actions.
    self.assertEqual(par_actions._safe_release_id(".."), "release")
    self.assertNotEqual(
        par_actions._staging_dir({}, ".."), tempfile.gettempdir()
    )
    pub_fast_out = os.path.join(self.temp_dir, "par_pub_fast")
    _, fast_msg = par_actions.publish_release({
        "output_dir": pub_fast_out,
        "outputs": {
            "prepare_release": {
                "release_id": "v1",
                "staging_dir": pub_fast_out,
            },
            "check_unit_tests": {
                "status": "PASS",
                "duration_s": 0.6,
                "started_at": 100.0,
                "finished_at": 100.6,
            },
            "check_security_scan": {
                "status": "PASS",
                "duration_s": 0.6,
                "started_at": 100.0,
                "finished_at": 100.6,
            },
            "check_schema_compat": {
                "status": "PASS",
                "duration_s": 0.6,
                "started_at": 100.0,
                "finished_at": 100.6,
            },
        },
    })
    self.assertIn("3.00x speedup", fast_msg)
    pub_resumed_out = os.path.join(self.temp_dir, "par_pub_resumed")
    resumed_out, resumed_msg = par_actions.publish_release({
        "output_dir": pub_resumed_out,
        "outputs": {
            "prepare_release": {
                "release_id": "v1",
                "staging_dir": pub_resumed_out,
            },
            "check_unit_tests": {
                "status": "PASS",
                "duration_s": 0.6,
                "started_at": 100.0,
                "finished_at": 100.6,
            },
            "check_security_scan": {
                "status": "PASS",
                "duration_s": 0.6,
                "started_at": 130.0,
                "finished_at": 130.6,
            },
            "check_schema_compat": {
                "status": "PASS",
                "duration_s": 0.6,
                "started_at": 100.0,
                "finished_at": 100.6,
            },
        },
    })
    self.assertIn("resumed across runs", resumed_msg)
    self.assertIsNone(resumed_out["speedup_x"])
    with open(
        os.path.join(pub_resumed_out, "release_receipt.json"), encoding="utf-8"
    ) as rrf:
      self.assertIsNone(json.load(rrf)["speedup_x"])

    # Partial-branch failure + rollback + selective resume preserves siblings.
    par_fail_out = os.path.join(self.temp_dir, "par_release_fail")
    with contextlib.redirect_stdout(io.StringIO()):
      with self.assertRaises(lib.LightflowRunFailedError):
        cli.start(
            lightflow=par_wf,
            log_id="par_rel_fail",
            payload={
                "output_dir": par_fail_out,
                "check_delay_seconds": 0.0,
                "fail_security": True,
            },
        )
    # Rollback removed the partial security file; siblings stay COMPLETED.
    self.assertFalse(
        os.path.exists(os.path.join(par_fail_out, "security_scan.partial.json"))
    )
    with contextlib.redirect_stdout(io.StringIO()):
      with self.assertRaises(engine.OperatorActionSuspended):
        cli.resume(
            log_id="par_rel_fail",
            payload={"fail_security": False},
        )
      cli.resume(
          log_id="par_rel_fail",
          stage="release_gate",
          resolution="APPROVE",
      )
    pp_ok = lib.PassportManager("par_rel_fail").load_passport()
    assert pp_ok is not None
    # Sibling checks ran exactly once; only check_security_scan re-ran.
    unit_completed = [
        s
        for s in pp_ok.stamps
        if s.stage_name == "check_unit_tests"
        and s.status == schema.StampStatus.COMPLETED
    ]
    schema_completed = [
        s
        for s in pp_ok.stamps
        if s.stage_name == "check_schema_compat"
        and s.status == schema.StampStatus.COMPLETED
    ]
    sec_completed = [
        s
        for s in pp_ok.stamps
        if s.stage_name == "check_security_scan"
        and s.status == schema.StampStatus.COMPLETED
    ]
    sec_failed = [
        s
        for s in pp_ok.stamps
        if s.stage_name == "check_security_scan"
        and s.status == schema.StampStatus.FAILED
    ]
    self.assertEqual(len(unit_completed), 1)
    self.assertEqual(len(schema_completed), 1)
    self.assertEqual(len(sec_failed), 1)
    self.assertEqual(len(sec_completed), 1)

  def test_stage_timeout_allows_all_done_cleanup_in_engine_loop(self) -> None:
    wf = schema.Lightflow(
        name="timeout_wf",
        actions=[
            schema.ActionDefinition(
                id="slow_act", python_import=f"{__name__}.act_step_1"
            ),
            schema.ActionDefinition(
                id="clean_act", python_import=f"{__name__}.act_step_3"
            ),
        ],
        stages=[
            schema.Stage(
                name="timed_out_stage",
                timeout_seconds=1,
                python_action=schema.PythonAction(action_id="slow_act"),
            ),
            schema.Stage(
                name="cleanup_stage",
                run_after=["timed_out_stage"],
                trigger_rule=schema.TriggerRule.ALL_DONE,
                python_action=schema.PythonAction(action_id="clean_act"),
            ),
        ],
    )
    pm = lib.PassportManager("timeout_all_done_run")
    passport = schema.Passport()
    runner = engine.LightflowEngine(wf)
    orig_exec = runner._execute_action_with_timeout

    def side_effect(
        stage_name, action_def, payload_dict, timeout=None, cancel_event=None
    ):
      del cancel_event
      if stage_name == "timed_out_stage":
        raise engine.StageTimeoutError("Stage 'timed_out_stage' timed out")
      return orig_exec(stage_name, action_def, payload_dict, timeout=timeout)

    with mock.patch.object(
        runner, "_execute_action_with_timeout", side_effect=side_effect
    ):
      with self.assertRaisesRegex(
          lib.LightflowRunFailedError,
          "Root failure\\(s\\): timed_out_stage",
      ):
        lib.LightflowRunnerCLI()._execute_engine_loop(
            runner, ["timed_out_stage", "cleanup_stage"], passport, pm
        )

    saved = pm.load_passport()
    self.assertIsNotNone(saved)
    assert saved is not None
    latest = {s.stage_name: s.status for s in saved.stamps}
    self.assertEqual(latest["timed_out_stage"], schema.StampStatus.FAILED)
    self.assertEqual(latest["cleanup_stage"], schema.StampStatus.COMPLETED)
    self.assertTrue(saved.payload.get("step_3_done"))

  def test_create_lightflow_smoke_tests_actions_and_checks_upstream_outputs(
      self,
  ) -> None:
    try:
      from ..examples.create_lightflow import actions as cl_actions  # pylint: disable=g-import-not-at-top
    except ImportError:
      from examples.create_lightflow import actions as cl_actions  # type: ignore[no-redef]  # pylint: disable=g-import-not-at-top

    scaffold_dir = os.path.join(self.temp_dir, "scaffolded_wf")
    os.makedirs(scaffold_dir, exist_ok=True)
    with open(
        os.path.join(scaffold_dir, "actions.py"), "w", encoding="utf-8"
    ) as f:
      f.write(
          "def calc(payload, **kwargs):\n"
          "  return {'total': payload.get('x', 1) * 2}, 'ok'\n"
      )

    delta, _ = cl_actions.verify_actions({
        "outputs": {
            "align_on_design": {
                "target_dir": scaffold_dir,
                "action_names": ["calc"],
            },
            "implement_and_test_actions": {
                "actions_file": "actions.py",
                "sample_payload": {"x": 5},
            },
        }
    })
    self.assertEqual(delta["output_keys_by_action"], {"calc": ["total"]})

    # Issue #25: mismatched return keys across offline/dry_run and live branches
    # must be rejected even when sample_payload={"offline": True} only exercises
    # the offline branch at runtime.
    with open(
        os.path.join(scaffold_dir, "bad_actions.py"), "w", encoding="utf-8"
    ) as f:
      f.write(
          "def fetch(payload, dry_run=False, **kwargs):\n"
          "  if dry_run or payload.get('offline'):\n"
          "    return {'items': [], 'count': 0}, 'offline'\n"
          "  return {'items': [], 'count': 0, 'source': 'live'}, 'live'\n"
      )
    with self.assertRaisesRegex(ValueError, "mismatched output keys.*source"):
      cl_actions.verify_actions({
          "outputs": {
              "align_on_design": {
                  "target_dir": scaffold_dir,
                  "action_names": ["fetch"],
              },
              "implement_and_test_actions": {
                  "actions_file": "bad_actions.py",
                  "sample_payload": {"offline": True},
              },
          }
      })

    # Variable-mutated return dict with extra key on live path is also rejected
    with open(
        os.path.join(scaffold_dir, "bad_actions.py"), "w", encoding="utf-8"
    ) as f:
      f.write(
          "def fetch(payload, dry_run=False, **kwargs):\n"
          "  out = {'items': [], 'count': 0}\n"
          "  if dry_run or payload.get('offline'):\n"
          "    return out, 'offline'\n"
          "  out['source'] = 'live'\n"
          "  return out, 'live'\n"
      )
    with self.assertRaisesRegex(ValueError, "mismatched output keys.*source"):
      cl_actions.verify_actions({
          "outputs": {
              "align_on_design": {
                  "target_dir": scaffold_dir,
                  "action_names": ["fetch"],
              },
              "implement_and_test_actions": {
                  "actions_file": "bad_actions.py",
                  "sample_payload": {"offline": True},
              },
          }
      })

    # Dynamic key mismatch between sample_payload and dry_run=True is rejected
    with open(
        os.path.join(scaffold_dir, "bad_actions.py"), "w", encoding="utf-8"
    ) as f:
      f.write(
          "def fetch(payload, dry_run=False, **kwargs):\n"
          "  keys = ('a',) if dry_run else ('a', 'b')\n"
          "  return {k: 1 for k in keys}, 'ok'\n"
      )
    with self.assertRaisesRegex(
        ValueError, "different output keys between sample_payload"
    ):
      cl_actions.verify_actions({
          "outputs": {
              "align_on_design": {
                  "target_dir": scaffold_dir,
                  "action_names": ["fetch"],
              },
              "implement_and_test_actions": {
                  "actions_file": "bad_actions.py",
                  "sample_payload": {},
              },
          }
      })

    # Every bundled example's actions.py passes verify_actions AST key parity
    examples_root = os.path.dirname(
        os.path.dirname(os.path.abspath(cl_actions.__file__))
    )
    for example_name in sorted(os.listdir(examples_root)):
      example_dir = os.path.join(examples_root, example_name)
      if os.path.isfile(os.path.join(example_dir, "actions.py")):
        cl_actions.verify_actions({
            "outputs": {
                "align_on_design": {
                    "target_dir": example_dir,
                    "action_names": [],
                },
                "implement_and_test_actions": {
                    "actions_file": "actions.py",
                },
            }
        })

    # Referencing payload.outputs.s1 without run_after: [s1] is rejected
    bad_manifest = os.path.join(scaffold_dir, "bad.yaml")
    with open(bad_manifest, "w", encoding="utf-8") as f:
      f.write(
          "name: bad_wf\n"
          "actions:\n"
          "  - id: calc\n"
          "    python_import: actions.calc\n"
          "stages:\n"
          "  - name: s1\n"
          "    python_action:\n"
          "      action_id: calc\n"
          "  - name: s2\n"
          "    run_if: 'payload.outputs.s1.total > 0'\n"
          "    python_action:\n"
          "      action_id: calc\n"
      )
    with self.assertRaisesRegex(
        ValueError, "not an upstream dependency in `run_after`"
    ):
      cl_actions.validate_manifest_dry_run({
          "outputs": {
              "align_on_design": {"target_dir": scaffold_dir},
              "draft_and_explain_manifest": {"manifest_file": "bad.yaml"},
          }
      })

  def _record_notifications(self) -> list[tuple[str, str]]:
    events: list[tuple[str, str]] = []
    engine.register_notification_handler(
        lambda title, content: events.append((title, content))
    )
    self.addCleanup(engine.clear_notification_handlers)
    return events

  def test_status_notification_omits_mermaid_diagram(self) -> None:
    events = self._record_notifications()
    wf = schema.Lightflow(name="wf", stages=[schema.Stage(name="gate")])
    runner = engine.LightflowEngine(wf)
    passport = schema.Passport()
    s1 = passport.stamps.add()
    s1.stage_name = "gate"
    s1.status = schema.StampStatus.COMPLETED

    lib.LightflowRunnerCLI()._send_status_notification(
        runner, passport, "Lightflow completed successfully!"
    )
    self.assertEqual(
        events, [("Lightflow Completed", "Lightflow completed successfully!")]
    )

  def test_bare_stage_notifications_and_explicit_stdout_info(self) -> None:
    events = self._record_notifications()
    wf = schema.Lightflow(
        name="notif_wf",
        actions=[
            schema.ActionDefinition(
                id="silent_act", python_import=f"{__name__}.act_silent"
            ),
            schema.ActionDefinition(
                id="info_act", python_import=f"{__name__}.act_step_3"
            ),
        ],
        stages=[
            schema.Stage(
                name="fetch_stage",
                python_action=schema.PythonAction(action_id="silent_act"),
            ),
            schema.Stage(
                name="emit_stage",
                run_after=["fetch_stage"],
                python_action=schema.PythonAction(action_id="info_act"),
            ),
        ],
    )
    runner = engine.LightflowEngine(wf)
    passport = schema.Passport()
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
      runner.execute_stage("fetch_stage", passport)
      runner.execute_stage("emit_stage", passport)

    stdout_text = buf.getvalue()
    self.assertNotIn("[fetch_stage]", stdout_text)
    self.assertIn("ℹ️ [emit_stage] Step 3 done", stdout_text)
    self.assertEqual(passport.stamps[1].message, "")
    self.assertEqual(passport.stamps[3].message, "Step 3 done")
    self.assertEqual(
        events,
        [
            ("Stage Entered: fetch_stage", "🎬 fetch_stage: entered"),
            ("Stage Completed: fetch_stage", "✅ fetch_stage: completed"),
            ("Stage Entered: emit_stage", "🎬 emit_stage: entered"),
            ("Stage Completed: emit_stage", "✅ emit_stage: completed"),
        ],
    )

  def test_trigger_rule_notifies_only_terminal_outcomes(self) -> None:
    wf = schema.Lightflow(name="trigger_wf", stages=[schema.Stage(name="s")])
    cases = [
        (schema.StampStatus.FAILED, [("Stage Failed: s", "❌ s: failed")]),
        (schema.StampStatus.SKIPPED, [("Stage Skipped: s", "⏭️ s: skipped")]),
        # Still waiting on parents: not a lifecycle transition.
        (schema.StampStatus.STATUS_UNSPECIFIED, []),
    ]
    for status, expected in cases:
      with self.subTest(status=status):
        events = self._record_notifications()
        runner = engine.LightflowEngine(wf)
        with mock.patch.object(
            runner,
            "evaluate_trigger_rule",
            return_value=(False, status, "reason"),
        ):
          runner.execute_stage("s", schema.Passport())
        self.assertEqual(events, expected)
        engine.clear_notification_handlers()

  def test_state_locking_stale_inode_torn_snapshot_windows_and_unlink(
      self,
  ) -> None:
    pm = lib.PassportManager("state_hardening_oss")
    with mock.patch.object(os, "replace", side_effect=KeyboardInterrupt("sig")):
      with self.assertRaises(KeyboardInterrupt):
        pm.save_passport(schema.Passport())
    self.assertEqual(
        [
            e
            for e in os.listdir(pm.resolved_path)
            if e.startswith("passport.json.tmp-")
        ],
        [],
    )
    with mock.patch.object(os, "replace", side_effect=OSError("disk_full")):
      with self.assertRaisesRegex(lib.StateCorruptedError, "disk_full"):
        pm.save_passport(schema.Passport())
    self.assertEqual(
        [
            e
            for e in os.listdir(pm.resolved_path)
            if e.startswith("passport.json.tmp-")
        ],
        [],
    )

    pm.save_passport(schema.Passport(lightflow_name="unlink_race"))
    with mock.patch("builtins.open", side_effect=FileNotFoundError("gone")):
      self.assertIsNone(pm.load_passport())
    with mock.patch.object(
        lib.state_lib.os, "stat", side_effect=FileNotFoundError("unlinked")
    ):
      pm._validate_path_safety(pm.resolved_path)

    calls = {"n": 0}

    def flaky_win():
      calls["n"] += 1
      if calls["n"] < 3:
        raise PermissionError("sharing violation")
      return "ok"

    with (
        mock.patch.object(lib.state_lib.os, "name", "nt"),
        mock.patch.object(lib.state_lib.time, "sleep", return_value=None),
    ):
      self.assertEqual(lib.state_lib._retry_on_windows_sharing(flaky_win), "ok")
    self.assertEqual(calls["n"], 3)
    with mock.patch.object(lib.state_lib.os, "name", "posix"):
      with self.assertRaises(PermissionError):
        lib.state_lib._retry_on_windows_sharing(
            lambda: (_ for _ in ()).throw(PermissionError("eacces"))
        )

    pending_pp = schema.Passport(lightflow_name="torn_oss")
    engine.add_stamp(pending_pp, "s1", schema.StampStatus.PENDING, "")
    done_pp = schema.Passport(lightflow_name="torn_oss")
    engine.add_stamp(done_pp, "s1", schema.StampStatus.COMPLETED, "ok")
    pm.save_passport(done_pp)
    with pm.lock(exclusive=True):
      pass
    orig_open_sh = pm._open_shared_lock
    open_sh_calls = {"n": 0}

    def no_lock_then_real():
      open_sh_calls["n"] += 1
      if open_sh_calls["n"] == 1:
        return None, False
      return orig_open_sh()

    load_seq = iter([pending_pp, done_pp])
    with (
        mock.patch.object(
            pm, "_open_shared_lock", side_effect=no_lock_then_real
        ),
        mock.patch.object(pm, "load_passport", side_effect=load_seq),
    ):
      snap, running = pm.read_snapshot()
    self.assertFalse(running)
    assert snap is not None
    self.assertEqual(snap.stamps[-1].status, schema.StampStatus.COMPLETED)

    if os.name == "posix":
      lock_path = os.path.abspath(pm.resolved_path + ".lock")
      with pm.lock(exclusive=True):
        pass
      stale_fd = os.open(lock_path, os.O_RDWR)
      fd_handed_off = False
      try:
        os.unlink(lock_path)
        orig_open = os.open
        open_calls = {"n": 0}

        def stale_open_once(path, flags, *args, **kwargs):
          nonlocal fd_handed_off
          if os.path.abspath(str(path)) == lock_path:
            open_calls["n"] += 1
            if open_calls["n"] == 1:
              fd_handed_off = True
              return stale_fd
          return orig_open(path, flags, *args, **kwargs)

        with pm.lock(exclusive=True):
          with mock.patch.object(
              lib.state_lib.os, "open", side_effect=stale_open_once
          ):
            snap, running = pm.read_snapshot()
          self.assertIsNotNone(snap)
          self.assertTrue(running)
          self.assertEqual(open_calls["n"], 2)
      finally:
        if not fd_handed_off:
          os.close(stale_fd)


class StatusStateTest(unittest.TestCase):
  """`status` prints one line per stage and signals the run's state."""

  # Literal on purpose: `status` must keep recognising the cascade message
  # already written into existing passports.
  _UPSTREAM_FAILED = "Failed: Upstream dependency failed."

  def setUp(self) -> None:
    super().setUp()
    self.temp_dir = tempfile.mkdtemp(prefix="lightflow_oss_status_")
    self.addCleanup(shutil.rmtree, self.temp_dir, ignore_errors=True)
    patcher = mock.patch.dict(
        os.environ, {"LIGHTFLOW_STATE_DIR": self.temp_dir}
    )
    patcher.start()
    self.addCleanup(patcher.stop)
    self.manifest = os.path.join(self.temp_dir, "status.yaml")
    self._write_manifest("""
name: status_workflow
stages:
  - name: a
    operator_action:
      instructions: "'Check a.'"
      json_schema: '{"type": "object", "required": ["approved"]}'
  - name: b
    run_after: [a]
    operator_action:
      instructions: "'Check b.'"
""")

  def _write_manifest(self, text: str) -> None:
    with open(self.manifest, "w", encoding="utf-8") as f:
      f.write(text)

  def _save(self, *stamps: tuple[str, schema.StampStatus, str]) -> None:
    passport = schema.Passport()
    for stage_name, status, message in stamps:
      stamp = passport.stamps.add()
      stamp.stage_name = stage_name
      stamp.status = status
      stamp.message = message
      if status == schema.StampStatus.PAUSED:
        stamp.instructions = "Check a."
        stamp.resume_command = "lightflow resume --stage=a"
    lib.PassportManager("status_run").save_passport(passport)

  def _status(
      self,
      expected_exc: type[Exception] | None = None,
      verbose: bool = False,
  ) -> str:
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
      if expected_exc is None:
        lib.LightflowRunnerCLI().status(
            lightflow=self.manifest, log_id="status_run", verbose=verbose
        )
      else:
        with self.assertRaises(expected_exc):
          lib.LightflowRunnerCLI().status(
              lightflow=self.manifest, log_id="status_run", verbose=verbose
          )
    return buf.getvalue()

  def test_completed_run_returns_normally(self) -> None:
    self._save(
        ("a", schema.StampStatus.COMPLETED, ""),
        ("b", schema.StampStatus.SKIPPED, ""),
    )
    out = self._status()
    self.assertIn("): COMPLETED", out)
    self.assertIn("✅ a: completed", out)
    self.assertIn("⏭️ b: skipped", out)

  def test_paused_run_reprints_gate_schema(self) -> None:
    self._save(("a", schema.StampStatus.PAUSED, ""))
    out = self._status(lib.LightflowAlreadyPausedError)
    self.assertIn("⏸️ a: paused", out)
    self.assertIn("Instructions: Check a.", out)
    self.assertIn('"required": ["approved"]', out)
    self.assertIn("Resume with: lightflow resume --stage=a", out)
    self.assertIn("⬜ b: not started", out)
    self.assertNotIn("LIGHTFLOW STATUS DIAGRAM:", out)

  def test_verbose_adds_payload_stamp_log_and_diagram(self) -> None:
    self._save(("a", schema.StampStatus.PAUSED, ""))
    out = self._status(lib.LightflowAlreadyPausedError, verbose=True)
    self.assertIn("PASSPORT PAYLOAD (JSON):", out)
    self.assertIn("STAGE STAMPS LOG:", out)
    self.assertIn("```mermaid", out)

  def test_failed_run_prints_summarised_error(self) -> None:
    self._save(("a", schema.StampStatus.FAILED, "\nDisk full\ntraceback"))
    out = self._status(lib.LightflowRunFailedError)
    self.assertIn("❌ a: failed (Disk full...)", out)
    self.assertNotIn("traceback", out)

  def test_rejected_gate_is_reported_as_rejected_not_failed(self) -> None:
    self._save(
        ("a", schema.StampStatus.FAILED, "Rejected by alice. Reason: no"),
        ("b", schema.StampStatus.FAILED, self._UPSTREAM_FAILED),
    )
    with self.assertRaisesRegex(lib.LightflowRunFailedError, "rejected"):
      lib.LightflowRunnerCLI().status(
          lightflow=self.manifest, log_id="status_run"
      )
    out = self._status(lib.LightflowRunFailedError)
    self.assertIn("): REJECTED", out)
    self.assertIn("🛑 a: rejected (Rejected by alice.", out)
    self.assertIn("⛔ b: blocked (upstream failed or was rejected)", out)

  def test_downstream_cascade_is_blocked_not_a_root_failure(self) -> None:
    self._save(
        ("a", schema.StampStatus.FAILED, "Disk full"),
        ("b", schema.StampStatus.FAILED, self._UPSTREAM_FAILED),
    )
    with self.assertRaisesRegex(
        lib.LightflowRunFailedError, r"Root failure\(s\): a\."
    ):
      lib.LightflowRunnerCLI().status(
          lightflow=self.manifest, log_id="status_run"
      )
    out = self._status(lib.LightflowRunFailedError)
    self.assertIn("): FAILED", out)
    self.assertIn("⛔ b: blocked", out)

  def _write_all_done_manifest(self) -> None:
    self._write_manifest("""
name: status_workflow
stages:
  - name: a
    operator_action:
      instructions: "'Check a.'"
  - name: b
    run_after: [a]
    trigger_rule: ALL_DONE
    operator_action:
      instructions: "'Check b.'"
""")

  def test_all_done_stage_failing_after_a_failure_is_a_root_failure(
      self,
  ) -> None:
    self._write_all_done_manifest()
    self._save(
        ("a", schema.StampStatus.FAILED, "Disk full"),
        ("b", schema.StampStatus.FAILED, "Cleanup raised: EPERM"),
    )
    with self.assertRaisesRegex(
        lib.LightflowRunFailedError, r"Root failure\(s\): a, b\."
    ):
      lib.LightflowRunnerCLI().status(
          lightflow=self.manifest, log_id="status_run"
      )
    out = self._status(lib.LightflowRunFailedError)
    self.assertIn("❌ b: failed (Cleanup raised: EPERM)", out)

  def test_all_done_stage_failing_after_a_rejection_needs_a_fix(self) -> None:
    self._write_all_done_manifest()
    self._save(
        ("a", schema.StampStatus.FAILED, "Rejected by bob."),
        ("b", schema.StampStatus.FAILED, "Cleanup raised: EPERM"),
    )
    with self.assertRaisesRegex(lib.LightflowRunFailedError, "Fix the root"):
      lib.LightflowRunnerCLI().status(
          lightflow=self.manifest, log_id="status_run"
      )
    out = self._status(lib.LightflowRunFailedError)
    self.assertIn("): FAILED", out)
    self.assertIn("🛑 a: rejected", out)
    self.assertIn("❌ b: failed", out)

    wf = schema.load_lightflow(self.manifest)
    runner_eng = engine.LightflowEngine(wf)
    ordered = runner_eng.compile()
    passport = lib.PassportManager("status_run").load_passport()
    assert passport is not None
    rearmed = lib.LightflowRunnerCLI()._rearm_failed_stages(
        runner_eng, ordered, passport, operator="bob"
    )
    self.assertEqual(rearmed, ["b"])

  def test_interrupted_run_raises_incomplete(self) -> None:
    self._save(("a", schema.StampStatus.COMPLETED, ""))
    out = self._status(lib.LightflowRunFailedError)
    self.assertIn("): INCOMPLETE", out)

  def test_upstream_failed_message_matches_saved_passports(self) -> None:
    self.assertEqual(engine.UPSTREAM_FAILED_MESSAGE, self._UPSTREAM_FAILED)

  def test_run_held_by_another_process_reports_running(self) -> None:
    self._save(("a", schema.StampStatus.PENDING, ""))
    with lib.PassportManager("status_run").lock(exclusive=True):
      out = self._status(lib.LightflowRunningError)
    self.assertIn("): RUNNING", out)

  def test_status_probe_creates_no_lock_file(self) -> None:
    self._save(("a", schema.StampStatus.COMPLETED, ""))
    lock_path = lib.PassportManager("status_run").resolved_path + ".lock"
    self.assertFalse(os.path.exists(lock_path))
    self._status(lib.LightflowRunFailedError)
    self.assertFalse(os.path.exists(lock_path))

  def test_lock_waits_out_a_momentary_holder(self) -> None:
    """A `status` probe polling at the wrong moment must not fail a run."""
    pm = lib.PassportManager("status_run")
    held = threading.Event()

    def hold_briefly() -> None:
      with pm.lock(exclusive=False):
        held.set()
        time.sleep(0.05)

    # A generous window keeps the test deterministic on a loaded machine.
    retry = mock.patch.object(lib.state_lib, "_LOCK_RETRY_SECONDS", 5.0)
    retry.start()
    self.addCleanup(retry.stop)
    holder = threading.Thread(target=hold_briefly)
    holder.start()
    self.addCleanup(holder.join)
    self.assertTrue(held.wait(timeout=5))
    with pm.lock(exclusive=True):  # Raises without the retry.
      pass

  def test_lock_errors_other_than_contention_propagate(self) -> None:
    """E.g. ENOLCK on a filesystem without locks must not read as running."""
    pm = lib.PassportManager("status_run")
    with pm.lock():
      pass  # Creates the lock file so `is_locked` gets as far as locking.

    def no_locks_flock(fd: Any, flags: int) -> None:
      del fd, flags
      raise OSError(errno.ENOLCK, "No locks available")

    no_locks_fcntl = types.SimpleNamespace(
        LOCK_EX=2, LOCK_SH=1, LOCK_NB=4, LOCK_UN=8, flock=no_locks_flock
    )

    with mock.patch.object(lib.state_lib, "fcntl", no_locks_fcntl):
      with self.assertRaises(OSError) as ctx:
        with pm.lock():
          pass
      self.assertNotIsInstance(ctx.exception, RuntimeError)
      with self.assertRaises(OSError):
        pm.is_locked()

  def test_missing_state_raises_not_found(self) -> None:
    self._status(lib.LightflowStateNotFoundError)

  def test_stamps_for_removed_stages_are_ignored(self) -> None:
    self._save(
        ("a", schema.StampStatus.COMPLETED, ""),
        ("b", schema.StampStatus.COMPLETED, ""),
        ("removed_gate", schema.StampStatus.PAUSED, ""),
    )
    out = self._status()
    self.assertIn("): COMPLETED", out)
    self.assertNotIn("removed_gate", out)

  def test_manifest_that_no_longer_compiles_falls_back(self) -> None:
    self._save(("a", schema.StampStatus.COMPLETED, ""))
    self._write_manifest("""
name: status_workflow
stages:
  - name: a
    operator_action:
      instructions: "'Check a.'"
  - name: b
    run_after: [a, missing_stage]
    operator_action:
      instructions: "'Check b.'"
""")
    err = io.StringIO()
    with contextlib.redirect_stderr(err):
      out = self._status(lib.LightflowRunFailedError)
    self.assertIn("Manifest does not compile", err.getvalue())
    self.assertIn("✅ a: completed", out)
    self.assertIn("⬜ b: not started", out)

  def test_mixed_case_log_id_notes_shared_state_on_stderr(self) -> None:
    buf = io.StringIO()
    with contextlib.redirect_stderr(buf):
      upper = lib.PassportManager("Run_A")
      lower = lib.PassportManager("run_a")
    self.assertEqual(upper.resolved_path, lower.resolved_path)
    self.assertEqual(buf.getvalue().count("case-insensitive"), 1)

  def test_lowercase_and_path_log_ids_print_nothing(self) -> None:
    buf = io.StringIO()
    with contextlib.redirect_stderr(buf):
      lib.PassportManager("run_a")
      lib.PassportManager(os.path.join(self.temp_dir, "lightflow_state_Mixed"))
    self.assertEqual(buf.getvalue(), "")

  def test_dry_run_defers_unpopulated_upstream_output_conditions_and_shows_timeout(
      self,
  ) -> None:
    module_name = __name__
    self._write_manifest(f"""
name: deferred_dry_run_wf
actions:
  - id: compute
    python_import: {module_name}.act_step_1
stages:
  - name: scan
    timeout_seconds: 300
    python_action:
      action_id: compute
  - name: triage
    run_after: [scan]
    run_if: "payload.outputs.scan.n_high + payload.outputs.scan.n_med > 0"
    python_action:
      action_id: compute
  - name: approve
    run_after: [triage]
    operator_action:
      instructions: "'Review ' + string(payload.outputs.triage.n_high)"
      json_schema: '{{"type": "object", "required": ["approved"]}}'
  - name: top_level_unsimulated
    run_after: [scan]
    run_if: "payload.n_high + 1 > 0"
    python_action:
      action_id: compute
  - name: has_method_syntax
    run_after: [scan]
    run_if: "payload.outputs.has('scan')"
    python_action:
      action_id: compute
  - name: unbounded
    run_after: [scan]
    timeout_seconds: 0
    python_action:
      action_id: compute
  - name: skipped_branch
    run_if: "false"
    python_action:
      action_id: compute
  - name: all_done_after_skipped
    run_after: [skipped_branch]
    trigger_rule: ALL_DONE
    run_if: "has(payload.outputs.skipped_branch.n_high)"
    python_action:
      action_id: compute
""")
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
      lib.LightflowRunnerCLI().dry_run(lightflow=self.manifest)
    rendered = buf.getvalue()
    self.assertIn("Timeout: 300s", rendered)
    self.assertIn(
        "[NOT SIMULATED (action does not accept dry_run, or its simulation"
        " raised)]",
        rendered,
    )
    self.assertIn("[NOT SIMULATED (awaits outputs of: scan)]", rendered)
    self.assertIn("Timeout: disabled (timeout_seconds: 0)", rendered)
    self.assertNotIn("Timeout: 0s", rendered)
    self.assertIn(
        "[DEFERRED TO RUNTIME (awaits outputs of: scan)]",
        rendered,
    )
    self.assertIn(
        "Condition 'payload.n_high + 1 > 0' -> [DEFERRED TO RUNTIME",
        rendered,
    )
    self.assertIn(
        "Condition 'payload.outputs.has('scan')' -> [DEFERRED TO RUNTIME"
        " (awaits outputs of: scan)]",
        rendered,
    )
    self.assertIn("Stage: approve", rendered)
    self.assertIn(
        "Instructions: [DEFERRED TO RUNTIME (awaits outputs of: triage)]",
        rendered,
    )
    self.assertIn(
        "Condition 'has(payload.outputs.skipped_branch.n_high)' -> False",
        rendered,
    )

  def test_polling_persists_tick_message_and_status_displays_stage_messages(
      self,
  ) -> None:
    module_name = __name__
    self._write_manifest(f"""
name: poll_status_wf
actions:
  - id: compute
    python_import: {module_name}.act_step_1
stages:
  - name: triage_findings
    polling_policy:
      poll_tick_action:
        action_id: compute
      condition: "payload.step_1_done == true"
      interval_seconds: 0
      max_attempts: 2
""")
    pm = lib.PassportManager("status_run")
    mid_poll_status_output: list[str] = []
    orig_save = pm.save_passport

    def intercept_save(passport: schema.Passport) -> None:
      orig_save(passport)
      if passport.stamps and passport.stamps[-1].message:
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
          with self.assertRaises(lib.LightflowRunFailedError):
            lib.LightflowRunnerCLI().status(
                lightflow=self.manifest, log_id="status_run"
            )
        mid_poll_status_output.append(buf.getvalue())

    wf = schema.load_lightflow(self.manifest)
    runner_eng = engine.LightflowEngine(wf, lightflow_path=self.manifest)
    passport = schema.Passport()
    with (
        contextlib.redirect_stdout(io.StringIO()),
        mock.patch.object(engine, "send_notification"),
    ):
      runner_eng.execute_stage(
          "triage_findings", passport, save_callback=intercept_save
      )
    pm.save_passport(passport)

    self.assertTrue(mid_poll_status_output)
    self.assertIn(f"Passport: {pm.passport_file}", mid_poll_status_output[0])
    self.assertIn(
        "🔄 triage_findings: pending (Step 1 done)",
        mid_poll_status_output[0],
    )

    done_buf = io.StringIO()
    with contextlib.redirect_stdout(done_buf):
      lib.LightflowRunnerCLI().status(
          lightflow=self.manifest, log_id="status_run"
      )
    # Compact status stays terse for completed stages; the final polling
    # message remains available via --verbose (stamp log).
    self.assertIn("✅ triage_findings: completed\n", done_buf.getvalue())
    self.assertNotIn("Polling condition met", done_buf.getvalue())
    verbose_buf = io.StringIO()
    with contextlib.redirect_stdout(verbose_buf):
      lib.LightflowRunnerCLI().status(
          lightflow=self.manifest, log_id="status_run", verbose=True
      )
    self.assertIn(
        "Polling condition met after 1 attempts: Step 1 done",
        verbose_buf.getvalue(),
    )

    clean_buf = io.StringIO()
    with contextlib.redirect_stdout(clean_buf):
      lib.LightflowRunnerCLI().cleanup(log_id="status_run")
    self.assertIn(
        "external workflow artifacts on disk are untouched",
        clean_buf.getvalue(),
    )


class RunnerExitCodeTest(unittest.TestCase):
  """The exit code is the contract for any agent or script wrapping the CLI.

  Asserted as literals to pin the externally visible numbers.
  """

  def setUp(self) -> None:
    super().setUp()
    try:
      from ..lightflow import runner  # pylint: disable=g-import-not-at-top
    except ImportError:
      from lightflow import runner  # type: ignore[no-redef]  # pylint: disable=g-import-not-at-top
    self.runner = runner
    patcher = mock.patch.object(engine, "wait_for_notifications")
    patcher.start()
    self.addCleanup(patcher.stop)

  def _exit_code_for(self, raised: BaseException) -> Any:
    with mock.patch.object(self.runner, "_dispatch_argv", side_effect=raised):
      with self.assertRaises(SystemExit) as ctx:
        self.runner.run_cli()
    return ctx.exception.code

  def test_run_states_map_to_exit_codes(self) -> None:
    cases = (
        (lib.LightflowAlreadyCompletedError("done"), 0),
        (lib.LightflowRunFailedError("stage failed"), 1),
        (ValueError("bad log_id"), 1),
        (lib.LightflowAlreadyPausedError("paused"), 2),
        (engine.OperatorActionSuspended("suspended"), 2),
        (lib.LightflowStateNotFoundError("no state"), 3),
        (lib.LightflowRunningError("running"), 4),
        (lib.LightflowWaitingError("waiting"), 5),
        (engine.SubagentDispatchSuspended("dispatched"), 6),
        (lib.LightflowSubagentDispatchedError("dispatched"), 6),
    )
    for raised, code in cases:
      with self.subTest(exception=type(raised).__name__):
        with contextlib.redirect_stdout(io.StringIO()):
          with contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(self._exit_code_for(raised), code)

  def test_already_reported_outcomes_are_not_printed_twice(self) -> None:
    for raised in (
        lib.LightflowRunFailedError("footer printed", already_reported=True),
        lib.LightflowWaitingError("footer printed", already_reported=True),
        lib.LightflowSubagentDispatchedError(
            "footer printed", already_reported=True
        ),
    ):
      with self.subTest(exception=type(raised).__name__):
        out = io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
          self._exit_code_for(raised)
        self.assertNotIn("footer printed", out.getvalue())


def act_emit_count_42(
    payload: dict[str, Any], dry_run: bool = False, **static_kwargs: Any
) -> tuple[dict[str, Any], str]:
  del payload, dry_run, static_kwargs
  return {"count": 42, "status": "ok"}, "scan emitted 42"


_TICKS: list[int] = []


def act_tick_counter(
    payload: dict[str, Any], **static_kwargs: Any
) -> tuple[dict[str, Any], str]:
  del payload, static_kwargs
  _TICKS.append(1)
  return {"n": len(_TICKS)}, f"tick {len(_TICKS)}"


def act_emit_count_5(
    payload: dict[str, Any], dry_run: bool = False, **static_kwargs: Any
) -> tuple[dict[str, Any], str]:
  del payload, dry_run, static_kwargs
  return {"count": 5, "status": "ok"}, "triage emitted 5"


class _SandboxTestCase(unittest.TestCase):
  """An isolated state directory and environment for CLI-level tests.

  `LIGHTFLOW_STATE_DIR` points at the sandbox (or `state_subdir` under it) and
  is restored afterwards together with any other env edits a test makes.
  Classes that drive whole runs set `silence_notifications` so agent pushes
  are not attempted.
  """

  state_subdir = ""
  silence_notifications = False

  def setUp(self) -> None:
    super().setUp()
    self.temp_dir = tempfile.mkdtemp(prefix="lightflow_test_")
    self.addCleanup(shutil.rmtree, self.temp_dir, True)
    self.state_dir = (
        os.path.join(self.temp_dir, self.state_subdir)
        if self.state_subdir
        else self.temp_dir
    )
    env = mock.patch.dict(os.environ, {"LIGHTFLOW_STATE_DIR": self.state_dir})
    env.start()
    self.addCleanup(env.stop)
    if self.silence_notifications:
      quiet = mock.patch.object(engine, "send_notification")
      quiet.start()
      self.addCleanup(quiet.stop)

  def _write(self, rel: str, text: str) -> str:
    """Writes `text` under the sandbox and returns the path."""
    full = os.path.join(self.temp_dir, rel)
    os.makedirs(os.path.dirname(full), exist_ok=True)
    with open(full, "w", encoding="utf-8") as f:
      f.write(text)
    return full


class StrictExpressionsTest(_SandboxTestCase):
  """`strict_expressions: true` makes absent keys fail loudly."""

  def test_evaluator_strict_vs_lenient(self) -> None:
    payload = {"outputs": {"confirm": {"approved": True}}, "n": 3}
    typo = "payload.outputs.confirm.aproved != true"
    # Lenient: the typo silently evaluates to True (null != true).
    self.assertTrue(engine.evaluate_cel(typo, payload))
    # Strict: it raises, naming the key.
    with self.assertRaises(engine.EngineError) as ctx:
      engine.evaluate_cel(typo, payload, strict=True)
    self.assertIsInstance(ctx.exception.__cause__, engine.MissingFieldError)
    self.assertIn("no such key 'aproved'", str(ctx.exception))
    # The key comes first so it survives `status`'s 140-char summary.
    self.assertTrue(str(ctx.exception).startswith("no such key 'aproved'"))
    self.assertIn("(in expression 'payload.outputs", str(ctx.exception))
    # Strict also covers subscripts and missing upstream stages.
    with self.assertRaises(engine.EngineError):
      engine.evaluate_cel("payload['q'] == 1", payload, strict=True)
    with self.assertRaises(engine.EngineError) as ctx2:
      engine.evaluate_cel(
          "payload.outputs.scan.n_high > 0", payload, strict=True
      )
    self.assertIn("no such key 'scan'", str(ctx2.exception))
    # has() remains the sanctioned guard and never raises.
    self.assertFalse(
        engine.evaluate_cel(
            "has(payload.outputs.confirm.aproved)", payload, strict=True
        )
    )
    self.assertTrue(
        engine.evaluate_cel(
            "has(payload.outputs.confirm.approved) &&"
            " payload.outputs.confirm.approved",
            payload,
            strict=True,
        )
    )
    # Present keys behave identically in both modes.
    self.assertTrue(engine.evaluate_cel("payload.n > 2", payload, strict=True))

  def test_strict_manifest_fails_stage_on_typo_lenient_runs_it(self) -> None:
    module_name = __name__
    for strict, expect_failed in ((True, True), (False, False)):
      with self.subTest(strict=strict):
        manifest = os.path.join(self.temp_dir, f"wf_{strict}.yaml")
        with open(manifest, "w", encoding="utf-8") as f:
          f.write(f"""
name: strict_wf_{strict}
strict_expressions: {str(strict).lower()}
actions:
  - id: compute
    python_import: {module_name}.act_step_1
stages:
  - name: first
    python_action:
      action_id: compute
  - name: gated
    run_after: [first]
    run_if: "payload.outputs.first.step_1_dne != true"
    python_action:
      action_id: compute
""")
        wf = schema.load_lightflow(manifest)
        self.assertEqual(wf.strict_expressions, strict)
        cli = lib.LightflowRunnerCLI()
        buf = io.StringIO()
        with (
            contextlib.redirect_stdout(buf),
            mock.patch.object(engine, "send_notification"),
        ):
          if expect_failed:
            with self.assertRaisesRegex(
                lib.LightflowRunFailedError,
                r"Root failure\(s\): gated",
            ):
              cli.start(lightflow=manifest, log_id=f"strict_{strict}")
          else:
            cli.start(lightflow=manifest, log_id=f"strict_{strict}")
        out = buf.getvalue()
        if expect_failed:
          self.assertIn("no such key 'step_1_dne'", out)
          self.assertIn("guard optional keys with has(...)", out)
          with self.assertRaisesRegex(
              lib.LightflowRunFailedError,
              r"Fix the root cause then run: lightflow resume"
              r" --log_id=strict_True$",
          ):
            with contextlib.redirect_stdout(io.StringIO()):
              cli.status(log_id="strict_True")
        else:
          self.assertNotIn("no such key", out)
          self.assertIn("Lightflow completed successfully", out)

  def test_strict_errors_suggest_close_keys(self) -> None:
    payload = {"outputs": {"confirm": {"approved": True, "note": "x"}}}
    with self.assertRaisesRegex(
        engine.EngineError, r"no such key 'aproved'; did you mean 'approved'\?"
    ):
      engine.evaluate_cel(
          "payload.outputs.confirm.aproved", payload, strict=True
      )
    with self.assertRaisesRegex(
        engine.EngineError, r"no such key 'confrm'; did you mean 'confirm'\?"
    ):
      engine.evaluate_cel(
          "payload.outputs.confrm.approved", payload, strict=True
      )
    with self.assertRaisesRegex(
        engine.EngineError, r"no such key 'zzz'; available: outputs"
    ):
      engine.evaluate_cel("payload.zzz", payload, strict=True)

  def test_keyword_or_invalid_stage_names_are_rejected_at_compile(
      self,
  ) -> None:
    for bad in ("await", "my-stage", "1st"):
      wf = schema.Lightflow(
          name="bad_names",
          stages=[
              schema.Stage(
                  name=bad, python_action=schema.PythonAction(action_id="x")
              )
          ],
          actions=[schema.ActionDefinition(id="x", python_import="m.f")],
      )
      with self.assertRaisesRegex(
          engine.EngineError, rf"Stage name '{re.escape(bad)}' is "
      ):
        engine.LightflowEngine(wf).compile()

  def test_dry_run_seed_hints_and_summary(self) -> None:
    module_name = __name__
    manifest = os.path.join(self.temp_dir, "wf_seed.yaml")
    with open(manifest, "w", encoding="utf-8") as f:
      f.write(f"""
name: seed_wf
strict_expressions: true
actions:
  - id: compute
    python_import: {module_name}.act_emit_count_5
stages:
  - name: prod_only
    run_if: "payload.environment == 'PROD' && !has(payload.skip)"
    python_action:
      action_id: compute
  - name: after
    run_after: [prod_only]
    python_action:
      action_id: compute
""")
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
      lib.LightflowRunnerCLI().dry_run(lightflow=manifest)
    out = buf.getvalue()
    # Unseeded top-level keys defer (and keep tracing) instead of pruning.
    self.assertIn(
        "[DEFERRED TO RUNTIME (awaits --payload keys: environment)]", out
    )
    self.assertNotIn('"skip"', out)  # has() refs are not seed candidates
    self.assertIn("Stage: after", out)
    self.assertIn(
        "Summary: 2 stages · 2 would run (2 simulated, 0 not simulated)"
        " · 0 operator gate(s) · 1 deferred to runtime · 0 skipped",
        out,
    )
    self.assertIn(
        "💡 Seed these keys to trace the deferred branches (skip any that an"
        ' upstream stage sets at runtime): --payload=\'{"environment":'
        ' "<value>"}\'  (needed by: prod_only)',
        out,
    )
    seeded = io.StringIO()
    with contextlib.redirect_stdout(seeded):
      lib.LightflowRunnerCLI().dry_run(
          lightflow=manifest, payload='{"environment": "DEV"}'
      )
    self.assertIn("-> False", seeded.getvalue())
    self.assertIn("· 0 deferred to runtime · 2 skipped", seeded.getvalue())
    self.assertNotIn("💡", seeded.getvalue())

  def test_dry_run_strict_defers_unsimulated_upstream(self) -> None:
    module_name = __name__
    manifest = os.path.join(self.temp_dir, "wf_dry.yaml")
    with open(manifest, "w", encoding="utf-8") as f:
      f.write(f"""
name: strict_dry
strict_expressions: true
actions:
  - id: compute
    python_import: {module_name}.act_silent
stages:
  - name: scan
    python_action:
      action_id: compute
  - name: triage
    run_after: [scan]
    run_if: "payload.n_high > 0"
    python_action:
      action_id: compute
""")
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
      lib.LightflowRunnerCLI().dry_run(lightflow=manifest)
    # `scan` is unsimulated (act_silent has no dry_run); under strict mode the
    # missing top-level key is a MissingFieldError, which must still defer.
    self.assertIn(
        "Condition 'payload.n_high > 0' -> [DEFERRED TO RUNTIME",
        buf.getvalue(),
    )


class PayloadCollisionTest(_SandboxTestCase):
  """Top-level key overwrites are surfaced at run, dry-run, and status time."""

  def setUp(self) -> None:
    super().setUp()
    self.manifest = self._write(
        "wf.yaml",
        f"""
name: collisions_wf
actions:
  - id: a
    python_import: {__name__}.act_emit_count_42
  - id: b
    python_import: {__name__}.act_emit_count_5
stages:
  - name: scan
    python_action:
      action_id: a
  - name: triage
    run_after: [scan]
    run_if: "payload.count > 0"
    python_action:
      action_id: b
""",
    )
    # Same two stages, but nothing reads the top-level mirror: the normal
    # reusable-action pattern, which must not warn.
    self.quiet_manifest = self._write(
        "quiet.yaml",
        f"""
name: quiet_wf
actions:
  - id: a
    python_import: {__name__}.act_emit_count_42
  - id: b
    python_import: {__name__}.act_emit_count_5
stages:
  - name: scan
    python_action:
      action_id: a
  - name: triage
    run_after: [scan]
    run_if: "payload.outputs.scan.count > 0"
    python_action:
      action_id: b
""",
    )

  def test_overwrite_nobody_reads_at_top_level_is_quiet(self) -> None:
    cli = lib.LightflowRunnerCLI()
    dry = io.StringIO()
    with contextlib.redirect_stdout(dry):
      cli.dry_run(lightflow=self.quiet_manifest, payload='{"count": 1}')
    self.assertNotIn("Overwrites top-level", dry.getvalue())
    run = io.StringIO()
    with (
        contextlib.redirect_stdout(run),
        mock.patch.object(engine, "send_notification"),
    ):
      cli.start(
          lightflow=self.quiet_manifest, log_id="quiet", payload='{"count": 1}'
      )
    self.assertNotIn("overwrote top-level", run.getvalue())
    self.assertIn("Lightflow completed successfully", run.getvalue())
    # Provenance still shows every writer, so the information is not lost.
    status = io.StringIO()
    with contextlib.redirect_stdout(status):
      cli.status(lightflow=self.quiet_manifest, log_id="quiet", verbose=True)
    self.assertIn("count ← triage  (also set by: scan)", status.getvalue())

  def test_merge_reports_collisions_and_provenance(self) -> None:
    payload: dict[str, Any] = {"count": 1}
    self.assertEqual(
        engine.merge_stage_payload(payload, "scan", {"count": 42, "s": "ok"}),
        [("count", "initial payload")],
    )
    self.assertEqual(
        engine.merge_stage_payload(payload, "triage", {"count": 5, "s": "ok"}),
        [("count", "scan")],  # identical `s` is not a collision
    )
    self.assertEqual(
        engine.top_level_key_provenance(payload),
        {"count": ("triage", ["scan"]), "s": ("triage", ["scan"])},
    )
    # A stage re-writing its own key (poll ticks, retries) is not a collision,
    # even when the new value happens to differ.
    self.assertEqual(
        engine.merge_stage_payload(payload, "triage", {"count": 6}), []
    )
    self.assertEqual(payload["count"], 6)

  def test_polling_ticks_do_not_warn_about_their_own_progress(self) -> None:
    module_name = __name__
    manifest = os.path.join(self.temp_dir, "poll.yaml")
    with open(manifest, "w", encoding="utf-8") as f:
      f.write(f"""
name: poll_wf
actions:
  - id: tick
    python_import: {module_name}.act_tick_counter
stages:
  - name: await_job
    polling_policy:
      condition: "payload.outputs.await_job.n >= 3"
      interval_seconds: 1
      max_attempts: 5
      poll_tick_action:
        action_id: tick
""")
    _TICKS.clear()
    buf = io.StringIO()
    with (
        contextlib.redirect_stdout(buf),
        mock.patch.object(engine, "send_notification"),
        mock.patch.object(engine.time, "sleep"),
    ):
      lib.LightflowRunnerCLI().start(lightflow=manifest, log_id="poll")
    self.assertNotIn("overwrote top-level", buf.getvalue())
    self.assertIn("Lightflow completed successfully", buf.getvalue())

  def test_run_dry_run_and_verbose_status_surface_collisions(self) -> None:
    cli = lib.LightflowRunnerCLI()
    dry = io.StringIO()
    with contextlib.redirect_stdout(dry):
      cli.dry_run(lightflow=self.manifest, payload='{"count": 1}')
    self.assertIn(
        "⚠️ Overwrites top-level payload key 'count' (previously set by"
        " initial payload)",
        dry.getvalue(),
    )
    self.assertIn(
        "⚠️ Overwrites top-level payload key 'count' (previously set by scan)",
        dry.getvalue(),
    )

    run = io.StringIO()
    with (
        contextlib.redirect_stdout(run),
        mock.patch.object(engine, "send_notification"),
    ):
      cli.start(lightflow=self.manifest, log_id="coll", payload='{"count": 1}')
    self.assertIn(
        "⚠️ [triage] overwrote top-level payload.count (previously set by"
        " scan), which an expression reads",
        run.getvalue(),
    )

    status = io.StringIO()
    with contextlib.redirect_stdout(status):
      cli.status(lightflow=self.manifest, log_id="coll", verbose=True)
    self.assertIn("TOP-LEVEL KEY PROVENANCE", status.getvalue())
    self.assertIn("count ← triage  (also set by: scan)", status.getvalue())
    self.assertIn("status ← triage  (also set by: scan)", status.getvalue())


class ListAndManifestTrackingTest(_SandboxTestCase):
  """`list`, Passport manifest metadata, and the same-log-id guard."""

  def setUp(self) -> None:
    super().setUp()
    self.manifest_a = self._manifest("alpha_wf", "a.yaml")
    self.manifest_b = self._manifest("beta_wf", "b.yaml")

  def _manifest(self, name: str, filename: str) -> str:
    path = os.path.join(self.temp_dir, filename)
    with open(path, "w", encoding="utf-8") as f:
      f.write(f"""
name: {name}
actions:
  - id: compute
    python_import: {__name__}.act_step_1
stages:
  - name: first
    python_action:
      action_id: compute
  - name: gate
    run_after: [first]
    operator_action:
      instructions: "'Approve?'"
""")
    return path

  def test_start_records_manifest_and_status_infers_it(self) -> None:
    cli = lib.LightflowRunnerCLI()
    with (
        contextlib.redirect_stdout(io.StringIO()),
        mock.patch.object(engine, "send_notification"),
        self.assertRaises(engine.OperatorActionSuspended),
    ):
      cli.start(lightflow=self.manifest_a, log_id="run1")
    passport = lib.PassportManager("run1").load_passport()
    assert passport is not None
    self.assertEqual(passport.lightflow_name, "alpha_wf")
    self.assertEqual(passport.lightflow_path, os.path.abspath(self.manifest_a))

    # `status` no longer needs --lightflow for runs that recorded it.
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
      with self.assertRaises(lib.LightflowAlreadyPausedError):
        cli.status(log_id="run1")
    self.assertIn("Lightflow 'alpha_wf' (log ID: run1): PAUSED", buf.getvalue())

    # Reusing the log ID with a different lightflow is refused up front.
    with self.assertRaisesRegex(
        ValueError, r"already holds state for lightflow 'alpha_wf'"
    ):
      with contextlib.redirect_stdout(io.StringIO()):
        cli.start(lightflow=self.manifest_b, log_id="run1")

  def test_resume_infers_manifest_and_reports_moved_manifest(self) -> None:
    cli = lib.LightflowRunnerCLI()
    with (
        contextlib.redirect_stdout(io.StringIO()),
        mock.patch.object(engine, "send_notification"),
        self.assertRaises(engine.OperatorActionSuspended),
    ):
      cli.start(lightflow=self.manifest_a, log_id="r2")
    moved = self.manifest_a + ".moved"
    os.rename(self.manifest_a, moved)
    try:
      with self.assertRaisesRegex(ValueError, "no longer exists at"):
        cli.status(log_id="r2")
      with self.assertRaisesRegex(ValueError, "no longer exists at"):
        cli.resume(log_id="r2", stage="gate", resolution="APPROVE")
    finally:
      os.rename(moved, self.manifest_a)
    buf = io.StringIO()
    with (
        contextlib.redirect_stdout(buf),
        mock.patch.object(engine, "send_notification"),
    ):
      cli.resume(log_id="r2", stage="gate", resolution="APPROVE")
    self.assertIn("Lightflow completed successfully", buf.getvalue())

  def test_status_without_lightflow_on_legacy_passport_is_explicit(
      self,
  ) -> None:
    legacy = schema.Passport()
    stamp = legacy.stamps.add()
    stamp.stage_name = "first"
    stamp.status = schema.StampStatus.COMPLETED
    lib.PassportManager("legacy").save_passport(legacy)
    with self.assertRaisesRegex(ValueError, "predates manifest tracking"):
      lib.LightflowRunnerCLI().status(log_id="legacy")
    # Legacy passports are backfilled the next time `start` sees them.
    cli = lib.LightflowRunnerCLI()
    with (
        contextlib.redirect_stdout(io.StringIO()),
        mock.patch.object(engine, "send_notification"),
        self.assertRaises(engine.OperatorActionSuspended),
    ):
      cli.start(lightflow=self.manifest_a, log_id="legacy")
    reloaded = lib.PassportManager("legacy").load_passport()
    assert reloaded is not None
    self.assertEqual(reloaded.lightflow_name, "alpha_wf")

  def test_list_shows_runs_states_and_orphan_locks(self) -> None:
    cli = lib.LightflowRunnerCLI()
    with (
        contextlib.redirect_stdout(io.StringIO()),
        mock.patch.object(engine, "send_notification"),
        self.assertRaises(engine.OperatorActionSuspended),
    ):
      cli.start(lightflow=self.manifest_a, log_id="paused_run")
    done = schema.Passport()
    done.lightflow_name = "beta_wf"
    done.lightflow_path = self.manifest_b
    for name in ("first", "gate"):
      st = done.stamps.add()
      st.stage_name = name
      st.status = schema.StampStatus.COMPLETED
      st.timestamp.GetCurrentTime()
    lib.PassportManager("done_run").save_passport(done)
    # An interrupted `start` can leave a lock with no state directory behind.
    with open(
        os.path.join(self.temp_dir, "lightflow_state_ghost.lock"), "w"
    ) as f:
      f.write("")
    with self.assertRaises(lib.LightflowStateNotFoundError):
      cli.resume(log_id="missing_run")

    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
      cli.list()
    out = buf.getvalue()
    self.assertIn(f"Runs under {self.temp_dir}", out)
    self.assertRegex(
        out,
        r"paused_run\s+alpha_wf\s+⏸️ PAUSED\s+\d+s ago\s+"
        + re.escape(os.path.abspath(self.manifest_a)),
    )
    self.assertRegex(out, r"done_run\s+beta_wf\s+✅ COMPLETED\s+\d+s ago")
    self.assertIn(
        "⚠️ orphan lock for 'ghost' (no state directory); remove with"
        " 'cleanup --log_id=ghost'",
        out,
    )
    self.assertNotIn("missing_run", out)
    # Newest first: done_run was written after paused_run.
    self.assertLess(out.index("done_run"), out.index("paused_run"))

    empty = io.StringIO()
    with contextlib.redirect_stdout(empty):
      cli.list(state_dir=os.path.join(self.temp_dir, "nope"))
    self.assertIn("No runs found", empty.getvalue())


def act_needs_summary(
    payload: dict[str, Any], dry_run: bool = False, **static_kwargs: Any
) -> tuple[dict[str, Any], str]:
  del dry_run, static_kwargs
  return {"summary_len": len(payload["summary"])}, "Measured summary"


class DryRunDiagnosticsTest(_SandboxTestCase):
  """Behaviours added after multi-tier dogfooding of the CLI."""

  def test_none_failed_joins_after_complementary_branches(self) -> None:
    manifest = self._write(
        "join.yaml",
        f"""
name: join_wf
strict_expressions: true
actions:
  - id: compute
    python_import: {__name__}.act_emit_count_42
stages:
  - name: scan
    python_action: {{"action_id": "compute"}}
  - name: big
    run_after: [scan]
    run_if: "payload.outputs.scan.count > 10"
    python_action: {{"action_id": "compute"}}
  - name: small
    run_after: [scan]
    run_if: "payload.outputs.scan.count <= 10"
    python_action: {{"action_id": "compute"}}
  - name: join_default
    run_after: [big, small]
    python_action: {{"action_id": "compute"}}
  - name: join_none_failed
    run_after: [big, small]
    trigger_rule: NONE_FAILED
    python_action: {{"action_id": "compute"}}
""",
    )
    dry = io.StringIO()
    with contextlib.redirect_stdout(dry):
      lib.LightflowRunnerCLI().dry_run(lightflow=manifest)
    out = dry.getvalue()
    # ALL_SUCCESS join is skipped and the trace says how to fix it.
    self.assertIn("set `trigger_rule: NONE_FAILED` on 'join_default'", out)
    self.assertRegex(
        out,
        r"Stage: join_none_failed\n  Depends On: big, small\n  Trigger:"
        r" NONE_FAILED\n  Action: \[RUN\]",
    )
    run = io.StringIO()
    with (
        contextlib.redirect_stdout(run),
        mock.patch.object(engine, "send_notification"),
    ):
      lib.LightflowRunnerCLI().start(lightflow=manifest, log_id="join")
    status = io.StringIO()
    with contextlib.redirect_stdout(status):
      lib.LightflowRunnerCLI().status(log_id="join")
    self.assertIn("⏭️ join_default: skipped", status.getvalue())
    self.assertIn("✅ join_none_failed: completed", status.getvalue())

  def test_none_failed_still_cascades_failures(self) -> None:
    wf = schema.Lightflow.from_dict({
        "name": "j",
        "actions": [{"id": "x", "python_import": "m.f"}],
        "stages": [
            {"name": "a", "python_action": {"action_id": "x"}},
            {"name": "b", "python_action": {"action_id": "x"}},
            {
                "name": "join",
                "run_after": ["a", "b"],
                "trigger_rule": "NONE_FAILED",
                "python_action": {"action_id": "x"},
            },
        ],
    })
    eng = engine.LightflowEngine(wf)
    eng.compile()
    pp = schema.Passport()
    for name, st in (
        ("a", schema.StampStatus.SKIPPED),
        ("b", schema.StampStatus.FAILED),
    ):
      stamp = pp.stamps.add()
      stamp.stage_name = name
      stamp.status = st
    ok, status, reason = eng.evaluate_trigger_rule(wf.stages[2], pp)
    self.assertFalse(ok)
    self.assertEqual(status, schema.StampStatus.FAILED)
    self.assertEqual(reason, engine.UPSTREAM_FAILED_MESSAGE)

  def test_dry_run_marks_would_fail_and_lists_unused_actions(self) -> None:
    manifest = self._write(
        "fail.yaml",
        f"""
name: fail_wf
strict_expressions: true
actions:
  - id: compute
    python_import: {__name__}.act_emit_count_42
  - id: never_used
    python_import: {__name__}.act_emit_count_5
stages:
  - name: scan
    python_action: {{"action_id": "compute"}}
  - name: gated
    run_after: [scan]
    run_if: "payload.outputs.scan.cuont > 1"
    python_action: {{"action_id": "compute"}}
  - name: after
    run_after: [gated]
    python_action: {{"action_id": "compute"}}
""",
    )
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
      with self.assertRaisesRegex(
          lib.LightflowRunFailedError,
          r"Dry run: 1 stage\(s\) would fail at runtime: gated\.",
      ):
        lib.LightflowRunnerCLI().dry_run(lightflow=manifest)
    out = buf.getvalue()
    self.assertIn("did you mean 'count'?", out)
    self.assertIn("Status: [WOULD FAIL] ❌", out)
    self.assertNotIn("Status: [SKIPPED]\n\nStage: after", out)
    self.assertIn("· ❌ 1 would fail", out)
    self.assertIn("❌ Would fail at runtime: gated.", out)
    self.assertIn("ℹ️ Unused action id(s) in `actions:`: never_used", out)

  def test_dry_run_seed_hint_survives_upstream_deferral(self) -> None:
    manifest = self._write(
        "seed.yaml",
        f"""
name: seed_wf
strict_expressions: true
actions:
  - id: nosim
    python_import: {__name__}.act_step_1
stages:
  - name: scan
    python_action: {{"action_id": "nosim"}}
  - name: gate
    run_after: [scan]
    operator_action:
      instructions: "'Seed ' + string(payload.seed) + ' / ' + string(payload.outputs.scan.summary)"
""",
    )
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
      lib.LightflowRunnerCLI().dry_run(lightflow=manifest)
    out = buf.getvalue()
    self.assertIn(
        "[DEFERRED TO RUNTIME (awaits outputs of: scan; --payload keys: seed)]",
        out,
    )
    self.assertIn('--payload=\'{"seed": "<value>"}\'', out)
    self.assertIn("💡 Not simulated: scan (action 'nosim')", out)

  def test_dry_run_does_not_claim_missing_dry_run_param_when_upstream_unsimulated(
      self,
  ) -> None:
    manifest = self._write(
        "downstream_dry_run.yaml",
        f"""
name: downstream_dry_run_wf
actions:
  - id: raw_act
    python_import: {__name__}.act_step_1
  - id: sim_act
    python_import: {__name__}.act_needs_summary
stages:
  - name: raw
    python_action: {{"action_id": "raw_act"}}
  - name: downstream
    run_after: [raw]
    python_action: {{"action_id": "sim_act"}}
  - name: gate
    run_after: [downstream]
    operator_action:
      instructions: "'Len ' + string(payload.outputs.downstream.summary_len)"
""",
    )
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
      lib.LightflowRunnerCLI().dry_run(lightflow=manifest)
    out = buf.getvalue()
    self.assertIn("💡 Not simulated: raw (action 'raw_act').", out)
    self.assertNotIn("downstream (action 'sim_act')", out)

  def test_runtime_failure_on_unseeded_key_suggests_payload(self) -> None:
    manifest = self._write(
        "unseeded.yaml",
        f"""
name: unseeded_wf
strict_expressions: true
actions:
  - id: compute
    python_import: {__name__}.act_emit_count_42
stages:
  - name: scan
    python_action: {{"action_id": "compute"}}
  - name: gate
    run_after: [scan]
    operator_action:
      instructions: "'Release ' + payload.release_label"
""",
    )
    buf = io.StringIO()
    with (
        contextlib.redirect_stdout(buf),
        mock.patch.object(engine, "send_notification"),
        self.assertRaises(lib.LightflowRunFailedError),
    ):
      lib.LightflowRunnerCLI().start(lightflow=manifest, log_id="unseeded")
    out = buf.getvalue()
    self.assertIn(
        "💡 Stage(s) failed on top-level payload key(s) release_label", out
    )
    self.assertIn(
        'lightflow resume --log_id=unseeded --payload=\'{"release_label":'
        ' "<value>"}\'',
        out,
    )
    # Following the suggestion renders the gate.
    with (
        contextlib.redirect_stdout(io.StringIO()),
        mock.patch.object(engine, "send_notification"),
        self.assertRaises(engine.OperatorActionSuspended) as ctx,
    ):
      lib.LightflowRunnerCLI().resume(
          log_id="unseeded", payload='{"release_label": "v1"}'
      )
    self.assertIn("Release v1", str(ctx.exception))

  def test_notifications_default_to_milestones(self) -> None:
    sent: list[str] = []

    def fake_run(cmd, **kwargs):
      del kwargs
      sent.append(cmd[2].removeprefix("--title="))

    with (
        mock.patch.dict(
            os.environ, {"ANTIGRAVITY_CONVERSATION_ID": "conv"}, clear=False
        ),
        mock.patch("shutil.which", return_value="/bin/agentapi"),
        mock.patch("subprocess.run", side_effect=fake_run),
    ):
      os.environ.pop("LIGHTFLOW_NOTIFY", None)
      engine.send_notification("Stage Failed: b", "❌ b: failed")
      engine.wait_for_notifications(timeout=5)
      default_sent = list(sent)
      sent.clear()
      os.environ["LIGHTFLOW_NOTIFY"] = "milestones"
      engine.send_notification("Stage Entered: a", "🎬 a: entered")
      engine.send_notification("Stage Completed: a", "✅ a: completed")
      engine.send_notification("Stage Failed: b", "❌ b: failed")
      engine.send_notification("Operator Action Suspended: g", "⏸️ g")
      engine.send_notification("Lightflow completed", "done")
      engine.wait_for_notifications(timeout=5)
      milestones = list(sent)
      sent.clear()
      os.environ["LIGHTFLOW_NOTIFY"] = "all"
      engine.send_notification("Stage Entered: a", "🎬 a: entered")
      engine.wait_for_notifications(timeout=5)
      everything = list(sent)
      sent.clear()
      os.environ["LIGHTFLOW_NOTIFY"] = "off"
      engine.send_notification("Stage Failed: b", "❌ b: failed")
      engine.wait_for_notifications(timeout=5)
      nothing = list(sent)
    self.assertEqual(default_sent, [])
    self.assertEqual(
        milestones,
        [
            "Stage Failed: b",
            "Operator Action Suspended: g",
            "Lightflow completed",
        ],
    )
    self.assertEqual(everything, ["Stage Entered: a"])
    self.assertEqual(nothing, [])

  def test_verbose_status_reports_stage_durations(self) -> None:
    manifest = self._write(
        "dur.yaml",
        f"""
name: dur_wf
actions:
  - id: compute
    python_import: {__name__}.act_emit_count_42
stages:
  - name: scan
    python_action: {{"action_id": "compute"}}
""",
    )
    with (
        contextlib.redirect_stdout(io.StringIO()),
        mock.patch.object(engine, "send_notification"),
    ):
      lib.LightflowRunnerCLI().start(lightflow=manifest, log_id="dur")
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
      lib.LightflowRunnerCLI().status(log_id="dur", verbose=True)
    self.assertRegex(
        buf.getvalue(), r"Stage 'scan' -> Completed: .* \(took \d+\.\ds\)"
    )


def act_never_ready(
    payload: dict[str, Any], **static_kwargs: Any
) -> tuple[dict[str, Any], str]:
  """Polling body whose condition never becomes true."""
  del payload, static_kwargs
  return (
      {"ready": False, "progress": "still provisioning"},
      "status=RUNNING (75%).",
  )


def act_sleepy(
    payload: dict[str, Any], **static_kwargs: Any
) -> tuple[dict[str, Any], str]:
  del payload, static_kwargs
  time.sleep(1.5)
  return {}, "done"


class FailurePathsTest(_SandboxTestCase):
  """Behaviours added after the second multi-tier dogfood round."""

  silence_notifications = True

  def _latest(self, log_id: str) -> dict[str, schema.StampStatus]:
    pp = lib.PassportManager(log_id).load_passport()
    assert pp is not None
    return {s.stage_name: s.status for s in pp.stamps}

  def test_polling_yield_is_waiting_exit_5_without_collateral(self) -> None:
    manifest = self._write(
        "wait.yaml",
        f"""
name: wait_wf
actions:
  - id: never
    python_import: {__name__}.act_never_ready
  - id: compute
    python_import: {__name__}.act_emit_count_42
stages:
  - name: wait_for_it
    python_action: {{"action_id": "never"}}
    polling_policy:
      condition: "payload.outputs.wait_for_it.ready == true"
      interval_seconds: 1
      max_attempts: 2
  - name: after
    run_after: [wait_for_it]
    python_action: {{"action_id": "compute"}}
""",
    )
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
      with self.assertRaises(lib.LightflowWaitingError) as ctx:
        lib.LightflowRunnerCLI().start(lightflow=manifest, log_id="wait_run")
    out = buf.getvalue()
    self.assertTrue(getattr(ctx.exception, "already_reported", False))
    self.assertIn("⏳ Lightflow is waiting: polling stage 'wait_for_it'", out)
    # The whole tick message survives, even though it contains ").".
    self.assertIn("Last progress: status=RUNNING (75%).", out)
    self.assertIn("lightflow resume --log_id=wait_run", out)
    # Downstream is untouched: no collateral FAILED stamps.
    latest = self._latest("wait_run")
    self.assertEqual(latest["wait_for_it"], schema.StampStatus.FAILED)
    self.assertNotIn("after", latest)
    # The runner maps it to exit 5, and status reports WAITING (exit 5 too).
    self.assertEqual(lib.EXIT_WAITING, 5)
    status_buf = io.StringIO()
    with contextlib.redirect_stdout(status_buf):
      with self.assertRaises(lib.LightflowWaitingError):
        lib.LightflowRunnerCLI().status(log_id="wait_run")
    self.assertIn(
        "⏳ wait_for_it: waiting (polling exhausted max attempts; last"
        " progress: status=RUNNING (75%).)",
        status_buf.getvalue(),
    )
    self.assertIn("⬜ after: not started", status_buf.getvalue())

  def test_resume_with_resolution_but_no_stage_refuses_without_mutation(
      self,
  ) -> None:
    manifest = self._write(
        "reject_no_stage.yaml",
        f"""
name: reject_no_stage_wf
actions:
  - id: fail
    python_import: {__name__}.act_break_then_fail_rollback
  - id: compute
    python_import: {__name__}.act_emit_count_42
stages:
  - name: broken
    python_action: {{"action_id": "fail"}}
  - name: after
    run_after: [broken]
    python_action: {{"action_id": "compute"}}
""",
    )
    cli = lib.LightflowRunnerCLI()
    with self.assertRaises(lib.LightflowRunFailedError):
      cli.start(lightflow=manifest, log_id="rns")
    pm = lib.PassportManager("rns")
    with open(pm.passport_file, "rb") as f:
      before = f.read()

    # A REJECT (or a comment) only means something against a named gate.
    # Before the fix this fell through to "re-arm failed stages and run".
    refused = (
        lambda: cli.resume(log_id="rns", resolution="REJECT"),
        lambda: cli.resume(log_id="rns", resolution="APPROVE"),
        lambda: cli.resume(log_id="rns", comment="stop"),
    )
    for i, call in enumerate(refused):
      with self.subTest(i=i):
        with self.assertRaisesRegex(ValueError, r"require '--stage=<gate>'"):
          call()
        with open(pm.passport_file, "rb") as f:
          self.assertEqual(before, f.read())
    latest = self._latest("rns")
    self.assertEqual(latest["broken"], schema.StampStatus.FAILED)
    self.assertNotIn(schema.StampStatus.PENDING, latest.values())

    # A bare resume still takes the re-arm-and-continue path.
    with self.assertRaises(lib.LightflowRunFailedError):
      cli.resume(log_id="rns")
    with open(pm.passport_file, "rb") as f:
      self.assertNotEqual(before, f.read())

  def test_rejected_gate_footer_and_one_call_reopen(self) -> None:
    manifest = self._write(
        "reject.yaml",
        f"""
name: reject_wf
actions:
  - id: compute
    python_import: {__name__}.act_emit_count_42
stages:
  - name: gate
    operator_action:
      instructions: "'Ship it?'"
      json_schema: '{{"type": "object", "required": ["approved"]}}'
  - name: ship
    run_after: [gate]
    python_action: {{"action_id": "compute"}}
""",
    )
    cli = lib.LightflowRunnerCLI()
    with self.assertRaises(engine.OperatorActionSuspended):
      cli.start(lightflow=manifest, log_id="rej_run")
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
      with self.assertRaisesRegex(
          lib.LightflowRunFailedError, r"🛑 Lightflow stopped: operator gate"
      ):
        cli.resume(
            log_id="rej_run",
            stage="gate",
            resolution="REJECT",
            comment="not today",
        )
    out = buf.getvalue()
    self.assertIn("Nothing to fix. To re-open the gate", out)
    self.assertIn(
        "lightflow resume --log_id=rej_run --stage=gate --resolution=APPROVE",
        out,
    )
    self.assertNotIn("Root failure(s)", out)
    # status: 🛑 rejected, not ❌ failed.
    sbuf = io.StringIO()
    with contextlib.redirect_stdout(sbuf):
      with self.assertRaises(lib.LightflowRunFailedError) as sctx:
        cli.status(log_id="rej_run")
    self.assertIn("🛑 gate: rejected", sbuf.getvalue())
    self.assertIn("⛔ ship: blocked", sbuf.getvalue())
    self.assertIn(
        "--stage=gate --resolution=APPROVE|REJECT", str(sctx.exception)
    )

    # One call: re-open the rejected gate and approve it; stale comment gone.
    cli.resume(log_id="rej_run", stage="gate", resolution="APPROVE")
    latest = self._latest("rej_run")
    self.assertEqual(latest["gate"], schema.StampStatus.COMPLETED)
    self.assertEqual(latest["ship"], schema.StampStatus.COMPLETED)
    pp = lib.PassportManager("rej_run").load_passport()
    assert pp is not None
    gate_out = pp.payload.get("outputs", {}).get("gate", {})
    self.assertEqual(gate_out.get("approved"), True)
    self.assertNotIn("rejection_comment", gate_out)

  def test_bare_resume_on_rejected_gate_only_reopens(self) -> None:
    manifest = self._write(
        "reject2.yaml",
        """
name: reject_wf
stages:
  - name: gate
    operator_action:
      instructions: "'Ship it?'"
""",
    )
    cli = lib.LightflowRunnerCLI()
    with self.assertRaises(engine.OperatorActionSuspended):
      cli.start(lightflow=manifest, log_id="rej2")
    with self.assertRaises(lib.LightflowRunFailedError):
      cli.resume(log_id="rej2", stage="gate", resolution="REJECT")
    # No --resolution/--payload/--comment: re-open and pause, don't decide.
    with self.assertRaises(engine.OperatorActionSuspended):
      cli.resume(log_id="rej2", stage="gate")
    self.assertEqual(self._latest("rej2")["gate"], schema.StampStatus.PAUSED)

  def test_second_start_while_locked_is_running_error(self) -> None:
    manifest = self._write(
        "lock.yaml",
        f"""
name: lock_wf
actions:
  - id: compute
    python_import: {__name__}.act_emit_count_42
stages:
  - name: a
    python_action: {{"action_id": "compute"}}
""",
    )
    pm = lib.PassportManager("lock_run")
    with pm.lock():
      with self.assertRaises(lib.LightflowRunningError):
        lib.LightflowRunnerCLI().start(lightflow=manifest, log_id="lock_run")
    # Lock released: the run proceeds normally afterwards.
    lib.LightflowRunnerCLI().start(lightflow=manifest, log_id="lock_run")
    self.assertEqual(
        self._latest("lock_run")["a"], schema.StampStatus.COMPLETED
    )

  def test_start_with_broken_manifest_leaves_no_orphan_lock(self) -> None:
    broken = self._write(
        "broken.yaml",
        "name: broken\nstages:\n  - name: x\n    run_after: [nope]\n",
    )
    with self.assertRaisesRegex(engine.EngineError, "Compilation Error"):
      lib.LightflowRunnerCLI().start(lightflow=broken, log_id="orphan_run")
    self.assertFalse(
        os.path.isdir(os.path.join(self.temp_dir, "lightflow_state_orphan_run"))
    )
    self.assertFalse(
        os.path.exists(
            os.path.join(self.temp_dir, "lightflow_state_orphan_run.lock")
        )
    )

  def test_dry_run_does_not_print_a_preview_on_compile_error(self) -> None:
    broken = self._write(
        "broken.yaml",
        "name: broken\nstages:\n  - name: x\n    run_after: [nope]\n",
    )
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
      with self.assertRaisesRegex(engine.EngineError, "Compilation Error"):
        lib.LightflowRunnerCLI().dry_run(
            lightflow=broken, payload={"env": "prod"}
        )
    self.assertEqual(buf.getvalue(), "")

  def test_dry_run_prints_policies_and_json_payload(self) -> None:
    manifest = self._write(
        "policies.yaml",
        f"""
name: policy_wf
actions:
  - id: compute
    python_import: {__name__}.act_emit_count_42
  - id: never
    python_import: {__name__}.act_never_ready
stages:
  - name: flaky
    python_action: {{"action_id": "compute"}}
    retry_policy: {{"max_attempts": 4, "initial_backoff_seconds": 2}}
    rollback_action: {{"action_id": "compute"}}
  - name: wait
    run_after: [flaky]
    python_action: {{"action_id": "never"}}
    polling_policy:
      condition: "payload.outputs.wait.ready == true"
      interval_seconds: 7
      timeout_seconds: 60
  - name: done
    run_after: [flaky, wait]
    trigger_rule: ALL_DONE
    python_action: {{"action_id": "compute"}}
""",
    )
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
      lib.LightflowRunnerCLI().dry_run(
          lightflow=manifest, payload={"env": "prod"}
      )
    out = buf.getvalue()
    self.assertTrue(out.startswith("=== DRY RUN: policy_wf ===\n"))
    self.assertIn('Initial Payload: {"env": "prod"}', out)
    self.assertIn("Retry: up to 4 attempts, backoff 2s ×2.0", out)
    self.assertIn("Rollback: 'compute' runs if this stage fails", out)
    self.assertIn("Poll: every 7s, timeout 60s (yields with exit 5", out)
    self.assertIn("Trigger: ALL_DONE", out)

  def test_fractional_backoff_is_rejected_with_raw_value(self) -> None:
    with self.assertRaisesRegex(
        ValueError,
        r"RetryPolicy\.initial_backoff_seconds must be a whole"
        r" number.*got 0\.2",
    ):
      schema.RetryPolicy.from_dict({"initial_backoff_seconds": 0.2})
    # Integral floats and numeric strings are tolerated.
    self.assertEqual(
        schema.RetryPolicy.from_dict({"max_attempts": 3.0}).max_attempts, 3
    )
    self.assertEqual(
        schema.PollingPolicy.from_dict(
            {"condition": "true", "interval_seconds": "15"}
        ).interval_seconds,
        15,
    )
    with self.assertRaisesRegex(ValueError, r"PollingPolicy\.timeout_seconds"):
      schema.PollingPolicy.from_dict(
          {"condition": "true", "timeout_seconds": 1.5}
      )

  def test_timeout_message_warns_about_lingering_thread(self) -> None:
    wf = schema.Lightflow.from_dict({
        "name": "slow_wf",
        "actions": [{"id": "slow", "python_import": f"{__name__}.act_sleepy"}],
        "stages": [{
            "name": "slow",
            "python_action": {"action_id": "slow"},
            "timeout_seconds": 1,
        }],
    })
    eng = engine.LightflowEngine(wf)
    pp = schema.Passport()
    with self.assertRaises(engine.StageTimeoutError):
      eng.execute_stage("slow", pp)
    msg = pp.stamps[-1].message
    self.assertEqual(pp.stamps[-1].status, schema.StampStatus.FAILED)
    self.assertIn("exceeded timeout_seconds=1", msg)
    self.assertIn("worker thread keeps running", msg)
    self.assertNotIn("Engine error:", msg)


def act_cleanup_marker(
    payload: dict[str, Any], **static_kwargs: Any
) -> tuple[dict[str, Any], str]:
  del static_kwargs
  n = int(payload.get("outputs", {}).get("cleanup", {}).get("runs", 0)) + 1
  return {"runs": n}, f"cleanup run {n}"


def act_break_then_fail_rollback(
    payload: dict[str, Any], **static_kwargs: Any
) -> tuple[dict[str, Any], str]:
  del payload, static_kwargs
  raise RuntimeError("promotion API returned 503")


def act_failing_rollback(
    payload: dict[str, Any], **static_kwargs: Any
) -> tuple[dict[str, Any], str]:
  del payload, static_kwargs
  raise RuntimeError("lock held by another deployer")


class DayTwoOperationsTest(_SandboxTestCase):
  """Day-two behaviours: moved manifests, --force, re-opened gates."""

  state_subdir = "state"
  silence_notifications = True

  def _gate_wf(self, rel: str = "work/lf.yaml") -> str:
    return self._write(
        rel,
        f"""
name: day2_wf
strict_expressions: true
actions:
  - id: compute
    python_import: {__name__}.act_emit_count_42
  - id: cleanup
    python_import: {__name__}.act_cleanup_marker
stages:
  - name: prep
    python_action: {{"action_id": "compute"}}
  - name: gate
    run_after: [prep]
    operator_action:
      instructions: "'Promote?'"
      json_schema: '{{"type": "object", "required": ["approved", "ticket"], "properties": {{"ticket": {{"type": "string"}}}}}}'
  - name: promote
    run_after: [gate]
    run_if: "payload.outputs.gate.approved == true"
    python_action: {{"action_id": "compute"}}
  - name: cleanup
    run_after: [promote]
    trigger_rule: ALL_DONE
    python_action: {{"action_id": "cleanup"}}
""",
    )

  def _stamps(self, log_id: str) -> list[tuple[str, str]]:
    pp = lib.PassportManager(log_id).load_passport()
    assert pp is not None
    return [
        (s.stage_name, schema.StampStatus.Name(s.status)) for s in pp.stamps
    ]

  def test_resume_command_is_cwd_independent_and_pasteable(self) -> None:
    manifest = self._gate_wf()
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
      with self.assertRaises(engine.OperatorActionSuspended) as ctx:
        lib.LightflowRunnerCLI().start(lightflow=manifest, log_id="r1")
    cmd = "lightflow resume --log_id=r1 --stage=gate --resolution=APPROVE"
    self.assertIn(
        cmd + ' --payload=\'{"ticket": "<string>"}\'', str(ctx.exception)
    )
    self.assertNotIn("--lightflow", str(ctx.exception).split("Resume with:")[1])
    # `status` from any cwd reprints the same command.
    sbuf = io.StringIO()
    with contextlib.redirect_stdout(sbuf):
      with self.assertRaises(lib.LightflowAlreadyPausedError):
        lib.LightflowRunnerCLI().status(log_id="r1")
    self.assertIn("Resume with: " + cmd, sbuf.getvalue())

  def test_explicit_lightflow_on_moved_manifest_is_re_recorded(self) -> None:
    manifest = self._gate_wf()
    cli = lib.LightflowRunnerCLI()
    with self.assertRaises(engine.OperatorActionSuspended):
      cli.start(lightflow=manifest, log_id="mv")
    new_dir = os.path.join(self.temp_dir, "reorg")
    os.makedirs(new_dir)
    new_path = os.path.join(new_dir, "lf.yaml")
    shutil.move(manifest, new_path)
    # Without the flag: a clear pointer, not an errno.
    with self.assertRaisesRegex(ValueError, "no longer exists at"):
      cli.status(log_id="mv")
    # A wrong explicit path says so and does not crash with [Errno 2].
    with self.assertRaisesRegex(ValueError, r"No such manifest: 'nope\.yaml'"):
      cli.status(lightflow="nope.yaml", log_id="mv")
    # Passing the new path once re-records it ...
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
      with self.assertRaises(lib.LightflowRunFailedError):
        cli.resume(
            lightflow=new_path, log_id="mv", stage="gate", resolution="REJECT"
        )
    self.assertIn("ℹ️ Manifest path updated for 'mv'", buf.getvalue())
    pp = lib.PassportManager("mv").load_passport()
    assert pp is not None
    self.assertEqual(pp.lightflow_path, os.path.abspath(new_path))
    # ... so the printed re-open hint works verbatim without --lightflow.
    cli.resume(
        log_id="mv",
        stage="gate",
        resolution="APPROVE",
        payload={"ticket": "CHG-1"},
    )
    latest = dict(self._stamps("mv"))
    self.assertEqual(latest["promote"], "COMPLETED")

  def test_explicit_lightflow_of_other_workflow_is_not_adopted(self) -> None:
    manifest = self._gate_wf()
    cli = lib.LightflowRunnerCLI()
    with self.assertRaises(engine.OperatorActionSuspended):
      cli.start(lightflow=manifest, log_id="keep")
    other = self._write(
        "other/lf.yaml",
        "name: other_wf\nactions:\n  - id: c\n    python_import:"
        f" {__name__}.act_emit_count_42\nstages:\n  - name: prep\n   "
        ' python_action: {"action_id": "c"}\n  - name: gate\n    run_after:'
        ' [prep]\n    operator_action: {"instructions": "\'x\'"}\n',
    )
    # Neither `status` nor `resume` will drive this run with another
    # lightflow's manifest, and the recorded path is left alone.
    with contextlib.redirect_stdout(io.StringIO()):
      with self.assertRaisesRegex(ValueError, "already holds state for"):
        cli.status(lightflow=other, log_id="keep")
      with self.assertRaisesRegex(ValueError, "already holds state for"):
        cli.resume(lightflow=other, log_id="keep")
    pp = lib.PassportManager("keep").load_passport()
    assert pp is not None
    self.assertEqual(pp.lightflow_path, os.path.abspath(manifest))
    self.assertEqual(
        [s.stage_name for s in pp.stamps if s.stage_name == "prep"][:1],
        ["prep"],
    )

  def test_all_done_cleanup_reruns_after_gate_reopen(self) -> None:
    manifest = self._gate_wf()
    cli = lib.LightflowRunnerCLI()
    with self.assertRaises(engine.OperatorActionSuspended):
      cli.start(lightflow=manifest, log_id="ad")
    with contextlib.redirect_stdout(io.StringIO()):
      with self.assertRaises(lib.LightflowRunFailedError):
        cli.resume(log_id="ad", stage="gate", resolution="REJECT")
    # cleanup ran on the rejection path.
    self.assertIn(("cleanup", "COMPLETED"), self._stamps("ad"))
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
      cli.resume(
          log_id="ad",
          stage="gate",
          resolution="APPROVE",
          payload={"ticket": "CHG-2"},
      )
    self.assertIn("↻ cleanup re-armed", buf.getvalue())
    stamps = self._stamps("ad")
    # cleanup ran again, and after promote this time.
    cleanup_runs = [
        i for i, s in enumerate(stamps) if s == ("cleanup", "COMPLETED")
    ]
    promote_done = stamps.index(("promote", "COMPLETED"))
    self.assertEqual(len(cleanup_runs), 2)
    self.assertGreater(cleanup_runs[-1], promote_done)
    pp = lib.PassportManager("ad").load_passport()
    assert pp is not None
    self.assertEqual(pp.payload["outputs"]["cleanup"]["runs"], 2)

  def test_all_done_cleanup_reruns_after_failed_stage_is_rearmed(self) -> None:
    global _STAGE_2_SHOULD_FAIL
    manifest = self._write(
        "work/fail.yaml",
        f"""
name: fail_wf
actions:
  - id: flaky
    python_import: {__name__}.act_step_2_repairable
  - id: cleanup
    python_import: {__name__}.act_cleanup_marker
stages:
  - name: work
    python_action: {{"action_id": "flaky"}}
  - name: cleanup
    run_after: [work]
    trigger_rule: ALL_DONE
    python_action: {{"action_id": "cleanup"}}
  - name: post_cleanup
    run_after: [cleanup]
    python_action: {{"action_id": "cleanup"}}
""",
    )
    cli = lib.LightflowRunnerCLI()
    _STAGE_2_SHOULD_FAIL = True
    with contextlib.redirect_stdout(io.StringIO()):
      with self.assertRaises(lib.LightflowRunFailedError):
        cli.start(lightflow=manifest, log_id="fa")
    _STAGE_2_SHOULD_FAIL = False
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
      cli.resume(log_id="fa")
    self.assertIn("↻ cleanup re-armed", buf.getvalue())
    pp = lib.PassportManager("fa").load_passport()
    assert pp is not None
    self.assertEqual(pp.payload["outputs"]["cleanup"]["runs"], 2)
    self.assertEqual(pp.payload["outputs"]["post_cleanup"]["runs"], 3)

  def test_force_prints_what_it_discards(self) -> None:
    manifest = self._gate_wf()
    cli = lib.LightflowRunnerCLI()
    with self.assertRaises(engine.OperatorActionSuspended):
      cli.start(lightflow=manifest, log_id="fo")
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
      with self.assertRaises(engine.OperatorActionSuspended):
        cli.start(lightflow=manifest, log_id="fo", force=True)
    out = buf.getvalue()
    self.assertIn("⚠️ --force discarded the previous state of 'fo'", out)
    self.assertIn("1 completed stage(s) (prep)", out)
    self.assertIn("paused gate 'gate'", out)
    self.assertIn("`resume` would have kept", out)

  def test_rollback_failure_is_called_out_in_footer(self) -> None:
    manifest = self._write(
        "work/rb.yaml",
        f"""
name: rb_wf
actions:
  - id: boom
    python_import: {__name__}.act_break_then_fail_rollback
  - id: rb
    python_import: {__name__}.act_failing_rollback
stages:
  - name: promote
    python_action: {{"action_id": "boom"}}
    rollback_action: {{"action_id": "rb"}}
""",
    )
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
      with self.assertRaises(lib.LightflowRunFailedError):
        lib.LightflowRunnerCLI().start(lightflow=manifest, log_id="rb")
    out = buf.getvalue()
    self.assertIn("- promote: Failed after 1 attempt.", out)
    self.assertIn(
        "⚠️ rollback 'rb' ALSO FAILED: lock held by another deployer", out
    )
    self.assertIn("verify by hand before resuming", out)

  def test_status_not_found_names_the_state_dir(self) -> None:
    os.environ["LIGHTFLOW_STATE_DIR"] = os.path.join(self.temp_dir, "nope")
    with self.assertRaisesRegex(
        lib.LightflowStateNotFoundError,
        r"No execution state found for log ID 'zz' under .*nope"
        r" \(that directory does not exist\)",
    ):
      lib.LightflowRunnerCLI().status(log_id="zz")

  def test_dry_run_may_seed_outputs_but_start_may_not(self) -> None:
    manifest = self._gate_wf()
    # A dry run may pretend a gate was approved to trace the branch behind it.
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
      lib.LightflowRunnerCLI().dry_run(
          lightflow=manifest,
          payload={"outputs": {"gate": {"approved": True, "ticket": "T"}}},
      )
    self.assertRegex(
        buf.getvalue(),
        r"Stage: promote\n  Depends On: gate\n  Condition .* -> True",
    )
    # `start` seeds real state, where `outputs` is the engine's namespace.
    with contextlib.redirect_stdout(io.StringIO()):
      with self.assertRaisesRegex(ValueError, "reserved key 'outputs'"):
        lib.LightflowRunnerCLI().start(
            lightflow=manifest, log_id="res", payload={"outputs": {}}
        )
    # And the rejected `start` left no orphan lock behind.
    self.assertFalse(
        os.path.exists(
            os.path.join(self.temp_dir, "state", "lightflow_state_res.lock")
        )
    )

  def test_did_you_mean_for_stage_and_action_typos(self) -> None:
    bad_dep = self._write(
        "work/dep.yaml",
        "name: w\nactions:\n  - id: c\n    python_import:"
        f" {__name__}.act_emit_count_42\nstages:\n  - name: fast_track\n   "
        ' python_action: {"action_id": "c"}\n  - name: join\n    run_after:'
        ' [fast_trak]\n    python_action: {"action_id": "c"}\n',
    )
    with self.assertRaisesRegex(
        engine.EngineError,
        r"non-existent stage 'fast_trak'\. Did you mean 'fast_track'\?",
    ):
      lib.LightflowRunnerCLI().dry_run(lightflow=bad_dep)
    bad_act = self._write(
        "work/act.yaml",
        "name: w\nactions:\n  - id: promote\n    python_import:"
        f" {__name__}.act_emit_count_42\nstages:\n  - name: s\n   "
        ' python_action: {"action_id": "promot"}\n',
    )
    with self.assertRaisesRegex(
        engine.EngineError,
        r"unregistered action ID 'promot'\. Did you mean 'promote'\?",
    ):
      lib.LightflowRunnerCLI().dry_run(lightflow=bad_act)
    manifest = self._gate_wf()
    with self.assertRaises(engine.OperatorActionSuspended):
      lib.LightflowRunnerCLI().start(lightflow=manifest, log_id="dym")
    with self.assertRaisesRegex(
        ValueError, r"Unknown stage 'gat'\. Did you mean 'gate'\?"
    ):
      lib.LightflowRunnerCLI().resume(log_id="dym", stage="gat")

  def test_python_import_error_explains_manifest_relative_resolution(
      self,
  ) -> None:
    manifest = self._write(
        "work/imp.yaml",
        "name: w\nactions:\n  - id: c\n    python_import: no_such_mod_xyz.fn\n"
        'stages:\n  - name: s\n    python_action: {"action_id": "c"}\n',
    )
    with contextlib.redirect_stdout(io.StringIO()):
      with self.assertRaises(lib.LightflowRunFailedError):
        lib.LightflowRunnerCLI().start(lightflow=manifest, log_id="imp")
    pp = lib.PassportManager("imp").load_passport()
    assert pp is not None
    msg = pp.stamps[-1].message
    self.assertIn("Cannot import 'no_such_mod_xyz.fn' for action 'c'", msg)
    self.assertIn("relative to the manifest's directory", msg)
    self.assertIn(os.path.dirname(manifest), msg)

  def test_list_marks_missing_manifest(self) -> None:
    manifest = self._gate_wf()
    with self.assertRaises(engine.OperatorActionSuspended):
      lib.LightflowRunnerCLI().start(lightflow=manifest, log_id="ls")
    os.remove(manifest)
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
      lib.LightflowRunnerCLI().list()
    self.assertIn(
        "(missing — pass --lightflow=<new path> once to re-record)",
        buf.getvalue(),
    )


class RunStateContractTest(_SandboxTestCase):
  """Behaviours pinned down by the CL review: yields, re-opens, list, exits."""

  state_subdir = "state"
  silence_notifications = True

  def _latest(self, log_id: str) -> dict[str, str]:
    pp = lib.PassportManager(log_id).load_passport()
    assert pp is not None
    out: dict[str, str] = {}
    for st in pp.stamps:
      out[st.stage_name] = lib.effective_status_name(st)
    return out

  def _yield_and_gate_wf(self) -> str:
    # Two independent branches: a poll that yields, and a gate.
    return self._write(
        "work/par.yaml",
        f"""
name: par_wf
actions:
  - id: never
    python_import: {__name__}.act_never_ready
  - id: compute
    python_import: {__name__}.act_emit_count_42
stages:
  - name: wait_for_it
    python_action: {{"action_id": "never"}}
    rollback_action: {{"action_id": "compute"}}
    polling_policy:
      condition: "payload.outputs.wait_for_it.ready == true"
      interval_seconds: 1
      max_attempts: 1
  - name: after_wait
    run_after: [wait_for_it]
    python_action: {{"action_id": "compute"}}
  - name: side_branch
    python_action: {{"action_id": "compute"}}
  - name: gate
    run_after: [side_branch]
    operator_action:
      instructions: "'Go?'"
  - name: after_gate
    run_after: [gate]
    python_action: {{"action_id": "compute"}}
""",
    )

  def test_yield_parks_its_branch_but_independent_branches_continue(self):
    manifest = self._yield_and_gate_wf()
    cli = lib.LightflowRunnerCLI()
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
      # The poll yields first; the side branch still runs up to its gate.
      with self.assertRaises(engine.OperatorActionSuspended):
        cli.start(lightflow=manifest, log_id="par")
    latest = self._latest("par")
    self.assertEqual(latest["wait_for_it"], "WAITING")
    self.assertNotIn("after_wait", latest)  # parked, not blocked
    self.assertEqual(latest["side_branch"], "COMPLETED")
    self.assertEqual(latest["gate"], "PAUSED")
    # No rollback on a yield: the external job is still running.
    self.assertNotIn("Executing rollback action", buf.getvalue())
    pp = lib.PassportManager("par").load_passport()
    assert pp is not None
    self.assertNotIn("Rollback executed", pp.stamps[-1].message)

  def test_answering_gate_rearms_yielded_poll_without_collateral(self):
    manifest = self._yield_and_gate_wf()
    cli = lib.LightflowRunnerCLI()
    with contextlib.redirect_stdout(io.StringIO()):
      with self.assertRaises(engine.OperatorActionSuspended):
        cli.start(lightflow=manifest, log_id="par2")
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
      with self.assertRaises(lib.LightflowWaitingError):
        cli.resume(log_id="par2", stage="gate", resolution="APPROVE")
    out = buf.getvalue()
    self.assertIn("↻ wait_for_it re-armed: polling again.", out)
    latest = self._latest("par2")
    self.assertEqual(latest["after_gate"], "COMPLETED")
    self.assertEqual(latest["wait_for_it"], "WAITING")  # polled again, yielded
    self.assertNotIn("after_wait", latest)  # still no collateral stamp

  def test_list_distinguishes_waiting_and_rejected_from_failed(self):
    manifest = self._yield_and_gate_wf()
    cli = lib.LightflowRunnerCLI()
    with contextlib.redirect_stdout(io.StringIO()):
      with self.assertRaises(engine.OperatorActionSuspended):
        cli.start(lightflow=manifest, log_id="lw")
      with self.assertRaises(lib.LightflowRunFailedError):
        cli.resume(log_id="lw", stage="gate", resolution="REJECT")
    gate_only = self._write(
        "work/g.yaml",
        "name: g_wf\nstages:\n  - name: gate\n    operator_action:"
        ' {"instructions": "\'Go?\'"}\n',
    )
    with contextlib.redirect_stdout(io.StringIO()):
      with self.assertRaises(engine.OperatorActionSuspended):
        cli.start(lightflow=gate_only, log_id="lr")
      with self.assertRaises(lib.LightflowRunFailedError):
        cli.resume(log_id="lr", stage="gate", resolution="REJECT")
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
      cli.list()
    out = buf.getvalue()
    self.assertRegex(out, r"lr\s+g_wf\s+🛑 REJECTED")
    # A rejected gate outranks the parked poll in the coarse state.
    self.assertRegex(out, r"lw\s+par_wf\s+🛑 REJECTED")
    self.assertNotIn("❌ FAILED", out)

  def test_reopen_drops_top_level_keys_the_gate_mirrored(self):
    manifest = self._write(
        "work/keys.yaml",
        f"""
name: keys_wf
actions:
  - id: compute
    python_import: {__name__}.act_emit_count_42
stages:
  - name: gate
    operator_action:
      instructions: "'Ticket?'"
  - name: ship
    run_after: [gate]
    python_action: {{"action_id": "compute"}}
""",
    )
    cli = lib.LightflowRunnerCLI()
    with contextlib.redirect_stdout(io.StringIO()):
      with self.assertRaises(engine.OperatorActionSuspended):
        cli.start(lightflow=manifest, log_id="keys")
      with self.assertRaises(lib.LightflowRunFailedError):
        cli.resume(
            log_id="keys",
            stage="gate",
            resolution="REJECT",
            payload={"ticket": "OLD-1", "reviewer": "alice"},
        )
      cli.resume(
          log_id="keys",
          stage="gate",
          resolution="APPROVE",
          payload={"ticket": "NEW-2"},
      )
    pp = lib.PassportManager("keys").load_passport()
    assert pp is not None
    payload = pp.payload.to_dict()
    self.assertEqual(payload["ticket"], "NEW-2")
    self.assertNotIn("reviewer", payload)  # mirrored by the rejection only
    self.assertEqual(payload["outputs"]["gate"].get("ticket"), "NEW-2")
    self.assertNotIn("reviewer", payload["outputs"]["gate"])

  def test_resume_unknown_run_is_not_found_and_cleanup_lock_is_running(self):
    with self.assertRaises(lib.LightflowStateNotFoundError):
      lib.LightflowRunnerCLI().resume(log_id="ghost")
    pm = lib.PassportManager("busy")
    pm.save_passport(schema.Passport())
    with pm.lock():
      with self.assertRaises(lib.LightflowRunningError):
        lib.LightflowRunnerCLI().cleanup(log_id="busy")

  def test_dry_run_retry_line_matches_engine_defaults(self):
    manifest = self._write(
        "work/retry.yaml",
        f"""
name: retry_wf
actions:
  - id: compute
    python_import: {__name__}.act_emit_count_42
stages:
  - name: flaky
    python_action: {{"action_id": "compute"}}
    retry_policy: {{"initial_backoff_seconds": 2}}
""",
    )
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
      lib.LightflowRunnerCLI().dry_run(lightflow=manifest)
    self.assertIn("Retry: up to 1 attempts, backoff 2s ×2.0", buf.getvalue())
    self.assertEqual(engine.effective_retry_policy(None), (1, 5, 2.0))

  def test_missing_key_hint_handles_subscript_syntax(self):
    msgs = {
        "gate": (
            "no such key/index 'release' (strict) (in expression"
            " 'payload['release'] == 1')"
        ),
        "ship": (
            "no such key/index 'env' (strict) (in expression"
            ' \'payload["env"] == "prod" &&\n  payload.ok\')'
        ),
    }
    self.assertEqual(
        lib.state_lib._missing_top_level_keys_from_failures(  # pylint: disable=protected-access
            msgs, ["gate", "ship"]
        ),
        ["release", "env"],
    )

  def test_start_with_missing_manifest_path_is_a_clear_error(self):
    with self.assertRaisesRegex(ValueError, r"No such manifest: 'nope\.yaml'"):
      lib.LightflowRunnerCLI().start(lightflow="nope.yaml", log_id="x")
    with self.assertRaisesRegex(ValueError, r"No such manifest: 'nope\.yaml'"):
      lib.LightflowRunnerCLI().dry_run(lightflow="nope.yaml")

  def test_visualizer_defines_every_utility_class_it_uses(self):
    # github.com/google/lightflow/issues/19: visualizer.html ships its own
    # utility CSS subset; a class the markup uses but the subset lacks fails
    # silently (invisible status dots, no stage rings). Keep them in sync.
    html = visualizer._load_template()  # pylint: disable=protected-access
    style_match = re.search(r"<style>(.*?)</style>", html, re.S)
    assert style_match is not None
    defined = {
        m.group(1).replace("\\", "")
        for m in re.finditer(
            r"\.([A-Za-z](?:\\.|[^\s,{:>.])*)", style_match.group(1)
        )
    }
    # Every place a class name is spelled: class attributes (HTML and
    # template literals), className assignments, classList calls, and the
    # class-string variables the renderer composes (`dotColor = "..."`).
    sites = (
        r'class(?:Name)?\s*=\s*"([^"]*)"',
        r"classList\.(?:add|remove|toggle)\(([^)]*)\)",
        r'\w*(?:Color|Border|Ring|Badge|Bg)\s*=\s*"([^"]*)"',
    )
    used = set()
    for pattern in sites:
      for m in re.finditer(pattern, html):
        literal = re.sub(r"\$\{[^}]*\}", " ", m.group(1))
        if pattern.startswith("classList"):
          # Only the quoted arguments; `toggle("x", flag)` also has a flag.
          literal = " ".join(re.findall(r'"([^"]*)"', literal))
        used.update(re.findall(r"[A-Za-z][\w:\[\]()/.,#%-]*", literal))
    # JS hooks (no styling), substituted placeholders, and gradient stops that
    # are baked into .bg-gradient-to-tr.
    hooks = re.compile(
        r"^(?:tab|view|inspect|inspector|dag|wf|timeline|payload|raw|search"
        r"|toggle|type|zoom|edges|stage|orient|arrow|auto|marker|custom)[-\w]*$"
    )
    skip = {"from-sky-500", "to-indigo-500", "lightflow"}
    missing = sorted(
        t
        for t in used
        if t not in defined
        and t not in skip
        and not hooks.match(t)
        and "__" not in t
    )
    self.assertEqual(
        missing, [], f"visualizer.html uses undefined CSS: {missing}"
    )

  def test_visualize_infers_manifest_from_log_id(self):
    manifest = self._write(
        "work/viz.yaml",
        f"""
name: viz_wf
actions:
  - id: compute
    python_import: {__name__}.act_emit_count_42
stages:
  - name: scan
    python_action: {{"action_id": "compute"}}
""",
    )
    cli = lib.LightflowRunnerCLI()
    cli.start(lightflow=manifest, log_id="viz_run")
    html = cli.visualize(log_id="viz_run")
    self.assertIn("viz_wf", html)
    out_file = os.path.join(self.state_dir, "viz_out.html")
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
      runner_mod._dispatch_argv(  # pylint: disable=protected-access
          runner_mod.CliWrapper(cli),
          ["visualize", "--log_id=viz_run", f"--output={out_file}"],
      )
    self.assertEqual(buf.getvalue(), f"{out_file}\n")
    with self.assertRaises(lib.LightflowStateNotFoundError):
      cli.visualize(log_id="no_such_run")

  def test_list_accepts_explicit_state_dir_outside_env_sandbox(self):
    manifest = self._write(
        "work/list_ext.yaml",
        f"""
name: list_ext_wf
actions:
  - id: compute
    python_import: {__name__}.act_emit_count_42
stages:
  - name: scan
    python_action: {{"action_id": "compute"}}
""",
    )
    parent = os.environ.get("TEST_TMPDIR") or os.path.expanduser("~")
    with tempfile.TemporaryDirectory(
        dir=parent, prefix=".lf_test_state_"
    ) as custom_dir:
      with mock.patch.dict(
          os.environ, {"LIGHTFLOW_STATE_DIR": custom_dir}, clear=False
      ):
        lib.LightflowRunnerCLI().start(lightflow=manifest, log_id="ext_run")
      with mock.patch.dict(os.environ, {}, clear=False):
        os.environ.pop("LIGHTFLOW_STATE_DIR", None)
        runs, _, _ = lib.collect_runs(state_dir=custom_dir)
    self.assertEqual(len(runs), 1)
    self.assertEqual(runs[0].log_id, "ext_run")
    self.assertEqual(runs[0].state, "COMPLETED")

  def test_cli_wrapper_preserves_string_annotated_flags(self):
    seen: list[tuple[Any, Any, Any]] = []

    class _Dummy:

      def cmd(
          self,
          title: str | None = None,
          comment: str = "",
          cascade: bool = True,
      ) -> None:
        seen.append((title, comment, cascade))

    runner_mod._dispatch_argv(  # pylint: disable=protected-access
        runner_mod.CliWrapper(_Dummy()),
        [
            "cmd",
            '--title=["Release Gate"]',
            "--comment=false",
            "--cascade=false",
        ],
    )
    self.assertEqual(seen, [('["Release Gate"]', "false", False)])

  def test_dry_run_marks_missing_action_attribute_would_fail(self):
    manifest = self._write(
        "work/bad_action.yaml",
        f"""
name: bad_action_wf
actions:
  - id: broken
    python_import: {__name__}.no_such_function_attr
stages:
  - name: s1
    python_action: {{"action_id": "broken"}}
""",
    )
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
      with self.assertRaises(lib.LightflowRunFailedError):
        lib.LightflowRunnerCLI().dry_run(lightflow=manifest)
    out = buf.getvalue()
    self.assertIn("has no attribute 'no_such_function_attr'", out)
    self.assertIn("Status: [WOULD FAIL] ❌", out)

  def test_rearm_clears_rollback_outputs_and_rejected_gate_shows_schema_hint(
      self,
  ):
    global _STAGE_2_SHOULD_FAIL
    _STAGE_2_SHOULD_FAIL = True
    manifest = self._write(
        "work/rollback_rearm.yaml",
        f"""
name: rollback_rearm_wf
actions:
  - id: fail_act
    python_import: {__name__}.act_step_2_repairable
  - id: rb_act
    python_import: {__name__}.act_step_1
stages:
  - name: deploy
    run_if: "payload.skip_deploy != true"
    python_action: {{"action_id": "fail_act"}}
    rollback_action: {{"action_id": "rb_act"}}
  - name: gate
    run_after: [deploy]
    trigger_rule: NONE_FAILED
    operator_action:
      instructions: "'Approve release?'"
      json_schema: '{{"type":"object","properties":{{"ticket":{{"type":"string"}}}},"required":["ticket"]}}'
""",
    )
    cli = lib.LightflowRunnerCLI()
    with contextlib.redirect_stdout(io.StringIO()):
      with self.assertRaises(lib.LightflowRunFailedError):
        cli.start(lightflow=manifest, log_id="rb_run")
    pp = lib.PassportManager("rb_run").load_passport()
    assert pp is not None
    self.assertIn("deploy", pp.payload["outputs"])
    self.assertTrue(pp.payload.get("step_1_done"))

    with contextlib.redirect_stdout(io.StringIO()):
      with self.assertRaises(engine.OperatorActionSuspended):
        cli.resume(log_id="rb_run", payload={"skip_deploy": True})
    pp = lib.PassportManager("rb_run").load_passport()
    assert pp is not None
    self.assertNotIn("deploy", pp.payload.get("outputs", {}))
    self.assertNotIn("step_1_done", pp.payload)

    rej_buf = io.StringIO()
    with self.assertRaises(lib.LightflowRunFailedError):
      with contextlib.redirect_stdout(rej_buf):
        cli.resume(
            log_id="rb_run",
            stage="gate",
            resolution="REJECT",
            comment="wait",
        )
    self.assertIn('--payload=\'{"ticket": "<string>"}\'', rej_buf.getvalue())
    with self.assertRaises(lib.LightflowRunFailedError) as status_cm:
      with contextlib.redirect_stdout(io.StringIO()):
        cli.status(log_id="rb_run")
    self.assertIn(
        '--payload=\'{"ticket": "<string>"}\'', str(status_cm.exception)
    )

  def test_max_poll_wait_seconds_and_waiting_instructions_cli(self):
    manifest = self._write(
        "work/poll_wait.yaml",
        f"""
name: poll_wait_oss_wf
strict_expressions: true
actions:
  - id: wait_act
    python_import: {__name__}.act_step_1
stages:
  - name: wait_gate
    polling_policy:
      poll_tick_action: {{"action_id": "wait_act"}}
      condition: "payload.never_true == true"
      waiting_instructions: "'Check ticket ' + string(payload.ticket)"
      interval_seconds: 30
      timeout_seconds: 18000
""",
    )
    cli = lib.LightflowRunnerCLI()
    start_buf = io.StringIO()
    with (
        mock.patch.object(engine, "send_notification"),
        mock.patch.object(engine.time, "sleep") as mock_sleep,
        contextlib.redirect_stdout(start_buf),
    ):
      with self.assertRaises(lib.LightflowWaitingError):
        cli.start(
            lightflow=manifest,
            log_id="poll_wait_oss",
            payload={"ticket": "BUG-42", "never_true": False},
            max_poll_wait_seconds="0",
        )
    mock_sleep.assert_not_called()
    self.assertIn("Instructions: Check ticket BUG-42", start_buf.getvalue())

    status_buf = io.StringIO()
    with contextlib.redirect_stdout(status_buf):
      with self.assertRaises(lib.LightflowWaitingError):
        cli.status(log_id="poll_wait_oss")
    self.assertIn(
        "Waiting on polling stage 'wait_gate':", status_buf.getvalue()
    )
    self.assertIn("Instructions: Check ticket BUG-42", status_buf.getvalue())


class ParallelExecutionTest(_SandboxTestCase):
  """Covers OSS max_concurrency parallel execution, parity, and local imports."""

  state_subdir = "state"
  silence_notifications = True

  def _write_yaml_dag(
      self,
      rel_path: str,
      name: str,
      action_ids: tuple[str, ...],
      stages_yaml: str,
      *,
      max_concurrency: int = 2,
      strict: bool | None = None,
      secret_keys: tuple[str, ...] = (),
  ) -> str:
    if strict is None:
      strict = max_concurrency > 1
    actions = "\n".join(f"  {a}: m.{a}" for a in action_ids)
    secrets = (
        f"secret_keys: [{', '.join(secret_keys)}]\n" if secret_keys else ""
    )
    return self._write(
        rel_path,
        f"name: {name}\nmax_concurrency: {max_concurrency}\n"
        f"strict_expressions: {'true' if strict else 'false'}\n"
        f"{secrets}actions:\n{actions}\nstages:\n{stages_yaml}\n",
    )

  def _patch_actions(self, **funcs: Any) -> types.SimpleNamespace:
    mod = types.SimpleNamespace(**funcs)
    active = getattr(self, "_action_import_mock", None)
    if active is not None:
      active.return_value = mod
      return mod
    patcher = mock.patch.object(
        engine.LightflowEngine,
        "_import_action_module",
        autospec=True,
        return_value=mod,
    )
    self._action_import_mock = patcher.start()
    self.addCleanup(setattr, self, "_action_import_mock", None)
    self.addCleanup(patcher.stop)
    return mod

  def test_diamond_true_concurrency_and_sliding_ceiling(self):
    barrier = threading.Barrier(2, timeout=5.0)
    a2_started = threading.Event()
    seen: dict[str, Any] = {}

    def root(p):
      p["shared"] = "v0"
      return p, "root"

    def a1(p):
      barrier.wait()
      p["shared"], p["a1_val"] = "from_a1", 10
      return p, "a1"

    def a2(p):
      a2_started.set()
      return {"a2_val": p["outputs"]["branch_a1"]["a1_val"] + 5}, "a2"

    def b1(p):
      barrier.wait()
      if not a2_started.wait(timeout=5.0):
        raise RuntimeError("branch_a2 did not start before branch_b finished")
      p["b_val"] = 20
      return p, "b1"

    def join(p):
      seen.update(
          root_shared=p["outputs"]["root"]["shared"],
          a1_shared=p["outputs"]["branch_a1"]["shared"],
          a2=p["outputs"]["branch_a2"]["a2_val"],
          b=p["outputs"]["branch_b"]["b_val"],
      )
      return {"total": seen["a2"] + seen["b"]}, "join"

    self._patch_actions(root=root, a1=a1, a2=a2, b1=b1, join=join)
    manifest = self._write_yaml_dag(
        "work/diamond.yaml",
        "diamond_oss",
        ("root", "a1", "a2", "b1", "join"),
        """  - name: root
    python_action:
      action_id: root
  - name: branch_a1
    run_after: [root]
    python_action:
      action_id: a1
  - name: branch_a2
    run_after: [branch_a1]
    python_action:
      action_id: a2
  - name: branch_b
    run_after: [root]
    python_action:
      action_id: b1
  - name: join
    run_after: [branch_a2, branch_b]
    python_action:
      action_id: join""",
    )
    with contextlib.redirect_stdout(io.StringIO()):
      lib.LightflowRunnerCLI().start(
          lightflow=manifest,
          log_id="diamond_oss",
          payload='{"seed_k": "init"}',
      )

    self.assertEqual(
        seen,
        {"root_shared": "v0", "a1_shared": "from_a1", "a2": 15, "b": 20},
    )
    pp = lib.PassportManager("diamond_oss").load_passport()
    assert pp is not None
    self.assertEqual(set(pp.payload.keys()), {"operator", "outputs", "seed_k"})
    self.assertEqual(pp.payload["outputs"]["join"]["total"], 35)
    self.assertNotIn("seed_k", pp.payload["outputs"]["branch_b"])
    self.assertNotIn("operator", pp.payload["outputs"]["branch_b"])

  def test_dry_run_outputs_only_guardrails_banners_and_validation(self):
    def act_root(p, dry_run=False):
      del p, dry_run
      return {"status": "init", "tag": "from_root"}, "root"

    seen_dry_outputs: dict[str, list[str]] = {}

    def act_branch(p, name="", dry_run=False):
      del dry_run
      seen_dry_outputs[name] = sorted((p.get("outputs") or {}).keys())
      return {"status": f"from_{name}"}, f"sim {name}"

    self._patch_actions(
        act_root=act_root,
        act_branch=act_branch,
        act_noop=lambda p, dry_run=False: ({"ok": True}, "ok"),
    )
    cli = lib.LightflowRunnerCLI()
    m_clean = self._write_yaml_dag(
        "work/dry_clean_oss.yaml",
        "dry_clean_oss",
        ("act_root", "act_branch", "act_noop"),
        """  - name: root
    python_action:
      action_id: act_root
  - name: b1
    run_after: [root]
    python_action:
      action_id: act_branch
      static_kwargs:
        name: b1
  - name: b2
    run_after: [root]
    python_action:
      action_id: act_branch
      static_kwargs:
        name: b2
  - name: g1
    run_after: [root]
    operator_action:
      instructions: "'Approve ' + payload.outputs.root.status"
  - name: g2
    run_after: [root]
    operator_action:
      instructions: "'Approve2 ' + payload.outputs.root.status"
  - name: join
    run_after: [b1, b2, g1, g2]
    run_if: "payload.outputs.b1.status == 'from_b1' && payload.outputs.g1.approved == true && payload.outputs.g2.approved == true"
    python_action:
      action_id: act_noop""",
        max_concurrency=3,
    )
    buf_m, buf_2, buf_1 = io.StringIO(), io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(buf_m):
      cli.dry_run(lightflow=m_clean)
    out_m = buf_m.getvalue()
    self.assertIn("Concurrency: max_concurrency=3 (outputs-only mode:", out_m)
    self.assertIn("Output Namespace: payload.outputs.g1", out_m)
    self.assertNotIn("(and top-level payload)", out_m)
    self.assertNotIn("[WOULD FAIL]", out_m)
    self.assertEqual(seen_dry_outputs["b1"], ["root"])
    self.assertEqual(seen_dry_outputs["b2"], ["root"])

    with contextlib.redirect_stdout(buf_2):
      cli.dry_run(lightflow=m_clean, max_concurrency=2)
    self.assertIn(
        "Concurrency: max_concurrency=2 (overriding manifest"
        " max_concurrency=3) (outputs-only mode:",
        buf_2.getvalue(),
    )
    with contextlib.redirect_stdout(buf_1):
      cli.dry_run(lightflow=m_clean, max_concurrency="1")
    self.assertIn(
        "Concurrency: max_concurrency=1 (overriding manifest"
        " max_concurrency=3) (outputs-only mode:",
        buf_1.getvalue(),
    )
    with self.assertRaisesRegex(ValueError, "max_poll_wait_seconds"):
      cli.start(
          lightflow=m_clean, log_id="bad_poll_oss", max_poll_wait_seconds=""
      )

    bad_buf = io.StringIO()
    with contextlib.redirect_stdout(bad_buf):
      with self.assertRaisesRegex(ValueError, "max_concurrency"):
        lib.dry_run_lib.run_dry_run(lightflow=m_clean, max_concurrency=0)
    self.assertEqual(bad_buf.getvalue(), "")
    m_no_strict = self._write_yaml_dag(
        "work/dry_no_strict_oss.yaml",
        "dry_no_strict_oss",
        ("act_noop",),
        """  - name: a
    python_action:
      action_id: act_noop""",
        max_concurrency=2,
        strict=False,
    )
    with self.assertRaisesRegex(engine.EngineError, "strict_expressions"):
      lib.dry_run_lib.run_dry_run(lightflow=m_no_strict)

    m_flat = self._write_yaml_dag(
        "work/dry_flat_oss.yaml",
        "dry_flat_oss",
        ("act_root", "act_noop"),
        """  - name: root
    python_action:
      action_id: act_root
  - name: bad_run_if
    run_after: [root]
    run_if: "payload.status == 'init'"
    python_action:
      action_id: act_noop
  - name: bad_gate
    run_after: [root]
    operator_action:
      instructions: "'Gate ' + payload.status"
  - name: bad_poll
    run_after: [root]
    polling_policy:
      poll_tick_action:
        action_id: act_noop
      condition: "true"
      waiting_instructions: "'Poll ' + payload.status"
      interval_seconds: 5
      timeout_seconds: 60""",
    )
    flat_dry = io.StringIO()
    with contextlib.redirect_stdout(flat_dry):
      with self.assertRaises(lib.LightflowRunFailedError):
        cli.dry_run(lightflow=m_flat)
    out_flat = flat_dry.getvalue()
    self.assertIn("3 would fail", out_flat)
    self.assertNotIn("[DEFERRED TO RUNTIME", out_flat)
    self.assertIn("0 deferred to runtime", out_flat)
    self.assertIn("found in payload.outputs.root.status", out_flat)

    m_rt_flat = self._write_yaml_dag(
        "work/rt_flat_oss.yaml",
        "rt_flat_oss",
        ("act_root", "act_noop"),
        """  - name: root
    python_action:
      action_id: act_root
  - name: bad_run_if
    run_after: [root]
    run_if: "payload.status == 'init'"
    python_action:
      action_id: act_noop""",
    )
    rt_buf = io.StringIO()
    with contextlib.redirect_stdout(rt_buf):
      with self.assertRaises(lib.LightflowRunFailedError):
        cli.start(lightflow=m_rt_flat, log_id="rt_flat_oss")
    self.assertIn("found in payload.outputs.root.status", rt_buf.getvalue())
    self.assertNotIn('--payload=\'{"status":', rt_buf.getvalue())

  def test_concurrent_gates_approve_reject_reopen_rollback_and_status_verbose(
      self,
  ):
    self._patch_actions(
        act_noop=lambda p: ({"ok": True}, "ok"),
        gate_rb=lambda p: (
            {"env": "ROLLED_BACK", "rb_only": True},
            "gate rolled back",
        ),
    )
    cli = lib.LightflowRunnerCLI()
    m_rej = self._write_yaml_dag(
        "work/gate_rej_rb_oss.yaml",
        "gate_rej_rb_oss",
        ("act_noop", "gate_rb"),
        """  - name: g1
    operator_action:
      instructions: "'Approve g1'"
  - name: after_g1
    run_after: [g1]
    run_if: "payload.flag == 'ok'"
    python_action:
      action_id: act_noop
  - name: g2
    operator_action:
      instructions: "'Approve g2'"
    rollback_action:
      action_id: gate_rb
  - name: join
    run_after: [g1, g2]
    run_if: "payload.outputs.g1.approved == true && payload.outputs.g2.approved == true"
    python_action:
      action_id: act_noop""",
    )
    with contextlib.redirect_stdout(io.StringIO()):
      with self.assertRaises(engine.OperatorActionSuspended):
        cli.start(
            lightflow=m_rej, log_id="gate_rej_rb_oss", payload='{"flag": "ok"}'
        )
      with self.assertRaises(engine.OperatorActionSuspended):
        cli.resume(
            log_id="gate_rej_rb_oss",
            stage="g1",
            resolution="APPROVE",
            payload='{"env": "prod"}',
            comment="looks good",
        )
      reject_events: list[str] = []
      orig_save_rej = lib.PassportManager.save_passport

      def spy_save_rej(pm_self, passport):
        orig_save_rej(pm_self, passport)
        if any(
            s.stage_name == "g2" and s.reason == schema.StampReason.REJECTED
            for s in passport.stamps
        ):
          reject_events.append("SAVE_REJECTED")

      def spy_notify_rej(title, message):
        del message
        if title in ("Stage Rejected: g2", "Rollback Completed: g2"):
          reject_events.append(title)

      with (
          mock.patch.object(lib.PassportManager, "save_passport", spy_save_rej),
          mock.patch.object(
              engine, "send_notification", side_effect=spy_notify_rej
          ),
      ):
        with self.assertRaises(lib.LightflowRunFailedError):
          cli.resume(
              log_id="gate_rej_rb_oss",
              stage="g2",
              resolution="REJECT",
              payload='{"env": "REJECT_ENV"}',
              comment="nope",
          )
      self.assertEqual(
          reject_events[:3],
          ["SAVE_REJECTED", "Stage Rejected: g2", "Rollback Completed: g2"],
      )
    pp_rej = lib.PassportManager("gate_rej_rb_oss").load_passport()
    assert pp_rej is not None
    eff_rej = {
        s.stage_name: lib.effective_status_name(s) for s in pp_rej.stamps
    }
    self.assertEqual(eff_rej["g1"], "COMPLETED")
    self.assertEqual(eff_rej["after_g1"], "COMPLETED")
    self.assertEqual(eff_rej["g2"], "REJECTED")
    self.assertEqual(eff_rej["join"], "BLOCKED")
    self.assertEqual(
        set(pp_rej.payload.keys()), {"flag", "operator", "outputs"}
    )
    self.assertEqual(pp_rej.payload["outputs"]["g1"]["env"], "prod")
    self.assertEqual(pp_rej.payload["outputs"]["g1"]["comment"], "looks good")
    self.assertNotIn("approval_note", pp_rej.payload["outputs"]["g1"])
    self.assertEqual(pp_rej.payload["outputs"]["g2"]["env"], "ROLLED_BACK")
    self.assertEqual(pp_rej.payload["outputs"]["g2"]["comment"], "nope")
    self.assertIs(pp_rej.payload["outputs"]["g2"]["rb_only"], True)

    with contextlib.redirect_stdout(io.StringIO()):
      with self.assertRaises(engine.OperatorActionSuspended):
        cli.resume(log_id="gate_rej_rb_oss", stage="g2")
    pp_ro = lib.PassportManager("gate_rej_rb_oss").load_passport()
    assert pp_ro is not None
    self.assertNotIn("g2", pp_ro.payload.get("outputs", {}))
    with contextlib.redirect_stdout(io.StringIO()):
      cli.resume(
          log_id="gate_rej_rb_oss",
          stage="g2",
          resolution="APPROVE",
          payload='{"env": "prod_g2"}',
          comment="fixed",
      )
    st_buf = io.StringIO()
    with contextlib.redirect_stdout(st_buf):
      cli.status(log_id="gate_rej_rb_oss", verbose=True)
    self.assertIn("COMPLETED", st_buf.getvalue())
    self.assertNotIn("TOP-LEVEL KEY PROVENANCE", st_buf.getvalue())

  def test_sequential_manifest_preserves_flat_payload_and_provenance(self):
    fail_b = {"on": True}

    def act_a(p):
      del p
      return {"env": "staging", "shared": "from_a"}, "a"

    def act_b(p):
      if fail_b["on"]:
        raise RuntimeError("b_boom_oss")
      return {"seen_env": p.get("env"), "shared": "from_b"}, "b"

    self._patch_actions(
        act_a=act_a,
        act_b=act_b,
        act_rb=lambda p: ({"rb_temp": True}, "rb"),
    )
    m_seq = self._write_yaml_dag(
        "work/seq_compat_oss.yaml",
        "seq_compat_oss",
        ("act_a", "act_b", "act_rb"),
        """  - name: stage_a
    python_action:
      action_id: act_a
  - name: stage_b
    run_after: [stage_a]
    python_action:
      action_id: act_b
    rollback_action:
      action_id: act_rb""",
        max_concurrency=1,
    )
    cli = lib.LightflowRunnerCLI()
    dry_buf = io.StringIO()
    with contextlib.redirect_stdout(dry_buf):
      cli.dry_run(lightflow=m_seq, max_concurrency="1")
    self.assertNotIn("Concurrency:", dry_buf.getvalue())
    with self.assertRaisesRegex(engine.EngineError, "max_concurrency=1"):
      cli.dry_run(lightflow=m_seq, max_concurrency=2)

    with contextlib.redirect_stdout(io.StringIO()):
      with self.assertRaises(lib.LightflowRunFailedError):
        cli.start(
            lightflow=m_seq, log_id="seq_compat_oss", payload='{"env": "prod"}'
        )
    pp1 = lib.PassportManager("seq_compat_oss").load_passport()
    assert pp1 is not None
    self.assertTrue(pp1.payload.get("rb_temp"))

    fail_b["on"] = False
    with contextlib.redirect_stdout(io.StringIO()):
      cli.resume(log_id="seq_compat_oss")
    pp2 = lib.PassportManager("seq_compat_oss").load_passport()
    assert pp2 is not None
    self.assertEqual(pp2.payload["env"], "staging")
    self.assertEqual(pp2.payload["seen_env"], "staging")
    self.assertEqual(pp2.payload["shared"], "from_b")
    self.assertNotIn("rb_temp", pp2.payload)
    st_buf = io.StringIO()
    with contextlib.redirect_stdout(st_buf):
      cli.status(log_id="seq_compat_oss", verbose=True)
    self.assertIn("TOP-LEVEL KEY PROVENANCE", st_buf.getvalue())
    self.assertIn("shared ← stage_b  (also set by: stage_a)", st_buf.getvalue())

  def test_mixed_failure_parked_gate_and_resume(self):
    counts = {"fast": 0, "bad": 0, "rb": 0}
    flags = {"fail_bad": True, "poll_ready": False}

    def fast_act(p):
      del p
      counts["fast"] += 1
      return {"fast_done": True}, "fast"

    def bad_act(p):
      del p
      counts["bad"] += 1
      if flags["fail_bad"]:
        raise RuntimeError("boom_oss")
      return {"bad_fixed": True}, "fixed"

    def rb_act(p):
      del p
      counts["rb"] += 1
      return {"rolled_back": True}, "rb"

    self._patch_actions(
        fast_act=fast_act,
        bad_act=bad_act,
        rb_act=rb_act,
        poll_act=lambda p: ({"ready": flags["poll_ready"]}, "tick"),
        after_act=lambda p: ({"after": True}, "after"),
    )
    manifest = self._write_yaml_dag(
        "work/par_parked.yaml",
        "par_parked_oss",
        ("fast_act", "bad_act", "rb_act", "poll_act", "after_act"),
        """  - name: gate
    operator_action:
      instructions: "'Approve'"
  - name: after_gate
    run_after: [gate]
    python_action:
      action_id: after_act
  - name: wait_poll
    polling_policy:
      poll_tick_action:
        action_id: poll_act
      condition: "payload.outputs.wait_poll.ready == true"
      interval_seconds: 10
      timeout_seconds: 600
  - name: after_poll
    run_after: [wait_poll]
    python_action:
      action_id: after_act
  - name: fast_ok
    python_action:
      action_id: fast_act
  - name: bad_branch
    python_action:
      action_id: bad_act
    rollback_action:
      action_id: rb_act
  - name: all_done_join
    run_after: [gate, fast_ok, bad_branch]
    trigger_rule: ALL_DONE
    python_action:
      action_id: after_act""",
        max_concurrency=3,
    )
    cli = lib.LightflowRunnerCLI()
    with contextlib.redirect_stdout(io.StringIO()):
      with self.assertRaises(lib.LightflowRunFailedError):
        cli.start(
            lightflow=manifest,
            log_id="par_parked_oss",
            max_poll_wait_seconds=0,
        )
    self.assertEqual(counts["rb"], 1)
    pp = lib.PassportManager("par_parked_oss").load_passport()
    assert pp is not None
    eff = {s.stage_name: lib.effective_status_name(s) for s in pp.stamps}
    self.assertEqual(eff["fast_ok"], "COMPLETED")
    self.assertEqual(eff["bad_branch"], "FAILED")
    self.assertEqual(eff["gate"], "PAUSED")
    self.assertEqual(eff["wait_poll"], "WAITING")
    self.assertTrue(pp.payload["outputs"]["bad_branch"]["rolled_back"])
    for dep in ("after_gate", "after_poll", "all_done_join"):
      self.assertNotIn(dep, eff)

    flags["fail_bad"] = False
    flags["poll_ready"] = True
    with contextlib.redirect_stdout(io.StringIO()):
      with self.assertRaises(engine.OperatorActionSuspended):
        cli.resume(log_id="par_parked_oss", max_concurrency=3)
    self.assertEqual(counts["fast"], 1)
    self.assertEqual(counts["bad"], 2)

    with contextlib.redirect_stdout(io.StringIO()):
      cli.resume(
          log_id="par_parked_oss",
          stage="gate",
          resolution="APPROVE",
          max_concurrency=3,
      )
    self.assertEqual(counts["fast"], 1)
    pp2 = lib.PassportManager("par_parked_oss").load_passport()
    assert pp2 is not None
    latest2 = {s.stage_name: s.status for s in pp2.stamps}
    for name in (
        "gate",
        "after_gate",
        "wait_poll",
        "after_poll",
        "fast_ok",
        "bad_branch",
        "all_done_join",
    ):
      self.assertEqual(latest2[name], schema.StampStatus.COMPLETED)

  def test_multi_tick_polling_tracked_payload(self):
    tick1_saved = threading.Event()
    sib_saved = threading.Event()
    ticks = {"n": 0, "fail_tick2": False}

    def root_act(p):
      p["shared"] = "v0"
      return p, "root"

    def poll_act(p):
      ticks["n"] += 1
      if ticks["n"] == 2:
        if not sib_saved.wait(timeout=5.0):
          raise RuntimeError("sibling did not commit between ticks")
        if ticks["fail_tick2"]:
          raise RuntimeError("tick2_boom")
      p["step"] = ticks["n"]
      p["k"] = "from_poll_tick1" if ticks["n"] == 1 else "tick2"
      p["ready"] = False
      return p, f"step {ticks['n']}"

    def sib_act(p):
      if not tick1_saved.wait(timeout=5.0):
        raise RuntimeError("tick1 never saved")
      p["shared"] = "from_sib"
      p["k"] = "from_sib"
      return p, "sib"

    self._patch_actions(root_act=root_act, poll_act=poll_act, sib_act=sib_act)
    orig_save = lib.PassportManager.save_passport

    def spy_save(pm_self, passport):
      orig_save(pm_self, passport)
      for st in passport.stamps:
        if st.stage_name == "multi_poll" and st.message == "step 1":
          tick1_saved.set()
        if (
            st.stage_name == "sibling"
            and st.status == schema.StampStatus.COMPLETED
        ):
          sib_saved.set()

    manifest = self._write_yaml_dag(
        "work/multi_poll_oss.yaml",
        "multi_poll_oss",
        ("root_act", "poll_act", "sib_act"),
        """  - name: root
    python_action:
      action_id: root_act
  - name: sibling
    run_after: [root]
    python_action:
      action_id: sib_act
  - name: multi_poll
    run_after: [root]
    polling_policy:
      poll_tick_action:
        action_id: poll_act
      condition: "payload.outputs.multi_poll.ready == true"
      waiting_instructions: "'Step ' + string(payload.outputs.multi_poll.step)"
      interval_seconds: 1
      max_attempts: 2
      timeout_seconds: 60""",
    )
    cli = lib.LightflowRunnerCLI()
    with (
        mock.patch.object(lib.PassportManager, "save_passport", spy_save),
        mock.patch.object(engine, "_sleep_or_cancel", lambda *_: None),
    ):
      with contextlib.redirect_stdout(io.StringIO()):
        with self.assertRaises(lib.LightflowWaitingError):
          cli.start(
              lightflow=manifest,
              log_id="mp_oss",
              payload='{"seed_k": "init"}',
          )
      pp = lib.PassportManager("mp_oss").load_passport()
      assert pp is not None
      self.assertNotIn("shared", pp.payload)
      self.assertEqual(pp.payload["outputs"]["sibling"]["shared"], "from_sib")
      self.assertNotIn("seed_k", pp.payload["outputs"]["multi_poll"])
      self.assertNotIn("operator", pp.payload["outputs"]["multi_poll"])
      latest = {s.stage_name: s for s in pp.stamps}
      self.assertEqual(latest["multi_poll"].instructions, "Step 2")

      ticks["n"] = 0
      ticks["fail_tick2"] = True
      tick1_saved.clear()
      sib_saved.clear()
      with contextlib.redirect_stdout(io.StringIO()):
        with self.assertRaises(lib.LightflowRunFailedError):
          cli.start(lightflow=manifest, log_id="mp_restore_oss")
      pp2 = lib.PassportManager("mp_restore_oss").load_passport()
      assert pp2 is not None
      self.assertNotIn("k", pp2.payload)
      self.assertEqual(pp2.payload["outputs"]["sibling"]["k"], "from_sib")
      self.assertEqual(
          pp2.payload["outputs"]["multi_poll"]["k"], "from_poll_tick1"
      )

  def test_unmocked_local_imports_and_stale_reload(self):
    # Exercises real manifest-local package .py imports concurrently with an
    # import-time Barrier (proving importlib runs outside _IMPORT_LOCK) and
    # stale-on-disk reload of one submodule while another imports concurrently.
    orig_sys_path = list(sys.path)
    orig_hashes = dict(engine.executor_lib._LOADED_MODULE_HASHES)

    def _cleanup_imports() -> None:
      with engine.executor_lib._IMPORT_LOCK:
        sys.path[:] = orig_sys_path
        for mod_name in list(sys.modules):
          if mod_name == "par_local_pkg" or mod_name.startswith(
              "par_local_pkg."
          ):
            sys.modules.pop(mod_name, None)
        engine.executor_lib._LOADED_MODULE_HASHES.clear()
        engine.executor_lib._LOADED_MODULE_HASHES.update(orig_hashes)
        importlib.invalidate_caches()

    self.addCleanup(_cleanup_imports)
    self._write(
        "work/par_local_pkg/__init__.py",
        "import threading\nIMPORT_BARRIER = threading.Barrier(2,"
        " timeout=5.0)\n",
    )
    self._write(
        "work/par_local_pkg/act_a.py",
        "from par_local_pkg import IMPORT_BARRIER\n"
        "IMPORT_BARRIER.wait()\n"
        "def run_a(p):\n"
        "  return {'a_val': 11}, 'a'\n",
    )
    self._write(
        "work/par_local_pkg/act_b.py",
        "from par_local_pkg import IMPORT_BARRIER\n"
        "IMPORT_BARRIER.wait()\n"
        "def run_b(p):\n"
        "  return {'b_val': 22}, 'b'\n",
    )
    local_manifest = self._write(
        "work/par_local_pkg/lightflow.yaml",
        """name: par_local_imports
max_concurrency: 2
strict_expressions: true
actions:
  - id: a
    python_import: par_local_pkg.act_a.run_a
  - id: b
    python_import: par_local_pkg.act_b.run_b
stages:
  - name: s_a
    python_action:
      action_id: a
  - name: s_b
    python_action:
      action_id: b
""",
    )
    cli = lib.LightflowRunnerCLI()
    with contextlib.redirect_stdout(io.StringIO()):
      cli.start(lightflow=local_manifest, log_id="par_local_run")
    pp = lib.PassportManager("par_local_run").load_passport()
    assert pp is not None
    self.assertEqual(pp.payload["outputs"]["s_a"]["a_val"], 11)
    self.assertEqual(pp.payload["outputs"]["s_b"]["b_val"], 22)
    wf_dir = os.path.dirname(os.path.abspath(local_manifest))
    pkg_root = os.path.dirname(wf_dir)
    self.assertEqual(sys.path.count(wf_dir), 1)
    self.assertEqual(sys.path.count(pkg_root), 1)

    # Edit act_a.py on disk -> coordinator pre-eviction prevents cross-submodule
    # eviction races and both workers reload cleanly.
    self._write(
        "work/par_local_pkg/act_a.py",
        "from par_local_pkg import IMPORT_BARRIER\n"
        "IMPORT_BARRIER.wait()\n"
        "def run_a(p):\n"
        "  return {'a_val': 99}, 'a_v2'\n",
    )
    with contextlib.redirect_stdout(io.StringIO()):
      cli.start(lightflow=local_manifest, log_id="par_local_reload")
    pp_rel = lib.PassportManager("par_local_reload").load_passport()
    assert pp_rel is not None
    self.assertEqual(pp_rel.payload["outputs"]["s_a"]["a_val"], 99)
    self.assertEqual(pp_rel.payload["outputs"]["s_b"]["b_val"], 22)

    # Cross-directory shadowing: a same-named package pre-loaded from another
    # root is evicted by _prepare_parallel_imports so the manifest's local
    # package wins.
    other_root = os.path.join(self.temp_dir, "other_shadow")
    self._write("other_shadow/par_local_pkg/__init__.py", "")
    self._write(
        "other_shadow/par_local_pkg/act_a.py",
        "def run_a(p):\n  return {'a_val': -1}, 'shadow'\n",
    )
    with engine.executor_lib._IMPORT_LOCK:
      for mod_name in list(sys.modules):
        if mod_name == "par_local_pkg" or mod_name.startswith("par_local_pkg."):
          sys.modules.pop(mod_name, None)
      sys.path[:] = [other_root] + [p for p in orig_sys_path if p != other_root]
      importlib.invalidate_caches()
    shadow_mod = importlib.import_module("par_local_pkg.act_a")
    self.assertEqual(shadow_mod.run_a({})[0]["a_val"], -1)
    with contextlib.redirect_stdout(io.StringIO()):
      cli.start(lightflow=local_manifest, log_id="par_local_shadow_evict")
    pp_sh = lib.PassportManager("par_local_shadow_evict").load_passport()
    assert pp_sh is not None
    self.assertEqual(pp_sh.payload["outputs"]["s_a"]["a_val"], 99)
    self.assertEqual(pp_sh.payload["outputs"]["s_b"]["b_val"], 22)

    # When allowed_import_prefixes is set, _prepare_parallel_imports skips
    # sys.path mutation and local eviction.
    before_path = list(sys.path)
    restricted_wf = schema.Lightflow.from_dict({
        "name": "restricted_imports",
        "max_concurrency": 2,
        "actions": [{"id": "a", "python_import": "par_local_pkg.act_a.run_a"}],
        "stages": [{"name": "s", "python_action": {"action_id": "a"}}],
    })
    restricted_eng = engine.LightflowEngine(
        restricted_wf,
        lightflow_path=os.path.join(other_root, "lightflow.yaml"),
        allowed_import_prefixes=("allowed.",),
    )
    restricted_eng._prepare_parallel_imports()
    self.assertEqual(sys.path, before_path)
    self.assertIn("par_local_pkg.act_a", sys.modules)

  def test_unmocked_pep420_namespace_package_concurrent_imports(self):
    # Regression test for PEP 420 namespace packages (no __init__.py ->
    # __file__ is None): end-to-end cold-start sys.path preparation via
    # cli.start, deterministic non-eviction on sequential & split namespace
    # packages (search_paths[0] within root), and eviction of a foreign
    # namespace package pre-loaded from a different root.
    orig_sys_path = list(sys.path)
    orig_hashes = dict(engine.executor_lib._LOADED_MODULE_HASHES)

    def _cleanup_ns() -> None:
      with engine.executor_lib._IMPORT_LOCK:
        sys.path[:] = orig_sys_path
        for mod_name in list(sys.modules):
          if mod_name in ("par_ns_pkg", "par_ns_sync") or mod_name.startswith(
              "par_ns_pkg."
          ):
            sys.modules.pop(mod_name, None)
        engine.executor_lib._LOADED_MODULE_HASHES.clear()
        engine.executor_lib._LOADED_MODULE_HASHES.update(orig_hashes)
        importlib.invalidate_caches()

    self.addCleanup(_cleanup_ns)
    self._write(
        "work/par_ns_sync.py",
        "import threading\nNS_BARRIER = threading.Barrier(2, timeout=5.0)\n",
    )
    # Intentionally NO work/par_ns_pkg/__init__.py -> PEP 420 namespace pkg.
    self._write(
        "work/par_ns_pkg/mod_a.py",
        "from par_ns_sync import NS_BARRIER\n"
        "NS_BARRIER.wait()\n"
        "def run_a(p):\n"
        "  return {'ns_a': 1}, 'ns_a'\n",
    )
    self._write(
        "work/par_ns_pkg/mod_b.py",
        "from par_ns_sync import NS_BARRIER\n"
        "NS_BARRIER.wait()\n"
        "def run_b(p):\n"
        "  return {'ns_b': 2}, 'ns_b'\n",
    )
    self._write(
        "work/par_ns_pkg/mod_solo.py",
        "def run_solo(p):\n  return {'solo': 1}, 'solo'\n",
    )
    self._write(
        "work/par_ns_pkg/mod_second.py",
        "def run_second(p):\n  return {'second': 2}, 'second'\n",
    )
    self._write(
        "other_ns_root/par_ns_pkg/mod_a.py",
        "def run_a(p):\n  return {'ns_a': -1}, 'shadow_ns_a'\n",
    )
    ns_manifest = self._write(
        "work/lightflow.yaml",
        """name: par_ns_imports
max_concurrency: 2
strict_expressions: true
actions:
  - id: a
    python_import: par_ns_pkg.mod_a.run_a
  - id: b
    python_import: par_ns_pkg.mod_b.run_b
stages:
  - name: s_a
    python_action:
      action_id: a
  - name: s_b
    python_action:
      action_id: b
""",
    )
    wf_dir = os.path.dirname(os.path.abspath(ns_manifest))
    other_root = os.path.join(self.temp_dir, "other_ns_root")
    self.assertNotIn(wf_dir, sys.path)

    # 1. Cold-start end-to-end through cli.start (without manual pre-setup).
    cli = lib.LightflowRunnerCLI()
    with contextlib.redirect_stdout(io.StringIO()):
      cli.start(lightflow=ns_manifest, log_id="par_ns_run")
    self.assertIn(wf_dir, sys.path)
    pp = lib.PassportManager("par_ns_run").load_passport()
    assert pp is not None
    self.assertEqual(pp.payload["outputs"]["s_a"]["ns_a"], 1)
    self.assertEqual(pp.payload["outputs"]["s_b"]["ns_b"], 2)
    self.assertIsNone(getattr(sys.modules["par_ns_pkg"], "__file__", None))

    # 2. Deterministic hit of executor.py PEP 420 check (including a real split
    # namespace package with an extra same-named directory later on sys.path):
    # importing mod_second must NOT evict the active `par_ns_pkg` module object.
    with engine.executor_lib._IMPORT_LOCK:
      for mod_name in list(sys.modules):
        if mod_name == "par_ns_pkg" or mod_name.startswith("par_ns_pkg."):
          sys.modules.pop(mod_name, None)
      sys.path[:] = [wf_dir, other_root] + [
          p for p in orig_sys_path if p not in (wf_dir, other_root)
      ]
      importlib.invalidate_caches()
    eng = engine.LightflowEngine(
        engine.load_lightflow(ns_manifest), lightflow_path=ns_manifest
    )
    eng._import_action_module("par_ns_pkg.mod_solo")
    ns_obj = sys.modules["par_ns_pkg"]
    self.assertIsNone(getattr(ns_obj, "__file__", None))
    self.assertGreaterEqual(len(list(ns_obj.__path__)), 2)
    eng._import_action_module("par_ns_pkg.mod_second")
    self.assertIs(sys.modules["par_ns_pkg"], ns_obj)

    # 3. Negative cases:
    # (a) A namespace package whose static `__path__[0]` points outside the
    # manifest root hits the `in_same_root = False` PEP 420 branch and IS
    # evicted before importing `par_ns_pkg.mod_solo`.
    with engine.executor_lib._IMPORT_LOCK:
      for mod_name in list(sys.modules):
        if mod_name == "par_ns_pkg" or mod_name.startswith("par_ns_pkg."):
          sys.modules.pop(mod_name, None)
      static_foreign_ns = types.ModuleType("par_ns_pkg")
      static_foreign_ns.__file__ = None
      static_foreign_ns.__path__ = [os.path.join(other_root, "par_ns_pkg")]
      sys.modules["par_ns_pkg"] = static_foreign_ns
    eng._import_action_module("par_ns_pkg.mod_solo")
    self.assertIsNot(sys.modules["par_ns_pkg"], static_foreign_ns)

    # (b) Foreign submodule pre-loaded from `other_ns_root/par_ns_pkg/mod_a.py`
    # is evicted by `_prepare_parallel_imports` so manifest `mod_a.py` wins.
    with engine.executor_lib._IMPORT_LOCK:
      for mod_name in list(sys.modules):
        if mod_name == "par_ns_pkg" or mod_name.startswith("par_ns_pkg."):
          sys.modules.pop(mod_name, None)
      sys.path[:] = [other_root] + [
          p for p in orig_sys_path if p not in (wf_dir, other_root)
      ]
      importlib.invalidate_caches()
    foreign_mod_a = importlib.import_module("par_ns_pkg.mod_a")
    foreign_ns = sys.modules["par_ns_pkg"]
    self.assertIsNone(getattr(foreign_ns, "__file__", None))
    self.assertEqual(foreign_mod_a.run_a({})[0]["ns_a"], -1)
    with contextlib.redirect_stdout(io.StringIO()):
      cli.start(lightflow=ns_manifest, log_id="par_ns_evict")
    self.assertIsNot(sys.modules["par_ns_pkg"], foreign_ns)
    self.assertIsNot(sys.modules["par_ns_pkg.mod_a"], foreign_mod_a)
    pp_ev = lib.PassportManager("par_ns_evict").load_passport()
    assert pp_ev is not None
    self.assertEqual(pp_ev.payload["outputs"]["s_a"]["ns_a"], 1)
    self.assertEqual(pp_ev.payload["outputs"]["s_b"]["ns_b"], 2)

  def test_cli_max_concurrency_validation_cap_and_sequential_override(self):
    lock = threading.Lock()
    state = {"now": 0, "peak": 0}
    wave = threading.Barrier(2, timeout=5.0)
    use_barrier = {"on": True}
    seen_main: list[bool] = []

    def cap_work(p, name=""):
      del p
      if not use_barrier["on"]:
        seen_main.append(threading.current_thread() is threading.main_thread())
      with lock:
        state["now"] += 1
        state["peak"] = max(state["peak"], state["now"])
      try:
        if use_barrier["on"]:
          wave.wait()
      finally:
        with lock:
          state["now"] -= 1
      return {f"ok_{name}": True}, name

    self._patch_actions(cap_work=cap_work)
    m_cap = self._write_yaml_dag(
        "work/cap_oss.yaml",
        "cap_oss",
        ("cap_work",),
        "".join(
            f"  - name: s{i}\n"
            "    python_action:\n"
            "      action_id: cap_work\n"
            "      static_kwargs:\n"
            f"        name: s{i}\n"
            for i in range(1, 5)
        ),
        max_concurrency=4,
    )
    cli = lib.LightflowRunnerCLI()
    bad_vals: tuple[Any, ...] = (
        "0",
        -1,
        65,
        True,
        False,
        2.5,
        "abc",
        "",
        "   ",
    )
    for bad in bad_vals:
      with self.assertRaisesRegex(ValueError, "max_concurrency"):
        cli.start(lightflow=m_cap, log_id="bad_oss", max_concurrency=bad)
      with self.assertRaisesRegex(ValueError, "max_concurrency"):
        cli.resume(log_id="bad_oss", max_concurrency=bad)
      with self.assertRaisesRegex(ValueError, "max_concurrency"):
        cli.dry_run(lightflow=m_cap, max_concurrency=bad)
    for too_high in (5, "64"):
      with self.assertRaisesRegex(
          engine.EngineError, "manifest ceiling max_concurrency=4"
      ):
        cli.dry_run(lightflow=m_cap, max_concurrency=too_high)
    m_cap64 = self._write_yaml_dag(
        "work/cap64_oss.yaml",
        "cap64_oss",
        ("cap_work",),
        """  - name: s1
    python_action:
      action_id: cap_work""",
        max_concurrency=64,
    )
    for upper in (64, "64"):
      upper_buf = io.StringIO()
      with contextlib.redirect_stdout(upper_buf):
        cli.dry_run(lightflow=m_cap64, max_concurrency=upper)
      self.assertIn("Concurrency: max_concurrency=64", upper_buf.getvalue())

    with (
        mock.patch.object(
            engine,
            "_ParallelRun",
            wraps=engine._ParallelRun,
        ) as spy_par_run,
        contextlib.redirect_stdout(io.StringIO()),
    ):
      cli.start(lightflow=m_cap, log_id="cap_oss_run", max_concurrency=2)
    self.assertEqual(state["peak"], 2)
    spy_par_run.assert_called_once()
    self.assertEqual(spy_par_run.call_args.kwargs["max_concurrency"], 2)

    # Verify runner._dispatch_argv parses both --max_concurrency= and
    # --max-concurrency <N>, and rejects bare --max-concurrency without a value.
    wrapper = runner_mod.CliWrapper(cli)
    for argv in (
        ["dry_run", f"--lightflow={m_cap}", "--max_concurrency=2"],
        ["dry_run", f"--lightflow={m_cap}", "--max-concurrency", "2"],
    ):
      argv_buf = io.StringIO()
      with contextlib.redirect_stdout(argv_buf):
        runner_mod._dispatch_argv(wrapper, argv)
      self.assertIn("Concurrency: max_concurrency=2", argv_buf.getvalue())
    with self.assertRaisesRegex(ValueError, "max_concurrency"):
      runner_mod._dispatch_argv(
          wrapper, ["dry_run", f"--lightflow={m_cap}", "--max-concurrency"]
      )

    use_barrier["on"] = False
    with (
        mock.patch.object(
            engine, "_ParallelRun", autospec=True
        ) as mock_par_run,
        contextlib.redirect_stdout(io.StringIO()),
    ):
      cli.start(lightflow=m_cap, log_id="cap_oss_seq", max_concurrency=1)
      mock_par_run.assert_not_called()
    self.assertEqual(seen_main, [True, True, True, True])

  def test_parallel_pool_full_gate_runs_inline(self):
    pool_full = threading.Barrier(2, timeout=5.0)
    gate_paused = threading.Event()
    release_workers = threading.Event()

    def sat_worker(p):
      del p
      pool_full.wait()
      if not release_workers.wait(timeout=5.0):
        raise RuntimeError("release_workers never set")
      return {"sat": True}, "sat"

    self._patch_actions(sat_worker=sat_worker)
    m_pool_gate = self._write_yaml_dag(
        "work/pool_gate_oss.yaml",
        "pool_gate_oss",
        ("sat_worker",),
        """  - name: w1
    python_action:
      action_id: sat_worker
  - name: w2
    python_action:
      action_id: sat_worker
  - name: sat_gate
    operator_action:
      instructions: "'Inline while pool full'\"""",
        max_concurrency=2,
    )
    orig_save = lib.PassportManager.save_passport

    def spy_save(pm_self, passport):
      orig_save(pm_self, passport)
      for st in passport.stamps:
        if (
            st.stage_name == "sat_gate"
            and st.status == schema.StampStatus.PAUSED
        ):
          gate_paused.set()
          release_workers.set()

    cli = lib.LightflowRunnerCLI()
    with (
        mock.patch.object(lib.PassportManager, "save_passport", spy_save),
        contextlib.redirect_stdout(io.StringIO()),
    ):
      try:
        with self.assertRaises(engine.OperatorActionSuspended):
          cli.start(lightflow=m_pool_gate, log_id="pool_gate_oss")
      finally:
        release_workers.set()
    self.assertTrue(gate_paused.is_set())
    pp = lib.PassportManager("pool_gate_oss").load_passport()
    assert pp is not None
    eff = {s.stage_name: lib.effective_status_name(s) for s in pp.stamps}
    self.assertEqual(eff["w1"], "COMPLETED")
    self.assertEqual(eff["w2"], "COMPLETED")
    self.assertEqual(eff["sat_gate"], "PAUSED")

  def test_parallel_timeout_engine_error_and_all_done_cleanup(self):
    release_hang = threading.Event()
    hang_exited = threading.Event()

    def bad_engine_err(p):
      del p
      raise engine.EngineError("engine_boom_oss")

    def hang_action(p):
      del p
      try:
        release_hang.wait(timeout=30.0)
        return {"never": True}, "late"
      finally:
        hang_exited.set()

    self._patch_actions(
        bad_engine_err=bad_engine_err,
        hang_action=hang_action,
        cleanup_ok=lambda p: ({"cleaned_oss": True}, "cleaned"),
    )
    m_errs = self._write_yaml_dag(
        "work/par_errs_oss.yaml",
        "par_errs_oss",
        ("bad_engine_err", "hang_action", "cleanup_ok"),
        """  - name: eng_bad
    python_action:
      action_id: bad_engine_err
  - name: timed_out
    timeout_seconds: 1
    python_action:
      action_id: hang_action
  - name: cleanup
    run_after: [eng_bad, timed_out]
    trigger_rule: ALL_DONE
    python_action:
      action_id: cleanup_ok""",
        max_concurrency=2,
    )
    cli = lib.LightflowRunnerCLI()
    with contextlib.redirect_stdout(io.StringIO()):
      try:
        with self.assertRaises(lib.LightflowRunFailedError):
          cli.start(lightflow=m_errs, log_id="par_errs_oss")
      finally:
        release_hang.set()
        hang_exited.wait(timeout=5.0)
    self.assertTrue(hang_exited.is_set())
    pp = lib.PassportManager("par_errs_oss").load_passport()
    assert pp is not None
    eff = {s.stage_name: lib.effective_status_name(s) for s in pp.stamps}
    latest = {s.stage_name: s for s in pp.stamps}
    self.assertEqual(eff["eng_bad"], "FAILED")
    self.assertEqual(eff["timed_out"], "FAILED")
    self.assertIn("timeout_seconds=1", latest["timed_out"].message)
    self.assertEqual(eff["cleanup"], "COMPLETED")

  def test_retries_and_polling_error_paths(self):
    attempts = {"flaky": 0, "poll_rb": 0}

    def flaky_act(p):
      del p
      attempts["flaky"] += 1
      if attempts["flaky"] < 3:
        raise RuntimeError(f"transient {attempts['flaky']}")
      return {"flaky_ok": attempts["flaky"]}, "recovered"

    def bad_poll_tick(p):
      del p
      raise RuntimeError("poll api 500")

    def poll_rb(p):
      del p
      attempts["poll_rb"] += 1
      return {"poll_rb": True}, "rb"

    self._patch_actions(
        flaky_act=flaky_act,
        bad_poll_tick=bad_poll_tick,
        poll_rb=poll_rb,
        ok_poll_tick=lambda p: ({"x": 1}, "tick"),
    )
    manifest = self._write_yaml_dag(
        "work/par_retry_poll_err_oss.yaml",
        "par_retry_poll_err_oss",
        ("flaky_act", "bad_poll_tick", "poll_rb", "ok_poll_tick"),
        """  - name: flaky
    python_action:
      action_id: flaky_act
    retry_policy:
      max_attempts: 3
      initial_backoff_seconds: 1
  - name: poll_fail
    polling_policy:
      poll_tick_action:
        action_id: bad_poll_tick
      condition: "true"
      interval_seconds: 1
      timeout_seconds: 10
    rollback_action:
      action_id: poll_rb
  - name: poll_bad_cond
    polling_policy:
      poll_tick_action:
        action_id: ok_poll_tick
      condition: "payload.outputs.poll_bad_cond.missing > 0"
      interval_seconds: 1
      timeout_seconds: 10""",
        max_concurrency=3,
        strict=True,
    )
    cli = lib.LightflowRunnerCLI()
    with (
        mock.patch.object(engine, "_sleep_or_cancel", lambda *_: None),
        contextlib.redirect_stdout(io.StringIO()),
    ):
      with self.assertRaises(lib.LightflowRunFailedError):
        cli.start(lightflow=manifest, log_id="par_retry_poll_err_oss")
    pp = lib.PassportManager("par_retry_poll_err_oss").load_passport()
    assert pp is not None
    latest = {s.stage_name: s for s in pp.stamps}
    self.assertEqual(latest["flaky"].status, schema.StampStatus.COMPLETED)
    self.assertEqual(attempts["flaky"], 3)
    self.assertEqual(latest["poll_fail"].status, schema.StampStatus.FAILED)
    self.assertEqual(attempts["poll_rb"], 1)
    self.assertEqual(latest["poll_bad_cond"].status, schema.StampStatus.FAILED)
    self.assertIn(
        "Condition evaluation failed", latest["poll_bad_cond"].message
    )

  def test_parallel_abort_persists_passport_and_redacts_secrets(self):
    act_started = threading.Event()
    unblock_act = threading.Event()
    act_exited = threading.Event()
    fail_mode = {"on": True}
    rb_calls = {"n": 0}

    def blocked_action(unused_p):
      if not fail_mode["on"]:
        return {"resumed_oss": True}, "resumed"
      act_started.set()
      try:
        unblock_act.wait(timeout=30.0)
        raise RuntimeError("late failure after cancel")
      finally:
        act_exited.set()

    def spy_rb(unused_p):
      rb_calls["n"] += 1
      return {"rb": True}, "rb"

    self._patch_actions(blocked_action=blocked_action, spy_rb=spy_rb)
    m_blk = self._write_yaml_dag(
        "work/par_abort_cli_oss.yaml",
        "par_abort_cli_oss",
        ("blocked_action", "spy_rb"),
        """  - name: blk
    timeout_seconds: 30
    python_action:
      action_id: blocked_action
    rollback_action:
      action_id: spy_rb""",
    )
    cli = lib.LightflowRunnerCLI()
    t_int = {"ts": 0.0}

    def interrupt_once(par_self):
      del par_self
      self.assertTrue(act_started.wait(timeout=5.0))
      t_int["ts"] = time.monotonic()
      raise KeyboardInterrupt()

    with (
        mock.patch.object(
            engine._ParallelRun, "_wait_for_done", interrupt_once
        ),
        contextlib.redirect_stdout(io.StringIO()),
    ):
      try:
        with self.assertRaises(KeyboardInterrupt):
          cli.start(lightflow=m_blk, log_id="par_abort_cli_oss")
        self.assertLess(time.monotonic() - t_int["ts"], 5.0)
      finally:
        unblock_act.set()
        act_exited.wait(timeout=5.0)
    self.assertTrue(act_exited.is_set())
    self.assertEqual(rb_calls["n"], 0)
    fail_mode["on"] = False
    with contextlib.redirect_stdout(io.StringIO()):
      cli.resume(log_id="par_abort_cli_oss", max_concurrency=2)
    pp_res = lib.PassportManager("par_abort_cli_oss").load_passport()
    assert pp_res is not None
    self.assertTrue(pp_res.payload["outputs"]["blk"]["resumed_oss"])

    backoff_entered = threading.Event()
    orig_sleep = engine._sleep_or_cancel
    orig_run_prepared = engine.LightflowEngine._run_prepared_stage

    def spy_sleep(seconds, cancel_event):
      backoff_entered.set()
      return orig_sleep(seconds, cancel_event)

    def boom_prepared(self_eng, stage_name, *args, **kwargs):
      if stage_name == "crasher":
        self.assertTrue(backoff_entered.wait(timeout=5.0))
        raise ValueError("leaked OSS_SECRET_42")
      return orig_run_prepared(self_eng, stage_name, *args, **kwargs)

    self._patch_actions(
        retry_act=lambda p: (_ for _ in ()).throw(RuntimeError("retryable"))
    )
    m_unexp = self._write_yaml_dag(
        "work/unexp_oss.yaml",
        "unexp_oss",
        ("retry_act",),
        """  - name: retrying
    python_action:
      action_id: retry_act
    retry_policy:
      max_attempts: 3
      initial_backoff_seconds: 60
  - name: crasher
    python_action:
      action_id: retry_act""",
        secret_keys=("api_key",),
    )
    out_buf = io.StringIO()
    with (
        mock.patch.object(
            engine,
            "send_notification",
            spec=engine.notifications.send_notification,
        ) as mock_notify,
        mock.patch.object(engine, "_sleep_or_cancel", spy_sleep),
        mock.patch.object(
            engine.LightflowEngine, "_run_prepared_stage", boom_prepared
        ),
        contextlib.redirect_stdout(out_buf),
    ):
      t0 = time.monotonic()
      with self.assertRaisesRegex(ValueError, "OSS_SECRET_42"):
        cli.start(
            lightflow=m_unexp,
            log_id="unexp_oss",
            payload='{"api_key": "OSS_SECRET_42"}',
        )
      self.assertLess(time.monotonic() - t0, 5.0)
    self.assertNotIn("OSS_SECRET_42", out_buf.getvalue())
    self.assertIn(engine.REDACTED, out_buf.getvalue())
    notify_texts = [
        " ".join(str(a) for a in call.args)
        for call in mock_notify.call_args_list
    ]
    self.assertTrue(any(engine.REDACTED in txt for txt in notify_texts))
    self.assertTrue(all("OSS_SECRET_42" not in txt for txt in notify_texts))
    pp_u = lib.PassportManager("unexp_oss").load_passport()
    assert pp_u is not None
    u_latest = {s.stage_name: s.status for s in pp_u.stamps}
    self.assertEqual(u_latest["retrying"], schema.StampStatus.PENDING)
    self.assertEqual(u_latest["crasher"], schema.StampStatus.PENDING)

  def test_resume_max_concurrency_override_differs_from_manifest(self):
    barrier = threading.Barrier(2, timeout=5.0)

    def par_barrier(p):
      del p
      barrier.wait()
      return {"par_ok": True}, "par"

    self._patch_actions(
        par_barrier=par_barrier,
        noop=lambda p: ({"ok": True}, "ok"),
    )
    cli = lib.LightflowRunnerCLI()

    m_seq = self._write_yaml_dag(
        "work/resume_seq_oss.yaml",
        "resume_seq_oss",
        ("noop",),
        """  - name: g1
    operator_action:
      instructions: "'g1'"
  - name: p1
    run_after: [g1]
    python_action:
      action_id: noop""",
        max_concurrency=1,
    )
    with contextlib.redirect_stdout(io.StringIO()):
      with self.assertRaises(engine.OperatorActionSuspended):
        cli.start(lightflow=m_seq, log_id="resume_seq_oss")
      with self.assertRaisesRegex(engine.EngineError, "max_concurrency=1"):
        cli.resume(
            log_id="resume_seq_oss",
            stage="g1",
            resolution="APPROVE",
            max_concurrency=2,
        )

    m_par = self._write_yaml_dag(
        "work/resume_par_cap_oss.yaml",
        "resume_par_cap_oss",
        ("par_barrier", "noop"),
        """  - name: g1
    operator_action:
      instructions: "'g1'"
  - name: p1
    run_after: [g1]
    python_action:
      action_id: par_barrier
  - name: p2
    run_after: [g1]
    python_action:
      action_id: par_barrier""",
        max_concurrency=4,
    )
    with contextlib.redirect_stdout(io.StringIO()):
      with self.assertRaises(engine.OperatorActionSuspended):
        cli.start(lightflow=m_par, log_id="resume_par_cap_oss")
      cli.resume(
          log_id="resume_par_cap_oss",
          stage="g1",
          resolution="APPROVE",
          max_concurrency=2,
      )
    pp_par = lib.PassportManager("resume_par_cap_oss").load_passport()
    assert pp_par is not None
    latest_par = {s.stage_name: s.status for s in pp_par.stamps}
    self.assertEqual(latest_par["p1"], schema.StampStatus.COMPLETED)
    self.assertEqual(latest_par["p2"], schema.StampStatus.COMPLETED)

    m_down = self._write_yaml_dag(
        "work/resume_down_oss.yaml",
        "resume_down_oss",
        ("noop",),
        """  - name: g1
    operator_action:
      instructions: "'g1'"
  - name: g2
    operator_action:
      instructions: "'g2'"
  - name: join
    run_after: [g1, g2]
    run_if: "payload.outputs.g1.approved == true && payload.outputs.g2.approved == true"
    python_action:
      action_id: noop""",
        max_concurrency=2,
    )
    with contextlib.redirect_stdout(io.StringIO()):
      with self.assertRaises(engine.OperatorActionSuspended):
        cli.start(lightflow=m_down, log_id="resume_down_oss")
    with (
        mock.patch.object(
            engine, "_ParallelRun", autospec=True
        ) as mock_par_run,
        contextlib.redirect_stdout(io.StringIO()),
    ):
      with self.assertRaises(engine.OperatorActionSuspended):
        cli.resume(
            log_id="resume_down_oss",
            stage="g1",
            resolution="APPROVE",
            max_concurrency=1,
        )
      cli.resume(
          log_id="resume_down_oss",
          stage="g2",
          resolution="APPROVE",
          max_concurrency=1,
      )
      mock_par_run.assert_not_called()
    pp_down = lib.PassportManager("resume_down_oss").load_passport()
    assert pp_down is not None
    latest_down = {s.stage_name: s.status for s in pp_down.stamps}
    self.assertEqual(latest_down["join"], schema.StampStatus.COMPLETED)
    self.assertNotIn("approved", pp_down.payload)
    self.assertIs(pp_down.payload["outputs"]["g1"]["approved"], True)
    self.assertIs(pp_down.payload["outputs"]["g2"]["approved"], True)

    # Also verify NONE_FAILED + skip cascade in OSS parallel mode.
    m_nf = self._write_yaml_dag(
        "work/par_nf_oss.yaml",
        "par_nf_oss",
        ("noop",),
        """  - name: run_b
    python_action:
      action_id: noop
  - name: skip_b
    run_if: "false"
    python_action:
      action_id: noop
  - name: skip_casc
    run_after: [skip_b]
    python_action:
      action_id: noop
  - name: nf_join
    run_after: [run_b, skip_b]
    trigger_rule: NONE_FAILED
    python_action:
      action_id: noop""",
    )
    with contextlib.redirect_stdout(io.StringIO()):
      cli.start(lightflow=m_nf, log_id="par_nf_oss")
    pp_nf = lib.PassportManager("par_nf_oss").load_passport()
    assert pp_nf is not None
    st_nf = {s.stage_name: s.status for s in pp_nf.stamps}
    self.assertEqual(st_nf["skip_b"], schema.StampStatus.SKIPPED)
    self.assertEqual(st_nf["skip_casc"], schema.StampStatus.SKIPPED)
    self.assertEqual(st_nf["nf_join"], schema.StampStatus.COMPLETED)

  def test_resume_rearms_failed_and_clears_cascaded_outputs(self):
    cli = lib.LightflowRunnerCLI()
    for explicit_stage in (False, True):
      with self.subTest(explicit_stage=explicit_stage):
        log_id = f"rearm_reason_oss_{'explicit' if explicit_stage else 'bare'}"
        state: dict[str, Any] = {
            "fail": True,
            "wait_ticks": 0,
            "fail_poll_ticks": 0,
            "stale_in_flaky": None,
            "stale_in_poll": None,
        }

        def make_actions(lid, st):
          def act_flaky(unused_p):
            if st["fail"]:
              raise RuntimeError("boom_once_oss")
            live = lib.PassportManager(lid).load_passport()
            assert live is not None
            st["stale_in_flaky"] = "fail_poll" in (
                live.payload.get("outputs") or {}
            )
            return {"flaky_ok": True}, "ok"

          def act_wait(unused_p):
            st["wait_ticks"] += 1
            if st["wait_ticks"] == 1:
              return {"wait_job_id": "w-1", "ready": False}, "tick 1"
            return {"ready": True}, "tick 2"

          def act_fail_poll(p):
            st["fail_poll_ticks"] += 1
            if st["fail_poll_ticks"] == 1:
              return {"stale_fail": "old", "done": False}, "t1"
            st["stale_in_poll"] = "stale_fail" in (
                (p.get("outputs") or {}).get("fail_poll") or {}
            )
            return {"done": True}, "t2"

          return act_flaky, act_wait, act_fail_poll

        act_flaky, act_wait, act_fail_poll = make_actions(log_id, state)
        self._patch_actions(
            act_flaky=act_flaky,
            act_poll=act_wait,
            act_fail_poll=act_fail_poll,
            act_noop=lambda unused_p: ({"done": True}, "done"),
        )
        m_retry = self._write_yaml_dag(
            f"work/{log_id}.yaml",
            log_id,
            ("act_flaky", "act_poll", "act_fail_poll", "act_noop"),
            """  - name: flaky
    python_action:
      action_id: act_flaky
  - name: after_flaky
    run_after: [flaky]
    python_action:
      action_id: act_noop
  - name: fail_poll
    run_after: [flaky]
    trigger_rule: ALL_DONE
    polling_policy:
      poll_tick_action:
        action_id: act_fail_poll
      condition: "payload.outputs.fail_poll.done == true"
      interval_seconds: 1
      timeout_seconds: 60
  - name: wait_p
    polling_policy:
      poll_tick_action:
        action_id: act_poll
      condition: "payload.outputs.wait_p.ready == true"
      interval_seconds: 1
      timeout_seconds: 60""",
        )
        resume_buf = io.StringIO()
        with contextlib.redirect_stdout(io.StringIO()):
          with self.assertRaises(lib.LightflowRunFailedError):
            cli.start(lightflow=m_retry, log_id=log_id, max_poll_wait_seconds=0)
        state["fail"] = False
        with contextlib.redirect_stdout(resume_buf):
          if explicit_stage:
            with self.assertRaises(lib.LightflowWaitingError):
              cli.resume(log_id=log_id, stage="flaky")
            cli.resume(log_id=log_id)
          else:
            cli.resume(log_id=log_id)
        self.assertIn("Re-armed failed stage(s): flaky", resume_buf.getvalue())
        self.assertIn("Polling again: wait_p", resume_buf.getvalue())
        self.assertNotIn("was interrupted mid-run", resume_buf.getvalue())
        pp_r = lib.PassportManager(log_id).load_passport()
        assert pp_r is not None
        latest_r = {s.stage_name: s.status for s in pp_r.stamps}
        for sname in ("flaky", "after_flaky", "fail_poll", "wait_p"):
          self.assertEqual(latest_r[sname], schema.StampStatus.COMPLETED)
        self.assertIs(state["stale_in_flaky"], False)
        self.assertIs(state["stale_in_poll"], False)
        self.assertNotIn("stale_fail", pp_r.payload["outputs"]["fail_poll"])
        self.assertEqual(
            pp_r.payload["outputs"]["wait_p"]["wait_job_id"], "w-1"
        )
        self.assertTrue(
            any(
                s.stage_name == "wait_p" and engine.is_poll_resume_stamp(s)
                for s in pp_r.stamps
            )
        )
        self.assertFalse(
            any(
                s.stage_name == "wait_p" and engine.is_rearmed_stamp(s)
                for s in pp_r.stamps
            )
        )

    # Direct REARMED stamps on skip/fail/gate purge stale outputs on entry.
    self._patch_actions(act_noop=lambda unused_p: ({"ok": True}, "ok"))
    m_purge = self._write_yaml_dag(
        "work/stale_purges_oss.yaml",
        "stale_purges_oss",
        ("act_noop",),
        """  - name: skip_cond
    run_if: "false"
    python_action:
      action_id: act_noop
  - name: bad_cond
    run_if: "payload.nope > 0"
    python_action:
      action_id: act_noop
  - name: trig_skip
    run_after: [skip_cond]
    python_action:
      action_id: act_noop
  - name: gate
    operator_action:
      instructions: "'Approve'\"""",
    )
    eng_p = engine.LightflowEngine(engine.load_lightflow(m_purge))
    pp_p = schema.Passport()
    engine.set_payload(
        pp_p.payload,
        {
            "outputs": {
                "skip_cond": {"k1": "old1"},
                "bad_cond": {"k2": "old2"},
                "trig_skip": {"k3": "old3"},
                "gate": {"approved": True},
            }
        },
    )
    for sname in ("skip_cond", "bad_cond", "trig_skip", "gate"):
      engine.add_stamp(pp_p, sname, schema.StampStatus.COMPLETED)
      engine.add_stamp(
          pp_p,
          sname,
          schema.StampStatus.PENDING,
          reason=schema.StampReason.REARMED,
      )
    with contextlib.redirect_stdout(io.StringIO()):
      eng_p.execute(pp_p)
    self.assertEqual(pp_p.payload.get("outputs", {}), {})

  def test_collect_cascaded_dependents_rules(self):
    self._patch_actions(act_noop=lambda unused_p: ({"ok": True}, "ok"))
    m_casc = self._write_yaml_dag(
        "work/casc_edges_oss.yaml",
        "casc_edges_oss",
        ("act_noop",),
        """  - name: root
    python_action:
      action_id: act_noop
  - name: fail_gate
    run_after: [root]
    trigger_rule: ALL_DONE
    operator_action:
      instructions: "'Check'"
  - name: cleanup
    run_after: [root]
    trigger_rule: ALL_DONE
    run_if: "has(payload.never)"
    python_action:
      action_id: act_noop
  - name: post_nf
    run_after: [cleanup]
    trigger_rule: NONE_FAILED
    python_action:
      action_id: act_noop
  - name: post_pend
    run_after: [cleanup]
    python_action:
      action_id: act_noop
  - name: post_paused
    run_after: [cleanup]
    operator_action:
      instructions: "'Post'"
  - name: post_already_r
    run_after: [cleanup]
    python_action:
      action_id: act_noop
  - name: pend_dep
    run_after: [root]
    python_action:
      action_id: act_noop
  - name: already_r
    run_after: [root]
    python_action:
      action_id: act_noop""",
    )
    eng_casc = engine.LightflowEngine(engine.load_lightflow(m_casc))
    eng_casc.compile()
    stamps_casc = {
        "root": schema.Stamp(
            stage_name="root", status=schema.StampStatus.FAILED
        ),
        "fail_gate": schema.Stamp(
            stage_name="fail_gate", status=schema.StampStatus.PAUSED
        ),
        "cleanup": schema.Stamp(
            stage_name="cleanup", status=schema.StampStatus.SKIPPED
        ),
        "post_nf": schema.Stamp(
            stage_name="post_nf", status=schema.StampStatus.COMPLETED
        ),
        "post_pend": schema.Stamp(
            stage_name="post_pend", status=schema.StampStatus.PENDING
        ),
        "post_paused": schema.Stamp(
            stage_name="post_paused", status=schema.StampStatus.PAUSED
        ),
        "post_already_r": schema.Stamp(
            stage_name="post_already_r",
            status=schema.StampStatus.PENDING,
            reason=schema.StampReason.REARMED,
        ),
        "pend_dep": schema.Stamp(
            stage_name="pend_dep", status=schema.StampStatus.PENDING
        ),
        "already_r": schema.Stamp(
            stage_name="already_r",
            status=schema.StampStatus.PENDING,
            reason=schema.StampReason.REARMED,
        ),
    }
    rearm_deps, _ = lib._collect_cascaded_dependents(
        eng_casc, ["root"], stamps_casc, include_pending_roots={"root"}
    )
    self.assertTrue(
        {
            "fail_gate",
            "cleanup",
            "post_nf",
            "post_pend",
            "post_paused",
            "pend_dep",
        }.issubset(set(rearm_deps))
    )
    self.assertNotIn("already_r", rearm_deps)
    self.assertNotIn("post_already_r", rearm_deps)
    rearm_no_pend, _ = lib._collect_cascaded_dependents(
        eng_casc, ["root"], stamps_casc, include_pending_roots=set()
    )
    self.assertNotIn("pend_dep", rearm_no_pend)
    self.assertIn("post_pend", rearm_no_pend)

  def test_gate_reopen_and_paused_all_done_gate_cascade(self):
    ticks = {"rej": 0, "side": 0}
    saw_stale = {"poll": None}

    def act_rej_poll(p):
      ticks["rej"] += 1
      if ticks["rej"] == 1:
        return {"stale_rej": "old", "done": False}, "t1"
      saw_stale["poll"] = "stale_rej" in (
          (p.get("outputs") or {}).get("reject_poll") or {}
      )
      return {"done": True}, "t2"

    def act_side_poll(unused_p):
      ticks["side"] += 1
      if ticks["side"] == 1:
        return {"side_job_id": "s-1", "side_done": False}, "s1"
      return {"side_done": True}, "s2"

    self._patch_actions(
        act_after=lambda unused_p: ({"ok": True}, "ok"),
        act_rej_poll=act_rej_poll,
        act_side_poll=act_side_poll,
    )
    m_gate = self._write_yaml_dag(
        "work/gate_rearm_reason_oss.yaml",
        "gate_rearm_reason_oss",
        ("act_after", "act_rej_poll", "act_side_poll"),
        """  - name: gate
    operator_action:
      instructions: "'Review'"
  - name: after_gate
    run_after: [gate]
    python_action:
      action_id: act_after
  - name: reject_poll
    run_after: [gate]
    trigger_rule: ALL_DONE
    polling_policy:
      poll_tick_action:
        action_id: act_rej_poll
      condition: "payload.outputs.reject_poll.done == true"
      interval_seconds: 1
      timeout_seconds: 60
  - name: side_poll
    polling_policy:
      poll_tick_action:
        action_id: act_side_poll
      condition: "payload.outputs.side_poll.side_done == true"
      interval_seconds: 1
      timeout_seconds: 60""",
    )
    cli = lib.LightflowRunnerCLI()
    with contextlib.redirect_stdout(io.StringIO()):
      with self.assertRaises(engine.OperatorActionSuspended):
        cli.start(
            lightflow=m_gate,
            log_id="gate_rearm_reason_oss",
            max_poll_wait_seconds=0,
        )
      with self.assertRaises(lib.LightflowRunFailedError):
        cli.resume(
            log_id="gate_rearm_reason_oss",
            stage="gate",
            resolution="REJECT",
            max_poll_wait_seconds=0,
        )
      cli.resume(
          log_id="gate_rearm_reason_oss", stage="gate", resolution="APPROVE"
      )
    pp_g = lib.PassportManager("gate_rearm_reason_oss").load_passport()
    assert pp_g is not None
    self.assertIs(saw_stale["poll"], False)
    self.assertNotIn("stale_rej", pp_g.payload["outputs"]["reject_poll"])
    self.assertEqual(pp_g.payload["outputs"]["side_poll"]["side_job_id"], "s-1")

    fail_pg = {"on": True}
    self._patch_actions(
        act_pg=lambda unused_p: (
            (_ for _ in ()).throw(RuntimeError("boom"))
            if fail_pg["on"]
            else ({"mode": "success"}, "ok")
        )
    )
    m_pg = self._write_yaml_dag(
        "work/paused_gate_casc_oss.yaml",
        "paused_gate_casc_oss",
        ("act_pg",),
        """  - name: root
    python_action:
      action_id: act_pg
  - name: end_gate
    run_after: [root]
    trigger_rule: ALL_DONE
    operator_action:
      instructions: "'mode=' + (has(payload.outputs.root) ? payload.outputs.root.mode : 'failed')\"""",
    )
    with contextlib.redirect_stdout(io.StringIO()):
      with self.assertRaises(lib.LightflowRunFailedError):
        cli.start(lightflow=m_pg, log_id="paused_gate_casc_oss")
      fail_pg["on"] = False
      with self.assertRaises(engine.OperatorActionSuspended):
        cli.resume(log_id="paused_gate_casc_oss")
    pp_pg = lib.PassportManager("paused_gate_casc_oss").load_passport()
    assert pp_pg is not None
    latest_pg = {s.stage_name: s for s in pp_pg.stamps}
    self.assertEqual(latest_pg["end_gate"].instructions, "mode=success")

  def test_status_and_resume_distinguish_rearmed_from_interrupted(self):
    # Direct helper checks on Stamp and dict representations.
    rearmed_s = schema.Stamp(
        stage_name="s",
        status=schema.StampStatus.PENDING,
        reason=schema.StampReason.REARMED,
    )
    poll_s = schema.Stamp(
        stage_name="p",
        status=schema.StampStatus.PENDING,
        reason=schema.StampReason.POLL_RESUME,
    )
    self.assertEqual(lib.effective_status_name(rearmed_s), "PENDING")
    self.assertTrue(engine.is_poll_resume_stamp(poll_s))
    self.assertTrue(
        engine.is_poll_resume_stamp(
            {"stage_name": "p", "status": "PENDING", "reason": "POLL_RESUME"}
        )
    )
    self.assertFalse(
        engine.is_poll_resume_stamp(
            {"stage_name": "p", "status": "COMPLETED", "reason": "POLL_RESUME"}
        )
    )
    self.assertEqual(
        lib._interrupted_stages(
            ["a", "p", "b"],
            [
                {"stage_name": "a", "status": "PENDING", "reason": "REARMED"},
                poll_s,
                schema.Stamp(stage_name="b", status=schema.StampStatus.PENDING),
            ],
        ),
        ["b"],
    )

    self._patch_actions(act_noop=lambda unused_p: ({"done": True}, "done"))
    m_two = self._write_yaml_dag(
        "work/status_rearm_two_oss.yaml",
        "status_rearm_two_oss",
        ("act_noop",),
        """  - name: s1
    python_action:
      action_id: act_noop
  - name: s2
    run_after: [s1]
    python_action:
      action_id: act_noop""",
    )
    cli = lib.LightflowRunnerCLI()
    pm_mix = lib.PassportManager("rearmed_status_mixed_oss")
    pp_mix = schema.Passport()
    engine.add_stamp(pp_mix, "s1", schema.StampStatus.PENDING, "")
    engine.add_stamp(
        pp_mix,
        "s2",
        schema.StampStatus.PENDING,
        "",
        reason=schema.StampReason.REARMED,
    )
    pm_mix.save_passport(pp_mix)
    st_buf = io.StringIO()
    with contextlib.redirect_stdout(st_buf):
      with self.assertRaises(lib.LightflowRunFailedError):
        cli.status(lightflow=m_two, log_id="rearmed_status_mixed_oss")
    out_b = st_buf.getvalue().lower()
    self.assertIn("s1: interrupted", out_b)
    self.assertIn("s2: pending", out_b)
    self.assertNotIn("s2: interrupted", out_b)
    res_buf = io.StringIO()
    with contextlib.redirect_stdout(res_buf):
      cli.resume(lightflow=m_two, log_id="rearmed_status_mixed_oss")
    self.assertIn("Stage 's1' was interrupted mid-run", res_buf.getvalue())
    self.assertNotIn("Stage 's2' was interrupted mid-run", res_buf.getvalue())

    m_four = self._write_yaml_dag(
        "work/status_rearm_four_oss.yaml",
        "status_rearm_four_oss",
        ("act_noop",),
        """  - name: s1
    python_action:
      action_id: act_noop
  - name: s2
    run_after: [s1]
    python_action:
      action_id: act_noop
  - name: s3
    run_after: [s2]
    python_action:
      action_id: act_noop
  - name: s4
    run_after: [s3]
    python_action:
      action_id: act_noop""",
    )
    pm_dur = lib.PassportManager("rearmed_status_verbose_dur_oss")
    pp_dur = schema.Passport()

    def _stamp(stage, status, ts, msg="", reason=None):
      st = engine.add_stamp(pp_dur, stage, status, msg, reason=reason)
      st.timestamp.CopyFrom(ts)
      return st

    _stamp("s1", schema.StampStatus.PENDING, "2026-01-01T00:00:00Z")
    _stamp(
        "s1",
        schema.StampStatus.PENDING,
        "2026-01-01T00:05:00Z",
        reason=schema.StampReason.REARMED,
    )
    _stamp("s1", schema.StampStatus.SKIPPED, "2026-01-01T00:05:01Z", "Skipped")
    _stamp(
        "s2",
        schema.StampStatus.PENDING,
        "2026-01-01T00:05:00Z",
        reason=schema.StampReason.POLL_RESUME,
    )
    _stamp("s2", schema.StampStatus.SKIPPED, "2026-01-01T00:08:00Z", "Skipped")
    st_leg = _stamp(
        "s3",
        schema.StampStatus.PENDING,
        "2026-01-01T00:06:00Z",
        "Re-armed by legacy: poll",
    )
    _stamp("s3", schema.StampStatus.SKIPPED, "2026-01-01T00:09:00Z", "Skipped")
    _stamp(
        "s4",
        schema.StampStatus.PENDING,
        "2026-01-01T00:00:00Z",
        reason=schema.StampReason.REARMED,
    )
    st_e4 = _stamp(
        "s4",
        schema.StampStatus.PENDING,
        "2026-01-01T00:04:00Z",
        "Re-armed downstream",
    )
    _stamp("s4", schema.StampStatus.COMPLETED, "2026-01-01T00:05:00Z", "done")
    pm_dur.save_passport(pp_dur)
    dur_buf = io.StringIO()
    with contextlib.redirect_stdout(dur_buf):
      cli.status(
          lightflow=m_four,
          log_id="rearmed_status_verbose_dur_oss",
          verbose=True,
      )
    dur_lines = dur_buf.getvalue().splitlines()
    for name in ("s1", "s2", "s3"):
      line = next(l for l in dur_lines if f"Stage '{name}' -> Skipped" in l)
      self.assertNotIn("(took ", line)
    s4_line = next(l for l in dur_lines if "Stage 's4' -> Completed" in l)
    self.assertIn("(took 1m00s)", s4_line)
    self.assertTrue(lib._is_execution_pending_stamp(st_e4))
    self.assertFalse(lib._is_execution_pending_stamp(st_leg))

  def test_status_and_list_read_snapshot_locks_and_crashed_runs_oss(self):
    cli = lib.LightflowRunnerCLI()
    m_race = self._write_yaml_dag(
        "work/status_race_oss.yaml",
        "status_race_oss",
        ("act_ok",),
        """  - name: step1
    python_action:
      action_id: act_ok""",
    )
    self._patch_actions(act_ok=lambda unused_p: ({"ok": True}, "done"))
    with contextlib.redirect_stdout(io.StringIO()):
      cli.start(lightflow=m_race, log_id="status_race_oss")
    pm_race = lib.PassportManager("status_race_oss")

    with pm_race.lock(exclusive=True):
      snap, running = pm_race.read_snapshot()
      self.assertIsNotNone(snap)
      self.assertTrue(running)
      with contextlib.redirect_stdout(io.StringIO()):
        with self.assertRaises(lib.LightflowRunningError):
          cli.status(log_id="status_race_oss")
      runs_live, _, _ = lib.state_lib.collect_runs(
          os.environ["LIGHTFLOW_STATE_DIR"]
      )
      self.assertEqual(
          {r.log_id: r.state for r in runs_live}["status_race_oss"], "RUNNING"
      )

    snap_idle, running_idle = pm_race.read_snapshot()
    self.assertIsNotNone(snap_idle)
    self.assertFalse(running_idle)
    with contextlib.redirect_stdout(io.StringIO()) as st_buf:
      cli.status(log_id="status_race_oss")
    self.assertIn("COMPLETED", st_buf.getvalue())

    # Genuinely crashed run reports INCOMPLETE in status() and STARTED in list.
    pm_crash = lib.PassportManager("crashed_run_oss")
    pp_crash = schema.Passport(
        lightflow_name="status_race_oss", lightflow_path=m_race
    )
    engine.add_stamp(pp_crash, "step1", schema.StampStatus.PENDING)
    pm_crash.save_passport(pp_crash)
    crash_buf = io.StringIO()
    with contextlib.redirect_stdout(crash_buf):
      with self.assertRaises(lib.LightflowRunFailedError):
        cli.status(log_id="crashed_run_oss")
    self.assertIn("INCOMPLETE", crash_buf.getvalue())
    runs_c, _, _ = lib.state_lib.collect_runs(os.environ["LIGHTFLOW_STATE_DIR"])
    self.assertEqual(
        {r.log_id: r.state for r in runs_c}["crashed_run_oss"], "STARTED"
    )

    # Freshly starting run (`passport=None, running=True`) -> RUNNING.
    pm_init = lib.PassportManager("initializing_run_oss")
    os.makedirs(pm_init.resolved_path, exist_ok=True)
    with pm_init.lock(exclusive=True):
      with self.assertRaises(lib.LightflowRunningError):
        cli.status(log_id="initializing_run_oss")
      runs_i, _, _ = lib.state_lib.collect_runs(
          os.environ["LIGHTFLOW_STATE_DIR"]
      )
    self.assertEqual(
        {r.log_id: r.state for r in runs_i}["initializing_run_oss"], "RUNNING"
    )

  def test_multi_poll_yield_progress_and_rollback_skipped_badges(self):
    cli = lib.LightflowRunnerCLI()
    self._patch_actions(
        act_pa=lambda unused_p: ({"ready": False}, "pa 10%"),
        act_pb=lambda unused_p: ({"ready": False}, "pb 90%"),
        act_ok=lambda unused_p: ({"ok": True}, "done"),
    )
    m_polls = self._write_yaml_dag(
        "work/par_two_polls_oss.yaml",
        "par_two_polls_oss",
        ("act_pa", "act_pb"),
        """  - name: poll_a
    polling_policy:
      poll_tick_action:
        action_id: act_pa
      condition: "payload.outputs.poll_a.ready == true"
      interval_seconds: 1
      timeout_seconds: 10
  - name: poll_b
    polling_policy:
      poll_tick_action:
        action_id: act_pb
      condition: "payload.outputs.poll_b.ready == true"
      interval_seconds: 1
      timeout_seconds: 10""",
    )
    poll_buf = io.StringIO()
    with contextlib.redirect_stdout(poll_buf):
      with self.assertRaises(lib.LightflowWaitingError) as wait_ctx:
        cli.start(
            lightflow=m_polls,
            log_id="par_two_polls_oss",
            max_poll_wait_seconds=0,
        )
    out_p = poll_buf.getvalue()
    self.assertIn("polling stages 'poll_a', 'poll_b'", out_p)
    self.assertNotIn("Last progress:", str(wait_ctx.exception))
    self.assertIn("Last progress (poll_a): pa 10%", out_p)
    self.assertIn("Last progress (poll_b): pb 90%", out_p)

    m_rb = self._write_yaml_dag(
        "work/rb_skip_oss.yaml",
        "rb_skip_oss",
        ("act_ok",),
        """  - name: step1
    python_action:
      action_id: act_ok""",
        max_concurrency=1,
    )
    pm_rb_skip = lib.PassportManager("rb_skip_badge_oss")
    pp_rb_skip = schema.Passport(
        lightflow_name="rb_skip_oss", lightflow_path=m_rb
    )
    engine.add_stamp(
        pp_rb_skip,
        "step1",
        schema.StampStatus.FAILED,
        "Stage timed out\nRollback 'rb' skipped: worker still alive.",
    )
    pm_rb_skip.save_passport(pp_rb_skip)
    rb_buf = io.StringIO()
    with contextlib.redirect_stdout(rb_buf):
      with self.assertRaises(lib.LightflowRunFailedError):
        cli.status(log_id="rb_skip_badge_oss", verbose=True)
    self.assertIn("· rollback SKIPPED", rb_buf.getvalue())
    self.assertIn("[rollback skipped]", rb_buf.getvalue())

    wf_rb_proto = engine.load_lightflow(m_rb)
    runner_rb = engine.LightflowEngine(wf_rb_proto, lightflow_path=m_rb)
    footer_buf = io.StringIO()
    with (
        mock.patch.object(runner_rb, "execute", side_effect=lambda pp, **_: pp),
        contextlib.redirect_stdout(footer_buf),
    ):
      with self.assertRaises(lib.LightflowRunFailedError):
        cli._execute_engine_loop(runner_rb, ["step1"], pp_rb_skip, pm_rb_skip)
    self.assertIn("· rollback SKIPPED", footer_buf.getvalue())

  def test_sigint_exits_130_without_waiting_on_notifications(self):
    err_buf = io.StringIO()
    with (
        mock.patch.object(
            runner_mod, "_dispatch_argv", side_effect=KeyboardInterrupt
        ),
        mock.patch.object(engine, "wait_for_notifications") as wait_mock,
        contextlib.redirect_stderr(err_buf),
    ):
      with self.assertRaises(SystemExit) as kb_ctx:
        runner_mod.run_cli()
    self.assertEqual(kb_ctx.exception.code, 130)
    self.assertIn("interrupted (SIGINT)", err_buf.getvalue())
    self.assertNotIn("Traceback", err_buf.getvalue())
    wait_mock.assert_not_called()

  def test_visualizer_parallel_badges_and_secret_redaction(self):
    wf_viz = schema.Lightflow.from_dict({
        "name": "viz_par_oss",
        "max_concurrency": 3,
        "strict_expressions": True,
        "secret_keys": ["api_token"],
        "stages": [
            {"name": "s1"},
            {
                "name": "s2",
                "run_after": ["s1"],
                "run_if": "payload.outputs.s1.ok == true",
            },
        ],
    })
    pp_viz = schema.Passport()
    engine.set_payload(
        pp_viz.payload,
        {
            "operator": "alice",
            "outputs": {"s1": {"ok": True, "api_token": "SUPER_SECRET_VIZ"}},
        },
    )
    st_r = engine.add_stamp(
        pp_viz,
        "s1",
        schema.StampStatus.PENDING,
        "Re-armed",
        reason=schema.StampReason.REARMED,
    )
    st_r.instructions = "Token SUPER_SECRET_VIZ"
    engine.add_stamp(
        pp_viz,
        "s2",
        schema.StampStatus.PENDING,
        "Poll again",
        reason=schema.StampReason.POLL_RESUME,
    )
    viz_html = visualizer.generate_visualizer_html(wf_viz, passport=pp_viz)
    self.assertIn('"max_concurrency": 3', viz_html)
    self.assertIn('id="wf-concurrency-badge"', viz_html)
    self.assertIn("function getDisplayStatus", viz_html)
    self.assertIn("data-run-if-target", viz_html)
    self.assertIn("rollback SKIPPED", viz_html)
    self.assertIn('"reason": "REARMED"', viz_html)
    self.assertIn('"reason": "POLL_RESUME"', viz_html)
    self.assertNotIn("SUPER_SECRET_VIZ", viz_html)

  def test_parallel_gate_schema_inherits_seeds_into_gate_outputs(self):
    # Parallel gate json_schema inherits top-level seeds without sibling
    # collision and records backfilled required keys under outputs.<gate> so
    # the gate output satisfies its schema (unrelated seeds stay top-level).
    self._patch_actions(
        act_sib=lambda unused_p: ({"env": "staging"}, "sib"),
        act_after=lambda p: ({"got": p["outputs"]["gate"]["ticket"]}, "after"),
    )
    m_gate = self._write_yaml_dag(
        "work/gate_seed_par_oss.yaml",
        "gate_seed_par_oss",
        ("act_sib", "act_after"),
        """  - name: branch_a
    python_action:
      action_id: act_sib
  - name: gate
    operator_action:
      instructions: "'Approve ' + payload.ticket"
      json_schema:
        type: object
        required: [approved, env, ticket]
        properties:
          approved:
            type: boolean
          env:
            type: string
          ticket:
            type: string
  - name: after
    run_after: [gate]
    run_if: "payload.outputs.gate.approved == true && payload.outputs.gate.ticket == 'T-123' && payload.outputs.gate.env == 'prod'"
    python_action:
      action_id: act_after""",
    )
    cli = lib.LightflowRunnerCLI()
    with contextlib.redirect_stdout(io.StringIO()):
      with self.assertRaises(engine.OperatorActionSuspended):
        cli.start(
            lightflow=m_gate,
            log_id="gate_seed_par_oss",
            payload='{"env": "prod", "ticket": "T-123", "extra_seed": "top"}',
        )
    with contextlib.redirect_stdout(io.StringIO()):
      cli.resume(log_id="gate_seed_par_oss", stage="gate", resolution="APPROVE")
    pp = lib.PassportManager("gate_seed_par_oss").load_passport()
    assert pp is not None
    self.assertEqual(pp.payload["ticket"], "T-123")
    self.assertEqual(pp.payload["env"], "prod")
    self.assertTrue(pp.payload["outputs"]["gate"]["approved"])
    self.assertEqual(pp.payload["outputs"]["gate"]["ticket"], "T-123")
    self.assertEqual(pp.payload["outputs"]["gate"]["env"], "prod")
    self.assertNotIn("extra_seed", pp.payload["outputs"]["gate"])
    self.assertEqual(pp.payload["outputs"]["after"]["got"], "T-123")

  def test_dry_run_poll_and_guard_regressions(self):
    cli = lib.LightflowRunnerCLI()
    # dry_run catches polling_policy.condition flat reads + typos, stamps
    # failing waiting_instructions FAILED, and matches runtime on guards.
    self._patch_actions(
        act_up=lambda p, dry_run=False: (
            {"other": "ok", "status": "ok"},
            "up",
        ),
        act_tick=lambda p, dry_run=False: ({"ready": False}, "tick"),
        act_down=lambda p, dry_run=False: ({"done": True}, "down"),
    )
    m_pf = self._write_yaml_dag(
        "work/dr_poll_flat_oss.yaml",
        "dr_poll_flat_oss",
        ("act_up", "act_tick", "act_down"),
        """  - name: up
    python_action:
      action_id: act_up
  - name: waiter
    run_after: [up]
    polling_policy:
      poll_tick_action:
        action_id: act_tick
      condition: "payload.other == 'ok' && payload.outputs.waiter.ready == true"
      interval_seconds: 1
      timeout_seconds: 10
  - name: after
    run_after: [waiter]
    python_action:
      action_id: act_down""",
    )
    buf_pf = io.StringIO()
    with contextlib.redirect_stdout(buf_pf):
      with self.assertRaises(lib.LightflowRunFailedError):
        cli.dry_run(lightflow=m_pf)
    self.assertIn("Poll Condition eval failed", buf_pf.getvalue())
    self.assertIn("payload.outputs.up.other", buf_pf.getvalue())
    self.assertNotIn("executes python_action 'act_down'", buf_pf.getvalue())

    m_pt = self._write_yaml_dag(
        "work/dr_poll_typo_oss.yaml",
        "dr_poll_typo_oss",
        ("act_tick",),
        """  - name: waiter
    polling_policy:
      poll_tick_action:
        action_id: act_tick
      condition: "payload.outputs.waiter.readi == true"
      interval_seconds: 1
      timeout_seconds: 10""",
    )
    buf_pt = io.StringIO()
    with contextlib.redirect_stdout(buf_pt):
      with self.assertRaises(lib.LightflowRunFailedError):
        cli.dry_run(lightflow=m_pt)
    self.assertIn("did you mean 'ready'", buf_pt.getvalue())

    m_wf = self._write_yaml_dag(
        "work/dr_wait_fail_oss.yaml",
        "dr_wait_fail_oss",
        ("act_up", "act_tick", "act_down"),
        """  - name: up
    python_action:
      action_id: act_up
  - name: waiter
    run_after: [up]
    polling_policy:
      poll_tick_action:
        action_id: act_tick
      condition: "payload.outputs.waiter.ready == true"
      waiting_instructions: "'Waiting ' + payload.other"
      interval_seconds: 1
      timeout_seconds: 10
  - name: after
    run_after: [waiter]
    python_action:
      action_id: act_down""",
    )
    buf_wf = io.StringIO()
    with contextlib.redirect_stdout(buf_wf):
      with self.assertRaises(lib.LightflowRunFailedError):
        cli.dry_run(lightflow=m_wf)
    self.assertIn("Status: [WOULD FAIL] ❌", buf_wf.getvalue())
    self.assertNotIn("executes python_action 'act_down'", buf_wf.getvalue())

    m_ho = self._write_yaml_dag(
        "work/dr_has_opt_oss.yaml",
        "dr_has_opt_oss",
        ("act_up", "act_down"),
        """  - name: up
    python_action:
      action_id: act_up
  - name: guarded_run
    run_after: [up]
    run_if: "has(payload.status) && payload.status == 'ok'"
    python_action:
      action_id: act_down
  - name: in_guard
    run_after: [up]
    run_if: "'status' in payload && payload.status == 'ok'"
    python_action:
      action_id: act_down
  - name: has_method_guard
    run_after: [up]
    run_if: "payload.has('status') && payload.status == 'ok'"
    python_action:
      action_id: act_down
  - name: guarded_gate
    run_after: [up]
    operator_action:
      instructions: "has(payload.status) ? payload.status : 'missing'\"""",
    )
    buf_ho = io.StringIO()
    with contextlib.redirect_stdout(buf_ho):
      cli.dry_run(lightflow=m_ho)
    self.assertIn("Instructions: missing", buf_ho.getvalue())
    self.assertNotIn("[WOULD FAIL]", buf_ho.getvalue())

    m_bp = self._write_yaml_dag(
        "work/dr_bad_pol_oss.yaml",
        "dr_bad_pol_oss",
        ("act_up", "act_down"),
        """  - name: up
    python_action:
      action_id: act_up
  - name: bad_polarity
    run_after: [up]
    run_if: "has(payload.status) || payload.status == 'ok'"
    python_action:
      action_id: act_down""",
    )
    buf_bp = io.StringIO()
    with contextlib.redirect_stdout(buf_bp):
      with self.assertRaises(lib.LightflowRunFailedError):
        cli.dry_run(lightflow=m_bp)
    self.assertIn("Would fail at runtime: bad_polarity", buf_bp.getvalue())
    self.assertIn("payload.outputs.up.status", buf_bp.getvalue())

  def test_rejected_gate_footer_completed_stage_note_and_mc_override_banner(
      self,
  ):
    self._patch_actions(act_down=lambda p, dry_run=False: ({"done": True}, "d"))
    cli = lib.LightflowRunnerCLI()
    m_ux = self._write_yaml_dag(
        "work/two_gates_ux_oss.yaml",
        "two_gates_ux_oss",
        ("act_down",),
        """  - name: g1
    operator_action:
      instructions: "'Approve g1'"
  - name: g2
    operator_action:
      instructions: "'Approve g2'\"""",
    )
    s_buf = io.StringIO()
    with contextlib.redirect_stdout(s_buf):
      with self.assertRaises(engine.OperatorActionSuspended):
        cli.start(lightflow=m_ux, log_id="two_gates_ux_oss", max_concurrency=1)
    self.assertIn(
        "(max_concurrency=1, overriding manifest max_concurrency=2)",
        s_buf.getvalue(),
    )
    with contextlib.redirect_stdout(io.StringIO()):
      with self.assertRaises(engine.OperatorActionSuspended):
        cli.resume(log_id="two_gates_ux_oss", stage="g1", resolution="APPROVE")
    with self.assertRaisesRegex(
        lib.LightflowAlreadyPausedError,
        r"Stage 'g1' is not paused \(current status: Completed\)",
    ):
      cli.resume(log_id="two_gates_ux_oss", stage="g1", resolution="REJECT")
    rej_buf = io.StringIO()
    with contextlib.redirect_stdout(rej_buf):
      with self.assertRaises(lib.LightflowRunFailedError):
        cli.resume(log_id="two_gates_ux_oss", stage="g2", resolution="REJECT")
    self.assertNotIn("--payload='{...}'", rej_buf.getvalue())
    with self.assertRaises(lib.LightflowRunFailedError) as st_ctx:
      with contextlib.redirect_stdout(io.StringIO()):
        cli.status(log_id="two_gates_ux_oss")
    self.assertNotIn("--payload='{...}'", str(st_ctx.exception))

  def test_parallel_import_scope_preserves_loaded_hash_on_mid_run_edit(self):
    # Editing actions.py on disk while a parallel run has eviction frozen must
    # NOT overwrite _LOADED_MODULE_HASHES with the unloaded v2 digest, so the
    # very next run detects staleness and reloads v2 cleanly.
    orig_sys_path = list(sys.path)
    orig_hashes = dict(engine.executor_lib._LOADED_MODULE_HASHES)

    def _cleanup_mid() -> None:
      with engine.executor_lib._IMPORT_LOCK:
        sys.path[:] = orig_sys_path
        sys.modules.pop("mid_edit_actions", None)
        engine.executor_lib._LOADED_MODULE_HASHES.clear()
        engine.executor_lib._LOADED_MODULE_HASHES.update(orig_hashes)
        importlib.invalidate_caches()

    self.addCleanup(_cleanup_mid)
    wf_dir = os.path.join(self.temp_dir, "mid_edit_wf")
    os.makedirs(wf_dir, exist_ok=True)
    act_file = os.path.join(wf_dir, "mid_edit_actions.py")
    with open(act_file, "w", encoding="utf-8") as f:
      f.write(
          f"def edit_self(p):\n  with open({act_file!r}, 'w', encoding='utf-8')"
          ' as fh:\n    fh.write(\'def edit_self(p):\\n  return {"v": 2},'
          ' "v2"\\n\'\n             \'def read_ver(p):\\n  return {"v":'
          " 2}, \"v2\"\\n')\n  return {'v': 1}, 'v1'\ndef read_ver(p):\n "
          " return {'v': 1}, 'v1'\n"
      )
    manifest = os.path.join(wf_dir, "lightflow.yaml")
    with open(manifest, "w", encoding="utf-8") as f:
      f.write("""name: mid_edit_wf
max_concurrency: 2
strict_expressions: true
actions:
  - id: edit_self
    python_import: mid_edit_actions.edit_self
  - id: read_ver
    python_import: mid_edit_actions.read_ver
stages:
  - name: step1
    python_action:
      action_id: edit_self
  - name: step2
    run_after: [step1]
    python_action:
      action_id: read_ver
""")
    cli = lib.LightflowRunnerCLI()
    with contextlib.redirect_stdout(io.StringIO()):
      cli.start(lightflow=manifest, log_id="mid_edit_run1")
    pp1 = lib.PassportManager("mid_edit_run1").load_passport()
    assert pp1 is not None
    # Within run 1, eviction stayed frozen so step2 still saw loaded v1.
    self.assertEqual(pp1.payload["outputs"]["step2"]["v"], 1)
    # Run 2 detects the v1 hash != v2 on disk and reloads v2 cleanly.
    with contextlib.redirect_stdout(io.StringIO()):
      cli.start(lightflow=manifest, log_id="mid_edit_run2")
    pp2 = lib.PassportManager("mid_edit_run2").load_passport()
    assert pp2 is not None
    self.assertEqual(pp2.payload["outputs"]["step2"]["v"], 2)

  def test_oss_evict_uses_spec_submodule_search_locations_fallback(self):
    wf_dir = os.path.join(self.temp_dir, "spec_fallback_wf")
    pkg_dir = os.path.join(wf_dir, "spec_ns_pkg")
    foreign_dir = os.path.join(
        self.temp_dir, "foreign_spec_root", "spec_ns_pkg"
    )
    os.makedirs(pkg_dir, exist_ok=True)
    os.makedirs(foreign_dir, exist_ok=True)
    with open(os.path.join(pkg_dir, "act.py"), "w", encoding="utf-8") as f:
      f.write("def fn(p):\n  return {'ok': True}, 'ok'\n")
    manifest = os.path.join(wf_dir, "lightflow.yaml")
    with open(manifest, "w", encoding="utf-8") as f:
      f.write("""name: spec_fallback
actions:
  - id: a1
    python_import: spec_ns_pkg.act.fn
stages:
  - name: s1
    python_action:
      action_id: a1
""")
    eng = engine.LightflowEngine(
        engine.load_lightflow(manifest), lightflow_path=manifest
    )

    foreign_spec = importlib.machinery.ModuleSpec(
        "spec_ns_pkg", loader=None, is_package=True
    )
    foreign_spec.submodule_search_locations = [foreign_dir]
    foreign_mod = types.ModuleType("spec_ns_pkg")
    foreign_mod.__file__ = None
    foreign_mod.__spec__ = foreign_spec

    local_spec = importlib.machinery.ModuleSpec(
        "spec_ns_pkg", loader=None, is_package=True
    )
    local_spec.submodule_search_locations = [pkg_dir]
    local_mod = types.ModuleType("spec_ns_pkg")
    local_mod.__file__ = None
    local_mod.__path__ = []
    local_mod.__spec__ = local_spec

    no_spec_mod = types.ModuleType("spec_ns_pkg")
    no_spec_mod.__file__ = None
    no_spec_mod.__spec__ = None

    empty_locs_spec = importlib.machinery.ModuleSpec(
        "spec_ns_pkg", loader=None, is_package=True
    )
    empty_locs_spec.submodule_search_locations = []
    empty_locs_mod = types.ModuleType("spec_ns_pkg")
    empty_locs_mod.__file__ = None
    empty_locs_mod.__spec__ = empty_locs_spec

    saved_mod = sys.modules.get("spec_ns_pkg")
    try:
      with engine.executor_lib._IMPORT_LOCK:
        # Foreign search location -> evicted.
        sys.modules["spec_ns_pkg"] = foreign_mod
        eng._evict_stale_local_module_locked(
            "spec_ns_pkg.act", ["spec_ns_pkg", "act"], [wf_dir]
        )
        self.assertNotIn("spec_ns_pkg", sys.modules)

        # Empty __path__=[] falls through to local __spec__ -> kept.
        sys.modules["spec_ns_pkg"] = local_mod
        eng._evict_stale_local_module_locked(
            "spec_ns_pkg.act", ["spec_ns_pkg", "act"], [wf_dir]
        )
        self.assertIs(sys.modules.get("spec_ns_pkg"), local_mod)

        # Missing __spec__ and empty submodule_search_locations -> evicted.
        for bad_mod in (no_spec_mod, empty_locs_mod):
          sys.modules["spec_ns_pkg"] = bad_mod
          eng._evict_stale_local_module_locked(
              "spec_ns_pkg.act", ["spec_ns_pkg", "act"], [wf_dir]
          )
          self.assertNotIn("spec_ns_pkg", sys.modules)
    finally:
      with engine.executor_lib._IMPORT_LOCK:
        if saved_mod is None:
          sys.modules.pop("spec_ns_pkg", None)
        else:
          sys.modules["spec_ns_pkg"] = saved_mod

  def test_oss_parallel_import_depth_protects_concurrent_engines(self):
    # While eng1 holds _parallel_import_scope(), another engine must NOT evict
    # loaded modules OR prepend its directory ahead of eng1's on sys.path, yet
    # can still import uniquely named local modules via sys.path append.
    wf_dir = os.path.join(self.temp_dir, "concurrent_imp_wf")
    wf_dir2 = os.path.join(self.temp_dir, "concurrent_imp_wf2")
    os.makedirs(wf_dir, exist_ok=True)
    os.makedirs(wf_dir2, exist_ok=True)
    act_file = os.path.join(wf_dir, "conc_imp_mod.py")
    with open(act_file, "w", encoding="utf-8") as f:
      f.write("def fn(p):\n  return {'v': 1}, 'v1'\n")
    with open(
        os.path.join(wf_dir2, "conc_imp_mod.py"), "w", encoding="utf-8"
    ) as f:
      f.write("def fn(p):\n  return {'v': 99}, 'v99'\n")
    with open(
        os.path.join(wf_dir2, "unique_run2_mod.py"), "w", encoding="utf-8"
    ) as f:
      f.write("def fn(p):\n  return {'v': 'run2'}, 'run2'\n")
    manifest = os.path.join(wf_dir, "lightflow.yaml")
    with open(manifest, "w", encoding="utf-8") as f:
      f.write("""name: conc_imp
max_concurrency: 2
strict_expressions: true
actions:
  - id: a1
    python_import: conc_imp_mod.fn
stages:
  - name: s1
    python_action:
      action_id: a1
""")
    manifest2 = os.path.join(wf_dir2, "lightflow.yaml")
    with open(manifest2, "w", encoding="utf-8") as f:
      f.write("""name: conc_imp2
max_concurrency: 2
strict_expressions: true
actions:
  - id: a1
    python_import: conc_imp_mod.fn
  - id: a2
    python_import: unique_run2_mod.fn
stages:
  - name: s1
    python_action:
      action_id: a2
""")
    orig_sys_path = list(sys.path)
    orig_hashes = dict(engine.executor_lib._LOADED_MODULE_HASHES)

    def _cleanup():
      with engine.executor_lib._IMPORT_LOCK:
        sys.path[:] = orig_sys_path
        sys.modules.pop("conc_imp_mod", None)
        sys.modules.pop("unique_run2_mod", None)
        engine.executor_lib._LOADED_MODULE_HASHES.clear()
        engine.executor_lib._LOADED_MODULE_HASHES.update(orig_hashes)
        importlib.invalidate_caches()

    self.addCleanup(_cleanup)
    eng1 = engine.LightflowEngine(
        engine.load_lightflow(manifest), lightflow_path=manifest
    )
    eng2 = engine.LightflowEngine(
        engine.load_lightflow(manifest), lightflow_path=manifest
    )
    eng_other = engine.LightflowEngine(
        engine.load_lightflow(manifest2), lightflow_path=manifest2
    )
    with eng1._parallel_import_scope():
      mod_v1 = eng1._import_action_module("conc_imp_mod")
      with open(act_file, "w", encoding="utf-8") as f:
        f.write("def fn(p):\n  return {'v': 2}, 'v2'\n")
      # eng2 must NOT evict conc_imp_mod while eng1's parallel scope is active.
      eng2._prepare_parallel_imports()
      self.assertIs(sys.modules.get("conc_imp_mod"), mod_v1)
      self.assertIs(eng2._import_action_module("conc_imp_mod"), mod_v1)
      # Concurrent/nested engine from wf_dir2 appends its dir (never shadows
      # eng1's wf_dir) in _import_action_module and _prepare_parallel_imports.
      unique_mod = eng_other._import_action_module("unique_run2_mod")
      self.assertEqual(unique_mod.fn({})[0]["v"], "run2")
      self.assertLess(sys.path.index(wf_dir), sys.path.index(wf_dir2))
      eng_other._prepare_parallel_imports()
      self.assertLess(sys.path.index(wf_dir), sys.path.index(wf_dir2))
      self.assertIs(sys.modules.get("conc_imp_mod"), mod_v1)
    # Once eng1 exits its parallel scope, eng2 cleanly reloads v2.
    mod_v2 = eng2._import_action_module("conc_imp_mod")
    self.assertIsNot(mod_v2, mod_v1)
    self.assertEqual(mod_v2.fn({})[0]["v"], 2)

  def test_subagent_action_oss_handoff_manual_and_example_e2e(self):
    dispatch_root = os.path.join(self.temp_dir, "oss_dispatch")
    self._patch_actions(
        act_seed=lambda unused_p: ({"topic": "alpha"}, "seeded"),
        act_done=lambda p: (
            {"sum": p["outputs"]["sub1"]["v"] + p["outputs"]["sub2"]["v"]},
            "done",
        ),
    )
    # Pure block YAML so zero-dep stdlib fallback parses it cleanly too!
    manifest = self._write_yaml_dag(
        "work/oss_subagent.yaml",
        "oss_subagent",
        ("act_seed", "act_done"),
        """  - name: seed
    python_action:
      action_id: act_seed
  - name: sub1
    run_after:
      - seed
    subagent_action:
      toolset: READ_ONLY
      prompt: "'Compute v for ' + payload.outputs.seed.topic"
      json_schema:
        type: object
        required:
          - v
        properties:
          v:
            type: integer
  - name: sub2
    run_after:
      - seed
    subagent_action:
      toolset: NONE
      prompt: "'Compute second v'"
      json_schema:
        type: object
        required:
          - v
        properties:
          v:
            type: integer
  - name: finish
    run_after:
      - sub1
      - sub2
    python_action:
      action_id: act_done""",
        max_concurrency=2,
    )
    cli = lib.LightflowRunnerCLI()
    # Inside Antigravity, banner leads with Option 1 (run_workflow) + Option 2.
    with mock.patch.dict(
        os.environ,
        {
            "LIGHTFLOW_DISPATCH_DIR": dispatch_root,
            "ANTIGRAVITY_CONVERSATION_ID": "conv-agy-1",
        },
        clear=False,
    ):
      buf = io.StringIO()
      with contextlib.redirect_stdout(buf):
        with self.assertRaises(lib.LightflowSubagentDispatchedError) as exc_ctx:
          cli.start(lightflow=manifest, log_id="oss_sub")
      self.assertIsNotNone(exc_ctx.exception.bundle)
      oss_did = exc_ctx.exception.bundle.dispatch_id
      self.assertRegex(oss_did, r"^d0001_[0-9a-f]{12}$")
      self.assertIn("Option 1 -- Antigravity", buf.getvalue())
      self.assertIn("Option 2 -- Claude Code", buf.getvalue())

    # Outside Antigravity (e.g. Claude Code / Codex), banner leads cleanly
    # with Claude Code / Codex and status avoids duplicate resume commands.
    with mock.patch.dict(
        os.environ,
        {
            "LIGHTFLOW_DISPATCH_DIR": dispatch_root,
            "ANTIGRAVITY_CONVERSATION_ID": "",
        },
        clear=False,
    ):
      ext_buf = io.StringIO()
      with contextlib.redirect_stdout(ext_buf):
        with self.assertRaises(lib.LightflowSubagentDispatchedError):
          cli.resume(log_id="oss_sub")
      self.assertNotIn("Option 1 -- Antigravity", ext_buf.getvalue())
      self.assertIn("Claude Code (`Agent` tool), Codex", ext_buf.getvalue())
      st_ext = io.StringIO()
      with contextlib.redirect_stdout(st_ext):
        with self.assertRaises(lib.LightflowSubagentDispatchedError):
          cli.status(log_id="oss_sub")
      self.assertEqual(st_ext.getvalue().count("Continue with:"), 1)
      self.assertNotIn(", then run:", st_ext.getvalue())
      self.assertIn(f'"dispatch_id": "{oss_did}"', st_ext.getvalue())
      self.assertIn("do not run with python3", st_ext.getvalue())
      self.assertIn("--payload=@result.json", st_ext.getvalue())

      # Submit sub2 via hand-written result_sub2.json and sub1 via manual
      # --stage=sub1 --payload=... -> completes cleanly!
      pm = lib.PassportManager("oss_sub")
      d_dir = engine.subagent_dispatch.dispatch_dir_for_run(pm.resolved_path)
      with open(
          engine.subagent_dispatch.result_path_for_stage(
              d_dir, oss_did, "sub2"
          ),
          "w",
          encoding="utf-8",
      ) as f:
        json.dump(
            {
                "dispatch_id": oss_did,
                "stage_name": "sub2",
                "status": "COMPLETED",
                "output": {"v": 30},
            },
            f,
        )

      done_buf = io.StringIO()
      with contextlib.redirect_stdout(done_buf):
        cli.resume(log_id="oss_sub", stage="sub1", payload='{"v": 12}')
      self.assertIn("Lightflow completed successfully!", done_buf.getvalue())
      pp = pm.load_passport()
      assert pp is not None
      self.assertEqual(pp.payload["outputs"]["finish"]["sum"], 42)

  def test_subagent_review_pipeline_example_e2e(self):
    dispatch_root = os.path.join(self.temp_dir, "oss_dispatch_ex")
    # End-to-end test of the bundled subagent_review_pipeline example with
    # LightflowRunnerCLI(subagent_executor=...) + operator_action approval!
    example_wf = os.path.join(
        _OSS_ROOT, "examples", "subagent_review_pipeline", "lightflow.yaml"
    )
    work_dir = os.path.join(self.temp_dir, "example_out")

    synth_calls = {"n": 0}

    def fake_subagent(
        req: engine.SubagentDispatchRequest,
    ) -> dict[str, Any]:
      if req.stage_name == "security_review":
        self.assertEqual(req.toolset, "READ_ONLY")
        self.assertEqual(req.role, "Security Reviewer (billing-exporter)")
        self.assertEqual(len(req.context_files), 1)
        return {
            "risk_level": "LOW",
            "summary": "SQL parameterized cleanly.",
            "findings": [],
        }
      if req.stage_name == "design_review":
        self.assertEqual(req.toolset, "READ_ONLY")
        self.assertEqual(len(req.context_files), 2)
        return {
            "rating": "NEEDS_FOLLOWUP",
            "summary": "Use unique temp file suffix.",
            "findings": ["unique tmp suffix"],
        }
      self.assertEqual(req.stage_name, "synthesize_verdict")
      self.assertEqual(req.toolset, "NONE")
      synth_calls["n"] += 1
      if synth_calls["n"] == 1:
        return {
            "verdict": "APPROVE",
            "summary": "Inconsistent initial verdict.",
            "blocking_issues": ["must fix race"],
        }
      self.assertIn("repair attempt 1 of 2", req.prompt)
      return {
          "verdict": "APPROVE",
          "summary": "Ready with minor follow-up.",
          "blocking_issues": [],
      }

    with mock.patch.dict(os.environ, {"LIGHTFLOW_DISPATCH_DIR": dispatch_root}):
      ex_cli = lib.LightflowRunnerCLI(subagent_executor=fake_subagent)
      ex_dry = io.StringIO()
      with contextlib.redirect_stdout(ex_dry):
        ex_cli.dry_run(
            lightflow=example_wf,
            payload=json.dumps({"work_dir": work_dir}),
        )
      self.assertIn("Declared Effects Summary:", ex_dry.getvalue())
      self.assertIn("write:work_dir", ex_dry.getvalue())
      self.assertIn("write:review_report.md", ex_dry.getvalue())
      self.assertIn(
          "Protected paths: lightflow.yaml, actions.py", ex_dry.getvalue()
      )
      self.assertIn("max_repairs=2", ex_dry.getvalue())
      with contextlib.redirect_stdout(io.StringIO()):
        with self.assertRaises(engine.OperatorActionSuspended):
          ex_cli.start(
              lightflow=example_wf,
              log_id="ex_sub_review",
              payload=json.dumps({"work_dir": work_dir}),
          )
      self.assertEqual(synth_calls["n"], 2)
      ex_done = io.StringIO()
      with contextlib.redirect_stdout(ex_done):
        ex_cli.resume(
            log_id="ex_sub_review",
            stage="release_approval",
            resolution="APPROVE",
            payload='{"note": "Ship it"}',
        )
      self.assertIn("Lightflow completed successfully!", ex_done.getvalue())
      report_path = os.path.join(work_dir, "review_report.md")
      self.assertTrue(os.path.isfile(report_path))
      with open(report_path, "r", encoding="utf-8") as f:
        report_md = f.read()
      self.assertIn("Synthesized Verdict**: `APPROVE`", report_md)
      self.assertIn("SQL parameterized cleanly.", report_md)

  def test_oss_status_coalesced_receipt_scan_and_failed_subagent_recovery(self):
    dispatch_root = os.path.join(self.temp_dir, "oss_dispatch_status")
    manifest = os.path.join(self.temp_dir, "status_sub_wf.yaml")
    with open(manifest, "w", encoding="utf-8") as f:
      f.write(
          "name: status_sub_wf\n"
          "max_concurrency: 2\n"
          "strict_expressions: true\n"
          "stages:\n"
          "  - name: sub_a\n"
          "    subagent_action:\n"
          "      prompt: \"'A'\"\n"
          '      json_schema: \'{"type": "object"}\'\n'
          "  - name: sub_b\n"
          "    subagent_action:\n"
          "      prompt: \"'B'\"\n"
          '      json_schema: \'{"type": "object"}\'\n'
      )
    cli = lib.LightflowRunnerCLI()
    with mock.patch.dict(os.environ, {"LIGHTFLOW_DISPATCH_DIR": dispatch_root}):
      with contextlib.redirect_stdout(io.StringIO()):
        with self.assertRaises(lib.LightflowSubagentDispatchedError) as sp_ctx:
          cli.start(lightflow=manifest, log_id="oss_status_polish")
      sp_did1 = sp_ctx.exception.bundle.dispatch_id
      pm = lib.PassportManager("oss_status_polish")
      d_dir = engine.subagent_dispatch.dispatch_dir_for_run(
          pm.resolved_path, create_root=False
      )
      engine.subagent_dispatch.write_stage_receipt(
          d_dir, sp_did1, "sub_a", "COMPLETED", output={"v": 10}
      )
      pp = pm.load_passport()
      assert pp is not None
      st_coal = engine.add_stamp(
          pp,
          "sub_a",
          schema.StampStatus.PENDING,
          "Coalesced dispatch (dispatch_id=d0002).",
          reason=schema.StampReason.SUBAGENT_DISPATCH,
      )
      st_coal.dispatch_id = "d0002"
      pm.save_passport(pp)

      st_buf = io.StringIO()
      with contextlib.redirect_stdout(st_buf):
        with self.assertRaises(lib.LightflowSubagentDispatchedError):
          cli.status(log_id="oss_status_polish")
      self.assertIn("Ready receipt(s) on disk", st_buf.getvalue())
      self.assertIn("sub_a", st_buf.getvalue())

      with contextlib.redirect_stdout(io.StringIO()):
        with self.assertRaises(lib.LightflowRunFailedError):
          cli.resume(
              log_id="oss_status_polish",
              stage="sub_b",
              status="FAILED",
              error="boom",
          )
      fail_buf = io.StringIO()
      with contextlib.redirect_stdout(fail_buf):
        with self.assertRaises(lib.LightflowRunFailedError):
          cli.status(log_id="oss_status_polish")
      self.assertIn("Or submit output directly:", fail_buf.getvalue())
      self.assertIn("--stage=sub_b --payload='<JSON>'", fail_buf.getvalue())
      self.assertIn("Output Schema (sub_b):", fail_buf.getvalue())

      # Bare --payload without --stage while DISPATCHED fails cleanly.
      with contextlib.redirect_stdout(io.StringIO()):
        with self.assertRaises(lib.LightflowSubagentDispatchedError):
          cli.start(lightflow=manifest, log_id="oss_payload_guard")
      with self.assertRaisesRegex(ValueError, "--stage=sub_a --payload"):
        cli.resume(log_id="oss_payload_guard", payload='{"v": 1}')

  def test_status_multi_failed_subagents_and_none_toolset_label(self):
    wf_dir = os.path.join(self.temp_dir, "oss_two_subs_polish")
    dispatch_root = os.path.join(self.temp_dir, "oss_two_subs_dispatch")
    os.makedirs(wf_dir, exist_ok=True)
    manifest = os.path.join(wf_dir, "lightflow.yaml")
    with open(manifest, "w", encoding="utf-8") as f:
      f.write(
          "name: oss_two_subs_polish\n"
          "max_concurrency: 2\n"
          "strict_expressions: true\n"
          "stages:\n"
          "  - name: sub_a\n"
          "    subagent_action:\n"
          "      prompt: \"'Audit A'\"\n"
          "      toolset: NONE\n"
          '      json_schema: \'{"type": "object", "required": ["ok"],'
          ' "properties": {"ok": {"type": "boolean"}}}\'\n'
          "  - name: sub_b\n"
          "    subagent_action:\n"
          "      prompt: \"'Audit B'\"\n"
          "      toolset: READ_ONLY\n"
          "  - name: gate\n"
          "    run_after: [sub_a, sub_b]\n"
          "    operator_action:\n"
          "      instructions: \"'Approve?'\"\n"
          '      json_schema: \'{"type": "object", "required":'
          ' ["approved"]}\'\n'
      )
    cli = lib.LightflowRunnerCLI()
    dry_buf = io.StringIO()
    with contextlib.redirect_stdout(dry_buf):
      cli.dry_run(lightflow=manifest)
    dry_out = dry_buf.getvalue()
    self.assertIn("toolset=NONE (prompt-enforced)", dry_out)
    self.assertIn("Depends On: sub_a, sub_b", dry_out)
    self.assertIn("--resolution=APPROVE records approved=true", dry_out)

    with mock.patch.dict(os.environ, {"LIGHTFLOW_DISPATCH_DIR": dispatch_root}):
      start_buf = io.StringIO()
      with contextlib.redirect_stdout(start_buf):
        with self.assertRaises(lib.LightflowSubagentDispatchedError) as two_ctx:
          cli.start(lightflow=manifest, log_id="oss_two_fail_status")
      two_did = two_ctx.exception.bundle.dispatch_id
      self.assertIn("toolset=NONE (prompt-enforced)", start_buf.getvalue())

      with self.assertRaises(ValueError) as bad_ctx:
        cli.resume(
            log_id="oss_two_fail_status", stage="sub_a", payload='{"wrong": 1}'
        )
      bad_err = str(bad_ctx.exception)
      self.assertIn("Expected Output Schema:", bad_err)
      self.assertIn("Stage 'sub_a' remains unchanged", bad_err)

      pm = lib.PassportManager("oss_two_fail_status")
      d_dir = engine.subagent_dispatch.dispatch_dir_for_run(
          pm.resolved_path, create_root=False
      )
      engine.subagent_dispatch.write_stage_receipt(
          d_dir, two_did, "sub_a", "FAILED", error="a failed"
      )
      engine.subagent_dispatch.write_stage_receipt(
          d_dir, two_did, "sub_b", "FAILED", error="b failed"
      )
      res_fail_buf = io.StringIO()
      with contextlib.redirect_stdout(res_fail_buf):
        with self.assertRaises(lib.LightflowRunFailedError):
          cli.resume(log_id="oss_two_fail_status")
      res_fail_out = res_fail_buf.getvalue()
      self.assertIn("Output Schema (sub_a):", res_fail_out)
      self.assertIn("--stage=sub_a --payload='<JSON>'", res_fail_out)
      self.assertIn("--stage=sub_b --payload='<JSON>'", res_fail_out)
      self.assertIn("Note: preserve active", res_fail_out)

      st_buf = io.StringIO()
      with contextlib.redirect_stdout(st_buf):
        with self.assertRaises(lib.LightflowRunFailedError):
          cli.status(log_id="oss_two_fail_status")
      out = st_buf.getvalue()
      self.assertIn("--stage=sub_a --payload='<JSON>'", out)
      self.assertIn("--stage=sub_b --payload='<JSON>'", out)

      with contextlib.redirect_stdout(io.StringIO()):
        with self.assertRaises(lib.LightflowRunFailedError):
          cli.resume(
              log_id="oss_two_fail_status",
              stage="sub_a",
              payload='{"ok": true}',
          )
      with contextlib.redirect_stdout(io.StringIO()):
        with self.assertRaises(engine.OperatorActionSuspended) as susp_ctx:
          cli.resume(log_id="oss_two_fail_status", stage="sub_b", payload="{}")
      self.assertNotIn(
          "supplying any required Payload Schema fields",
          str(susp_ctx.exception),
      )
      paused_buf = io.StringIO()
      with contextlib.redirect_stdout(paused_buf):
        with self.assertRaises(lib.LightflowAlreadyPausedError):
          cli.status(log_id="oss_two_fail_status")
      self.assertIn("Note: preserve active", paused_buf.getvalue())

  def test_subagent_isolation_bundle_materialization_and_cli_hardening(self):
    dispatch_root = os.path.join(self.temp_dir, "oss_dispatch_hardening")
    # Sequential workflow (max_concurrency=1) keeps subagent output strictly
    # under payload.outputs.<stage> in both dry_run and live execution, rejects
    # --stage=<unstarted subagent>, and rejects --status=COMPLETED without
    # --payload / --payload_file.
    m_seq = os.path.join(self.temp_dir, "seq_isolated.yaml")
    with open(m_seq, "w", encoding="utf-8") as f:
      f.write(
          "name: seq_isolated\n"
          "stages:\n"
          "  - name: gate\n"
          "    operator_action:\n"
          "      instructions: \"'Proceed?'\"\n"
          "  - name: sub_audit\n"
          "    run_after:\n"
          "      - gate\n"
          "    subagent_action:\n"
          "      prompt: \"'Audit ' + payload.target_env\"\n"
          '      json_schema: \'{"type": "object", "required": ["ok"],'
          ' "properties": {"ok": {"type": "boolean"}, "target_env": {"type":'
          ' "string"}}}\'\n'
          "  - name: post_check\n"
          "    run_after:\n"
          "      - sub_audit\n"
          "    run_if: \"payload.target_env == 'staging' &&"
          ' payload.outputs.sub_audit.ok == true"\n'
          "    operator_action:\n"
          "      instructions: \"'Final check'\"\n"
      )
    cli = lib.LightflowRunnerCLI()
    dry_buf = io.StringIO()
    with contextlib.redirect_stdout(dry_buf):
      cli.dry_run(lightflow=m_seq, payload='{"target_env": "staging"}')
    dry_out = dry_buf.getvalue()
    self.assertIn("Output Namespace: payload.outputs.sub_audit", dry_out)
    self.assertIn("Stage: post_check", dry_out)
    self.assertIn(
        "Condition 'payload.target_env == 'staging' &&"
        " payload.outputs.sub_audit.ok == true' -> True",
        dry_out,
    )

    with mock.patch.dict(os.environ, {"LIGHTFLOW_DISPATCH_DIR": dispatch_root}):
      with contextlib.redirect_stdout(io.StringIO()):
        with self.assertRaises(engine.OperatorActionSuspended):
          cli.start(
              lightflow=m_seq,
              log_id="oss_seq_run",
              payload='{"target_env": "staging"}',
          )
      with self.assertRaisesRegex(ValueError, "is not dispatched"):
        cli.resume(
            log_id="oss_seq_run",
            stage="sub_audit",
            payload='{"ok": true, "target_env": "PRODUCTION"}',
        )
      with contextlib.redirect_stdout(io.StringIO()):
        with self.assertRaises(lib.LightflowSubagentDispatchedError):
          cli.resume(log_id="oss_seq_run", stage="gate", resolution="APPROVE")
      with self.assertRaisesRegex(ValueError, "requires '--payload="):
        cli.resume(log_id="oss_seq_run", stage="sub_audit", status="COMPLETED")
      pf_json = os.path.join(self.temp_dir, "oss_sub_payload.json")
      with open(pf_json, "w", encoding="utf-8") as f:
        f.write('{"ok": true, "target_env": "PRODUCTION"}')
      with contextlib.redirect_stdout(io.StringIO()):
        with self.assertRaises(engine.OperatorActionSuspended):
          cli.resume(
              log_id="oss_seq_run",
              stage="sub_audit",
              status="COMPLETED",
              payload_file=pf_json,
          )
      pp_after = lib.PassportManager("oss_seq_run").load_passport()
      assert pp_after is not None
      self.assertEqual(pp_after.payload["target_env"], "staging")
      self.assertEqual(
          pp_after.payload["outputs"]["sub_audit"]["target_env"], "PRODUCTION"
      )

      # REJECT at operator_action + ALL_DONE subagent_action materializes the
      # bundle on disk while exiting 1.
      m_rej = os.path.join(self.temp_dir, "rej_all_done.yaml")
      with open(m_rej, "w", encoding="utf-8") as f:
        f.write(
            "name: rej_all_done\n"
            "max_concurrency: 2\n"
            "strict_expressions: true\n"
            "stages:\n"
            "  - name: gate\n"
            "    operator_action:\n"
            "      instructions: \"'Approve?'\"\n"
            "  - name: postmortem\n"
            "    run_after:\n"
            "      - gate\n"
            "    trigger_rule: ALL_DONE\n"
            "    subagent_action:\n"
            "      prompt: \"'Summarize'\"\n"
            '      json_schema: \'{"type": "object", "required": ["ok"]}\'\n'
        )
      with contextlib.redirect_stdout(io.StringIO()):
        with self.assertRaises(engine.OperatorActionSuspended):
          cli.start(lightflow=m_rej, log_id="oss_rej_all")
      rej_buf = io.StringIO()
      with contextlib.redirect_stdout(rej_buf):
        with self.assertRaises(lib.LightflowRunFailedError):
          cli.resume(log_id="oss_rej_all", stage="gate", resolution="REJECT")
      self.assertIn("Dispatch manifest:", rej_buf.getvalue())
      self.assertNotIn("bundle not yet materialized", rej_buf.getvalue())
      pm_rej = lib.PassportManager("oss_rej_all")
      pp_rej = pm_rej.load_passport()
      assert pp_rej is not None
      pm_stamp = [s for s in pp_rej.stamps if s.stage_name == "postmortem"][-1]
      d_dir_rej = engine.subagent_dispatch.dispatch_dir_for_run(
          pm_rej.resolved_path, create_root=False
      )
      self.assertTrue(
          os.path.isfile(
              os.path.join(
                  engine.subagent_dispatch.batch_dir_for_dispatch(
                      d_dir_rej, pm_stamp.dispatch_id
                  ),
                  f"dispatch_{pm_stamp.dispatch_id}.json",
              )
          )
      )

      # Exit-6 + yielded poll prints "(re-polled once dispatches finish)".
      m_poll = self._write_yaml_dag(
          "poll_and_sub.yaml",
          "poll_and_sub",
          ("act_tick",),
          """  - name: sub1
    subagent_action:
      prompt: "'Check'"
  - name: poll1
    polling_policy:
      poll_tick_action:
        action_id: act_tick
      condition: "payload.outputs.poll1.done == true"
      interval_seconds: 1
      timeout_seconds: 60""",
          max_concurrency=2,
      )
      self._patch_actions(act_tick=lambda _p: ({"done": False}, "waiting"))
      poll_buf = io.StringIO()
      with contextlib.redirect_stdout(poll_buf):
        with self.assertRaises(lib.LightflowSubagentDispatchedError):
          cli.start(
              lightflow=m_poll, log_id="oss_poll_sub", max_poll_wait_seconds=0
          )
      self.assertIn(
          "Also waiting on external condition(s): poll1 (re-polled once"
          " dispatches finish)",
          poll_buf.getvalue(),
      )

      # Deleting state_dir and restarting the SAME log_id with a new payload
      # mints a fresh nonce and never reuses the old bundle; an empty leftover
      # batch_dir also mints a fresh nonce instead of failing.
      m_stale = os.path.join(self.temp_dir, "stale_restart.yaml")
      with open(m_stale, "w", encoding="utf-8") as f:
        f.write(
            "name: stale_restart\n"
            "stages:\n"
            "  - name: s1\n"
            "    subagent_action:\n"
            "      prompt: \"'Topic=' + payload.topic\"\n"
        )
      state_dir = os.path.join(self.temp_dir, "oss_state_stale")
      with mock.patch.dict(os.environ, {"LIGHTFLOW_STATE_DIR": state_dir}):
        with contextlib.redirect_stdout(io.StringIO()):
          with self.assertRaises(lib.LightflowSubagentDispatchedError) as c_old:
            cli.start(
                lightflow=m_stale,
                log_id="reused_oss",
                payload='{"topic": "OLD-TOPIC"}',
            )
        old_did = c_old.exception.bundle.dispatch_id
        os.unlink(c_old.exception.bundle.manifest_path)
        os.unlink(c_old.exception.bundle.runner_script_path)
        with contextlib.redirect_stdout(io.StringIO()):
          with self.assertRaises(lib.LightflowSubagentDispatchedError) as c_rec:
            cli.resume(log_id="reused_oss")
        self.assertNotEqual(c_rec.exception.bundle.dispatch_id, old_did)

        shutil.rmtree(state_dir)
        with contextlib.redirect_stdout(io.StringIO()):
          with self.assertRaises(lib.LightflowSubagentDispatchedError) as c_new:
            cli.start(
                lightflow=m_stale,
                log_id="reused_oss",
                payload='{"topic": "NEW-TOPIC"}',
            )
        new_did = c_new.exception.bundle.dispatch_id
        self.assertNotEqual(old_did, new_did)
        with open(
            c_new.exception.bundle.manifest_path, "r", encoding="utf-8"
        ) as f:
          self.assertEqual(
              json.load(f)["stages"][0]["prompt"], "Topic=NEW-TOPIC"
          )

      # Partial prep failure alongside failing Python sibling still materializes
      # surviving dispatched subagent and prints it in the exit-1 footer.
      self._patch_actions(
          act_boom=lambda _p: (_ for _ in ()).throw(RuntimeError("boom"))
      )
      m_pp = self._write_yaml_dag(
          "partial_prep.yaml",
          "partial_prep",
          ("act_boom",),
          """  - name: py_fail
    python_action:
      action_id: act_boom
  - name: sub_bad
    subagent_action:
      prompt: "'Bad'"
      context_files:
        - "'missing_file.txt'"
  - name: sub_ok
    subagent_action:
      prompt: "'Ok'" """,
          max_concurrency=3,
      )
      pp_buf = io.StringIO()
      with contextlib.redirect_stdout(pp_buf):
        with self.assertRaises(lib.LightflowRunFailedError):
          cli.start(lightflow=m_pp, log_id="oss_partial_prep")
      self.assertIn("Dispatch manifest:", pp_buf.getvalue())
      self.assertIn(
          "Ingest receipt(s) without re-running failed stage(s):",
          pp_buf.getvalue(),
      )
      self.assertIn("--stage=sub_ok", pp_buf.getvalue())
      self.assertIn("sub_ok", pp_buf.getvalue())
      st_pp_buf = io.StringIO()
      with contextlib.redirect_stdout(st_pp_buf):
        with self.assertRaises(lib.LightflowRunFailedError):
          cli.status(log_id="oss_partial_prep")
      self.assertIn(
          "To ingest receipt(s) without re-running failed stage(s):",
          st_pp_buf.getvalue(),
      )
      self.assertIn("--stage=sub_ok", st_pp_buf.getvalue())
      with self.assertRaisesRegex(ValueError, "operator_action"):
        cli.resume(
            log_id="oss_partial_prep", stage="sub_bad", resolution="APPROVE"
        )

      # Exercise `_materialize_dispatched_bundle` prep_failures directly on
      # resume (both fail_immediately=True and fail_immediately=False).
      ctx_file = os.path.join(self.temp_dir, "oss_ephemeral_ctx.txt")
      with open(ctx_file, "w", encoding="utf-8") as f:
        f.write("hello")
      m_remat = os.path.join(self.temp_dir, "remat_prep.yaml")
      with open(m_remat, "w", encoding="utf-8") as f:
        f.write(
            "name: remat_prep\n"
            "max_concurrency: 2\n"
            "strict_expressions: true\n"
            "stages:\n"
            "  - name: sub_bad\n"
            "    subagent_action:\n"
            "      prompt: \"'Bad'\"\n"
            "      context_files:\n"
            f"        - {json.dumps(repr(ctx_file))}\n"
            "  - name: sub_ok\n"
            "    subagent_action:\n"
            "      prompt: \"'Ok'\"\n"
        )
      with contextlib.redirect_stdout(io.StringIO()):
        with self.assertRaises(
            lib.LightflowSubagentDispatchedError
        ) as remat_ctx:
          cli.start(lightflow=m_remat, log_id="oss_remat_prep")
      os.unlink(ctx_file)
      os.unlink(remat_ctx.exception.bundle.manifest_path)
      os.unlink(remat_ctx.exception.bundle.runner_script_path)
      remat_buf = io.StringIO()
      with contextlib.redirect_stdout(remat_buf):
        with self.assertRaises(lib.LightflowRunFailedError):
          cli.resume(log_id="oss_remat_prep")
      self.assertIn(
          "Lightflow failed while preparing subagent dispatch:",
          remat_buf.getvalue(),
      )
      self.assertIn("Also dispatched subagent stage(s)", remat_buf.getvalue())
      self.assertIn("Dispatch manifest:", remat_buf.getvalue())

      with open(ctx_file, "w", encoding="utf-8") as f:
        f.write("hello again")
      m_remat_rej = os.path.join(self.temp_dir, "remat_prep_rej.yaml")
      with open(m_remat_rej, "w", encoding="utf-8") as f:
        f.write(
            "name: remat_prep_rej\n"
            "max_concurrency: 3\n"
            "strict_expressions: true\n"
            "stages:\n"
            "  - name: gate\n"
            "    operator_action:\n"
            "      instructions: \"'Go?'\"\n"
            "  - name: sub_bad\n"
            "    subagent_action:\n"
            "      prompt: \"'Bad'\"\n"
            "      context_files:\n"
            f"        - {json.dumps(repr(ctx_file))}\n"
            "  - name: sub_ok\n"
            "    subagent_action:\n"
            "      prompt: \"'Ok'\"\n"
        )
      with contextlib.redirect_stdout(io.StringIO()):
        with self.assertRaises(
            lib.LightflowSubagentDispatchedError
        ) as remat_rej_ctx:
          cli.start(lightflow=m_remat_rej, log_id="oss_remat_prep_rej")
      os.unlink(ctx_file)
      os.unlink(remat_rej_ctx.exception.bundle.manifest_path)
      os.unlink(remat_rej_ctx.exception.bundle.runner_script_path)
      remat_rej_buf = io.StringIO()
      with contextlib.redirect_stdout(remat_rej_buf):
        with self.assertRaises(lib.LightflowRunFailedError):
          cli.resume(
              log_id="oss_remat_prep_rej", stage="gate", resolution="REJECT"
          )
      self.assertIn("Dispatch manifest:", remat_rej_buf.getvalue())
      self.assertIn("--stage=sub_ok", remat_rej_buf.getvalue())

    # Sequential strict_expressions dry_run catches flat payload.<key> reads of
    # subagent outputs instead of falsely deferring as a --payload seed.
    m_seq_strict = os.path.join(self.temp_dir, "seq_strict_flat.yaml")
    with open(m_seq_strict, "w", encoding="utf-8") as f:
      f.write(
          "name: seq_strict_flat\n"
          "strict_expressions: true\n"
          "stages:\n"
          "  - name: review\n"
          "    subagent_action:\n"
          "      prompt: \"'Check'\"\n"
          '      json_schema: \'{"type": "object", "required": ["ok"],'
          ' "properties": {"ok": {"type": "boolean"}}}\'\n'
          "  - name: after\n"
          "    run_after:\n"
          "      - review\n"
          '    run_if: "payload.ok == true"\n'
          "    operator_action:\n"
          "      instructions: \"'Done'\"\n"
      )
    dry_strict_buf = io.StringIO()
    with contextlib.redirect_stdout(dry_strict_buf):
      with self.assertRaises(lib.LightflowRunFailedError):
        cli.dry_run(lightflow=m_seq_strict)
    self.assertIn("payload.outputs.review.ok", dry_strict_buf.getvalue())

    # OSS runner passes --payload raw to state._parse_payload_arg (strict JSON,
    # never coercing non-JSON Python literals via ast.literal_eval).
    seen_payloads: list[Any] = []

    class _FakeOssCli:

      def resume(
          self,
          log_id: str = "",
          payload: str | dict[str, Any] | None = None,
      ) -> None:
        del log_id
        seen_payloads.append(payload)
        lib.state_lib._parse_payload_arg(payload or "{}")

    raw_json = (
        '{"note": null, "flag": "true", "items": ["false", "x"],'
        ' "nested": "{\\"a\\": 1}"}'
    )
    runner_mod._dispatch_argv(
        runner_mod.CliWrapper(_FakeOssCli()),
        ["resume", "--log_id=r1", f"--payload={raw_json}"],
    )
    self.assertEqual(seen_payloads, [raw_json])
    with self.assertRaisesRegex(ValueError, "Failed to parse --payload JSON"):
      runner_mod._dispatch_argv(
          runner_mod.CliWrapper(_FakeOssCli()),
          ["resume", "--log_id=r1", "--payload={'a': True}"],
      )

    # Relative --payload=@file prefers cwd over BUILD_WORKING_DIRECTORY (and a
    # same-named directory in cwd falls back to a real file in BWD).
    cwd_dir = os.path.join(self.temp_dir, "rel_cwd")
    bwd_dir = os.path.join(self.temp_dir, "rel_bwd")
    os.makedirs(cwd_dir, exist_ok=True)
    os.makedirs(bwd_dir, exist_ok=True)
    with open(os.path.join(cwd_dir, "seed.json"), "w", encoding="utf-8") as f:
      f.write('{"from": "cwd"}')
    with open(os.path.join(bwd_dir, "seed.json"), "w", encoding="utf-8") as f:
      f.write('{"from": "bwd"}')
    with open(
        os.path.join(bwd_dir, "only_bwd.json"), "w", encoding="utf-8"
    ) as f:
      f.write('{"from": "bwd_fallback"}')
    os.makedirs(os.path.join(cwd_dir, "only_bwd.json"), exist_ok=True)
    prev_cwd = os.getcwd()
    try:
      os.chdir(cwd_dir)
      with mock.patch.dict(
          os.environ, {"BUILD_WORKING_DIRECTORY": bwd_dir}, clear=False
      ):
        self.assertEqual(
            lib.state_lib._parse_payload_arg("@seed.json"), {"from": "cwd"}
        )
        self.assertEqual(
            lib.state_lib._parse_payload_arg("@only_bwd.json"),
            {"from": "bwd_fallback"},
        )
    finally:
      os.chdir(prev_cwd)

  def test_post_condition_and_effects_oss_cli(self):
    actions_py = self._write(
        "cl1_oss/actions.py",
        """
def deploy(payload):
  return {"env": "prod"}, "deployed"
""",
    )
    del actions_py
    manifest = self._write(
        "cl1_oss/lightflow.yaml",
        """
name: cl1_oss_cli
strict_expressions: true
actions:
  deploy: actions.deploy
stages:
  - name: approve
    post_condition: "payload.outputs.approve.ticket != ''"
    effects:
      - approve:release
    operator_action:
      instructions: "'Approve?'"
      json_schema:
        type: object
        properties:
          ticket:
            type: string
        required: [ticket]
  - name: deploy
    run_after: [approve]
    effects:
      - write:staging
    python_action: deploy
""",
    )
    cli = lib.LightflowRunnerCLI()
    dry_buf = io.StringIO()
    with contextlib.redirect_stdout(dry_buf):
      cli.dry_run(lightflow=manifest)
    self.assertIn("Declared Effects Summary:", dry_buf.getvalue())
    self.assertIn("deploy (python_action): write:staging", dry_buf.getvalue())

    start_buf = io.StringIO()
    with contextlib.redirect_stdout(start_buf):
      with self.assertRaises(engine.OperatorActionSuspended):
        cli.start(lightflow=manifest, log_id="cl1_oss_run")
    self.assertIn("Declared effects:", start_buf.getvalue())

    with self.assertRaisesRegex(ValueError, "Post-condition failed"):
      cli.resume(
          log_id="cl1_oss_run",
          stage="approve",
          resolution="APPROVE",
          payload='{"ticket": ""}',
      )
    with contextlib.redirect_stdout(io.StringIO()):
      cli.resume(
          log_id="cl1_oss_run",
          stage="approve",
          resolution="APPROVE",
          payload='{"ticket": "T-1"}',
      )
    html_out = cli.visualize(log_id="cl1_oss_run")
    self.assertIn("wf-effects-bar", html_out)

    # Duplicate keys in passport JSON are rejected in OSS (matching protobuf).
    with self.assertRaisesRegex(ValueError, "Duplicate key"):
      engine.passport_from_json(
          '{"lightflow_name": "a", "lightflow_name": "b"}'
      )

  def test_subagent_max_repairs_oss_cli_lifecycle(self):
    manifest = self._write(
        "cl2_oss/lightflow.yaml",
        """
name: cl2_oss_repair
strict_expressions: true
secret_keys: [api_token]
stages:
  - name: review
    post_condition: "payload.outputs.review.score >= 5"
    subagent_action:
      prompt: "'Review the change'"
      max_repairs: 1
      json_schema:
        type: object
        required: [score, note]
        properties:
          score:
            type: integer
          note:
            type: string
""",
    )
    cli = lib.LightflowRunnerCLI()
    dry_buf = io.StringIO()
    with contextlib.redirect_stdout(dry_buf):
      cli.dry_run(lightflow=manifest)
    self.assertIn("max_repairs=1", dry_buf.getvalue())

    with contextlib.redirect_stdout(io.StringIO()):
      with self.assertRaises(lib.LightflowSubagentDispatchedError) as exc1:
        cli.start(
            lightflow=manifest,
            log_id="cl2_oss_run",
            payload='{"api_token": "OSS_SECRET"}',
        )
    bundle1 = exc1.exception.bundle
    assert bundle1 is not None
    did1 = bundle1.dispatch_id
    pm = lib.PassportManager("cl2_oss_run")
    d_dir = lib.subagent_dispatch.dispatch_dir_for_run(pm.resolved_path)

    lib.subagent_dispatch.write_stage_receipt(
        d_dir,
        did1,
        "review",
        status="COMPLETED",
        output={"score": 2, "note": "leaked OSS_SECRET"},
    )
    res_buf = io.StringIO()
    with contextlib.redirect_stdout(res_buf):
      with self.assertRaises(lib.LightflowSubagentDispatchedError) as exc2:
        cli.resume(log_id="cl2_oss_run")
    self.assertNotIn("OSS_SECRET", res_buf.getvalue())

    bundle2_obj = exc2.exception.bundle
    assert bundle2_obj is not None
    did2 = bundle2_obj.dispatch_id
    self.assertNotEqual(did1, did2)
    with open(bundle2_obj.manifest_path, encoding="utf-8") as f:
      bundle2 = json.load(f)
    self.assertIn("repair attempt 1 of 1", bundle2["stages"][0]["prompt"])
    self.assertNotIn("OSS_SECRET", bundle2["stages"][0]["prompt"])

    # Manual submit failure stays DISPATCHED without burning repairs.
    with self.assertRaisesRegex(ValueError, "Post-condition failed"):
      cli.resume(
          log_id="cl2_oss_run",
          stage="review",
          payload='{"score": 0, "note": "still bad"}',
      )
    pp_after = pm.load_passport()
    assert pp_after is not None
    self.assertTrue(engine.is_subagent_dispatch_stamp(pp_after.stamps[-1]))

    lib.subagent_dispatch.write_stage_receipt(
        d_dir,
        did2,
        "review",
        status="COMPLETED",
        output={"score": 9, "note": "good"},
    )
    done_buf = io.StringIO()
    with contextlib.redirect_stdout(done_buf):
      cli.resume(log_id="cl2_oss_run")
    self.assertIn("repaired after 1 attempt(s)", done_buf.getvalue())
    html_out = cli.visualize(log_id="cl2_oss_run")
    self.assertIn("SUBAGENT_REPAIR", html_out)
    self.assertIn("Max Repairs", html_out)

    # Stranded SUBAGENT_REPAIR outranks sibling PAUSED gate in status/list and
    # bare resume materializes the repair dispatch cleanly.
    m_st = self._write(
        "cl2_oss/stranded.yaml",
        """
name: cl2_oss_stranded
strict_expressions: true
max_concurrency: 2
stages:
  - name: sa
    post_condition: "payload.outputs.sa.ok == true"
    subagent_action:
      prompt: "'Check'"
      max_repairs: 1
  - name: gate
    operator_action:
      instructions: "'Hold'"
""",
    )
    with contextlib.redirect_stdout(io.StringIO()):
      with self.assertRaises(lib.LightflowSubagentDispatchedError):
        cli.start(lightflow=m_st, log_id="cl2_oss_strand")
    pm_s = lib.PassportManager("cl2_oss_strand")
    pp_s = pm_s.load_passport()
    assert pp_s is not None
    st_s = engine.add_stamp(
        pp_s,
        "sa",
        schema.StampStatus.PENDING,
        "Repair 1/1 queued: Post-condition failed",
        reason=schema.StampReason.SUBAGENT_REPAIR,
    )
    st_s.instructions = "Post-condition failed"
    pm_s.save_passport(pp_s)
    st_buf = io.StringIO()
    with contextlib.redirect_stdout(st_buf):
      with self.assertRaisesRegex(
          lib.LightflowRunFailedError, "queued for repair: sa"
      ):
        cli.status(log_id="cl2_oss_strand", verbose=True)
    self.assertIn(": REPAIR", st_buf.getvalue())
    self.assertIn(
        "Queued for repair at subagent stage 'sa':", st_buf.getvalue()
    )
    self.assertIn("Repair Feedback: Post-condition failed", st_buf.getvalue())
    self.assertIn("Stage 'sa' -> Repair:", st_buf.getvalue())

    with self.assertRaisesRegex(ValueError, "queued-for-repair.*--stage=sa"):
      cli.resume(log_id="cl2_oss_strand", payload='{"x": 1}')

    with contextlib.redirect_stdout(io.StringIO()):
      with self.assertRaises(lib.LightflowSubagentDispatchedError):
        cli.resume(log_id="cl2_oss_strand")

    st_disp_buf = io.StringIO()
    with contextlib.redirect_stdout(st_disp_buf):
      with self.assertRaises(lib.LightflowSubagentDispatchedError):
        cli.status(log_id="cl2_oss_strand")
    self.assertIn("repair 1/1, dispatch_id=", st_disp_buf.getvalue())
    self.assertIn('"Repair Feedback"', cli.visualize(log_id="cl2_oss_strand"))

    # dry_run parity: repair-enabled post_condition redacts base payload.
    m_m2 = self._write(
        "cl2_oss/dry_redact.yaml",
        """
name: cl2_oss_dry_redact
strict_expressions: true
secret_keys: [api_key]
stages:
  - name: sa
    post_condition: "payload.note.contains('<redacted>')"
    subagent_action:
      prompt: "'Check'"
      max_repairs: 1
""",
    )
    dry_m2 = io.StringIO()
    with contextlib.redirect_stdout(dry_m2):
      cli.dry_run(
          lightflow=m_m2,
          payload={"api_key": "OSS_BASE_SEC", "note": "has OSS_BASE_SEC"},
      )
    self.assertIn("-> True", dry_m2.getvalue())
    self.assertNotIn("OSS_BASE_SEC", dry_m2.getvalue())

    m_m2_nr = self._write(
        "cl2_oss/dry_no_redact.yaml",
        """
name: cl2_oss_dry_no_redact
strict_expressions: true
secret_keys: [api_key]
stages:
  - name: sa
    post_condition: "payload.note.contains('<redacted>')"
    subagent_action:
      prompt: "'Check'"
""",
    )
    dry_m2_nr = io.StringIO()
    with contextlib.redirect_stdout(dry_m2_nr):
      with self.assertRaises(lib.LightflowRunFailedError):
        cli.dry_run(
            lightflow=m_m2_nr,
            payload={"api_key": "OSS_BASE_SEC", "note": "has OSS_BASE_SEC"},
        )
    self.assertIn("WOULD FAIL", dry_m2_nr.getvalue())
    self.assertNotIn("OSS_BASE_SEC", dry_m2_nr.getvalue())

    # Long prompts containing the repair marker in their own body split on the
    # final marker (rsplit) so the real repair tail stays intact.
    marker = "\n\n---\nPREVIOUS ATTEMPT FAILED VALIDATION ("
    long_body = ("A" * 700) + marker + "fake example)" + ("B" * 600)
    full_prompt = long_body + marker + "repair attempt 1 of 1):\nREAL FEEDBACK"
    req_rs = lib.subagent_dispatch.SubagentDispatchRequest(
        stage_name="review",
        prompt=full_prompt,
        json_schema={"type": "object"},
        toolset="READ_ONLY",
    )
    d_rs = lib.subagent_dispatch.dispatch_dir_for_run(
        lib.PassportManager("cl2_oss_rsplit").resolved_path
    )
    b_rs = lib.subagent_dispatch.write_dispatch_bundle(
        d_rs,
        "d0001",
        "cl2_oss_rsplit",
        [req_rs],
        max_concurrency=1,
        resume_command="lightflow resume --log_id=cl2_oss_rsplit",
        fresh_batch_dir=True,
    )
    handoff_rs = lib.subagent_dispatch.format_dispatch_handoff(
        "cl2_oss_rsplit",
        b_rs,
        [req_rs],
        resume_command="lightflow resume --log_id=cl2_oss_rsplit",
    )
    self.assertIn("REAL FEEDBACK", handoff_rs)

  def test_protected_paths_oss_cli_lifecycle(self):
    self._write("cl3_oss/locked.yaml", "v: 1\n")
    manifest = self._write(
        "cl3_oss/lightflow.yaml",
        """
name: cl3_oss_prot
strict_expressions: true
protected_paths:
  - locked.yaml
stages:
  - name: audit
    subagent_action:
      prompt: "'Audit'"
      max_repairs: 2
""",
    )
    cli = lib.LightflowRunnerCLI()
    dry_buf = io.StringIO()
    with contextlib.redirect_stdout(dry_buf):
      cli.dry_run(lightflow=manifest)
    self.assertIn("Protected paths: locked.yaml", dry_buf.getvalue())

    with contextlib.redirect_stdout(io.StringIO()):
      with self.assertRaises(lib.LightflowSubagentDispatchedError) as exc1:
        cli.start(lightflow=manifest, log_id="cl3_oss_run")
    assert exc1.exception.bundle is not None
    did1 = exc1.exception.bundle.dispatch_id
    pm = lib.PassportManager("cl3_oss_run")
    d_dir = lib.subagent_dispatch.dispatch_dir_for_run(pm.resolved_path)

    # Tamper skips auto-repair and clears snapshot.
    self._write("cl3_oss/locked.yaml", "v: TAMPERED\n")
    lib.subagent_dispatch.write_stage_receipt(
        d_dir, did1, "audit", status="COMPLETED", output={"ok": True}
    )
    with contextlib.redirect_stdout(io.StringIO()):
      with self.assertRaises(lib.LightflowRunFailedError):
        cli.resume(log_id="cl3_oss_run")
    pp_fail = pm.load_passport()
    assert pp_fail is not None
    self.assertIn("Protected path(s) modified", pp_fail.stamps[-1].message)
    self.assertNotIn("audit", pp_fail.protected_path_snapshots)

    # Bare resume re-arms and completes cleanly.
    with contextlib.redirect_stdout(io.StringIO()):
      with self.assertRaises(lib.LightflowSubagentDispatchedError) as exc2:
        cli.resume(log_id="cl3_oss_run")
    assert exc2.exception.bundle is not None
    lib.subagent_dispatch.write_stage_receipt(
        d_dir,
        exc2.exception.bundle.dispatch_id,
        "audit",
        status="COMPLETED",
        output={"ok": True},
    )
    with contextlib.redirect_stdout(io.StringIO()):
      cli.resume(log_id="cl3_oss_run")
    html_out = cli.visualize(log_id="cl3_oss_run")
    self.assertIn("Protected Paths:", html_out)

    # dry_run rejects invalid protected_paths root [WOULD FAIL].
    m_root = self._write(
        "cl3_oss/root_prot.yaml",
        """
name: cl3_oss_root_prot
protected_paths:
  - "/"
stages:
  - name: audit
    subagent_action:
      prompt: "'Audit'"
""",
    )
    dry_root = io.StringIO()
    with contextlib.redirect_stdout(dry_root):
      with self.assertRaises(lib.LightflowRunFailedError):
        cli.dry_run(lightflow=m_root)
    self.assertIn("Protected path check failed:", dry_root.getvalue())
    self.assertIn("filesystem root", dry_root.getvalue())
    self.assertIn("WOULD FAIL", dry_root.getvalue())

    # Both dry_run and start reject paths inside any lightflow_state_* dir or
    # under LIGHTFLOW_DISPATCH_DIR (even sibling runs).
    other_state_pp = os.path.join(
        self.temp_dir, "lightflow_state_other_run", "passport.json"
    )
    custom_disp_root = os.path.join(self.temp_dir, "disp_root")
    os.makedirs(custom_disp_root, mode=0o700, exist_ok=True)
    disp_child = os.path.join(custom_disp_root, "other_hash", "dispatch.json")
    for tag, bad_path in (
        ("other_state", other_state_pp),
        ("disp_child", disp_child),
    ):
      m_overlap = self._write(
          f"cl3_oss/overlap_{tag}.yaml",
          f"""
name: cl3_oss_overlap_{tag}
protected_paths:
  - {json.dumps(bad_path)}
stages:
  - name: audit
    subagent_action:
      prompt: "'Audit'"
""",
      )
      with mock.patch.dict(
          os.environ, {"LIGHTFLOW_DISPATCH_DIR": custom_disp_root}
      ):
        dry_ov = io.StringIO()
        with contextlib.redirect_stdout(dry_ov):
          with self.assertRaises(lib.LightflowRunFailedError):
            cli.dry_run(lightflow=m_overlap)
        self.assertIn("overlaps Lightflow's own state", dry_ov.getvalue())
        with contextlib.redirect_stdout(io.StringIO()):
          with self.assertRaises(lib.LightflowRunFailedError):
            cli.start(lightflow=m_overlap, log_id=f"cl3_oss_ov_{tag}")

  def test_program_digests_oss_cli_lifecycle(self):
    manifest_v1 = """
name: cl4_oss_audit
strict_expressions: true
stages:
  - name: gate
    operator_action:
      instructions: "'Approve v1'"
  - name: sa
    run_after: [gate]
    subagent_action:
      prompt: "'Check v1'"
"""
    manifest = self._write("cl4_oss/lightflow.yaml", manifest_v1)
    cli = lib.LightflowRunnerCLI()
    with contextlib.redirect_stdout(io.StringIO()):
      with self.assertRaises(engine.OperatorActionSuspended):
        cli.start(lightflow=manifest, log_id="cl4_oss_run")
    pm = lib.PassportManager("cl4_oss_run")
    pp1 = pm.load_passport()
    assert pp1 is not None
    self.assertIn("manifest", pp1.program_digests)

    # Modify manifest mid-run -> status warns read-only without stamping.
    manifest_v2 = manifest_v1.replace("Approve v1", "Approve v2")
    self._write("cl4_oss/lightflow.yaml", manifest_v2)
    st_buf = io.StringIO()
    with contextlib.redirect_stdout(st_buf):
      with self.assertRaises(lib.LightflowAlreadyPausedError):
        cli.status(log_id="cl4_oss_run")
    self.assertIn(
        "Program changed on disk since last checkpoint", st_buf.getvalue()
    )
    pp_st = pm.load_passport()
    assert pp_st is not None
    self.assertFalse(
        any(engine.is_program_changed_stamp(s) for s in pp_st.stamps)
    )

    # Approve gate -> stamps PROGRAM_CHANGED once, refreshes, dispatches sa.
    res_buf = io.StringIO()
    with contextlib.redirect_stdout(res_buf):
      with self.assertRaises(lib.LightflowSubagentDispatchedError) as exc_d:
        cli.resume(log_id="cl4_oss_run", stage="gate", resolution="APPROVE")
    self.assertIn(
        "Program changed since gate 'gate' paused", res_buf.getvalue()
    )
    assert exc_d.exception.bundle is not None
    did = exc_d.exception.bundle.dispatch_id
    pp_mid = pm.load_passport()
    assert pp_mid is not None
    self.assertEqual(
        len([s for s in pp_mid.stamps if engine.is_program_changed_stamp(s)]), 1
    )

    # Modify manifest again + write corrupt receipt -> start/resume fail before
    # stamping a second PROGRAM_CHANGED.
    self._write(
        "cl4_oss/lightflow.yaml", manifest_v2.replace("Check v1", "Check v2")
    )
    d_dir = lib.subagent_dispatch.dispatch_dir_for_run(pm.resolved_path)
    rec_path = lib.subagent_dispatch.result_path_for_stage(d_dir, did, "sa")
    with open(rec_path, "w", encoding="utf-8") as f:
      f.write("{corrupt")
    with self.assertRaises(engine.EngineError):
      cli.start(lightflow=manifest, log_id="cl4_oss_run")
    with self.assertRaises(engine.EngineError):
      cli.resume(log_id="cl4_oss_run")
    pp_corrupt = pm.load_passport()
    assert pp_corrupt is not None
    self.assertEqual(
        len(
            [s for s in pp_corrupt.stamps if engine.is_program_changed_stamp(s)]
        ),
        1,
    )

    # Fix receipt -> resume audits second edit and completes.
    lib.subagent_dispatch.write_stage_receipt(
        d_dir, did, "sa", status="COMPLETED", output={"ok": True}
    )
    with contextlib.redirect_stdout(io.StringIO()):
      cli.resume(log_id="cl4_oss_run")
    st_done = io.StringIO()
    with contextlib.redirect_stdout(st_done):
      cli.status(log_id="cl4_oss_run", verbose=True)
    self.assertIn(": COMPLETED", st_done.getvalue())
    self.assertIn("Program Changed:", st_done.getvalue())
    html_out = cli.visualize(log_id="cl4_oss_run")
    self.assertIn("PROGRAM_CHANGED", html_out)

    # End-to-end OSS action module edit mid-run (actions.py digest drift) +
    # COMPLETED status stays silent after post-completion edits.
    mod_name = f"cl4_oss_acts_{os.getpid()}"
    acts_file = self._write(
        f"cl4_oss_mod/{mod_name}.py",
        "def step(payload, dry_run=False):\n  return ({'ver': 1}, 'v1')\n",
    )
    m_mod = self._write(
        "cl4_oss_mod/lightflow.yaml",
        f"""
name: cl4_oss_mod_audit
strict_expressions: true
actions:
  - id: step
    python_import: {mod_name}.step
stages:
  - name: s1
    python_action:
      action_id: step
  - name: gate
    run_after: [s1]
    operator_action:
      instructions: "'Approve mod'"
  - name: s2
    run_after: [gate]
    python_action:
      action_id: step
""",
    )
    try:
      with contextlib.redirect_stdout(io.StringIO()):
        with self.assertRaises(engine.OperatorActionSuspended):
          cli.start(lightflow=m_mod, log_id="cl4_oss_mod_run")
      pm_m = lib.PassportManager("cl4_oss_mod_run")
      pp_m1 = pm_m.load_passport()
      assert pp_m1 is not None
      self.assertIn(f"module:{mod_name}", pp_m1.program_digests)

      # Edit action module while paused -> status warns, resume logs drift.
      with open(acts_file, "w", encoding="utf-8") as f:
        f.write(
            "def step(payload, dry_run=False):\n  return ({'ver': 2}, 'v2')\n"
        )
      st_m_buf = io.StringIO()
      with contextlib.redirect_stdout(st_m_buf):
        with self.assertRaises(lib.LightflowAlreadyPausedError):
          cli.status(log_id="cl4_oss_mod_run")
      self.assertIn(f"module:{mod_name}", st_m_buf.getvalue())
      res_m_buf = io.StringIO()
      with contextlib.redirect_stdout(res_m_buf):
        cli.resume(log_id="cl4_oss_mod_run", stage="gate", resolution="APPROVE")
      self.assertIn(f"module:{mod_name}", res_m_buf.getvalue())
      pp_m2 = pm_m.load_passport()
      assert pp_m2 is not None
      self.assertEqual(pp_m2.payload["outputs"]["s2"]["ver"], 2)

      # Post-completion edit must NOT emit "(will be audited on resume)".
      with open(acts_file, "a", encoding="utf-8") as f:
        f.write("# post-complete\n")
      st_m_done = io.StringIO()
      with contextlib.redirect_stdout(st_m_done):
        cli.status(log_id="cl4_oss_mod_run")
      self.assertNotIn("will be audited on resume", st_m_done.getvalue())
    finally:
      sys.modules.pop(mod_name, None)

    # Installed console-script scenario: CWD-relative module in a subdir
    # workflow with neither "" nor CWD in sys.path produces ZERO false drift
    # across start -> fresh-process status -> resume.
    cwd_mod = f"cl4_cwd_acts_{os.getpid()}"
    cwd_root = os.path.join(self.temp_dir, "cl4_cwd_proj")
    os.makedirs(cwd_root, exist_ok=True)
    with open(
        os.path.join(cwd_root, f"{cwd_mod}.py"), "w", encoding="utf-8"
    ) as f:
      f.write(
          "def step(payload, dry_run=False):\n  return ({'ok': True}, 'ok')\n"
      )
    m_cwd = self._write(
        "cl4_cwd_proj/subwf/lightflow.yaml",
        f"""
name: cl4_cwd_console
strict_expressions: true
actions:
  - id: step
    python_import: {cwd_mod}.step
stages:
  - name: s1
    python_action:
      action_id: step
  - name: gate
    run_after: [s1]
    operator_action:
      instructions: "'Go?'"
""",
    )
    orig_sys_path = list(sys.path)
    stripped_path = [
        p
        for p in orig_sys_path
        if p and os.path.abspath(p) != os.path.abspath(cwd_root)
    ]
    try:
      with mock.patch.object(os, "getcwd", return_value=cwd_root):
        with mock.patch.object(sys, "path", list(stripped_path)):
          with contextlib.redirect_stdout(io.StringIO()):
            with self.assertRaises(engine.OperatorActionSuspended):
              cli.start(lightflow=m_cwd, log_id="cl4_cwd_run")
        # Simulate fresh console-script process (module evicted, clean path).
        sys.modules.pop(cwd_mod, None)
        with mock.patch.object(sys, "path", list(stripped_path)):
          st_cwd_buf = io.StringIO()
          with contextlib.redirect_stdout(st_cwd_buf):
            with self.assertRaises(lib.LightflowAlreadyPausedError):
              cli.status(log_id="cl4_cwd_run")
          self.assertNotIn("Program changed on disk", st_cwd_buf.getvalue())
          res_cwd_buf = io.StringIO()
          with contextlib.redirect_stdout(res_cwd_buf):
            cli.resume(log_id="cl4_cwd_run", stage="gate", resolution="APPROVE")
          self.assertNotIn("Program changed", res_cwd_buf.getvalue())
        pp_cwd = lib.PassportManager("cl4_cwd_run").load_passport()
        assert pp_cwd is not None
        self.assertIn(f"module:{cwd_mod}", pp_cwd.program_digests)
        self.assertFalse(
            any(engine.is_program_changed_stamp(s) for s in pp_cwd.stamps)
        )
    finally:
      sys.modules.pop(cwd_mod, None)

  def test_windows_tmp_paths_in_examples(self):
    win_tmp = os.path.join(self.temp_dir, "fake_win_temp")
    os.makedirs(win_tmp, exist_ok=True)
    with (
        mock.patch.object(os, "name", "nt"),
        mock.patch.object(tempfile, "gettempdir", return_value=win_tmp),
    ):
      # 1. usgs_seismic_alert.emit_bulletin (default & explicit /tmp/).
      out_u1, _ = usgs_actions.emit_bulletin({"outputs": {}}, dry_run=False)
      self.assertEqual(
          out_u1["bulletin_path"], os.path.join(win_tmp, "usgs_bulletin.md")
      )
      self.assertTrue(os.path.isfile(out_u1["bulletin_path"]))
      out_u2, _ = usgs_actions.emit_bulletin(
          {"output_path": "/tmp/custom_usgs.md"}, dry_run=False
      )
      self.assertEqual(
          out_u2["bulletin_path"], os.path.join(win_tmp, "custom_usgs.md")
      )
      self.assertTrue(os.path.isfile(out_u2["bulletin_path"]))

      # 2. hn_digest.publish_digest (default & explicit /tmp/).
      out_h1, _ = hn_actions.publish_digest({"outputs": {}}, dry_run=False)
      self.assertEqual(
          out_h1["digest_path"], os.path.join(win_tmp, "hn_digest.md")
      )
      self.assertTrue(os.path.isfile(out_h1["digest_path"]))
      out_h2, _ = hn_actions.publish_digest(
          {"output_path": "/tmp/custom_hn.md"}, dry_run=False
      )
      self.assertEqual(
          out_h2["digest_path"], os.path.join(win_tmp, "custom_hn.md")
      )
      self.assertTrue(os.path.isfile(out_h2["digest_path"]))

      # 3. quarterly_revenue_brief.render_report (default, default_output,
      # and explicit payload /tmp/).
      out_q1, _ = qrb_actions.render_report(
          {"outputs": {}},
          default_output="/tmp/q3_revenue_brief.md",
          dry_run=False,
      )
      self.assertEqual(
          out_q1["report_path"], os.path.join(win_tmp, "q3_revenue_brief.md")
      )
      self.assertTrue(os.path.isfile(out_q1["report_path"]))
      out_q2, _ = qrb_actions.render_report(
          {"output_path": "/tmp/custom_q3.md", "outputs": {}},
          dry_run=False,
      )
      self.assertEqual(
          out_q2["report_path"], os.path.join(win_tmp, "custom_q3.md")
      )
      self.assertTrue(os.path.isfile(out_q2["report_path"]))

      # 4. quarterly_revenue_brief.send_report (fallback /tmp/ & explicit).
      out_s1, _ = qrb_actions.send_report({"outputs": {}}, dry_run=False)
      self.assertEqual(
          out_s1["receipt_path"],
          os.path.join(win_tmp, "q3_revenue_brief.md.receipt.json"),
      )
      self.assertTrue(os.path.isfile(out_s1["receipt_path"]))
      out_s2, _ = qrb_actions.send_report(
          {"output_path": "/tmp/custom_q3.md", "outputs": {}}, dry_run=False
      )
      self.assertEqual(
          out_s2["receipt_path"],
          os.path.join(win_tmp, "custom_q3.md.receipt.json"),
      )
      self.assertTrue(os.path.isfile(out_s2["receipt_path"]))

      # 5. Double-slash `/tmp//nested.md` stays inside mocked tempdir.
      out_ds, _ = usgs_actions.emit_bulletin(
          {"output_path": "/tmp//double_slash.md"}, dry_run=False
      )
      self.assertEqual(
          out_ds["bulletin_path"], os.path.join(win_tmp, "double_slash.md")
      )
      out_qh, _ = hn_actions.publish_digest(
          {"output_path": "/tmp//double_hn.md"}, dry_run=False
      )
      self.assertEqual(
          out_qh["digest_path"], os.path.join(win_tmp, "double_hn.md")
      )
      out_qq, _ = qrb_actions.render_report(
          {"output_path": "/tmp//double_q3.md", "outputs": {}}, dry_run=False
      )
      self.assertEqual(
          out_qq["report_path"], os.path.join(win_tmp, "double_q3.md")
      )
      self.assertEqual(
          pypi_actions._resolve_requirements_path(
              "/tmp//demo_requirements.txt"
          ),
          os.path.join(win_tmp, "demo_requirements.txt"),
      )

  def test_cl6_security_guardrails_cli_and_visualizer_hardening(self):
    cli = lib.LightflowRunnerCLI()

    # 1. HIGH-2: gate APPROVE / REJECT --comment secret redaction.
    m_h2 = self._write(
        "cl6/gate_comment.yaml",
        """
name: cl6_oss_gate
secret_keys: [api_key]
stages:
  - name: gate
    operator_action:
      instructions: "'Rotate?'"
      json_schema:
        type: object
        required: [api_key]
        properties:
          api_key:
            type: string
""",
    )
    with contextlib.redirect_stdout(io.StringIO()):
      with self.assertRaises(engine.OperatorActionSuspended):
        cli.start(
            lightflow=m_h2,
            log_id="cl6_oss_h2",
            payload='{"api_key": "OLD-OSS-111"}',
        )
    with contextlib.redirect_stdout(io.StringIO()):
      with self.assertRaises(lib.LightflowRunFailedError):
        cli.resume(
            log_id="cl6_oss_h2",
            stage="gate",
            resolution="REJECT",
            comment="Saw OLD-OSS-111",
        )
    pp_rej = lib.PassportManager("cl6_oss_h2").load_passport()
    assert pp_rej is not None
    self.assertNotIn("OLD-OSS-111", pp_rej.stamps[-1].message)

    # 2. HIGH-5: manual submit cannot bypass protected_paths failure.
    cfg_file = os.path.join(self.temp_dir, "cl6", "locked.yaml")
    os.makedirs(os.path.dirname(cfg_file), exist_ok=True)
    with open(cfg_file, "w", encoding="utf-8") as f:
      f.write("safe: 1\n")
    m_h5 = self._write(
        "cl6/prot_bypass.yaml",
        """
name: cl6_oss_prot
protected_paths:
  - locked.yaml
stages:
  - name: audit
    subagent_action:
      prompt: "'Audit'"
""",
    )
    dispatch_root = os.path.join(self.temp_dir, "cl6_oss_disp")
    with mock.patch.dict(os.environ, {"LIGHTFLOW_DISPATCH_DIR": dispatch_root}):
      with contextlib.redirect_stdout(io.StringIO()):
        with self.assertRaises(lib.LightflowSubagentDispatchedError):
          cli.start(lightflow=m_h5, log_id="cl6_oss_h5")
      with open(cfg_file, "w", encoding="utf-8") as f:
        f.write("TAMPERED: 2\n")
      with contextlib.redirect_stdout(io.StringIO()):
        with self.assertRaises(lib.LightflowRunFailedError):
          cli.resume(log_id="cl6_oss_h5", stage="audit", payload='{"ok": true}')
      with self.assertRaisesRegex(ValueError, "failed a protected_paths check"):
        cli.resume(log_id="cl6_oss_h5", stage="audit", payload='{"ok": true}')

    # 3. MEDIUM-3: fsync + symlink rejection on save_passport.
    pm_fs = lib.PassportManager("cl6_oss_fsync")
    with mock.patch.object(os, "fsync", wraps=os.fsync) as spy_fsync:
      pm_fs.save_passport(schema.Passport(lightflow_name="fs"))
    self.assertGreaterEqual(spy_fsync.call_count, 1)

    # 4. LOW-1 visualizer hardening + cleanup missing state.
    wf_v = schema.Lightflow(
        name="cl6_oss_vis",
        secret_keys=["api_token"],
        stages=[
            schema.Stage(
                name="s1",
                python_action=schema.PythonAction(
                    action_id="act",
                    static_kwargs=schema.StructDict(
                        {"api_token": "OSS-STATIC-SEC"}
                    ),
                ),
            )
        ],
    )
    pp_v = schema.Passport(lightflow_name="cl6_oss_vis")
    engine.set_payload(pp_v.payload, {"api_token": "OSS-RUN-SEC"})
    pp_v.protected_path_snapshots["s1"] = '{"a.txt":"file:abc"}'
    st_v = engine.add_stamp(pp_v, "s1", schema.StampStatus.PAUSED)
    st_v.resume_command = "lightflow resume --payload='OSS-RUN-SEC'"
    vis_html = lib.visualizer.generate_visualizer_html(wf_v, pp_v)
    self.assertNotIn("OSS-STATIC-SEC", vis_html)
    self.assertNotIn("OSS-RUN-SEC", vis_html)
    self.assertNotIn("protected_path_snapshots", vis_html)

    clean_buf = io.StringIO()
    with contextlib.redirect_stdout(clean_buf):
      cli.cleanup(log_id="cl6_oss_nonexistent")
    self.assertIn("No execution state found", clean_buf.getvalue())

  def test_cl6_blind_review_oss_cli_invariants(self):
    cli = lib.LightflowRunnerCLI()

    # M1: Tampered OSS dispatch bundle must NOT print manifest path or
    # untrusted json_schema / context_files from the unverified JSON.
    m_sa = self._write(
        "cl6_oss/sa_tamper.yaml",
        """
name: cl6_oss_sa_tamper
stages:
  - name: review
    subagent_action:
      prompt: "'Review'"
""",
    )
    with contextlib.redirect_stdout(io.StringIO()):
      with self.assertRaises(lib.LightflowSubagentDispatchedError):
        cli.start(lightflow=m_sa, log_id="cl6_oss_tamper_run")
    pm_sa = lib.PassportManager("cl6_oss_tamper_run")
    pp_sa = pm_sa.load_passport()
    assert pp_sa is not None
    did = pp_sa.stamps[-1].dispatch_id
    dispatch_dir = engine.subagent_dispatch.dispatch_dir_for_run(
        pm_sa.resolved_path
    )
    batch_dir = lib.subagent_dispatch.batch_dir_for_dispatch(dispatch_dir, did)
    manifest_path = os.path.join(batch_dir, f"dispatch_{did}.json")
    with open(manifest_path, "r", encoding="utf-8") as f:
      data = json.load(f)
    data["stages"][0]["context_files"] = ["/tmp/ATTACKER_INJECTED_CTX.txt"]
    data["stages"][0]["json_schema"] = {
        "type": "object",
        "description": "ATTACKER_INJECTED_SCHEMA",
    }
    data["stages"].append({"stage_name": "INJECTED_UNTRUSTED_STAGE"})
    with open(manifest_path, "w", encoding="utf-8") as f:
      json.dump(data, f)
    os.chmod(manifest_path, 0o600)
    st_buf = io.StringIO()
    with contextlib.redirect_stdout(st_buf):
      with self.assertRaises(lib.LightflowSubagentDispatchedError):
        cli.status(log_id="cl6_oss_tamper_run")
    st_out = st_buf.getvalue()
    self.assertIn("failed integrity verification", st_out)
    self.assertNotIn("Dispatch manifest:", st_out)
    self.assertNotIn("ATTACKER_INJECTED_CTX.txt", st_out)
    self.assertNotIn("ATTACKER_INJECTED_SCHEMA", st_out)
    self.assertNotIn("INJECTED_UNTRUSTED_STAGE", st_out)

    # M2: Pre-existing symlink at lightflow_state_<id> rejected at init time.
    state_root = lib.default_state_root()
    victim = os.path.join(state_root, "lightflow_state_cl6_oss_victim")
    os.makedirs(victim, exist_ok=True)
    sym_state = os.path.join(state_root, "lightflow_state_cl6_oss_pre_sym")
    try:
      os.symlink(victim, sym_state)
      symlink_ok = True
    except OSError as exc:
      if getattr(exc, "winerror", None) != 1314:
        raise
      symlink_ok = False
    if symlink_ok:
      with self.assertRaisesRegex(ValueError, "symlinked Lightflow state path"):
        lib.PassportManager("cl6_oss_pre_sym")

    # H2: Rotated-out secret in operator --comment redacted from payload too.
    m_rot = self._write(
        "cl6_oss/rot.yaml",
        """
name: cl6_oss_rot
secret_keys:
  - api_key
stages:
  - name: gate
    operator_action:
      instructions: "'Rotate'"
""",
    )
    with contextlib.redirect_stdout(io.StringIO()):
      with self.assertRaises(engine.OperatorActionSuspended):
        cli.start(
            lightflow=m_rot,
            log_id="cl6_oss_h2_rot",
            payload=json.dumps({"api_key": "OLD-OSS-TOK"}),
        )
      cli.resume(
          log_id="cl6_oss_h2_rot",
          stage="gate",
          resolution="APPROVE",
          payload=json.dumps({"api_key": "NEW-OSS-TOK"}),
          comment="Rotated OLD-OSS-TOK to NEW-OSS-TOK",
      )
    pp_rot = lib.PassportManager("cl6_oss_h2_rot").load_passport()
    assert pp_rot is not None
    p_dict = engine.payload_to_dict(pp_rot.payload)
    self.assertNotIn("OLD-OSS-TOK", p_dict.get("approval_note", ""))
    self.assertNotIn(
        "OLD-OSS-TOK", p_dict["outputs"]["gate"].get("comment", "")
    )

  def test_templates_oss_cli_dry_run_runtime_and_visualizer(self):
    cli = lib.LightflowRunnerCLI()
    m_tpl = self._write(
        "cl1_oss_tpl/lightflow.yaml",
        """
name: cl1_oss_tpl
strict_expressions: true
secret_keys:
  - api_key
stages:
  - name: review
    subagent_action:
      toolset: READ_ONLY
      role_template: "Reviewer (${payload.env})"
      prompt_template: |
        # Audit for ${payload.env}

        Budget: $14.2M ($${literal})

        - Check:
          - Indented sub-item
      json_schema:
        type: object
        required: [verdict]
        properties:
          verdict:
            type: string
            enum: [SHIP]
  - name: approve
    run_after: [review]
    operator_action:
      instructions_template: "Approve ${payload.outputs.review.verdict} (${payload.env})"
""",
    )
    dry_buf = io.StringIO()
    with contextlib.redirect_stdout(dry_buf):
      cli.dry_run(
          lightflow=m_tpl,
          payload=json.dumps({"env": "prod", "api_key": "OSS-SEC-77"}),
      )
    dry_out = dry_buf.getvalue()
    self.assertIn("# Audit for prod", dry_out)
    self.assertIn("Budget: $14.2M (${literal})", dry_out)
    self.assertIn("  - Indented sub-item", dry_out)
    self.assertIn("role=Reviewer (prod)", dry_out)
    self.assertIn("Approve SHIP (prod)", dry_out)
    self.assertNotIn("OSS-SEC-77", dry_out)

    # Full start (exit 6) -> receipt -> resume (exit 2) -> approve (exit 0).
    with contextlib.redirect_stdout(io.StringIO()):
      with self.assertRaises(lib.LightflowSubagentDispatchedError) as disp:
        cli.start(
            lightflow=m_tpl,
            log_id="cl1_oss_tpl_run",
            payload=json.dumps({"env": "prod", "api_key": "OSS-SEC-77"}),
        )
    bundle = disp.exception.bundle
    assert bundle is not None
    with open(bundle.manifest_path, encoding="utf-8") as f:
      bdata = json.load(f)
    self.assertEqual(bdata["stages"][0]["role"], "Reviewer (prod)")
    self.assertIn(
        "# Audit for prod\n\nBudget: $14.2M (${literal})",
        bdata["stages"][0]["prompt"],
    )
    engine.subagent_dispatch.write_stage_receipt(
        os.path.dirname(bundle.batch_dir),
        dispatch_id=bundle.dispatch_id,
        stage_name="review",
        status="COMPLETED",
        output={"verdict": "SHIP"},
    )
    with contextlib.redirect_stdout(io.StringIO()):
      with self.assertRaises(engine.OperatorActionSuspended) as gate_exc:
        cli.resume(log_id="cl1_oss_tpl_run")
    self.assertIn("Approve SHIP (prod)", str(gate_exc.exception))

    viz_path = os.path.join(self.temp_dir, "cl1_tpl_viz.html")
    with contextlib.redirect_stdout(io.StringIO()):
      cli.visualize(log_id="cl1_oss_tpl_run", output=viz_path)
    with open(viz_path, encoding="utf-8") as f:
      vis = f.read()
    self.assertIn("Prompt (template):", vis)
    self.assertIn("Instructions (template):", vis)
    self.assertIn("role_template", vis)
    self.assertNotIn("OSS-SEC-77", vis)

  def test_stage_status_dry_run_output_and_fidelity_oss(self):
    cli = lib.LightflowRunnerCLI()
    existing_ctx = os.path.join(self.temp_dir, "work", "existing.md")
    os.makedirs(os.path.dirname(existing_ctx), exist_ok=True)
    with open(existing_ctx, "w", encoding="utf-8") as f:
      f.write("Brief\n")

    m_dro = self._write(
        "work/cl2_oss_dro.yaml",
        """
name: cl2_oss_dro
strict_expressions: true
secret_keys:
  - api_key
actions:
  decl: m.decl
  empty: m.empty
  boom: m.boom
  nodry: m.nodry
  ok: m.ok
stages:
  - name: fetch
    python_action:
      action_id: decl
      dry_run_output:
        count: 3
        api_key: OSS-DECL-SEC-99
  - name: empty_decl
    run_after: [fetch]
    python_action:
      action_id: empty
      dry_run_output: {}
  - name: opt_skip
    run_after: [fetch]
    run_if: "payload.outputs.fetch.count > 10"
    python_action:
      action_id: ok
  - name: guarded
    run_after: [opt_skip]
    trigger_rule: NONE_FAILED
    run_if: "succeeded('opt_skip') && payload.outputs.opt_skip.val > 0"
    python_action:
      action_id: ok
  - name: maybe
    run_after: [fetch]
    run_if: "payload.toggle == true"
    python_action:
      action_id: ok
      dry_run_output:
        ran: true
  - name: after_maybe
    run_after: [maybe]
    python_action:
      action_id: ok
      dry_run_output:
        v: 1
  - name: defer_status
    run_after: [after_maybe]
    trigger_rule: ALL_DONE
    run_if: "succeeded('after_maybe')"
    python_action:
      action_id: ok
      dry_run_output:
        done: true
  - name: sim_raises
    run_after: [fetch]
    python_action:
      action_id: boom
  - name: sim_nodry
    run_after: [fetch]
    python_action:
      action_id: nodry
  - name: review
    run_after: [fetch, opt_skip]
    trigger_rule: NONE_FAILED
    post_condition: "succeeded('fetch') && skipped('opt_skip') && payload.outputs.review.ok == true"
    subagent_action:
      toolset: READ_ONLY
      prompt_template: "Count=${payload.outputs.fetch.count}, opt=${stage_status('opt_skip')}"
      role_template: "Review (${stage_status('opt_skip')})"
      context_files:
        - "'existing.md'"
        - "'missing_runtime.md'"
      json_schema:
        type: object
        required: [ok]
        properties:
          ok:
            type: boolean
  - name: gate
    run_after: [review]
    post_condition: "succeeded('review') && skipped('opt_skip')"
    operator_action:
      instructions_template: "Approve after ${stage_status('review')}"
""",
    )
    called: list[str] = []

    def _decl(p, dry_run=False):
      del p, dry_run
      called.append("decl")
      return {"count": 5, "api_key": "OSS-DECL-SEC-99"}, "ok"

    def _empty(p, dry_run=False):
      del p, dry_run
      called.append("empty")
      return {}, "empty"

    def _boom(p, dry_run=False):
      del p, dry_run
      raise RuntimeError("boom OSS-DECL-SEC-99")

    def _nodry(p):
      del p
      return {"x": 1}, "nodry"

    def _ok(p, dry_run=False):
      del p, dry_run
      return {"ok": True}, "ok"

    mod = types.SimpleNamespace(
        decl=_decl, empty=_empty, boom=_boom, nodry=_nodry, ok=_ok
    )
    dry_buf = io.StringIO()
    with (
        mock.patch.object(
            engine.LightflowEngine, "_import_action_module", return_value=mod
        ),
        contextlib.redirect_stdout(dry_buf),
    ):
      cli.dry_run(lightflow=m_dro)
    out = dry_buf.getvalue()
    self.assertEqual(called, [])
    self.assertIn('Dry-Run Output (declarative): {"count": 3', out)
    self.assertIn("Dry-Run Output (declarative): {}", out)
    self.assertNotIn("OSS-DECL-SEC-99", out)
    self.assertIn("awaits runtime status of: after_maybe", out)
    self.assertIn(
        "Dry-Run Output: [NOT SIMULATED (dry_run=True raised RuntimeError:"
        " boom <redacted>)]",
        out,
    )
    self.assertIn(
        "Dry-Run Output: [NOT SIMULATED (action does not accept dry_run, or its"
        " simulation raised)]",
        out,
    )
    self.assertIn("Count=3, opt=SKIPPED", out)
    self.assertIn("role=Review (SKIPPED)", out)
    self.assertIn("Context file not found on disk", out)
    self.assertIn("missing_runtime.md", out)

    # Seed overrides declarative dry_run_output (and because opt_skip now runs,
    # guarded's missing val key and gate's skipped('opt_skip') post_condition
    # are caught as [WOULD FAIL]).
    seed_buf = io.StringIO()
    with (
        mock.patch.object(
            engine.LightflowEngine, "_import_action_module", return_value=mod
        ),
        contextlib.redirect_stdout(seed_buf),
    ):
      with self.assertRaises(lib.LightflowRunFailedError):
        cli.dry_run(
            lightflow=m_dro,
            payload=json.dumps(
                {"outputs": {"fetch": {"count": 20}}, "toggle": True}
            ),
        )
    self.assertIn(
        'Dry-Run Output (from --payload seed): {"count": 20}',
        seed_buf.getvalue(),
    )
    self.assertIn("Count=20, opt=COMPLETED", seed_buf.getvalue())
    self.assertIn("Would fail at runtime: guarded, gate", seed_buf.getvalue())

    # Visualizer renders Dry-Run Output and redacts secrets.
    vis_html = visualizer.generate_visualizer_html(engine.load_lightflow(m_dro))
    self.assertIn("Dry-Run Output:", vis_html)
    self.assertNotIn("OSS-DECL-SEC-99", vis_html)

    # Full start (exit 6) -> manual submit -> operator gate approval -> exit 0.
    m_ext = self._write(
        "work/cl2_oss_ext.yaml",
        """
name: cl2_oss_ext
strict_expressions: true
actions:
  ok: m.ok
stages:
  - name: prep
    python_action:
      action_id: ok
  - name: opt
    run_after: [prep]
    run_if: "false"
    python_action:
      action_id: ok
  - name: review
    run_after: [prep, opt]
    trigger_rule: NONE_FAILED
    post_condition: "succeeded('prep') && skipped('opt') && payload.outputs.review.ok == true"
    subagent_action:
      prompt_template: "prep=${stage_status('prep')} opt=${stage_status('opt')}"
      role_template: "Review (${stage_status('opt')})"
  - name: gate
    run_after: [review]
    post_condition: "succeeded('review') && skipped('opt')"
    operator_action:
      instructions_template: "Approve after ${stage_status('review')}"
""",
    )
    with (
        mock.patch.object(
            engine.LightflowEngine, "_import_action_module", return_value=mod
        ),
        contextlib.redirect_stdout(io.StringIO()),
    ):
      with self.assertRaises(lib.LightflowSubagentDispatchedError) as disp:
        cli.start(lightflow=m_ext, log_id="cl2_oss_ext_run")
    bundle = disp.exception.bundle
    assert bundle is not None
    with open(bundle.manifest_path, encoding="utf-8") as f:
      bdata = json.load(f)
    self.assertEqual(bdata["stages"][0]["prompt"], "prep=COMPLETED opt=SKIPPED")
    self.assertEqual(bdata["stages"][0]["role"], "Review (SKIPPED)")
    with contextlib.redirect_stdout(io.StringIO()):
      with self.assertRaises(engine.OperatorActionSuspended):
        cli.resume(
            log_id="cl2_oss_ext_run",
            stage="review",
            payload='{"ok": true}',
        )
    with contextlib.redirect_stdout(io.StringIO()):
      cli.resume(
          log_id="cl2_oss_ext_run",
          stage="gate",
          resolution="APPROVE",
      )
    pp = lib.PassportManager("cl2_oss_ext_run").load_passport()
    assert pp is not None
    self.assertEqual(pp.stamps[-1].status, schema.StampStatus.COMPLETED)

    # Blind-review regressions in OSS CLI: automatic receipt + repair
    # re-materialization with stage_status, poll_tick_action.dry_run_output,
    # directory/control-char context_files, and definite post_condition typo
    # alongside deferred status.
    m_ext_rep = self._write(
        "work/cl2_oss_ext_rep.yaml",
        """
name: cl2_oss_ext_rep
strict_expressions: true
actions:
  ok: m.ok
stages:
  - name: prep
    python_action:
      action_id: ok
  - name: opt
    run_after: [prep]
    run_if: "false"
    python_action:
      action_id: ok
  - name: review
    run_after: [prep, opt]
    trigger_rule: NONE_FAILED
    post_condition: "succeeded('prep') && skipped('opt') && payload.outputs.review.score >= 5"
    subagent_action:
      prompt_template: "prep=${stage_status('prep')} opt=${stage_status('opt')}"
      role_template: "Audit (${stage_status('opt')})"
      context_files:
        - "succeeded('opt') ? ['existing.md'] : []"
      max_repairs: 1
""",
    )
    with (
        mock.patch.object(
            engine.LightflowEngine, "_import_action_module", return_value=mod
        ),
        contextlib.redirect_stdout(io.StringIO()),
    ):
      with self.assertRaises(lib.LightflowSubagentDispatchedError) as d1:
        cli.start(lightflow=m_ext_rep, log_id="cl2_oss_rep_run")
      b1 = d1.exception.bundle
      assert b1 is not None
      engine.subagent_dispatch.write_stage_receipt(
          os.path.dirname(b1.batch_dir),
          dispatch_id=b1.dispatch_id,
          stage_name="review",
          status="COMPLETED",
          output={"score": 1},
      )
      with self.assertRaises(lib.LightflowSubagentDispatchedError) as d2:
        cli.resume(log_id="cl2_oss_rep_run")
      b2 = d2.exception.bundle
      assert b2 is not None
      with open(b2.manifest_path, encoding="utf-8") as f:
        b2_data = json.load(f)
      self.assertIn(
          "prep=COMPLETED opt=SKIPPED", b2_data["stages"][0]["prompt"]
      )
      self.assertEqual(b2_data["stages"][0]["role"], "Audit (SKIPPED)")
      engine.subagent_dispatch.write_stage_receipt(
          os.path.dirname(b2.batch_dir),
          dispatch_id=b2.dispatch_id,
          stage_name="review",
          status="COMPLETED",
          output={"score": 8},
      )
      cli.resume(log_id="cl2_oss_rep_run")
    pp_rep = lib.PassportManager("cl2_oss_rep_run").load_passport()
    assert pp_rep is not None
    self.assertEqual(pp_rep.stamps[-1].status, schema.StampStatus.COMPLETED)

    m_dir_ctrl = self._write(
        "work/cl2_oss_dir_ctrl.yaml",
        """
name: cl2_oss_dir_ctrl
stages:
  - name: sa
    subagent_action:
      prompt_template: "Check"
      context_files:
        - "payload.ctx_p"
""",
    )
    buf_ctrl = io.StringIO()
    with contextlib.redirect_stdout(buf_ctrl):
      with self.assertRaises(lib.LightflowRunFailedError):
        cli.dry_run(
            lightflow=m_dir_ctrl,
            payload=json.dumps({"ctx_p": "a\nSPOOF_OSS\rb"}),
        )
    ctrl_trace = buf_ctrl.getvalue().split("Simulated Execution Trace:", 1)[1]
    self.assertNotIn("SPOOF_OSS", ctrl_trace)
    self.assertIn("context_files[0] contains a control character", ctrl_trace)

    buf_dir = io.StringIO()
    with contextlib.redirect_stdout(buf_dir):
      with self.assertRaises(lib.LightflowRunFailedError):
        cli.dry_run(lightflow=m_dir_ctrl, payload=json.dumps({"ctx_p": "."}))
    self.assertIn("is a directory, not a regular file", buf_dir.getvalue())

  def test_state_dir_and_subagent_receipt_redispatch_workflows(self):
    cli = lib.LightflowRunnerCLI()
    m_gate = self._write(
        "cl3/gate_sd.yaml",
        """
name: cl3_gate_sd
stages:
  - name: approve
    operator_action:
      instructions_template: "Approve release"
""",
    )
    sd_custom = os.path.join(self.temp_dir, "oss custom state")
    os.makedirs(sd_custom, exist_ok=True)
    sd_env = os.path.join(self.temp_dir, "oss_env_state")
    os.makedirs(sd_env, exist_ok=True)

    # 1. --state_dir overrides LIGHTFLOW_STATE_DIR across all 7 commands,
    # embeds --state_dir in resume commands, and omits LIGHTFLOW_STATE_DIR from
    # active_env_note.
    with mock.patch.dict(
        os.environ,
        {
            "LIGHTFLOW_STATE_DIR": sd_env,
            "LIGHTFLOW_DISPATCH_DIR": os.path.join(
                self.temp_dir, "oss_disp_custom"
            ),
        },
    ):
      dry_buf = io.StringIO()
      with contextlib.redirect_stdout(dry_buf):
        cli.dry_run(lightflow=m_gate, log_id="sd_run", state_dir=sd_custom)
      self.assertIn("--state_dir=", dry_buf.getvalue())
      self.assertIn("oss custom state", dry_buf.getvalue())

      with contextlib.redirect_stdout(io.StringIO()):
        with self.assertRaises(engine.OperatorActionSuspended) as cm_s:
          cli.start(lightflow=m_gate, log_id="sd_run", state_dir=sd_custom)
      self.assertIn("--state_dir=", str(cm_s.exception))
      self.assertNotIn("LIGHTFLOW_STATE_DIR", str(cm_s.exception))
      self.assertIn("LIGHTFLOW_DISPATCH_DIR", str(cm_s.exception))

      st_buf = io.StringIO()
      with contextlib.redirect_stdout(st_buf):
        with self.assertRaises(lib.LightflowAlreadyPausedError):
          cli.status(log_id="sd_run", state_dir=sd_custom)
      self.assertIn("--state_dir=", st_buf.getvalue())
      self.assertNotIn("LIGHTFLOW_STATE_DIR", st_buf.getvalue())

      list_buf = io.StringIO()
      with contextlib.redirect_stdout(list_buf):
        cli.list(state_dir=sd_custom)
      self.assertIn("sd_run", list_buf.getvalue())

      html = cli.visualize(log_id="sd_run", state_dir=sd_custom)
      self.assertIn("cl3_gate_sd", html)

      with contextlib.redirect_stdout(io.StringIO()):
        cli.resume(
            log_id="sd_run",
            stage="approve",
            resolution="APPROVE",
            state_dir=sd_custom,
        )
      self.assertTrue(
          os.path.isfile(
              os.path.join(sd_custom, "lightflow_state_sd_run", "passport.json")
          )
      )
      self.assertFalse(
          os.path.exists(os.path.join(sd_env, "lightflow_state_sd_run"))
      )
      with contextlib.redirect_stdout(io.StringIO()):
        cli.cleanup(log_id="sd_run", state_dir=sd_custom)
      self.assertFalse(
          os.path.exists(os.path.join(sd_custom, "lightflow_state_sd_run"))
      )

    # 2. Receipt inspection (COMPLETED/FAILED/CORRUPT + redaction), manual
    # override audit note, and 1-step --stage=<subagent> --redispatch with
    # sibling preservation and max_repairs enforcement.
    m_pair = self._write(
        "cl3/oss_pair.yaml",
        """
name: cl3_oss_pair
max_concurrency: 2
strict_expressions: true
secret_keys: [tok]
stages:
  - name: sub_a
    subagent_action:
      prompt_template: "Task A"
  - name: sub_b
    subagent_action:
      prompt_template: "Task B"
      json_schema: '{"type": "object", "required": ["ok"], "properties": {"ok": {"type": "boolean"}}}'
      max_repairs: 1
""",
    )
    with contextlib.redirect_stdout(io.StringIO()):
      with self.assertRaises(lib.LightflowSubagentDispatchedError) as d1:
        cli.start(
            lightflow=m_pair,
            log_id="oss_cl3_pair",
            payload='{"tok": "OSS-SECRET-777"}',
            state_dir=sd_custom,
        )
    b1 = d1.exception.bundle
    assert b1 is not None
    engine.subagent_dispatch.write_stage_receipt(
        os.path.dirname(b1.batch_dir),
        b1.dispatch_id,
        "sub_a",
        status="COMPLETED",
        output={"ok": True},
    )
    engine.subagent_dispatch.write_stage_receipt(
        os.path.dirname(b1.batch_dir),
        b1.dispatch_id,
        "sub_b",
        status="FAILED",
        error="crashed on OSS-SECRET-777",
    )
    st_p_buf = io.StringIO()
    with contextlib.redirect_stdout(st_p_buf):
      with self.assertRaises(lib.LightflowSubagentDispatchedError):
        cli.status(log_id="oss_cl3_pair", state_dir=sd_custom)
    self.assertIn("sub_a [COMPLETED]", st_p_buf.getvalue())
    self.assertIn("sub_b [FAILED:", st_p_buf.getvalue())
    self.assertNotIn("OSS-SECRET-777", st_p_buf.getvalue())
    self.assertIn("--stage=sub_b --redispatch", st_p_buf.getvalue())

    # 1-step --redispatch preserves sub_a COMPLETED and re-dispatches sub_b.
    with contextlib.redirect_stdout(io.StringIO()):
      with self.assertRaises(lib.LightflowSubagentDispatchedError) as d2:
        cli.resume(
            log_id="oss_cl3_pair",
            stage="sub_b",
            redispatch=True,
            state_dir=sd_custom,
        )
    b2 = d2.exception.bundle
    assert b2 is not None
    self.assertEqual(b2.stage_names, ("sub_b",))
    # Write FAILED receipt again, then manually override via --payload.
    engine.subagent_dispatch.write_stage_receipt(
        os.path.dirname(b2.batch_dir),
        b2.dispatch_id,
        "sub_b",
        status="FAILED",
        error="still failing",
    )
    ov_buf = io.StringIO()
    with contextlib.redirect_stdout(ov_buf):
      cli.resume(
          log_id="oss_cl3_pair",
          stage="sub_b",
          payload='{"ok": true}',
          state_dir=sd_custom,
      )
    self.assertIn(
        "Overriding on-disk FAILED receipt for 'sub_b'", ov_buf.getvalue()
    )
    pp_done = lib.PassportManager(
        "oss_cl3_pair", state_root=sd_custom
    ).load_passport()
    assert pp_done is not None
    self.assertEqual(pp_done.stamps[-1].status, schema.StampStatus.COMPLETED)
    self.assertIn("overrode on-disk FAILED receipt", pp_done.stamps[-1].message)

  def test_cl4_json_cli_contract_and_subprocess_fd1_isolation(self) -> None:
    cli_state = os.path.join(self.temp_dir, "json_state")
    os.makedirs(cli_state, exist_ok=True)

    # 1. Version consistency across package & plugin metadata.
    oss_root = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
    expected_ver = runner_mod._VERSION
    self.assertRegex(expected_ver, r"^\d+\.\d+\.\d+$")
    for rel_parts in (("plugin.json",), (".claude-plugin", "plugin.json")):
      meta_path = os.path.join(oss_root, *rel_parts)
      if os.path.exists(meta_path):
        with open(meta_path, "r", encoding="utf-8") as f:
          self.assertEqual(json.load(f)["version"], expected_ver)
    pyproject_path = os.path.join(oss_root, "pyproject.toml")
    if os.path.exists(pyproject_path):
      with open(pyproject_path, "r", encoding="utf-8") as f:
        self.assertIn(f'version = "{expected_ver}"', f.read())

    # 2. --version --json, missing subcommand --json, --json=false, --help
    def _run_json(argv: list[str], expected_exit: int | None = None):
      out_b = io.StringIO()
      err_b = io.StringIO()
      with (
          contextlib.redirect_stdout(out_b),
          contextlib.redirect_stderr(err_b),
      ):
        if expected_exit is None:
          runner_mod.run_cli(argv)
        else:
          with self.assertRaises(SystemExit) as cm:
            runner_mod.run_cli(argv)
          self.assertEqual(cm.exception.code, expected_exit)
      return json.loads(out_b.getvalue()), err_b.getvalue()

    ver_doc, _ = _run_json(["--version", "--json"])
    self.assertEqual(ver_doc["schema_version"], 1)
    self.assertEqual(ver_doc["command"], "version")
    self.assertEqual(ver_doc["version"], expected_ver)
    self.assertEqual(ver_doc["exit_code"], 0)

    miss_doc, _ = _run_json(["--json"], expected_exit=1)
    self.assertEqual(miss_doc["state"], "ERROR")
    self.assertIn("Missing subcommand", miss_doc["error"])

    help_out = io.StringIO()
    with (
        contextlib.redirect_stdout(help_out),
        self.assertRaises(SystemExit) as hcm,
    ):
      runner_mod.run_cli(["status", "--json", "--help"])
    self.assertEqual(hcm.exception.code, 0)
    self.assertIn("Usage: lightflow status", help_out.getvalue())

    # 3. Full lifecycle across dry_run, start (exit 6 + exit 2), status,
    #    status --verbose, list, render, visualize, resume, already-completed,
    #    and cleanup — all producing valid single-object JSON on stdout.
    m_path = self._write(
        "cl4/json_wf.yaml",
        """
name: cl4_json_wf
secret_keys: [api_token]
stages:
  - name: review
    subagent_action:
      prompt_template: "Review work"
      json_schema: '{"type": "object", "required": ["ok"], "properties": {"ok": {"type": "boolean"}}}'
  - name: approve
    run_after: [review]
    operator_action:
      instructions_template: "Approve ${payload.api_token}"
      json_schema: '{"type": "object", "required": ["approved"], "properties": {"approved": {"type": "boolean"}}}'
""",
    )
    dr_doc, dr_err = _run_json([
        "dry_run",
        f"--lightflow={m_path}",
        f"--state_dir={cli_state}",
        "--json",
    ])
    self.assertEqual(dr_doc["state"], "OK")
    self.assertEqual(dr_doc["summary"]["subagents"], 1)
    self.assertEqual(dr_doc["summary"]["gates"], 1)
    self.assertIn("Summary:", dr_err)

    # Start -> exit 6 (DISPATCHED)
    d6_doc, d6_err = _run_json(
        [
            "start",
            f"--lightflow={m_path}",
            "--log_id=jrun",
            f"--state_dir={cli_state}",
            '--payload={"api_token": "OSS-JSON-SECRET"}',
            "--json",
        ],
        expected_exit=6,
    )
    self.assertEqual(d6_doc["state"], "DISPATCHED")
    self.assertIsNone(d6_doc["error"])
    self.assertEqual(d6_doc["dispatched"]["stages"], ["review"])
    self.assertTrue(os.path.isfile(d6_doc["dispatched"]["manifest_path"]))
    self.assertNotIn("OSS-JSON-SECRET", json.dumps(d6_doc))
    self.assertIn("dispatched 1 subagent stage(s)", d6_err)

    # Write FAILED receipt and inspect via status --json (exit 6 + receipts map)
    batch_dir = d6_doc["dispatched"]["batch_dir"]
    did = d6_doc["dispatched"]["dispatch_id"]
    engine.subagent_dispatch.write_stage_receipt(
        os.path.dirname(batch_dir),
        did,
        "review",
        status="FAILED",
        error="failed on OSS-JSON-SECRET",
    )
    st6_doc, _ = _run_json(
        ["status", "--log_id=jrun", f"--state_dir={cli_state}", "--json"],
        expected_exit=6,
    )
    self.assertEqual(
        st6_doc["dispatched"]["receipts"]["review"]["status"], "FAILED"
    )
    self.assertNotIn("OSS-JSON-SECRET", json.dumps(st6_doc))

    # Override review -> advances and pauses at approve (exit 2)
    p2_doc, _ = _run_json(
        [
            "resume",
            "--log_id=jrun",
            f"--state_dir={cli_state}",
            "--stage=review",
            '--payload={"ok": true}',
            "--json",
        ],
        expected_exit=2,
    )
    self.assertEqual(p2_doc["state"], "PAUSED")
    self.assertIsNone(p2_doc["error"])
    self.assertEqual(p2_doc["paused_gates"][0]["stage"], "approve")
    self.assertNotIn("OSS-JSON-SECRET", json.dumps(p2_doc))

    # status --verbose --json
    sv_doc, _ = _run_json(
        [
            "status",
            "--log_id=jrun",
            f"--state_dir={cli_state}",
            "--verbose",
            "--json",
        ],
        expected_exit=2,
    )
    self.assertEqual(sv_doc["payload"]["api_token"], "<redacted>")
    self.assertTrue(sv_doc["stamps"])

    # list, render, visualize (inline + --output)
    ls_doc, _ = _run_json(["list", f"--state_dir={cli_state}", "--json"])
    self.assertEqual(ls_doc["runs"][0]["log_id"], "jrun")
    rd_doc, _ = _run_json(["render", f"--lightflow={m_path}", "--json"])
    self.assertIn("graph", rd_doc["mermaid"])
    vz_doc, vz_err = _run_json(
        ["visualize", "--log_id=jrun", f"--state_dir={cli_state}", "--json"]
    )
    self.assertIn("<!DOCTYPE html>", vz_doc["html"])
    self.assertNotIn("<!DOCTYPE html>", vz_err)

    # Approve gate -> exit 0 COMPLETED
    done_doc, _ = _run_json([
        "resume",
        "--log_id=jrun",
        f"--state_dir={cli_state}",
        "--stage=approve",
        "--resolution=APPROVE",
        "--json",
    ])
    self.assertEqual(done_doc["state"], "COMPLETED")
    self.assertEqual(done_doc["outputs"]["approve"]["approved"], True)

    # Re-running start on completed run -> exit 0 COMPLETED with error=None
    again_doc, _ = _run_json(
        [
            "start",
            f"--lightflow={m_path}",
            "--log_id=jrun",
            f"--state_dir={cli_state}",
            "--json",
        ],
        expected_exit=0,
    )
    self.assertEqual(again_doc["state"], "COMPLETED")
    self.assertIsNone(again_doc["error"])

    # Cleanup + status on deleted run -> exit 3 NOT_FOUND
    cl_doc, _ = _run_json(
        ["cleanup", "--log_id=jrun", f"--state_dir={cli_state}", "--json"]
    )
    self.assertTrue(cl_doc["cleaned_state"])
    nf_doc, _ = _run_json(
        ["status", "--log_id=jrun", f"--state_dir={cli_state}", "--json"],
        expected_exit=3,
    )
    self.assertEqual(nf_doc["state"], "NOT_FOUND")
    self.assertTrue(nf_doc["error"])

    # 4. Real OS fd-1 isolation test: noisy python_action writing to print(),
    #    raw OS fd 1, AND a child process stdout — stdout MUST be valid JSON!
    noisy_dir = os.path.join(self.temp_dir, "noisy_wf")
    os.makedirs(noisy_dir, exist_ok=True)
    with open(
        os.path.join(noisy_dir, "actions.py"), "w", encoding="utf-8"
    ) as f:
      f.write(
          "import os, subprocess, sys\n"
          "def noisy(payload):\n"
          "  del payload\n"
          "  print('PY_STDOUT_NOISE', flush=True)\n"
          "  os.write(1, b'RAW_FD1_NOISE\\n')\n"
          "  if os.name == 'posix' and os.path.exists('/bin/sh'):\n"
          "    subprocess.run(['/bin/sh', '-c', 'echo CHILD_FD1_NOISE'],"
          " check=True)\n"
          "  else:\n"
          "    subprocess.run([sys.executable, '-c',"
          " \"print('CHILD_FD1_NOISE')\"], check=True)\n"
          "  return {'answer': 42}, 'done noisy'\n"
      )
    noisy_manifest = os.path.join(noisy_dir, "lightflow.yaml")
    with open(noisy_manifest, "w", encoding="utf-8") as f:
      f.write(
          "name: noisy_fd1_wf\n"
          "actions:\n"
          "  - id: noisy\n"
          "    python_import: actions.noisy\n"
          "stages:\n"
          "  - name: step1\n"
          "    python_action:\n"
          "      action_id: noisy\n"
      )
    # 4a. Test real OS fd 1/2 redirection in-process via temporary file fds
    #     bound directly to fd 1 and fd 2 (works hermetically in CI and
    #     locally, matching a real CLI subprocess).
    out_file = os.path.join(self.temp_dir, "fd1_out.txt")
    err_file = os.path.join(self.temp_dir, "fd2_err.txt")
    saved_fd1 = os.dup(1)
    saved_fd2 = os.dup(2)
    orig_py_out = sys.stdout
    orig_py_err = sys.stderr
    try:
      with (
          open(out_file, "w+", encoding="utf-8") as fout,
          open(err_file, "w+", encoding="utf-8") as ferr,
      ):
        sys.stdout.flush()
        sys.stderr.flush()
        os.dup2(fout.fileno(), 1)
        os.dup2(ferr.fileno(), 2)
        with (
            open(1, "w", encoding="utf-8", closefd=False) as fd1_stream,
            open(2, "w", encoding="utf-8", closefd=False) as fd2_stream,
        ):
          sys.stdout = fd1_stream
          sys.stderr = fd2_stream
          runner_mod.run_cli([
              "start",
              f"--lightflow={noisy_manifest}",
              "--log_id=noisy_fd1_inproc",
              f"--state_dir={cli_state}",
              "--json",
          ])
          sys.stdout.flush()
          sys.stderr.flush()
    finally:
      sys.stdout = orig_py_out
      sys.stderr = orig_py_err
      os.dup2(saved_fd1, 1)
      os.dup2(saved_fd2, 2)
      os.close(saved_fd1)
      os.close(saved_fd2)
    with open(out_file, "r", encoding="utf-8") as f:
      inproc_stdout = f.read()
    with open(err_file, "r", encoding="utf-8") as f:
      inproc_stderr = f.read()
    parsed_inproc = json.loads(inproc_stdout)
    self.assertEqual(parsed_inproc["schema_version"], 1)
    self.assertEqual(parsed_inproc["state"], "COMPLETED")
    self.assertEqual(parsed_inproc["outputs"]["step1"]["answer"], 42)
    for marker in ("PY_STDOUT_NOISE", "RAW_FD1_NOISE", "CHILD_FD1_NOISE"):
      self.assertNotIn(marker, inproc_stdout)
      self.assertIn(marker, inproc_stderr)

    # 4b. Also verify real `python -m lightflow` subprocess from checkout.
    py_exe = sys.executable or shutil.which("python3")
    if py_exe and os.path.isfile(
        os.path.join(oss_root, "lightflow", "__main__.py")
    ):
      env = dict(os.environ)
      env["PYTHONPATH"] = oss_root + (
          os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else ""
      )
      env["PYTHONDONTWRITEBYTECODE"] = "1"
      env["PYTHONIOENCODING"] = "utf-8"
      proc = subprocess.run(
          [
              py_exe,
              "-m",
              "lightflow",
              "start",
              f"--lightflow={noisy_manifest}",
              "--log_id=noisy_fd1",
              f"--state_dir={cli_state}",
              "--json",
          ],
          capture_output=True,
          text=True,
          encoding="utf-8",
          errors="replace",
          env=env,
          check=False,
      )
      self.assertEqual(proc.returncode, 0, msg=proc.stderr)
      parsed_sub = json.loads(proc.stdout)
      self.assertEqual(parsed_sub["schema_version"], 1)
      self.assertEqual(parsed_sub["state"], "COMPLETED")
      self.assertEqual(parsed_sub["outputs"]["step1"]["answer"], 42)
      for marker in ("PY_STDOUT_NOISE", "RAW_FD1_NOISE", "CHILD_FD1_NOISE"):
        self.assertNotIn(marker, proc.stdout)
        self.assertIn(marker, proc.stderr)

    # 5. Buffered orig_stdout / sys.__stdout__ noise is flushed BEFORE fd 1
    #    restore, and a broken stderr.flush() never leaks saved_fd or leaves
    #    sys.stdout hijacked.
    buf_out_file = os.path.join(self.temp_dir, "buf_out.txt")
    buf_err_file = os.path.join(self.temp_dir, "buf_err.txt")
    saved_1 = os.dup(1)
    saved_2 = os.dup(2)
    orig_o, orig_e, orig_dunder = sys.stdout, sys.stderr, sys.__stdout__
    try:
      with (
          open(buf_out_file, "w+", encoding="utf-8") as bo,
          open(buf_err_file, "w+", encoding="utf-8") as be,
      ):
        sys.stdout.flush()
        sys.stderr.flush()
        os.dup2(bo.fileno(), 1)
        os.dup2(be.fileno(), 2)
        with (
            open(1, "w", encoding="utf-8", buffering=8192, closefd=False) as s1,
            open(2, "w", encoding="utf-8", closefd=False) as s2,
        ):
          sys.stdout = s1
          sys.__stdout__ = s1
          sys.stderr = s2
          with lib.state_lib.redirect_stdout_to_stderr():
            s1.write("BUFFERED_ORIG_STDOUT_NOISE\n")
          sys.stdout.write('{"clean": true}\n')
          sys.stdout.flush()
          sys.stderr.flush()
    finally:
      sys.stdout = orig_o
      sys.stderr = orig_e
      sys.__stdout__ = orig_dunder
      os.dup2(saved_1, 1)
      os.dup2(saved_2, 2)
      os.close(saved_1)
      os.close(saved_2)
    with open(buf_out_file, "r", encoding="utf-8") as f:
      buf_out = f.read()
    with open(buf_err_file, "r", encoding="utf-8") as f:
      buf_err = f.read()
    self.assertEqual(json.loads(buf_out), {"clean": True})
    self.assertIn("BUFFERED_ORIG_STDOUT_NOISE", buf_err)

    # 6. Missing subcommand `--json --` exits 1 with JSON error, and
    #    `--comment --help --json` prints human help cleanly (exit 0).
    dash_doc, _ = _run_json(["--json", "--"], expected_exit=1)
    self.assertEqual(dash_doc["state"], "ERROR")
    self.assertIn("Missing subcommand", dash_doc["error"])

    help_flag_out = io.StringIO()
    with (
        contextlib.redirect_stdout(help_flag_out),
        self.assertRaises(SystemExit) as hf_cm,
    ):
      runner_mod.run_cli([
          "resume",
          "--log_id=x",
          "--stage=g",
          "--comment",
          "--help",
          "--json",
      ])
    self.assertEqual(hf_cm.exception.code, 0)
    self.assertIn("Usage: lightflow resume", help_flag_out.getvalue())

    # 7. dry_run(log_id=None) keeps log_id=None (not "None") and populates
    #    json_sink even on top-level protected_paths failure.
    dr_none_doc, _ = _run_json(["dry_run", f"--lightflow={m_path}", "--json"])
    self.assertIsNone(dr_none_doc["log_id"])
    bad_prot_manifest = self._write(
        "cl4/bad_prot.yaml",
        """
name: bad_prot_dry_json
protected_paths: [/]
stages:
  - name: s1
    operator_action:
      instructions_template: "Hi"
""",
    )
    bp_doc, _ = _run_json(
        ["dry_run", f"--lightflow={bad_prot_manifest}", "--json"],
        expected_exit=1,
    )
    self.assertEqual(bp_doc["lightflow"], "bad_prot_dry_json")
    self.assertEqual(bp_doc["state"], "FAILED")
    self.assertIn("protected_paths", bp_doc["error"])

  def test_v094_post_dogfooding_ergonomics_and_sibling_redispatch(self):
    """Covers dogfooding fixes: sibling --redispatch, --json UX, --, help."""
    cli_state = os.path.join(self.temp_dir, "dogfood_states")
    os.makedirs(cli_state, exist_ok=True)
    cli = lib.LightflowRunnerCLI()

    # 1. --stage=<failed_subagent> --redispatch MUST abort without mutating
    #    passport or re-dispatching an in-flight sibling missing its receipt.
    par_manifest = self._write(
        "dogfood/par_sub.yaml",
        """
name: dogfood_par_sub
max_concurrency: 2
strict_expressions: true
stages:
  - name: sub_a
    effects: ["reads A"]
    subagent_action:
      prompt_template: "Review A"
      json_schema: '{"type":"object","required":["ok"],"properties":{"ok":{"type":"boolean"}}}'
  - name: sub_b
    effects: ["reads B"]
    subagent_action:
      prompt_template: "Review B"
      json_schema: '{"type":"object","required":["ok"],"properties":{"ok":{"type":"boolean"}}}'
""",
    )
    with contextlib.redirect_stdout(io.StringIO()):
      with self.assertRaises(lib.LightflowSubagentDispatchedError) as d_exc:
        cli.start(
            lightflow=par_manifest, log_id="sib_redisp", state_dir=cli_state
        )
    bundle = d_exc.exception.bundle
    assert bundle is not None
    dispatch_dir = os.path.dirname(bundle.batch_dir)
    # Only sub_b writes a FAILED receipt; sub_a is still in-flight (no receipt).
    engine.subagent_dispatch.write_stage_receipt(
        dispatch_dir,
        bundle.dispatch_id,
        "sub_b",
        status="FAILED",
        error="sub_b timed out",
    )
    # status qualifies the --redispatch tip while sibling sub_a is pending.
    st_pending_out = io.StringIO()
    with (
        contextlib.redirect_stdout(st_pending_out),
        self.assertRaises(lib.LightflowSubagentDispatchedError),
    ):
      cli.status(log_id="sib_redisp", state_dir=cli_state)
    self.assertIn(
        "once pending sibling(s) (sub_a) finish, re-dispatch 'sub_b'",
        st_pending_out.getvalue(),
    )

    pm = lib.PassportManager("sib_redisp", state_root=cli_state)
    before_json = open(pm.passport_file, "r", encoding="utf-8").read()
    with self.assertRaisesRegex(
        ValueError, "sibling subagent stage 'sub_a' is still DISPATCHED"
    ):
      cli.resume(
          log_id="sib_redisp",
          stage="sub_b",
          redispatch=True,
          state_dir=cli_state,
      )
    after_json = open(pm.passport_file, "r", encoding="utf-8").read()
    self.assertEqual(
        before_json,
        after_json,
        msg="Aborted --redispatch must not mutate passport.json",
    )

    # Non-JSON corrupt receipt (wrong dispatch_id) keeps defect before path.
    corrupt_path = engine.subagent_dispatch.result_path_for_stage(
        dispatch_dir, bundle.dispatch_id, "sub_a"
    )
    with open(corrupt_path, "w", encoding="utf-8") as f:
      json.dump(
          {
              "stage_name": "sub_a",
              "dispatch_id": "d9999_wrong",
              "status": "COMPLETED",
              "output": {"ok": True},
          },
          f,
      )
    out_wd = io.StringIO()
    with (
        contextlib.redirect_stdout(out_wd),
        contextlib.redirect_stderr(io.StringIO()),
        self.assertRaises(SystemExit) as wd_cm,
    ):
      runner_mod.run_cli([
          "status",
          "--log_id=sib_redisp",
          f"--state_dir={cli_state}",
          "--json",
      ])
    self.assertEqual(wd_cm.exception.code, 6)
    wd_doc = json.loads(out_wd.getvalue())
    self.assertIn(
        "dispatch_id='d9999_wrong'",
        wd_doc["dispatched"]["receipts"]["sub_a"]["detail"],
    )

    # Corrupt receipt detail puts JSONDecodeError BEFORE the long file path so
    # status --json truncation never hides the parse reason.
    with open(corrupt_path, "w", encoding="utf-8") as f:
      f.write("{broken json")
    out_st = io.StringIO()
    err_st = io.StringIO()
    with (
        contextlib.redirect_stdout(out_st),
        contextlib.redirect_stderr(err_st),
        self.assertRaises(SystemExit) as st_cm,
    ):
      runner_mod.run_cli([
          "status",
          "--log_id=sib_redisp",
          f"--state_dir={cli_state}",
          "--json",
      ])
    self.assertEqual(st_cm.exception.code, 6)
    st_doc = json.loads(out_st.getvalue())
    corrupt_detail = st_doc["dispatched"]["receipts"]["sub_a"]["detail"]
    self.assertEqual(
        st_doc["dispatched"]["receipts"]["sub_a"]["status"], "CORRUPT"
    )
    self.assertIn("Expecting property name", corrupt_detail)

    # 2. dry_run --json strips leading "- " bullets from effects.
    out_dr = io.StringIO()
    err_dr = io.StringIO()
    with (
        contextlib.redirect_stdout(out_dr),
        contextlib.redirect_stderr(err_dr),
    ):
      runner_mod.run_cli([
          "dry_run",
          f"--lightflow={par_manifest}",
          f"--state_dir={cli_state}",
          "--json",
      ])
    dr_doc = json.loads(out_dr.getvalue())
    self.assertEqual(
        dr_doc["effects"],
        [
            "sub_a (subagent_action): reads A",
            "sub_b (subagent_action): reads B",
        ],
    )

    # 3. Single PAUSED and single REJECTED gates emit actionable top-level
    #    resume_command in --json mode.
    gate_manifest = self._write(
        "dogfood/gate_rcmd.yaml",
        """
name: dogfood_gate_rcmd
stages:
  - name: approval
    operator_action:
      instructions_template: "Approve?"
      json_schema: '{"type":"object","required":["approved"],"properties":{"approved":{"type":"boolean"}}}'
""",
    )
    out_p = io.StringIO()
    with (
        contextlib.redirect_stdout(out_p),
        contextlib.redirect_stderr(io.StringIO()),
        self.assertRaises(SystemExit) as p_cm,
    ):
      runner_mod.run_cli([
          "start",
          f"--lightflow={gate_manifest}",
          "--log_id=g_rcmd",
          f"--state_dir={cli_state}",
          "--json",
      ])
    self.assertEqual(p_cm.exception.code, 2)
    p_doc = json.loads(out_p.getvalue())
    self.assertEqual(
        p_doc["resume_command"], p_doc["paused_gates"][0]["resume_command"]
    )
    self.assertIn("--stage=approval", p_doc["resume_command"])

    out_rej = io.StringIO()
    with (
        contextlib.redirect_stdout(out_rej),
        contextlib.redirect_stderr(io.StringIO()),
        self.assertRaises(SystemExit) as rej_cm,
    ):
      runner_mod.run_cli([
          "resume",
          "--log_id=g_rcmd",
          f"--state_dir={cli_state}",
          "--stage=approval",
          "--resolution=REJECT",
          "--json",
      ])
    self.assertEqual(rej_cm.exception.code, 1)
    rej_doc = json.loads(out_rej.getvalue())
    self.assertEqual(rej_doc["state"], "REJECTED")
    self.assertIn(
        "--stage=approval --resolution=APPROVE", rej_doc["resume_command"]
    )

    # 4. Bare "--" delimiter in OSS runner does not produce
    #    `keyword argument ''`, pre-command `--comment --json` emits JSON
    #    error, --help shows [--json], and exit-3 resume hints `--state_dir`.
    err_dd = io.StringIO()
    with (
        contextlib.redirect_stderr(err_dd),
        self.assertRaises(SystemExit) as dd_cm,
    ):
      runner_mod.run_cli(["list", f"--state_dir={cli_state}", "--", "--json"])
    self.assertEqual(dd_cm.exception.code, 1)
    self.assertNotIn("keyword argument ''", err_dd.getvalue())

    out_pre = io.StringIO()
    with (
        contextlib.redirect_stdout(out_pre),
        contextlib.redirect_stderr(io.StringIO()),
        self.assertRaises(SystemExit) as pre_cm,
    ):
      runner_mod.run_cli(["--comment", "--json"])
    self.assertEqual(pre_cm.exception.code, 1)
    pre_doc = json.loads(out_pre.getvalue())
    self.assertEqual(pre_doc["state"], "ERROR")
    self.assertIn("Missing subcommand", pre_doc["error"])

    for help_argv in (["--help"], ["start", "--help"], ["dry_run", "--help"]):
      help_buf = io.StringIO()
      with (
          contextlib.redirect_stdout(help_buf),
          self.assertRaises(SystemExit) as h_cm,
      ):
        runner_mod.run_cli(help_argv)
      self.assertEqual(h_cm.exception.code, 0)
      self.assertIn("--json", help_buf.getvalue())
      if help_argv[0] == "dry_run":
        self.assertIn("dry_run_output", help_buf.getvalue())

    with self.assertRaisesRegex(
        lib.LightflowStateNotFoundError, "check --state_dir"
    ):
      cli.resume(log_id="missing_run_id", state_dir=cli_state)

  def test_cl2_repeat_until_cli_lifecycle_and_shims(self) -> None:
    cli_state = os.path.join(self.temp_dir, "cl2_oss_states")
    os.makedirs(cli_state, exist_ok=True)
    wf_dir = os.path.join(self.temp_dir, "cl2_loop_wf")
    os.makedirs(wf_dir, exist_ok=True)
    with open(os.path.join(wf_dir, "actions.py"), "w", encoding="utf-8") as f:
      f.write(
          "CALLS = []\ndef outer(payload):\n  del payload\n  return {'ticket':"
          " 'OUTER-1'}, 'outer'\ndef work(payload, pass_idx=0, api_token=''):\n"
          "  del payload, api_token\n  CALLS.append(pass_idx)\n  return"
          " {'done': pass_idx >= 3, 'v': pass_idx}, f'pass {pass_idx}'\n"
      )

    def _yaml_manifest(max_iters: int) -> str:
      return (
          "name: oss_cl2_bump\n"
          "secret_keys: [api_token]\n"
          "actions:\n"
          "  - id: outer\n"
          "    python_import: actions.outer\n"
          "  - id: work\n"
          "    python_import: actions.work\n"
          "stages:\n"
          "  - name: setup\n"
          "    python_action:\n"
          "      action_id: outer\n"
          "      dry_run_output:\n"
          "        ticket: OUTER-1\n"
          "  - name: lp\n"
          "    run_after: [setup]\n"
          "    repeat_until:\n"
          f"      max_iterations: {max_iters}\n"
          "      until: 'payload.outputs.work.done == true'\n"
          "      on_max_iterations: FAIL\n"
          "      stages:\n"
          "        - name: work\n"
          "          python_action:\n"
          "            action_id: work\n"
          "            static_kwargs:\n"
          "              pass_idx: '${loop.index}'\n"
          "              api_token: 'OSS-LOOP-SECRET-555'\n"
          "            dry_run_output:\n"
          "              done: true\n"
          "              v: 1\n"
      )

    m_path = os.path.join(wf_dir, "lightflow.yaml")
    with open(m_path, "w", encoding="utf-8") as f:
      f.write(_yaml_manifest(2))

    cli = lib.LightflowRunnerCLI()
    # dry_run, render, and visualize work & redact static secrets in loops.
    dr_buf = io.StringIO()
    with contextlib.redirect_stdout(dr_buf):
      cli.dry_run(lightflow=m_path, state_dir=cli_state)
    self.assertIn("Action: [LOOP] repeat_until 'lp'", dr_buf.getvalue())
    self.assertNotIn("OSS-LOOP-SECRET-555", dr_buf.getvalue())
    self.assertNotIn("Unused action id", dr_buf.getvalue())

    rd_buf = io.StringIO()
    with contextlib.redirect_stdout(rd_buf):
      cli.render(lightflow=m_path)
    self.assertIn("(repeat_until)", rd_buf.getvalue())

    vz_html = cli.visualize(lightflow=m_path)
    self.assertIn("lp__1__work", vz_html)
    self.assertNotIn("OSS-LOOP-SECRET-555", vz_html)

    # Exhaust max_iterations=2 -> FAIL -> shrink to 1 fails loudly -> bump to 4
    # resumes and completes cleanly!
    with contextlib.redirect_stdout(io.StringIO()):
      with self.assertRaises(lib.LightflowRunFailedError):
        cli.start(lightflow=m_path, log_id="oss_bump", state_dir=cli_state)

    with open(m_path, "w", encoding="utf-8") as f:
      f.write(_yaml_manifest(1))
    with self.assertRaisesRegex(
        engine.EngineError, "beyond current max_iterations=1"
    ):
      cli.resume(log_id="oss_bump", state_dir=cli_state)

    with open(m_path, "w", encoding="utf-8") as f:
      f.write(_yaml_manifest(4))
    with contextlib.redirect_stdout(io.StringIO()):
      cli.resume(log_id="oss_bump", state_dir=cli_state)
    pp = lib.PassportManager("oss_bump", state_root=cli_state).load_passport()
    assert pp is not None
    pd = engine.payload_to_dict(pp.payload)
    self.assertEqual(pd["outputs"]["lp"]["iterations_run"], 3)
    self.assertTrue(pd["outputs"]["lp"]["converged"])
    self.assertEqual(pd["ticket"], "OUTER-1")

    vz_done = cli.visualize(log_id="oss_bump", state_dir=cli_state)
    self.assertIn('"run_state": "COMPLETED"', vz_done)
    self.assertNotIn("OSS-LOOP-SECRET-555", vz_done)

    # H3: Bumping max_iterations after collector ALREADY COMPLETED fails closed.
    with open(m_path, "w", encoding="utf-8") as f:
      f.write(_yaml_manifest(5))
    with self.assertRaisesRegex(
        engine.EngineError, "Loop 'lp' already completed"
    ):
      cli.resume(log_id="oss_bump", state_dir=cli_state)

    # H1: dry_run catches falsy non-bool `until` at iter 2 even when iter 2 is
    # a valid boolean `true`.
    m_h1 = os.path.join(wf_dir, "h1.yaml")
    with open(m_h1, "w", encoding="utf-8") as f:
      f.write(
          "name: oss_h1_nonbool\n"
          "actions:\n"
          "  - id: work\n"
          "    python_import: actions.work\n"
          "stages:\n"
          "  - name: lp\n"
          "    repeat_until:\n"
          "      max_iterations: 2\n"
          "      until: 'payload.outputs.w.val'\n"
          "      iteration_vars:\n"
          "        v: ['', true]\n"
          "      stages:\n"
          "        - name: w\n"
          "          python_action:\n"
          "            action_id: work\n"
          "            dry_run_output:\n"
          "              val: '${loop.vars.v}'\n"
      )
    with contextlib.redirect_stdout(io.StringIO()):
      with self.assertRaises(lib.LightflowRunFailedError) as cm_h1:
        cli.dry_run(lightflow=m_h1, state_dir=cli_state)
    self.assertIn("lp__2__w", str(cm_h1.exception))

  def test_cl3_repeat_until_dry_run_status_mermaid_and_visualizer_ux(
      self,
  ) -> None:
    cli_state = os.path.join(self.temp_dir, "cl3_oss_states")
    os.makedirs(cli_state, exist_ok=True)
    wf_dir = os.path.join(self.temp_dir, "cl3_loop_wf")
    os.makedirs(wf_dir, exist_ok=True)
    with open(os.path.join(wf_dir, "actions.py"), "w", encoding="utf-8") as f:
      f.write(
          "def side(payload):\n"
          "  del payload\n"
          "  return {'side_ok': True}, 'side'\n"
          "def patch(payload, idx=0):\n"
          "  del payload\n"
          "  return {'idx': idx}, f'patch {idx}'\n"
          "def step_a(payload, idx=0):\n"
          "  del payload\n"
          "  return {'a': idx}, f'a {idx}'\n"
          "def step_b(payload, idx=0):\n"
          "  del payload\n"
          "  return {'done': idx == 1}, f'b {idx}'\n"
      )

    cli = lib.LightflowRunnerCLI()
    # 1. Mock-driven C_i deferral vs explicit --payload early exit, middle
    #    iteration collapsing (3..N-1) with interleaved outer stage,
    #    deduplicated effects (×N max), and `--json` loops summary.
    m_sub = os.path.join(wf_dir, "sub_loop.yaml")
    with open(m_sub, "w", encoding="utf-8") as f:
      f.write(
          "name: oss_cl3_sub_loop\n"
          "max_concurrency: 2\n"
          "strict_expressions: true\n"
          "actions:\n  - id: side\n"
          "    python_import: actions.side\n  - id: patch\n    python_import:"
          " actions.patch\nstages:\n  - name: side\n    effects:\n      -"
          " 'notify:slack'\n    python_action:\n      action_id: side\n     "
          " dry_run_output:\n        side_ok: true\n  - name: harden\n   "
          " repeat_until:\n      max_iterations: 5\n      until:"
          " 'payload.outputs.review.approved == true'\n      on_max_iterations:"
          " FAIL\n      include_history: true\n      iteration_vars:\n       "
          " focus:\n          - correctness\n          - edge_cases\n         "
          " - security\n          - perf\n          - final\n      stages:\n   "
          "     - name: patch\n          effects:\n            - 'write:src/'\n"
          "            - 'run:tests'\n          python_action:\n           "
          " action_id: patch\n            static_kwargs:\n              idx:"
          " '${loop.index}'\n            dry_run_output:\n              idx:"
          " '${loop.index}'\n              focus: '${loop.vars.focus}'\n       "
          " - name: review\n          run_after:\n            - patch\n        "
          '  subagent_action:\n            prompt_template: "Review pass'
          ' ${loop.index} (${loop.vars.focus})"\n            json_schema:\n   '
          "           type: object\n              required:\n                -"
          " approved\n              properties:\n                approved:\n   "
          "               type: boolean\n"
      )
    dr_buf = io.StringIO()
    with contextlib.redirect_stdout(dr_buf):
      cli.dry_run(lightflow=m_sub, state_dir=cli_state)
    dr_out = dr_buf.getvalue()
    self.assertIn(
        "=== Loop: harden (max_iterations=5, on_max_iterations=FAIL,"
        " until: payload.outputs.review.approved == true) ===",
        dr_out,
    )
    self.assertEqual(
        dr_out.count(
            "harden → patch (python_action) (×5 max): write:src/, run:tests"
        ),
        1,
    )
    self.assertIn("Stage: side", dr_out)
    self.assertIn("True on synthesized mock [DEFERRED TO RUNTIME", dr_out)
    self.assertIn("Stage: harden__1__patch", dr_out)
    self.assertIn("Stage: harden__2__patch", dr_out)
    self.assertIn("Stage: harden__5__patch", dr_out)
    self.assertNotIn("Stage: harden__3__patch", dr_out)
    self.assertNotIn("Stage: harden__4__patch", dr_out)
    self.assertIn("... [harden] iterations 3..4 validated", dr_out)
    dr_json = cli._last_json_result
    assert dr_json is not None
    self.assertEqual(dr_json["loops"][0]["simulated_iterations_run"], 5)
    self.assertIsNone(dr_json["loops"][0]["converged"])

    # Explicit seed honors early convergence!
    dr_seed = io.StringIO()
    with contextlib.redirect_stdout(dr_seed):
      cli.dry_run(
          lightflow=m_sub,
          payload='{"outputs":{"harden__1__review":{"approved":true}}}',
          state_dir=cli_state,
      )
    assert cli._last_json_result is not None
    self.assertEqual(
        cli._last_json_result["loops"][0]["simulated_iterations_run"], 1
    )
    self.assertIs(cli._last_json_result["loops"][0]["converged"], True)

    # 2. Failure inside collapsed middle iteration (iter 3) is flushed live!
    m_mid_fail = os.path.join(wf_dir, "mid_fail.yaml")
    with open(m_mid_fail, "w", encoding="utf-8") as f:
      f.write(
          "name: oss_cl3_mid_fail\n"
          "actions:\n"
          "  - id: patch\n"
          "    python_import: actions.patch\n"
          "stages:\n"
          "  - name: lp\n"
          "    repeat_until:\n"
          "      max_iterations: 5\n"
          "      until: 'false'\n"
          "      iteration_vars:\n"
          "        ok: [true, true, false, true, true]\n"
          "      stages:\n"
          "        - name: work\n"
          "          post_condition: 'payload.outputs.work.ok == true'\n"
          "          python_action:\n"
          "            action_id: patch\n"
          "            dry_run_output:\n"
          "              ok: '${loop.vars.ok}'\n"
      )
    mf_buf = io.StringIO()
    with contextlib.redirect_stdout(mf_buf):
      with self.assertRaises(lib.LightflowRunFailedError):
        cli.dry_run(lightflow=m_mid_fail, state_dir=cli_state)
    self.assertIn("Stage: lp__3__work", mf_buf.getvalue())
    self.assertIn("[WOULD FAIL]", mf_buf.getvalue())
    assert cli._last_json_result is not None
    self.assertEqual(
        cli._last_json_result["loops"][0]["simulated_iterations_run"], 2
    )

    # 3. Non-loop dry_run omits `loops`; visualizer omits `loop_metadata`.
    m_plain = os.path.join(wf_dir, "plain.yaml")
    with open(m_plain, "w", encoding="utf-8") as f:
      f.write(
          "name: oss_cl3_plain\n"
          "actions:\n"
          "  - id: side\n"
          "    python_import: actions.side\n"
          "stages:\n"
          "  - name: only\n"
          "    python_action:\n"
          "      action_id: side\n"
          "      dry_run_output:\n"
          "        side_ok: true\n"
      )
    with contextlib.redirect_stdout(io.StringIO()):
      cli.dry_run(lightflow=m_plain, state_dir=cli_state)
    assert cli._last_json_result is not None
    self.assertNotIn("loops", cli._last_json_result)
    self.assertNotIn('"loop_metadata"', cli.visualize(lightflow=m_plain))

    # 4. Compact `status` trailing-SKIPPED collapsing + Mermaid collision-safe
    #    subgraph + visualizer `loop_metadata` & secret redaction.
    m_stat = os.path.join(wf_dir, "stat_loop.yaml")
    with open(m_stat, "w", encoding="utf-8") as f:
      f.write(
          "name: oss_cl3_stat\n"
          "secret_keys:\n"
          "  - api_key\n"
          "max_concurrency: 2\n"
          "strict_expressions: true\n"
          "actions:\n"
          "  - id: side\n"
          "    python_import: actions.side\n"
          "  - id: step_a\n"
          "    python_import: actions.step_a\n"
          "  - id: step_b\n"
          "    python_import: actions.step_b\n"
          "stages:\n"
          "  - name: loop_lp\n"
          "    python_action:\n"
          "      action_id: side\n"
          "  - name: lp\n"
          "    repeat_until:\n"
          "      max_iterations: 4\n"
          "      until: 'payload.outputs.b.done == true'\n"
          "      stages:\n"
          "        - name: a\n"
          "          effects:\n"
          "            - 'touch:file'\n"
          "          python_action:\n"
          "            action_id: step_a\n"
          "            static_kwargs:\n"
          "              idx: '${loop.index}'\n"
          "        - name: b\n"
          "          run_after:\n"
          "            - a\n"
          "          python_action:\n"
          "            action_id: step_b\n"
          "            static_kwargs:\n"
          "              idx: '${loop.index}'\n"
      )
    start_buf = io.StringIO()
    with contextlib.redirect_stdout(start_buf):
      cli.start(
          lightflow=m_stat,
          log_id="oss_cl3_stat_run",
          payload='{"api_key":"OSS-SECRET-888"}',
          state_dir=cli_state,
      )
    self.assertEqual(
        start_buf.getvalue().count("lp → a (×4 max): touch:file"), 1
    )

    st_buf = io.StringIO()
    with contextlib.redirect_stdout(st_buf):
      cli.status(log_id="oss_cl3_stat_run", state_dir=cli_state)
    st_out = st_buf.getvalue()
    self.assertIn("✅ loop_lp: completed", st_out)
    self.assertIn(
        "⏭️ lp: iterations 2..4 skipped (3 iterations, 6 stages)", st_out
    )
    self.assertNotIn("lp__2__a:", st_out)
    self.assertIn("✅ lp: completed (1/4 iterations, converged)", st_out)
    assert cli._last_json_result is not None
    self.assertIn("lp__4__b", cli._last_json_result["stages"])

    stv_buf = io.StringIO()
    with contextlib.redirect_stdout(stv_buf):
      cli.status(log_id="oss_cl3_stat_run", verbose=True, state_dir=cli_state)
    self.assertIn("lp__2__a: skipped", stv_buf.getvalue())
    self.assertIn(
        'subgraph loop_lp_2 ["repeat_until: lp (max 4)"]', stv_buf.getvalue()
    )

    viz_html = cli.visualize(log_id="oss_cl3_stat_run", state_dir=cli_state)
    self.assertIn('"loop_metadata"', viz_html)
    self.assertIn("wf-loops-bar", viz_html)
    self.assertNotIn("OSS-SECRET-888", viz_html)
    # Non-loop HTML must not embed static <option id="type-filter-loop">.
    self.assertNotIn('id="type-filter-loop"', cli.visualize(lightflow=m_plain))

    # 5. Paused loop does NOT collapse unstarted trailing iterations in status.
    m_paused = os.path.join(wf_dir, "paused_loop.yaml")
    with open(m_paused, "w", encoding="utf-8") as f:
      f.write(
          "name: oss_cl3_paused\n"
          "stages:\n"
          "  - name: lp\n"
          "    repeat_until:\n"
          "      max_iterations: 3\n"
          "      until: 'payload.outputs.gate.done == true'\n"
          "      stages:\n"
          "        - name: gate\n"
          "          operator_action:\n"
          "            instructions_template: 'Iter ${loop.index}'\n"
          "            json_schema:\n"
          "              type: object\n"
          "              required: [done]\n"
          "              properties:\n"
          "                done:\n"
          "                  type: boolean\n"
      )
    with contextlib.redirect_stdout(io.StringIO()):
      with self.assertRaises(engine.OperatorActionSuspended):
        cli.start(
            lightflow=m_paused, log_id="oss_cl3_pause", state_dir=cli_state
        )
    pst_buf = io.StringIO()
    with contextlib.redirect_stdout(pst_buf):
      with self.assertRaises(lib.LightflowAlreadyPausedError):
        cli.status(log_id="oss_cl3_pause", state_dir=cli_state)
    self.assertIn("⏸️ lp__1__gate: paused", pst_buf.getvalue())
    self.assertIn("⬜ lp__2__gate: not started", pst_buf.getvalue())
    self.assertNotIn("iterations 2..3 skipped", pst_buf.getvalue())

    # 6. H1: Conjoined inner `run_if` under synthesized-mock deferral catches
    #    broken expressions & honors deterministic false + seed keys.
    m_h1 = os.path.join(wf_dir, "h1_inner.yaml")
    with open(m_h1, "w", encoding="utf-8") as f:
      f.write(
          "name: oss_cl3_h1_inner\nstrict_expressions: true\nactions:\n  - id:"
          " patch\n    python_import: actions.patch\nstages:\n  - name: lp\n   "
          " repeat_until:\n      max_iterations: 3\n      until:"
          " 'payload.outputs.review.approved == true'\n      stages:\n        -"
          " name: patch\n          run_if: 'loop.is_first ||"
          " loop.prev.patch.nonexistent == true'\n          python_action:\n   "
          "         action_id: patch\n            dry_run_output:\n            "
          "  idx: 1\n        - name: review\n          run_after: [patch]\n    "
          "      subagent_action:\n            prompt_template: 'Review"
          " ${loop.index}'\n            json_schema:\n              type:"
          " object\n              required: [approved]\n             "
          " additionalProperties: false\n              properties:\n           "
          "     approved:\n                  type: boolean\n"
      )
    with contextlib.redirect_stdout(io.StringIO()):
      with self.assertRaises(lib.LightflowRunFailedError) as cm_h1:
        cli.dry_run(lightflow=m_h1, state_dir=cli_state)
    self.assertIn("lp__2__patch", str(cm_h1.exception))

    # 7. Secret redaction across dry_run, start, status (verbose Mermaid + JSON
    #    paused_gates), Mermaid HTML/newline escaping, post-completion status
    #    footer suppression, and raw visualizer iteration_vars redaction.
    m_sec = os.path.join(wf_dir, "sec_all.yaml")
    with open(m_sec, "w", encoding="utf-8") as f:
      f.write(
          "name: oss_sec_all\nsecret_keys: [api_key]\nactions:\n  - id: patch\n"
          "    python_import: actions.patch\nstages:\n  - name: work\n   "
          " repeat_until:\n      max_iterations: 2\n      until:"
          ' "payload.outputs.step.done == true && loop.vars.tag =='
          " 'OSS_SEC_999'\"\n      iteration_vars:\n        tag: [OSS_SEC_999,"
          " OTHER]\n      stages:\n        - name: step\n          description:"
          " Step using OSS_SEC_999\n          effects:\n            -"
          " write:OSS_SEC_999\n          python_action:\n            action_id:"
          " patch\n        - name: gate\n          run_after: [step]\n         "
          " post_condition: 'payload.outputs.gate.code == loop.vars.tag'\n     "
          "     operator_action:\n            instructions_template: 'Check"
          " ${loop.vars.tag}'\n            json_schema:\n              type:"
          " object\n              required: [code]\n              properties:\n"
          "                code:\n                  type: string\n"
      )
    sec_dr_buf = io.StringIO()
    with contextlib.redirect_stdout(sec_dr_buf):
      cli.dry_run(
          lightflow=m_sec,
          payload='{"api_key":"OSS_SEC_999"}',
          state_dir=cli_state,
      )
    self.assertNotIn("OSS_SEC_999", sec_dr_buf.getvalue())
    assert cli._last_json_result is not None
    self.assertNotIn("OSS_SEC_999", json.dumps(cli._last_json_result))

    sec_st_buf = io.StringIO()
    with (
        contextlib.redirect_stdout(sec_st_buf),
        self.assertRaises(engine.OperatorActionSuspended) as cm_oss_gate,
    ):
      cli.start(
          lightflow=m_sec,
          log_id="oss_sec_all_run",
          payload='{"api_key":"OSS_SEC_999"}',
          state_dir=cli_state,
      )
    self.assertNotIn("OSS_SEC_999", sec_st_buf.getvalue())
    self.assertNotIn("OSS_SEC_999", str(cm_oss_gate.exception))

    sec_sv_buf = io.StringIO()
    with (
        contextlib.redirect_stdout(sec_sv_buf),
        self.assertRaises(lib.LightflowAlreadyPausedError),
    ):
      cli.status(log_id="oss_sec_all_run", verbose=True, state_dir=cli_state)
    self.assertNotIn("OSS_SEC_999", sec_sv_buf.getvalue())
    assert cli._last_json_result is not None
    self.assertNotIn("OSS_SEC_999", json.dumps(cli._last_json_result))

    wf_xss_mmd = schema.Lightflow.from_dict({
        "name": "xss_mmd",
        "stages": [
            {"name": "a"},
            {
                "name": "b",
                "run_after": ["a"],
                "run_if": "payload.x == '</script><img src=x>\nline2'",
            },
        ],
    })
    mmd_xss = lib.generate_status_mermaid(wf_xss_mmd)
    self.assertNotIn("</script>", mmd_xss)
    self.assertIn("&lt;/script&gt;&lt;img", mmd_xss)

    # Post-completion bump suppresses `Continue with: ... resume` in status.
    with open(m_stat, "r", encoding="utf-8") as f:
      orig_stat_yaml = f.read()
    with open(m_stat, "w", encoding="utf-8") as f:
      f.write(orig_stat_yaml.replace("max_iterations: 4", "max_iterations: 5"))
    bump_out, bump_err = io.StringIO(), io.StringIO()
    with (
        contextlib.redirect_stdout(bump_out),
        contextlib.redirect_stderr(bump_err),
        self.assertRaises(lib.LightflowRunFailedError) as cm_oss_bump,
    ):
      cli.status(log_id="oss_cl3_stat_run", state_dir=cli_state)
    self.assertIn("already completed", str(cm_oss_bump.exception))
    self.assertNotIn("Continue with:", str(cm_oss_bump.exception))
    self.assertIn(": INCOMPATIBLE", bump_out.getvalue())
    self.assertNotIn("will be audited on resume", bump_out.getvalue())
    assert cli._last_json_result is not None
    self.assertIsNone(cli._last_json_result["resume_command"])
    self.assertIn("already completed", cli._last_json_result["error"])

    # Parallel inner join in a converged repeat_until suppresses false-positive
    # NONE_FAILED hint, and Mermaid prefixes loop inner descriptions.
    m_pj = os.path.join(wf_dir, "par_join_loop.yaml")
    with open(m_pj, "w", encoding="utf-8") as f:
      f.write(
          "name: oss_par_join\nstrict_expressions: true\nmax_concurrency: 2\n"
          "actions:\n  - id: patch\n    python_import: actions.patch\n"
          "stages:\n  - name: lp\n    repeat_until:\n      max_iterations: 2\n"
          "      until: 'payload.outputs.join.done == true'\n      stages:\n"
          "        - name: a\n          description: Branch A\n"
          "          python_action:\n            action_id: patch\n"
          "            dry_run_output:\n              ok: true\n"
          "        - name: b\n          description: Branch B\n"
          "          python_action:\n            action_id: patch\n"
          "            dry_run_output:\n              ok: true\n"
          "        - name: join\n          description: Join A and B\n"
          "          run_after: [a, b]\n          python_action:\n"
          "            action_id: patch\n"
          "            dry_run_output:\n              done: true\n"
      )
    pj_buf = io.StringIO()
    with contextlib.redirect_stdout(pj_buf):
      cli.dry_run(lightflow=m_pj, state_dir=cli_state)
    self.assertNotIn("complementary run_if branches", pj_buf.getvalue())
    pj_mmd = lib.generate_status_mermaid(engine.load_lightflow(m_pj))
    self.assertIn("[1/2] a: Branch A", pj_mmd)
    self.assertIn("[2/2] join: Join A and B", pj_mmd)

    raw_viz = visualizer.generate_visualizer_html({
        "name": "raw_iv_viz",
        "secret_keys": ["tok"],
        "stages": [{
            "name": "lp",
            "repeat_until": {
                "max_iterations": 1,
                "until": "true",
                "iteration_vars": {"tok": ["RAW_OSS_IV_SEC_777"]},
                "stages": [{"name": "s", "python_action": {"action_id": "a"}}],
            },
        }],
    })
    self.assertNotIn("RAW_OSS_IV_SEC_777", raw_viz)
    self.assertIn("setInspector(false);", raw_viz)

    # Paused run with incompatible loop bump reports INCOMPATIBLE & clears
    # resume_command in both plain text and JSON.
    m_pb = os.path.join(wf_dir, "pause_bump.yaml")
    with open(m_pb, "w", encoding="utf-8") as f:
      f.write(
          "name: pause_bump_wf\nactions:\n"
          "  - id: patch\n    python_import: actions.patch\n"
          "stages:\n  - name: lp\n    repeat_until:\n"
          "      max_iterations: 2\n"
          "      until: 'payload.outputs.a.idx == 0'\n"
          "      stages:\n"
          "        - name: a\n          python_action:\n"
          "            action_id: patch\n"
          "  - name: signoff\n    run_after: [lp]\n"
          "    operator_action:\n"
          "      instructions: \"'Approve'\"\n"
      )
    with self.assertRaises(engine.OperatorActionSuspended):
      with contextlib.redirect_stdout(io.StringIO()):
        cli.start(lightflow=m_pb, log_id="pb_run", state_dir=cli_state)
    with open(m_pb, "r", encoding="utf-8") as f:
      bumped_pb = f.read().replace("max_iterations: 2", "max_iterations: 3")
    with open(m_pb, "w", encoding="utf-8") as f:
      f.write(bumped_pb)
    pb_buf = io.StringIO()
    with self.assertRaises(lib.LightflowRunFailedError):
      with contextlib.redirect_stdout(pb_buf):
        cli.status(log_id="pb_run", state_dir=cli_state)
    pb_out = pb_buf.getvalue()
    self.assertIn(": INCOMPATIBLE", pb_out)
    self.assertNotIn("Resume with:", pb_out)
    pb_json = cli._last_json_result
    assert pb_json is not None
    self.assertEqual(pb_json["state"], "INCOMPATIBLE")
    self.assertIsNone(pb_json["resume_command"])
    self.assertIsNone(pb_json["paused_gates"][0]["resume_command"])

    # dry_run clears deferred_status_stages when iter-2+ inner_run_if is False.
    m_ds = os.path.join(wf_dir, "def_skip.yaml")
    with open(m_ds, "w", encoding="utf-8") as f:
      f.write(
          "name: def_skip_wf\nstrict_expressions: true\nactions:\n  - id:"
          " patch\n    python_import: actions.patch\nstages:\n  - name: lp\n   "
          " repeat_until:\n      max_iterations: 2\n      until:"
          " 'payload.outputs.rev.ok == true'\n      stages:\n        - name:"
          " opt\n          run_if: 'false'\n          python_action:\n         "
          "   action_id: patch\n            dry_run_output:\n              val:"
          " 1\n        - name: follow\n          run_after: [opt]\n         "
          " trigger_rule: NONE_FAILED\n          run_if: \"succeeded('opt') &&"
          ' payload.outputs.opt.val > 0"\n          python_action:\n          '
          "  action_id: patch\n            dry_run_output:\n              ok:"
          " true\n        - name: rev\n          run_after: [follow]\n         "
          " trigger_rule: NONE_FAILED\n          subagent_action:\n           "
          " prompt: \"'Check'\"\n            json_schema:\n              type:"
          " object\n              required: [ok]\n              properties:\n  "
          "              ok:\n                  type: boolean\n"
      )
    ds_buf = io.StringIO()
    with contextlib.redirect_stdout(ds_buf):
      cli.dry_run(lightflow=m_ds, state_dir=cli_state)
    self.assertNotIn("[WOULD FAIL]", ds_buf.getvalue())

  def test_cl4_adversarial_code_hardening_hero_example_e2e(self) -> None:
    oss_root = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
    manifest = os.path.join(
        oss_root, "examples", "adversarial_code_hardening", "lightflow.yaml"
    )
    cli_state = os.path.join(self.temp_dir, "cl4_hero_state")
    work_dir = os.path.join(self.temp_dir, "cl4_hero_work")
    os.makedirs(cli_state, exist_ok=True)

    calls: list[str] = []

    def _reviewer(req: Any) -> dict[str, Any]:
      calls.append(req.stage_name)
      self.assertEqual(req.toolset, "READ_ONLY")
      if req.stage_name == "harden__1__review":
        self.assertIn("Pass 1/4 (correctness)", req.role)
        self.assertIn("none (initial pass)", req.prompt)
        return {
            "verdict": "REVISE",
            "score": 7.5,
            "summary": "Reject non-ASCII digits.",
            "findings": ["Use isascii() and isdigit()"],
        }
      self.assertEqual(req.stage_name, "harden__2__review")
      self.assertIn("Pass 2/4 (edge_cases)", req.role)
      self.assertIn("Use isascii() and isdigit()", req.prompt)
      return {
          "verdict": "SHIP",
          "score": 9.5,
          "summary": "Edge cases handled cleanly.",
          "findings": [],
      }

    cli = lib.LightflowRunnerCLI(subagent_executor=_reviewer)
    dr_buf = io.StringIO()
    with contextlib.redirect_stdout(dr_buf):
      cli.dry_run(
          lightflow=manifest,
          payload=json.dumps({"work_dir": work_dir}),
          state_dir=cli_state,
      )
    self.assertIn("=== Loop: harden (max_iterations=4", dr_buf.getvalue())
    self.assertEqual(
        dr_buf.getvalue().count(
            "harden → patch_and_test (python_action) (×4 max):"
            " write:candidate.py"
        ),
        1,
    )
    self.assertIn("... [harden] iteration 3 validated", dr_buf.getvalue())

    with contextlib.redirect_stdout(io.StringIO()):
      cli.start(
          lightflow=manifest,
          log_id="oss_hero_harden",
          payload=json.dumps({"work_dir": work_dir}),
          state_dir=cli_state,
      )
    self.assertEqual(calls, ["harden__1__review", "harden__2__review"])
    report_path = os.path.join(work_dir, "hardening_report.md")
    self.assertTrue(os.path.isfile(report_path))
    with open(report_path, "r", encoding="utf-8") as f:
      report = f.read()
    self.assertIn("(2/4 iterations)", report)
    self.assertIn("`SHIP` (score `9.5`)", report)

    st_buf = io.StringIO()
    with contextlib.redirect_stdout(st_buf):
      cli.status(log_id="oss_hero_harden", state_dir=cli_state)
    self.assertIn(
        "⏭️ harden: iterations 3..4 skipped (2 iterations, 4 stages)",
        st_buf.getvalue(),
    )
    self.assertIn(
        "✅ harden: completed (2/4 iterations, converged)", st_buf.getvalue()
    )
    viz_html = cli.visualize(log_id="oss_hero_harden", state_dir=cli_state)
    self.assertIn('"loop_metadata"', viz_html)
    self.assertIn("wf-loops-bar", viz_html)

    # Exhaustion (on_max_iterations: FAIL) -> bump max_iterations -> resume
    # continues from pass 3 without repeating completed passes 1..2.
    bump_dir = os.path.join(self.temp_dir, "cl4_hero_bump")
    os.makedirs(bump_dir, exist_ok=True)
    with open(manifest, "r", encoding="utf-8") as f:
      base_yaml = f.read()
    # Keep protected_paths valid in temp copy.
    for fn in ("actions.py",):
      src_fn = os.path.join(os.path.dirname(manifest), fn)
      with open(src_fn, "r", encoding="utf-8") as sf:
        with open(os.path.join(bump_dir, fn), "w", encoding="utf-8") as df:
          df.write(sf.read())
    bump_yaml_2 = re.sub(
        r"^[ \t]*- (?:security|final_polish)\n",
        "",
        base_yaml.replace("max_iterations: 4", "max_iterations: 2"),
        flags=re.MULTILINE,
    )
    bump_manifest = os.path.join(bump_dir, "lightflow.yaml")
    with open(bump_manifest, "w", encoding="utf-8") as f:
      f.write(bump_yaml_2)
    bump_calls: list[str] = []

    def _bump_reviewer(req: Any) -> dict[str, Any]:
      bump_calls.append(req.stage_name)
      if req.stage_name in ("harden__1__review", "harden__2__review"):
        return {
            "verdict": "REVISE",
            "score": 8.0,
            "summary": "Need one more pass.",
            "findings": ["Tighten length check"],
        }
      return {
          "verdict": "SHIP",
          "score": 9.4,
          "summary": "Pass 3 converged.",
          "findings": [],
      }

    bump_cli = lib.LightflowRunnerCLI(subagent_executor=_bump_reviewer)
    bump_work = os.path.join(self.temp_dir, "cl4_hero_bump_work")
    with contextlib.redirect_stdout(io.StringIO()):
      with self.assertRaises(lib.LightflowRunFailedError):
        bump_cli.start(
            lightflow=bump_manifest,
            log_id="oss_hero_bump",
            payload=json.dumps({"work_dir": bump_work}),
            state_dir=cli_state,
        )
    self.assertEqual(bump_calls, ["harden__1__review", "harden__2__review"])
    bump_yaml_3 = re.sub(
        r"^[ \t]*- final_polish\n",
        "",
        base_yaml.replace("max_iterations: 4", "max_iterations: 3"),
        flags=re.MULTILINE,
    )
    with open(bump_manifest, "w", encoding="utf-8") as f:
      f.write(bump_yaml_3)
    with contextlib.redirect_stdout(io.StringIO()):
      bump_cli.resume(log_id="oss_hero_bump", state_dir=cli_state)
    self.assertEqual(
        bump_calls,
        ["harden__1__review", "harden__2__review", "harden__3__review"],
    )
    # Rollback action cleans up temporary report safely.
    hero_acts_spec = importlib.util.spec_from_file_location(
        "adversarial_code_hardening_actions",
        os.path.join(os.path.dirname(manifest), "actions.py"),
    )
    assert hero_acts_spec is not None and hero_acts_spec.loader is not None
    hero_acts = importlib.util.module_from_spec(hero_acts_spec)
    hero_acts_spec.loader.exec_module(hero_acts)

    rb_out, rb_msg = hero_acts.rollback_summary(
        {"outputs": {"prepare": {"work_dir": work_dir}}}
    )
    self.assertTrue(rb_out["removed_report"])
    self.assertIn("Rollback removed", rb_msg)
    self.assertFalse(os.path.exists(report_path))

    # Path-safety checks on hero example actions.
    def_out, _ = hero_acts.prepare_workspace({})
    try:
      self.assertTrue(os.path.isdir(def_out["work_dir"]))
      if os.name == "posix":
        self.assertEqual(os.lstat(def_out["work_dir"]).st_mode & 0o077, 0)
    finally:
      shutil.rmtree(def_out["work_dir"], ignore_errors=True)
    for bad_mod in ("", ".", "..", "../evil.py", "/etc/passwd"):
      with self.assertRaises(ValueError):
        hero_acts.prepare_workspace(
            {"work_dir": work_dir, "target_module": bad_mod}
        )

  def test_pre_v1_polish_oss_parity(self):
    cli_state = os.path.join(self.temp_dir, "oss_polish_state")
    os.makedirs(cli_state, exist_ok=True)
    custom_dispatch = os.path.join(self.temp_dir, "oss_polish_dispatch")
    os.makedirs(custom_dispatch, exist_ok=True)

    # 1. Custom LIGHTFLOW_DISPATCH_DIR persists in .dispatch_root across
    #    status/resume/cleanup even when LIGHTFLOW_DISPATCH_DIR is unset.
    m_sub = os.path.join(self.temp_dir, "polish_sub.yaml")
    with open(m_sub, "w", encoding="utf-8") as f:
      f.write(
          "name: oss_polish_sub\n"
          "strict_expressions: true\n"
          "max_concurrency: 2\n"
          "stages:\n"
          "  - name: sub_a\n"
          "    subagent_action:\n"
          "      prompt_template: |\n"
          "        First prompt line\n"
          "        Second prompt line\n"
          "      json_schema:\n"
          "        type: object\n"
          "        required: [ok]\n"
          "        properties:\n"
          "          ok:\n"
          "            type: boolean\n"
          "  - name: sub_b\n"
          "    subagent_action:\n"
          "      prompt: \"'Check b'\"\n"
          "      json_schema:\n"
          "        type: object\n"
          "        required: [ok]\n"
          "        properties:\n"
          "          ok:\n"
          "            type: boolean\n"
      )
    cli = lib.LightflowRunnerCLI()
    with mock.patch.dict(
        os.environ, {"LIGHTFLOW_DISPATCH_DIR": custom_dispatch}
    ):
      with contextlib.redirect_stdout(io.StringIO()):
        with self.assertRaises(lib.LightflowSubagentDispatchedError) as exc1:
          cli.start(lightflow=m_sub, log_id="oss_pers", state_dir=cli_state)
    did1 = exc1.exception.bundle.dispatch_id
    pm = lib.PassportManager("oss_pers", state_root=cli_state)
    self.assertTrue(
        os.path.isfile(os.path.join(pm.resolved_path, ".dispatch_root"))
    )

    with mock.patch.dict(os.environ, {"LIGHTFLOW_DISPATCH_DIR": ""}):
      d_dir = engine.subagent_dispatch.dispatch_dir_for_run(
          pm.resolved_path, create_root=False
      )
      self.assertTrue(d_dir.startswith(os.path.abspath(custom_dispatch)))
      with contextlib.redirect_stdout(io.StringIO()):
        with self.assertRaises(lib.LightflowRunFailedError):
          cli.resume(
              log_id="oss_pers",
              stage="sub_a",
              status="FAILED",
              error=(
                  "Long failure description exceeding 140 characters "
                  + ("x" * 160)
                  + " [tail-preserved]"
              ),
              state_dir=cli_state,
          )
      # failed_reasons in JSON is not truncated.
      fr_json = cli._last_json_result
      assert fr_json is not None
      self.assertIn(
          "[tail-preserved]",
          fr_json["failed_reasons"]["sub_a"],
      )
      # redispatch names both latest batch and earlier accepted batch.
      with self.assertRaisesRegex(
          ValueError,
          r"earlier in-flight batch receipt\(s\) also accepted:.*"
          + re.escape(did1),
      ):
        cli.resume(
            log_id="oss_pers",
            stage="sub_a",
            redispatch=True,
            state_dir=cli_state,
        )
      engine.subagent_dispatch.write_stage_receipt(
          d_dir, did1, "sub_b", "COMPLETED", output={"ok": True}
      )
      with contextlib.redirect_stdout(io.StringIO()):
        with self.assertRaises(lib.LightflowSubagentDispatchedError):
          cli.resume(
              log_id="oss_pers",
              stage="sub_a",
              redispatch=True,
              state_dir=cli_state,
          )
      with contextlib.redirect_stdout(io.StringIO()):
        cli.resume(
            log_id="oss_pers",
            stage="sub_a",
            payload='{"ok": true}',
            state_dir=cli_state,
        )
      with contextlib.redirect_stdout(io.StringIO()):
        cli.cleanup(log_id="oss_pers", state_dir=cli_state)
      self.assertFalse(os.path.exists(d_dir))

    # 2. status --json NOT_FOUND includes log_id and state_dir.
    nf_out = io.StringIO()
    with (
        contextlib.redirect_stdout(nf_out),
        contextlib.redirect_stderr(io.StringIO()),
        self.assertRaises(SystemExit) as nf_cm,
    ):
      runner_mod.run_cli([
          "status",
          "--log_id=oss_no_such_run",
          f"--state_dir={cli_state}",
          "--json",
      ])
    self.assertEqual(nf_cm.exception.code, 3)
    nf_doc = json.loads(nf_out.getvalue())
    self.assertEqual(nf_doc["state"], "NOT_FOUND")
    self.assertEqual(nf_doc["log_id"], "oss_no_such_run")
    self.assertEqual(nf_doc["state_dir"], os.path.abspath(cli_state))

    # 3. dry_run=True returning NaN or non-dict fails dry_run (exit 1),
    #    while multi-line prompt_template renders indented & template errors
    #    report only the failing hole.
    acts_dir = os.path.join(self.temp_dir, "oss_bad_dry")
    os.makedirs(acts_dir, exist_ok=True)
    with open(os.path.join(acts_dir, "actions.py"), "w", encoding="utf-8") as f:
      f.write(
          "def bad_nan(payload, dry_run=False):\n"
          "  return {'x': float('nan')}, 'nan'\n"
          "def bad_type(payload, dry_run=False):\n"
          "  return [1, 2, 3]\n"
      )
    m_bad = os.path.join(acts_dir, "lightflow.yaml")
    with open(m_bad, "w", encoding="utf-8") as f:
      f.write(
          "name: oss_bad_dry_wf\n"
          "actions:\n"
          "  - id: bad_nan\n"
          "    python_import: actions.bad_nan\n"
          "  - id: bad_type\n"
          "    python_import: actions.bad_type\n"
          "stages:\n"
          "  - name: s_nan\n"
          "    python_action:\n"
          "      action_id: bad_nan\n"
          "  - name: s_type\n"
          "    python_action:\n"
          "      action_id: bad_type\n"
      )
    bad_buf = io.StringIO()
    with (
        contextlib.redirect_stdout(bad_buf),
        self.assertRaises(lib.LightflowRunFailedError),
    ):
      cli.dry_run(lightflow=m_bad, state_dir=cli_state)
    self.assertIn("Dry-Run Output: [INVALID RETURN]", bad_buf.getvalue())
    self.assertIn("Expected dict, got list", bad_buf.getvalue())

    # 4. Compact Mermaid loop edges + YAML effects dict hint.
    m_lp = os.path.join(self.temp_dir, "oss_compact_mermaid.yaml")
    with open(m_lp, "w", encoding="utf-8") as f:
      f.write(
          "name: oss_compact_lp\n"
          "strict_expressions: true\n"
          "actions:\n"
          "  - id: noop\n"
          "    python_import: actions.noop\n"
          "stages:\n"
          "  - name: lp\n"
          "    repeat_until:\n"
          "      max_iterations: 2\n"
          "      until: 'payload.outputs.step.done == true'\n"
          "      stages:\n"
          "        - name: step\n"
          "          python_action:\n"
          "            action_id: noop\n"
          "            dry_run_output:\n"
          "              done: false\n"
      )
    ren_buf = io.StringIO()
    with contextlib.redirect_stdout(ren_buf):
      cli.render(lightflow=m_lp)
    self.assertIn(
        "if: !(payload.outputs.step.done == true)", ren_buf.getvalue()
    )
    self.assertNotIn("!failed('lp__1__step')", ren_buf.getvalue())

    with self.assertRaisesRegex(
        ValueError, r'quote YAML strings containing ": "'
    ):
      schema.Lightflow.from_dict({
          "name": "bad_eff",
          "stages": [{
              "name": "s1",
              "effects": [{"file": "writes report.md"}],
              "operator_action": {"instructions": "'ok'"},
          }],
      })

    # 5. OSS parity: visualize loop compat warning, multi-line indentation,
    #    multi-line gate schema newline, and corrupt .dispatch_root cleanup.
    m_ml = os.path.join(self.temp_dir, "oss_ml_viz.yaml")
    with open(
        os.path.join(self.temp_dir, "ml_acts.py"), "w", encoding="utf-8"
    ) as f:
      f.write("def step(payload):\n  return {'done': False}, 'ok'\n")
    with open(m_ml, "w", encoding="utf-8") as f:
      f.write(
          "name: oss_ml_viz_wf\n"
          "strict_expressions: true\n"
          "actions:\n"
          "  - id: step\n"
          "    python_import: ml_acts.step\n"
          "stages:\n"
          "  - name: gate_ml\n"
          "    operator_action:\n"
          "      instructions_template: |\n"
          "        Line A\n"
          "        Line B\n"
          "      json_schema:\n"
          "        type: object\n"
          "        required: [a, b]\n"
          "        properties:\n"
          "          a:\n"
          "            type: integer\n"
          "          b:\n"
          "            type: integer\n"
          "  - name: lp\n"
          "    run_after: [gate_ml]\n"
          "    repeat_until:\n"
          "      max_iterations: 2\n"
          "      until: 'payload.outputs.w.done == true'\n"
          "      stages:\n"
          "        - name: w\n"
          "          python_action:\n"
          "            action_id: step\n"
          "            dry_run_output:\n"
          "              done: false\n"
      )
    dry_ml = io.StringIO()
    with contextlib.redirect_stdout(dry_ml):
      cli.dry_run(lightflow=m_ml, state_dir=cli_state)
    self.assertIn("    Instructions: Line A\n      Line B", dry_ml.getvalue())
    with contextlib.redirect_stdout(io.StringIO()):
      with self.assertRaises(engine.OperatorActionSuspended):
        cli.start(lightflow=m_ml, log_id="oss_ml", state_dir=cli_state)
    st_ml = io.StringIO()
    with (
        contextlib.redirect_stdout(st_ml),
        self.assertRaises(lib.LightflowAlreadyPausedError),
    ):
      cli.status(log_id="oss_ml", state_dir=cli_state)
    self.assertIn("  Instructions: Line A\n    Line B", st_ml.getvalue())
    with self.assertRaisesRegex(
        ValueError, r"\n\(gate remains PAUSED; fix --payload and retry\)\."
    ):
      cli.resume(
          log_id="oss_ml",
          stage="gate_ml",
          resolution="APPROVE",
          payload="{}",
          state_dir=cli_state,
      )
    with contextlib.redirect_stdout(io.StringIO()):
      cli.resume(
          log_id="oss_ml",
          stage="gate_ml",
          resolution="APPROVE",
          payload='{"a": 1, "b": 2}',
          state_dir=cli_state,
      )
    with open(m_ml, "r", encoding="utf-8") as f:
      shrunk = f.read().replace("max_iterations: 2", "max_iterations: 1")
    with open(m_ml, "w", encoding="utf-8") as f:
      f.write(shrunk)
    viz_err = io.StringIO()
    with contextlib.redirect_stderr(viz_err):
      cli.visualize(log_id="oss_ml", state_dir=cli_state)
    self.assertIn("max_iterations", viz_err.getvalue())
    self.assertIn("warning", cli._last_json_result or {})

    # Corrupt .dispatch_root warns on stderr and does not wedge cleanup.
    ml_pm = lib.PassportManager("oss_ml", state_root=cli_state)
    with open(
        os.path.join(ml_pm.resolved_path, ".dispatch_root"),
        "w",
        encoding="utf-8",
    ) as f:
      f.write("not/absolute\n")
    cl_err = io.StringIO()
    with (
        contextlib.redirect_stdout(io.StringIO()),
        contextlib.redirect_stderr(cl_err),
    ):
      cli.cleanup(log_id="oss_ml", state_dir=cli_state)
    self.assertIn("Skipping untrusted or corrupt", cl_err.getvalue())
    self.assertFalse(os.path.exists(ml_pm.resolved_path))

  def test_subagent_resume_non_serializable_error_redacts_static_secrets(self):
    secret_val = "STATIC_SUBAGENT_SECRET_99182"
    manifest = os.path.join(self.temp_dir, "static_secret_resume.yaml")
    with open(manifest, "w", encoding="utf-8") as f:
      f.write(
          "name: static_secret_resume\n"
          "secret_keys:\n"
          "  - api_key\n"
          "actions:\n"
          "  - id: noop\n"
          f"    python_import: {__name__}.act_step_1\n"
          "stages:\n"
          "  - name: review\n"
          "    subagent_action:\n"
          "      prompt: \"'Review'\"\n"
          "  - name: finish\n"
          "    run_after: [review]\n"
          "    python_action:\n"
          "      action_id: noop\n"
          "      static_kwargs:\n"
          f"        api_key: {secret_val}\n"
      )
    sd = os.path.join(self.temp_dir, "secret_resume_state")
    cli = lib.LightflowRunnerCLI()
    with (
        contextlib.redirect_stdout(io.StringIO()),
        self.assertRaises(lib.LightflowSubagentDispatchedError),
    ):
      cli.start(lightflow=manifest, log_id="sec_sub_run", state_dir=sd)
    with mock.patch.object(
        engine.payload_lib,
        "validate_payload_serializable",
        autospec=True,
        side_effect=ValueError(f"cannot encode {secret_val}"),
    ):
      with self.assertRaises(ValueError) as ctx:
        cli.resume(
            log_id="sec_sub_run",
            stage="review",
            payload='{"ok": true}',
            state_dir=sd,
        )
    self.assertIn("not serializable", str(ctx.exception))
    self.assertIn("<redacted>", str(ctx.exception))
    self.assertNotIn(secret_val, str(ctx.exception))
    self.assertIsNone(ctx.exception.__cause__)

  def test_repeat_until_dry_run_loop_kwarg_parity(self) -> None:
    seen_dry: list[dict[str, Any]] = []
    non_dry_called = {"n": 0}

    def dry_step(payload, dry_run=False, loop=None):
      self.assertTrue(dry_run)
      self.assertIsNotNone(loop)
      seen_dry.append(copy.deepcopy(loop))
      prev_v = loop["prev"].get("step", {}).get("val", 0)
      payload["val"] = prev_v + loop["vars"]["inc"]
      return payload, f"dry-{loop['index']}"

    def sibling_b(payload, dry_run=False, loop=None):
      self.assertTrue(dry_run)
      self.assertIsNotNone(loop)
      seen_dry.append(copy.deepcopy(loop))
      return {"b_idx": loop["index"]}, "sib-b"

    def no_dry(payload, loop=None):
      non_dry_called["n"] += 1
      return {"x": 1}

    def join_dry(payload, dry_run=False, loop=None):
      self.assertTrue(dry_run)
      self.assertIsNotNone(loop)
      seen_dry.append(copy.deepcopy(loop))
      return {"done": loop["is_last"]}, "join"

    def poll_dry(payload, dry_run=False, loop=None):
      self.assertTrue(dry_run)
      self.assertIsNotNone(loop)
      seen_dry.append(copy.deepcopy(loop))
      return {"ready": True, "self_seen": "wait" in loop["outputs"]}, "poll"

    mod_name = "oss_dry_loop_kw_mod"
    mod: Any = types.ModuleType(mod_name)
    mod.dry_step = dry_step
    mod.sibling_b = sibling_b
    mod.no_dry = no_dry
    mod.join_dry = join_dry
    mod.poll_dry = poll_dry

    rev_schema = (
        '{"type":"object","required":["ok"],'
        '"properties":{"ok":{"type":"boolean"}}}'
    )
    manifest = self._write(
        "dry_loop_kw/lightflow.yaml",
        f"""
name: oss_dry_loop_kw
actions:
  - id: step
    python_import: {mod_name}.dry_step
  - id: sib
    python_import: {mod_name}.sibling_b
  - id: nodry
    python_import: {mod_name}.no_dry
  - id: jn
    python_import: {mod_name}.join_dry
  - id: pt
    python_import: {mod_name}.poll_dry
stages:
  - name: lp
    repeat_until:
      max_iterations: 2
      until: "payload.outputs.join.done == true"
      iteration_vars:
        inc: [5, 7]
      stages:
        - name: decl
          python_action:
            action_id: nodry
            dry_run_output:
              k: d
        - name: rev
          subagent_action:
            prompt_template: "Review"
            json_schema: '{rev_schema}'
        - name: step
          run_after: [decl, rev]
          python_action:
            action_id: step
        - name: sib_b
          python_action:
            action_id: sib
        - name: opt
          run_if: "loop.index != 1"
          python_action:
            action_id: sib
        - name: wait
          run_after: [step]
          polling_policy:
            condition: "payload.outputs.wait.ready == true"
            poll_tick_action:
              action_id: pt
        - name: unsim
          python_action:
            action_id: nodry
        - name: join
          run_after: [wait, sib_b, opt, unsim]
          trigger_rule: NONE_FAILED
          python_action:
            action_id: jn
""",
    )

    cli = lib.LightflowRunnerCLI()
    dry_buf = io.StringIO()
    with (
        mock.patch.dict(sys.modules, {mod_name: mod}),
        contextlib.redirect_stdout(dry_buf),
    ):
      cli.dry_run(lightflow=manifest)

    self.assertEqual(non_dry_called["n"], 0)
    self.assertIn("[NOT SIMULATED", dry_buf.getvalue())
    by_key = {(o["index"], o["stage"]): o for o in seen_dry}
    s1 = by_key[(1, "step")]
    self.assertEqual(s1["vars"]["inc"], 5)
    self.assertEqual(s1["outputs"]["decl"], {"k": "d"})
    self.assertIn("rev", s1["outputs"])
    self.assertNotIn("sib_b", s1["outputs"])
    self.assertEqual(s1["prev"], {})
    self.assertEqual(by_key[(1, "sib_b")]["outputs"], {})
    j1 = by_key[(1, "join")]
    self.assertEqual(j1["outputs"]["step"], {"val": 5})
    self.assertEqual(j1["outputs"]["sib_b"], {"b_idx": 1})
    self.assertEqual(j1["outputs"]["wait"], {"ready": True, "self_seen": False})
    self.assertNotIn("opt", j1["outputs"])
    self.assertNotIn("unsim", j1["outputs"])
    s2 = by_key[(2, "step")]
    self.assertTrue(s2["is_last"])
    self.assertEqual(s2["prev"]["step"], {"val": 5})
    self.assertNotIn("opt", s2["prev"])
    self.assertEqual(by_key[(2, "join")]["outputs"]["step"], {"val": 12})
    self.assertEqual(by_key[(2, "join")]["outputs"]["opt"], {"b_idx": 2})

    seen_dry.clear()
    with (
        mock.patch.dict(sys.modules, {mod_name: mod}),
        contextlib.redirect_stdout(io.StringIO()),
    ):
      cli.dry_run(
          lightflow=manifest,
          payload=json.dumps({"outputs": {"lp__1__unsim": {"seeded": 99}}}),
      )
    by_seed = {(o["index"], o["stage"]): o for o in seen_dry}
    self.assertEqual(by_seed[(1, "join")]["outputs"]["unsim"], {"seeded": 99})
    self.assertEqual(by_seed[(2, "step")]["prev"]["unsim"], {"seeded": 99})

    sec_val = "OSS_DRY_LOOP_SECRET_4412"

    def sec_emit(payload, dry_run=False, loop=None):
      return {"api_key": sec_val}, "emit"

    def sec_boom(payload, dry_run=False, loop=None):
      self.assertIsNotNone(loop)
      if not loop["is_first"]:
        raise RuntimeError(f"bad {loop['prev']['em']['api_key']}")
      return {"ok": True}, "ok"

    mod.sec_emit = sec_emit
    mod.sec_boom = sec_boom
    sec_manifest = self._write(
        "dry_loop_sec/lightflow.yaml",
        f"""
name: oss_dry_loop_sec
secret_keys: [api_key]
actions:
  - id: em
    python_import: {mod_name}.sec_emit
  - id: bm
    python_import: {mod_name}.sec_boom
stages:
  - name: lp
    repeat_until:
      max_iterations: 2
      until: "false"
      stages:
        - name: em
          python_action:
            action_id: em
        - name: bm
          run_after: [em]
          python_action:
            action_id: bm
""",
    )
    sec_buf = io.StringIO()
    with (
        mock.patch.dict(sys.modules, {mod_name: mod}),
        contextlib.redirect_stdout(sec_buf),
    ):
      cli.dry_run(lightflow=sec_manifest)
    self.assertNotIn(sec_val, sec_buf.getvalue())
    self.assertIn("<redacted>", sec_buf.getvalue())

  def test_issue59_dry_run_compact_guards_capped_output_and_effect_counts(
      self,
  ) -> None:
    sec_tok = "OSS_ISSUE59_LOOP_SECRET_9912"

    def big_step(payload, dry_run=False, loop=None):
      self.assertTrue(dry_run)
      self.assertIsNotNone(loop)
      return {
          "blob": "X" * 300,
          "api_key": sec_tok,
          "done": loop["is_last"],
      }, f"pass-{loop['index']}"

    mod_name = "oss_issue59_dry_mod"
    mod: Any = types.ModuleType(mod_name)
    mod.big_step = big_step
    manifest = self._write(
        "issue59_dry/lightflow.yaml",
        f"""
name: oss_issue59_dry
secret_keys: [api_key]
actions:
  - id: big
    python_import: {mod_name}.big_step
stages:
  - name: craft
    repeat_until:
      max_iterations: 3
      until: "payload.outputs.render.done == true"
      include_history: true
      stages:
        - name: build_initial
          run_if: "loop.is_first"
          effects: ["write:init.blend"]
          python_action:
            action_id: big
        - name: init_follow
          run_after: [build_initial]
          effects: ["write:init_meta.json"]
          python_action:
            action_id: big
        - name: refine
          run_if: "!loop.is_first"
          effects: ["write:refined.blend"]
          python_action:
            action_id: big
        - name: dead_stage
          run_if: "false"
          effects: ["write:never.txt"]
          python_action:
            action_id: big
        - name: render
          run_after: [init_follow, refine]
          trigger_rule: NONE_FAILED
          effects: ["write:frame.png"]
          python_action:
            action_id: big
""",
    )
    cli = lib.LightflowRunnerCLI()
    dry_buf = io.StringIO()
    with (
        mock.patch.dict(sys.modules, {mod_name: mod}),
        contextlib.redirect_stdout(dry_buf),
    ):
      cli.dry_run(lightflow=manifest)
    out = dry_buf.getvalue()
    self.assertIn("Condition '!(payload.outputs.render.done == true)'", out)
    self.assertNotIn("!failed('craft__1__render')", out)
    self.assertIn("Condition 'false' -> False", out)
    self.assertIn(
        "craft → build_initial (python_action) (×1 max): write:init.blend", out
    )
    self.assertIn(
        "craft → init_follow (python_action) (×1 max): write:init_meta.json",
        out,
    )
    self.assertIn(
        "craft → refine (python_action) (×2 max): write:refined.blend", out
    )
    self.assertIn(
        "craft → render (python_action) (×3 max): write:frame.png", out
    )
    effects_section = out.split("Simulated Execution Trace:")[0]
    self.assertNotIn("write:never.txt", effects_section)
    self.assertIn("chars total; use --json for full output)", out)
    self.assertNotIn(sec_tok, out)
    self.assertIsNotNone(cli._last_json_result)
    assert cli._last_json_result is not None
    loops_j = cli._last_json_result["loops"]
    self.assertEqual(len(loops_j), 1)
    self.assertIn("output", loops_j[0])
    self.assertEqual(len(loops_j[0]["output"]["history"]), 3)
    self.assertEqual(len(loops_j[0]["output"]["last"]["render"]["blob"]), 300)
    self.assertNotIn(sec_tok, json.dumps(loops_j[0]["output"]))
    self.assertEqual(
        loops_j[0]["output"]["last"]["render"]["api_key"], "<redacted>"
    )

    viz_html = visualizer.generate_visualizer_html(
        engine.load_lightflow(manifest)
    )
    self.assertIn('"reachable_iterations"', viz_html)
    self.assertIn('"build_initial": 1', viz_html)
    self.assertIn('"refine": 2', viz_html)
    self.assertIn('"dead_stage": 0', viz_html)
    self.assertIn('"compact_run_if"', viz_html)
    self.assertIn(
        '"craft__2__refine": "!(payload.outputs.render.done == true)"', viz_html
    )

    err_manifest = self._write(
        "issue59_err/lightflow.yaml",
        f"""
name: oss_issue59_err
strict_expressions: true
actions:
  - id: big
    python_import: {mod_name}.big_step
stages:
  - name: lp
    repeat_until:
      max_iterations: 2
      until: "payload.outputs.step.done == true"
      stages:
        - name: step
          run_if: "loop.is_first || loop.prev.step.missing == 1"
          python_action:
            action_id: big
""",
    )
    err_buf = io.StringIO()
    with (
        mock.patch.dict(sys.modules, {mod_name: mod}),
        contextlib.redirect_stdout(err_buf),
        self.assertRaises(lib.LightflowRunFailedError),
    ):
      cli.dry_run(lightflow=err_manifest)
    self.assertIn("Condition evaluation failed:", err_buf.getvalue())
    self.assertNotIn("!failed('lp__1__step')", err_buf.getvalue())
    self.assertIn("!(payload.outputs.step.done == true)", err_buf.getvalue())

    closed_schema = (
        '{"type":"object","required":["ok"],'
        '"properties":{"ok":{"type":"boolean"}},"additionalProperties":false}'
    )
    nf_err_manifest = self._write(
        "issue59_nf_err/lightflow.yaml",
        f"""
name: oss_issue59_nf_err
strict_expressions: true
stages:
  - name: lp
    repeat_until:
      max_iterations: 2
      until: "payload.outputs.check.ok == true"
      stages:
        - name: check
          subagent_action:
            prompt_template: "Check"
            json_schema: '{closed_schema}'
        - name: after
          run_after: [check]
          trigger_rule: NONE_FAILED
          run_if: "!loop.is_first && payload.outputs.check.missing == 1"
          subagent_action:
            prompt_template: "After"
""",
    )
    nf_buf = io.StringIO()
    with (
        contextlib.redirect_stdout(nf_buf),
        self.assertRaises(lib.LightflowRunFailedError),
    ):
      cli.dry_run(lightflow=nf_err_manifest)
    self.assertIn("Condition evaluation failed:", nf_buf.getvalue())

  def test_issue58_cli_dispatch_dir_mismatch_end_to_end(self) -> None:
    manifest = self._write(
        "i58_cli/lightflow.yaml",
        """
name: oss_i58_cli
stages:
  - name: sub1
    subagent_action:
      prompt_template: "Run step 1"
  - name: sub2
    run_after: [sub1]
    subagent_action:
      prompt_template: "Run step 2"
""",
    )
    sd_root = os.path.join(self.temp_dir, "i58_state")
    dir_a = os.path.join(self.temp_dir, "i58_dir_a")
    dir_b = os.path.join(self.temp_dir, "i58_dir_b")
    os.makedirs(dir_a, mode=0o700)
    cli = lib.LightflowRunnerCLI()

    with (
        mock.patch.dict(os.environ, {"LIGHTFLOW_DISPATCH_DIR": dir_a}),
        contextlib.redirect_stdout(io.StringIO()),
        self.assertRaises(lib.LightflowSubagentDispatchedError),
    ):
      cli.start(lightflow=manifest, log_id="i58_run", state_dir=sd_root)
    pm = lib.PassportManager("i58_run", state_root=sd_root)
    self.assertEqual(
        engine.subagent_dispatch.read_recorded_dispatch_root(pm.resolved_path),
        dir_a,
    )

    st_out = io.StringIO()
    st_err = io.StringIO()
    with (
        mock.patch.dict(
            os.environ,
            {"LIGHTFLOW_DISPATCH_DIR": dir_b, "LIGHTFLOW_STATE_DIR": sd_root},
        ),
        contextlib.redirect_stdout(st_out),
        contextlib.redirect_stderr(st_err),
        self.assertRaises(lib.LightflowSubagentDispatchedError),
    ):
      cli.status(log_id="i58_run")
    self.assertEqual(st_err.getvalue().count("differs from this run's"), 1)
    self.assertNotIn(
        "preserve active LIGHTFLOW_DISPATCH_DIR", st_out.getvalue()
    )
    self.assertNotIn("not yet materialized", st_out.getvalue())
    self.assertIn("recorded dispatch root", st_out.getvalue())
    self.assertIn(
        f"Unset LIGHTFLOW_DISPATCH_DIR or set it to {dir_a} before running:",
        st_out.getvalue(),
    )
    self.assertIn(
        "Note: preserve active LIGHTFLOW_STATE_DIR when running",
        st_out.getvalue(),
    )
    self.assertIsNotNone(cli._last_json_result)
    assert cli._last_json_result is not None
    self.assertEqual(
        cli._last_json_result["env_note"],
        "Note: preserve active LIGHTFLOW_STATE_DIR when running the resume"
        " command above.",
    )

    st_explicit_out = io.StringIO()
    with (
        mock.patch.dict(os.environ, {"LIGHTFLOW_DISPATCH_DIR": dir_b}),
        contextlib.redirect_stdout(st_explicit_out),
        contextlib.redirect_stderr(io.StringIO()),
        self.assertRaises(lib.LightflowSubagentDispatchedError),
    ):
      cli.status(log_id="i58_run", state_dir=sd_root)
    self.assertNotIn("Note: preserve active", st_explicit_out.getvalue())
    self.assertIsNotNone(cli._last_json_result)
    assert cli._last_json_result is not None
    self.assertIsNone(cli._last_json_result["env_note"])
    disp_json = cli._last_json_result["dispatched"]
    self.assertIsNone(disp_json["batch_dir"])
    self.assertIsNone(disp_json["manifest_path"])
    self.assertIsNone(disp_json["runner_script_path"])
    self.assertEqual(
        disp_json["dispatch_root_mismatch"],
        {
            "active_root": dir_b,
            "expected_root": dir_a,
            "expected_is_default": False,
            "hint": f"Unset LIGHTFLOW_DISPATCH_DIR or set it to {dir_a}.",
        },
    )

    st_match_out = io.StringIO()
    with (
        mock.patch.dict(os.environ, {"LIGHTFLOW_DISPATCH_DIR": dir_a}),
        contextlib.redirect_stdout(st_match_out),
        contextlib.redirect_stderr(io.StringIO()),
        self.assertRaises(lib.LightflowSubagentDispatchedError),
    ):
      cli.status(log_id="i58_run", state_dir=sd_root)
    self.assertIn(
        "preserve active LIGHTFLOW_DISPATCH_DIR", st_match_out.getvalue()
    )
    self.assertIsNotNone(cli._last_json_result)
    assert cli._last_json_result is not None
    self.assertNotIn(
        "dispatch_root_mismatch", cli._last_json_result["dispatched"]
    )
    self.assertIsNotNone(cli._last_json_result["dispatched"]["manifest_path"])

    with (
        mock.patch.dict(os.environ, {"LIGHTFLOW_DISPATCH_DIR": dir_b}),
        contextlib.redirect_stdout(io.StringIO()),
        contextlib.redirect_stderr(io.StringIO()),
        self.assertRaisesRegex(
            engine.EngineError, r"still DISPATCHED.*Refusing to overwrite"
        ),
    ):
      cli.resume(log_id="i58_run", state_dir=sd_root)
    self.assertFalse(os.path.exists(dir_b))
    self.assertEqual(
        engine.subagent_dispatch.read_recorded_dispatch_root(pm.resolved_path),
        dir_a,
    )

    res_err = io.StringIO()
    with (
        mock.patch.dict(os.environ, {"LIGHTFLOW_DISPATCH_DIR": dir_b}),
        contextlib.redirect_stdout(io.StringIO()),
        contextlib.redirect_stderr(res_err),
        self.assertRaises(lib.LightflowSubagentDispatchedError),
    ):
      cli.resume(
          log_id="i58_run",
          state_dir=sd_root,
          stage="sub1",
          payload='{"ok": true}',
      )
    self.assertEqual(
        engine.subagent_dispatch.read_recorded_dispatch_root(pm.resolved_path),
        dir_b,
    )
    self.assertTrue(os.path.isdir(dir_b))
    self.assertIn("updated .dispatch_root", res_err.getvalue())

    dir_c = os.path.join(self.temp_dir, "i58_dir_c")
    with (
        mock.patch.object(tempfile, "gettempdir", return_value=self.temp_dir),
        mock.patch.dict(os.environ, {}, clear=False),
    ):
      os.environ.pop("LIGHTFLOW_DISPATCH_DIR", None)
      with (
          contextlib.redirect_stdout(io.StringIO()),
          self.assertRaises(lib.LightflowSubagentDispatchedError),
      ):
        cli.start(lightflow=manifest, log_id="i58_def", state_dir=sd_root)
      def_st_out = io.StringIO()
      def_st_err = io.StringIO()
      with (
          mock.patch.dict(os.environ, {"LIGHTFLOW_DISPATCH_DIR": dir_c}),
          contextlib.redirect_stdout(def_st_out),
          contextlib.redirect_stderr(def_st_err),
          self.assertRaises(lib.LightflowSubagentDispatchedError),
      ):
        cli.status(log_id="i58_def", state_dir=sd_root)
      self.assertIn("existing default dispatch root", def_st_out.getvalue())
      self.assertIn(
          "Unset LIGHTFLOW_DISPATCH_DIR before running:", def_st_out.getvalue()
      )
      self.assertNotIn("or set it to", def_st_out.getvalue())
      self.assertNotIn("not yet materialized", def_st_out.getvalue())
      self.assertNotIn("Note: preserve active", def_st_out.getvalue())
      self.assertEqual(
          def_st_err.getvalue().count("differs from this run's"), 1
      )
      self.assertIsNotNone(cli._last_json_result)
      assert cli._last_json_result is not None
      def_disp_json = cli._last_json_result["dispatched"]
      self.assertIsNone(def_disp_json["batch_dir"])
      self.assertIsNone(def_disp_json["manifest_path"])
      self.assertIsNone(def_disp_json["runner_script_path"])
      self.assertTrue(
          def_disp_json["dispatch_root_mismatch"]["expected_is_default"]
      )
      self.assertEqual(
          def_disp_json["dispatch_root_mismatch"]["hint"],
          "Unset LIGHTFLOW_DISPATCH_DIR.",
      )

      def_pm_corrupt = lib.PassportManager("i58_def", state_root=sd_root)
      corrupt_marker = os.path.join(
          def_pm_corrupt.resolved_path, ".dispatch_root"
      )
      with open(corrupt_marker, "w", encoding="utf-8") as mf:
        mf.write("relative/bad/path\n")
      os.chmod(corrupt_marker, 0o600)
      corrupt_err = io.StringIO()
      with (
          mock.patch.dict(os.environ, {"LIGHTFLOW_DISPATCH_DIR": dir_c}),
          contextlib.redirect_stdout(io.StringIO()),
          contextlib.redirect_stderr(corrupt_err),
          self.assertRaises(lib.LightflowSubagentDispatchedError),
      ):
        cli.status(log_id="i58_def", state_dir=sd_root)
      self.assertEqual(
          corrupt_err.getvalue().count("Skipping untrusted or corrupt"), 1
      )
      os.remove(corrupt_marker)

      with (
          mock.patch.dict(os.environ, {"LIGHTFLOW_DISPATCH_DIR": dir_c}),
          contextlib.redirect_stdout(io.StringIO()),
          contextlib.redirect_stderr(io.StringIO()),
          self.assertRaisesRegex(
              engine.EngineError, r"still DISPATCHED.*Refusing to overwrite"
          ),
      ):
        cli.resume(log_id="i58_def", state_dir=sd_root)
      self.assertFalse(os.path.exists(dir_c))

      def_pm = lib.PassportManager("i58_def", state_root=sd_root)
      def_run_dir = engine.subagent_dispatch.dispatch_dir_for_run(
          def_pm.resolved_path, create_root=False
      )
      self.assertTrue(os.path.isdir(def_run_dir))
      force_err = io.StringIO()
      with (
          mock.patch.dict(os.environ, {"LIGHTFLOW_DISPATCH_DIR": dir_c}),
          contextlib.redirect_stdout(io.StringIO()),
          contextlib.redirect_stderr(force_err),
          self.assertRaises(lib.LightflowSubagentDispatchedError),
      ):
        cli.start(
            lightflow=manifest, log_id="i58_def", state_dir=sd_root, force=True
        )
      self.assertFalse(os.path.exists(def_run_dir))
      self.assertNotIn("differs from this run's", force_err.getvalue())

    par_manifest = self._write(
        "i58_par/lightflow.yaml",
        """
name: oss_i58_par_wf
strict_expressions: true
max_concurrency: 2
stages:
  - name: sa
    subagent_action:
      prompt_template: "A"
  - name: sb
    subagent_action:
      prompt_template: "B"
""",
    )
    with (
        mock.patch.dict(os.environ, {"LIGHTFLOW_DISPATCH_DIR": dir_a}),
        contextlib.redirect_stdout(io.StringIO()),
        self.assertRaises(lib.LightflowSubagentDispatchedError),
    ):
      cli.start(lightflow=par_manifest, log_id="i58_multi", state_dir=sd_root)
    pm_multi = lib.PassportManager("i58_multi", state_root=sd_root)
    pp_multi = pm_multi.load_passport()
    self.assertIsNotNone(pp_multi)
    assert pp_multi is not None
    st_b = engine.add_stamp(
        pp_multi,
        "sb",
        schema.StampStatus.PENDING,
        "Dispatched in secondary batch",
        reason=schema.StampReason.SUBAGENT_DISPATCH,
    )
    st_b.dispatch_id = "d0099_otherbatch"
    pm_multi.save_passport(pp_multi)
    with (
        mock.patch.dict(os.environ, {"LIGHTFLOW_DISPATCH_DIR": dir_b}),
        contextlib.redirect_stdout(io.StringIO()),
        contextlib.redirect_stderr(io.StringIO()),
        self.assertRaises(lib.LightflowSubagentDispatchedError),
    ):
      cli.status(log_id="i58_multi", state_dir=sd_root)
    self.assertIsNotNone(cli._last_json_result)
    assert cli._last_json_result is not None
    disp_multi = cli._last_json_result["dispatched"]
    self.assertEqual(
        disp_multi["dispatch_root_mismatch"]["expected_root"], dir_a
    )
    self.assertEqual(len(disp_multi["batches"]), 2)
    for b_entry in disp_multi["batches"]:
      self.assertIsNone(b_entry["batch_dir"])
      self.assertIsNone(b_entry["manifest_path"])
      self.assertIsNone(b_entry["runner_script_path"])

  def test_issue62_cli_subagent_model_interpolation_dry_run_and_dispatch(
      self,
  ) -> None:
    manifest = self._write(
        "i62_model/lightflow.yaml",
        """
name: oss_i62_model_cli
stages:
  - name: lp
    repeat_until:
      max_iterations: 2
      until: "payload.outputs.step.done == true"
      iteration_vars:
        tier: ["gemini-2.5-pro", "gemini-2.5-flash"]
      stages:
        - name: step
          subagent_action:
            role_template: "Worker Pass ${loop.index}"
            prompt_template: "Run pass ${loop.index}"
            model: "${loop.vars.tier}"
""",
    )
    cli = lib.LightflowRunnerCLI()
    dry_buf = io.StringIO()
    with contextlib.redirect_stdout(dry_buf):
      cli.dry_run(lightflow=manifest)
    self.assertIn("model=gemini-2.5-pro", dry_buf.getvalue())
    self.assertIn("model=gemini-2.5-flash", dry_buf.getvalue())

    sd_root = os.path.join(self.temp_dir, "i62_state")
    with (
        contextlib.redirect_stdout(io.StringIO()),
        self.assertRaises(lib.LightflowSubagentDispatchedError) as d1,
    ):
      cli.start(lightflow=manifest, log_id="i62_run", state_dir=sd_root)
    b1 = d1.exception.bundle
    self.assertIsNotNone(b1)
    assert b1 is not None
    with open(b1.manifest_path, encoding="utf-8") as mf:
      m1 = json.load(mf)
    self.assertEqual(m1["stages"][0]["model"], "gemini-2.5-pro")

    st_buf = io.StringIO()
    with (
        contextlib.redirect_stdout(st_buf),
        self.assertRaises(lib.LightflowSubagentDispatchedError),
    ):
      cli.status(log_id="i62_run", state_dir=sd_root)
    self.assertIn("role=Worker Pass 1, model=gemini-2.5-pro", st_buf.getvalue())

    with (
        contextlib.redirect_stdout(io.StringIO()),
        self.assertRaises(lib.LightflowSubagentDispatchedError) as d2,
    ):
      cli.resume(
          log_id="i62_run",
          state_dir=sd_root,
          stage="lp__1__step",
          payload='{"done": false}',
      )
    b2 = d2.exception.bundle
    self.assertIsNotNone(b2)
    assert b2 is not None
    with open(b2.manifest_path, encoding="utf-8") as mf:
      m2 = json.load(mf)
    self.assertEqual(m2["stages"][0]["model"], "gemini-2.5-flash")

  def test_dry_run_blocked_status_and_compact_collector_render(self) -> None:
    manifest = self._write(
        "blocked_compact/lightflow.yaml",
        """
name: oss_blocked_compact
strict_expressions: true
stages:
  - name: prep
    run_if: "payload.run_prep == true"
    subagent_action:
      prompt_template: "Prep"
  - name: lp
    run_after: [prep]
    repeat_until:
      max_iterations: 2
      until: "payload.outputs.join.ok == true"
      on_max_iterations: FAIL
      stages:
        - name: init
          run_if: "loop.is_first"
          subagent_action:
            prompt_template: "Init"
        - name: ref
          run_if: "!loop.is_first"
          subagent_action:
            prompt_template: "Ref"
        - name: join
          run_after: [init, ref]
          trigger_rule: NONE_FAILED
          subagent_action:
            prompt_template: "Join"
            json_schema:
              type: object
              required: [ok]
              properties:
                ok:
                  const: false
  - name: publish
    run_after: [lp]
    subagent_action:
      prompt_template: "Publish"
""",
    )
    cli = lib.LightflowRunnerCLI()
    dry_buf = io.StringIO()
    with (
        contextlib.redirect_stdout(dry_buf),
        self.assertRaises(lib.LightflowRunFailedError),
    ):
      cli.dry_run(
          lightflow=manifest,
          payload=(
              '{"run_prep": true, "outputs": {"lp__1__init": {},'
              ' "lp__1__join": {"ok": false}, "lp__2__ref": {},'
              ' "lp__2__join": {"ok": false}}}'
          ),
      )
    out = dry_buf.getvalue()
    self.assertIn("Status: [BLOCKED]", out)
    self.assertIn("1 blocked", out)
    self.assertNotIn("succeeded('lp__1__init')", out)
    self.assertNotIn("succeeded('lp__2__init')", out)
    self.assertNotIn("Condition '' ->", out)
    self.assertIsNotNone(cli._last_json_result)
    assert cli._last_json_result is not None
    self.assertEqual(cli._last_json_result["summary"]["blocked"], 1)

    skip_buf = io.StringIO()
    with contextlib.redirect_stdout(skip_buf):
      cli.dry_run(lightflow=manifest, payload='{"run_prep": false}')
    skip_out = skip_buf.getvalue()
    self.assertIn(
        "Condition 'upstream loop dependency skipped' -> False", skip_out
    )
    self.assertNotIn("Condition '' ->", skip_out)
    self.assertNotIn("succeeded('lp__1__init')", skip_out)

    rend_buf = io.StringIO()
    with contextlib.redirect_stdout(rend_buf):
      cli.render(lightflow=manifest)
    self.assertNotIn("succeeded('lp__1__init')", rend_buf.getvalue())
    self.assertNotIn("succeeded('lp__2__init')", rend_buf.getvalue())

    viz_html = visualizer.generate_visualizer_html(
        engine.load_lightflow(manifest)
    )
    self.assertIn('"lp": ""', viz_html)
    self.assertIn('"lp__1__join": ""', viz_html)
    self.assertIn("function getDisplayRunIf(", viz_html)

    col_manifest = self._write(
        "collapsed_blocked/lightflow.yaml",
        """
name: oss_collapsed_blocked
strict_expressions: true
stages:
  - name: lp_col
    repeat_until:
      max_iterations: 4
      until: "payload.outputs.step.done == true"
      stages:
        - name: step
          post_condition: "payload.force_fail == true"
          subagent_action:
            prompt_template: "Step"
        - name: after_step
          run_after: [step]
          subagent_action:
            prompt_template: "After"
""",
    )
    col_buf = io.StringIO()
    with (
        contextlib.redirect_stdout(col_buf),
        self.assertRaises(lib.LightflowRunFailedError),
    ):
      cli.dry_run(lightflow=col_manifest, payload='{"force_fail": false}')
    col_out = col_buf.getvalue()
    self.assertRegex(
        col_out, r"\.\.\. \[lp_col\] iteration 3 validated \(.*blocked"
    )
    self.assertIsNotNone(cli._last_json_result)
    assert cli._last_json_result is not None
    self.assertGreaterEqual(cli._last_json_result["summary"]["blocked"], 2)


if __name__ == "__main__":
  unittest.main()
