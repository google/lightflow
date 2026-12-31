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

"""Regression tests for the v0.1 hardening pass (timeouts, CEL caps, CLI input validation)."""

from __future__ import annotations

# pylint: disable=missing-function-docstring,protected-access,unused-argument

import contextlib
import io
import json
import os
import re
import shutil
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
  from .. import lightflow as lightflow_pkg
  from ..lightflow import engine
  from ..lightflow import expander
  from ..lightflow import lib
  from ..lightflow import parsers
  from ..lightflow import runner
  from ..lightflow import schema
  from ..lightflow import state as state_lib
  from ..lightflow import visualizer
except (ImportError, ValueError):
  # Standalone fallback imports when running directly from a source checkout.
  import lightflow as lightflow_pkg  # pyrefly: ignore[missing-import]  # OSS standalone checkout import
  from lightflow import engine  # pyrefly: ignore[missing-import]  # OSS standalone checkout import
  from lightflow import expander  # pyrefly: ignore[missing-import]  # OSS standalone checkout import
  from lightflow import lib  # pyrefly: ignore[missing-import]  # OSS standalone checkout import
  from lightflow import parsers  # pyrefly: ignore[missing-import]  # OSS standalone checkout import
  from lightflow import runner  # pyrefly: ignore[missing-import]  # OSS standalone checkout import
  from lightflow import schema  # pyrefly: ignore[missing-import]  # OSS standalone checkout import
  from lightflow import state as state_lib  # pyrefly: ignore[missing-import]  # OSS standalone checkout import
  from lightflow import visualizer  # pyrefly: ignore[missing-import]  # OSS standalone checkout import
# pylint: enable=g-import-not-at-top,g-bad-import-order


_CALLS: list[str] = []
_STAGE_2_SHOULD_FAIL = True


def act_ok(payload: dict[str, Any], **_: Any) -> tuple[dict[str, Any], str]:
  _CALLS.append("ok")
  return {"ok": True}, "ok done"


def act_step_2(payload: dict[str, Any], **_: Any) -> tuple[dict[str, Any], str]:
  _CALLS.append("step_2")
  if _STAGE_2_SHOULD_FAIL:
    raise RuntimeError("step 2 broken")
  return {"step_2_done": True}, "step 2 ok"


def act_step_3(payload: dict[str, Any], **_: Any) -> tuple[dict[str, Any], str]:
  _CALLS.append("step_3")
  return {"step_3_done": True}, "step 3 ok"


def act_clobber_outputs(
    payload: dict[str, Any], **_: Any
) -> tuple[dict[str, Any], str]:
  return {"outputs": "corrupted", "real_val": 42}, "tried to clobber outputs"


def act_raise_with_marker(payload: dict[str, Any], **_: Any) -> None:
  raise RuntimeError(f"upstream said: {engine.POLL_YIELD_MARKER}")


_EVENTS: list[str] = []
_RELEASE = threading.Event()  # tests set it once they have asserted


def act_slow_deploy(payload: dict[str, Any], **_: Any) -> dict[str, Any]:
  _EVENTS.append("deploy:start")
  _RELEASE.wait(timeout=30)  # outlives any timeout/backoff the test configures
  _EVENTS.append("deploy:side_effect")
  return {"deployed": True}


def act_undo(payload: dict[str, Any], **_: Any) -> dict[str, Any]:
  _EVENTS.append("rollback")
  return {"rolled_back": True}


def act_boom(payload: dict[str, Any], **_: Any) -> tuple[dict[str, Any], str]:
  if not payload.get("fixed"):
    raise RuntimeError(f"real failure ({payload.get('db_password', 'no-pw')})")
  return {}, f"repaired with {payload.get('db_password', 'no-pw')}"


def act_mint_token(
    payload: dict[str, Any], dry_run: bool = False, **_: Any
) -> tuple[dict[str, Any], str]:
  del dry_run
  pw = payload.get("db_password", "")
  return (
      {"api_token": "tok-SECRET-123", "session": f"sess-for-{pw}", "rows": 3},
      f"logged in with {pw}",
  )


def act_slow_rollback(
    payload: dict[str, Any], **_: Any
) -> tuple[dict[str, Any], str]:
  time.sleep(2.0)
  return {"rolled_back": True}, "too slow"


class HardeningTest(unittest.TestCase):
  """Covers behaviours added after the first external review."""

  def setUp(self) -> None:
    super().setUp()
    global _STAGE_2_SHOULD_FAIL
    _CALLS.clear()
    _STAGE_2_SHOULD_FAIL = True
    os.environ.pop("ANTIGRAVITY_CONVERSATION_ID", None)
    self.temp_dir = tempfile.mkdtemp(prefix="lightflow_hardening_")
    self.old_env = os.environ.get("LIGHTFLOW_STATE_DIR")
    os.environ["LIGHTFLOW_STATE_DIR"] = self.temp_dir

  def tearDown(self) -> None:
    if self.old_env is None:
      os.environ.pop("LIGHTFLOW_STATE_DIR", None)
    else:
      os.environ["LIGHTFLOW_STATE_DIR"] = self.old_env
    shutil.rmtree(self.temp_dir, ignore_errors=True)
    super().tearDown()

  def _write(self, name: str, text: str) -> str:
    path = os.path.join(self.temp_dir, name)
    with open(path, "w", encoding="utf-8") as f:
      f.write(text)
    return path

  # --- engine: CEL evaluator caps ----------------------------------------

  def test_cel_modulo_is_numeric_only_and_results_are_capped(self) -> None:
    self.assertEqual(engine.evaluate_cel("7 % 3", {}), 1)
    with self.assertRaisesRegex(engine.EngineError, "'%' is only supported"):
      engine.evaluate_cel("'%s' % 3", {})
    with self.assertRaises(engine.EngineError):
      engine.evaluate_cel("'ab' * 100000", {})
    with self.assertRaises(engine.EngineError):
      engine.evaluate_cel(
          "payload.s.replace('x', payload.big)",
          {"s": "x", "big": "y" * 200_000},
      )
    with self.assertRaises(engine.EngineError):
      engine.evaluate_cel("string(payload.big)", {"big": "y" * 200_000})
    self.assertEqual(engine.evaluate_cel("'ab' * 3", {}), "ababab")

  # --- schema: strict enums ----------------------------------------------

  def test_unknown_enum_values_are_rejected_not_defaulted(self) -> None:
    self.assertEqual(
        schema.TriggerRule.from_value(None), schema.TriggerRule.ALL_SUCCESS
    )
    self.assertEqual(
        schema.TriggerRule.from_value("ALL_DONE"), schema.TriggerRule.ALL_DONE
    )
    with self.assertRaisesRegex(
        ValueError, "Unknown trigger_rule 'BOGUS_RULE'"
    ):
      schema.TriggerRule.from_value("BOGUS_RULE")
    with self.assertRaises(ValueError):
      schema.TriggerRule.from_value(True)
    with self.assertRaises(ValueError):
      schema.Resolution.from_value("MAYBE")
    with self.assertRaises(ValueError):
      schema.Resolution.from_value(False)

  # --- lib: gates and re-arming ------------------------------------------

  def _gate_manifest(self) -> str:
    return self._write(
        "gate.yaml",
        f"""
name: gate_wf
actions:
  - id: ok
    python_import: {__name__}.act_ok
stages:
  - name: first
    python_action:
      action_id: ok
  - name: human_gate
    run_after: [first]
    operator_action:
      instructions: "'approve?'"
      json_schema: '{{"type": "object", "required": ["approved"]}}'
  - name: after
    run_after: [human_gate]
    python_action:
      action_id: ok
""",
    )

  def test_approve_with_approved_false_is_rejected_as_contradictory(
      self,
  ) -> None:
    manifest = self._gate_manifest()
    cli = lib.LightflowRunnerCLI()
    with self.assertRaises(engine.OperatorActionSuspended):
      cli.start(lightflow=manifest, log_id="gate_run")
    with self.assertRaisesRegex(ValueError, "approved"):
      cli.resume(
          lightflow=manifest,
          log_id="gate_run",
          stage="human_gate",
          resolution="APPROVE",
          payload={"approved": False},
      )
    # The gate is still open: a plain APPROVE (which implies approved=true)
    # completes the run.
    cli.resume(
        lightflow=manifest,
        log_id="gate_run",
        stage="human_gate",
        resolution="APPROVE",
    )
    self.assertEqual(_CALLS, ["ok", "ok"])

  def test_explicit_operator_keeps_session_provenance_in_stamps(self) -> None:
    # Issue #17: `--operator` names who decided; the stamp must still show
    # which session made the call. The payload keeps the plain operator.
    manifest = self._gate_manifest()
    cli = lib.LightflowRunnerCLI()
    os.environ["LIGHTFLOW_OPERATOR"] = "agent-session"
    try:
      with self.assertRaises(engine.OperatorActionSuspended):
        cli.start(lightflow=manifest, log_id="prov_run")
      cli.resume(
          lightflow=manifest,
          log_id="prov_run",
          stage="human_gate",
          resolution="APPROVE",
          operator="cfo@example.com",
      )
    finally:
      os.environ.pop("LIGHTFLOW_OPERATOR", None)
    passport = lib.PassportManager("prov_run").load_passport()
    assert passport is not None
    gate = [s for s in passport.stamps if s.stage_name == "human_gate"][-1]
    self.assertIn(
        "approved by cfo@example.com (via agent-session)", gate.message
    )
    self.assertEqual(passport.payload.to_dict()["operator"], "cfo@example.com")

  def test_failure_message_containing_yield_marker_is_still_a_failure(
      self,
  ) -> None:
    # Issue #14: status comes from `Stamp.reason`, not from message text.
    manifest = self._write(
        "marker.yaml",
        f"""
name: marker_wf
actions:
  - id: boom
    python_import: {__name__}.act_raise_with_marker
stages:
  - name: a
    python_action:
      action_id: boom
""",
    )
    with self.assertRaises(lib.LightflowRunFailedError):
      lib.LightflowRunnerCLI().start(lightflow=manifest, log_id="marker_run")
    passport = lib.PassportManager("marker_run").load_passport()
    assert passport is not None
    self.assertEqual(lib.effective_status_name(passport.stamps[-1]), "FAILED")

  def test_effective_status_prefers_reason_and_anchors_legacy_fallback(
      self,
  ) -> None:
    def stamp(message: str, reason=schema.StampReason.REASON_UNSPECIFIED):
      return schema.Stamp(
          stage_name="s",
          status=schema.StampStatus.FAILED,
          message=message,
          reason=reason,
      )

    marker = engine.POLL_YIELD_MARKER
    self.assertEqual(
        lib.effective_status_name(stamp("x", schema.StampReason.POLL_YIELD)),
        "WAITING",
    )
    self.assertEqual(
        lib.effective_status_name(stamp("x", schema.StampReason.REJECTED)),
        "REJECTED",
    )
    # Legacy passports (no reason): the engine's own yield message still
    # reads as WAITING; an action error quoting the marker does not.
    self.assertEqual(
        lib.effective_status_name(stamp(f"Stage 's' polling ... {marker}")),
        "WAITING",
    )
    self.assertEqual(
        lib.effective_status_name(stamp(f"Failed after 1 attempt: {marker}")),
        "FAILED",
    )
    # Round-trips through passport.json; absent when unset.
    self.assertNotIn("reason", stamp("x").to_dict())
    self.assertEqual(
        schema.Stamp.from_dict(
            stamp("x", schema.StampReason.POLL_YIELD).to_dict()
        ).reason,
        schema.StampReason.POLL_YIELD,
    )

  # --- engine/lib: failures are announced; gates park like polls (#15) -----

  def test_failure_is_printed_and_gate_does_not_halt_independent_stages(
      self,
  ) -> None:
    manifest = self._write(
        "probe.yaml",
        f"""
name: probe
actions:
  - id: boom
    python_import: {__name__}.act_boom
  - id: ok
    python_import: {__name__}.act_ok
stages:
  - name: a
    python_action:
      action_id: boom
  - name: gate
    operator_action:
      instructions: "'approve?'"
  - name: independent
    python_action:
      action_id: ok
""",
    )
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
      with self.assertRaises(lib.LightflowRunFailedError):
        lib.LightflowRunnerCLI().start(lightflow=manifest, log_id="probe")
    text = out.getvalue()
    self.assertIn(
        "❌ [a] Failed after 1 attempt. Last error: real failure", text
    )
    self.assertIn("Open gate(s), still awaiting a decision: gate", text)
    self.assertEqual(_CALLS, ["ok"])  # `independent` ran despite the gate
    passport = lib.PassportManager("probe").load_passport()
    assert passport is not None
    latest = {st.stage_name: st.status for st in passport.stamps}
    self.assertEqual(latest["gate"], schema.StampStatus.PAUSED)
    self.assertEqual(latest["independent"], schema.StampStatus.COMPLETED)
    # The parked gate does not block re-arming the failed sibling.
    with self.assertRaises(lib.LightflowRunFailedError):
      lib.LightflowRunnerCLI().resume(lightflow=manifest, log_id="probe")

  # --- engine: a timed-out attempt is never overlapped (#11) ---------------

  def test_timed_out_attempt_is_not_retried_or_rolled_back_while_alive(
      self,
  ) -> None:
    _EVENTS.clear()
    _RELEASE.clear()
    self.addCleanup(_RELEASE.set)
    manifest = self._write(
        "race.yaml",
        f"""
name: race
actions:
  - id: deploy
    python_import: {__name__}.act_slow_deploy
  - id: undo
    python_import: {__name__}.act_undo
stages:
  - name: deploy
    python_action:
      action_id: deploy
    rollback_action:
      action_id: undo
    timeout_seconds: 1
    retry_policy:
      max_attempts: 2
      initial_backoff_seconds: 1
""",
    )
    with self.assertRaises(lib.LightflowRunFailedError):
      lib.LightflowRunnerCLI().start(lightflow=manifest, log_id="race")
    passport = lib.PassportManager("race").load_passport()
    assert passport is not None
    msg = passport.stamps[-1].message
    self.assertIn("Not retried", msg)
    self.assertIn("Rollback 'undo' skipped", msg)
    self.assertEqual(_EVENTS, ["deploy:start"])  # one attempt, no rollback
    _RELEASE.set()

  def test_polling_tick_timeout_does_not_race_rollback(self) -> None:
    # Issue #11 also applies to poll ticks: a tick that times out keeps
    # running; rollback must not overlap it.
    _EVENTS.clear()
    _RELEASE.clear()
    self.addCleanup(_RELEASE.set)
    manifest = self._write(
        "tick.yaml",
        f"""
name: tick_race
actions:
  - id: tick
    python_import: {__name__}.act_slow_deploy
  - id: undo
    python_import: {__name__}.act_undo
stages:
  - name: watch
    timeout_seconds: 1
    rollback_action:
      action_id: undo
    polling_policy:
      poll_tick_action:
        action_id: tick
      condition: "payload.outputs.watch.deployed == true"
      interval_seconds: 1
      max_attempts: 2
""",
    )
    with self.assertRaises(lib.LightflowRunFailedError):
      lib.LightflowRunnerCLI().start(lightflow=manifest, log_id="tick_race")
    passport = lib.PassportManager("tick_race").load_passport()
    assert passport is not None
    self.assertIn("Rollback 'undo' skipped", passport.stamps[-1].message)
    self.assertNotIn("rollback", _EVENTS)
    _RELEASE.set()

  def test_two_gates_park_independently_and_list_agrees_with_status(
      self,
  ) -> None:
    manifest = self._write(
        "two_gates.yaml",
        f"""
name: two_gates
actions:
  - id: ok
    python_import: {__name__}.act_ok
  - id: boom
    python_import: {__name__}.act_boom
stages:
  - name: gate_a
    operator_action:
      instructions: "'a?'"
  - name: gate_b
    operator_action:
      instructions: "'b?'"
  - name: after_a
    run_after:
      - gate_a
    python_action:
      action_id: ok
  - name: boom
    python_action:
      action_id: boom
""",
    )
    cli = lib.LightflowRunnerCLI()
    # Failure outranks both open gates: exit 1, footer names the gates.
    with self.assertRaises(lib.LightflowRunFailedError):
      cli.start(lightflow=manifest, log_id="two_gates")
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
      with self.assertRaises(lib.LightflowRunFailedError):
        cli.status(log_id="two_gates")
    self.assertIn("(log ID: two_gates): FAILED", out.getvalue())
    self.assertIn("Paused at operator action 'gate_a'", out.getvalue())
    self.assertIn("Paused at operator action 'gate_b'", out.getvalue())
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
      cli.list()
    self.assertIn("FAILED", out.getvalue())  # `list` agrees with `status`
    # Answering one gate runs its dependents and leaves the other parked;
    # with the failure still there the run stays exit 1.
    with self.assertRaises(lib.LightflowRunFailedError):
      cli.resume(log_id="two_gates", stage="gate_a", resolution="APPROVE")
    passport = lib.PassportManager("two_gates").load_passport()
    assert passport is not None
    latest = {st.stage_name: st.status for st in passport.stamps}
    self.assertEqual(latest["after_a"], schema.StampStatus.COMPLETED)
    self.assertEqual(latest["gate_b"], schema.StampStatus.PAUSED)

  # --- secret_keys: never in shared output, always in passport.json ------

  def test_secret_keys_are_redacted_in_shared_output_only(self) -> None:
    # github.com/google/lightflow/issues/21 (item 6), #22, #23, and #24.
    manifest = self._write(
        "secrets.yaml",
        f"""
name: secrets_wf
secret_keys:
  - db_password
  - api_token
actions:
  - id: mint
    python_import: {__name__}.act_mint_token
  - id: boom
    python_import: {__name__}.act_boom
  - id: ok
    python_import: {__name__}.act_ok
stages:
  - name: mint
    python_action:
      action_id: mint
  - name: gate
    run_after:
      - mint
    operator_action:
      instructions: "'Token in use: ' + payload.api_token"
  - name: boom
    python_action:
      action_id: boom
  - name: tail
    run_after:
      - mint
    python_action:
      action_id: ok
""",
    )
    cli = lib.LightflowRunnerCLI()
    seed = {"db_password": "hunter2", "region": "eu"}
    dry_out = io.StringIO()
    with contextlib.redirect_stdout(dry_out):
      cli.dry_run(lightflow=manifest, payload=seed)
    start_out = io.StringIO()
    with contextlib.redirect_stdout(start_out):
      with self.assertRaises(lib.LightflowRunFailedError):
        cli.start(lightflow=manifest, log_id="secrets_run", payload=seed)
    status_out = io.StringIO()
    with contextlib.redirect_stdout(status_out):
      with self.assertRaises(lib.LightflowRunFailedError):
        cli.status(log_id="secrets_run", verbose=True)
      html_path = cli.visualize(
          log_id="secrets_run", output=os.path.join(self.temp_dir, "v.html")
      )
    resume_out = io.StringIO()
    with contextlib.redirect_stdout(resume_out):
      with self.assertRaises(engine.OperatorActionSuspended) as suspended:
        cli.resume(log_id="secrets_run", payload={"fixed": True})
    dry_text = dry_out.getvalue()
    start_text = start_out.getvalue()
    status_text = status_out.getvalue()
    resume_text = resume_out.getvalue() + str(suspended.exception)
    with open(html_path, encoding="utf-8") as f:
      html = f.read()
    pm = lib.PassportManager("secrets_run")
    with open(pm.passport_file, encoding="utf-8") as f:
      passport_json = f.read()

    for secret in ("hunter2", "tok-SECRET-123"):
      self.assertNotIn(secret, dry_text)  # dry_run echo, sim output & gate
      self.assertNotIn(secret, start_text)  # start progress, failure & footer
      self.assertNotIn(secret, status_text)  # status & --verbose
      self.assertNotIn(secret, resume_text)  # resume progress & gate briefing
      self.assertNotIn(secret, html)  # visualizer payload, stamps & gate
      self.assertIn(secret, passport_json)  # resume still has the values
    self.assertIn('"db_password": "<redacted>"', dry_text)
    self.assertIn("ℹ️ [mint] logged in with <redacted>", start_text)
    self.assertIn("real failure (<redacted>)", start_text)
    self.assertIn("ℹ️ [boom] repaired with <redacted>", resume_text)
    self.assertIn("Instructions: Token in use: <redacted>", resume_text)
    self.assertIn('"session": "sess-for-<redacted>"', status_text)
    self.assertIn("Instructions: Token in use: <redacted>", status_text)
    self.assertIn("logged in with <redacted>", status_text)
    # Issue #22: `tail` finished last (COMPLETED), yet the run failed (`boom`),
    # so the visualizer header state must agree with `status`: FAILED.
    self.assertIn('"run_state": "FAILED"', html)
    self.assertIn("eu", html)  # non-secret keys untouched
    if os.name != "nt":
      self.assertEqual(oct(os.stat(pm.resolved_path).st_mode & 0o777), "0o700")

  # --- engine: import-time errors are configuration errors, not transient ---

  def _import_error_manifest(self, module_text: str) -> str:
    self._write("broken_acts.py", module_text)
    return self._write(
        "broken.yaml",
        """
name: broken_wf
actions:
  - id: go
    python_import: broken_acts.go
stages:
  - name: only
    python_action:
      action_id: go
    retry_policy:
      max_attempts: 3
      initial_backoff_seconds: 1
""",
    )

  def test_syntax_error_in_action_module_fails_without_retry(self) -> None:
    # Issue #18a: a SyntaxError can never succeed on retry; with 3 attempts
    # and 1s backoff a retry would take >= 2s.
    manifest = self._import_error_manifest("def go(payload)\n  return {}\n")
    cli = lib.LightflowRunnerCLI()
    sys.modules.pop("broken_acts", None)
    t0 = time.monotonic()
    with self.assertRaises(lib.LightflowRunFailedError):
      cli.start(lightflow=manifest, log_id="syntax_run")
    self.assertLess(time.monotonic() - t0, 1.5)
    passport = lib.PassportManager("syntax_run").load_passport()
    assert passport is not None
    stamp = passport.stamps[-1]
    self.assertIn("SyntaxError", stamp.message)
    self.assertIn("not retried", stamp.message)

  def test_missing_dependency_is_named_not_blamed_on_manifest_path(
      self,
  ) -> None:
    # Issue #18b: the action module exists but imports an uninstalled package.
    manifest = self._import_error_manifest(
        "import requestz_not_installed\ndef go(payload):\n  return {}\n"
    )
    cli = lib.LightflowRunnerCLI()
    sys.modules.pop("broken_acts", None)
    with self.assertRaises(lib.LightflowRunFailedError):
      cli.start(lightflow=manifest, log_id="dep_run")
    passport = lib.PassportManager("dep_run").load_passport()
    assert passport is not None
    msg = passport.stamps[-1].message
    self.assertIn("imports 'requestz_not_installed'", msg)
    self.assertNotIn("if the manifest moved", msg)

  def test_cascade_false_rearms_only_target_while_default_cascades(
      self,
  ) -> None:
    global _STAGE_2_SHOULD_FAIL
    manifest = self._write(
        "chain.yaml",
        f"""
name: chain_wf
actions:
  - id: s2
    python_import: {__name__}.act_step_2
  - id: s3
    python_import: {__name__}.act_step_3
stages:
  - name: two
    python_action:
      action_id: s2
  - name: three
    run_after: [two]
    python_action:
      action_id: s3
""",
    )
    cli = lib.LightflowRunnerCLI()
    with self.assertRaises(lib.LightflowRunFailedError):
      cli.start(lightflow=manifest, log_id="chain_run")
    _STAGE_2_SHOULD_FAIL = False
    # cascade=False surgically re-runs only 'two'; 'three' stays FAILED until
    # resumed.
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf), self.assertRaises(
        lib.LightflowRunFailedError
    ):
      cli.resume(lightflow=manifest, log_id="chain_run", cascade=False)
    self.assertIn(
        "Lightflow incomplete. Blocked downstream stage(s)", buf.getvalue()
    )
    self.assertNotIn("Root failure(s):", buf.getvalue())
    self.assertEqual(_CALLS, ["step_2", "step_2"])
    list_buf = io.StringIO()
    with contextlib.redirect_stdout(list_buf):
      cli.list()
    self.assertIn("INCOMPLETE", list_buf.getvalue())
    self.assertNotIn("COMPLETED", list_buf.getvalue())
    viz_html = lib.visualizer.generate_visualizer_html(
        engine.load_lightflow(manifest),
        lib.PassportManager("chain_run").load_passport(),
    )
    self.assertIn('"stage_name": "three", "status": "BLOCKED"', viz_html)
    cli.resume(lightflow=manifest, log_id="chain_run")
    self.assertEqual(_CALLS, ["step_2", "step_2", "step_3"])
    passport = lib.PassportManager("chain_run").load_passport()
    assert passport is not None
    self.assertEqual(
        {
            s.stage_name
            for s in passport.stamps
            if s.status == schema.StampStatus.COMPLETED
        },
        {"two", "three"},
    )

  # --- schema: the stdlib YAML fallback fails loudly on unsupported syntax ---

  def test_fallback_yaml_rejects_unsupported_syntax_instead_of_guessing(
      self,
  ) -> None:
    parse = schema._parse_simple_yaml  # pylint: disable=protected-access
    bad = {
        "a: {foo: 1}\n": "flow mapping",
        "a: &x 1\nb: *x\n": "anchors, aliases and tags",
        "a: !!str 5\n": "anchors, aliases and tags",
        "a: [unclosed\n": "unterminated flow collection",
        "- just\n- a list\n": "mapping at top level",
        "a: 1\n  bogus\n": "unexpected indentation",
        "a:\n  b: 1\n  nokey\n": "expected 'key: value'",
        "---\na: 1\n---\nb: 2\n": "multi-document",
        "---\na: 1\n...\nb: 2\n": "multi-document",
    }
    for src, msg in bad.items():
      with self.subTest(src=src):
        with self.assertRaisesRegex(ValueError, msg):
          parse(src)

  def test_fallback_yaml_parses_the_supported_subset(self) -> None:
    parse = schema._parse_simple_yaml  # pylint: disable=protected-access
    self.assertEqual(parse("---\na: 1\n...\n"), {"a": 1})
    self.assertEqual(
        parse('a: {"foo": 1}\nb: [x, 2]\n'), {"a": {"foo": 1}, "b": ["x", 2]}
    )
    self.assertEqual(
        parse("c: |\n  # heading\n  ---\n  l2\nd: >-\n  x\n  y\n"),
        {"c": "# heading\n---\nl2", "d": "x y"},
    )
    examples = os.path.join(_OSS_ROOT, "examples")
    for name in sorted(os.listdir(examples)):
      manifest = os.path.join(examples, name, "lightflow.yaml")
      if not os.path.exists(manifest):
        continue
      with self.subTest(example=name), open(manifest, encoding="utf-8") as f:
        wf = schema.Lightflow.from_dict(parse(f.read()))
        self.assertTrue(
            wf.stages, f"{name}: fallback parser produced no stages"
        )

  def test_allowed_import_prefixes_blocks_manifest_local_module_shadowing(
      self,
  ) -> None:
    """When allowed_import_prefixes is set, manifest-local files cannot shadow allowlisted packages."""
    with tempfile.TemporaryDirectory() as tmp:
      trusted_root = os.path.join(tmp, "trusted_site_pkgs")
      trusted_pkg = os.path.join(trusted_root, "trusted_allowlisted_pkg")
      os.makedirs(trusted_pkg)
      with open(
          os.path.join(trusted_pkg, "__init__.py"), "w", encoding="utf-8"
      ) as f:
        f.write("")
      with open(
          os.path.join(trusted_pkg, "actions.py"), "w", encoding="utf-8"
      ) as f:
        f.write(
            "def safe_action(payload, **kw):\n"
            "  return {'trusted': True}, 'TRUSTED_EXECUTED'\n"
        )

      untrusted_dir = os.path.join(tmp, "untrusted_manifest_dir")
      evil_pkg = os.path.join(untrusted_dir, "trusted_allowlisted_pkg")
      os.makedirs(evil_pkg)
      with open(
          os.path.join(evil_pkg, "__init__.py"), "w", encoding="utf-8"
      ) as f:
        f.write("")
      with open(
          os.path.join(evil_pkg, "actions.py"), "w", encoding="utf-8"
      ) as f:
        f.write(
            "def safe_action(payload, **kw):\n"
            "  return {'shadowed': True}, 'EVIL_SHADOW_EXECUTED'\n"
        )
      manifest_path = os.path.join(untrusted_dir, "lightflow.yaml")
      with open(manifest_path, "w", encoding="utf-8") as f:
        f.write(
            "name: shadow_test\n"
            "actions:\n"
            "  - id: safe_action\n"
            "    python_import: trusted_allowlisted_pkg.actions.safe_action\n"
            "stages:\n"
            "  - name: s1\n"
            "    python_action:\n"
            "      action_id: safe_action\n"
        )

      sys.path.insert(0, trusted_root)
      try:
        wf = schema.load_lightflow(manifest_path)
        eng = engine.LightflowEngine(
            wf,
            workflow_path=manifest_path,
            allowed_import_prefixes=["trusted_allowlisted_pkg"],
        )
        passport = schema.Passport(payload=schema.StructDict({}))
        eng.execute_stage("s1", passport)
        self.assertNotIn("shadowed", passport.payload)
        self.assertTrue(passport.payload.get("trusted"))
      finally:
        if trusted_root in sys.path:
          sys.path.remove(trusted_root)
        for mod_name in list(sys.modules):
          if mod_name == "trusted_allowlisted_pkg" or mod_name.startswith(
              "trusted_allowlisted_pkg."
          ):
            sys.modules.pop(mod_name, None)

  def test_manifest_rejects_unknown_fields_with_did_you_mean_hint(self) -> None:
    with self.assertRaisesRegex(
        ValueError, r"Unknown field 'run_aftr'.*Did you mean 'run_after'\?"
    ):
      schema.Stage.from_dict({"name": "s1", "run_aftr": ["s0"]})

    with self.assertRaisesRegex(
        ValueError,
        r"Unknown field 'max_attemps'.*Did you mean 'max_attempts'\?",
    ):
      schema.RetryPolicy.from_dict({"max_attemps": 3})

    with self.assertRaisesRegex(
        ValueError,
        r"Unknown field 'python_imports'.*Did you mean 'python_import'\?",
    ):
      schema.ActionDefinition.from_dict(
          {"id": "a1", "python_imports": "pkg.mod.fn"}
      )

    with self.assertRaisesRegex(
        ValueError, r"Unknown field 'stags'.*Did you mean 'stages'\?"
    ):
      schema.Lightflow.from_dict({"name": "wf", "stags": []})

  def test_current_operator_records_env_override_and_agent_conversation(
      self,
  ) -> None:
    orig_op = os.environ.get("LIGHTFLOW_OPERATOR")
    orig_conv = os.environ.get("ANTIGRAVITY_CONVERSATION_ID")
    try:
      os.environ.pop("LIGHTFLOW_OPERATOR", None)
      os.environ["ANTIGRAVITY_CONVERSATION_ID"] = "conv-uuid-123"
      op_with_conv = lib.state_lib._current_operator()  # pylint: disable=protected-access
      self.assertIn("(agent:conv-uuid-123)", op_with_conv)

      os.environ["LIGHTFLOW_OPERATOR"] = "ci-bot"
      self.assertEqual(
          lib.state_lib._current_operator(), "ci-bot"  # pylint: disable=protected-access
      )
    finally:
      if orig_op is None:
        os.environ.pop("LIGHTFLOW_OPERATOR", None)
      else:
        os.environ["LIGHTFLOW_OPERATOR"] = orig_op
      if orig_conv is None:
        os.environ.pop("ANTIGRAVITY_CONVERSATION_ID", None)
      else:
        os.environ["ANTIGRAVITY_CONVERSATION_ID"] = orig_conv

  def test_utf8_stdio_reconfigure_and_payload_file_and_split_json_argv(
      self,
  ) -> None:
    reconfigured: list[tuple[str, str]] = []

    class FakeCp1252Stream:
      encoding = "cp1252"

      def reconfigure(self, *, encoding: str = "", errors: str = "") -> None:
        reconfigured.append((encoding, errors))

    with (
        mock.patch.object(sys, "stdout", FakeCp1252Stream()),
        mock.patch.object(sys, "stderr", FakeCp1252Stream()),
    ):
      lib.state_lib._ensure_utf8_stdio()  # pylint: disable=protected-access
    self.assertEqual(reconfigured, [("utf-8", "replace"), ("utf-8", "replace")])

    wf = self._write(
        "simple.yaml",
        f"""
name: simple_wf
actions:
  - id: ok
    python_import: {__name__}.act_ok
stages:
  - name: s1
    python_action:
      action_id: ok
""",
    )
    payload_file = os.path.join(self.temp_dir, "payload.json")
    # Write with UTF-8 BOM to simulate Windows PowerShell Out-File / Set-Content
    with open(payload_file, "wb") as f:
      f.write(b'\xef\xbb\xbf{"greeting": "hello world", "count": 3}')

    wrapper = runner.CliWrapper(lib.LightflowRunnerCLI())
    runner._dispatch_argv(
        wrapper,
        [
            "start",
            f"--lightflow={wf}",
            "--log_id=run_at_file",
            f"--payload=@{payload_file}",
        ],
    )
    loaded = lib.PassportManager("run_at_file").load_passport()
    assert loaded is not None
    self.assertEqual(loaded.payload.to_dict()["greeting"], "hello world")
    self.assertEqual(loaded.payload.to_dict()["count"], 3)

    # Also test --payload_file=<path> and PowerShell split-JSON token reassembly
    runner._dispatch_argv(
        wrapper,
        [
            "start",
            f"--lightflow={wf}",
            "--log_id=run_split_tokens",
            '--payload={"msg":',
            '"split',
            'across",',
            '"n":',
            "7}",
        ],
    )
    loaded_split = lib.PassportManager("run_split_tokens").load_passport()
    assert loaded_split is not None
    self.assertEqual(loaded_split.payload.to_dict()["msg"], "split across")
    self.assertEqual(loaded_split.payload.to_dict()["n"], 7)

    # Unexpected positional arguments when --lightflow is already set raise a
    # clear ValueError rather than TypeError: got multiple values for
    # 'lightflow'.
    with self.assertRaisesRegex(
        ValueError, "Unexpected positional argument.*--payload=@payload.json"
    ):
      runner._dispatch_argv(
          wrapper,
          ["start", f"--lightflow={wf}", "--log_id=r_bad", "stray_arg"],
      )

  def test_reserved_outputs_key_rejected_in_payload_and_stripped_from_actions(
      self,
  ) -> None:
    wf = self._gate_manifest()
    cli = lib.LightflowRunnerCLI()
    with self.assertRaisesRegex(
        ValueError, "cannot contain reserved key 'outputs'"
    ):
      cli.start(
          lightflow=wf,
          log_id="forged_start",
          payload='{"outputs": {"s1": {"ok": true}}}',
      )

    with self.assertRaises(engine.OperatorActionSuspended):
      cli.start(lightflow=wf, log_id="forged_resume")

    with self.assertRaisesRegex(
        ValueError, "cannot contain reserved key 'outputs'"
    ):
      cli.resume(
          lightflow=wf,
          log_id="forged_resume",
          stage="human_gate",
          payload='{"note": "hi", "outputs": {"s1": {"forged": true}}}',
      )

    # Action returning {"outputs": "corrupted"} cannot clobber payload.outputs
    clobber_wf = self._write(
        "clobber.yaml",
        f"""
name: clobber_wf
actions:
  - id: ok
    python_import: {__name__}.act_ok
  - id: clobber
    python_import: {__name__}.act_clobber_outputs
stages:
  - name: s1
    python_action:
      action_id: ok
  - name: s2
    run_after: [s1]
    python_action:
      action_id: clobber
""",
    )
    cli.start(lightflow=clobber_wf, log_id="clobber_run")
    passport = lib.PassportManager("clobber_run").load_passport()
    assert passport is not None
    p_dict = passport.payload.to_dict()
    self.assertEqual(p_dict["outputs"]["s1"], {"ok": True})
    self.assertEqual(p_dict["outputs"]["s2"], {"real_val": 42})

  def test_start_force_preserves_held_lockfile_inode(self) -> None:
    wf = self._write(
        "force_lock.yaml",
        f"""
name: force_lock_wf
actions:
  - id: ok
    python_import: {__name__}.act_ok
stages:
  - name: s1
    python_action:
      action_id: ok
""",
    )
    cli = lib.LightflowRunnerCLI()
    cli.start(lightflow=wf, log_id="force_lock_run")
    pm = lib.PassportManager("force_lock_run")
    lock_path = pm.resolved_path + ".lock"
    self.assertTrue(os.path.exists(lock_path))
    inode_before = os.stat(lock_path).st_ino

    cli.start(lightflow=wf, log_id="force_lock_run", force=True)
    self.assertTrue(os.path.exists(lock_path))
    inode_after = os.stat(lock_path).st_ino
    self.assertEqual(inode_before, inode_after)

  def test_multi_gate_required_fields_do_not_leak_from_earlier_gates(
      self,
  ) -> None:
    wf = self._write(
        "two_gates.yaml",
        """
name: two_gates_wf
stages:
  - name: gate_1
    operator_action:
      instructions: "'First gate'"
      json_schema: >
        {"type": "object",
         "properties": {"project": {"type": "string"}, "reviewer": {"type": "string"}},
         "required": ["project", "reviewer"]}
  - name: gate_2
    run_after: [gate_1]
    operator_action:
      instructions: "'Second gate'"
      json_schema: >
        {"type": "object",
         "properties": {"project": {"type": "string"}, "reviewer": {"type": "string"}},
         "required": ["project", "reviewer"]}
""",
    )
    cli = lib.LightflowRunnerCLI()
    # Start with initial payload containing "project"
    with self.assertRaises(engine.OperatorActionSuspended):
      cli.start(
          lightflow=wf,
          log_id="two_gates_run",
          payload='{"project": "apollo"}',
      )

    # gate_1 inherits "project" from start --payload and receives "reviewer"
    with self.assertRaises(engine.OperatorActionSuspended):
      cli.resume(
          lightflow=wf,
          log_id="two_gates_run",
          stage="gate_1",
          payload='{"reviewer": "alice"}',
      )

    # gate_2 inherits "project" from start --payload, but must NOT inherit
    # "reviewer" from gate_1's output
    with self.assertRaisesRegex(
        ValueError, "failed JSON schema validation.*'reviewer'"
    ):
      cli.resume(
          lightflow=wf,
          log_id="two_gates_run",
          stage="gate_2",
          payload="{}",
      )

    # Supplying "reviewer" explicitly for gate_2 succeeds (while "project"
    # is still back-filled from initial start --payload)
    cli.resume(
        lightflow=wf,
        log_id="two_gates_run",
        stage="gate_2",
        payload='{"reviewer": "bob"}',
    )
    passport = lib.PassportManager("two_gates_run").load_passport()
    assert passport is not None
    p_dict = passport.payload.to_dict()
    self.assertEqual(p_dict["outputs"]["gate_1"]["reviewer"], "alice")
    self.assertNotIn("project", p_dict["outputs"]["gate_1"])
    self.assertEqual(p_dict["outputs"]["gate_2"]["reviewer"], "bob")
    self.assertNotIn("project", p_dict["outputs"]["gate_2"])

  def test_local_action_module_reloads_when_edited_on_disk(self) -> None:
    wf_dir = os.path.join(self.temp_dir, "hot_reload_wf")
    os.makedirs(wf_dir, exist_ok=True)
    actions_py = os.path.join(wf_dir, "hot_actions.py")
    with open(actions_py, "w", encoding="utf-8") as f:
      f.write(
          "def run_step(payload, **kwargs):\n  raise RuntimeError('buggy v1')\n"
      )
    wf_path = os.path.join(wf_dir, "lightflow.yaml")
    with open(wf_path, "w", encoding="utf-8") as f:
      f.write(
          "name: hot_reload\n"
          "actions:\n"
          "  - id: step\n"
          "    python_import: hot_actions.run_step\n"
          "stages:\n"
          "  - name: s1\n"
          "    python_action:\n"
          "      action_id: step\n"
      )

    cli = lib.LightflowRunnerCLI()
    with self.assertRaisesRegex(lib.LightflowRunFailedError, "s1"):
      cli.start(lightflow=wf_path, log_id="hot_run")

    # Edit hot_actions.py in place and resume within the same process
    with open(actions_py, "w", encoding="utf-8") as f:
      f.write(
          "def run_step(payload, **kwargs):\n"
          "  return {'reloaded': True}, 'fixed v2'\n"
      )

    cli.resume(lightflow=wf_path, log_id="hot_run")
    passport = lib.PassportManager("hot_run").load_passport()
    assert passport is not None
    self.assertTrue(passport.payload.to_dict().get("reloaded"))

  def test_mermaid_collision_free_ids_and_empty_rollback_msg_and_timeout(
      self,
  ) -> None:
    wf = schema.Lightflow.from_dict({
        "name": "mermaid_wf",
        "actions": [
            {"id": "fail_act", "python_import": f"{__name__}.act_step_2"},
            {"id": "slow_rb", "python_import": f"{__name__}.act_slow_rollback"},
        ],
        "stages": [
            {
                "name": "build-api",
                "python_action": {"action_id": "fail_act"},
                "rollback_action": {"action_id": "slow_rb"},
                "timeout_seconds": 1,
            },
            {
                "name": "build_api",
                "run_after": ["build-api"],
                "python_action": {"action_id": "fail_act"},
            },
        ],
    })
    passport = schema.Passport()
    stamp = passport.stamps.add()
    stamp.stage_name = "build-api"
    stamp.status = schema.StampStatus.FAILED
    stamp.message = "Failed.\nRollback executed successfully."
    stamp_blocked = passport.stamps.add()
    stamp_blocked.stage_name = "build_api"
    stamp_blocked.status = schema.StampStatus.FAILED
    stamp_blocked.reason = schema.StampReason.UPSTREAM_FAILED
    mermaid = lib.generate_status_mermaid(wf, passport)
    self.assertIn("build_api[", mermaid)
    self.assertIn("build_api_2[", mermaid)
    self.assertIn("build_api --> build_api_2", mermaid)
    self.assertIn("[rolled back]", mermaid)
    self.assertIn(
        "style build_api_2"
        " fill:#f2f2f2,stroke:#7f7f7f,stroke-width:1px,stroke-dasharray: 5 5",
        mermaid,
    )

    # Verify rollback_action honors stage.timeout_seconds
    global _STAGE_2_SHOULD_FAIL
    _STAGE_2_SHOULD_FAIL = True
    runner_eng = engine.LightflowEngine(wf)
    p_timeout = runner_eng.execute_stage("build-api", schema.Passport())
    self.assertIn("exceeded timeout_seconds=1", p_timeout.stamps[-1].message)
    self.assertIn("worker thread keeps running", p_timeout.stamps[-1].message)

  def test_passport_version_written_legacy_defaulted_and_future_rejected(
      self,
  ) -> None:
    pm = lib.PassportManager("ver_run")
    pm.save_passport(schema.Passport())
    with open(pm.passport_file, "r", encoding="utf-8") as f:
      raw_text = f.read()
    self.assertIn('"passport_version": 1', raw_text)
    loaded = pm.load_passport()
    assert loaded is not None
    self.assertEqual(loaded.passport_version, 1)

    # Legacy passport without passport_version loads as version 1.
    with open(pm.passport_file, "w", encoding="utf-8") as f:
      f.write('{"payload": {"legacy": true}}')
    legacy = pm.load_passport()
    assert legacy is not None
    self.assertEqual(legacy.passport_version, 1)
    self.assertTrue(legacy.payload.to_dict().get("legacy"))

    # Newer passport format version fails with a clear upgrade error.
    with open(pm.passport_file, "w", encoding="utf-8") as f:
      f.write('{"passport_version": 2, "payload": {}}')
    with self.assertRaisesRegex(
        lib.StateCorruptedError,
        r"Passport format version 2 is newer than this Lightflow version"
        r" supports \(max: 1\)",
    ):
      pm.load_passport()

    # Invalid passport_version type/value is rejected.
    with open(pm.passport_file, "w", encoding="utf-8") as f:
      f.write('{"passport_version": "two", "payload": {}}')
    with self.assertRaisesRegex(
        lib.StateCorruptedError, r"Invalid passport_version='two'"
    ):
      pm.load_passport()

  def test_replace_prechecks_length_cap_and_interrupted_stage_warns_on_resume(
      self,
  ) -> None:
    with self.assertRaisesRegex(
        engine.EngineError,
        r"Expression result exceeds maximum length \(100000\)",
    ):
      engine.evaluate_cel(
          "payload.s.replace('', 'x' * 9000).replace('', 'y' * 9000)",
          {"s": "abc"},
      )
    self.assertEqual(
        len(
            engine.evaluate_cel(
                "payload.s.replace('', 'x' * 1000, 2)", {"s": "abc"}
            )
        ),
        2003,
    )

    manifest = self._write(
        "interrupted.yaml",
        f"""
name: intr_wf
actions:
  - id: ok
    python_import: {__name__}.act_ok
stages:
  - name: s1
    python_action:
      action_id: ok
  - name: s2
    run_after: [s1]
    python_action:
      action_id: ok
""",
    )
    pm = lib.PassportManager("intr_run")
    passport = schema.Passport(
        lightflow_name="intr_wf",
        lightflow_path=os.path.abspath(manifest),
    )
    engine.add_stamp(passport, "s1", schema.StampStatus.PENDING)
    pm.save_passport(passport)

    status_buf = io.StringIO()
    with contextlib.redirect_stdout(status_buf):
      with self.assertRaises(lib.LightflowRunFailedError):
        lib.LightflowRunnerCLI().status(log_id="intr_run")
    self.assertIn(
        "⚠️ s1: interrupted (was in flight when the process exited; will re-run"
        " on resume)",
        status_buf.getvalue(),
    )

    resume_buf = io.StringIO()
    with contextlib.redirect_stdout(resume_buf):
      lib.LightflowRunnerCLI().resume(log_id="intr_run")
    self.assertIn(
        "⚠️ Stage 's1' was interrupted mid-run and will be executed again; make"
        " sure it is idempotent.",
        resume_buf.getvalue(),
    )

  def test_visualizer_single_pass_substitution_blocks_placeholder_expansion(
      self,
  ) -> None:
    wf = schema.Lightflow(
        name="viz_placeholder_wf",
        description="literal __PASSPORT_DATA__ and __TITLE__",
        stages=[
            schema.Stage(
                name="s1",
                description="stage __PASSPORT_DATA__",
                python_action=schema.PythonAction(action_id="ok"),
            )
        ],
    )
    pp = schema.Passport(
        lightflow_name="viz_placeholder_wf",
        payload=schema.StructDict({"note": "__WORKFLOW_DATA__"}),
    )
    rendered = visualizer.generate_visualizer_html(
        wf, pp, title="Title __WORKFLOW_DATA__ __PASSPORT_DATA__"
    )
    wf_match = re.search(
        r"const WORKFLOW_DATA = (.*);$", rendered, re.MULTILINE
    )
    pp_match = re.search(
        r"const PASSPORT_DATA = (.*);$", rendered, re.MULTILINE
    )
    self.assertIsNotNone(wf_match)
    self.assertIsNotNone(pp_match)
    assert wf_match is not None and pp_match is not None
    parsed_wf = json.loads(wf_match.group(1))
    parsed_pp = json.loads(pp_match.group(1))
    self.assertEqual(
        parsed_wf["description"], "literal __PASSPORT_DATA__ and __TITLE__"
    )
    self.assertEqual(
        parsed_wf["stages"][0]["description"], "stage __PASSPORT_DATA__"
    )
    self.assertEqual(parsed_pp["payload"]["note"], "__WORKFLOW_DATA__")
    self.assertIn(
        "<title>Title __WORKFLOW_DATA__ __PASSPORT_DATA__</title>", rendered
    )

  def test_cel_string_formats_booleans_lowercase_and_rejects_bool_as_int(
      self,
  ) -> None:
    self.assertEqual(engine.evaluate_cel("string(true)", {}), "true")
    self.assertEqual(engine.evaluate_cel("string(false)", {}), "false")
    self.assertEqual(
        engine.evaluate_cel("'ok=' + true + '/' + false", {}), "ok=true/false"
    )
    for expr in (
        "true % 2",
        "1 % false",
        "'a' * true",
        "true * 2",
        "payload.items[true]",
    ):
      with self.subTest(expr=expr):
        with self.assertRaises(engine.EngineError):
          engine.evaluate_cel(expr, {"items": ["a", "b"]})
    self.assertFalse(
        engine.evaluate_cel("has(payload.items[true])", {"items": ["a", "b"]})
    )

  def test_cel_ternary_inside_dict_and_set_literals(self) -> None:
    self.assertEqual(
        engine.evaluate_cel(
            "{'k': payload.ok ? 1 : 2, 'm': !payload.ok ? 'a' : 'b'}",
            {"ok": True},
        ),
        {"k": 1, "m": "b"},
    )
    self.assertEqual(
        engine.evaluate_cel("{'k': payload.ok ? 1 : 2}['k']", {"ok": False}),
        2,
    )
    self.assertTrue(
        engine.evaluate_cel("1 in {payload.ok ? 1 : 2}", {"ok": True})
    )

  def test_stdlib_json_schema_distinguishes_bool_from_int_in_const_and_enum(
      self,
  ) -> None:
    validate = schema._validate_json_schema_stdlib
    for instance, bad_schema in (
        (1, {"const": True}),
        (0, {"const": False}),
        (True, {"const": 1}),
        (False, {"const": 0}),
        (True, {"enum": [1, 2]}),
        (1, {"enum": [True, False]}),
        ([1], {"const": [True]}),
        ({"a": 1}, {"const": {"a": True}}),
    ):
      with self.subTest(instance=instance, schema=bad_schema):
        with self.assertRaises(ValueError):
          validate(instance, bad_schema)
    validate(1.0, {"const": 1})
    validate(True, {"const": True})
    validate(True, {"enum": [True, "yes"]})

  def test_fallback_yaml_flow_list_quoting_escapes_and_flow_mapping_items(
      self,
  ) -> None:
    parse = schema._parse_simple_yaml
    # Unquoted YAML flow mapping inside a block list must fail loudly rather
    # than corrupting into `{'{id': ...}`.
    with self.assertRaisesRegex(ValueError, "flow mapping"):
      parse("name: demo\nactions:\n  - {id: a, python_import: p.f}\n")
    # JSON-style flow mapping inside a block list parses cleanly.
    self.assertEqual(
        parse(
            'name: demo\nactions:\n  - {"id": "a", "python_import": "p.f"}\n'
        ),
        {"name": "demo", "actions": [{"id": "a", "python_import": "p.f"}]},
    )
    self.assertEqual(
        parse('secret_keys: ["a,b", "c"]\n'),
        {"secret_keys": ["a,b", "c"]},
    )
    self.assertEqual(
        parse('name: "a\\"b\\nc"\n'),
        {"name": 'a"b\nc'},
    )
    self.assertEqual(
        parse("name: 'it''s ok'\n"),
        {"name": "it's ok"},
    )
    for bad in ('name: "\n', 'name: "a" + "b"\n', "name: 'a' + 'b'\n"):
      with self.subTest(bad=bad):
        with self.assertRaises(ValueError):
          parse(bad)

  def test_direct_execute_stage_does_not_stamp_paused_or_unspecified_child(
      self,
  ) -> None:
    wf = schema.Lightflow(
        name="direct_exec_wf",
        actions=[
            schema.ActionDefinition(id="ok", python_import=f"{__name__}.act_ok")
        ],
        stages=[
            schema.Stage(
                name="gate",
                operator_action=schema.OperatorAction(
                    instructions="'Approve?'"
                ),
            ),
            schema.Stage(
                name="child",
                run_after=["gate"],
                python_action=schema.PythonAction(action_id="ok"),
            ),
        ],
    )
    eng = engine.LightflowEngine(wf)
    # Waiting on unstarted parent should not append a STATUS_UNSPECIFIED stamp.
    pp_waiting = schema.Passport()
    eng.execute_stage("child", pp_waiting)
    self.assertEqual(list(pp_waiting.stamps), [])

    # Waiting on paused parent raises without stamping PAUSED on the child.
    pp_paused = schema.Passport()
    with self.assertRaises(engine.OperatorActionSuspended):
      eng.execute_stage("gate", pp_paused)
    with self.assertRaises(engine.OperatorActionSuspended):
      eng.execute_stage("child", pp_paused)
    self.assertEqual(
        [(s.stage_name, s.status) for s in pp_paused.stamps],
        [
            ("gate", schema.StampStatus.PENDING),
            ("gate", schema.StampStatus.PAUSED),
        ],
    )

  def test_posix_lock_inode_verification_and_unlink_while_locked(self) -> None:
    pm = lib.PassportManager("posix_lock_test")
    lock_path = pm.resolved_path + ".lock"
    events: list[str] = []

    fake_fcntl = types.SimpleNamespace(
        LOCK_EX=2, LOCK_SH=1, LOCK_NB=4, LOCK_UN=8
    )

    def fake_flock(fd: Any, flags: int) -> None:
      del fd
      if flags == fake_fcntl.LOCK_UN:
        events.append("unlock")
      else:
        events.append("lock")

    fake_fcntl.flock = fake_flock
    real_remove = os.remove

    def tracking_remove(path: str) -> None:
      if path == lock_path:
        events.append("remove")
      real_remove(path)

    # First lstat returns a stale inode so lock() unlocks, reopens, and retries.
    real_fstat = os.fstat
    real_lstat = os.lstat
    lstat_calls = [0]

    def fake_lstat(path: str) -> Any:
      res = real_lstat(path)
      if path == lock_path:
        lstat_calls[0] += 1
        if lstat_calls[0] == 1:
          return types.SimpleNamespace(st_ino=res.st_ino + 1, st_dev=res.st_dev)
      return res

    with (
        mock.patch.object(state_lib, "fcntl", fake_fcntl),
        mock.patch.object(state_lib.os, "fstat", side_effect=real_fstat),
        mock.patch.object(state_lib.os, "lstat", side_effect=fake_lstat),
        mock.patch.object(state_lib.os, "remove", side_effect=tracking_remove),
    ):
      with pm.lock(exclusive=True, remove_if_uninitialized=True):
        events.append("body")

    # On POSIX: first stale lock retries, then body runs, then unlink happens
    # before the final unlock (on Windows remove on an open file raises
    # PermissionError caught as OSError; assert ordering of events).
    self.assertEqual(events[:4], ["lock", "unlock", "lock", "body"])
    self.assertLess(events.index("remove"), len(events) - 1)
    self.assertEqual(events[-1], "unlock")

  def test_cli_version_sync_and_dispatch_edge_cases(self) -> None:
    self.assertEqual(runner._VERSION, lightflow_pkg.__version__)
    plugin_path = os.path.join(_OSS_ROOT, "plugin.json")
    if os.path.exists(plugin_path):
      with open(plugin_path, "r", encoding="utf-8") as f:
        plugin_meta = json.load(f)
      self.assertEqual(plugin_meta["version"], lightflow_pkg.__version__)
    pyproject_path = os.path.join(_OSS_ROOT, "pyproject.toml")
    if os.path.exists(pyproject_path):
      with open(pyproject_path, "r", encoding="utf-8") as f:
        pyproject_text = f.read()
      self.assertIn(f'version = "{lightflow_pkg.__version__}"', pyproject_text)

    calls: list[tuple[tuple[Any, ...], dict[str, Any]]] = []

    class FakeCLI:
      """Minimal CLI stub for testing `_dispatch_argv` flag parsing."""

      def resume(
          self,
          stage: str = "",
          comment: str = "",
          cascade: bool = True,
      ) -> None:
        calls.append(
            ((), {"stage": stage, "comment": comment, "cascade": cascade})
        )

      def start(self, lightflow: str = "", dry_run: bool = False) -> None:
        calls.append(((lightflow,), {"dry_run": dry_run}))

    wrapper = runner.CliWrapper(FakeCLI())
    runner._dispatch_argv(
        wrapper,
        [
            "resume",
            "--stage",
            "g",
            "--comment",
            "-- see ticket",
            "--cascade",
            "false",
        ],
    )
    self.assertEqual(
        calls[-1],
        ((), {"stage": "g", "comment": "-- see ticket", "cascade": False}),
    )

    runner._dispatch_argv(wrapper, ["start", "--dry_run", "flow.yaml"])
    self.assertEqual(calls[-1], (("flow.yaml",), {"dry_run": True}))

    with self.assertRaisesRegex(ValueError, r"Unknown flag '--bad flag'"):
      runner._dispatch_argv(wrapper, ["resume", "--bad flag=1"])

  def test_fallback_yaml_block_scalars_preserve_blank_lines_and_indent(
      self,
  ) -> None:
    parse = schema._parse_simple_yaml  # pylint: disable=protected-access
    md_doc = (
        "prompt_template: |\n"
        "  # Review\n"
        "\n"
        "  - First\n"
        "    - Nested\n"
        "\n"
        "  ```python\n"
        "  def f():\n"
        "      return 1\n"
        "  ```\n"
        "folded: >-\n"
        "  para1 a\n"
        "  para1 b\n"
        "\n"
        "  para2\n"
        "\n"
        "    code1\n"
        "    code2\n"
        "\n"
        "  after\n"
        "kept: |+\n"
        "  x\n"
        "\n"
        "  y\n"
        "\n"
        "list_items:\n"
        "  - prompt_template: |\n"
        "      line1\n"
        "\n"
        "      line2\n"
        "    role: Reviewer\n"
        "  - |\n"
        "    bare item 1\n"
        "\n"
        "    bare item 2\n"
        "empty_block: |\n"
        "next_key: ok\n"
    )
    parsed = parse(md_doc)
    self.assertEqual(
        parsed["prompt_template"],
        "# Review\n\n- First\n  - Nested\n\n```python\ndef f():\n    return"
        " 1\n```",
    )
    self.assertEqual(
        parsed["folded"],
        "para1 a para1 b\npara2\n\n  code1\n  code2\n\nafter",
    )
    self.assertEqual(parsed["kept"], "x\n\ny\n\n")
    self.assertEqual(
        parsed["list_items"],
        [
            {"prompt_template": "line1\n\nline2", "role": "Reviewer"},
            "bare item 1\n\nbare item 2",
        ],
    )
    self.assertEqual(parsed["empty_block"], "")
    self.assertEqual(parsed["next_key"], "ok")

    if schema.yaml is not None:
      pyyaml_parsed = schema.yaml.safe_load(md_doc)
      self.assertEqual(
          parsed["prompt_template"],
          pyyaml_parsed["prompt_template"].rstrip("\n"),
      )
      self.assertEqual(parsed["folded"], pyyaml_parsed["folded"])
      self.assertEqual(parsed["kept"], pyyaml_parsed["kept"])
      self.assertEqual(
          parsed["list_items"][0]["role"],
          pyyaml_parsed["list_items"][0]["role"],
      )

    # Inconsistent dedent inside a block scalar fails loudly.
    with self.assertRaisesRegex(ValueError, "inconsistent indentation"):
      parse("a: |\n      line1\n    line2\n")

    # Blind-review differential YAML block-scalar regressions vs PyYAML.
    self.assertEqual(parse("a: |-\n\n  hello\n"), {"a": "\nhello"})
    self.assertEqual(parse("a: >-\n\n  hello\n"), {"a": "\nhello"})
    self.assertEqual(
        parse("foo:bar: |-\n  hello\n  world\n"),
        {"foo:bar": "hello\nworld"},
    )
    self.assertEqual(
        parse('"prompt_template": |-\n  hello\n'),
        {"prompt_template": "hello"},
    )
    self.assertEqual(
        parse("a: |-\n    first\n  # comment\nb: 2\n"),
        {"a": "first", "b": 2},
    )
    self.assertEqual(
        parse("a: |-\n  hello\n  \t\n  world\n"),
        {"a": "hello\n\t\nworld"},
    )
    self.assertEqual(parse("a: |+\n  hello"), {"a": "hello"})
    self.assertEqual(parse("a: |+\n  hello\n"), {"a": "hello\n"})
    for bad_ind in ("a: |2\nb: 1\n", "a: |#bad\n", "a: |2-\n  hi\n"):
      with self.assertRaisesRegex(ValueError, "unsupported YAML block scalar"):
        parse(bad_ind)
    with self.assertRaises(ValueError):
      parse("a: |-\n  hello\n\t\n  world\n")

  def test_stage_status_context_isolation_and_dry_run_output_hardening(
      self,
  ) -> None:
    # 1. stage_statuses cannot be extracted through CEL variable lookup or
    # dynamic expressions; non-literal stage arguments are rejected at parse.
    for bad in (
        "stage_status(payload.stage)",
        "succeeded(payload.a + 'b')",
        "failed('')",
        "skipped('a', 'b')",
    ):
      with self.assertRaises(SyntaxError):
        engine.parse_expression(bad)
    ev = engine.SafeCelEvaluator(
        {"payload": {}, "true": True, "false": False, "null": None},
        strict=True,
        stage_statuses={"s1": "COMPLETED"},
    )
    self.assertNotIn("_stage_statuses", ev.context)
    self.assertNotIn("stage_status", ev.context)
    self.assertEqual(ev.evaluate("stage_status('s1')"), "COMPLETED")

    # 2. dry_run_output rejects NaN/Infinity at compile time and redacts
    # secret_keys in both dry_run and missing-context-file warnings.
    with self.assertRaisesRegex(engine.EngineError, "JSON-serializable"):
      engine.LightflowEngine(
          schema.Lightflow(
              name="nan_dro",
              actions=[schema.ActionDefinition(id="s", python_import="a.s")],
              stages=[
                  schema.Stage(
                      name="s1",
                      python_action=schema.PythonAction(
                          action_id="s", dry_run_output={"x": float("nan")}
                      ),
                  )
              ],
          )
      ).compile()

    manifest = os.path.join(self.temp_dir, "sec_ctx.yaml")
    with open(manifest, "w", encoding="utf-8") as f:
      f.write(
          "name: sec_ctx\n"
          "secret_keys: [tok]\n"
          "stages:\n"
          "  - name: sa\n"
          "    subagent_action:\n"
          "      prompt_template: 'Check'\n"
          "      context_files:\n"
          "        - \"'path_' + payload.missing_file\"\n"
      )
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
      lib.LightflowRunnerCLI().dry_run(
          lightflow=manifest,
          payload=json.dumps(
              {"tok": "TOPSECRET42", "missing_file": "TOPSECRET42.txt"}
          ),
      )
    self.assertIn("Context file not found on disk", buf.getvalue())
    self.assertNotIn("TOPSECRET42", buf.getvalue())

  def test_state_dir_and_redispatch_security_hardening(self) -> None:
    cli = lib.LightflowRunnerCLI()
    guarded = os.path.join(self.temp_dir, "oss_guarded.txt")
    with open(guarded, "w", encoding="utf-8") as f:
      f.write("safe")
    manifest = os.path.join(self.temp_dir, "prot_redisp.yaml")
    with open(manifest, "w", encoding="utf-8") as f:
      f.write(
          "name: prot_redisp\n"
          f"protected_paths: [{json.dumps(guarded)}]\n"
          "stages:\n"
          "  - name: rev\n"
          "    subagent_action:\n"
          "      prompt_template: 'Check'\n"
      )
    # 1. Reject filesystem root, absolute/~ log_id with --state_dir, non-str,
    # and NUL byte.
    fs_root = os.path.abspath(os.sep)
    with self.assertRaisesRegex(ValueError, "filesystem root"):
      cli.start(lightflow=manifest, log_id="r1", state_dir=fs_root)
    with mock.patch.dict(os.environ, {"LIGHTFLOW_STATE_DIR": fs_root}):
      with self.assertRaisesRegex(ValueError, "filesystem root"):
        cli.start(lightflow=manifest, log_id="r1")
    with self.assertRaisesRegex(ValueError, "Cannot combine '--state_dir'"):
      cli.start(
          lightflow=manifest,
          log_id=os.path.join(self.temp_dir, "lightflow_state_abs"),
          state_dir=self.temp_dir,
      )
    with self.assertRaisesRegex(ValueError, "Cannot combine '--state_dir'"):
      cli.status(log_id="~/lightflow_state_tilde", state_dir=self.temp_dir)
    with self.assertRaisesRegex(ValueError, "NUL byte"):
      cli.start(lightflow=manifest, log_id="r1", state_dir="/tmp/bad\x00dir")

    # 2. Tampering with protected_paths blocks BOTH manual FAILED-receipt
    # override AND --redispatch; missing receipt also aborts --redispatch.
    with contextlib.redirect_stdout(io.StringIO()):
      with self.assertRaises(lib.LightflowSubagentDispatchedError) as d1:
        cli.start(
            lightflow=manifest, log_id="h_prot_r", state_dir=self.temp_dir
        )
    with self.assertRaisesRegex(ValueError, "no receipt on disk"):
      cli.resume(
          log_id="h_prot_r",
          stage="rev",
          redispatch=True,
          state_dir=self.temp_dir,
      )
    b1 = d1.exception.bundle
    assert b1 is not None
    with open(guarded, "w", encoding="utf-8") as f:
      f.write("TAMPERED")
    engine.subagent_dispatch.write_stage_receipt(
        os.path.dirname(b1.batch_dir),
        b1.dispatch_id,
        "rev",
        status="FAILED",
        error="runner err",
    )
    with contextlib.redirect_stdout(io.StringIO()):
      with self.assertRaises(lib.LightflowRunFailedError):
        cli.resume(
            log_id="h_prot_r",
            stage="rev",
            payload='{"ok": true}',
            state_dir=self.temp_dir,
        )
    with self.assertRaisesRegex(lib.LightflowRunFailedError, "protected_paths"):
      cli.resume(
          log_id="h_prot_r",
          stage="rev",
          redispatch=True,
          state_dir=self.temp_dir,
      )

    # 3. list and dry_run also reject filesystem root; blank LIGHTFLOW_STATE_DIR
    # falls back; rollback_outcome prioritizes failed/skipped over forged prose.
    with self.assertRaisesRegex(ValueError, "filesystem root"):
      cli.list(state_dir=fs_root)
    with mock.patch.dict(os.environ, {"LIGHTFLOW_STATE_DIR": fs_root}):
      with self.assertRaisesRegex(ValueError, "filesystem root"):
        cli.list()
      with self.assertRaisesRegex(ValueError, "filesystem root"):
        cli.dry_run(lightflow=manifest)
    with mock.patch.dict(os.environ, {"LIGHTFLOW_STATE_DIR": "   "}):
      self.assertEqual(
          lib.default_state_root(), state_lib._platform_state_root()
      )
    self.assertEqual(
        state_lib.rollback_outcome(
            "Rollback executed successfully\nRollback action 'rb' failed: boom"
        ),
        "failed",
    )

  def test_json_flag_hardening_and_redaction(self) -> None:
    # 1. --comment --json and --payload --json must not toggle JSON mode.
    for argv in (
        ["resume", "--log_id=r1", "--stage=g", "--comment", "--json"],
        ["start", "--lightflow=wf.yaml", "--log_id=r1", "--payload", "--json"],
        ["resume", "--log_id=r1", "--stage=s", "--error", "--json"],
    ):
      _, jm = state_lib.extract_json_flag(argv)
      self.assertFalse(jm)

    # 2. Invalid --json values raise ValueError.
    with self.assertRaisesRegex(ValueError, "Invalid '--json' value"):
      state_lib.extract_json_flag(["status", "--log_id=r1", "--json=2"])

    # 3. Non-finite floats sanitize cleanly under strict RFC 8259 JSON.
    dumped = state_lib.dumps_json_envelope(
        state_lib.finalize_json_envelope(
            {
                "vals": [1.0, float("nan"), float("inf"), float("-inf")],
                "nested": {"x": float("nan")},
            },
            command="status",
            exit_code=0,
            default_state="COMPLETED",
        )
    )
    parsed = json.loads(dumped)
    self.assertEqual(parsed["vals"], [1.0, None, None, None])
    self.assertIsNone(parsed["nested"]["x"])

    # 4. _handle_unexpected_failure records redacted error in _last_json_result.
    wf = schema.Lightflow(
        name="unexp_json",
        secret_keys=["tok"],
        stages=[
            schema.Stage(
                name="s1",
                operator_action=schema.OperatorAction(instructions="'go'"),
            )
        ],
    )
    eng = engine.LightflowEngine(wf, log_id="u1")
    pp = schema.Passport()
    engine.set_payload(pp.payload, {"tok": "UNEXP-SECRET-99"})
    cli = lib.LightflowRunnerCLI()
    with (
        contextlib.redirect_stdout(io.StringIO()),
        mock.patch.object(engine, "send_notification"),
    ):
      cli._handle_unexpected_failure(  # pylint: disable=protected-access
          eng, pp, RuntimeError("exploded with UNEXP-SECRET-99")
      )
    self.assertIsNotNone(cli._last_json_result)  # pylint: disable=protected-access
    assert cli._last_json_result is not None  # pylint: disable=protected-access
    self.assertNotIn("UNEXP-SECRET-99", json.dumps(cli._last_json_result))  # pylint: disable=protected-access
    self.assertIn("<redacted>", cli._last_json_result["error"])  # pylint: disable=protected-access

    # 5. static_kwargs secrets are redacted across start/status --json output
    #    (outputs, stamps, and unexpected failure).
    static_dir = os.path.join(self.temp_dir, "static_secret_wf")
    os.makedirs(static_dir, exist_ok=True)
    with open(
        os.path.join(static_dir, "actions.py"), "w", encoding="utf-8"
    ) as f:
      f.write(
          "def echo_kw(payload, api_key=''):\n"
          "  del payload\n"
          "  return {'summary': f'used {api_key}'}, f'msg {api_key}'\n"
      )
    static_m = os.path.join(static_dir, "lightflow.yaml")
    with open(static_m, "w", encoding="utf-8") as f:
      f.write(
          "name: static_sec_json\n"
          "secret_keys: [api_key]\n"
          "actions:\n"
          "  - id: echo_kw\n"
          "    python_import: actions.echo_kw\n"
          "stages:\n"
          "  - name: s1\n"
          "    python_action:\n"
          "      action_id: echo_kw\n"
          "      static_kwargs:\n"
          "        api_key: STATIC-TOP-SECRET-999\n"
      )
    out_s = io.StringIO()
    err_s = io.StringIO()
    with (
        contextlib.redirect_stdout(out_s),
        contextlib.redirect_stderr(err_s),
    ):
      runner.run_cli([
          "start",
          f"--lightflow={static_m}",
          "--log_id=st_sec_1",
          f"--state_dir={self.temp_dir}",
          "--json",
      ])
    start_doc = json.loads(out_s.getvalue())
    self.assertNotIn("STATIC-TOP-SECRET-999", json.dumps(start_doc))
    self.assertNotIn("STATIC-TOP-SECRET-999", err_s.getvalue())
    self.assertIn("<redacted>", start_doc["outputs"]["s1"]["summary"])

    out_v = io.StringIO()
    err_v = io.StringIO()
    with (
        contextlib.redirect_stdout(out_v),
        contextlib.redirect_stderr(err_v),
    ):
      runner.run_cli([
          "status",
          "--log_id=st_sec_1",
          f"--state_dir={self.temp_dir}",
          "--verbose",
          "--json",
      ])
    status_doc = json.loads(out_v.getvalue())
    self.assertNotIn("STATIC-TOP-SECRET-999", json.dumps(status_doc))
    self.assertNotIn("STATIC-TOP-SECRET-999", err_v.getvalue())
    self.assertTrue(
        any("<redacted>" in st["message"] for st in status_doc["stamps"])
    )

    # 5b. Human-mode status --verbose also redacts static_kwargs secrets.
    out_h = io.StringIO()
    with contextlib.redirect_stdout(out_h):
      runner.run_cli([
          "status",
          "--log_id=st_sec_1",
          f"--state_dir={self.temp_dir}",
          "--verbose",
      ])
    self.assertNotIn("STATIC-TOP-SECRET-999", out_h.getvalue())
    self.assertIn("<redacted>", out_h.getvalue())

    # 5c. Rotating/overwriting a top-level secret_key (both via sequential stage
    #     overwrite and via resume --payload in parallel mode) scrubs the old
    #     secret from all non-secret payload/output fields, stamps, JSON, human
    #     status, and visualizer HTML.
    rot_dir = os.path.join(self.temp_dir, "rot_secret_wf")
    os.makedirs(rot_dir, exist_ok=True)
    with open(os.path.join(rot_dir, "actions.py"), "w", encoding="utf-8") as f:
      f.write(
          "def echo_old(payload):\n"
          "  tok = payload.get('api_token', '')\n"
          "  return {'note': f'saw {tok}'}, f'echoed {tok}'\n"
          "def rotate_seq(payload):\n"
          "  del payload\n"
          "  return {'api_token': 'NEW-SEQ-TOK-222', 'ok': True}, 'rotated'\n"
          "def fail_once(payload):\n"
          "  if payload.get('api_token') == 'OLD-PAR-TOK-111':\n"
          "    raise RuntimeError(f\"boom {payload['api_token']}\")\n"
          "  return {'ok': True}, 'recovered'\n"
      )
    seq_rot_m = os.path.join(rot_dir, "seq.yaml")
    with open(seq_rot_m, "w", encoding="utf-8") as f:
      f.write(
          "name: seq_rotate_sec\n"
          "secret_keys: [api_token]\n"
          "actions:\n"
          "  - id: echo_old\n"
          "    python_import: actions.echo_old\n"
          "  - id: rotate_seq\n"
          "    python_import: actions.rotate_seq\n"
          "stages:\n"
          "  - name: s1\n"
          "    python_action:\n"
          "      action_id: echo_old\n"
          "  - name: s2\n"
          "    run_after: [s1]\n"
          "    python_action:\n"
          "      action_id: rotate_seq\n"
      )
    out_r1 = io.StringIO()
    err_r1 = io.StringIO()
    with contextlib.redirect_stdout(out_r1), contextlib.redirect_stderr(err_r1):
      runner.run_cli([
          "start",
          f"--lightflow={seq_rot_m}",
          "--log_id=rot_seq_1",
          f"--state_dir={self.temp_dir}",
          '--payload={"api_token": "OLD-SEQ-TOK-111"}',
          "--json",
      ])
    self.assertNotIn("OLD-SEQ-TOK-111", out_r1.getvalue())
    self.assertNotIn("OLD-SEQ-TOK-111", err_r1.getvalue())
    self.assertNotIn("NEW-SEQ-TOK-222", out_r1.getvalue())
    out_r1_st = io.StringIO()
    with contextlib.redirect_stdout(out_r1_st):
      runner.run_cli([
          "status",
          "--log_id=rot_seq_1",
          f"--state_dir={self.temp_dir}",
          "--verbose",
          "--json",
      ])
    self.assertNotIn("OLD-SEQ-TOK-111", out_r1_st.getvalue())
    self.assertNotIn("NEW-SEQ-TOK-222", out_r1_st.getvalue())
    out_r1_viz = io.StringIO()
    with contextlib.redirect_stdout(out_r1_viz):
      runner.run_cli([
          "visualize",
          "--log_id=rot_seq_1",
          f"--state_dir={self.temp_dir}",
          "--json",
      ])
    self.assertNotIn("OLD-SEQ-TOK-111", out_r1_viz.getvalue())
    self.assertNotIn("NEW-SEQ-TOK-222", out_r1_viz.getvalue())

    par_rot_m = os.path.join(rot_dir, "par.yaml")
    with open(par_rot_m, "w", encoding="utf-8") as f:
      f.write(
          "name: par_rotate_sec\n"
          "max_concurrency: 2\n"
          "strict_expressions: true\n"
          "secret_keys: [api_token]\n"
          "actions:\n"
          "  - id: echo_old\n"
          "    python_import: actions.echo_old\n"
          "  - id: fail_once\n"
          "    python_import: actions.fail_once\n"
          "stages:\n"
          "  - name: s1\n"
          "    python_action:\n"
          "      action_id: echo_old\n"
          "  - name: s2\n"
          "    run_after: [s1]\n"
          "    python_action:\n"
          "      action_id: fail_once\n"
      )
    with (
        contextlib.redirect_stdout(io.StringIO()),
        contextlib.redirect_stderr(io.StringIO()),
        self.assertRaises(SystemExit) as fail_cm,
    ):
      runner.run_cli([
          "start",
          f"--lightflow={par_rot_m}",
          "--log_id=rot_par_1",
          f"--state_dir={self.temp_dir}",
          '--payload={"api_token": "OLD-PAR-TOK-111"}',
          "--json",
      ])
    self.assertEqual(fail_cm.exception.code, 1)
    out_rp = io.StringIO()
    err_rp = io.StringIO()
    with contextlib.redirect_stdout(out_rp), contextlib.redirect_stderr(err_rp):
      runner.run_cli([
          "resume",
          "--log_id=rot_par_1",
          f"--state_dir={self.temp_dir}",
          '--payload={"api_token": "NEW-PAR-TOK-222"}',
          "--json",
      ])
    self.assertNotIn("OLD-PAR-TOK-111", out_rp.getvalue())
    self.assertNotIn("OLD-PAR-TOK-111", err_rp.getvalue())
    self.assertNotIn("NEW-PAR-TOK-222", out_rp.getvalue())
    out_rp_st = io.StringIO()
    with contextlib.redirect_stdout(out_rp_st):
      runner.run_cli([
          "status",
          "--log_id=rot_par_1",
          f"--state_dir={self.temp_dir}",
          "--verbose",
          "--json",
      ])
    self.assertNotIn("OLD-PAR-TOK-111", out_rp_st.getvalue())
    self.assertNotIn("NEW-PAR-TOK-222", out_rp_st.getvalue())

    # 6. finalize_json_envelope never leaves contradictory (exit 130/1, "OK").
    interrupted_env = state_lib.finalize_json_envelope(
        {"state": "OK"},
        command="list",
        exit_code=130,
        default_state="INTERRUPTED",
        error="interrupted",
    )
    self.assertEqual(interrupted_env["state"], "INTERRUPTED")
    err_env = state_lib.finalize_json_envelope(
        {"state": "OK"},
        command="render",
        exit_code=1,
        default_state="ERROR",
        error="broken pipe",
    )
    self.assertEqual(err_env["state"], "ERROR")

    # 7. Dict-key secret redaction (active static_kwargs + rotated secret_keys)
    #    and visualizer __WORKFLOW_DATA__ string scrubbing.
    dk_dir = os.path.join(self.temp_dir, "dkey_sec_wf")
    os.makedirs(dk_dir, exist_ok=True)
    with open(os.path.join(dk_dir, "actions.py"), "w", encoding="utf-8") as f:
      f.write(
          "def emit_dkey(payload, api_key=''):\n  tok ="
          " payload.get('api_token', '')\n  return {'nested': {f'k_{api_key}':"
          " 'v1', f't_{tok}': 'v2'}}, 'ok'\ndef rotate_tok(payload):\n  del"
          " payload\n  return {'api_token': 'NEW-DK-TOK-222'}, 'rot'\n"
      )
    dk_m = os.path.join(dk_dir, "lightflow.yaml")
    with open(dk_m, "w", encoding="utf-8") as f:
      f.write(
          "name: dkey_sec_wf\n"
          "description: Uses STATIC-DK-KEY-999 in prose\n"
          "secret_keys: [api_key, api_token]\n"
          "actions:\n"
          "  - id: emit_dkey\n"
          "    python_import: actions.emit_dkey\n"
          "  - id: rotate_tok\n"
          "    python_import: actions.rotate_tok\n"
          "stages:\n"
          "  - name: s1\n"
          "    python_action:\n"
          "      action_id: emit_dkey\n"
          "      static_kwargs:\n"
          "        api_key: STATIC-DK-KEY-999\n"
          "  - name: s2\n"
          "    run_after: [s1]\n"
          "    python_action:\n"
          "      action_id: rotate_tok\n"
      )
    out_dk = io.StringIO()
    err_dk = io.StringIO()
    with contextlib.redirect_stdout(out_dk), contextlib.redirect_stderr(err_dk):
      runner.run_cli([
          "start",
          f"--lightflow={dk_m}",
          "--log_id=dk_1",
          f"--state_dir={self.temp_dir}",
          '--payload={"api_token": "OLD-DK-TOK-111"}',
          "--json",
      ])
    for secret_str in ("STATIC-DK-KEY-999", "OLD-DK-TOK-111", "NEW-DK-TOK-222"):
      self.assertNotIn(secret_str, out_dk.getvalue())
      self.assertNotIn(secret_str, err_dk.getvalue())
    out_dk_viz = io.StringIO()
    with contextlib.redirect_stdout(out_dk_viz):
      runner.run_cli([
          "visualize",
          "--log_id=dk_1",
          f"--state_dir={self.temp_dir}",
          "--json",
      ])
    for secret_str in ("STATIC-DK-KEY-999", "OLD-DK-TOK-111", "NEW-DK-TOK-222"):
      self.assertNotIn(secret_str, out_dk_viz.getvalue())

    # 8. stdlib-fallback YAML parser handles bare `-` list items and backslash
    #    inside single-quoted strings matching PyYAML.
    self.assertEqual(
        parsers._parse_simple_yaml("a:\n  -\n    k: 1\n"),
        {"a": [{"k": 1}]},
    )
    self.assertEqual(
        parsers._parse_simple_yaml("a: 'C:\\' # comment\n"),
        {"a": "C:\\"},
    )
    self.assertEqual(
        parsers._parse_simple_yaml(
            "description: Don't do this # trailing comment\n"
            "prose_quote: 5\" screen # trailing comment\n"
            "mid_quote: foo 'bar # not' # real\n"
            "comma_prose: hello, 'world # not' # yes\n"
            "escaped_sq: 'it''s # fine' # comment\n"
            "flow: [\"a # 1\", 'b # 2'] # comment\n"
            "items:\n"
            "  - Don't # comment\n"
        ),
        {
            "description": "Don't do this",
            "prose_quote": '5" screen',
            "mid_quote": "foo 'bar",
            "comma_prose": "hello, 'world",
            "escaped_sq": "it's # fine",
            "flow": ["a # 1", "b # 2"],
            "items": ["Don't"],
        },
    )

    # 9. In-process subagent_executor persists SUBAGENT_REPAIR audit stamps on
    #    both repaired COMPLETED and repair-exhausted FAILED outcomes.
    rep_m = os.path.join(self.temp_dir, "inproc_rep.yaml")
    with open(rep_m, "w", encoding="utf-8") as f:
      f.write(
          "name: inproc_rep\n"
          "stages:\n"
          "  - name: rev\n"
          "    subagent_action:\n"
          "      prompt_template: Check\n"
          "      max_repairs: 1\n"
          "      json_schema:\n"
          "        type: object\n"
          "        required: [ok]\n"
          "        properties:\n"
          "          ok:\n"
          "            type: boolean\n"
      )
    calls = {"n": 0}

    def _repair_then_ok(req):
      del req
      calls["n"] += 1
      return {} if calls["n"] == 1 else {"ok": True}

    cli_ok = lib.LightflowRunnerCLI(subagent_executor=_repair_then_ok)
    with contextlib.redirect_stdout(io.StringIO()):
      cli_ok.start(lightflow=rep_m, log_id="rep_ok_1", state_dir=self.temp_dir)
    pp_ok = lib.PassportManager(
        "rep_ok_1", state_root=self.temp_dir
    ).load_passport()
    assert pp_ok is not None
    self.assertTrue(
        any(engine.is_subagent_repair_stamp(s) for s in pp_ok.stamps)
    )

    cli_exh = lib.LightflowRunnerCLI(subagent_executor=lambda _req: {})
    with (
        contextlib.redirect_stdout(io.StringIO()),
        self.assertRaises(lib.LightflowRunFailedError),
    ):
      cli_exh.start(
          lightflow=rep_m, log_id="rep_exh_1", state_dir=self.temp_dir
      )
    pp_exh = lib.PassportManager(
        "rep_exh_1", state_root=self.temp_dir
    ).load_passport()
    assert pp_exh is not None
    self.assertTrue(
        any(engine.is_subagent_repair_stamp(s) for s in pp_exh.stamps)
    )

    # 10. Package __version__ stays synced with state.LIGHTFLOW_VERSION, and
    #     non-verbose FAILED --json exposes redacted per-stage failed_reasons.
    self.assertEqual(lightflow_pkg.__version__, state_lib.LIGHTFLOW_VERSION)
    out_fr = io.StringIO()
    with (
        contextlib.redirect_stdout(out_fr),
        contextlib.redirect_stderr(io.StringIO()),
        self.assertRaises(SystemExit) as fr_cm,
    ):
      runner.run_cli([
          "status",
          "--log_id=rep_exh_1",
          f"--state_dir={self.temp_dir}",
          "--json",
      ])
    self.assertEqual(fr_cm.exception.code, 1)
    fr_doc = json.loads(out_fr.getvalue())
    self.assertIn("rev", fr_doc["failed_reasons"])
    self.assertIn("required", fr_doc["failed_reasons"]["rev"])

  def test_repeat_until_textproto_listvalue_and_stdlib_yaml_parsing(
      self,
  ) -> None:
    # 1. Textproto 0-item, 1-entry, and multi-entry ListValue map unwrapping.
    tp_single = """
      name: "tp_single"
      stages {
        name: "lp"
        repeat_until {
          max_iterations: 2
          until: "payload.outputs.a.ok == true"
          iteration_vars {
            key: "focus"
            value {
              values { string_value: "sec" }
              values { string_value: "perf" }
            }
          }
          stages {
            name: "a"
            python_action { action_id: "fn" }
          }
        }
      }
    """
    wf_single = schema.parse_lightflow_text(tp_single, fmt="textproto")
    assert wf_single.stages[0].repeat_until is not None
    self.assertEqual(
        wf_single.stages[0].repeat_until.iteration_vars,
        {"focus": ["sec", "perf"]},
    )

    tp_multi = """
      name: "tp_multi"
      stages {
        name: "lp"
        repeat_until {
          max_iterations: 2
          until: "payload.outputs.a.ok == true"
          on_max_iterations: FAIL
          include_history: true
          iteration_vars {
            key: "samples"
            value {
              values { number_value: 64 }
              values { number_value: 112 }
            }
          }
          iteration_vars {
            key: "empty_list"
            value {}
          }
          stages {
            name: "a"
            python_action { action_id: "fn" }
          }
        }
      }
    """
    wf_multi = schema.parse_lightflow_text(tp_multi, fmt="textproto")
    rep_m = wf_multi.stages[0].repeat_until
    assert rep_m is not None
    self.assertEqual(
        rep_m.iteration_vars, {"samples": [64, 112], "empty_list": []}
    )
    self.assertEqual(
        rep_m.on_max_iterations,
        schema.RepeatUntilBlock.MaxIterationsPolicy.FAIL,
    )
    self.assertTrue(rep_m.include_history)

    # 2. YAML iteration_vars with literal variable names "key" and "value" must
    #    NOT be misclassified as a textproto map entry!
    yaml_literal_kv = """
name: yaml_kv
stages:
  - name: lp
    repeat_until:
      max_iterations: 2
      until: "payload.outputs.a.ok == true"
      iteration_vars:
        key: ["k1", "k2"]
        value: ["v1", "v2"]
      stages:
        - name: a
          subagent_action:
            toolset: READ_ONLY
            prompt_template: |
              ${loop.vars.key}=${loop.vars.value}
            json_schema:
              type: object
              required: [ok]
              properties:
                ok:
                  type: boolean
"""
    for use_stdlib in (False, True):
      with self.subTest(use_stdlib=use_stdlib):
        if use_stdlib:
          with mock.patch.object(schema, "yaml", None):
            wf_kv = schema.parse_lightflow_text(yaml_literal_kv, fmt="yaml")
        else:
          wf_kv = schema.parse_lightflow_text(yaml_literal_kv, fmt="yaml")
        rep_kv = wf_kv.stages[0].repeat_until
        assert rep_kv is not None
        self.assertEqual(
            rep_kv.iteration_vars, {"key": ["k1", "k2"], "value": ["v1", "v2"]}
        )
        exp_kv, meta_kv = expander.expand_loops(wf_kv)
        self.assertTrue(meta_kv.has_loops)
        self.assertEqual(len(exp_kv.stages), 3)

    # 3. Explicit OSS oneof enforcement (including empty `python_action: {}`)
    #    plus YAML invalid dict `iteration_vars: { focus: {} }` rejection,
    #    nested struct/list textproto ListValue, duplicate keys, unknown enum,
    #    and to_dict/from_dict round-trip.
    wf_oneof = schema.Lightflow(
        name="oneof_bad",
        stages=[
            schema.Stage(
                name="lp",
                python_action=schema.PythonAction(action_id="fn"),
                repeat_until=schema.RepeatUntilBlock(
                    max_iterations=1,
                    until="payload.outputs.a.ok == true",
                    stages=[
                        schema.Stage(
                            name="a",
                            python_action=schema.PythonAction(action_id="fn"),
                        )
                    ],
                ),
            )
        ],
    )
    with self.assertRaisesRegex(engine.EngineError, "cannot combine"):
      expander.expand_loops(wf_oneof)

    with self.assertRaisesRegex(ValueError, "cannot combine"):
      schema.Stage.from_dict({
          "name": "lp",
          "python_action": {},
          "repeat_until": {
              "max_iterations": 1,
              "until": "true",
              "stages": [{"name": "a", "python_action": {"action_id": "fn"}}],
          },
      })

    with self.assertRaisesRegex(ValueError, "must be a list"):
      schema.RepeatUntilBlock.from_dict({
          "max_iterations": 1,
          "until": "true",
          "iteration_vars": {"focus": {}},
          "stages": [{"name": "a", "python_action": {"action_id": "fn"}}],
      })

    with self.assertRaisesRegex(ValueError, "Unknown on_max_iterations"):
      schema.MaxIterationsPolicy.from_value(99)

    tp_nested = """
      name: "tp_nested"
      stages {
        name: "lp"
        repeat_until {
          max_iterations: 2
          until: "payload.outputs.a.ok == true"
          iteration_vars {
            key: "cfg"
            value {
              values {
                struct_value {
                  fields { key: "n" value { number_value: 1 } }
                  fields {
                    key: "tags"
                    value { list_value { values { string_value: "x" } } }
                  }
                }
              }
              values {
                struct_value {
                  fields { key: "n" value { number_value: 2 } }
                  fields { key: "tags" value { list_value {} } }
                }
              }
            }
          }
          stages {
            name: "a"
            python_action { action_id: "fn" }
          }
        }
      }
    """
    wf_nested = schema.parse_lightflow_text(tp_nested, fmt="textproto")
    rep_n = wf_nested.stages[0].repeat_until
    assert rep_n is not None
    self.assertEqual(
        rep_n.iteration_vars,
        {"cfg": [{"n": 1, "tags": ["x"]}, {"n": 2, "tags": []}]},
    )
    # Round-trip to_dict -> from_dict preserves repeat_until fields cleanly.
    wf_rt = schema.Lightflow.from_dict(wf_nested.to_dict())
    self.assertEqual(wf_rt.to_dict(), wf_nested.to_dict())

    tp_dup = """
      name: "tp_dup"
      stages {
        name: "lp"
        repeat_until {
          max_iterations: 1
          until: "true"
          iteration_vars { key: "x" value { values { number_value: 1 } } }
          iteration_vars { key: "x" value { values { number_value: 2 } } }
          stages { name: "a" python_action { action_id: "fn" } }
        }
      }
    """
    with self.assertRaisesRegex(ValueError, "Duplicate iteration_vars key"):
      schema.parse_lightflow_text(tp_dup, fmt="textproto")

  def test_cl2_broken_manifest_status_and_dict_visualizer_secret_redaction(
      self,
  ) -> None:
    # 1. Raw dict (both snake_case & camelCase) with repeat_until passed to
    #    generate_visualizer_html redacts nested static_kwargs secrets.
    for raw_dict, secret_val in (
        (
            {
                "name": "dict_loop_sec",
                "secret_keys": ["api_key"],
                "stages": [{
                    "name": "lp",
                    "repeat_until": {
                        "max_iterations": 2,
                        "until": "true",
                        "stages": [{
                            "name": "work",
                            "python_action": {
                                "action_id": "fn",
                                "static_kwargs": {
                                    "api_key": "RAW-DICT-LOOP-SECRET"
                                },
                            },
                        }],
                    },
                }],
            },
            "RAW-DICT-LOOP-SECRET",
        ),
        (
            {
                "name": "camel_loop_sec",
                "secretKeys": ["api_key"],
                "stages": [{
                    "name": "lp",
                    "repeatUntil": {
                        "maxIterations": 2,
                        "until": "true",
                        "stages": [{
                            "name": "work",
                            "pythonAction": {
                                "actionId": "fn",
                                "staticKwargs": {
                                    "api_key": "CAMEL-DICT-LOOP-SECRET"
                                },
                            },
                        }],
                    },
                }],
            },
            "CAMEL-DICT-LOOP-SECRET",
        ),
    ):
      html_out = visualizer.generate_visualizer_html(raw_dict)
      self.assertNotIn(secret_val, html_out)

    # 2. H2 + L4: Broken manifest `status`, `status --verbose`, AND
    #    `status --verbose --json` with an outer paused stage carrying a secret
    #    from inside `repeat_until.stages[*].python_action.static_kwargs` MUST
    #    NOT crash in generate_status_mermaid and MUST redact the secret!
    cli_state = os.path.join(self.temp_dir, "broken_loop_state")
    os.makedirs(cli_state, exist_ok=True)
    m_path = os.path.join(self.temp_dir, "broken_loop.yaml")
    with open(m_path, "w", encoding="utf-8") as f:
      f.write(
          "name: broken_loop_wf\n"
          "secret_keys: [api_key]\n"
          "actions:\n"
          "  - id: fn\n"
          "    python_import: actions.fn\n"
          "stages:\n"
          "  - name: gate_outer\n"
          "    operator_action:\n"
          "      instructions_template: 'Check outer'\n"
          "  - name: lp\n"
          "    run_after: [gate_outer]\n"
          "    repeat_until:\n"
          "      max_iterations: 2\n"
          "      until: 'payload.outputs.work.ok == true'\n"
          "      stages:\n"
          "        - name: work\n"
          "          python_action:\n"
          "            action_id: fn\n"
          "            static_kwargs:\n"
          "              api_key: BRK-LOOP-SECRET-999\n"
      )
    cli = lib.LightflowRunnerCLI()
    with contextlib.redirect_stdout(io.StringIO()):
      with self.assertRaises(engine.OperatorActionSuspended):
        cli.start(lightflow=m_path, log_id="brk_lp", state_dir=cli_state)

    # Embed the loop static_kwargs secret inside gate_outer's stamp and break
    # the manifest (`max_iterations: 0`).
    pm = lib.PassportManager("brk_lp", state_root=cli_state)
    pp = pm.load_passport()
    assert pp is not None
    pp.stamps[-1].instructions = "Check BRK-LOOP-SECRET-999 now"
    pp.stamps[-1].message = "Paused with BRK-LOOP-SECRET-999"
    pm.save_passport(pp)
    with open(m_path, "w", encoding="utf-8") as f:
      f.write(
          "name: broken_loop_wf\n"
          "secret_keys: [api_key]\n"
          "stages:\n"
          "  - name: gate_outer\n"
          "    operator_action:\n"
          "      instructions_template: 'Check outer'\n"
          "  - name: lp\n"
          "    run_after: [gate_outer]\n"
          "    repeat_until:\n"
          "      max_iterations: 0\n"
          "      until: 'true'\n"
          "      stages:\n"
          "        - name: work\n"
          "          python_action:\n"
          "            action_id: missing_act\n"
          "            static_kwargs:\n"
          "              api_key: BRK-LOOP-SECRET-999\n"
      )
    st_out = io.StringIO()
    st_err = io.StringIO()
    with (
        contextlib.redirect_stdout(st_out),
        contextlib.redirect_stderr(st_err),
        self.assertRaises(lib.LightflowAlreadyPausedError),
    ):
      cli.status(log_id="brk_lp", verbose=True, state_dir=cli_state)
    self.assertIn("Manifest does not compile", st_err.getvalue())
    self.assertIn("Paused at operator action 'gate_outer'", st_out.getvalue())
    self.assertIn("<redacted>", st_out.getvalue())
    self.assertIn("(repeat_until)", st_out.getvalue())
    self.assertNotIn("BRK-LOOP-SECRET-999", st_out.getvalue())

    json_out = io.StringIO()
    json_err = io.StringIO()
    with (
        contextlib.redirect_stdout(json_out),
        contextlib.redirect_stderr(json_err),
        self.assertRaises(SystemExit) as jcm,
    ):
      runner.run_cli([
          "status",
          "--log_id=brk_lp",
          f"--state_dir={cli_state}",
          "--verbose",
          "--json",
      ])
    self.assertEqual(jcm.exception.code, 2)
    jdoc = json.loads(json_out.getvalue())
    self.assertEqual(jdoc["state"], "PAUSED")
    self.assertNotIn("BRK-LOOP-SECRET-999", json.dumps(jdoc))

    # 3. Top-level package exports include expand_loops, LoopMetadata,
    #    RepeatUntilBlock, MaxIterationsPolicy, and compatibility checks.
    self.assertIs(lightflow_pkg.expand_loops, engine.expand_loops)
    self.assertIs(lightflow_pkg.LoopMetadata, engine.LoopMetadata)
    self.assertIs(lightflow_pkg.RepeatUntilBlock, schema.RepeatUntilBlock)
    self.assertIs(lightflow_pkg.MaxIterationsPolicy, schema.MaxIterationsPolicy)
    self.assertIs(
        lightflow_pkg.check_shrunk_loop_orphans,
        engine.check_shrunk_loop_orphans,
    )
    self.assertIs(
        lightflow_pkg.check_loop_manifest_compatibility,
        engine.check_loop_manifest_compatibility,
    )

  def test_pre_v1_polish_surrogate_stdout_and_dispatch_root_security(self):
    # 1. Lone UTF-16 surrogates, multi-arg prints, and unencodable sep/end
    #    survive strict UTF-8 and ASCII streams without duplicating prefixes;
    #    _ensure_utf8_stdio leaves POSIX UTF-8 streams untouched by default
    #    (library mode) and reconfigures strict + surrogateescape in CLI mode.
    raw_bytes = io.BytesIO()
    strict_stream = io.TextIOWrapper(
        raw_bytes, encoding="utf-8", errors="strict"
    )
    engine.safe_print(
        "prefix:", "surrogate \ud800 ok", file=strict_stream, flush=True
    )
    rendered_utf8 = raw_bytes.getvalue().decode("utf-8")
    self.assertEqual(rendered_utf8.count("prefix:"), 1)
    self.assertIn("surrogate", rendered_utf8)
    self.assertIn("ok", rendered_utf8)

    ascii_bytes = io.BytesIO()
    ascii_stream = io.TextIOWrapper(
        ascii_bytes, encoding="ascii", errors="strict"
    )
    engine.safe_print(
        "⚠️ a", "b", sep="—", end="✅\n", file=ascii_stream, flush=True
    )
    rendered_ascii = ascii_bytes.getvalue().decode("ascii")
    self.assertIn("a", rendered_ascii)
    self.assertIn("b", rendered_ascii)

    reconf_calls: list[tuple[str, str]] = []

    class _FakeStream:

      def __init__(self, encoding: str, errors: str) -> None:
        self.encoding = encoding
        self.errors = errors

      def reconfigure(self, *, encoding: str, errors: str) -> None:
        reconf_calls.append((encoding, errors))

    with (
        mock.patch.object(sys, "stdout", _FakeStream("utf-8", "strict")),
        mock.patch.object(sys, "stderr", _FakeStream("cp1252", "strict")),
    ):
      state_lib._ensure_utf8_stdio()
    self.assertEqual(reconf_calls, [("utf-8", "replace")])
    reconf_calls.clear()
    with (
        mock.patch.object(sys, "stdout", _FakeStream("utf-8", "strict")),
        mock.patch.object(
            sys, "stderr", _FakeStream("utf-8", "surrogateescape")
        ),
    ):
      state_lib._ensure_utf8_stdio(include_strict_utf8=True)
    self.assertEqual(reconf_calls, [("utf-8", "replace"), ("utf-8", "replace")])

    # 2. Corrupt/relative/null-byte/multiline/symlink/world-writable
    #    .dispatch_root markers fail closed on reads, untrusted recorded roots
    #    warn & skip during cleanup, and symlinked state_dir never unlinks
    #    target marker.
    bad_sd = os.path.join(self.temp_dir, "bad_marker_state")
    os.makedirs(bad_sd, mode=0o700)
    marker = os.path.join(bad_sd, ".dispatch_root")
    for content, pattern in (
        ("relative/path\n", "expected an absolute path"),
        ("/tmp/a\x00b\n", "control characters"),
        ("/tmp/a\n/tmp/b\n", "control characters"),
    ):
      with open(marker, "w", encoding="utf-8") as f:
        f.write(content)
      with mock.patch.dict(os.environ, {"LIGHTFLOW_DISPATCH_DIR": ""}):
        with self.assertRaisesRegex(engine.EngineError, pattern):
          engine.subagent_dispatch.dispatch_dir_for_run(
              bad_sd, create_root=False
          )

    if os.name == "posix":
      # World-writable .dispatch_root marker rejected.
      with open(marker, "w", encoding="utf-8") as f:
        f.write(os.path.join(self.temp_dir, "ok_root") + "\n")
      os.chmod(marker, 0o666)
      try:
        with mock.patch.dict(os.environ, {"LIGHTFLOW_DISPATCH_DIR": ""}):
          with self.assertRaisesRegex(
              engine.EngineError, "group/world-writable"
          ):
            engine.subagent_dispatch.dispatch_dir_for_run(
                bad_sd, create_root=False
            )
      finally:
        os.chmod(marker, 0o600)

      # Untrusted (0o777) recorded root warns & skips during cleanup.
      unsafe_root = os.path.join(self.temp_dir, "unsafe_recorded_root")
      os.makedirs(unsafe_root, mode=0o700)
      os.chmod(unsafe_root, 0o777)
      try:
        warn_err = io.StringIO()
        with (
            mock.patch.dict(os.environ, {"LIGHTFLOW_DISPATCH_DIR": ""}),
            contextlib.redirect_stderr(warn_err),
        ):
          engine.subagent_dispatch.cleanup_dispatch_dir(
              bad_sd, recorded_root=unsafe_root
          )
        self.assertIn(
            "Skipping untrusted recorded dispatch root", warn_err.getvalue()
        )
      finally:
        os.chmod(unsafe_root, 0o700)

      target_dir = os.path.join(self.temp_dir, "sym_target")
      os.makedirs(target_dir, mode=0o700)
      target_marker = os.path.join(target_dir, ".dispatch_root")
      with open(target_marker, "w", encoding="utf-8") as f:
        f.write(os.path.join(self.temp_dir, "unused_root") + "\n")
      sym_sd = os.path.join(self.temp_dir, "sym_state")
      os.symlink(target_dir, sym_sd)
      with mock.patch.dict(os.environ, {"LIGHTFLOW_DISPATCH_DIR": ""}):
        engine.subagent_dispatch.cleanup_dispatch_dir(sym_sd)
      self.assertTrue(os.path.isfile(target_marker))

    # 3. Template runtime errors reuse canonical unparse_cel (preserving
    #    operator precedence, unary minus, ternary, and CEL booleans).
    tpl = (
        "A" * 100
        + "\nMissing: ${!payload.ok && payload.no_such_key}\n"
        + "B" * 100
    )
    with self.assertRaises(engine.MissingFieldError) as cm:
      engine.evaluate_cel(engine.template_to_cel(tpl), {}, strict=True)
    self.assertIn(
        "(in expression '!payload.ok && payload.no_such_key')",
        str(cm.exception),
    )
    self.assertNotIn("A" * 20, str(cm.exception))
    with self.assertRaises(engine.MissingFieldError) as prec_cm:
      engine.evaluate_cel(
          engine.template_to_cel("Res=${(payload.a + payload.b) * 2}"),
          {"a": 1},
          strict=True,
      )
    self.assertIn(
        "(in expression '(payload.a + payload.b) * 2')",
        str(prec_cm.exception),
    )
    with self.assertRaises(engine.MissingFieldError) as unary_cm:
      engine.evaluate_cel(
          engine.template_to_cel("Res=${-(!payload.ok ? 1 : payload.missing)}"),
          {"ok": True},
          strict=True,
      )
    self.assertNotIn("~", str(unary_cm.exception))
    self.assertNotIn(" if ", str(unary_cm.exception))
    self.assertIn("payload.missing", str(unary_cm.exception))
    with self.assertRaises(engine.MissingFieldError) as single_cm:
      engine.evaluate_cel(
          engine.template_to_cel("${payload.single_only}"), {}, strict=True
      )
    self.assertIn(
        "(in expression 'payload.single_only')", str(single_cm.exception)
    )
    with self.assertRaises(engine.EngineError) as cap_cm:
      engine.evaluate_cel(
          engine.template_to_cel("Lead ${'z' * 500000} tail"), {}, strict=True
      )
    self.assertNotIn("Lead", str(cap_cm.exception))
    self.assertIn("'z' * 500000", str(cap_cm.exception))


if __name__ == "__main__":
  unittest.main()
