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

"""Unit tests for Lightflow OSS CLI lifecycle, expressions, and contracts."""

from __future__ import annotations

# pylint: disable=g-import-not-at-top,g-bad-import-order,missing-function-docstring,protected-access,unused-argument

import contextlib
import io
import os
import re
import shutil
import sys
import tempfile
import time
import unittest
from typing import Any
from unittest import mock

_TESTS_DIR = os.path.dirname(os.path.abspath(__file__))
_OSS_ROOT = os.path.abspath(os.path.join(_TESTS_DIR, ".."))
if _OSS_ROOT not in sys.path:
  sys.path.insert(0, _OSS_ROOT)
if _TESTS_DIR not in sys.path:
  sys.path.insert(0, _TESTS_DIR)

try:
  from ..lightflow import engine
  from ..lightflow import lib
  from ..lightflow import runner as runner_mod
  from ..lightflow import schema
  from ..lightflow import visualizer
  from . import _cli_test_base
except (ImportError, ValueError):
  from lightflow import engine  # pyrefly: ignore[missing-import]
  from lightflow import lib  # pyrefly: ignore[missing-import]
  from lightflow import runner as runner_mod  # pyrefly: ignore[missing-import]
  from lightflow import schema  # pyrefly: ignore[missing-import]
  from lightflow import visualizer  # pyrefly: ignore[missing-import]
  import _cli_test_base  # pyrefly: ignore[missing-import]


_STAGE_2_SHOULD_FAIL = True


def act_step_1(
    payload: dict[str, Any], **static_kwargs: Any
) -> tuple[dict[str, Any], str]:
  del payload, static_kwargs
  return {"step_1_done": True, "summary": "Step 1 OK"}, "Step 1 done"


def act_step_2_repairable(
    payload: dict[str, Any], **static_kwargs: Any
) -> tuple[dict[str, Any], str]:
  del payload, static_kwargs
  if _STAGE_2_SHOULD_FAIL:
    raise RuntimeError("Step 2 broken")
  return {"step_2_done": True}, "Step 2 repaired"


def act_silent(payload: dict[str, Any], **static_kwargs: Any) -> dict[str, Any]:
  """Returns only a payload delta, with no agent-facing message."""
  del payload, static_kwargs
  return {"fetched": True}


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


def act_needs_summary(
    payload: dict[str, Any], dry_run: bool = False, **static_kwargs: Any
) -> tuple[dict[str, Any], str]:
  del dry_run, static_kwargs
  return {"summary_len": len(payload["summary"])}, "Measured summary"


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


class StrictExpressionsTest(_cli_test_base.SandboxTestCase):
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
    if os.name == "nt":
      expected_env_seed = "--payload=@payload.json (keys: environment)"
    else:
      expected_env_seed = '--payload=\'{"environment": "<value>"}\''
    self.assertIn(
        "💡 Seed these keys to trace the deferred branches (skip any that an"
        f" upstream stage sets at runtime): {expected_env_seed}  (needed by:"
        " prod_only)",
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


class PayloadCollisionTest(_cli_test_base.SandboxTestCase):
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


class ListAndManifestTrackingTest(_cli_test_base.SandboxTestCase):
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


class DryRunDiagnosticsTest(_cli_test_base.SandboxTestCase):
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
    if os.name == "nt":
      expected_seed_hint = "--payload=@payload.json (keys: seed)"
    else:
      expected_seed_hint = '--payload=\'{"seed": "<value>"}\''
    self.assertIn(expected_seed_hint, out)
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
    if os.name == "nt":
      expected_seed = (
          "lightflow resume --log_id=unseeded --payload=@payload.json"
      )
    else:
      expected_seed = (
          'lightflow resume --log_id=unseeded --payload=\'{"release_label":'
          ' "<value>"}\''
      )
    self.assertIn(expected_seed, out)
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


class FailurePathsTest(_cli_test_base.SandboxTestCase):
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


class DayTwoOperationsTest(_cli_test_base.SandboxTestCase):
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
    expected_payload = (
        " --payload=@payload.json"
        if os.name == "nt"
        else ' --payload=\'{"ticket": "<string>"}\''
    )
    self.assertIn(cmd + expected_payload, str(ctx.exception))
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


class RunStateContractTest(_cli_test_base.SandboxTestCase):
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
    expected_payload = (
        "--payload=@payload.json"
        if os.name == "nt"
        else '--payload=\'{"ticket": "<string>"}\''
    )
    self.assertIn(expected_payload, rej_buf.getvalue())
    with self.assertRaises(lib.LightflowRunFailedError) as status_cm:
      with contextlib.redirect_stdout(io.StringIO()):
        cli.status(log_id="rb_run")
    self.assertIn(expected_payload, str(status_cm.exception))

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

  def test_start_on_paused_run_prints_gate_instructions_without_dispatch_note(
      self,
  ) -> None:
    manifest = self._write(
        "work/paused_repeat.yaml",
        """
name: paused_repeat_oss
stages:
  - name: gate
    operator_action:
      instructions_template: "Confirm deployment ticket"
""",
    )
    cli = lib.LightflowRunnerCLI()
    disp_root = os.path.join(self.temp_dir, "unused_disp")
    with mock.patch.dict(os.environ, {"LIGHTFLOW_DISPATCH_DIR": disp_root}):
      with (
          contextlib.redirect_stdout(io.StringIO()),
          self.assertRaises(engine.OperatorActionSuspended),
      ):
        cli.start(lightflow=manifest, log_id="paused_twice")
      buf = io.StringIO()
      with (
          contextlib.redirect_stdout(buf),
          self.assertRaises(lib.LightflowAlreadyPausedError),
      ):
        cli.start(lightflow=manifest, log_id="paused_twice")
    out = buf.getvalue()
    self.assertIn("Confirm deployment ticket", out)
    self.assertIn("Resume with:", out)
    self.assertNotIn("LIGHTFLOW_DISPATCH_DIR", out)

  def test_dry_run_does_not_print_preview_on_compile_error(self) -> None:
    bad_manifest = self._write(
        "work/bad_compile.yaml",
        """
name: bad_compile_oss
stages:
  - name: s1
    python_action:
      action_id: missing_action
""",
    )
    buf = io.StringIO()
    with (
        contextlib.redirect_stdout(buf),
        self.assertRaisesRegex(engine.EngineError, "unregistered action ID"),
    ):
      lib.LightflowRunnerCLI().dry_run(lightflow=bad_manifest)
    self.assertEqual(buf.getvalue(), "")

    good_manifest = self._write(
        "work/good_compile.yaml",
        """
name: good_compile_oss
stages:
  - name: gate
    operator_action:
      instructions_template: "Confirm"
""",
    )
    ok_buf = io.StringIO()
    with contextlib.redirect_stdout(ok_buf):
      lib.LightflowRunnerCLI().dry_run(lightflow=good_manifest)
    self.assertTrue(
        ok_buf.getvalue().startswith("=== DRY RUN: good_compile_oss")
    )

  def test_windows_resume_hints_and_state_dir_quoting(self) -> None:
    manifest = self._write(
        "work/win_missing_key.yaml",
        f"""
name: win_missing_key_oss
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
    with mock.patch.object(os, "name", "nt"):
      runner = engine.LightflowEngine(
          schema.load_lightflow(manifest),
          lightflow_path="C:\\My Dir\\wf.yaml",
          log_id="win run",
      )
      runner.cli_state_dir = "C:\\My State\\dir"
      cont = lib.state_lib.continue_command(
          runner, "win run", include_lightflow=True
      )
      self.assertEqual(
          cont,
          'lightflow resume "--lightflow=C:\\My Dir\\wf.yaml"'
          ' "--log_id=win run" "--state_dir=C:\\My State\\dir"',
      )
      self.assertEqual(
          lib.state_lib.resume_cmd_with_state_dir(
              "lightflow resume --log_id=r1", "C:\\My State\\dir"
          ),
          'lightflow resume --log_id=r1 "--state_dir=C:\\My State\\dir"',
      )
      _, not_found = lib.state_lib.build_not_found_error(
          lib.PassportManager("r1"), "r1", "C:\\My State\\dir", context="resume"
      )
      self.assertIn('"--state_dir=C:\\My State\\dir"', str(not_found))
      self.assertNotIn("'C:\\My State\\dir'", str(not_found))

      buf = io.StringIO()
      with (
          contextlib.redirect_stdout(buf),
          mock.patch.object(engine, "send_notification"),
          self.assertRaises(lib.LightflowRunFailedError),
      ):
        lib.LightflowRunnerCLI().start(lightflow=manifest, log_id="win_seed")
      self.assertIn(
          "lightflow resume --log_id=win_seed --payload=@payload.json",
          buf.getvalue(),
      )
      self.assertNotIn("--payload='{", buf.getvalue())


if __name__ == "__main__":
  unittest.main()
