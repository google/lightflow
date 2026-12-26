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

"""Tests for OSS parallel DAG execution, local imports, gates, and polling."""

from __future__ import annotations

# pylint: disable=g-import-not-at-top,g-bad-import-order,missing-function-docstring,protected-access,unused-argument

import contextlib
import importlib
import importlib.machinery
import io
import os
import sys
import threading
import time
import types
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


class ParallelExecutionTest(_cli_test_base.ParallelCliTestBase):
  """Tests for OSS parallel DAG execution, local imports, gates, and polling."""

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


if __name__ == "__main__":
  unittest.main()
