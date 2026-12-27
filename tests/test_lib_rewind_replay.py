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

"""Tests for OSS lightflow rewind and lightflow replay CLI commands."""

from __future__ import annotations

# pylint: disable=g-import-not-at-top,g-bad-import-order,missing-function-docstring,protected-access,unused-argument

import contextlib
import io
import json
import os
import shutil
import sys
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
  from . import _cli_test_base
except (ImportError, ValueError):
  from lightflow import engine  # pyrefly: ignore[missing-import]
  from lightflow import lib  # pyrefly: ignore[missing-import]
  from lightflow import runner as runner_mod  # pyrefly: ignore[missing-import]
  from lightflow import schema  # pyrefly: ignore[missing-import]
  import _cli_test_base  # pyrefly: ignore[missing-import]


class RewindAndReplayCliTest(_cli_test_base.ParallelCliTestBase):
  """Tests for OSS lightflow rewind and lightflow replay CLI commands."""

  def test_rewind_sequential_parallel_dispatched_loops_and_cli_json(
      self,
  ) -> None:
    cli = lib.LightflowRunnerCLI()
    sd_root = os.path.join(self.temp_dir, "rewind_oss_state")
    wf_dir = os.path.join(self.temp_dir, "rewind_oss_wf")
    os.makedirs(wf_dir, exist_ok=True)
    counter_path = os.path.join(wf_dir, "counts.json")
    mode_path = os.path.join(wf_dir, "mode.txt")
    with open(counter_path, "w", encoding="utf-8") as cf:
      json.dump({"s1": 0, "s2": 0, "s3": 0, "s4": 0, "prep": 0, "step": 0}, cf)
    with open(mode_path, "w", encoding="utf-8") as mf:
      mf.write("old")

    with open(os.path.join(wf_dir, "actions.py"), "w", encoding="utf-8") as af:
      af.write(f"""import json
COUNTS = {counter_path!r}
MODE = {mode_path!r}

def _bump(name):
  with open(COUNTS, encoding="utf-8") as f:
    d = json.load(f)
  d[name] += 1
  with open(COUNTS, "w", encoding="utf-8") as f:
    json.dump(d, f)
  return d[name]

def fn_s1(payload):
  del payload
  _bump("s1")
  return {{"shared": "from_s1", "only_s1": 1}}, "s1"

def fn_s2(payload):
  del payload
  _bump("s2")
  return {{"shared": "from_s2", "api_secret": "SEC_V2"}}, "s2"

def fn_s3(payload):
  del payload
  _bump("s3")
  with open(MODE, encoding="utf-8") as f:
    v = f.read().strip()
  return {{
      "shared": f"from_s3_{{v}}",
      "only_s3": v,
      "api_secret": "SEC_V3",
  }}, "s3"

def fn_s4(payload):
  _bump("s4")
  return {{
      "seen_shared": payload.get("shared"),
      "seen_s3": payload["outputs"]["s3"]["only_s3"],
  }}, "s4"

def fn_prep(payload):
  del payload
  _bump("prep")
  return {{"ready": True}}, "prep"

def fn_step(payload, loop=None):
  del payload
  _bump("step")
  idx = loop["index"] if loop else 1
  with open(MODE, encoding="utf-8") as f:
    target = int(f.read().strip())
  return {{"done": idx >= target, "idx": idx}}, f"iter {{idx}}"
""")

    seq_manifest = self._write(
        "rewind_oss_wf/seq.yaml",
        """
name: oss_rewind_seq
secret_keys: [api_secret]
actions:
  a1: actions.fn_s1
  a2: actions.fn_s2
  a3: actions.fn_s3
  a4: actions.fn_s4
stages:
  - name: s1
    python_action:
      action_id: a1
  - name: s2
    run_after: [s1]
    python_action:
      action_id: a2
  - name: s3
    run_after: [s2]
    python_action:
      action_id: a3
  - name: s4
    run_after: [s3]
    python_action:
      action_id: a4
""",
    )
    with contextlib.redirect_stdout(io.StringIO()):
      cli.start(
          lightflow=seq_manifest,
          log_id="rw_seq",
          payload='{"seed_key": "keep_me"}',
          state_dir=sd_root,
      )

    # Exercise hyphenated `--from-stage` + `--json` through OSS runner CLI.
    out_rw = io.StringIO()
    err_rw = io.StringIO()
    with (
        contextlib.redirect_stdout(out_rw),
        contextlib.redirect_stderr(err_rw),
    ):
      runner_mod.run_cli([
          "rewind",
          "--log_id=rw_seq",
          "--from-stage=s3",
          "--comment=tweak s3 SEC_V3",
          "--operator=alice",
          f"--state_dir={sd_root}",
          "--json",
      ])
    rw_doc = json.loads(out_rw.getvalue())
    self.assertEqual(rw_doc["command"], "rewind")
    self.assertEqual(rw_doc["exit_code"], 0)
    self.assertEqual(rw_doc["state"], "REWOUND")
    self.assertEqual(rw_doc["run_state"], "INCOMPLETE")
    self.assertEqual(rw_doc["from_stage"], "s3")
    self.assertEqual(rw_doc["rewound_stages"], ["s3", "s4"])
    self.assertEqual(rw_doc["preserved_stages"], ["s1", "s2"])
    self.assertIn("shared", rw_doc["restored_top_level_keys"])
    self.assertEqual(
        rw_doc["removed_top_level_keys"],
        ["only_s3", "seen_s3", "seen_shared"],
    )
    self.assertNotIn("SEC_V3", out_rw.getvalue())
    self.assertNotIn("SEC_V3", err_rw.getvalue())

    pm_seq = lib.PassportManager("rw_seq", state_root=sd_root)
    pp_seq = pm_seq.load_passport()
    assert pp_seq is not None
    p_dict = engine.payload_to_dict(pp_seq.payload)
    self.assertEqual(p_dict["shared"], "from_s2")
    self.assertEqual(p_dict["api_secret"], "SEC_V2")
    self.assertEqual(p_dict["seed_key"], "keep_me")
    self.assertNotIn("only_s3", p_dict)

    # Idempotent second rewind.
    out_idem = io.StringIO()
    with (
        contextlib.redirect_stdout(out_idem),
        contextlib.redirect_stderr(io.StringIO()),
    ):
      runner_mod.run_cli([
          "rewind",
          "--log_id=rw_seq",
          "--from_stage=s3",
          f"--state_dir={sd_root}",
          "--json",
      ])
    idem_doc = json.loads(out_idem.getvalue())
    self.assertTrue(idem_doc["already_rewound"])
    self.assertEqual(idem_doc["rewound_stages"], [])

    with open(mode_path, "w", encoding="utf-8") as mf:
      mf.write("fixed")
    with contextlib.redirect_stdout(io.StringIO()):
      cli.resume(log_id="rw_seq", state_dir=sd_root)
    with open(counter_path, encoding="utf-8") as cf:
      counts = json.load(cf)
    self.assertEqual(counts["s1"], 1)
    self.assertEqual(counts["s2"], 1)
    self.assertEqual(counts["s3"], 2)
    self.assertEqual(counts["s4"], 2)

    # Parallel dispatched subagent + protected_paths + max_repairs reset.
    guard_file = os.path.join(self.temp_dir, "oss_guard.txt")
    with open(guard_file, "w", encoding="utf-8") as gf:
      gf.write("v1\n")
    par_manifest = self._write(
        "rewind_oss_par/lightflow.yaml",
        f"""
name: oss_rewind_par
strict_expressions: true
max_concurrency: 2
stages:
  - name: sub_a
    protected_paths: [{json.dumps(guard_file)}]
    post_condition: "payload.outputs.sub_a.ok == true"
    subagent_action:
      prompt_template: "A"
      max_repairs: 1
  - name: sub_b
    subagent_action:
      prompt_template: "B"
""",
    )
    with (
        contextlib.redirect_stdout(io.StringIO()),
        self.assertRaises(lib.LightflowSubagentDispatchedError) as d1,
    ):
      cli.start(lightflow=par_manifest, log_id="rw_par", state_dir=sd_root)
    assert d1.exception.bundle is not None
    did1 = d1.exception.bundle.dispatch_id
    pm_par = lib.PassportManager("rw_par", state_root=sd_root)
    d_dir_par = engine.subagent_dispatch.dispatch_dir_for_run(
        pm_par.resolved_path
    )
    engine.subagent_dispatch.write_stage_receipt(
        d_dir_par, did1, "sub_a", status="COMPLETED", output={"ok": False}
    )
    with (
        contextlib.redirect_stdout(io.StringIO()),
        self.assertRaises(lib.LightflowSubagentDispatchedError) as d2,
    ):
      cli.resume(log_id="rw_par", state_dir=sd_root)
    assert d2.exception.bundle is not None
    did2 = d2.exception.bundle.dispatch_id
    with open(guard_file, "w", encoding="utf-8") as gf:
      gf.write("v2_updated\n")
    with contextlib.redirect_stdout(io.StringIO()):
      cli.rewind(log_id="rw_par", from_stage="sub_a", state_dir=sd_root)
    pp_after_rw = pm_par.load_passport()
    assert pp_after_rw is not None
    self.assertNotIn("sub_a", pp_after_rw.protected_path_snapshots)
    self.assertEqual(
        engine.payload_lib.subagent_repair_attempts_used(pp_after_rw, "sub_a"),
        0,
    )
    engine.subagent_dispatch.write_stage_receipt(
        d_dir_par, did2, "sub_a", status="COMPLETED", output={"ok": True}
    )
    with (
        contextlib.redirect_stdout(io.StringIO()),
        self.assertRaises(lib.LightflowSubagentDispatchedError) as d3,
    ):
      cli.resume(log_id="rw_par", state_dir=sd_root)
    assert d3.exception.bundle is not None
    did3 = d3.exception.bundle.dispatch_id
    self.assertNotEqual(did3, did2)
    engine.subagent_dispatch.write_stage_receipt(
        d_dir_par, did3, "sub_a", status="COMPLETED", output={"ok": True}
    )
    engine.subagent_dispatch.write_stage_receipt(
        d_dir_par, did3, "sub_b", status="COMPLETED", output={"done": True}
    )
    with contextlib.redirect_stdout(io.StringIO()):
      cli.resume(log_id="rw_par", state_dir=sd_root)

    # repeat_until: converged pass-1 rewind re-arms skipped pass-2; outer loop
    # rewind + max_iterations bump works atomically.
    with open(mode_path, "w", encoding="utf-8") as mf:
      mf.write("1")

    def _write_oss_lp(max_iters: int) -> str:
      return self._write(
          "rewind_oss_wf/loop.yaml",
          f"""
name: oss_rewind_lp
strict_expressions: true
actions:
  prep: actions.fn_prep
  step: actions.fn_step
stages:
  - name: prep
    python_action:
      action_id: prep
  - name: lp
    run_after: [prep]
    repeat_until:
      max_iterations: {max_iters}
      until: "payload.outputs.step.done == true"
      stages:
        - name: step
          python_action:
            action_id: step
""",
      )

    lp_manifest = _write_oss_lp(2)
    with contextlib.redirect_stdout(io.StringIO()):
      cli.start(lightflow=lp_manifest, log_id="rw_lp", state_dir=sd_root)
    with self.assertRaisesRegex(ValueError, "inner stage of repeat_until"):
      cli.rewind(log_id="rw_lp", from_stage="step", state_dir=sd_root)
    with contextlib.redirect_stdout(io.StringIO()):
      cli.rewind(log_id="rw_lp", from_stage="lp__1__step", state_dir=sd_root)
    with open(mode_path, "w", encoding="utf-8") as mf:
      mf.write("2")
    with contextlib.redirect_stdout(io.StringIO()):
      cli.resume(log_id="rw_lp", state_dir=sd_root)
    _write_oss_lp(3)
    with open(mode_path, "w", encoding="utf-8") as mf:
      mf.write("3")
    with contextlib.redirect_stdout(io.StringIO()):
      cli.rewind(log_id="rw_lp", from_stage="lp", state_dir=sd_root)
    with contextlib.redirect_stdout(io.StringIO()):
      cli.resume(log_id="rw_lp", state_dir=sd_root)
    pm_lp = lib.PassportManager("rw_lp", state_root=sd_root)
    pp_lp = pm_lp.load_passport()
    assert pp_lp is not None
    self.assertEqual(
        engine.payload_to_dict(pp_lp.payload)["outputs"]["lp"][
            "iterations_run"
        ],
        3,
    )

    # Not-found returns exit 3 + NOT_FOUND JSON envelope.
    out_nf = io.StringIO()
    with (
        contextlib.redirect_stdout(out_nf),
        contextlib.redirect_stderr(io.StringIO()),
        self.assertRaises(SystemExit) as nf_cm,
    ):
      runner_mod.run_cli([
          "rewind",
          "--log_id=missing_rw",
          "--from_stage=s1",
          f"--state_dir={sd_root}",
          "--json",
      ])
    self.assertEqual(nf_cm.exception.code, 3)
    self.assertEqual(json.loads(out_nf.getvalue())["state"], "NOT_FOUND")

    # Bare boolean/container CLI flags rejected; space-separated `--from-stage`
    # and bare `--from-stage` honored through OSS runner CLI.
    bad_rewind_cases: tuple[dict[str, Any], ...] = (
        {"log_id": True, "from_stage": "s1"},
        {"log_id": "rw_seq", "from_stage": True},
        {"log_id": "rw_seq", "from_stage": ["s1"]},
        {"log_id": "rw_seq", "from_stage": "s1", "comment": True},
        {"log_id": "rw_seq", "from_stage": "s1", "operator": True},
    )
    for bad_kw in bad_rewind_cases:
      with self.assertRaisesRegex(ValueError, "expected a string"):
        cli.rewind(state_dir=sd_root, **bad_kw)

    out_sp = io.StringIO()
    with (
        contextlib.redirect_stdout(out_sp),
        contextlib.redirect_stderr(io.StringIO()),
    ):
      runner_mod.run_cli([
          "rewind",
          "--log_id=rw_seq",
          "--from-stage",
          "s3",
          f"--state_dir={sd_root}",
          "--json",
      ])
    self.assertEqual(json.loads(out_sp.getvalue())["from_stage"], "s3")
    with (
        contextlib.redirect_stdout(io.StringIO()),
        contextlib.redirect_stderr(io.StringIO()),
        self.assertRaises(SystemExit) as bare_cm,
    ):
      runner_mod.run_cli([
          "rewind",
          "--log_id=rw_seq",
          "--from-stage",
          f"--state_dir={sd_root}",
          "--json",
      ])
    self.assertEqual(bare_cm.exception.code, 1)

    # Chronological out-of-order restoration & SKIPPED stage non-resurrection.
    with open(
        os.path.join(wf_dir, "actions_chrono.py"), "w", encoding="utf-8"
    ) as cf:
      cf.write(
          "def fn_a(p): return {'x': 1}, 'a'\n"
          "def fn_b1(p): return {'x': 1}, 'b1'\n"
          "def fn_b2(p): return {'x': 2}, 'b2'\n"
      )
    chrono_manifest = self._write(
        "rewind_oss_wf/chrono.yaml",
        """
name: oss_rw_chrono
actions:
  a: actions_chrono.fn_a
  b1: actions_chrono.fn_b1
  b2: actions_chrono.fn_b2
stages:
  - name: a
    python_action:
      action_id: a
  - name: b1
    python_action:
      action_id: b1
  - name: b2
    run_after: [b1]
    python_action:
      action_id: b2
""",
    )
    with contextlib.redirect_stdout(io.StringIO()):
      cli.start(lightflow=chrono_manifest, log_id="rw_ch", state_dir=sd_root)
      cli.rewind(log_id="rw_ch", from_stage="a", state_dir=sd_root)
      cli.resume(log_id="rw_ch", state_dir=sd_root)
      cli.rewind(log_id="rw_ch", from_stage="a", state_dir=sd_root)
    pm_ch = lib.PassportManager("rw_ch", state_root=sd_root)
    pp_ch = pm_ch.load_passport()
    assert pp_ch is not None
    self.assertEqual(engine.payload_to_dict(pp_ch.payload)["x"], 2)

    # SKIPPED stage with stale residual outputs is NEVER resurrected
    # (a=777 stripped, surviving b1=1 restored, SKIPPED b2=999 ignored).
    engine.add_stamp(pp_ch, "b2", schema.StampStatus.SKIPPED, "skipped later")
    engine.add_stamp(pp_ch, "a", schema.StampStatus.COMPLETED, "a done")
    p_sk = engine.payload_to_dict(pp_ch.payload)
    p_sk["x"] = 777
    p_sk["outputs"]["a"] = {"x": 777}
    p_sk["outputs"]["b2"] = {"x": 999}
    engine.set_payload(pp_ch.payload, p_sk)
    pm_ch.save_passport(pp_ch)
    with contextlib.redirect_stdout(io.StringIO()):
      cli.rewind(log_id="rw_ch", from_stage="a", state_dir=sd_root)
    pp_ch_after = pm_ch.load_passport()
    assert pp_ch_after is not None
    p_sk_after = engine.payload_to_dict(pp_ch_after.payload)
    self.assertEqual(p_sk_after["x"], 1)
    self.assertNotIn("a", p_sk_after["outputs"])

    # Sequential gate approval_note cleaned up on rewind; interrupted
    # --redispatch still rewinds & resets max_repairs; operator secret redacted.
    sg_manifest = self._write(
        "rewind_oss_sg/lightflow.yaml",
        """
name: oss_rw_sg
secret_keys: [tok]
stages:
  - name: g
    operator_action:
      instructions_template: "Ok?"
  - name: sub
    run_after: [g]
    subagent_action:
      prompt_template: "Sub"
      max_repairs: 1
""",
    )
    with (
        contextlib.redirect_stdout(io.StringIO()),
        self.assertRaises(engine.OperatorActionSuspended),
    ):
      cli.start(
          lightflow=sg_manifest,
          log_id="rw_sg",
          payload='{"tok": "TOP_SEC"}',
          state_dir=sd_root,
      )
    with (
        contextlib.redirect_stdout(io.StringIO()),
        self.assertRaises(lib.LightflowSubagentDispatchedError),
    ):
      cli.resume(
          log_id="rw_sg",
          stage="g",
          resolution="APPROVE",
          comment="looks great",
          state_dir=sd_root,
      )
    pm_sg = lib.PassportManager("rw_sg", state_root=sd_root)
    pp_sg = pm_sg.load_passport()
    assert pp_sg is not None
    self.assertEqual(
        engine.payload_to_dict(pp_sg.payload)["approval_note"], "looks great"
    )
    with contextlib.redirect_stdout(io.StringIO()):
      cli.rewind(
          log_id="rw_sg",
          from_stage="sub",
          operator="op_TOP_SEC",
          state_dir=sd_root,
      )
    pp_sg2 = pm_sg.load_passport()
    assert pp_sg2 is not None
    self.assertNotIn(
        "TOP_SEC",
        [st for st in pp_sg2.stamps if st.stage_name == "sub"][-1].message,
    )
    engine.add_stamp(
        pp_sg2,
        "sub",
        schema.StampStatus.PENDING,
        "Repair 1/1 queued",
        reason=schema.Stamp.SUBAGENT_REPAIR,
    )
    engine.add_stamp(
        pp_sg2,
        "sub",
        schema.StampStatus.PENDING,
        "Re-dispatched by tester via --redispatch (previous status: Failed).",
        reason=schema.Stamp.REARMED,
    )
    pm_sg.save_passport(pp_sg2)
    with contextlib.redirect_stdout(io.StringIO()):
      cli.rewind(log_id="rw_sg", from_stage="sub", state_dir=sd_root)
    assert cli._last_json_result is not None
    self.assertFalse(cli._last_json_result["already_rewound"])
    pp_sg3 = pm_sg.load_passport()
    assert pp_sg3 is not None
    self.assertEqual(
        engine.payload_lib.subagent_repair_attempts_used(pp_sg3, "sub"), 0
    )
    with contextlib.redirect_stdout(io.StringIO()):
      cli.rewind(log_id="rw_sg", from_stage="g", state_dir=sd_root)
    pp_sg4 = pm_sg.load_passport()
    assert pp_sg4 is not None
    self.assertNotIn("approval_note", engine.payload_to_dict(pp_sg4.payload))

    # Multi-gate sequential comment alias reconciliation + cascaded PENDING
    # gate cleanup + moved `--lightflow` path update.
    tri_manifest = self._write(
        "rewind_oss_3g/lightflow.yaml",
        """
name: oss_rw_3g
stages:
  - name: g1
    operator_action:
      instructions_template: "1"
  - name: g2
    run_after: [g1]
    operator_action:
      instructions_template: "2"
  - name: g3
    run_after: [g2]
    trigger_rule: ALL_DONE
    operator_action:
      instructions_template: "3"
""",
    )
    with (
        contextlib.redirect_stdout(io.StringIO()),
        self.assertRaises(engine.OperatorActionSuspended),
    ):
      cli.start(lightflow=tri_manifest, log_id="rw_3g", state_dir=sd_root)
    with (
        contextlib.redirect_stdout(io.StringIO()),
        self.assertRaises(engine.OperatorActionSuspended),
    ):
      cli.resume(
          log_id="rw_3g",
          stage="g1",
          resolution="APPROVE",
          comment="n1",
          state_dir=sd_root,
      )
    with (
        contextlib.redirect_stdout(io.StringIO()),
        self.assertRaises(lib.LightflowRunFailedError),
    ):
      cli.resume(
          log_id="rw_3g",
          stage="g2",
          resolution="REJECT",
          comment="bad",
          state_dir=sd_root,
      )
    with (
        contextlib.redirect_stdout(io.StringIO()),
        self.assertRaises(lib.LightflowRunFailedError),
    ):
      cli.resume(
          log_id="rw_3g",
          stage="g3",
          resolution="APPROVE",
          comment="ovr",
          state_dir=sd_root,
      )
    pm_3g = lib.PassportManager("rw_3g", state_root=sd_root)
    with contextlib.redirect_stdout(io.StringIO()):
      cli.rewind(log_id="rw_3g", from_stage="g3", state_dir=sd_root)
    pp_3g_a = pm_3g.load_passport()
    assert pp_3g_a is not None
    p_3g_a = engine.payload_to_dict(pp_3g_a.payload)
    self.assertNotIn("approval_note", p_3g_a)
    self.assertEqual(p_3g_a["rejection_comment"], "bad")
    with contextlib.redirect_stdout(io.StringIO()):
      cli.rewind(log_id="rw_3g", from_stage="g2", state_dir=sd_root)
    pp_3g_b = pm_3g.load_passport()
    assert pp_3g_b is not None
    p_3g_b = engine.payload_to_dict(pp_3g_b.payload)
    self.assertNotIn("rejection_comment", p_3g_b)
    self.assertEqual(p_3g_b["approval_note"], "n1")
    engine.add_stamp(
        pp_3g_b,
        "g1",
        schema.StampStatus.PENDING,
        "cascaded rearm",
        reason=schema.Stamp.REARMED,
    )
    pm_3g.save_passport(pp_3g_b)
    with contextlib.redirect_stdout(io.StringIO()):
      cli.rewind(log_id="rw_3g", from_stage="g1", state_dir=sd_root)
    pp_3g_c = pm_3g.load_passport()
    assert pp_3g_c is not None
    self.assertNotIn("approval_note", engine.payload_to_dict(pp_3g_c.payload))
    moved_tri = os.path.join(self.temp_dir, "oss_rw_3g_moved.yaml")
    shutil.copyfile(tri_manifest, moved_tri)
    mv_buf = io.StringIO()
    with contextlib.redirect_stdout(mv_buf):
      cli.rewind(
          lightflow=moved_tri,
          log_id="rw_3g",
          from_stage="g1",
          state_dir=sd_root,
      )
    self.assertIn("(manifest path updated)", mv_buf.getvalue())
    pp_3g_mv = pm_3g.load_passport()
    assert pp_3g_mv is not None
    self.assertEqual(pp_3g_mv.lightflow_path, os.path.abspath(moved_tri))

    # Round 3 regressions: pre-gate matching alias, cascaded PENDING no-comment
    # gate restoring earlier alias, and POLL_YIELD non-resurrection.
    r3_flag = os.path.join(self.temp_dir, "r3_flags.json")
    with open(r3_flag, "w", encoding="utf-8") as ff:
      json.dump({"fail": True, "ready": True}, ff)
    r3_dir = os.path.join(self.temp_dir, "rewind_oss_r3")
    os.makedirs(r3_dir, exist_ok=True)
    with open(
        os.path.join(r3_dir, "actions_r3.py"), "w", encoding="utf-8"
    ) as af:
      af.write(
          "import json\n"
          f"FLAG = {r3_flag!r}\n"
          "def emit(p): return {'approval_note': 'ok'}, 'emit'\n"
          "def work(p):\n"
          "  with open(FLAG, encoding='utf-8') as f:\n"
          "    st = json.load(f)\n"
          "  if st['fail']:\n"
          "    raise RuntimeError('boom')\n"
          "  return {'x': 3}, 'work'\n"
          "def poll_fn(p):\n"
          "  with open(FLAG, encoding='utf-8') as f:\n"
          "    st = json.load(f)\n"
          "  if st['ready']:\n"
          "    return {'x': 2, 'ready': True}, 'done'\n"
          "  return {'ready': False}, 'waiting'\n"
          "def s2(p): return {'x': 99}, 's2'\n"
      )
    pa_manifest = self._write(
        "rewind_oss_r3/pre_alias.yaml",
        """
name: oss_rw_pa
actions:
  emit: actions_r3.emit
stages:
  - name: prep
    python_action:
      action_id: emit
  - name: g1
    run_after: [prep]
    operator_action:
      instructions_template: "1"
  - name: g2
    run_after: [g1]
    trigger_rule: ALL_DONE
    operator_action:
      instructions_template: "2"
""",
    )
    with (
        contextlib.redirect_stdout(io.StringIO()),
        self.assertRaises(engine.OperatorActionSuspended),
    ):
      cli.start(lightflow=pa_manifest, log_id="rw_pa", state_dir=sd_root)
    with (
        contextlib.redirect_stdout(io.StringIO()),
        self.assertRaises(lib.LightflowRunFailedError),
    ):
      cli.resume(
          log_id="rw_pa",
          stage="g1",
          resolution="REJECT",
          comment="bad",
          state_dir=sd_root,
      )
    with (
        contextlib.redirect_stdout(io.StringIO()),
        self.assertRaises(lib.LightflowRunFailedError),
    ):
      cli.resume(
          log_id="rw_pa",
          stage="g2",
          resolution="APPROVE",
          comment="ok",
          state_dir=sd_root,
      )
    with contextlib.redirect_stdout(io.StringIO()):
      cli.rewind(log_id="rw_pa", from_stage="g2", state_dir=sd_root)
    pm_pa = lib.PassportManager("rw_pa", state_root=sd_root)
    pp_pa = pm_pa.load_passport()
    assert pp_pa is not None
    p_pa = engine.payload_to_dict(pp_pa.payload)
    self.assertNotIn("approval_note", p_pa)
    self.assertEqual(p_pa["rejection_comment"], "bad")

    wp_manifest = self._write(
        "rewind_oss_r3/wiped.yaml",
        """
name: oss_rw_wp
actions:
  w: actions_r3.work
stages:
  - name: g1
    operator_action:
      instructions_template: "1"
  - name: work
    run_after: [g1]
    python_action:
      action_id: w
  - name: g2
    run_after: [work]
    trigger_rule: ALL_DONE
    operator_action:
      instructions_template: "2"
""",
    )
    with (
        contextlib.redirect_stdout(io.StringIO()),
        self.assertRaises(engine.OperatorActionSuspended),
    ):
      cli.start(lightflow=wp_manifest, log_id="rw_wp", state_dir=sd_root)
    with (
        contextlib.redirect_stdout(io.StringIO()),
        self.assertRaises(lib.LightflowRunFailedError),
    ):
      cli.resume(
          log_id="rw_wp",
          stage="g1",
          resolution="APPROVE",
          comment="n1",
          state_dir=sd_root,
      )
    with (
        contextlib.redirect_stdout(io.StringIO()),
        self.assertRaises(lib.LightflowRunFailedError),
    ):
      cli.resume(
          log_id="rw_wp", stage="g2", resolution="APPROVE", state_dir=sd_root
      )
    with (
        contextlib.redirect_stdout(io.StringIO()),
        self.assertRaises(lib.LightflowRunFailedError),
    ):
      cli.resume(log_id="rw_wp", state_dir=sd_root)
    with contextlib.redirect_stdout(io.StringIO()):
      cli.rewind(log_id="rw_wp", from_stage="work", state_dir=sd_root)
    pm_wp = lib.PassportManager("rw_wp", state_root=sd_root)
    pp_wp = pm_wp.load_passport()
    assert pp_wp is not None
    self.assertEqual(
        engine.payload_to_dict(pp_wp.payload)["approval_note"], "n1"
    )

    py_manifest = self._write(
        "rewind_oss_r3/poll_yield.yaml",
        """
name: oss_rw_py
actions:
  w: actions_r3.work
  pt: actions_r3.poll_fn
  s2: actions_r3.s2
stages:
  - name: work
    python_action:
      action_id: w
  - name: poll_s
    run_after: [work]
    trigger_rule: ALL_DONE
    polling_policy:
      condition: "payload.outputs.poll_s.ready == true"
      interval_seconds: 1
      timeout_seconds: 10
      max_attempts: 1
      poll_tick_action:
        action_id: pt
  - name: s2
    python_action:
      action_id: s2
""",
    )
    with (
        contextlib.redirect_stdout(io.StringIO()),
        self.assertRaises(lib.LightflowRunFailedError),
    ):
      cli.start(lightflow=py_manifest, log_id="rw_py", state_dir=sd_root)
    with open(r3_flag, "w", encoding="utf-8") as ff:
      json.dump({"fail": False, "ready": False}, ff)
    with (
        contextlib.redirect_stdout(io.StringIO()),
        self.assertRaises(lib.LightflowWaitingError),
    ):
      cli.resume(log_id="rw_py", max_poll_wait_seconds=0, state_dir=sd_root)
    with (
        contextlib.redirect_stdout(io.StringIO()),
        self.assertRaises(lib.LightflowWaitingError),
    ):
      cli.rewind(log_id="rw_py", from_stage="s2", state_dir=sd_root)
      cli.resume(log_id="rw_py", max_poll_wait_seconds=0, state_dir=sd_root)
    with contextlib.redirect_stdout(io.StringIO()):
      cli.rewind(log_id="rw_py", from_stage="s2", state_dir=sd_root)
    pm_py = lib.PassportManager("rw_py", state_root=sd_root)
    pp_py = pm_py.load_passport()
    assert pp_py is not None
    self.assertEqual(engine.payload_to_dict(pp_py.payload)["x"], 3)

    # Round 4 coverage: outputs-only lossless rewind on completed parallel
    # stages + non-gate alias overwrite / barrier / input_dict checks.
    oo_manifest = self._write(
        "rewind_oss_r3/oo.yaml",
        """
name: oss_rw_oo
strict_expressions: true
max_concurrency: 2
actions:
  a: actions_r3.emit
  b: actions_r3.s2
stages:
  - name: a
    python_action:
      action_id: a
  - name: b
    run_after: [a]
    python_action:
      action_id: b
""",
    )
    with contextlib.redirect_stdout(io.StringIO()):
      cli.start(
          lightflow=oo_manifest,
          log_id="rw_oo",
          payload='{"x": "initial"}',
          state_dir=sd_root,
      )
    oo_buf = io.StringIO()
    with contextlib.redirect_stdout(oo_buf):
      cli.rewind(log_id="rw_oo", from_stage="b", state_dir=sd_root)
    assert cli._last_json_result is not None
    self.assertEqual(cli._last_json_result["cleared_outputs"], ["b"])
    self.assertEqual(cli._last_json_result["removed_top_level_keys"], [])
    self.assertNotIn("Sequential mode", oo_buf.getvalue())
    pm_oo = lib.PassportManager("rw_oo", state_root=sd_root)
    pp_oo = pm_oo.load_passport()
    assert pp_oo is not None
    p_oo = engine.payload_to_dict(pp_oo.payload)
    self.assertEqual(p_oo["x"], "initial")
    self.assertIn("a", p_oo["outputs"])
    self.assertNotIn("b", p_oo["outputs"])

    p_ov = {
        "approved": True,
        "resolution": "APPROVE",
        "comment": "n1",
        "approval_note": "override",
        "outputs": {
            "g1": {"approved": True, "resolution": "APPROVE", "comment": "n1"},
            "s1": {"approval_note": "override"},
        },
    }
    _, res_ov, rem_ov = engine.payload_lib.strip_stages_from_payload(
        p_ov, ["s1"], execution_order=["g1", "s1"]
    )
    self.assertEqual(p_ov["approval_note"], "n1")
    self.assertIn("approval_note", res_ov)
    self.assertEqual(rem_ov, [])

    p_bar = {
        "approved": False,
        "resolution": "REJECT",
        "comment": "bad",
        "rejection_comment": "bad",
        "approval_note": "override",
        "outputs": {
            "prep": {"approval_note": "pre"},
            "g1": {
                "approved": False,
                "resolution": "REJECT",
                "comment": "bad",
            },
            "s1": {"approval_note": "override"},
        },
    }
    engine.payload_lib.strip_stages_from_payload(
        p_bar, ["s1"], execution_order=["prep", "g1", "s1"]
    )
    self.assertNotIn("approval_note", p_bar)
    self.assertEqual(p_bar["rejection_comment"], "bad")

    p_inp = {
        "approved": True,
        "resolution": "APPROVE",
        "comment": "g2_ok",
        "approval_note": "g2_ok",
        "outputs": {
            "g1": {
                "approved": True,
                "resolution": "APPROVE",
                "approval_note": "from_input",
            },
            "g2": {
                "approved": True,
                "resolution": "APPROVE",
                "comment": "g2_ok",
            },
        },
    }
    engine.payload_lib.strip_stages_from_payload(
        p_inp, ["g2"], execution_order=["g1", "g2"]
    )
    self.assertEqual(p_inp["approval_note"], "from_input")

    # Round 5 regressions + locked-run exit 4 parity.
    p_r5a = {
        "approved": True,
        "resolution": "APPROVE",
        "rejection_comment": "s1_override",
        "outputs": {
            "g0": {"approved": True, "resolution": "APPROVE"},
            "s0": {"approval_note": "s0_note"},
            "g1": {
                "approved": False,
                "resolution": "REJECT",
                "comment": "g1_rej",
            },
            "s1": {"rejection_comment": "s1_override"},
        },
    }
    engine.payload_lib.strip_stages_from_payload(
        p_r5a, ["g1"], execution_order=["g0", "s0", "s1"]
    )
    self.assertEqual(p_r5a["approval_note"], "s0_note")
    self.assertEqual(p_r5a["rejection_comment"], "s1_override")

    p_r5b = {
        "approved": True,
        "resolution": "APPROVE",
        "comment": "foo",
        "approval_note": "foo",
        "outputs": {
            "prep": {"approval_note": "foo"},
            "g1": {"approved": True, "resolution": "APPROVE", "comment": "bar"},
            "g2": {"approved": True, "resolution": "APPROVE", "comment": "foo"},
        },
    }
    _, res_r5b, _ = engine.payload_lib.strip_stages_from_payload(
        p_r5b, ["prep", "g2"], execution_order=["prep", "g1", "g2"]
    )
    self.assertEqual(p_r5b["approval_note"], "bar")
    self.assertIn("approval_note", res_r5b)

    with mock.patch.object(
        lib.PassportManager,
        "lock",
        side_effect=lib.LightflowRunningError("busy"),
    ):
      with (
          contextlib.redirect_stdout(io.StringIO()),
          contextlib.redirect_stderr(io.StringIO()),
          self.assertRaises(SystemExit) as lk_cm,
      ):
        runner_mod.run_cli([
            "rewind",
            "--log_id=rw_oo",
            "--from_stage=a",
            f"--state_dir={sd_root}",
            "--json",
        ])
      self.assertEqual(lk_cm.exception.code, 4)

    # Non-rollback FAILED ALL_DONE stage with stale Run 1 outputs is NOT
    # resurrected when rewinding a downstream stage.
    with open(
        os.path.join(r3_dir, "actions_cf.py"), "w", encoding="utf-8"
    ) as af:
      af.write(
          "import json\n"
          f"FLAG = {r3_flag!r}\n"
          "def cln(p):\n"
          "  with open(FLAG, encoding='utf-8') as f:\n"
          "    st = json.load(f)\n"
          "  if st.get('cln_fail'):\n"
          "    raise RuntimeError('cln boom')\n"
          "  return {'x': 2}, 'cln'\n"
      )
    cf_manifest = self._write(
        "rewind_oss_r3/cln_fail.yaml",
        """
name: oss_rw_cf
actions:
  w: actions_r3.work
  c: actions_cf.cln
  s2: actions_r3.s2
stages:
  - name: work
    python_action:
      action_id: w
  - name: cleanup
    run_after: [work]
    trigger_rule: ALL_DONE
    python_action:
      action_id: c
  - name: s2
    run_after: [cleanup]
    trigger_rule: ALL_DONE
    python_action:
      action_id: s2
""",
    )
    with open(r3_flag, "w", encoding="utf-8") as ff:
      json.dump({"fail": True, "cln_fail": False, "ready": False}, ff)
    with (
        contextlib.redirect_stdout(io.StringIO()),
        self.assertRaises(lib.LightflowRunFailedError),
    ):
      cli.start(lightflow=cf_manifest, log_id="rw_cf", state_dir=sd_root)
    with open(r3_flag, "w", encoding="utf-8") as ff:
      json.dump({"fail": False, "cln_fail": True, "ready": False}, ff)
    with (
        contextlib.redirect_stdout(io.StringIO()),
        self.assertRaises(lib.LightflowRunFailedError),
    ):
      cli.resume(log_id="rw_cf", state_dir=sd_root)
    with contextlib.redirect_stdout(io.StringIO()):
      cli.rewind(log_id="rw_cf", from_stage="s2", state_dir=sd_root)
    pm_cf = lib.PassportManager("rw_cf", state_root=sd_root)
    pp_cf = pm_cf.load_passport()
    assert pp_cf is not None
    self.assertEqual(engine.payload_to_dict(pp_cf.payload)["x"], 3)

    # Rewinding a WAITING polling stage whose tick value matches an earlier
    # ancestor restores the newer parent; rollback_action output on FAILED
    # stage stays a live writer when a downstream ALL_DONE stage is rewound.
    with open(
        os.path.join(r3_dir, "actions_pm.py"), "w", encoding="utf-8"
    ) as af:
      af.write(
          "def st_pending(p): return {'status': 'pending'}, 'a'\n"
          "def st_ready(p): return {'status': 'ready'}, 'b'\n"
          "def st_tick(p): return {'status': 'pending', 'ticks': 1}, 't1'\n"
          "def rb_out(p): return {'x': 42}, 'rolled back'\n"
      )
    pm_manifest = self._write(
        "rewind_oss_r3/poll_match.yaml",
        """
name: oss_rw_pm
actions:
  a: actions_pm.st_pending
  b: actions_pm.st_ready
  pt: actions_pm.st_tick
stages:
  - name: a
    python_action:
      action_id: a
  - name: b
    run_after: [a]
    python_action:
      action_id: b
  - name: p
    run_after: [b]
    polling_policy:
      condition: "payload.outputs.p.status == 'done'"
      interval_seconds: 1
      timeout_seconds: 10
      max_attempts: 1
      poll_tick_action:
        action_id: pt
""",
    )
    with (
        contextlib.redirect_stdout(io.StringIO()),
        self.assertRaises(lib.LightflowWaitingError),
    ):
      cli.start(
          lightflow=pm_manifest,
          log_id="rw_pm",
          max_poll_wait_seconds=0,
          state_dir=sd_root,
      )
    with contextlib.redirect_stdout(io.StringIO()):
      cli.rewind(log_id="rw_pm", from_stage="p", state_dir=sd_root)
    assert cli._last_json_result is not None
    self.assertIn("status", cli._last_json_result["restored_top_level_keys"])
    pm_pm = lib.PassportManager("rw_pm", state_root=sd_root)
    pp_pm = pm_pm.load_passport()
    assert pp_pm is not None
    p_pm = engine.payload_to_dict(pp_pm.payload)
    self.assertEqual(p_pm["status"], "ready")
    self.assertNotIn("ticks", p_pm)

    rb_manifest = self._write(
        "rewind_oss_r3/rb_live.yaml",
        """
name: oss_rw_rb
actions:
  w: actions_r3.work
  rb: actions_pm.rb_out
  s2: actions_r3.s2
stages:
  - name: work
    python_action:
      action_id: w
    rollback_action:
      action_id: rb
  - name: s2
    run_after: [work]
    trigger_rule: ALL_DONE
    python_action:
      action_id: s2
""",
    )
    with open(r3_flag, "w", encoding="utf-8") as ff:
      json.dump({"fail": True, "cln_fail": False, "ready": False}, ff)
    with (
        contextlib.redirect_stdout(io.StringIO()),
        self.assertRaises(lib.LightflowRunFailedError),
    ):
      cli.start(lightflow=rb_manifest, log_id="rw_rb", state_dir=sd_root)
    with contextlib.redirect_stdout(io.StringIO()):
      cli.rewind(log_id="rw_rb", from_stage="s2", state_dir=sd_root)
    pm_rb = lib.PassportManager("rw_rb", state_root=sd_root)
    pp_rb = pm_rb.load_passport()
    assert pp_rb is not None
    self.assertEqual(engine.payload_to_dict(pp_rb.payload)["x"], 42)

    # Rewinding an ALL_DONE stage already stamped REARMED by `resume` restores
    # top-level keys to the latest surviving writer (`b`, x=2) rather than `a`.
    self._write(
        "rewind_oss_r3/actions_ra.py",
        f"""
import json
FLAG = {r3_flag!r}

def fn_a(payload):
  del payload
  return {{"x": 1}}, "a"

def fn_b(payload):
  del payload
  return {{"x": 2}}, "b"

def fn_w(payload):
  del payload
  with open(FLAG, encoding="utf-8") as ff:
    if json.load(ff).get("fail"):
      raise RuntimeError("ra work boom")
  return {{"w_ok": True}}, "w"

def fn_c(payload):
  del payload
  return {{"x": 1}}, "c"
""",
    )
    ra_manifest = self._write(
        "rewind_oss_r3/rearmed_ad.yaml",
        """
name: oss_rw_rearmed_ad
actions:
  a: actions_ra.fn_a
  b: actions_ra.fn_b
  w: actions_ra.fn_w
  c: actions_ra.fn_c
stages:
  - name: a
    python_action:
      action_id: a
  - name: b
    run_after: [a]
    python_action:
      action_id: b
  - name: w
    run_after: [b]
    python_action:
      action_id: w
  - name: g
    run_after: [w]
    operator_action:
      instructions_template: "Ok?"
  - name: c
    run_after: [g]
    trigger_rule: ALL_DONE
    python_action:
      action_id: c
""",
    )
    with open(r3_flag, "w", encoding="utf-8") as ff:
      json.dump({"fail": True, "cln_fail": False, "ready": False}, ff)
    with (
        contextlib.redirect_stdout(io.StringIO()),
        self.assertRaises(lib.LightflowRunFailedError),
    ):
      cli.start(lightflow=ra_manifest, log_id="rw_ra_ad", state_dir=sd_root)
    with open(r3_flag, "w", encoding="utf-8") as ff:
      json.dump({"fail": False, "cln_fail": False, "ready": False}, ff)
    with (
        contextlib.redirect_stdout(io.StringIO()),
        self.assertRaises(engine.OperatorActionSuspended),
    ):
      cli.resume(log_id="rw_ra_ad", state_dir=sd_root)
    with contextlib.redirect_stdout(io.StringIO()):
      cli.rewind(log_id="rw_ra_ad", from_stage="c", state_dir=sd_root)
    pm_ra = lib.PassportManager("rw_ra_ad", state_root=sd_root)
    pp_ra = pm_ra.load_passport()
    assert pp_ra is not None
    self.assertEqual(engine.payload_to_dict(pp_ra.payload)["x"], 2)

  def test_replay_all_stage_kinds_loops_readonly_and_cli_json(self):
    cli = lib.LightflowRunnerCLI()
    sd_root = os.path.join(self.temp_dir, "replay_oss_state")
    wf_dir = os.path.join(self.temp_dir, "replay_oss_wf")
    os.makedirs(wf_dir, exist_ok=True)
    mode_path = os.path.join(self.temp_dir, "replay_mode.json")
    seen_path = os.path.join(self.temp_dir, "replay_seen.json")
    guard_path = os.path.join(self.temp_dir, "replay_guard.txt")
    ctx_path = os.path.join(self.temp_dir, "replay_ctx.txt")
    with open(guard_path, "w", encoding="utf-8") as gf:
      gf.write("orig\n")
    with open(ctx_path, "w", encoding="utf-8") as cf:
      cf.write("inline context\n")
    with open(mode_path, "w", encoding="utf-8") as mf:
      json.dump({"mode": "v1", "ready": False, "tamper": False}, mf)

    with open(os.path.join(wf_dir, "actions.py"), "w", encoding="utf-8") as af:
      af.write(f"""
import json
MODE = {mode_path!r}
SEEN = {seen_path!r}
GUARD = {guard_path!r}

def fn_s1(payload):
  del payload
  return {{
      "shared": "from_s1",
      "keep_s1": 10,
      "api_secret": "SEC_S1",
  }}, "s1"

def fn_s2(payload):
  with open(SEEN, "w", encoding="utf-8") as sf:
    json.dump(dict(payload), sf)
  with open(MODE, encoding="utf-8") as mf:
    st = json.load(mf)
  if st.get("tamper"):
    with open(GUARD, "w", encoding="utf-8") as gf:
      gf.write("tampered!\\n")
  if st.get("raise_err"):
    raise RuntimeError("s2 normal boom")
  return {{
      "shared": f"from_s2_{{st['mode']}}",
      "only_s2": st["mode"],
      "ok": st["mode"] != "bad_post",
      "seen_keep": payload["outputs"]["s1"]["keep_s1"],
      "seen_shared": payload.get("shared"),
      "api_secret": "SEC_S2",
  }}, f"s2 {{st['mode']}} SEC_S2"

def fn_s3(payload):
  del payload
  return {{"shared": "from_s3", "only_s3": "s3"}}, "s3"

def fn_seed(payload):
  del payload
  return {{"topic": "billing", "flag": False, "tok": "OO_SEC"}}, "seed"

def fn_poll(payload):
  with open(SEEN, "w", encoding="utf-8") as sf:
    json.dump({{"self": payload.get("outputs", {{}}).get("poll_st")}}, sf)
  with open(MODE, encoding="utf-8") as mf:
    st = json.load(mf)
  ready = bool(st.get("ready"))
  return {{
      "ready": ready,
      "status_msg": "ok" if ready else "pending",
  }}, "probed"

def fn_lp(payload, loop=None):
  del payload
  assert loop is not None
  return {{
      "done": loop["index"] == 1,
      "iter": loop["index"],
      "prev_iter": loop["prev"].get("step", {{}}).get("iter"),
      "tag": loop["vars"]["tag"],
  }}, f"step {{loop['index']}}"

def fn_lp2_step(payload, loop=None):
  del payload
  assert loop is not None
  return {{"done": loop["index"] == 2, "iter": loop["index"]}}, "step2"

def fn_lp2_after(payload, loop=None):
  del payload
  assert loop is not None
  return {{"ran_b": True, "iter": loop["index"]}}, "after2"
""")

    seq_m = self._write(
        "replay_oss_wf/seq.yaml",
        f"""
name: oss_replay_seq
secret_keys: [api_secret]
actions:
  a1: actions.fn_s1
  a2: actions.fn_s2
  a3: actions.fn_s3
stages:
  - name: s1
    python_action:
      action_id: a1
  - name: s2
    run_after: [s1]
    effects: ["compute:score"]
    protected_paths: [{json.dumps(guard_path)}]
    post_condition: "payload.outputs.s2.ok == true"
    python_action:
      action_id: a2
  - name: s3
    run_after: [s2]
    python_action:
      action_id: a3
""",
    )
    with contextlib.redirect_stdout(io.StringIO()):
      cli.start(lightflow=seq_m, log_id="rp_seq", state_dir=sd_root)
    pm_seq = lib.PassportManager("rp_seq", state_root=sd_root)
    with open(pm_seq.passport_file, "rb") as pf:
      before_bytes = pf.read()
    before_entries = sorted(os.listdir(pm_seq.resolved_path))

    with open(mode_path, "w", encoding="utf-8") as mf:
      json.dump({"mode": "v2", "ready": False, "tamper": False}, mf)

    out_rp = io.StringIO()
    err_rp = io.StringIO()
    with (
        contextlib.redirect_stdout(out_rp),
        contextlib.redirect_stderr(err_rp),
    ):
      runner_mod.run_cli([
          "replay",
          "--log_id=rp_seq",
          "--stage",
          "s2",
          f"--state_dir={sd_root}",
          "--json",
      ])
    rp_doc = json.loads(out_rp.getvalue())
    self.assertEqual(rp_doc["command"], "replay")
    self.assertEqual(rp_doc["exit_code"], 0)
    self.assertEqual(rp_doc["state"], "REPLAYED")
    self.assertFalse(rp_doc["passport_mutated"])
    self.assertIsNone(rp_doc["env_note"])
    self.assertTrue(rp_doc["post_condition_passed"])
    self.assertTrue(rp_doc["protected_paths_verified"])
    self.assertNotIn("SEC_S2", out_rp.getvalue())
    self.assertNotIn("SEC_S1", out_rp.getvalue())
    with open(seen_path, encoding="utf-8") as sf:
      seen = json.load(sf)
    self.assertEqual(seen["shared"], "from_s1")
    self.assertNotIn("only_s2", seen)
    self.assertNotIn("only_s3", seen)
    self.assertNotIn("s2", seen["outputs"])

    # --payload ancestor partial merge & top-level override via OSS CLI.
    out_ov = io.StringIO()
    with (
        contextlib.redirect_stdout(out_ov),
        contextlib.redirect_stderr(io.StringIO()),
    ):
      runner_mod.run_cli([
          "replay",
          "--log_id=rp_seq",
          "--stage=s2",
          '--payload={"shared": "ov", "outputs": {"s1": {"keep_s1": 77}}}',
          f"--state_dir={sd_root}",
          "--json",
      ])
    ov_doc = json.loads(out_ov.getvalue())
    self.assertEqual(ov_doc["output"]["seen_keep"], 77)
    self.assertEqual(ov_doc["output"]["seen_shared"], "ov")

    # Normal action exception with untouched protected_paths sets
    # protected_paths_verified=True.
    with open(mode_path, "w", encoding="utf-8") as mf:
      json.dump({"mode": "v2", "ready": False, "raise_err": True}, mf)
    out_ex = io.StringIO()
    with (
        contextlib.redirect_stdout(out_ex),
        contextlib.redirect_stderr(io.StringIO()),
        self.assertRaises(SystemExit) as ex_cm,
    ):
      runner_mod.run_cli([
          "replay",
          "--log_id=rp_seq",
          "--stage=s2",
          f"--state_dir={sd_root}",
          "--json",
      ])
    self.assertEqual(ex_cm.exception.code, 1)
    self.assertTrue(json.loads(out_ex.getvalue())["protected_paths_verified"])

    # Protected paths tamper fails with exit 1 without mutating passport.
    with open(mode_path, "w", encoding="utf-8") as mf:
      json.dump({"mode": "v2", "ready": False, "tamper": True}, mf)
    with (
        contextlib.redirect_stdout(io.StringIO()),
        contextlib.redirect_stderr(io.StringIO()),
        self.assertRaises(SystemExit) as tmp_cm,
    ):
      runner_mod.run_cli([
          "replay",
          "--log_id=rp_seq",
          "--stage=s2",
          f"--state_dir={sd_root}",
          "--json",
      ])
    self.assertEqual(tmp_cm.exception.code, 1)
    with open(pm_seq.passport_file, "rb") as pf:
      self.assertEqual(pf.read(), before_bytes)
    self.assertEqual(sorted(os.listdir(pm_seq.resolved_path)), before_entries)

    # Outputs-only: subagent (NONE), operator, polling, and WOULD_SKIP.
    oo_m = self._write(
        "replay_oss_wf/oo.yaml",
        f"""
name: oss_replay_oo
strict_expressions: true
max_concurrency: 2
secret_keys: [tok]
actions:
  seed: actions.fn_seed
  pt: actions.fn_poll
stages:
  - name: seed
    python_action:
      action_id: seed
  - name: sub_st
    run_after: [seed]
    subagent_action:
      toolset: NONE
      role_template: "Auditor (${{payload.outputs.seed.topic}})"
      prompt_template: "Audit ${{payload.outputs.seed.topic}}."
      context_files: [{json.dumps(repr(ctx_path))}]
      max_repairs: 2
  - name: gate_st
    run_after: [seed]
    effects: ["signoff:release"]
    operator_action:
      instructions_template: "Approve ${{payload.outputs.seed.topic}}?"
      json_schema:
        type: object
        required: [approved]
  - name: poll_st
    run_after: [seed]
    post_condition: "payload.outputs.poll_st.status_msg == 'ok'"
    polling_policy:
      condition: "payload.outputs.poll_st.ready == true"
      interval_seconds: 1
      timeout_seconds: 10
      waiting_instructions_template: >-
        Wait for ${{payload.outputs.poll_st.status_msg}}
      poll_tick_action:
        action_id: pt
  - name: gated_skip
    run_after: [seed]
    run_if: "payload.outputs.seed.flag == true"
    python_action:
      action_id: seed
""",
    )
    with open(mode_path, "w", encoding="utf-8") as mf:
      json.dump({"mode": "v2", "ready": False, "tamper": False}, mf)
    with (
        contextlib.redirect_stdout(io.StringIO()),
        self.assertRaises(lib.LightflowSubagentDispatchedError),
    ):
      cli.start(
          lightflow=oo_m,
          log_id="rp_oo",
          max_poll_wait_seconds=0,
          state_dir=sd_root,
      )
    pm_oo = lib.PassportManager("rp_oo", state_root=sd_root)
    d_dir_oo = engine.subagent_dispatch.dispatch_dir_for_run(
        pm_oo.resolved_path
    )
    before_d = sorted(os.listdir(d_dir_oo)) if os.path.isdir(d_dir_oo) else []
    with open(pm_oo.passport_file, "rb") as pf:
      before_oo_b = pf.read()

    with contextlib.redirect_stdout(io.StringIO()):
      cli.replay(log_id="rp_oo", stage="sub_st", state_dir=sd_root)
    assert cli._last_json_result is not None
    self.assertEqual(cli._last_json_result["rendered"]["toolset"], "NONE")
    self.assertEqual(
        cli._last_json_result["rendered"]["prompt"], "Audit billing."
    )
    self.assertEqual(
        sorted(os.listdir(d_dir_oo)) if os.path.isdir(d_dir_oo) else [],
        before_d,
    )

    with contextlib.redirect_stdout(io.StringIO()):
      cli.replay(log_id="rp_oo", stage="gate_st", state_dir=sd_root)
    assert cli._last_json_result is not None
    self.assertEqual(
        cli._last_json_result["rendered"]["instructions"], "Approve billing?"
    )
    self.assertEqual(
        cli._last_json_result["rendered"]["effects"], ["signoff:release"]
    )

    with contextlib.redirect_stdout(io.StringIO()):
      cli.replay(log_id="rp_oo", stage="poll_st", state_dir=sd_root)
    assert cli._last_json_result is not None
    self.assertFalse(cli._last_json_result["condition_met"])
    self.assertEqual(
        cli._last_json_result["waiting_instructions"], "Wait for pending"
    )
    with open(mode_path, "w", encoding="utf-8") as mf:
      json.dump({"mode": "v2", "ready": True, "tamper": False}, mf)
    with contextlib.redirect_stdout(io.StringIO()):
      cli.replay(
          log_id="rp_oo",
          stage="poll_st",
          payload='{"outputs": {"poll_st": {"job_id": "j-7"}}}',
          state_dir=sd_root,
      )
    assert cli._last_json_result is not None
    self.assertTrue(cli._last_json_result["condition_met"])
    self.assertTrue(cli._last_json_result["post_condition_passed"])
    with open(seen_path, encoding="utf-8") as sf:
      self.assertEqual(json.load(sf)["self"], {"job_id": "j-7"})

    with contextlib.redirect_stdout(io.StringIO()):
      cli.replay(log_id="rp_oo", stage="gated_skip", state_dir=sd_root)
    assert cli._last_json_result is not None
    self.assertEqual(cli._last_json_result["state"], "WOULD_SKIP")
    with open(pm_oo.passport_file, "rb") as pf:
      self.assertEqual(pf.read(), before_oo_b)

    # repeat_until: collector refused, inner stage loop kwarg + override works.
    lp_m = self._write(
        "replay_oss_wf/lp.yaml",
        """
name: oss_replay_lp
strict_expressions: true
actions:
  st: actions.fn_lp
stages:
  - name: lp
    repeat_until:
      max_iterations: 2
      until: "payload.outputs.step.done == true"
      iteration_vars:
        tag:
          - a
          - b
      stages:
        - name: step
          python_action:
            action_id: st
""",
    )
    with contextlib.redirect_stdout(io.StringIO()):
      cli.start(lightflow=lp_m, log_id="rp_lp", state_dir=sd_root)
    with self.assertRaisesRegex(ValueError, "Cannot replay repeat_until"):
      cli.replay(log_id="rp_lp", stage="lp", state_dir=sd_root)
    with contextlib.redirect_stdout(io.StringIO()):
      cli.replay(log_id="rp_lp", stage="lp__2__step", state_dir=sd_root)
    assert cli._last_json_result is not None
    self.assertEqual(cli._last_json_result["state"], "WOULD_SKIP")
    with contextlib.redirect_stdout(io.StringIO()):
      cli.replay(
          log_id="rp_lp",
          stage="lp__2__step",
          payload='{"outputs": {"lp__1__step": {"done": false}}}',
          state_dir=sd_root,
      )
    assert cli._last_json_result is not None
    self.assertEqual(cli._last_json_result["output"]["iter"], 2)
    self.assertEqual(cli._last_json_result["output"]["prev_iter"], 1)
    self.assertEqual(cli._last_json_result["output"]["tag"], "b")

    # Non-entry NONE_FAILED stage in repeat_until executes when same-iteration
    # ancestor completed even if `until` evaluates True via --payload override.
    lp2_m = self._write(
        "replay_oss_wf/lp2.yaml",
        """
name: oss_replay_lp2
strict_expressions: true
actions:
  st: actions.fn_lp2_step
  af: actions.fn_lp2_after
stages:
  - name: lp
    repeat_until:
      max_iterations: 2
      until: "payload.outputs.step.done"
      stages:
        - name: step
          python_action:
            action_id: st
        - name: after
          run_after: [step]
          trigger_rule: NONE_FAILED
          python_action:
            action_id: af
""",
    )
    with contextlib.redirect_stdout(io.StringIO()):
      cli.start(lightflow=lp2_m, log_id="rp_lp2", state_dir=sd_root)
    with contextlib.redirect_stdout(io.StringIO()):
      cli.replay(
          log_id="rp_lp2",
          stage="lp__2__after",
          payload='{"outputs": {"lp__1__step": {"done": true}}}',
          state_dir=sd_root,
      )
    assert cli._last_json_result is not None
    self.assertEqual(cli._last_json_result["state"], "REPLAYED")
    self.assertEqual(
        cli._last_json_result["output"], {"ran_b": True, "iter": 2}
    )
    self.assertIsNone(cli._last_json_result["protected_paths_verified"])

    # Dogfooder regressions: status --verbose --json preserves `reason`,
    # partial batch rewind nulls stale runner/manifest paths with
    # `stale_bundle_stages`, and non-operator replay omits dispatch env_note.
    sub2_m = self._write(
        "replay_oss_wf/sub2.yaml",
        """
name: oss_replay_sub2
strict_expressions: true
max_concurrency: 2
stages:
  - name: sa
    subagent_action:
      prompt_template: "Do A"
  - name: sb
    subagent_action:
      prompt_template: "Do B"
""",
    )
    disp_root = os.path.join(self.temp_dir, "oss_sub2_disp")
    with mock.patch.dict(os.environ, {"LIGHTFLOW_DISPATCH_DIR": disp_root}):
      with (
          contextlib.redirect_stdout(io.StringIO()),
          self.assertRaises(lib.LightflowSubagentDispatchedError),
      ):
        cli.start(lightflow=sub2_m, log_id="rp_sub2", state_dir=sd_root)
      with contextlib.redirect_stdout(io.StringIO()):
        cli.replay(log_id="rp_sub2", stage="sa", state_dir=sd_root)
      assert cli._last_json_result is not None
      self.assertIsNone(cli._last_json_result["env_note"])
      with contextlib.redirect_stdout(io.StringIO()):
        cli.rewind(log_id="rp_sub2", from_stage="sa", state_dir=sd_root)
      assert cli._last_json_result is not None
      self.assertIsNone(cli._last_json_result["dispatched"]["manifest_path"])
      self.assertIsNone(
          cli._last_json_result["dispatched"]["runner_script_path"]
      )
      self.assertEqual(
          cli._last_json_result["dispatched"]["stale_bundle_stages"], ["sa"]
      )
      with (
          contextlib.redirect_stdout(io.StringIO()),
          self.assertRaises(lib.LightflowSubagentDispatchedError),
      ):
        cli.status(log_id="rp_sub2", verbose=True, state_dir=sd_root)
      assert cli._last_json_result is not None
      self.assertEqual(
          cli._last_json_result["dispatched"]["stale_bundle_stages"], ["sa"]
      )
      self.assertTrue(
          any(
              s["stage_name"] == "sa" and s["reason"] == "REARMED"
              for s in cli._last_json_result["stamps"]
          )
      )

    # Exit 3 (NOT_FOUND) & exit 4 (RUNNING) via OSS runner CLI.
    out_nf = io.StringIO()
    with (
        contextlib.redirect_stdout(out_nf),
        contextlib.redirect_stderr(io.StringIO()),
        self.assertRaises(SystemExit) as nf_cm,
    ):
      runner_mod.run_cli([
          "replay",
          "--log_id=missing_rp",
          "--stage=s1",
          f"--state_dir={sd_root}",
          "--json",
      ])
    self.assertEqual(nf_cm.exception.code, 3)
    self.assertEqual(json.loads(out_nf.getvalue())["state"], "NOT_FOUND")

    with mock.patch.object(
        lib.PassportManager, "read_snapshot", return_value=(None, True)
    ):
      with (
          contextlib.redirect_stdout(io.StringIO()),
          contextlib.redirect_stderr(io.StringIO()),
          self.assertRaises(SystemExit) as lk_cm,
      ):
        runner_mod.run_cli([
            "replay",
            "--log_id=rp_seq",
            "--stage=s1",
            f"--state_dir={sd_root}",
            "--json",
        ])
      self.assertEqual(lk_cm.exception.code, 4)

  def test_list_reports_rewound_run_as_incomplete(self) -> None:
    sd_root = os.path.join(self.temp_dir, "rw_list_sd")
    manifest = self._write(
        "rw_list/lightflow.yaml",
        """
name: rw_list
stages:
  - name: s1
    subagent_action:
      prompt_template: "One"
  - name: s2
    run_after: [s1]
    subagent_action:
      prompt_template: "Two"
""",
    )
    cli = lib.LightflowRunnerCLI(subagent_executor=lambda _: {"ok": True})
    with contextlib.redirect_stdout(io.StringIO()):
      cli.start(lightflow=manifest, log_id="rw_l1", state_dir=sd_root)
      cli.rewind(log_id="rw_l1", from_stage="s2", state_dir=sd_root)
      cli.list(state_dir=sd_root)
    self.assertIsNotNone(cli._last_json_result)
    assert cli._last_json_result is not None
    by_id = {r["log_id"]: r for r in cli._last_json_result["runs"]}
    self.assertEqual(by_id["rw_l1"]["state"], "INCOMPLETE")

  def test_rewind_shrunk_completed_loop_allows_downstream_rejects_loop(
      self,
  ) -> None:
    sd_root = os.path.join(self.temp_dir, "rw_shrink_sd")
    full_yaml = """
name: rw_shrink
stages:
  - name: refine
    repeat_until:
      max_iterations: 4
      until: "payload.outputs.step.done == true"
      stages:
        - name: step
          subagent_action:
            prompt_template: "Pass ${loop.index}"
  - name: after
    run_after: [refine]
    subagent_action:
      prompt_template: "After"
"""
    manifest = self._write("rw_shrink/lightflow.yaml", full_yaml)
    cli = lib.LightflowRunnerCLI(subagent_executor=lambda _: {"done": True})
    with contextlib.redirect_stdout(io.StringIO()):
      cli.start(lightflow=manifest, log_id="rw_sh", state_dir=sd_root)

    with open(manifest, "w", encoding="utf-8") as f:
      f.write(full_yaml.replace("max_iterations: 4", "max_iterations: 2"))

    with contextlib.redirect_stdout(io.StringIO()):
      cli.rewind(log_id="rw_sh", from_stage="after", state_dir=sd_root)
      cli.resume(log_id="rw_sh", state_dir=sd_root)

    pp_before = lib.PassportManager("rw_sh", state_root=sd_root).load_passport()
    self.assertIsNotNone(pp_before)
    assert pp_before is not None
    n_stamps_before = len(pp_before.stamps)
    with self.assertRaisesRegex(engine.EngineError, "max_iterations=2"):
      cli.rewind(log_id="rw_sh", from_stage="refine", state_dir=sd_root)
    pp_after = lib.PassportManager("rw_sh", state_root=sd_root).load_passport()
    self.assertIsNotNone(pp_after)
    assert pp_after is not None
    self.assertEqual(len(pp_after.stamps), n_stamps_before)
    with contextlib.redirect_stdout(io.StringIO()):
      cli.status(log_id="rw_sh", state_dir=sd_root)


if __name__ == "__main__":
  unittest.main()
