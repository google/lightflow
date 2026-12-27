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

"""Tests for OSS repeat_until CLI lifecycle, dry_run, and visualizer."""

from __future__ import annotations

# pylint: disable=g-import-not-at-top,g-bad-import-order,missing-function-docstring,protected-access,unused-argument

import contextlib
import copy
import importlib.util
import io
import json
import os
import re
import shutil
import sys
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
  from ..lightflow import schema
  from ..lightflow import visualizer
  from . import _cli_test_base
except (ImportError, ValueError):
  from lightflow import engine  # pyrefly: ignore[missing-import]
  from lightflow import lib  # pyrefly: ignore[missing-import]
  from lightflow import schema  # pyrefly: ignore[missing-import]
  from lightflow import visualizer  # pyrefly: ignore[missing-import]
  import _cli_test_base  # pyrefly: ignore[missing-import]


class RepeatUntilCliTest(_cli_test_base.ParallelCliTestBase):
  """Tests for OSS repeat_until CLI lifecycle, dry_run, and visualizer."""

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
    expected_rubric = os.path.realpath(
        os.path.join(os.path.dirname(manifest), "rubric.md")
    )
    cli_state = os.path.join(self.temp_dir, "cl4_hero_state")
    work_dir = os.path.join(self.temp_dir, "cl4_hero_work")
    os.makedirs(cli_state, exist_ok=True)

    calls: list[str] = []

    def _reviewer(req: Any) -> dict[str, Any]:
      calls.append(req.stage_name)
      self.assertEqual(req.toolset, "READ_ONLY")
      self.assertEqual(len(req.context_files), 2)
      self.assertIn(expected_rubric, req.context_files)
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
    for fn in ("actions.py", "rubric.md"):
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

  def test_visualize_with_passport_expands_repeat_until_once(self) -> None:
    """visualize() must pass compiled loop graph instead of re-expanding."""
    sd_root = os.path.join(self.temp_dir, "viz_once_sd")
    manifest = os.path.join(self.temp_dir, "viz_once.yaml")
    with open(manifest, "w", encoding="utf-8") as f:
      f.write("""
name: viz_once
stages:
  - name: refine
    repeat_until:
      max_iterations: 2
      until: "payload.outputs.step.done == true"
      stages:
        - name: step
          subagent_action:
            prompt_template: "Pass ${loop.index}"
""")
    cli = lib.LightflowRunnerCLI()
    with (
        contextlib.redirect_stdout(io.StringIO()),
        self.assertRaises(lib.LightflowSubagentDispatchedError),
    ):
      cli.start(lightflow=manifest, log_id="viz1", state_dir=sd_root)
    out_html = os.path.join(self.temp_dir, "viz_once.html")
    with (
        mock.patch.object(
            engine.expander, "expand_loops", wraps=engine.expander.expand_loops
        ) as exp_mock,
        mock.patch.object(
            engine, "expand_loops", wraps=engine.expand_loops
        ) as viz_exp_mock,
        contextlib.redirect_stdout(io.StringIO()),
    ):
      cli.visualize(log_id="viz1", output=out_html, state_dir=sd_root)
    self.assertEqual(exp_mock.call_count, 1)
    self.assertEqual(viz_exp_mock.call_count, 0)
    with open(out_html, encoding="utf-8") as f:
      html = f.read()
    self.assertIn("refine__1__step", html)
    self.assertIn("loop_metadata", html)

  def test_status_probe_keeps_path_shrunk_completed_loop_and_blocked_collapse(
      self,
  ) -> None:
    sd_root = os.path.join(self.temp_dir, "loop_ux_sd")
    good_yaml = """
name: loop_ux
stages:
  - name: refine
    repeat_until:
      max_iterations: 4
      until: "payload.outputs.step.done == true"
      stages:
        - name: step
          subagent_action:
            prompt_template: "Pass ${loop.index}"
"""
    m_good = self._write("loop_ux/good.yaml", good_yaml)
    m_bad = self._write(
        "loop_ux/bad.yaml",
        """
name: loop_ux
stages:
  - name: bad
    run_after: [missing]
    subagent_action:
      prompt_template: "x"
""",
    )
    cli = lib.LightflowRunnerCLI(subagent_executor=lambda _: {"done": True})
    with contextlib.redirect_stdout(io.StringIO()):
      cli.start(lightflow=m_good, log_id="lp_ux", state_dir=sd_root)

    m_incompat = self._write(
        "loop_ux/incompat.yaml",
        good_yaml.replace("step", "renamed_step"),
    )
    for probe_m in (m_bad, m_incompat):
      with (
          contextlib.redirect_stdout(io.StringIO()),
          contextlib.redirect_stderr(io.StringIO()),
          self.assertRaises(lib.LightflowRunFailedError),
      ):
        cli.status(log_id="lp_ux", lightflow=probe_m, state_dir=sd_root)
      pp = lib.PassportManager("lp_ux", state_root=sd_root).load_passport()
      self.assertIsNotNone(pp)
      assert pp is not None
      self.assertEqual(pp.lightflow_path, os.path.abspath(m_good))

    with open(m_good, "w", encoding="utf-8") as f:
      f.write(good_yaml.replace("max_iterations: 4", "max_iterations: 2"))
    st_buf = io.StringIO()
    st_err = io.StringIO()
    with (
        contextlib.redirect_stdout(st_buf),
        contextlib.redirect_stderr(st_err),
    ):
      cli.status(log_id="lp_ux", state_dir=sd_root)
    self.assertEqual(st_err.getvalue(), "")
    self.assertIsNotNone(cli._last_json_result)
    assert cli._last_json_result is not None
    self.assertEqual(cli._last_json_result["state"], "COMPLETED")

    m_blk = self._write(
        "loop_ux/blk.yaml",
        """
name: loop_blk
stages:
  - name: prep
    post_condition: "false"
    subagent_action:
      prompt_template: "Prep"
  - name: lp
    run_after: [prep]
    repeat_until:
      max_iterations: 3
      until: "payload.outputs.step.done == true"
      stages:
        - name: step
          subagent_action:
            prompt_template: "S"
""",
    )
    with (
        contextlib.redirect_stdout(io.StringIO()),
        self.assertRaises(lib.LightflowRunFailedError),
    ):
      cli.start(lightflow=m_blk, log_id="lp_blk", state_dir=sd_root)
    blk_buf = io.StringIO()
    with (
        contextlib.redirect_stdout(blk_buf),
        self.assertRaises(lib.LightflowRunFailedError),
    ):
      cli.status(log_id="lp_blk", state_dir=sd_root)
    self.assertIn(
        "⛔ lp: iterations 1..3 blocked (3 iterations, 3 stages)",
        blk_buf.getvalue(),
    )


if __name__ == "__main__":
  unittest.main()
