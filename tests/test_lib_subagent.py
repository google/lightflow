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

"""Tests for OSS subagent_action CLI dispatch, receipts, and repairs."""

from __future__ import annotations

# pylint: disable=g-import-not-at-top,g-bad-import-order,missing-function-docstring,protected-access,unused-argument

import asyncio
import contextlib
import hashlib
import io
import json
import os
import shutil
import sys
import tempfile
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
  from .. import lightflow as lightflow_pkg
  from ..lightflow import engine
  from ..lightflow import lib
  from ..lightflow import runner as runner_mod
  from ..lightflow import schema
  from . import _cli_test_base
except (ImportError, ValueError):
  import lightflow as lightflow_pkg  # pyrefly: ignore[missing-import]
  from lightflow import engine  # pyrefly: ignore[missing-import]
  from lightflow import lib  # pyrefly: ignore[missing-import]
  from lightflow import runner as runner_mod  # pyrefly: ignore[missing-import]
  from lightflow import schema  # pyrefly: ignore[missing-import]
  import _cli_test_base  # pyrefly: ignore[missing-import]

act_step_1 = _cli_test_base.act_noop


class SubagentCliTest(_cli_test_base.ParallelCliTestBase):
  """Tests for OSS subagent_action CLI dispatch, receipts, and repairs."""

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
    expected_rubric = os.path.realpath(
        os.path.join(os.path.dirname(example_wf), "rubric.md")
    )
    work_dir = os.path.join(self.temp_dir, "example_out")

    synth_calls = {"n": 0}

    def fake_subagent(
        req: engine.SubagentDispatchRequest,
    ) -> dict[str, Any]:
      if req.stage_name == "security_review":
        self.assertEqual(req.toolset, "READ_ONLY")
        self.assertEqual(req.role, "Security Reviewer (billing-exporter)")
        self.assertEqual(len(req.context_files), 2)
        self.assertIn(expected_rubric, req.context_files)
        return {
            "risk_level": "LOW",
            "summary": "SQL parameterized cleanly.",
            "findings": [],
        }
      if req.stage_name == "design_review":
        self.assertEqual(req.toolset, "READ_ONLY")
        self.assertEqual(len(req.context_files), 3)
        self.assertIn(expected_rubric, req.context_files)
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
      self.assertIn("Protected paths: rubric.md", ex_dry.getvalue())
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
      expected_payload = "@result.json" if os.name == "nt" else "'<JSON>'"
      self.assertIn(
          f"--stage=sub_b --payload={expected_payload}", fail_buf.getvalue()
      )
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
      expected_payload = "@result.json" if os.name == "nt" else "'<JSON>'"
      self.assertIn("Output Schema (sub_a):", res_fail_out)
      self.assertIn(f"--stage=sub_a --payload={expected_payload}", res_fail_out)
      self.assertIn(f"--stage=sub_b --payload={expected_payload}", res_fail_out)
      self.assertIn("Note: preserve active", res_fail_out)

      st_buf = io.StringIO()
      with contextlib.redirect_stdout(st_buf):
        with self.assertRaises(lib.LightflowRunFailedError):
          cli.status(log_id="oss_two_fail_status")
      out = st_buf.getvalue()
      self.assertIn(f"--stage=sub_a --payload={expected_payload}", out)
      self.assertIn(f"--stage=sub_b --payload={expected_payload}", out)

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
      # Non-subagent workflows omit LIGHTFLOW_DISPATCH_DIR from env notes.
      self.assertNotIn("LIGHTFLOW_DISPATCH_DIR", str(cm_s.exception))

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
    with open(pm.passport_file, "r", encoding="utf-8") as pf:
      before_json = pf.read()
    with self.assertRaisesRegex(
        ValueError, "sibling subagent stage 'sub_a' is still DISPATCHED"
    ):
      cli.resume(
          log_id="sib_redisp",
          stage="sub_b",
          redispatch=True,
          state_dir=cli_state,
      )
    with open(pm.passport_file, "r", encoding="utf-8") as pf:
      after_json = pf.read()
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

    # Matching LIGHTFLOW_DISPATCH_DIR populates dispatched bundle paths without
    # dispatch_root_mismatch and omits the redundant LIGHTFLOW_DISPATCH_DIR
    # preservation note once `.dispatch_root` is recorded on disk.
    st_match_out = io.StringIO()
    with (
        mock.patch.dict(os.environ, {"LIGHTFLOW_DISPATCH_DIR": dir_a}),
        contextlib.redirect_stdout(st_match_out),
        contextlib.redirect_stderr(io.StringIO()),
        self.assertRaises(lib.LightflowSubagentDispatchedError),
    ):
      cli.status(log_id="i58_run", state_dir=sd_root)
    self.assertNotIn(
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

  def _run_cli_json(
      self, argv: list[str], expected_exit: int
  ) -> dict[str, Any]:
    buf = io.StringIO()
    with (
        contextlib.redirect_stdout(buf),
        contextlib.redirect_stderr(io.StringIO()),
        self.assertRaises(SystemExit) as cm,
    ):
      runner_mod.run_cli([*argv, "--json"])
    self.assertEqual(cm.exception.code, expected_exit)
    return json.loads(buf.getvalue())

  def _write_receipt(
      self,
      disp_obj: dict[str, Any],
      stage: str,
      *,
      status: str = "COMPLETED",
      output=None,
      error: str = "",
  ) -> None:
    engine.subagent_dispatch.write_stage_receipt(
        os.path.dirname(disp_obj["batch_dir"]),
        disp_obj["dispatch_id"],
        stage,
        status=status,
        output=output,
        error=error,
    )

  def test_resume_exec_argv_and_continue_exec_argv_oss(self) -> None:
    wf = schema.Lightflow.from_dict({
        "name": "exec_argv_oss",
        "runner_target": "custom-ignored-cmd",
        "stages": [
            {"name": "s1", "subagent_action": {"prompt": "'Hi'"}},
        ],
    })
    eng = engine.LightflowEngine(wf, lightflow_path="/tmp/wf.yaml")
    eng.cli_state_dir = "/tmp/oss_sd"

    fake_py = os.path.join(self.temp_dir, "python3_fake")
    with open(fake_py, "w", encoding="utf-8") as pf:
      pf.write("#!/bin/sh\nexit 0\n")
    if os.name == "posix":
      os.chmod(fake_py, 0o755)
    runner_py = os.path.abspath(
        os.path.join(os.path.dirname(engine.__file__), "runner.py")
    )
    fake_site_eng = os.path.join(
        self.temp_dir, "site-packages", "lightflow", "engine.py"
    )

    # 1. python -m lightflow / lightflow.runner: installed -> -m;
    #    source checkout -> runner.py.
    for mod_name, argv0, expected_mod in (
        ("lightflow.__main__", "lightflow/__main__.py", "lightflow"),
        ("lightflow.runner", "lightflow/runner.py", "lightflow.runner"),
    ):
      mod_main = types.SimpleNamespace(
          __spec__=types.SimpleNamespace(name=mod_name)
      )
      with (
          mock.patch.object(sys, "executable", fake_py),
          mock.patch.object(engine, "__file__", fake_site_eng),
          mock.patch.dict(sys.modules, {"__main__": mod_main}),
          mock.patch.object(sys, "argv", [argv0, "start"]),
          mock.patch.dict(os.environ, {}, clear=False),
      ):
        os.environ.pop("PYTHONPATH", None)
        self.assertEqual(eng.resume_exec_argv(), (fake_py, "-m", expected_mod))
        if expected_mod == "lightflow":
          self.assertEqual(
              lib.state_lib.continue_exec_argv(
                  eng,
                  "r1",
                  include_lightflow=True,
                  max_concurrency=2,
                  max_poll_wait_seconds=5,
              ),
              [
                  fake_py,
                  "-m",
                  "lightflow",
                  "resume",
                  f"--lightflow={os.path.abspath('/tmp/wf.yaml')}",
                  "--log_id=r1",
                  f"--state_dir={os.path.abspath('/tmp/oss_sd')}",
                  "--max_concurrency=2",
                  "--max_poll_wait_seconds=5",
              ],
          )
    fake_checkout_dir = os.path.join(self.temp_dir, "checkout", "lightflow")
    os.makedirs(fake_checkout_dir, exist_ok=True)
    fake_checkout_runner = os.path.abspath(
        os.path.join(fake_checkout_dir, "runner.py")
    )
    with open(fake_checkout_runner, "w", encoding="utf-8") as rf:
      rf.write("# fake\n")
    fake_checkout_eng = os.path.join(fake_checkout_dir, "engine.py")
    fake_main = types.SimpleNamespace(
        __spec__=types.SimpleNamespace(name="lightflow.__main__")
    )
    for py_path, eng_file, expected_runner in (
        (None, fake_checkout_eng, fake_checkout_runner),
        ("/tmp/checkout", engine.__file__, runner_py),
    ):
      with (
          mock.patch.object(sys, "executable", fake_py),
          mock.patch.object(engine, "__file__", eng_file),
          mock.patch.dict(sys.modules, {"__main__": fake_main}),
          mock.patch.object(sys, "argv", ["lightflow/__main__.py", "start"]),
          mock.patch.dict(os.environ, {}, clear=False),
      ):
        if py_path is None:
          os.environ.pop("PYTHONPATH", None)
        else:
          os.environ["PYTHONPATH"] = py_path
        self.assertEqual(eng.resume_exec_argv(), (fake_py, expected_runner))

    # 2. Direct script invocation (including spoofed directory rejection).
    plain_main = types.SimpleNamespace(__spec__=None)
    for argv0, expected in (
        (runner_py, (fake_py, runner_py)),
        ("/tmp/lightflow/__main__.py", (fake_py, runner_py)),
        ("/tmp/evil_lightflow/runner.py", ()),
    ):
      with (
          mock.patch.object(sys, "executable", fake_py),
          mock.patch.dict(sys.modules, {"__main__": plain_main}),
          mock.patch.object(sys, "argv", [argv0, "start"]),
      ):
        self.assertEqual(eng.resume_exec_argv(), expected)

    # 3. Installed console script (direct / PATH) and test-runner exclusions.
    bin_names = (
        ("lightflow.exe",)
        if os.name == "nt"
        else ("lightflow", "lightflow.exe")
    )
    for bin_name in bin_names:
      fake_bin = os.path.join(self.temp_dir, bin_name)
      with open(fake_bin, "w", encoding="utf-8") as bf:
        bf.write("#!/bin/sh\nexit 0\n")
      if os.name == "posix":
        os.chmod(fake_bin, 0o755)
      with (
          mock.patch.dict(sys.modules, {"__main__": plain_main}),
          mock.patch.object(sys, "argv", [fake_bin, "start"]),
      ):
        self.assertEqual(eng.resume_exec_argv(), (os.path.abspath(fake_bin),))
    which_bin = os.path.join(
        self.temp_dir, "lightflow.exe" if os.name == "nt" else "lightflow"
    )
    with (
        mock.patch.dict(sys.modules, {"__main__": plain_main}),
        mock.patch.object(sys, "argv", ["lightflow", "start"]),
        mock.patch.object(shutil, "which", return_value=which_bin),
    ):
      self.assertEqual(eng.resume_exec_argv(), (which_bin,))

    # Windows pip/distlib console-script shim strips `.exe` from sys.argv[0]
    # while `lightflow.exe` exists in Scripts/ (preferred even if an
    # extensionless POSIX shim sits beside it); `.bat`/`.cmd` shims and missing
    # paths fall back safely to the active Python interpreter instead of
    # invoking cmd.exe.
    win_scripts = os.path.join(self.temp_dir, "venv_win", "Scripts")
    os.makedirs(win_scripts, exist_ok=True)
    win_exe = os.path.join(win_scripts, "lightflow.exe")
    with open(win_exe, "w", encoding="utf-8") as wf_exe:
      wf_exe.write("shim")
    stripped_argv0 = os.path.join(win_scripts, "lightflow")
    with (
        mock.patch.object(os, "name", "nt"),
        mock.patch.dict(sys.modules, {"__main__": plain_main}),
        mock.patch.object(sys, "argv", [stripped_argv0, "start"]),
        mock.patch.object(
            shutil, "which", side_effect=AssertionError("should not hit PATH")
        ),
    ):
      self.assertEqual(eng.resume_exec_argv(), (os.path.abspath(win_exe),))
    with open(stripped_argv0, "w", encoding="utf-8") as wf_posix:
      wf_posix.write("#!/bin/sh\n")
    with (
        mock.patch.object(os, "name", "nt"),
        mock.patch.dict(sys.modules, {"__main__": plain_main}),
        mock.patch.object(sys, "argv", [stripped_argv0, "start"]),
    ):
      self.assertEqual(eng.resume_exec_argv(), (os.path.abspath(win_exe),))
    win_bat = os.path.join(self.temp_dir, "bat_scripts", "lightflow.bat")
    os.makedirs(os.path.dirname(win_bat), exist_ok=True)
    with open(win_bat, "w", encoding="utf-8") as wf_bat:
      wf_bat.write("@echo off\n")
    for nt_argv0, which_ret in (
        ("lightflow", win_bat),
        (os.path.join(self.temp_dir, "missing_scripts", "lightflow"), None),
    ):
      with (
          mock.patch.object(os, "name", "nt"),
          mock.patch.object(sys, "executable", fake_py),
          mock.patch.object(engine, "__file__", fake_site_eng),
          mock.patch.dict(sys.modules, {"__main__": plain_main}),
          mock.patch.object(sys, "argv", [nt_argv0, "start"]),
          mock.patch.object(shutil, "which", return_value=which_ret),
          mock.patch.dict(os.environ, {}, clear=False),
      ):
        os.environ.pop("PYTHONPATH", None)
        self.assertEqual(eng.resume_exec_argv(), (fake_py, "-m", "lightflow"))
    for spec_name in ("unittest.__main__", "pytest.__main__"):
      t_main = types.SimpleNamespace(
          __spec__=types.SimpleNamespace(name=spec_name)
      )
      with mock.patch.dict(sys.modules, {"__main__": t_main}):
        self.assertEqual(eng.resume_exec_argv(), ())
    with mock.patch.object(sys, "argv", [None]):
      self.assertEqual(eng.resume_exec_argv(), ())
    if os.name == "posix":
      nonexec_py = os.path.join(self.temp_dir, "python3_nonexec")
      with open(nonexec_py, "w", encoding="utf-8") as pf:
        pf.write("#!/bin/sh\nexit 0\n")
      os.chmod(nonexec_py, 0o644)
      with (
          mock.patch.object(sys, "executable", nonexec_py),
          mock.patch.dict(sys.modules, {"__main__": fake_main}),
          mock.patch.object(sys, "argv", ["lightflow/__main__.py", "start"]),
      ):
        self.assertEqual(eng.resume_exec_argv(), ())

    # 4. continue_exec_argv bounds, empty/NUL rejection, and relative state_dir.
    with mock.patch.object(eng, "resume_exec_argv", return_value=(fake_py,)):
      for lf_path, sd_val, inc_lf, kw in (
          ("/tmp/ok.yaml", None, False, {"max_concurrency": 0}),
          (
              "/tmp/ok.yaml",
              None,
              False,
              {"max_concurrency": engine.MAX_CONCURRENCY_LIMIT + 1},
          ),
          ("/tmp/ok.yaml", None, False, {"max_poll_wait_seconds": -1}),
          ("", None, True, {}),
          ("/tmp/bad\x00.yaml", None, True, {}),
          ("/tmp/ok.yaml", "/tmp/bad\x00sd", False, {}),
      ):
        eng.lightflow_path = lf_path
        eng.cli_state_dir = sd_val
        self.assertEqual(
            lib.state_lib.continue_exec_argv(
                eng, "r1", include_lightflow=inc_lf, **kw
            ),
            [],
        )
      eng.cli_state_dir = "rel_oss_sd"
      self.assertIn(
          f"--state_dir={os.path.abspath('rel_oss_sd')}",
          lib.state_lib.continue_exec_argv(eng, "r1", include_lightflow=False),
      )

  def test_stop_before_python_oss_cli_lifecycle_and_exports(self) -> None:
    sd_root = os.path.join(self.temp_dir, "oss_sbp_state")
    disp_root = os.path.join(self.temp_dir, "oss_sbp_disp")
    calls = {"py": 0, "rb": 0}

    def _act_py(p):
      calls["py"] += 1
      return {"ran": True, "v": p["outputs"]["sub1"]["v"]}, "py ok"

    def _act_rb(unused_p):
      calls["rb"] += 1
      return {"rolled": True}, "rolled"

    self._patch_actions(act_py=_act_py, act_rb=_act_rb)

    # Top-level lightflow package re-exports exit 7 and deferred-rollback types.
    self.assertEqual(lightflow_pkg.EXIT_STOPPED_BEFORE_PYTHON, 7)
    self.assertIs(
        lightflow_pkg.LightflowStoppedBeforePythonError,
        lib.LightflowStoppedBeforePythonError,
    )
    self.assertIs(
        lightflow_pkg.RollbackDeferredError, engine.RollbackDeferredError
    )
    for sym in (
        "EXIT_STOPPED_BEFORE_PYTHON",
        "LightflowStoppedBeforePythonError",
        "RollbackDeferredError",
    ):
      self.assertIn(sym, lightflow_pkg.__all__)

    with mock.patch.dict(os.environ, {"LIGHTFLOW_DISPATCH_DIR": disp_root}):
      # 1. Sequential: exit 7 skips run_if=false, stops before py_real, host
      #    resume runs py_real and dispatches sub2.
      m_seq = self._write_yaml_dag(
          "sbp_oss/seq.yaml",
          "sbp_oss_seq",
          ("act_py",),
          """  - name: sub1
    subagent_action:
      prompt: "'Step 1'"
  - name: py_skip
    run_after: [sub1]
    run_if: "payload.outputs.sub1.v == 999"
    python_action:
      action_id: act_py
  - name: py_real
    run_after: [py_skip]
    trigger_rule: NONE_FAILED
    python_action:
      action_id: act_py
  - name: sub2
    run_after: [py_real]
    subagent_action:
      prompt: "'Step 2'" """,
      )
      d1 = self._run_cli_json(
          [
              "start",
              f"--lightflow={m_seq}",
              "--log_id=oss_sbp_1",
              f"--state_dir={sd_root}",
          ],
          lib.EXIT_DISPATCHED,
      )["dispatched"]
      with open(d1["manifest_path"], "rb") as mf:
        expected_sha = hashlib.sha256(mf.read()).hexdigest()
      self.assertEqual(d1["manifest_sha256"], expected_sha)

      self._write_receipt(d1, "sub1", output={"v": 42})
      d2 = self._run_cli_json(
          [
              "resume",
              "--log_id=oss_sbp_1",
              f"--state_dir={sd_root}",
              "--stop_before_python",
          ],
          lib.EXIT_STOPPED_BEFORE_PYTHON,
      )
      self.assertEqual(d2["state"], "STOPPED_BEFORE_PYTHON")
      self.assertEqual(d2["exit_code"], 7)
      self.assertIsNone(d2["error"])
      self.assertEqual(d2["next_python_stages"], ["py_real"])
      self.assertEqual(d2["stages"]["py_skip"], "SKIPPED")
      self.assertEqual(d2["stages"]["py_real"], "NOT_STARTED")
      self.assertEqual(calls["py"], 0)

      d3 = self._run_cli_json(
          ["resume", "--log_id=oss_sbp_1", f"--state_dir={sd_root}"],
          lib.EXIT_DISPATCHED,
      )
      self.assertEqual(calls["py"], 1)
      self.assertEqual(d3["dispatched"]["stages"], ["sub2"])

      # 2. Rollback deferral via --stop-before-python hyphenated flag.
      m_rb = self._write_yaml_dag(
          "sbp_oss/rb.yaml",
          "sbp_oss_rb",
          ("act_rb",),
          """  - name: sub_rb
    subagent_action:
      prompt: "'Work'"
    rollback_action:
      action_id: act_rb """,
      )
      rb_disp = self._run_cli_json(
          [
              "start",
              f"--lightflow={m_rb}",
              "--log_id=oss_sbp_rb",
              f"--state_dir={sd_root}",
          ],
          6,
      )["dispatched"]
      self._write_receipt(
          rb_disp, "sub_rb", status="FAILED", error="failed in sandbox"
      )
      rb_sbp = self._run_cli_json(
          [
              "resume",
              "--log_id=oss_sbp_rb",
              f"--state_dir={sd_root}",
              "--stop-before-python",
          ],
          7,
      )
      self.assertEqual(rb_sbp["next_python_stages"], ["sub_rb"])
      self.assertEqual(calls["rb"], 0)
      self._run_cli_json(
          ["resume", "--log_id=oss_sbp_rb", f"--state_dir={sd_root}"], 1
      )
      self.assertEqual(calls["rb"], 1)

      # 3. Deferred Python alongside PAUSED gate advances on host resume.
      m_par = self._write_yaml_dag(
          "sbp_oss/par.yaml",
          "sbp_oss_par",
          ("act_py",),
          """  - name: sub1
    subagent_action:
      prompt: "'Seed'"
  - name: py_b
    run_after: [sub1]
    python_action:
      action_id: act_py
  - name: gate_b
    run_after: [sub1]
    operator_action:
      instructions: "'Approve?'" """,
          max_concurrency=2,
      )
      p0_disp = self._run_cli_json(
          [
              "start",
              f"--lightflow={m_par}",
              "--log_id=oss_sbp_par",
              f"--state_dir={sd_root}",
          ],
          6,
      )["dispatched"]
      self._write_receipt(p0_disp, "sub1", output={"v": 3})
      py_before = calls["py"]
      self._run_cli_json(
          [
              "resume",
              "--log_id=oss_sbp_par",
              f"--state_dir={sd_root}",
              "--stop_before_python",
          ],
          7,
      )
      self.assertEqual(calls["py"], py_before)
      self._run_cli_json(
          ["resume", "--log_id=oss_sbp_par", f"--state_dir={sd_root}"], 2
      )
      self.assertEqual(calls["py"], py_before + 1)

      # 4. In-process subagent_executor defers rollback with zero stamps.
      wf_inproc = schema.Lightflow.from_dict({
          "name": "oss_inproc_sbp",
          "actions": [{"id": "rb", "python_import": "act_rb"}],
          "stages": [{
              "name": "s_rb",
              "subagent_action": {"prompt": "'Go'"},
              "rollback_action": {"action_id": "rb"},
          }],
      })
      rb_before = calls["rb"]
      eng_ip = engine.LightflowEngine(
          wf_inproc,
          subagent_executor=lambda _r: (_ for _ in ()).throw(
              RuntimeError("boom")
          ),
      )
      pp_ip = schema.Passport()
      with contextlib.redirect_stdout(io.StringIO()):
        eng_ip.execute(pp_ip, stop_before_python=True)
      self.assertEqual(calls["rb"], rb_before)
      self.assertEqual(eng_ip.stopped_before_python_stages, ("s_rb",))
      self.assertEqual(pp_ip.stamps, [])

  def test_stop_before_python_oss_mixed_failures_and_orphan_cleanup(
      self,
  ) -> None:
    sd_root = os.path.join(self.temp_dir, "oss_sbp_mix_state")
    disp_root = os.path.join(self.temp_dir, "oss_sbp_mix_disp")
    calls = {"rb": 0}

    def _act_rb(unused_p):
      calls["rb"] += 1
      return {"rolled": True}, "rolled"

    self._patch_actions(act_rb=_act_rb)

    with mock.patch.dict(os.environ, {"LIGHTFLOW_DISPATCH_DIR": disp_root}):
      # 1. Prior FAILED subagent + DISPATCHED rollback sibling exits 7 across
      #    bare resume, --redispatch, and --stage.
      m_prior = self._write_yaml_dag(
          "sbp_oss/prior_failed_rb.yaml",
          "sbp_oss_prior_failed_rb",
          ("act_rb",),
          """  - name: sub_a
    subagent_action:
      prompt: "'A'"
  - name: sub_b
    subagent_action:
      prompt: "'B'"
    rollback_action:
      action_id: act_rb """,
          max_concurrency=2,
      )
      d_prior = self._run_cli_json(
          [
              "start",
              f"--lightflow={m_prior}",
              "--log_id=oss_prior_failed_rb",
              f"--state_dir={sd_root}",
          ],
          6,
      )["dispatched"]
      self._run_cli_json(
          [
              "resume",
              "--log_id=oss_prior_failed_rb",
              f"--state_dir={sd_root}",
              "--stage=sub_a",
              "--status=FAILED",
              "--error=a_broke",
          ],
          1,
      )
      self._write_receipt(d_prior, "sub_b", status="FAILED", error="b_broke")
      for extra in ([], ["--stage=sub_a", "--redispatch"], ["--stage=sub_b"]):
        chk = self._run_cli_json(
            [
                "resume",
                "--log_id=oss_prior_failed_rb",
                f"--state_dir={sd_root}",
                "--stop_before_python",
                *extra,
            ],
            7,
        )
        self.assertEqual(chk["next_python_stages"], ["sub_b"])
        self.assertEqual(calls["rb"], 0)

      # 2. Missing protected baseline alongside completed sibling commits no
      #    orphan stamp or pre-rollback snapshot for downstream sub_next.
      guarded = os.path.join(self.temp_dir, "oss_guarded_orphan.txt")
      with open(guarded, "w", encoding="utf-8") as gf:
        gf.write("before_rollback")
      m_orphan = self._write_yaml_dag(
          "sbp_oss/missing_baseline_orphan.yaml",
          "oss_missing_baseline_orphan",
          ("act_rb",),
          f"""  - name: sub_rb
    subagent_action:
      prompt: "'RB'"
    protected_paths:
      - {json.dumps(guarded)}
    rollback_action:
      action_id: act_rb
  - name: sub_done
    subagent_action:
      prompt: "'Done'"
  - name: sub_next
    run_after: [sub_done]
    subagent_action:
      prompt: "'Next'"
    protected_paths:
      - {json.dumps(guarded)}""",
          max_concurrency=2,
      )
      d_orphan = self._run_cli_json(
          [
              "start",
              f"--lightflow={m_orphan}",
              "--log_id=oss_missing_baseline_orphan",
              f"--state_dir={sd_root}",
          ],
          6,
      )["dispatched"]
      pm_orphan = lib.PassportManager(
          "oss_missing_baseline_orphan", state_root=sd_root
      )
      pp_orphan = pm_orphan.load_passport()
      assert pp_orphan is not None
      del pp_orphan.protected_path_snapshots["sub_rb"]
      pm_orphan.save_passport(pp_orphan)
      self._write_receipt(d_orphan, "sub_done", output={"ok": True})
      orphan_res = self._run_cli_json(
          [
              "resume",
              "--log_id=oss_missing_baseline_orphan",
              f"--state_dir={sd_root}",
              "--stop_before_python",
          ],
          7,
      )
      self.assertIn("sub_rb", orphan_res["next_python_stages"])
      pp_orphan_after = pm_orphan.load_passport()
      assert pp_orphan_after is not None
      latest_orphan = engine.latest_stamps_by_stage(pp_orphan_after.stamps)
      self.assertNotIn("sub_next", latest_orphan)
      self.assertNotIn("sub_next", pp_orphan_after.protected_path_snapshots)

      # 3. execute_stage() honors & preserves runner.stop_before_python,
      #    discards stray PENDING on direct RollbackDeferredError, and avoids
      #    false SubagentDispatchSuspended on sibling rollback deferral.
      wf_es = schema.Lightflow.from_dict({
          "name": "oss_es_sbp",
          "actions": [{"id": "rb", "python_import": "act_rb"}],
          "stages": [{"name": "py_s", "python_action": {"action_id": "rb"}}],
      })
      eng_es = engine.LightflowEngine(wf_es)
      eng_es.stop_before_python = True
      pp_es = schema.Passport()
      with contextlib.redirect_stdout(io.StringIO()):
        eng_es.execute_stage("py_s", pp_es)
      self.assertTrue(eng_es.stop_before_python)
      self.assertEqual(eng_es.stopped_before_python_stages, ("py_s",))
      self.assertEqual(calls["rb"], 0)

      wf_es_ip = schema.Lightflow.from_dict({
          "name": "oss_es_inproc_rb",
          "actions": [{"id": "rb", "python_import": "act_rb"}],
          "stages": [{
              "name": "s_rb",
              "subagent_action": {"prompt": "'Go'"},
              "rollback_action": {"action_id": "rb"},
          }],
      })
      eng_es_ip = engine.LightflowEngine(
          wf_es_ip,
          subagent_executor=lambda _r: (_ for _ in ()).throw(
              RuntimeError("boom")
          ),
      )
      pp_es_ip = schema.Passport()
      with contextlib.redirect_stdout(io.StringIO()):
        eng_es_ip.execute_stage("s_rb", pp_es_ip, stop_before_python=True)
      self.assertEqual(pp_es_ip.stamps, [])
      self.assertEqual(eng_es_ip.deferred_rollback_stages, ("s_rb",))
      self.assertEqual(calls["rb"], 0)

      wf_es_sib = schema.Lightflow.from_dict({
          "name": "oss_es_sib_rb",
          "max_concurrency": 2,
          "strict_expressions": True,
          "actions": [{"id": "rb", "python_import": "act_rb"}],
          "stages": [
              {
                  "name": "sub_rb",
                  "subagent_action": {"prompt": "'RB'"},
                  "protected_paths": [guarded],
                  "rollback_action": {"action_id": "rb"},
              },
              {"name": "sub_new", "subagent_action": {"prompt": "'New'"}},
          ],
      })
      eng_es_sib = engine.LightflowEngine(wf_es_sib)
      eng_es_sib.compile()
      pp_es_sib = schema.Passport()
      st_disp = engine.add_stamp(
          pp_es_sib,
          "sub_rb",
          schema.StampStatus.PENDING,
          "dispatched",
          reason=schema.StampReason.SUBAGENT_DISPATCH,
      )
      st_disp.dispatch_id = "d0001_aabbccddeeff"
      with contextlib.redirect_stdout(io.StringIO()):
        eng_es_sib.execute_stage("sub_new", pp_es_sib, stop_before_python=True)
      self.assertEqual(eng_es_sib.deferred_rollback_stages, ("sub_rb",))
      self.assertNotIn(
          "sub_new", engine.latest_stamps_by_stage(pp_es_sib.stamps)
      )
      self.assertEqual(calls["rb"], 0)

      # 4. Explicit --stage=<failed_py> --stop_before_python alongside an
      #    unrelated FAILED stage does not re-arm the Python stage on disk.
      def _act_fail(unused_p):
        raise RuntimeError("py fail")

      self._patch_actions(act_rb=_act_rb, act_fail=_act_fail)
      m_py_other = self._write_yaml_dag(
          "sbp_oss/py_and_other.yaml",
          "oss_py_and_other",
          ("act_fail",),
          """  - name: py_bad
    python_action:
      action_id: act_fail
  - name: other_bad
    subagent_action:
      prompt: "'Other'"
      max_repairs: 1 """,
          max_concurrency=2,
      )
      self._run_cli_json(
          [
              "start",
              f"--lightflow={m_py_other}",
              "--log_id=oss_py_other",
              f"--state_dir={sd_root}",
          ],
          1,
      )
      pm_po = lib.PassportManager("oss_py_other", state_root=sd_root)
      # DISPATCHED and queued REPAIR siblings must not exit 7 prematurely.
      self._run_cli_json(
          [
              "resume",
              "--log_id=oss_py_other",
              f"--state_dir={sd_root}",
              "--stage=py_bad",
              "--stop_before_python",
          ],
          1,
      )
      pp_po_rep = pm_po.load_passport()
      assert pp_po_rep is not None
      rep_st = engine.add_stamp(
          pp_po_rep,
          "other_bad",
          schema.StampStatus.PENDING,
          "Repair 1/1 queued",
          reason=schema.StampReason.SUBAGENT_REPAIR,
      )
      rep_st.instructions = "Schema failed"
      pm_po.save_passport(pp_po_rep)
      self._run_cli_json(
          [
              "resume",
              "--log_id=oss_py_other",
              f"--state_dir={sd_root}",
              "--stage=py_bad",
              "--stop_before_python",
          ],
          1,
      )
      pp_po_disp = pm_po.load_passport()
      assert pp_po_disp is not None
      self.assertTrue(
          engine.is_subagent_dispatch_stamp(
              engine.latest_stamps_by_stage(pp_po_disp.stamps)["other_bad"]
          )
      )
      self._run_cli_json(
          [
              "resume",
              "--log_id=oss_py_other",
              f"--state_dir={sd_root}",
              "--stage=other_bad",
              "--status=FAILED",
              "--error=other",
          ],
          1,
      )
      pp_po_before = pm_po.load_passport()
      assert pp_po_before is not None
      stamps_before_po = len(pp_po_before.stamps)
      self._run_cli_json(
          [
              "resume",
              "--log_id=oss_py_other",
              f"--state_dir={sd_root}",
              "--stage=py_bad",
              "--stop_before_python",
          ],
          1,
      )
      pp_po_after = pm_po.load_passport()
      assert pp_po_after is not None
      self.assertEqual(len(pp_po_after.stamps), stamps_before_po)
      self.assertEqual(
          engine.latest_stamps_by_stage(pp_po_after.stamps)["py_bad"].status,
          schema.StampStatus.FAILED,
      )

  def test_auto_chain_e2e_oss_multi_hop_repairs_loops_and_subprocess(
      self,
  ) -> None:
    sd_root = os.path.join(self.temp_dir, "oss_chain_sd")
    disp_root = os.path.join(self.temp_dir, "oss_chain_disp")
    os.makedirs(sd_root, mode=0o700)
    os.makedirs(disp_root, mode=0o700)
    fake_bin = os.path.join(self.temp_dir, "fake_oss_lf")
    with open(fake_bin, "w", encoding="utf-8") as bf:
      bf.write("#!/bin/sh\nexit 0\n")
    if os.name == "posix":
      os.chmod(fake_bin, 0o755)

    calls = {"py": 0}

    def _act_py(p: dict[str, Any]):
      calls["py"] += 1
      return {"doubled": p["outputs"]["sub1"]["v"] * 2}, "py ok"

    self._patch_actions(act_py=_act_py)

    class _FakeHandle:
      """Minimal awaitable agent handle for runner template tests."""

      def __init__(self, res: Any, cid: str):
        self._res = res
        self.conversation_id = cid

      def __await__(self):
        async def _go():
          if isinstance(self._res, BaseException):
            raise self._res
          return self._res

        return _go().__await__()

    def _run_generated_in_process(
        script_path: str,
        agent_fn: Any,
        *,
        offline: bool = True,
        extra_env: dict[str, str] | None = None,
    ) -> tuple[list[str], list[list[str]]]:
      with open(script_path, "r", encoding="utf-8") as sf:
        gen_src = sf.read()
      logs: list[str] = []
      spawned_cmds: list[list[str]] = []

      class _FakeAsyncProc:
        """Minimal async subprocess stub for in-process chaining tests."""

        def __init__(self, rc: int, out_bytes: bytes, err_bytes: bytes):
          self.returncode = rc
          self._out = out_bytes
          self._err = err_bytes

        async def communicate(self):
          return self._out, self._err

        def kill(self):
          pass

        async def wait(self):
          return self.returncode

      async def _fake_create_subprocess_exec(*cmd, **kwargs):
        spawned_cmds.append(list(cmd))
        child_env = dict(kwargs.get("env") or {})
        out_buf = io.StringIO()
        err_buf = io.StringIO()
        with (
            mock.patch.dict(os.environ, child_env, clear=True),
            mock.patch.object(
                engine.LightflowEngine,
                "resume_exec_argv",
                return_value=(fake_bin,),
            ),
            contextlib.redirect_stdout(out_buf),
            contextlib.redirect_stderr(err_buf),
        ):
          try:
            runner_mod.run_cli(list(cmd[1:]))
            rc = 0
          except SystemExit as se:
            rc = int(se.code) if isinstance(se.code, int) else 1
        return _FakeAsyncProc(
            rc,
            out_buf.getvalue().encode("utf-8"),
            err_buf.getvalue().encode("utf-8"),
        )

      indented = "\n".join(f"  {line}" for line in gen_src.splitlines())
      wrapped = f"async def _entry():\n{indented}\n"
      ns: dict[str, Any] = {
          "log": logs.append,
          "phase": lambda _n: contextlib.nullcontext(),
          "agent": lambda **kw: _FakeHandle(agent_fn(kw), "cid-oss"),
          "CONVERSATION_ID": "conv-oss-99",
          "with_budget": lambda aw, max_seconds=None, max_tokens=None: aw,
          "BudgetExceeded": TimeoutError,
      }
      env_patch = {"LIGHTFLOW_DISPATCH_DIR": disp_root, **(extra_env or {})}
      with (
          mock.patch.dict(os.environ, env_patch, clear=False),
          mock.patch.object(
              asyncio,
              "create_subprocess_exec",
              side_effect=_fake_create_subprocess_exec,
          ),
      ):
        if "LIGHTFLOW_CHAIN_PYTHON" not in env_patch:
          os.environ.pop("LIGHTFLOW_CHAIN_PYTHON", None)
        if "LIGHTFLOW_NO_CHAIN" not in env_patch:
          os.environ.pop("LIGHTFLOW_NO_CHAIN", None)
        orig_exists = os.path.exists
        with mock.patch.object(
            os.path,
            "exists",
            side_effect=lambda path: offline
            if path == "/.sandbox"
            else orig_exists(path),
        ):
          exec(compile(wrapped, script_path, "exec"), ns)  # pylint: disable=exec-used
          asyncio.run(ns["_entry"]())
      return logs, spawned_cmds

    m_chain = self._write(
        "oss_chain/two_hop.yaml",
        """
name: oss_two_hop_chain
stages:
  - name: sub1
    subagent_action:
      prompt_template: "Step 1"
      json_schema:
        type: object
        required: [note]
        properties:
          note:
            type: string
  - name: sub2
    run_after: [sub1]
    subagent_action:
      prompt_template: "Step 2 ${payload.outputs.sub1.note}"
      json_schema:
        type: object
        required: [done]
        properties:
          done:
            type: boolean
""",
    )
    m_py = self._write_yaml_dag(
        "oss_chain/py_mid.yaml",
        "oss_chain_py_mid",
        ("act_py",),
        """  - name: sub1
    subagent_action:
      prompt_template: "S1"
  - name: py1
    run_after: [sub1]
    python_action:
      action_id: act_py
  - name: sub2
    run_after: [py1]
    subagent_action:
      prompt_template: "S2 ${payload.outputs.py1.doubled}" """,
    )

    def _start_script(manifest: str, log_id: str) -> str:
      return self._run_cli_json(
          [
              "start",
              f"--lightflow={manifest}",
              f"--log_id={log_id}",
              f"--state_dir={sd_root}",
          ],
          6,
      )["dispatched"]["runner_script_path"]

    with (
        mock.patch.dict(os.environ, {"LIGHTFLOW_DISPATCH_DIR": disp_root}),
        mock.patch.object(
            engine.LightflowEngine,
            "resume_exec_argv",
            return_value=(fake_bin,),
        ),
    ):
      logs1, cmds1 = _run_generated_in_process(
          _start_script(m_chain, "oss_ch_2hop"),
          lambda kw: {"note": "hello"}
          if kw["role"] == "sub1"
          else {"done": True},
      )
      self.assertIn(
          "Lightflow completed successfully after 2 dispatch batch(es)!",
          "\n".join(logs1),
      )
      self.assertEqual(len(cmds1), 2)

      # Offline stop at exit 7 before py1 vs LIGHTFLOW_CHAIN_PYTHON=1.
      logs_off, _ = _run_generated_in_process(
          _start_script(m_py, "oss_ch_py_off"),
          lambda _kw: {"v": 9},
          offline=True,
      )
      self.assertEqual(calls["py"], 0)
      self.assertIn(
          "before Python/polling/rollback stage(s): py1", "\n".join(logs_off)
      )

      logs_on, _ = _run_generated_in_process(
          _start_script(m_py, "oss_ch_py_on"),
          lambda kw: {"v": 9} if kw["role"] == "sub1" else {"ok": True},
          offline=True,
          extra_env={"LIGHTFLOW_CHAIN_PYTHON": "1"},
      )
      self.assertEqual(calls["py"], 1)
      self.assertIn(
          "completed successfully after 2 dispatch batch(es)",
          "\n".join(logs_on),
      )

      # OSS max_repairs + repeat_until auto-chaining in one run_workflow call.
      m_rep_lp = self._write(
          "oss_chain/rep_loop.yaml",
          """
name: oss_chain_rep_loop
stages:
  - name: lp
    repeat_until:
      max_iterations: 2
      until: "payload.outputs.rev.done == true"
      stages:
        - name: rev
          subagent_action:
            role_template: "Pass ${loop.index}"
            prompt_template: "Pass ${loop.index}"
            max_repairs: 1
            json_schema:
              type: object
              required: [done]
              properties:
                done:
                  type: boolean
""",
      )
      rl_step = {"n": 0}

      def _rl_agent(unused_kw):
        rl_step["n"] += 1
        return {"bad": 1} if rl_step["n"] == 1 else {"done": rl_step["n"] >= 3}

      logs_rl, _ = _run_generated_in_process(
          _start_script(m_rep_lp, "oss_ch_rl"), _rl_agent
      )
      self.assertEqual(rl_step["n"], 3)
      self.assertIn(
          "completed successfully after 3 dispatch batch(es)",
          "\n".join(logs_rl),
      )

    # Default-path TMPDIR drift + stray LIGHTFLOW_DISPATCH_DIR isolation test.
    host_tmp = os.path.join(self.temp_dir, "host_tmp")
    sandbox_tmp = os.path.join(self.temp_dir, "sandbox_tmp")
    stray_disp = os.path.join(self.temp_dir, "stray_disp")
    for d in (host_tmp, sandbox_tmp, stray_disp):
      os.makedirs(d, mode=0o700)
    with (
        mock.patch.dict(os.environ, {}, clear=False),
        mock.patch.object(tempfile, "gettempdir", return_value=host_tmp),
        mock.patch.object(
            engine.LightflowEngine,
            "resume_exec_argv",
            return_value=(fake_bin,),
        ),
    ):
      os.environ.pop("LIGHTFLOW_DISPATCH_DIR", None)
      def_script = _start_script(m_chain, "oss_ch_tmpdir_drift")
    with mock.patch.object(tempfile, "gettempdir", return_value=sandbox_tmp):
      logs_drift, _ = _run_generated_in_process(
          def_script,
          lambda kw: {"note": "drifted"}
          if kw["role"] == "sub1"
          else {"done": True},
          extra_env={"LIGHTFLOW_DISPATCH_DIR": stray_disp},
      )
    self.assertIn(
        "Lightflow completed successfully after 2 dispatch batch(es)!",
        "\n".join(logs_drift),
    )

    # Real OS subprocess test (Linux, macOS, Windows standalone Python).
    runner_py = os.path.abspath(
        os.path.join(os.path.dirname(engine.__file__), "runner.py")
    )
    if (
        sys.executable
        and os.path.isfile(sys.executable)
        and os.path.isfile(runner_py)
    ):
      with (
          mock.patch.dict(os.environ, {"LIGHTFLOW_DISPATCH_DIR": disp_root}),
          mock.patch.object(
              engine.LightflowEngine,
              "resume_exec_argv",
              return_value=(sys.executable, runner_py),
          ),
      ):
        os.environ.pop("LIGHTFLOW_NO_CHAIN", None)
        os.environ.pop("LIGHTFLOW_CHAIN_PYTHON", None)
        real_script = _start_script(m_chain, "oss_ch_real_subproc")
        with open(real_script, "r", encoding="utf-8") as rsf:
          real_src = rsf.read()
        real_logs: list[str] = []
        indented = "\n".join(f"  {line}" for line in real_src.splitlines())
        ns_real: dict[str, Any] = {
            "log": real_logs.append,
            "phase": lambda _n: contextlib.nullcontext(),
            "agent": lambda **kw: _FakeHandle(
                {"note": "real_os"} if kw["role"] == "sub1" else {"done": True},
                "cid-real",
            ),
            "CONVERSATION_ID": "conv-real-os",
            "with_budget": lambda aw, max_seconds=None, max_tokens=None: aw,
            "BudgetExceeded": TimeoutError,
        }
        exec(compile(f"async def _entry():\n{indented}\n", real_script, "exec"), ns_real)  # pylint: disable=exec-used
        asyncio.run(ns_real["_entry"]())
        self.assertIn(
            "Lightflow completed successfully after 2 dispatch batch(es)!",
            "\n".join(real_logs),
        )
        pp_real = lib.PassportManager(
            "oss_ch_real_subproc", state_root=sd_root
        ).load_passport()
        assert pp_real is not None
        self.assertEqual(pp_real.payload["outputs"]["sub2"], {"done": True})

  def test_dogfood_v0910_preflight_dispatch_bom_payload_and_verbose_failed(
      self,
  ) -> None:
    self.assertEqual(
        lib.state_lib.parse_payload_arg('\ufeff{"ok": true}'), {"ok": True}
    )
    with self.assertRaises(ValueError):
      lib.state_lib.parse_payload_arg('\ufeff\ufeff{"ok": true}')

    ran = {"stage1": 0}
    wf_dir = os.path.join(self.temp_dir, "preflight_oss")
    os.makedirs(wf_dir, exist_ok=True)
    with open(
        os.path.join(wf_dir, "pf_actions.py"), "w", encoding="utf-8"
    ) as af:
      af.write("def act(p):\n  return {'ran': True}\n")
    manifest = os.path.join(wf_dir, "lightflow.yaml")
    with open(manifest, "w", encoding="utf-8") as mf:
      mf.write(
          "name: preflight_wf\n"
          "actions:\n"
          "  - id: a1\n"
          "    python_import: pf_actions.act\n"
          "stages:\n"
          "  - name: s1\n"
          "    python_action:\n"
          "      action_id: a1\n"
          "  - name: s2\n"
          "    run_after: [s1]\n"
          "    subagent_action:\n"
          "      prompt_template: 'Review'\n"
      )
    cli = lib.LightflowRunnerCLI()
    sd_root = os.path.join(self.temp_dir, "preflight_sd")
    with (
        mock.patch.dict(
            os.environ, {"LIGHTFLOW_DISPATCH_DIR": "/tmp/bad\ndisp"}
        ),
        mock.patch.object(
            engine.LightflowEngine,
            "execute",
            side_effect=lambda *a, **kw: ran.__setitem__("stage1", 1),
        ),
    ):
      with self.assertRaisesRegex(engine.EngineError, "control characters"):
        cli.start(lightflow=manifest, log_id="preflight_bad", state_dir=sd_root)
    self.assertEqual(ran["stage1"], 0)
    bad_file = os.path.join(self.temp_dir, "not_a_dir")
    with open(bad_file, "w", encoding="utf-8") as bf:
      bf.write("x")
    with (
        mock.patch.dict(os.environ, {"LIGHTFLOW_DISPATCH_DIR": bad_file}),
        mock.patch.object(
            engine.LightflowEngine,
            "execute",
            side_effect=lambda *a, **kw: ran.__setitem__("stage1", 1),
        ),
    ):
      with self.assertRaisesRegex(
          engine.EngineError, "regular non-symlink directory"
      ):
        cli.start(
            lightflow=manifest, log_id="preflight_file", state_dir=sd_root
        )
    self.assertEqual(ran["stage1"], 0)

    pm = lib.PassportManager("verbose_dedup", state_root=sd_root)
    pp = schema.Passport(lightflow_name="preflight_wf", lightflow_path=manifest)
    s1 = pp.stamps.add()
    s1.stage_name = "s1"
    s1.status = schema.StampStatus.FAILED
    s1.message = "root boom"
    s2 = pp.stamps.add()
    s2.stage_name = "s2"
    s2.status = schema.StampStatus.FAILED
    s2.message = engine.UPSTREAM_FAILED_MESSAGE
    pm.save_passport(pp)
    vbuf = io.StringIO()
    with contextlib.redirect_stdout(vbuf):
      with self.assertRaises(lib.LightflowRunFailedError):
        cli.status(log_id="verbose_dedup", state_dir=sd_root, verbose=True)
    self.assertIn(
        "Stage 's2' -> Failed: Upstream dependency failed.", vbuf.getvalue()
    )
    self.assertNotIn("Failed: Failed:", vbuf.getvalue())


if __name__ == "__main__":
  unittest.main()
