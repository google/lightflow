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

"""Tests for OSS dry_run, post-conditions, effects, JSON, and UX."""

from __future__ import annotations

# pylint: disable=g-import-not-at-top,g-bad-import-order,missing-function-docstring,protected-access,unused-argument

import contextlib
import io
import json
import os
import re
import shutil
import subprocess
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


class DryRunAndUxCliTest(_cli_test_base.ParallelCliTestBase):
  """Tests for OSS dry_run, post-conditions, effects, JSON, and UX."""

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

  def test_unknown_payload_file_flag_reports_payload_file_not_payload(
      self,
  ) -> None:
    """Passing --payload_file to a verb that lacks it must name --payload_file."""
    wrapper = runner_mod.CliWrapper(lib.LightflowRunnerCLI())
    with self.assertRaisesRegex(
        ValueError, r"Unknown flag '--payload_file' for 'status'"
    ):
      runner_mod._dispatch_argv(  # pylint: disable=protected-access
          wrapper, ["status", "--log_id=x", "--payload_file=p.json"]
      )

  def test_resume_note_approved_phrasing_and_polling_mermaid_label(
      self,
  ) -> None:
    no_approved_schema = {
        "type": "object",
        "properties": {"ticket": {"type": "string"}},
        "required": ["ticket"],
    }
    note = engine.compiler_lib.resume_note(no_approved_schema)
    self.assertIn("--resolution=APPROVE approves the gate;", note)
    self.assertNotIn("approved=true", note)
    self.assertIn(
        "records approved=true for you;", engine.compiler_lib.resume_note("")
    )

    manifest = self._write(
        "poll_mermaid/lightflow.yaml",
        """
name: poll_mermaid
actions:
  tick: m.tick
stages:
  - name: wait_s
    polling_policy:
      poll_tick_action:
        action_id: tick
      condition: "true"
""",
    )
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
      lib.LightflowRunnerCLI().render(lightflow=manifest)
    self.assertIn("(polling_policy: tick)", buf.getvalue())


if __name__ == "__main__":
  unittest.main()
