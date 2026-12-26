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

"""Tests for OSS protected_paths, program_digests, and examples."""

from __future__ import annotations

# pylint: disable=g-import-not-at-top,g-bad-import-order,missing-function-docstring,protected-access,unused-argument

import contextlib
import io
import json
import os
import sys
import tempfile
import unittest
from unittest import mock

_TESTS_DIR = os.path.dirname(os.path.abspath(__file__))
_OSS_ROOT = os.path.abspath(os.path.join(_TESTS_DIR, ".."))
if _OSS_ROOT not in sys.path:
  sys.path.insert(0, _OSS_ROOT)
if _TESTS_DIR not in sys.path:
  sys.path.insert(0, _TESTS_DIR)

try:
  from ..examples.hn_digest import actions as hn_actions
  from ..examples.pypi_upgrade_guard import actions as pypi_actions
  from ..examples.quarterly_revenue_brief import actions as qrb_actions
  from ..examples.usgs_seismic_alert import actions as usgs_actions
  from ..lightflow import engine
  from ..lightflow import lib
  from ..lightflow import schema
  from . import _cli_test_base
except (ImportError, ValueError):
  from examples.hn_digest import actions as hn_actions  # pyrefly: ignore[missing-import]
  from examples.pypi_upgrade_guard import actions as pypi_actions  # pyrefly: ignore[missing-import]
  from examples.quarterly_revenue_brief import actions as qrb_actions  # pyrefly: ignore[missing-import]
  from examples.usgs_seismic_alert import actions as usgs_actions  # pyrefly: ignore[missing-import]
  from lightflow import engine  # pyrefly: ignore[missing-import]
  from lightflow import lib  # pyrefly: ignore[missing-import]
  from lightflow import schema  # pyrefly: ignore[missing-import]
  import _cli_test_base  # pyrefly: ignore[missing-import]


class IntegrityAndExamplesCliTest(_cli_test_base.ParallelCliTestBase):
  """Tests for OSS protected_paths, program_digests, and examples."""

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


if __name__ == "__main__":
  unittest.main()
