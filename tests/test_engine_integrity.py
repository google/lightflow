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

"""Tests for OSS protected_paths, program_digests, and security."""

from __future__ import annotations

# pylint: disable=g-import-not-at-top,g-bad-import-order,missing-function-docstring,protected-access,unused-argument

import contextlib
import io
import os
import sys
import tempfile
import types
import unittest
from unittest import mock

_TESTS_DIR = os.path.dirname(os.path.abspath(__file__))
_OSS_ROOT = os.path.abspath(os.path.join(_TESTS_DIR, ".."))
if _OSS_ROOT not in sys.path:
  sys.path.insert(0, _OSS_ROOT)
if _TESTS_DIR not in sys.path:
  sys.path.insert(0, _TESTS_DIR)

try:
  from ..lightflow import engine
  from ..lightflow import schema
  from . import _cli_test_base
except (ImportError, ValueError):
  from lightflow import engine  # pyrefly: ignore[missing-import]
  from lightflow import schema  # pyrefly: ignore[missing-import]
  import _cli_test_base  # pyrefly: ignore[missing-import]

_try_symlink = _cli_test_base.try_symlink


class IntegrityEngineTest(unittest.TestCase):
  """Tests for OSS protected_paths, program_digests, and security."""

  def test_protected_paths_yaml_stdlib_and_engine(self):
    yaml_text = """
name: oss_prot
protected_paths:
  - locked.txt
stages:
  - name: review
    protected_paths:
      - extra.txt
    post_condition: "payload.outputs.review.ok == true"
    subagent_action:
      prompt: "'Review'"
      max_repairs: 2
"""
    wf_y = schema.parse_lightflow_text(yaml_text)
    self.assertEqual(wf_y.protected_paths, ["locked.txt"])
    self.assertEqual(wf_y.stages[0].protected_paths, ["extra.txt"])
    with mock.patch.object(schema, "yaml", None):
      wf_fb = schema.parse_lightflow_text(yaml_text)
    self.assertEqual(wf_fb.protected_paths, ["locked.txt"])
    self.assertEqual(wf_fb.stages[0].protected_paths, ["extra.txt"])

    # Passport.from_dict accepts both snake_case and camelCase snapshot maps.
    pp_camel = schema.Passport.from_dict(
        {"protectedPathSnapshots": {"review": '{"locked.txt":"file:abc"}'}}
    )
    self.assertEqual(
        pp_camel.protected_path_snapshots["review"], '{"locked.txt":"file:abc"}'
    )
    pp_rt = schema.Passport.from_dict(pp_camel.to_dict())
    self.assertEqual(
        pp_rt.protected_path_snapshots, pp_camel.protected_path_snapshots
    )
    # Corrupt non-dict or non-string protected_path_snapshots raises ValueError.
    for bad_pp in (
        {"protected_path_snapshots": "not-a-dict"},
        {"protected_path_snapshots": []},
        {"protected_path_snapshots": {"review": 123}},
        {"protectedPathSnapshots": {"review": None}},
    ):
      with self.assertRaisesRegex(ValueError, "protected_path_snapshots"):
        schema.Passport.from_dict(bad_pp)

    # Textproto parser handles repeated protected_paths at workflow and stage.
    tp_text = """
name: "tp_prot"
protected_paths: "a.txt"
protected_paths: "b.txt"
stages {
  name: "sa"
  protected_paths: "c.txt"
  subagent_action { prompt: "'Go'" }
}
"""
    wf_tp = schema.parse_lightflow_text(tp_text, fmt="textproto")
    self.assertEqual(wf_tp.protected_paths, ["a.txt", "b.txt"])
    self.assertEqual(wf_tp.stages[0].protected_paths, ["c.txt"])

    with tempfile.TemporaryDirectory() as tmp:
      manifest_p = os.path.join(tmp, "lightflow.yaml")
      locked = os.path.join(tmp, "locked.txt")
      with open(locked, "w", encoding="utf-8") as f:
        f.write("v1")
      root_ln = os.path.join(tmp, "root_ln")
      if _try_symlink(os.path.abspath(os.sep), root_ln):
        with self.assertRaisesRegex(engine.EngineError, "filesystem root"):
          engine.integrity.resolve_protected_path("root_ln", base_dir=tmp)

      # Tamper during in-process subagent skips max_repairs immediately.
      calls = {"n": 0}

      def tamper_exec(req):
        del req
        calls["n"] += 1
        with open(locked, "w", encoding="utf-8") as f:
          f.write("v2")
        return {"ok": False}

      eng = engine.LightflowEngine(
          wf_y, lightflow_path=manifest_p, subagent_executor=tamper_exec
      )
      pp = schema.Passport()
      with contextlib.redirect_stdout(io.StringIO()):
        eng.execute(pp)
      self.assertEqual(calls["n"], 1)
      self.assertEqual(pp.stamps[-1].status, schema.StampStatus.FAILED)
      self.assertIn("Protected path(s) modified", pp.stamps[-1].message)

      # Wave-2 ALL_DONE cleanup, shared snapshot caching, and byte-cap parity
      # in OSS engine/integrity.
      with open(locked, "w", encoding="utf-8") as f:
        f.write("before")

      def clean_mod(p):
        del p
        with open(locked, "w", encoding="utf-8") as f:
          f.write("after_cleanup")
        return {"cleaned": True}, "cleaned"

      wf_m1 = schema.Lightflow(
          name="oss_m1",
          strict_expressions=True,
          max_concurrency=2,
          actions=[
              schema.ActionDefinition(id="clean", python_import="x.clean")
          ],
          stages=[
              schema.Stage(
                  name="sa_ok",
                  protected_paths=["locked.txt"],
                  subagent_action=schema.SubagentAction(prompt="'Ok'"),
              ),
              schema.Stage(
                  name="sa_bad",
                  protected_paths=["/"],
                  subagent_action=schema.SubagentAction(prompt="'Bad'"),
              ),
              schema.Stage(
                  name="cleanup",
                  run_after=["sa_bad"],
                  trigger_rule=schema.TriggerRule.ALL_DONE,
                  python_action=schema.PythonAction(action_id="clean"),
              ),
          ],
      )
      eng_m1 = engine.LightflowEngine(wf_m1, lightflow_path=manifest_p)
      pp_m1 = schema.Passport()
      with (
          mock.patch.object(
              eng_m1, "_resolve_action_callable", return_value=clean_mod
          ),
          contextlib.redirect_stdout(io.StringIO()),
      ):
        eng_m1.execute(pp_m1)
      with contextlib.redirect_stdout(io.StringIO()):
        eng_m1.commit_subagent_result(
            "sa_ok", pp_m1, status="COMPLETED", output={"ok": True}
        )
      self.assertEqual(pp_m1.stamps[-1].status, schema.StampStatus.COMPLETED)

      # Multi-file cumulative cap cites total protected_paths hashing limit.
      b1 = os.path.join(tmp, "b1.bin")
      b2 = os.path.join(tmp, "b2.bin")
      with open(b1, "wb") as fh:
        fh.write(b"a" * (600 * 1024))
      with open(b2, "wb") as fh:
        fh.write(b"b" * (600 * 1024))
      with mock.patch.object(
          engine.integrity, "_MAX_PROTECTED_TOTAL_BYTES", 1024 * 1024
      ):
        with self.assertRaisesRegex(
            engine.EngineError, r"1 MiB total protected_paths hashing limit"
        ):
          engine.integrity.snapshot_protected_paths(
              ["b1.bin", "b2.bin"], base_dir=tmp
          )

  def test_program_digests_and_passport_schema_validation(self):
    wf_res = schema.Lightflow(
        name="oss_reserved_prog",
        stages=[
            schema.Stage(
                name=engine.PROGRAM_AUDIT_STAGE,
                operator_action=schema.OperatorAction(instructions="'Hold'"),
            )
        ],
    )
    with self.assertRaisesRegex(engine.EngineError, "reserved"):
      engine.LightflowEngine(wf_res).compile()

    pp_camel = schema.Passport.from_dict(
        {"programDigests": {"manifest": "a" * 64}}
    )
    self.assertEqual(pp_camel.program_digests, {"manifest": "a" * 64})
    pp_rt = schema.Passport.from_dict(pp_camel.to_dict())
    self.assertEqual(pp_rt.program_digests, {"manifest": "a" * 64})
    for bad_pp in (
        {"program_digests": "not-a-dict"},
        {"program_digests": []},
        {"program_digests": {"manifest": 123}},
        {"programDigests": {"manifest": None}},
    ):
      with self.assertRaisesRegex(ValueError, "program_digests"):
        schema.Passport.from_dict(bad_pp)

    with tempfile.TemporaryDirectory() as tmp:
      pkg_dir = os.path.join(tmp, "oss_noexec")
      os.makedirs(pkg_dir)
      marker = os.path.join(tmp, "ran.txt")
      with open(
          os.path.join(pkg_dir, "__init__.py"), "w", encoding="utf-8"
      ) as f:
        f.write(f"open({marker!r}, 'w').write('RAN')\n")
      mod_py = os.path.join(pkg_dir, "acts.py")
      with open(mod_py, "w", encoding="utf-8") as f:
        f.write("def fn(p): return ({}, 'ok')\n")
      manifest_p = os.path.join(tmp, "lightflow.yaml")
      with open(manifest_p, "w", encoding="utf-8") as f:
        f.write("name: p\n")

      resolved = engine.integrity.resolve_action_module_file(
          "oss_noexec.acts", manifest_path=manifest_p
      )
      self.assertEqual(resolved, os.path.abspath(mod_py))
      self.assertFalse(os.path.exists(marker))
      self.assertNotIn("oss_noexec", sys.modules)

      with (
          mock.patch.object(sys, "path", [""]),
          mock.patch.object(os, "getcwd", return_value=tmp),
      ):
        self.assertEqual(
            engine.integrity.resolve_action_module_file(
                "oss_noexec.acts", allow_manifest_roots=False
            ),
            os.path.abspath(mod_py),
        )
      with mock.patch.object(os, "altsep", "\\"):
        self.assertIsNone(
            engine.integrity.resolve_action_module_file(
                "oss_noexec\\acts", manifest_path=manifest_p
            )
        )
      for bad_mod in ("../oss_noexec", "C:evil", "a\x00b"):
        self.assertIsNone(
            engine.integrity.resolve_action_module_file(
                bad_mod, manifest_path=manifest_p
            )
        )
      with mock.patch.object(sys, "path", []):
        self.assertIsNone(
            engine.integrity.resolve_action_module_file(
                "oss_noexec.acts",
                manifest_path=manifest_p,
                allow_manifest_roots=False,
            )
        )
      fake_pyc = os.path.join(pkg_dir, "acts.pyc")
      with open(fake_pyc, "wb") as f:
        f.write(b"pyc")
      fake_mod = types.ModuleType("oss_pyc_fake")
      fake_mod.__file__ = fake_pyc
      with (
          mock.patch.dict(sys.modules, {"oss_pyc_fake": fake_mod}),
          mock.patch.object(sys, "path", []),
      ):
        self.assertEqual(
            engine.integrity.resolve_action_module_file(
                "oss_pyc_fake", allow_manifest_roots=False
            ),
            mod_py,
        )
        with mock.patch.object(
            engine.integrity.inspect,
            "getsourcefile",
            side_effect=OSError("no source"),
        ):
          self.assertEqual(
              engine.integrity.resolve_action_module_file(
                  "oss_pyc_fake", allow_manifest_roots=False
              ),
              mod_py,
          )
      with (
          mock.patch.object(sys, "path", []),
          mock.patch.object(os, "getcwd", return_value=tmp),
      ):
        self.assertEqual(
            engine.integrity.resolve_action_module_file(
                "oss_noexec.acts", allow_manifest_roots=True
            ),
            os.path.abspath(mod_py),
        )
      with mock.patch.object(sys, "path", [pkg_dir]):
        self.assertIsNone(
            engine.integrity.resolve_action_module_file(
                "oss_noexec.acts", allow_manifest_roots=False
            )
        )

      d1 = engine.compute_program_digests(
          manifest_p, {"a": "oss_noexec.acts.fn"}
      )
      with open(mod_py, "w", encoding="utf-8") as f:
        f.write("def fn(p): return ({'v': 2}, 'ok')\n")
      d2 = engine.compute_program_digests(
          manifest_p, {"a": "oss_noexec.acts.fn"}
      )
      changes = engine.diff_program_digests(d1, d2)
      self.assertEqual(len(changes), 1)
      self.assertIn(
          "module:oss_noexec.acts", engine.format_program_drift_summary(changes)
      )
      self.assertTrue(
          engine.is_program_changed_stamp({"reason": "PROGRAM_CHANGED"})
      )
      # skip_keys avoids re-hashing and allow_sys_modules=False skips
      # ephemeral sys.modules-only modules.
      with mock.patch.object(
          engine.integrity,
          "hash_file_sha256",
          wraps=engine.integrity.hash_file_sha256,
      ) as spy_hash:
        d_skip = engine.compute_program_digests(
            manifest_p,
            {"a": "oss_noexec.acts.fn"},
            skip_keys=d1.keys(),
            allow_sys_modules=False,
        )
      self.assertEqual(d_skip, {})
      self.assertEqual(spy_hash.call_count, 0)

    # OSS README subagent_action snippet parses cleanly under the zero-dep
    # built-in YAML fallback parser (yaml=None).
    readme_subagent_yaml = """
name: readme_subagent_demo
protected_paths:
  - lightflow.yaml
  - actions.py
actions:
  publish_review_report: actions.publish_review_report
stages:
  - name: prepare_brief
    python_action:
      action_id: publish_review_report
  - name: security_review
    run_after: [prepare_brief]
    timeout_seconds: 180
    post_condition: "payload.outputs.security_review.risk_level != 'LOW' || size(payload.outputs.security_review.findings) == 0"
    subagent_action:
      toolset: READ_ONLY
      role: Security Reviewer
      max_repairs: 2
      context_files:
        - "payload.outputs.prepare_brief.diff_path"
      prompt: >-
        'Review the attached diff for ' + payload.outputs.prepare_brief.target_service +
        ' for SQL injection and race conditions. Return strict JSON.'
      json_schema:
        type: object
        required: [risk_level, summary, findings]
        properties:
          risk_level:
            type: string
            enum: [LOW, MEDIUM, HIGH]
          summary:
            type: string
          findings:
            type: array
            items:
              type: string
  - name: publish_report
    run_after: [security_review]
    effects:
      - write:review_report.md
    python_action:
      action_id: publish_review_report
"""
    with mock.patch.object(schema, "yaml", None):
      wf_readme = schema.parse_lightflow_text(readme_subagent_yaml)
    self.assertEqual(
        wf_readme.protected_paths, ["lightflow.yaml", "actions.py"]
    )
    assert wf_readme.stages[1].subagent_action is not None
    self.assertEqual(wf_readme.stages[1].subagent_action.max_repairs, 2)
    assert wf_readme.stages[2].python_action is not None
    self.assertEqual(
        wf_readme.stages[2].python_action.action_id, "publish_review_report"
    )

  def test_cl6_security_concurrency_polling_and_zero_dep_snippets(self):
    # 1. HIGH-1: operator gate instructions redacted BEFORE summarise().
    long_secret = "SECRET_" + ("Z" * 160)
    wf_h1 = schema.Lightflow(
        name="oss_cl6_h1",
        secret_keys=["tok"],
        stages=[
            schema.Stage(
                name="gate",
                operator_action=schema.OperatorAction(
                    instructions="'Approve ' + payload.tok"
                ),
            )
        ],
    )
    pp_h1 = schema.Passport()
    engine.set_payload(pp_h1.payload, {"tok": long_secret})
    with contextlib.redirect_stdout(io.StringIO()):
      engine.LightflowEngine(wf_h1).execute(pp_h1)
    self.assertNotIn("SECRET_ZZZ", pp_h1.stamps[-1].message)
    self.assertIn("<redacted>", pp_h1.stamps[-1].message)

    # 2. HIGH-4: case-insensitive LIGHTFLOW_STATE_*/PASSPORT.JSON blocked.
    with tempfile.TemporaryDirectory() as tmp:
      upper_dir = os.path.join(tmp, "LIGHTFLOW_STATE_RUN1")
      os.makedirs(upper_dir)
      upper_pp = os.path.join(upper_dir, "PASSPORT.JSON")
      with open(upper_pp, "w", encoding="utf-8") as f:
        f.write("{}")
      with self.assertRaisesRegex(
          engine.EngineError, "Lightflow run state directory"
      ):
        engine.subagent_dispatch.resolve_context_files(
            [upper_pp], base_dir=tmp, stage_name="sa"
        )

    # 3. Atomic polling post_condition leaves passport.payload clean on failure.
    wf_ppc = schema.Lightflow(
        name="oss_cl6_ppc",
        strict_expressions=True,
        actions=[schema.ActionDefinition(id="tick", python_import="x.tick")],
        stages=[
            schema.Stage(
                name="wait",
                post_condition="payload.outputs.wait.exit_code == 0",
                polling_policy=schema.PollingPolicy(
                    condition="payload.outputs.wait.done == true",
                    interval_seconds=1,
                    max_attempts=2,
                    poll_tick_action=schema.PythonAction(action_id="tick"),
                ),
            )
        ],
    )
    eng_ppc = engine.LightflowEngine(wf_ppc)
    pp_ppc = schema.Passport()
    with (
        mock.patch.object(
            eng_ppc,
            "_resolve_action_callable",
            return_value=lambda p: (
                {"done": True, "exit_code": 7, "bad": "leaked"},
                "done",
            ),
        ),
        contextlib.redirect_stdout(io.StringIO()),
    ):
      eng_ppc.execute(pp_ppc)
    self.assertEqual(pp_ppc.stamps[-1].status, schema.StampStatus.FAILED)
    self.assertNotIn("wait", pp_ppc.payload.get("outputs") or {})

    # 4. Clean python_action post_condition message + LOW-2 + CEL quote hint +
    # compiler did-you-mean + block-YAML quickstart zero-dep parse.
    wf_py = schema.Lightflow(
        name="oss_cl6_py",
        actions=[schema.ActionDefinition(id="act", python_import="x.act")],
        stages=[
            schema.Stage(
                name="s1",
                post_condition="payload.outputs.s1.ok == true",
                python_action=schema.PythonAction(action_id="act"),
            )
        ],
    )
    eng_py = engine.LightflowEngine(wf_py)
    pp_py = schema.Passport()
    with (
        mock.patch.object(
            eng_py,
            "_resolve_action_callable",
            return_value=lambda p: ({"ok": False}, "nope"),
        ),
        contextlib.redirect_stdout(io.StringIO()),
    ):
      eng_py.execute(pp_py)
    self.assertTrue(
        pp_py.stamps[-1].message.startswith("Post-condition failed:")
    )
    self.assertNotIn("Traceback", pp_py.stamps[-1].message)
    self.assertTrue(
        engine.has_opaque_payload_access(
            engine.parse_expression("str([payload])")
        )
    )
    with self.assertRaisesRegex(
        engine.EngineError, "Did you forget inner quotes"
    ):
      engine.evaluate_cel("bare_name", {})

    block_yaml_quickstart = """
name: daily_revenue_report
strict_expressions: true
actions:
  - id: fetch_rows
    python_import: my_pkg.actions.fetch_rows
stages:
  - name: fetch
    python_action:
      action_id: fetch_rows
      static_kwargs:
        limit: 500
    retry_policy:
      max_attempts: 3
"""
    with mock.patch.object(schema, "yaml", None):
      wf_qs = schema.parse_lightflow_text(block_yaml_quickstart)
    self.assertEqual(wf_qs.name, "daily_revenue_report")
    assert wf_qs.stages[0].retry_policy is not None
    self.assertEqual(wf_qs.stages[0].retry_policy.max_attempts, 3)

  def test_cl6_blind_review_oss_engine_invariants(self):
    # H1 + L1: Multi-wave REPAIR baseline check & direct commit guard.
    with tempfile.TemporaryDirectory() as tmp:
      guarded = os.path.join(tmp, "guarded.txt")
      with open(guarded, "w", encoding="utf-8") as f:
        f.write("v1")
      wf_h1 = schema.Lightflow(
          name="cl6_oss_h1",
          max_concurrency=3,
          strict_expressions=True,
          protected_paths=[guarded],
          actions=[
              schema.ActionDefinition(id="py_act", python_import="t.py_act"),
              schema.ActionDefinition(id="rb_act", python_import="t.rb_act"),
          ],
          stages=[
              schema.Stage(
                  name="sa_rep",
                  rollback_action=schema.PythonAction(action_id="rb_act"),
                  subagent_action=schema.SubagentAction(
                      prompt="'Repair'", max_repairs=2
                  ),
              ),
              schema.Stage(
                  name="py_sib",
                  python_action=schema.PythonAction(action_id="py_act"),
              ),
              schema.Stage(
                  name="sa_bad",
                  protected_paths=["/"],
                  subagent_action=schema.SubagentAction(prompt="'Bad'"),
              ),
          ],
      )
      eng = engine.LightflowEngine(wf_h1, lightflow_path=tmp)
      pp = schema.Passport()
      pp.protected_path_snapshots["sa_rep"] = (
          engine.integrity.serialize_protected_snapshot(
              eng.snapshot_stage_protected_paths("sa_rep")
          )
      )
      engine.add_stamp(
          pp,
          "sa_rep",
          schema.StampStatus.PENDING,
          "Repair requested",
          reason=schema.Stamp.SUBAGENT_REPAIR,
      )
      rb_calls: list[str] = []

      def py_mutator(p):
        del p
        with open(guarded, "w", encoding="utf-8") as fh:
          fh.write("v2")
        return {"wrote": "v2"}, "wrote v2"

      def rb_fn(p):
        del p
        rb_calls.append("rb")
        return {"ok": True}, "rb"

      with (
          mock.patch.object(
              eng,
              "_resolve_action_callable",
              side_effect=lambda aid: py_mutator if aid == "py_act" else rb_fn,
          ),
          contextlib.redirect_stdout(io.StringIO()),
      ):
        eng.execute(pp)
      self.assertEqual(rb_calls, [])
      sa_stamps = [s for s in pp.stamps if s.stage_name == "sa_rep"]
      self.assertTrue(engine.is_subagent_dispatch_stamp(sa_stamps[-1]))

    # M3: Static container aliasing blocked on OSS too.
    for expr in (
        "str([payload][0])",
        "str({'a': payload}.get('a'))",
        "str({}.get('x', payload))",
        "(true ? payload : {}).contains(k)",
        "k in (true ? payload : {})",
        "([payload][0]).secret == 'x'",
        "str(payload.get('missing', {'k': payload})['k'])",
        "str(payload.get('missing', [payload])[0])",
        "str(payload.get('missing', payload).outputs)",
    ):
      self.assertTrue(
          engine.has_opaque_payload_access(engine.parse_expression(expr))
      )
    self.assertFalse(
        engine.has_opaque_payload_access(
            engine.parse_expression("payload.outputs.get('prep', {}).field")
        )
    )


if __name__ == "__main__":
  unittest.main()
