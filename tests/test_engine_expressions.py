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

"""Tests for OSS CEL caps, post_condition, templates, and stage_status."""

from __future__ import annotations

# pylint: disable=g-import-not-at-top,g-bad-import-order,missing-function-docstring,protected-access,unused-argument

import contextlib
import io
import os
import sys
import unittest
from typing import Any
from unittest import mock

_TESTS_DIR = os.path.dirname(os.path.abspath(__file__))
_OSS_ROOT = os.path.abspath(os.path.join(_TESTS_DIR, ".."))
if _OSS_ROOT not in sys.path:
  sys.path.insert(0, _OSS_ROOT)

try:
  from ..lightflow import engine
  from ..lightflow import schema
except (ImportError, ValueError):
  from lightflow import engine  # pyrefly: ignore[missing-import]
  from lightflow import schema  # pyrefly: ignore[missing-import]


class ExpressionsEngineTest(unittest.TestCase):
  """Tests for OSS CEL caps, post_condition, templates, and stage_status."""

  def test_cel_lite_ast_depth_node_caps_and_parse_cache(self):
    flat_concat = " + ".join(["'x'"] * 150)
    self.assertEqual(engine.evaluate_cel(flat_concat, {}), "x" * 150)

    deep_expr = "a" + ".b" * 140
    with self.assertRaisesRegex(
        SyntaxError, r"maximum nesting depth.*python_action"
    ):
      engine.parse_expression(deep_expr)

    wide_expr = "[" + ", ".join(["1"] * 2100) + "]"
    with self.assertRaisesRegex(SyntaxError, "maximum AST node count"):
      engine.parse_expression(wide_expr)

    deep_ternary = "1 ? 2 : " * 1200 + "3"
    with self.assertRaisesRegex(SyntaxError, "maximum nesting depth"):
      engine.parse_expression(deep_ternary)

    deep_parens_ternary = "(" * 1200 + "1 ? 2 : 3" + ")" * 1200
    with self.assertRaisesRegex(SyntaxError, "maximum nesting depth"):
      engine.parse_expression(deep_parens_ternary)

    deep_unary = "!" * 2000 + "true"
    with self.assertRaisesRegex(SyntaxError, "maximum nesting depth"):
      engine.parse_expression(deep_unary)

    for bad_expr in ({}, 123):
      bad_any: Any = bad_expr
      with self.assertRaisesRegex(TypeError, "Expected string"):
        engine.parse_expression(bad_any)

    cached_a = engine.parse_expression("payload.score >= 8")
    cached_b = engine.parse_expression("payload.score >= 8")
    self.assertIsNotNone(cached_a)
    self.assertIs(cached_a, cached_b)

  def test_post_condition_effects_and_stdlib_yaml_colons(self):
    yaml_text = """
name: cl1_oss
strict_expressions: true
stages:
  - name: review
    post_condition: "payload.outputs.review.score >= 8"
    effects:
      - write:staging_db
      - notify:slack
      - C:/project/report.md
    subagent_action:
      prompt: "'Review PR'"
"""
    wf_y = schema.parse_lightflow_text(yaml_text)
    self.assertEqual(
        wf_y.stages[0].post_condition, "payload.outputs.review.score >= 8"
    )
    self.assertEqual(
        wf_y.stages[0].effects,
        ["write:staging_db", "notify:slack", "C:/project/report.md"],
    )
    with mock.patch.object(schema, "yaml", None):
      wf_fb = schema.parse_lightflow_text(yaml_text)
    self.assertEqual(wf_fb.stages[0].effects, wf_y.stages[0].effects)

    tp_text = """
name: "cl1_tp"
stages {
  name: "review"
  post_condition: "payload.outputs.review.score >= 8"
  effects: "write:staging_db"
  effects: "notify:slack"
  subagent_action { prompt: "'Review PR'" }
}
"""
    wf_tp = schema.parse_lightflow_text(tp_text, fmt="textproto")
    self.assertEqual(
        wf_tp.stages[0].effects, ["write:staging_db", "notify:slack"]
    )

    # YAML non-string post_condition (e.g. `post_condition: false`) rejected.
    bad_yaml = """
name: bad_pc
stages:
  - name: s1
    post_condition: false
    operator_action:
      instructions: "'Go?'"
"""
    with self.assertRaisesRegex(ValueError, "post_condition must be a string"):
      schema.parse_lightflow_text(bad_yaml)
    with mock.patch.object(schema, "yaml", None):
      with self.assertRaisesRegex(
          ValueError, "post_condition must be a string"
      ):
        schema.parse_lightflow_text(bad_yaml)

    # Empty YAML keys (run_after, static_kwargs, description, run_if,
    # post_condition, effects) normalize cleanly under both PyYAML and stdlib.
    empty_keys_yaml = """
name: empty_keys
description:
runner_target:
actions:
  - id: step
    python_import: pkg.mod.step
stages:
  - name: s1
    description:
    run_after:
    run_if:
    post_condition:
    effects:
    python_action:
      action_id: step
      static_kwargs:
  - name: s2
    operator_action:
      instructions: "'Go?'"
      json_schema:
"""
    for use_fallback in (False, True):
      ctx = (
          mock.patch.object(schema, "yaml", None)
          if use_fallback
          else contextlib.nullcontext()
      )
      with ctx:
        wf_ek = schema.parse_lightflow_text(empty_keys_yaml)
      self.assertEqual(wf_ek.description, "")
      self.assertEqual(wf_ek.runner_target, "")
      self.assertEqual(wf_ek.stages[0].description, "")
      self.assertEqual(wf_ek.stages[0].run_after, [])
      self.assertEqual(wf_ek.stages[0].run_if, "")
      self.assertEqual(wf_ek.stages[0].post_condition, "")
      self.assertEqual(wf_ek.stages[0].effects, [])
      assert wf_ek.stages[0].python_action is not None
      self.assertEqual(dict(wf_ek.stages[0].python_action.static_kwargs), {})
      assert wf_ek.stages[1].operator_action is not None
      self.assertEqual(wf_ek.stages[1].operator_action.json_schema, "")

    for bad_eff_yaml in (
        (
            "name: bad_eff_item\nstages:\n  - name: s1\n    effects:\n"
            "      - 123\n    operator_action:\n      instructions: \"'Go?'\"\n"
        ),
        (
            "name: bad_eff_num\nstages:\n  - name: s1\n    effects: 42\n"
            "    operator_action:\n      instructions: \"'Go?'\"\n"
        ),
    ):
      with self.assertRaisesRegex(ValueError, "effects"):
        schema.parse_lightflow_text(bad_eff_yaml)
      with mock.patch.object(schema, "yaml", None):
        with self.assertRaisesRegex(ValueError, "effects"):
          schema.parse_lightflow_text(bad_eff_yaml)

    # Strict boolean post_condition rejects non-booleans in OSS engine.
    wf_nb = schema.Lightflow(
        name="nb_oss",
        stages=[
            schema.Stage(
                name="review",
                post_condition="payload.outputs.review.status",
                subagent_action=schema.SubagentAction(prompt="'Go'"),
            )
        ],
    )
    eng_nb = engine.LightflowEngine(
        wf_nb, subagent_executor=lambda req: {"status": "ERROR"}
    )
    pp_nb = schema.Passport()
    eng_nb.execute(pp_nb)
    self.assertEqual(pp_nb.stamps[-1].status, schema.StampStatus.FAILED)
    self.assertIn("must evaluate to a boolean", pp_nb.stamps[-1].message)

    # YAML falsy scalars such as `run_if: false` and `run_if: 0` must not be
    # collapsed to "" (which would execute the stage unconditionally).
    falsy_yaml = """
name: falsy_scalars
actions:
  step: actions.step
stages:
  - name: disabled_bool
    run_if: false
    python_action: step
  - name: disabled_zero
    run_if: 0
    python_action: step
  - name: poll_false
    python_action: step
    polling_policy:
      condition: false
      max_attempts: 1
"""
    for use_fallback in (False, True):
      ctx = (
          mock.patch.object(schema, "yaml", None)
          if use_fallback
          else contextlib.nullcontext()
      )
      with ctx:
        wf_f = schema.parse_lightflow_text(falsy_yaml)
      self.assertEqual(wf_f.stages[0].run_if, "false")
      self.assertEqual(wf_f.stages[1].run_if, "0")
      assert wf_f.stages[2].polling_policy is not None
      self.assertEqual(wf_f.stages[2].polling_policy.condition, "false")
      eng_f = engine.LightflowEngine(wf_f)
      pp_f = schema.Passport()
      with mock.patch.object(
          eng_f,
          "_resolve_action_callable",
          return_value=lambda p: ({"ran": True}, "ran"),
      ):
        eng_f.execute(pp_f)
      by_stage = {s.stage_name: s.status for s in pp_f.stamps}
      self.assertEqual(by_stage["disabled_bool"], schema.StampStatus.SKIPPED)
      self.assertEqual(by_stage["disabled_zero"], schema.StampStatus.SKIPPED)

    # normalize_struct_numbers copies and normalizes nested tuples into lists.
    nested_tuple = (1.0, (2.0, {"k": (3.0, 3.5)}))
    normalized = engine.normalize_struct_numbers({"t": nested_tuple})
    self.assertEqual(normalized, {"t": [1, [2, {"k": [3, 3.5]}]]})
    self.assertIsInstance(normalized["t"], list)
    self.assertIsInstance(normalized["t"][1][1]["k"], list)

  def test_templates_desugaring_bare_ids_and_yaml_schema(self):
    # 1. Template scanning, emoji safety, $$ escape, JSON container formatting.
    self.assertEqual(
        engine.evaluate_cel(
            engine.template_to_cel(
                "🤖 Cost $14.2M $${raw} ${payload.items} ${payload.meta}"
            ),
            {"items": [1, "b"], "meta": {"b": 2, "a": 1}},
        ),
        '🤖 Cost $14.2M ${raw} [1,"b"] {"a":1,"b":2}',
    )
    self.assertEqual(
        engine.evaluate_cel(
            engine.template_to_cel("${'''don't && stop'''}"), {}
        ),
        "don't && stop",
    )
    self.assertEqual(
        engine.evaluate_cel(
            engine.template_to_cel('''${"""it"s || !ok"""}'''), {}
        ),
        'it"s || !ok',
    )
    self.assertEqual(
        engine.evaluate_cel(
            engine.template_to_cel("${'''it's ? a : b'''}"), {}
        ),
        "it's ? a : b",
    )
    self.assertEqual(
        engine.evaluate_cel(engine.template_to_cel("${'''it's ~ ok'''}"), {}),
        "it's ~ ok",
    )
    for bad_tpl in (
        "Unclosed ${payload.a",
        "Empty ${}",
        "Tuple ${payload.a, payload.b}",
        "Arity ${string(payload.a, payload.b)}",
    ):
      with self.assertRaises(SyntaxError):
        engine.template_to_cel(bad_tpl)

    # 2. YAML parsing (both PyYAML and stdlib fallback) with Markdown block
    # scalars + all 4 *_template fields.
    yaml_doc = """
name: tpl_oss_wf
strict_expressions: true
secret_keys: [api_key]
actions:
  - id: tick
    python_import: pkg.tick
stages:
  - name: poll
    polling_policy:
      condition: "payload.outputs.poll.ready == true"
      waiting_instructions_template: |
        Waiting on ${payload.outputs.poll.url}

        Check status:
          - CI dashboard
      poll_tick_action:
        action_id: tick
  - name: review
    run_after: [poll]
    subagent_action:
      role_template: "Reviewer (${payload.env})"
      prompt_template: |
        # Security Audit

        Target: ${payload.outputs.poll.url} (budget $14.2M, $${literal})

        ```python
        def check():
            return True
        ```
  - name: gate
    run_after: [review]
    operator_action:
      instructions_template: "Approve ${payload.outputs.review.verdict}"
"""
    wf_pyyaml = schema.parse_lightflow_text(yaml_doc)
    with mock.patch.object(schema, "yaml", None):
      wf_stdlib = schema.parse_lightflow_text(yaml_doc)
    for label, wf in (("pyyaml", wf_pyyaml), ("stdlib", wf_stdlib)):
      with self.subTest(parser=label):
        eng = engine.LightflowEngine(wf)
        self.assertEqual(eng.compile(), ["poll", "review", "gate"])
        sa = wf.stages[1].subagent_action
        assert sa is not None
        self.assertIn("\n\nTarget:", sa.prompt_template)
        self.assertIn("    return True", sa.prompt_template)
        self.assertEqual(
            sa.to_dict()["role_template"], "Reviewer (${payload.env})"
        )
        op_act = wf.stages[2].operator_action
        assert op_act is not None
        self.assertNotIn("instructions", op_act.to_dict())
        self.assertEqual(
            op_act.to_dict()["instructions_template"],
            "Approve ${payload.outputs.review.verdict}",
        )

    # 3. Compile-time bare identifier check & mutual exclusion.
    with self.assertRaisesRegex(
        engine.EngineError, r"undefined identifier\(s\) \['Approve'\]"
    ):
      engine.LightflowEngine(
          schema.Lightflow(
              name="bad_bare",
              stages=[
                  schema.Stage(
                      name="g",
                      operator_action=schema.OperatorAction(
                          instructions="Approve"
                      ),
                  )
              ],
          )
      ).compile()

    with self.assertRaisesRegex(engine.EngineError, "cannot set both 'prompt'"):
      engine.LightflowEngine(
          schema.Lightflow(
              name="both_prompt",
              stages=[
                  schema.Stage(
                      name="s",
                      subagent_action=schema.SubagentAction(
                          prompt="'a'", prompt_template="b"
                      ),
                  )
              ],
          )
      ).compile()

    with self.assertRaisesRegex(engine.EngineError, "secret_keys"):
      engine.LightflowEngine(
          schema.Lightflow(
              name="sec_role",
              secret_keys=["api_key"],
              stages=[
                  schema.Stage(
                      name="s",
                      subagent_action=schema.SubagentAction(
                          prompt_template="Audit",
                          role_template="Role ${payload.api_key}",
                      ),
                  )
              ],
          )
      ).compile()

  def test_stage_status_builtins_and_dry_run_output_oss(self):
    # 1. YAML (PyYAML + stdlib fallback) and textproto parsing of
    # dry_run_output, including empty {} HasField parity and validation.
    yaml_doc = """
name: oss_cl2_dro
strict_expressions: true
actions:
  step: actions.step
  tick: actions.tick
stages:
  - name: s1
    python_action:
      action_id: step
      dry_run_output:
        count: 3.0
        tags: [a, b]
  - name: s_empty
    run_after: [s1]
    python_action:
      action_id: step
      dry_run_output: {}
  - name: poll_s
    run_after: [s_empty]
    polling_policy:
      condition: "payload.outputs.poll_s.ready == true && succeeded('s1')"
      interval_seconds: 1
      timeout_seconds: 10
      poll_tick_action:
        action_id: tick
        dry_run_output:
          ready: true
"""
    wf_y = schema.parse_lightflow_text(yaml_doc)
    with mock.patch.object(schema, "yaml", None):
      wf_fb = schema.parse_lightflow_text(yaml_doc)
    for label, wf in (("pyyaml", wf_y), ("stdlib", wf_fb)):
      with self.subTest(parser=label):
        self.assertEqual(
            engine.LightflowEngine(wf).compile(), ["s1", "s_empty", "poll_s"]
        )
        pa1 = wf.stages[0].python_action
        assert pa1 is not None
        self.assertTrue(pa1.HasField("dry_run_output"))
        self.assertEqual(
            engine.dry_run_output_dict(pa1), {"count": 3, "tags": ["a", "b"]}
        )
        pa_empty = wf.stages[1].python_action
        assert pa_empty is not None
        self.assertTrue(pa_empty.HasField("dry_run_output"))
        self.assertEqual(engine.dry_run_output_dict(pa_empty), {})
        self.assertEqual(pa_empty.to_dict()["dry_run_output"], {})
        pp_act = wf.stages[2].polling_policy
        assert pp_act is not None and pp_act.poll_tick_action is not None
        self.assertEqual(
            engine.dry_run_output_dict(pp_act.poll_tick_action), {"ready": True}
        )

    tp_doc = """
name: "tp_dro"
actions { id: "step" python_import: "actions.step" }
stages {
  name: "s1"
  python_action {
    action_id: "step"
    dry_run_output {
      fields { key: "n" value { number_value: 2 } }
    }
  }
}
"""
    wf_tp = schema.parse_lightflow_text(tp_doc, fmt="textproto")
    assert wf_tp.stages[0].python_action is not None
    self.assertEqual(
        engine.dry_run_output_dict(wf_tp.stages[0].python_action), {"n": 2}
    )

    # Non-dict dry_run_output rejected by schema; rollback_action & reserved
    # 'outputs' rejected by compile().
    with self.assertRaisesRegex(ValueError, "dry_run_output must be a mapping"):
      schema.parse_lightflow_text(
          "name: bad\nactions:\n  s: a.s\nstages:\n  - name: a\n"
          "    python_action:\n      action_id: s\n      dry_run_output: 123\n"
      )
    with self.assertRaisesRegex(
        engine.EngineError, "rollback_action cannot set dry_run_output"
    ):
      engine.LightflowEngine(
          schema.Lightflow(
              name="rb_dro",
              actions=[schema.ActionDefinition(id="s", python_import="a.s")],
              stages=[
                  schema.Stage(
                      name="a",
                      python_action=schema.PythonAction(action_id="s"),
                      rollback_action=schema.PythonAction(
                          action_id="s", dry_run_output={}
                      ),
                  )
              ],
          )
      ).compile()
    with self.assertRaisesRegex(engine.EngineError, "reserved key 'outputs'"):
      engine.LightflowEngine(
          schema.Lightflow(
              name="out_dro",
              actions=[schema.ActionDefinition(id="s", python_import="a.s")],
              stages=[
                  schema.Stage(
                      name="a",
                      python_action=schema.PythonAction(
                          action_id="s", dry_run_output={"outputs": {}}
                      ),
                  )
              ],
          )
      ).compile()

    # 2. stage_status/succeeded/skipped/failed compile validation & runtime
    # across ALL_DONE join, REJECTED -> FAILED, POLL_YIELD -> PENDING, and
    # SafeCelEvaluator.context isolation.
    with self.assertRaisesRegex(engine.EngineError, "cannot check its own"):
      engine.LightflowEngine(
          schema.Lightflow(
              name="self_st",
              actions=[schema.ActionDefinition(id="s", python_import="a.s")],
              stages=[
                  schema.Stage(
                      name="a",
                      post_condition="succeeded('a')",
                      python_action=schema.PythonAction(action_id="s"),
                  )
              ],
          )
      ).compile()

    ev = engine.SafeCelEvaluator(
        {"payload": {}, "true": True, "false": False, "null": None},
        strict=True,
        stage_statuses={"a": "COMPLETED"},
    )
    self.assertNotIn("stage_status", ev.context)
    self.assertTrue(
        engine.evaluate_cel(
            "succeeded('a')", {}, stage_statuses={"a": "COMPLETED"}
        )
    )
    st_poll_yield = schema.Stamp(
        stage_name="p",
        status=schema.StampStatus.FAILED,
        reason=schema.StampReason.POLL_YIELD,
    )
    self.assertEqual(
        engine.cel_stage_status_from_stamp(st_poll_yield), "PENDING"
    )
    st_rej = schema.Stamp(
        stage_name="g",
        status=schema.StampStatus.FAILED,
        reason=schema.StampReason.REJECTED,
    )
    self.assertEqual(engine.cel_stage_status_from_stamp(st_rej), "FAILED")

    wf_rt = schema.Lightflow(
        name="oss_st_rt",
        strict_expressions=True,
        actions=[
            schema.ActionDefinition(id="ok", python_import="a.ok"),
            schema.ActionDefinition(id="boom", python_import="a.boom"),
        ],
        stages=[
            schema.Stage(
                name="ok_s",
                python_action=schema.PythonAction(action_id="ok"),
            ),
            schema.Stage(
                name="skip_s",
                run_if="false",
                python_action=schema.PythonAction(action_id="ok"),
            ),
            schema.Stage(
                name="fail_s",
                python_action=schema.PythonAction(action_id="boom"),
            ),
            schema.Stage(
                name="join_s",
                run_after=["ok_s", "skip_s", "fail_s"],
                trigger_rule=schema.TriggerRule.ALL_DONE,
                run_if=(
                    "succeeded('ok_s') && skipped('skip_s') && failed('fail_s')"
                ),
                post_condition="stage_status('fail_s') == 'FAILED'",
                python_action=schema.PythonAction(action_id="ok"),
            ),
        ],
    )
    eng_rt = engine.LightflowEngine(wf_rt)
    pp_rt = schema.Passport()
    with (
        mock.patch.object(
            eng_rt,
            "_resolve_action_callable",
            side_effect=lambda aid: (
                (lambda p: (_ for _ in ()).throw(RuntimeError("boom")))
                if aid == "boom"
                else (lambda p: ({"v": 1}, "ok"))
            ),
        ),
        contextlib.redirect_stdout(io.StringIO()),
    ):
      eng_rt.execute(pp_rt)
    self.assertEqual(pp_rt.stamps[-1].stage_name, "join_s")
    self.assertEqual(pp_rt.stamps[-1].status, schema.StampStatus.COMPLETED)

    # 3. Blind-review High #1 regression: YAML/JSON dicts containing a literal
    # "fields" key must NOT be corrupted by _unwrap_proto_struct_fields.
    fields_yaml = """
name: fields_key_preservation
actions:
  step: actions.step
stages:
  - name: s_list
    python_action:
      action_id: step
      dry_run_output:
        fields: [id, name]
  - name: s_nested
    python_action:
      action_id: step
      dry_run_output:
        schema:
          fields: [id, name]
  - name: s_map
    python_action:
      action_id: step
      dry_run_output:
        fields:
          id: 1
          name: alice
  - name: s_empty_fields
    python_action:
      action_id: step
      dry_run_output:
        fields: []
"""
    for use_fallback in (False, True):
      ctx = (
          mock.patch.object(schema, "yaml", None)
          if use_fallback
          else contextlib.nullcontext()
      )
      with ctx:
        wf_f = schema.parse_lightflow_text(fields_yaml)
      assert wf_f.stages[0].python_action is not None
      assert wf_f.stages[1].python_action is not None
      assert wf_f.stages[2].python_action is not None
      assert wf_f.stages[3].python_action is not None
      self.assertEqual(
          engine.dry_run_output_dict(wf_f.stages[0].python_action),
          {"fields": ["id", "name"]},
      )
      self.assertEqual(
          engine.dry_run_output_dict(wf_f.stages[1].python_action),
          {"schema": {"fields": ["id", "name"]}},
      )
      self.assertEqual(
          engine.dry_run_output_dict(wf_f.stages[2].python_action),
          {"fields": {"id": 1, "name": "alice"}},
      )
      self.assertEqual(
          engine.dry_run_output_dict(wf_f.stages[3].python_action),
          {"fields": []},
      )
    # Protobuf textproto Struct with empty list_value still unwraps cleanly.
    tp_empty_lv = """
name: "tp_empty_lv"
actions { id: "step" python_import: "actions.step" }
stages {
  name: "s1"
  python_action {
    action_id: "step"
    dry_run_output {
      fields { key: "items" value { list_value {} } }
      fields { key: "meta" value { struct_value {} } }
    }
  }
}
"""
    wf_lv = schema.parse_lightflow_text(tp_empty_lv, fmt="textproto")
    assert wf_lv.stages[0].python_action is not None
    self.assertEqual(
        engine.dry_run_output_dict(wf_lv.stages[0].python_action),
        {"items": [], "meta": {}},
    )

  def test_chained_negated_membership_and_bool_numeric_isolation(self) -> None:
    for expr, expected in (
        ("!'a' in ['a', 'b'] == false", True),
        ("not 'a' in ['a', 'b'] == false", True),
        ("!'a' in ['a', 'b'] == ['a', 'b']", False),
        ("not 'a' in ['a', 'b'] == ['a', 'b']", False),
        ("!'z' in ['a', 'b'] == false", True),
        ("not 'z' in ['a', 'b'] == false", True),
        ("(!('z' in ['a', 'b'])) == false", False),
    ):
      with self.subTest(expr=expr):
        self.assertEqual(engine.evaluate_cel(expr, {}), expected)
    self.assertIn(
        "k",
        engine.cel_lite.extract_top_level_payload_refs(
            engine.parse_expression("!'k' in payload == false"),
            include_optional=True,
        ),
    )
    self.assertFalse(engine.evaluate_cel("1 == true", {}))
    self.assertFalse(engine.evaluate_cel("0 == false", {}))
    self.assertFalse(engine.evaluate_cel("1.0 == true", {}))
    self.assertTrue(engine.evaluate_cel("1 != true", {}))
    self.assertTrue(engine.evaluate_cel("true == true", {}))
    self.assertEqual(engine.evaluate_cel("'v=' + true", {}), "v=true")
    self.assertTrue(engine.evaluate_cel("false < true", {}))
    rt_expr = "(not payload.flag) in [true, false] == [true, false]"
    rt_payload = {"flag": True}
    self.assertTrue(engine.evaluate_cel(rt_expr, rt_payload))
    rt_tree = engine.parse_expression(rt_expr)
    self.assertIsNotNone(rt_tree)
    unparsed = engine.cel_lite.unparse_cel(rt_tree)
    self.assertTrue(engine.evaluate_cel(unparsed, rt_payload))
    for expr in (
        "true + 1",
        "true - 1",
        "true * 2",
        "true / 1",
        "true < 2",
        "-true",
        "+true",
    ):
      with self.subTest(expr=expr):
        with self.assertRaisesRegex(engine.EngineError, "bool"):
          engine.evaluate_cel(expr, {})


if __name__ == "__main__":
  unittest.main()
