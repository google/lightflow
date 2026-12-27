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

"""Tests for OSS repeat_until expansion, convergence, and loop kwarg."""

from __future__ import annotations

# pylint: disable=g-import-not-at-top,g-bad-import-order,missing-function-docstring,protected-access,unused-argument

import contextlib
import copy
import functools
import io
import os
import sys
import tempfile
import time
import types
import unittest
from typing import Any
from unittest import mock

_TESTS_DIR = os.path.dirname(os.path.abspath(__file__))
_OSS_ROOT = os.path.abspath(os.path.join(_TESTS_DIR, ".."))
if _OSS_ROOT not in sys.path:
  sys.path.insert(0, _OSS_ROOT)

try:
  from ..lightflow import cel_lite
  from ..lightflow import engine
  from ..lightflow import expander
  from ..lightflow import schema
except (ImportError, ValueError):
  from lightflow import cel_lite  # pyrefly: ignore[missing-import]
  from lightflow import engine  # pyrefly: ignore[missing-import]
  from lightflow import expander  # pyrefly: ignore[missing-import]
  from lightflow import schema  # pyrefly: ignore[missing-import]


class RepeatUntilEngineTest(unittest.TestCase):
  """Tests for OSS repeat_until expansion, convergence, and loop kwarg."""

  def test_unparse_cel_and_expand_loops_oss(self) -> None:
    # 1. unparse_cel round-trips CEL syntax without Python leaks.
    payload = {"a": True, "b": False, "n": 3, "items": ["x"]}
    for expr in (
        "payload.a && !payload.b",
        "!(payload.n == 4)",
        "0 <= payload.n < 5",
        "'x' in payload.items && 'y' not in payload.items",
        "(payload.b ? 1 : 2) + (payload.a ? 3 : 4)",
        "null == null && true != false",
        "-5 + payload.n",
    ):
      tree = cel_lite.parse_expression(expr)
      assert tree is not None
      unparsed = cel_lite.unparse_cel(tree)
      self.assertNotIn("True", unparsed)
      self.assertNotIn("False", unparsed)
      self.assertNotIn("~", unparsed)
      self.assertEqual(
          cel_lite.evaluate_cel(unparsed, payload, strict=True),
          cel_lite.evaluate_cel(expr, payload, strict=True),
      )

    # 2. All 5 payload.outputs.<inner> forms + outer isolation + typed kwargs.
    wf = schema.Lightflow.from_dict({
        "name": "oss_loop_expand",
        "strict_expressions": True,
        "actions": [{"id": "fn", "python_import": "m.fn"}],
        "stages": [
            {"name": "outer", "python_action": {"action_id": "fn"}},
            {
                "name": "lp",
                "run_after": ["outer"],
                "repeat_until": {
                    "max_iterations": 2,
                    "until": (
                        "payload.outputs.s1.ok == true &&"
                        " payload.outputs['s1'].ok == true &&"
                        " payload.outputs.get('s1', {}).get('ok', false) &&"
                        " payload.outputs.has('s1') &&"
                        " 's1' in payload.outputs &&"
                        " payload.outputs.outer.s1 == 1"
                    ),
                    "iteration_vars": {
                        "samples": [32, 64],
                        "tag": ["v1", "v2"],
                    },
                    "stages": [
                        {
                            "name": "s1",
                            "python_action": {
                                "action_id": "fn",
                                "static_kwargs": {
                                    "n": "${loop.vars.samples}",
                                    "lbl": "${loop.vars.tag}_${loop.is_last}",
                                },
                            },
                        },
                        {
                            "name": "s2",
                            "run_after": ["s1"],
                            "subagent_action": {
                                "toolset": "READ_ONLY",
                                "prompt_template": (
                                    "Cost: $$${loop.index} $${raw} "
                                    "${loop.is_first ? 'first' :"
                                    " loop.prev['s1'].msg}"
                                ),
                            },
                        },
                    ],
                },
            },
        ],
    })
    expanded, meta = expander.expand_loops(wf)
    self.assertTrue(meta.has_loops)
    spec = meta.get_collector("lp")
    assert spec is not None
    u1 = spec.until_for_iteration(1)
    self.assertIn("payload.outputs.lp__1__s1", u1)
    self.assertIn("payload.outputs['lp__1__s1']", u1)
    self.assertIn("payload.outputs.get('lp__1__s1'", u1)
    self.assertIn("payload.outputs.has('lp__1__s1')", u1)
    self.assertIn("'lp__1__s1' in payload.outputs", u1)
    # Outer stage attribute named `s1` must NOT be mangled.
    self.assertIn("payload.outputs.outer.s1", u1)

    by_name = {s.name: s for s in expanded.stages}
    s1_1_act = by_name["lp__1__s1"].python_action
    s1_2_act = by_name["lp__2__s1"].python_action
    assert s1_1_act is not None and s1_2_act is not None
    sk1 = engine.static_kwargs_dict(s1_1_act)
    self.assertEqual(sk1, {"n": 32, "lbl": "v1_false"})
    self.assertIs(type(sk1["n"]), int)
    sk2 = engine.static_kwargs_dict(s1_2_act)
    self.assertEqual(sk2, {"n": 64, "lbl": "v2_true"})

    s2_2_sub = by_name["lp__2__s2"].subagent_action
    assert s2_2_sub is not None
    pt2 = s2_2_sub.prompt_template
    self.assertEqual(
        cel_lite.evaluate_cel(
            cel_lite.template_to_cel(pt2),
            {"outputs": {"lp__1__s1": {"msg": "hi"}}},
            strict=True,
        ),
        "Cost: $2 ${raw} hi",
    )

    # 3. Runtime payload.* / loop.prev.* inside static_kwargs rejected.
    wf_bad_sk = schema.Lightflow.from_dict({
        "name": "bad_sk",
        "stages": [{
            "name": "lp",
            "repeat_until": {
                "max_iterations": 2,
                "until": "payload.outputs.a.ok == true",
                "stages": [{
                    "name": "a",
                    "python_action": {
                        "action_id": "fn",
                        "static_kwargs": {"x": "${payload.secret}"},
                    },
                }],
            },
        }],
    })
    with self.assertRaisesRegex(engine.EngineError, "runtime 'payload"):
      expander.expand_loops(wf_bad_sk)

    # 4. Hardening: `__` rejected on loop/inner names; outer `run_after` on
    #    internal loop stage rejected; raw `$$` in static_kwargs preserved;
    #    BinOp + `.get(...)` fold cleanly on iter 1.
    for bad_wf, err_pat in (
        (
            {
                "name": "bad_ld",
                "stages": [{
                    "name": "my__loop",
                    "repeat_until": {
                        "max_iterations": 2,
                        "until": "true",
                        "stages": [
                            {"name": "a", "python_action": {"action_id": "fn"}}
                        ],
                    },
                }],
            },
            "cannot contain '__'",
        ),
        (
            {
                "name": "bad_id",
                "stages": [{
                    "name": "lp",
                    "repeat_until": {
                        "max_iterations": 2,
                        "until": "true",
                        "stages": [{
                            "name": "s__1",
                            "python_action": {"action_id": "fn"},
                        }],
                    },
                }],
            },
            "cannot contain '__'",
        ),
        (
            {
                "name": "bad_hijack",
                "stages": [
                    {
                        "name": "lp",
                        "repeat_until": {
                            "max_iterations": 2,
                            "until": "true",
                            "stages": [{
                                "name": "a",
                                "python_action": {"action_id": "fn"},
                            }],
                        },
                    },
                    {
                        "name": "hijack",
                        "run_after": ["lp__1__a"],
                        "python_action": {"action_id": "fn"},
                    },
                ],
            },
            "cannot declare run_after on internal expanded",
        ),
    ):
      with self.assertRaisesRegex(engine.EngineError, err_pat):
        expander.expand_loops(schema.Lightflow.from_dict(bad_wf))

    wf_ok = schema.Lightflow.from_dict({
        "name": "hardening_ok",
        "stages": [
            {"name": "outer__legacy", "python_action": {"action_id": "fn"}},
            {
                "name": "lp",
                "run_after": ["outer__legacy"],
                "repeat_until": {
                    "max_iterations": 2,
                    "until": "payload.outputs.a.ok == true",
                    "stages": [{
                        "name": "a",
                        "run_if": (
                            "(loop.index - 1) > 0 && loop.prev.a.x > 0"
                            " || !has(loop.prev.a.get('y'))"
                        ),
                        "python_action": {
                            "action_id": "fn",
                            "static_kwargs": {
                                "raw_pw": "pa$$word123",
                                "tpl": "pass-${loop.index}",
                            },
                        },
                    }],
                },
            },
        ],
    })
    exp_ok, _ = expander.expand_loops(wf_ok)
    ok_by_name = {s.name: s for s in exp_ok.stages}
    ok_act = ok_by_name["lp__1__a"].python_action
    assert ok_act is not None
    self.assertEqual(
        engine.static_kwargs_dict(ok_act),
        {"raw_pw": "pa$$word123", "tpl": "pass-1"},
    )
    self.assertTrue(
        cel_lite.evaluate_cel(ok_by_name["lp__1__a"].run_if, {}, strict=True)
    )

    wf_i2 = schema.Lightflow.from_dict({
        "name": "iter2_all_done_wf",
        "actions": [{"id": "fn", "python_import": "mod.fn"}],
        "stages": [{
            "name": "lp",
            "repeat_until": {
                "max_iterations": 2,
                "until": "payload.done == true",
                "stages": [
                    {"name": "work", "python_action": {"action_id": "fn"}},
                    {
                        "name": "cleanup",
                        "run_after": ["work"],
                        "trigger_rule": "ALL_DONE",
                        "python_action": {"action_id": "fn"},
                    },
                ],
            },
        }],
    })
    exp_i2, _ = expander.expand_loops(wf_i2)
    i2_by_name = {s.name: s for s in exp_i2.stages}
    cleanup_i2_run_if = i2_by_name["lp__2__cleanup"].run_if
    self.assertIn("succeeded('lp__2__work')", cleanup_i2_run_if)
    self.assertTrue(
        cel_lite.evaluate_cel(
            cleanup_i2_run_if,
            {"done": True},
            strict=True,
            stage_statuses={
                "lp__1__work": "COMPLETED",
                "lp__1__cleanup": "COMPLETED",
                "lp__2__work": "COMPLETED",
            },
        )
    )
    self.assertFalse(
        cel_lite.evaluate_cel(
            cleanup_i2_run_if,
            {"done": True},
            strict=True,
            stage_statuses={
                "lp__1__work": "COMPLETED",
                "lp__1__cleanup": "COMPLETED",
                "lp__2__work": "SKIPPED",
            },
        )
    )

  def test_cl2_repeat_until_runtime_semantics(self) -> None:
    calls: list[tuple[str, int, str]] = []

    def act_outer(p):
      del p
      return {"shared": "outer_val"}, "outer"

    def act_step(p, pass_idx=0, focus=""):
      del p
      calls.append(("step", pass_idx, focus))
      return {
          "done": pass_idx >= 2,
          "note": f"p{pass_idx}_{focus}",
          "shared": f"loop_{pass_idx}",
      }, f"step {pass_idx}"

    def act_fix(p, pass_idx=0):
      del p
      calls.append(("fix", pass_idx, ""))
      return {"fixed": True}, f"fix {pass_idx}"

    def act_after(p):
      lp = p["outputs"]["harden"]
      return {
          "iters": lp["iterations_run"],
          "conv": lp["converged"],
          "last_fix": lp["last"]["fix"],
          "hist_len": len(lp["history"]),
          "top_shared": p.get("shared"),
      }, "after"

    action_map = {
        "outer": act_outer,
        "step": act_step,
        "fix": act_fix,
        "after": act_after,
    }

    wf = schema.Lightflow.from_dict({
        "name": "oss_loop_runtime",
        "actions": [
            {"id": aid, "python_import": f"mods.{aid}"} for aid in action_map
        ],
        "stages": [
            {"name": "outer", "python_action": {"action_id": "outer"}},
            {
                "name": "harden",
                "run_after": ["outer"],
                "post_condition": (
                    "payload.outputs.harden.converged == true &&"
                    " payload.outputs.harden.iterations_run == 2"
                ),
                "repeat_until": {
                    "max_iterations": 4,
                    "until": "payload.outputs.step.done == true",
                    "include_history": True,
                    "iteration_vars": {"focus": ["sec", "conc", "edge", "fin"]},
                    "stages": [
                        {
                            "name": "step",
                            "python_action": {
                                "action_id": "step",
                                "static_kwargs": {
                                    "pass_idx": "${loop.index}",
                                    "focus": "${loop.vars.focus}",
                                },
                            },
                        },
                        {
                            "name": "fix",
                            "run_after": ["step"],
                            "run_if": "payload.outputs.step.done == false",
                            "python_action": {
                                "action_id": "fix",
                                "static_kwargs": {"pass_idx": "${loop.index}"},
                            },
                        },
                    ],
                },
            },
            {
                "name": "after",
                "run_after": ["harden"],
                "python_action": {"action_id": "after"},
            },
        ],
    })
    eng = engine.LightflowEngine(wf)
    self.assertEqual(eng.compile(), eng.compile())
    pp = schema.Passport()
    with (
        mock.patch.object(
            eng, "_resolve_action_callable", side_effect=action_map.__getitem__
        ),
        contextlib.redirect_stdout(io.StringIO()),
    ):
      eng.execute(pp)
    self.assertEqual(
        calls, [("step", 1, "sec"), ("fix", 1, ""), ("step", 2, "conc")]
    )
    pd = engine.payload_to_dict(pp.payload)
    self.assertEqual(pd["shared"], "outer_val")
    self.assertEqual(
        pd["outputs"]["after"],
        {
            "iters": 2,
            "conv": True,
            "last_fix": None,
            "hist_len": 2,
            "top_shared": "outer_val",
        },
    )

    # Strict-bool until failure blocks iter 2 before running & redacts secrets.
    calls.clear()
    wf_nb = schema.Lightflow.from_dict({
        "name": "oss_nonbool_until",
        "secret_keys": ["note"],
        "actions": [{"id": "step", "python_import": "mods.step"}],
        "stages": [{
            "name": "lp",
            "repeat_until": {
                "max_iterations": 3,
                "until": "payload.outputs.step.note",
                "stages": [{
                    "name": "step",
                    "python_action": {
                        "action_id": "step",
                        "static_kwargs": {
                            "pass_idx": "${loop.index}",
                            "focus": "TOPSECRET",
                        },
                    },
                }],
            },
        }],
    })
    eng_nb = engine.LightflowEngine(wf_nb)
    pp_nb = schema.Passport()
    with (
        mock.patch.object(
            eng_nb, "_resolve_action_callable", return_value=act_step
        ),
        contextlib.redirect_stdout(io.StringIO()),
    ):
      eng_nb.execute(pp_nb)
    self.assertEqual(calls, [("step", 1, "TOPSECRET")])
    st_nb = {s.stage_name: s for s in pp_nb.stamps}
    self.assertEqual(st_nb["lp__2__step"].status, schema.StampStatus.FAILED)
    self.assertIn("must evaluate to a boolean", st_nb["lp__2__step"].message)
    self.assertNotIn("TOPSECRET", st_nb["lp__2__step"].message)

    # on_max_iterations: FAIL with iterations_run == 0 fails cleanly.
    wf_z = schema.Lightflow.from_dict({
        "name": "oss_zero_iters",
        "actions": [{"id": "step", "python_import": "mods.step"}],
        "stages": [{
            "name": "lp",
            "repeat_until": {
                "max_iterations": 2,
                "until": "payload.outputs.step.done == true",
                "on_max_iterations": "FAIL",
                "stages": [{
                    "name": "step",
                    "run_if": "false",
                    "python_action": {"action_id": "step"},
                }],
            },
        }],
    })
    eng_z = engine.LightflowEngine(wf_z)
    pp_z = schema.Passport()
    with contextlib.redirect_stdout(io.StringIO()):
      eng_z.execute(pp_z)
    st_z = {s.stage_name: s for s in pp_z.stamps}
    self.assertEqual(st_z["lp"].status, schema.StampStatus.FAILED)
    self.assertIn("all inner stages in iteration 1", st_z["lp"].message)

    # Parallel mode + inner subagent_action + inner polling_policy isolation.
    wf_par = schema.Lightflow.from_dict({
        "name": "oss_par_loop",
        "max_concurrency": 2,
        "strict_expressions": True,
        "actions": [{"id": "tick", "python_import": "mods.tick"}],
        "stages": [{
            "name": "lp",
            "repeat_until": {
                "max_iterations": 2,
                "until": "payload.outputs.rev.done == true",
                "stages": [
                    {
                        "name": "rev",
                        "subagent_action": {
                            "prompt_template": "Check pass ${loop.index}",
                        },
                    },
                    {
                        "name": "wait",
                        "run_after": ["rev"],
                        "polling_policy": {
                            "condition": "payload.outputs.wait.ready == true",
                            "interval_seconds": 1,
                            "poll_tick_action": {"action_id": "tick"},
                        },
                    },
                ],
            },
        }],
    })
    eng_par = engine.LightflowEngine(
        wf_par,
        subagent_executor=lambda req: {
            "done": req.stage_name.startswith("lp__2__")
        },
    )
    pp_par = schema.Passport()
    with (
        mock.patch.object(
            eng_par,
            "_resolve_action_callable",
            return_value=lambda p: ({"ready": True}, "ok"),
        ),
        contextlib.redirect_stdout(io.StringIO()),
    ):
      eng_par.execute(pp_par)
    pd_par = engine.payload_to_dict(pp_par.payload)
    self.assertEqual(pd_par["outputs"]["lp"]["iterations_run"], 2)
    self.assertTrue(pd_par["outputs"]["lp"]["converged"])

    # M1 + H3 + M4: Multi-loop direct execute() fail-fast, completed-loop bump
    # guard, and compile rollback on invalid re-compile.
    wf_two = schema.Lightflow.from_dict({
        "name": "oss_two_loops",
        "actions": [{"id": "a", "python_import": "mods.a"}],
        "stages": [
            {
                "name": "lp1",
                "repeat_until": {
                    "max_iterations": 2,
                    "until": "payload.outputs.w.ok == true",
                    "stages": [
                        {"name": "w", "python_action": {"action_id": "a"}}
                    ],
                },
            },
            {
                "name": "lp2",
                "repeat_until": {
                    "max_iterations": 2,
                    "until": "payload.outputs.w.ok == true",
                    "stages": [
                        {"name": "w", "python_action": {"action_id": "a"}}
                    ],
                },
            },
        ],
    })
    eng_two = engine.LightflowEngine(wf_two)
    eng_two.compile()
    pp_two = schema.Passport()
    engine.add_stamp(pp_two, "lp2__3__w", schema.StampStatus.COMPLETED)
    engine.add_stamp(pp_two, "lp1__²__w", schema.StampStatus.COMPLETED)
    with self.assertRaisesRegex(engine.EngineError, "Loop 'lp2'"):
      eng_two.execute(pp_two)
    self.assertFalse(any(s.stage_name == "lp1" for s in pp_two.stamps))

    pp_cmp = schema.Passport()
    engine.add_stamp(pp_cmp, "lp1__1__w", schema.StampStatus.COMPLETED)
    engine.add_stamp(pp_cmp, "lp1", schema.StampStatus.COMPLETED)
    with self.assertRaisesRegex(
        engine.EngineError, "Loop 'lp1' already completed"
    ):
      eng_two.execute(pp_cmp)

    wf_two.max_concurrency = 2
    with self.assertRaisesRegex(engine.EngineError, "strict_expressions"):
      eng_two.compile()
    with self.assertRaisesRegex(engine.EngineError, "strict_expressions"):
      eng_two.execute(schema.Passport())

    # Outer expression refs to private `L__<i>__<s>` rejected; tampering guards
    # reject removed inner stages, post-SKIPPED bumps, and retroactive stages;
    # skipped `run_if` and `gate_briefing` post_condition redact secrets.
    for expr in (
        "payload.outputs.lp__1__w.ok == true",
        "succeeded('lp__1__w')",
    ):
      wf_snoop = schema.Lightflow.from_dict({
          "name": "oss_snoop",
          "actions": [{"id": "a", "python_import": "mods.a"}],
          "stages": [
              {
                  "name": "lp",
                  "repeat_until": {
                      "max_iterations": 2,
                      "until": "payload.outputs.w.ok == true",
                      "stages": [
                          {"name": "w", "python_action": {"action_id": "a"}}
                      ],
                  },
              },
              {
                  "name": "after",
                  "run_after": ["lp"],
                  "run_if": expr,
                  "python_action": {"action_id": "a"},
              },
          ],
      })
      with self.assertRaisesRegex(
          engine.EngineError, r"internal expanded loop stage '.*lp__1__w'"
      ):
        engine.LightflowEngine(wf_snoop).compile()

    wf_ab = schema.Lightflow.from_dict({
        "name": "oss_compat",
        "actions": [{"id": "a", "python_import": "mods.a"}],
        "stages": [{
            "name": "lp",
            "repeat_until": {
                "max_iterations": 3,
                "until": "payload.outputs.a.ok == true",
                "stages": [
                    {"name": "a", "python_action": {"action_id": "a"}},
                    {
                        "name": "b",
                        "run_after": ["a"],
                        "python_action": {"action_id": "a"},
                    },
                ],
            },
        }],
    })
    eng_ab = engine.LightflowEngine(wf_ab)
    eng_ab.compile()
    pp_rem = schema.Passport()
    engine.add_stamp(pp_rem, "lp__1__old", schema.StampStatus.COMPLETED)
    with self.assertRaisesRegex(
        engine.EngineError, "removed/renamed inner stage.*lp__1__old"
    ):
      engine.check_loop_manifest_compatibility(eng_ab.loop_metadata, pp_rem)

    pp_sk = schema.Passport()
    engine.add_stamp(pp_sk, "lp__1__a", schema.StampStatus.SKIPPED)
    engine.add_stamp(pp_sk, "lp", schema.StampStatus.SKIPPED)
    with self.assertRaisesRegex(
        engine.EngineError, "Loop 'lp' already skipped.*lp__1__b"
    ):
      engine.check_loop_manifest_compatibility(eng_ab.loop_metadata, pp_sk)

    pp_rt = schema.Passport()
    engine.add_stamp(pp_rt, "lp__1__a", schema.StampStatus.COMPLETED)
    engine.add_stamp(pp_rt, "lp__2__a", schema.StampStatus.COMPLETED)
    engine.add_stamp(
        pp_rt,
        "lp",
        schema.StampStatus.FAILED,
        "Loop 'lp' reached max_iterations=2 without satisfying until.",
    )
    with self.assertRaisesRegex(
        engine.EngineError, "cannot add new inner stage.*lp__1__b"
    ):
      engine.check_loop_manifest_compatibility(eng_ab.loop_metadata, pp_rt)

    # Collector post_condition fail on iter 1 + add `b`, upstream insert
    # `b -> a` ahead of stamped `a`, and collector post_condition snooping.
    pp_pcf = schema.Passport()
    engine.add_stamp(pp_pcf, "lp__1__a", schema.StampStatus.COMPLETED)
    engine.add_stamp(
        pp_pcf, "lp", schema.StampStatus.FAILED, "Post-condition failed: x"
    )
    with self.assertRaisesRegex(
        engine.EngineError, "cannot add new inner stage.*lp__1__b"
    ):
      engine.check_loop_manifest_compatibility(eng_ab.loop_metadata, pp_pcf)

    wf_ba = schema.Lightflow.from_dict({
        "name": "oss_upstream_insert",
        "actions": [{"id": "a", "python_import": "mods.a"}],
        "stages": [{
            "name": "lp",
            "repeat_until": {
                "max_iterations": 2,
                "until": "payload.outputs.a.ok == true",
                "stages": [
                    {"name": "b", "python_action": {"action_id": "a"}},
                    {
                        "name": "a",
                        "run_after": ["b"],
                        "python_action": {"action_id": "a"},
                    },
                ],
            },
        }],
    })
    eng_ba = engine.LightflowEngine(wf_ba)
    eng_ba.compile()
    pp_up = schema.Passport()
    engine.add_stamp(pp_up, "lp__1__a", schema.StampStatus.COMPLETED)
    with self.assertRaisesRegex(
        engine.EngineError, "cannot add new inner stage.*lp__1__b"
    ):
      engine.check_loop_manifest_compatibility(eng_ba.loop_metadata, pp_up)

    wf_cp = schema.Lightflow.from_dict({
        "name": "oss_col_pc_snoop",
        "actions": [{"id": "a", "python_import": "mods.a"}],
        "stages": [{
            "name": "lp",
            "post_condition": "payload.outputs.lp__1__a.ok == true",
            "repeat_until": {
                "max_iterations": 1,
                "until": "true",
                "stages": [{"name": "a", "python_action": {"action_id": "a"}}],
            },
        }],
    })
    with self.assertRaisesRegex(
        engine.EngineError, r"internal expanded loop stage '.*lp__1__a'"
    ):
      engine.LightflowEngine(wf_cp).compile()

    wf_rs = schema.Lightflow.from_dict({
        "name": "oss_redact_sg",
        "secret_keys": ["api_key"],
        "actions": [{"id": "a", "python_import": "mods.a"}],
        "stages": [
            {
                "name": "skip_me",
                "run_if": "payload.api_key != 'SKIP_SEC_999'",
                "python_action": {"action_id": "a"},
            },
            {
                "name": "gate",
                "post_condition": "payload.outputs.gate.k == 'SKIP_SEC_999'",
                "operator_action": {"instructions": "'Approve'"},
            },
        ],
    })
    eng_rs = engine.LightflowEngine(wf_rs)
    eng_rs.compile()
    pp_rs = schema.Passport()
    engine.set_payload(pp_rs.payload, {"api_key": "SKIP_SEC_999"})
    skip_buf = io.StringIO()
    with contextlib.redirect_stdout(skip_buf):
      eng_rs.execute(pp_rs)
    self.assertNotIn("SKIP_SEC_999", skip_buf.getvalue())
    self.assertNotIn("SKIP_SEC_999", pp_rs.stamps[0].message)
    briefing = eng_rs.gate_briefing(
        "gate",
        "Approve",
        "cmd",
        payload_dict={"api_key": "SKIP_SEC_999"},
    )
    self.assertNotIn("SKIP_SEC_999", briefing)

  def test_repeat_until_loop_kwarg_contract_and_isolation(self) -> None:
    observed: list[dict[str, Any]] = []

    def branch_a(payload, loop=None):
      self.assertIsNotNone(loop)
      observed.append(copy.deepcopy(loop))
      loop["vars"]["cfg"]["mutated"] = True
      loop["outputs"]["injected"] = {"bad": 1}
      loop["prev"]["injected"] = {"bad": 1}
      payload["a_val"] = loop["index"] * 10
      payload["meta"] = {"tags": [loop["index"]]}
      return payload, f"a-{loop['index']}"

    def branch_b(payload, loop=None):
      del payload
      self.assertIsNotNone(loop)
      observed.append(copy.deepcopy(loop))
      return {}, f"b-{loop['index']}"

    def maybe_skip(payload, loop=None):
      del payload
      self.assertIsNotNone(loop)
      return {"ran_at": loop["index"]}, "maybe"

    def join_step(payload, loop=None):
      del payload
      self.assertIsNotNone(loop)
      observed.append(copy.deepcopy(loop))
      prev_total = loop["prev"].get("join", {}).get("total", 0)
      cur_a = loop["outputs"]["branch_a"]["a_val"]
      loop["outputs"]["branch_a"]["meta"]["tags"].append("corrupted")
      if "join" in loop["prev"]:
        loop["prev"]["join"]["total"] = -999
      if "branch_a" in loop["prev"]:
        loop["prev"]["branch_a"]["meta"]["tags"].append("corrupted_prev")
      return {"total": prev_total + cur_a}, f"join-{loop['index']}"

    mod_name = "oss_loop_kw_mod"
    mod: Any = types.ModuleType(mod_name)
    mod.branch_a = branch_a
    mod.branch_b = branch_b
    mod.maybe_skip = maybe_skip
    mod.join_step = join_step

    for max_conc in (1, 2):
      with self.subTest(max_concurrency=max_conc):
        observed.clear()

        wf = schema.Lightflow.from_dict({
            "name": f"oss_loop_kw_c{max_conc}",
            "max_concurrency": max_conc,
            "strict_expressions": True,
            "actions": [
                {"id": "a", "python_import": f"{mod_name}.branch_a"},
                {"id": "b", "python_import": f"{mod_name}.branch_b"},
                {"id": "m", "python_import": f"{mod_name}.maybe_skip"},
                {"id": "j", "python_import": f"{mod_name}.join_step"},
            ],
            "stages": [{
                "name": "refine",
                "repeat_until": {
                    "max_iterations": 3,
                    "until": "false",
                    "on_max_iterations": "COMPLETE",
                    "iteration_vars": {
                        "step_num": [1.0, 2.0, 3.0],
                        "weight": [1.5, 2.5, 3.5],
                        "cfg": [{"tag": "x"}, {"tag": "y"}, {"tag": "z"}],
                    },
                    "stages": [
                        {
                            "name": "branch_a",
                            "python_action": {"action_id": "a"},
                        },
                        {
                            "name": "branch_b",
                            "python_action": {"action_id": "b"},
                        },
                        {
                            "name": "maybe_skip",
                            "run_after": ["branch_a"],
                            "run_if": "loop.index != 2",
                            "python_action": {"action_id": "m"},
                        },
                        {
                            "name": "join",
                            "run_after": ["branch_a", "branch_b", "maybe_skip"],
                            "trigger_rule": "NONE_FAILED",
                            "python_action": {"action_id": "j"},
                        },
                    ],
                },
            }],
        })
        eng = engine.LightflowEngine(wf)
        eng.compile()
        spec = eng.loop_metadata.get_collector("refine")
        self.assertIsNotNone(spec)
        with self.assertRaises(KeyError):
          spec.vars_for_iteration(0)
        with self.assertRaises(KeyError):
          spec.vars_for_iteration(4)
        with self.assertRaises(KeyError):
          spec.vars_for_iteration(True)

        with (
            mock.patch.dict(sys.modules, {mod_name: mod}),
            contextlib.redirect_stdout(io.StringIO()),
        ):
          pp = eng.execute(schema.Passport())

        by_key = {(o["index"], o["stage"]): o for o in observed}
        a1 = by_key[(1, "branch_a")]
        self.assertEqual(a1["name"], "refine")
        self.assertEqual(a1["max_iterations"], 3)
        self.assertTrue(a1["is_first"])
        self.assertFalse(a1["is_last"])
        self.assertEqual(a1["vars"]["step_num"], 1)
        self.assertIs(type(a1["vars"]["step_num"]), int)
        self.assertEqual(a1["vars"]["weight"], 1.5)
        self.assertEqual(a1["vars"]["cfg"], {"tag": "x"})
        self.assertEqual(a1["outputs"], {})
        self.assertEqual(a1["prev"], {})

        self.assertNotIn("branch_a", by_key[(1, "branch_b")]["outputs"])
        j1 = by_key[(1, "join")]
        self.assertEqual(
            j1["outputs"]["branch_a"], {"a_val": 10, "meta": {"tags": [1]}}
        )
        self.assertEqual(j1["outputs"]["branch_b"], {})
        self.assertEqual(j1["outputs"]["maybe_skip"], {"ran_at": 1})
        self.assertEqual(j1["prev"], {})

        a2 = by_key[(2, "branch_a")]
        self.assertFalse(a2["is_first"])
        self.assertFalse(a2["is_last"])
        self.assertEqual(a2["vars"]["cfg"], {"tag": "y"})
        self.assertEqual(a2["prev"]["branch_b"], {})
        self.assertEqual(a2["prev"]["join"], {"total": 10})
        j2 = by_key[(2, "join")]
        self.assertNotIn("maybe_skip", j2["outputs"])
        self.assertEqual(j2["outputs"]["branch_b"], {})

        j3 = by_key[(3, "join")]
        self.assertTrue(j3["is_last"])
        self.assertNotIn("maybe_skip", j3["prev"])
        self.assertEqual(j3["prev"]["join"], {"total": 30})
        self.assertEqual(j3["prev"]["branch_b"], {})

        self.assertEqual(spec.vars_for_iteration(1)["cfg"], {"tag": "x"})
        final_p = engine.payload_to_dict(pp.payload)
        self.assertNotIn("loop", final_p)
        self.assertNotIn("loop", final_p["outputs"]["refine__1__branch_a"])
        self.assertEqual(
            final_p["outputs"]["refine__1__branch_a"]["meta"]["tags"], [1]
        )
        self.assertEqual(final_p["outputs"]["refine__1__join"]["total"], 10)
        self.assertEqual(
            final_p["outputs"]["refine"]["last"]["join"], {"total": 60}
        )

  def test_repeat_until_loop_kwarg_signature_opt_in_matrix(self) -> None:
    def fn_default(payload, loop=None):
      return {}

    def fn_kwonly(payload, *, loop=None):
      return {}

    def fn_mixed(payload, dry_run=False, loop=None, **kw):
      return {}

    def fn_varargs(*args, loop=None):
      return {}

    def fn_required(payload, loop):
      return {}

    def fn_partial_target(cfg, payload, loop=None):
      return {}

    class CallableObj:
      """Callable helper covering __call__, classmethod, and staticmethod."""

      def __call__(self, payload, loop=None):
        return {}

      @classmethod
      def cls_accept(cls, payload, loop=None):
        return {}

      @classmethod
      def cls_no_loop(cls, payload):
        return {}

      @staticmethod
      def static_accept(payload, loop=None):
        return {}

      @staticmethod
      def static_no_loop(payload):
        return {}

    def fn_flagged(*args, **kwargs):
      return {}

    setattr(fn_flagged, "supports_loop", True)

    def fn_opt_out(payload, loop=None, extra=0):
      return {}

    setattr(fn_opt_out, "supports_loop", False)

    def fn_truthy_nonbool(*args, **kwargs):
      return {}

    setattr(fn_truthy_nonbool, "supports_loop", 1)

    def fn_no_loop(payload):
      return {}

    def fn_kwargs_only(payload, **kwargs):
      return {}

    def fn_dry_kwargs(payload, dry_run=False, **static_kwargs):
      return {}

    def fn_slot0(loop):
      return {}

    def fn_slot0_two(loop, payload=None):
      return {}

    def fn_posonly(payload, loop=None, /):
      return {}

    def fn_var_pos(payload, *loop):
      return {}

    def fn_var_kw(payload, **loop):
      return {}

    for pos_fn in (
        fn_default,
        fn_kwonly,
        fn_mixed,
        fn_varargs,
        fn_required,
        functools.partial(fn_partial_target, "cfg"),
        functools.partial(fn_flagged, extra=1),
        CallableObj(),
        CallableObj.cls_accept,
        CallableObj.static_accept,
        fn_flagged,
    ):
      self.assertTrue(
          engine.executor_lib._callable_accepts_kwarg(
              pos_fn, "loop", "supports_loop"
          )
      )

    for neg_fn in (
        fn_no_loop,
        fn_kwargs_only,
        fn_dry_kwargs,
        fn_slot0,
        fn_slot0_two,
        fn_posonly,
        fn_var_pos,
        fn_var_kw,
        functools.partial(fn_default, loop="bound"),
        functools.partial(fn_default, "bound_payload"),
        functools.partial(fn_opt_out, extra=1),
        functools.partial(fn_flagged, loop="pinned"),
        fn_opt_out,
        fn_truthy_nonbool,
        CallableObj.cls_no_loop,
        CallableObj.static_no_loop,
        dict,
        int,
        mock.Mock(),
    ):
      self.assertFalse(
          engine.executor_lib._callable_accepts_kwarg(
              neg_fn, "loop", "supports_loop"
          )
      )

    seen: dict[str, Any] = {}

    def legacy_kw(payload, **kwargs):
      seen["legacy_kw"] = dict(kwargs)
      return {"ok": True}

    def flagged_wrapper(*args, **kwargs):
      seen["flagged"] = kwargs.get("loop")
      return {"ok": True}

    setattr(flagged_wrapper, "supports_loop", True)

    def outer_opt(payload, loop=None):
      seen["outer_opt"] = loop
      return {"ok": True}

    def outer_req(payload, loop):
      seen["outer_req"] = loop
      return {"ok": True}

    mod_name = "oss_loop_sig_mod"
    mod: Any = types.ModuleType(mod_name)
    mod.legacy_kw = legacy_kw
    mod.flagged_wrapper = flagged_wrapper
    mod.outer_opt = outer_opt
    mod.outer_req = outer_req

    wf = schema.Lightflow.from_dict({
        "name": "oss_sig_wf",
        "actions": [
            {"id": "leg", "python_import": f"{mod_name}.legacy_kw"},
            {"id": "flg", "python_import": f"{mod_name}.flagged_wrapper"},
            {"id": "out_opt", "python_import": f"{mod_name}.outer_opt"},
            {"id": "out_req", "python_import": f"{mod_name}.outer_req"},
        ],
        "stages": [
            {
                "name": "outside_default",
                "python_action": {"action_id": "out_opt"},
            },
            {
                "name": "outside_manual",
                "python_action": {
                    "action_id": "out_req",
                    "static_kwargs": {"loop": "manual"},
                },
            },
            {
                "name": "lp",
                "repeat_until": {
                    "max_iterations": 1,
                    "until": "true",
                    "stages": [
                        {
                            "name": "leg_s",
                            "python_action": {
                                "action_id": "leg",
                                "static_kwargs": {"mode": "fast"},
                            },
                        },
                        {
                            "name": "flg_s",
                            "python_action": {"action_id": "flg"},
                        },
                    ],
                },
            },
        ],
    })
    eng = engine.LightflowEngine(wf)
    eng.compile()
    with (
        mock.patch.dict(sys.modules, {mod_name: mod}),
        contextlib.redirect_stdout(io.StringIO()),
    ):
      eng.execute(schema.Passport())
    self.assertEqual(seen["legacy_kw"], {"mode": "fast"})
    self.assertNotIn("loop", seen["legacy_kw"])
    self.assertEqual(seen["flagged"]["stage"], "flg_s")
    self.assertIsNone(seen["outer_opt"])
    self.assertEqual(seen["outer_req"], "manual")

    wf_bad = schema.Lightflow.from_dict({
        "name": "oss_sig_wf_bad",
        "actions": [
            {"id": "out_req", "python_import": f"{mod_name}.outer_req"}
        ],
        "stages": [{"name": "s1", "python_action": {"action_id": "out_req"}}],
    })
    eng_bad = engine.LightflowEngine(wf_bad)
    eng_bad.compile()
    with (
        mock.patch.dict(sys.modules, {mod_name: mod}),
        self.assertRaises(TypeError),
    ):
      eng_bad._execute_action("s1", wf_bad.stages[0].python_action, {})

  def test_repeat_until_loop_static_kwargs_collision_and_hints(self) -> None:
    for kind, inner_stage in (
        (
            "python",
            {
                "name": "s1",
                "python_action": {
                    "action_id": "act",
                    "static_kwargs": {"loop": 1},
                },
            },
        ),
        (
            "poll",
            {
                "name": "s1",
                "polling_policy": {
                    "condition": "payload.outputs.s1.ok == true",
                    "poll_tick_action": {
                        "action_id": "act",
                        "static_kwargs": {"loop": 1},
                    },
                },
            },
        ),
        (
            "rollback",
            {
                "name": "s1",
                "python_action": {"action_id": "act"},
                "rollback_action": {
                    "action_id": "act",
                    "static_kwargs": {"loop": 1},
                },
            },
        ),
    ):
      with self.subTest(kind=kind):
        wf = schema.Lightflow.from_dict({
            "name": f"oss_col_{kind}",
            "actions": [{"id": "act", "python_import": "mods.f"}],
            "stages": [{
                "name": "lp",
                "repeat_until": {
                    "max_iterations": 1,
                    "until": "true",
                    "stages": [inner_stage],
                },
            }],
        })
        with self.assertRaisesRegex(
            engine.EngineError, "cannot declare reserved key 'loop'"
        ):
          engine.LightflowEngine(wf).compile()

    wf_ok = schema.Lightflow.from_dict({
        "name": "oss_loop_key_ok",
        "actions": [{"id": "act", "python_import": "mods.f"}],
        "stages": [
            {
                "name": "outer",
                "python_action": {
                    "action_id": "act",
                    "static_kwargs": {"loop": "custom"},
                },
            },
            {
                "name": "lp",
                "repeat_until": {
                    "max_iterations": 1,
                    "until": "true",
                    "stages": [{
                        "name": "s1",
                        "python_action": {
                            "action_id": "act",
                            "dry_run_output": {"loop": "val"},
                        },
                    }],
                },
            },
        ],
    })
    engine.LightflowEngine(wf_ok).compile()

    for expr, pattern in (
        ("${loop.prev.s1.x}", "declare `loop=None`"),
        ("${payload.x}", "loop\\['outputs'\\]"),
    ):
      wf_h = schema.Lightflow.from_dict({
          "name": "oss_hint_wf",
          "actions": [{"id": "act", "python_import": "mods.f"}],
          "stages": [{
              "name": "lp",
              "repeat_until": {
                  "max_iterations": 2,
                  "until": "true",
                  "stages": [{
                      "name": "s1",
                      "python_action": {
                          "action_id": "act",
                          "static_kwargs": {"v": expr},
                      },
                  }],
              },
          }],
      })
      with self.assertRaisesRegex(engine.EngineError, pattern):
        engine.LightflowEngine(wf_h).compile()

  def test_repeat_until_loop_kwarg_rollback_retry_polling_and_secrets(
      self,
  ) -> None:
    retry_seen: list[dict[str, Any]] = []
    retry_attempts = {"n": 0}

    def retry_act(payload, loop=None):
      self.assertIsNotNone(loop)
      retry_seen.append(copy.deepcopy(loop["outputs"]))
      retry_attempts["n"] += 1
      return {"ok": retry_attempts["n"] >= 2, "attempt": retry_attempts["n"]}

    rb_seen: list[dict[str, Any]] = []

    def fail_pc_act(payload, loop=None):
      return {"created_id": "res-42", "ok": False}

    def crash_act(payload, loop=None):
      raise RuntimeError("boom_before_return")

    def rb_act(payload, loop=None):
      self.assertIsNotNone(loop)
      rb_seen.append(copy.deepcopy(loop))
      return {"cleaned": True}

    poll_seen: list[dict[str, Any]] = []

    def poll_tick(payload, loop=None):
      self.assertIsNotNone(loop)
      poll_seen.append(copy.deepcopy(loop))
      prior_ticks = loop["outputs"].get("wait", {}).get("ticks", 0)
      cur = prior_ticks + 1
      return {"ticks": cur, "done": cur >= 3}

    secret_val = "OSS_LOOP_CTX_TOP_SECRET_8821"

    def emit_sec(payload, loop=None):
      return {"api_token": secret_val}

    def leak_sec(payload, loop=None):
      self.assertIsNotNone(loop)
      tok = loop["outputs"]["emit"]["api_token"]
      if not loop["is_first"]:
        prev_tok = loop["prev"]["emit"]["api_token"]
        raise RuntimeError(f"failed with {tok} and {prev_tok}")
      return {"ok": True}, f"saw {tok}"

    mod_name = "oss_loop_edge_mod"
    mod: Any = types.ModuleType(mod_name)
    mod.retry_act = retry_act
    mod.fail_pc_act = fail_pc_act
    mod.crash_act = crash_act
    mod.rb_act = rb_act
    mod.poll_tick = poll_tick
    mod.emit_sec = emit_sec
    mod.leak_sec = leak_sec

    with mock.patch.dict(sys.modules, {mod_name: mod}):
      wf_r = schema.Lightflow.from_dict({
          "name": "oss_retry_loop",
          "actions": [{"id": "r", "python_import": f"{mod_name}.retry_act"}],
          "stages": [{
              "name": "lp",
              "repeat_until": {
                  "max_iterations": 1,
                  "until": "true",
                  "stages": [{
                      "name": "work",
                      "post_condition": "payload.outputs.work.ok == true",
                      "python_action": {"action_id": "r"},
                      "retry_policy": {
                          "max_attempts": 2,
                          "initial_backoff_seconds": 1,
                      },
                  }],
              },
          }],
      })
      eng_r = engine.LightflowEngine(wf_r)
      eng_r.compile()
      with (
          mock.patch.object(time, "sleep"),
          contextlib.redirect_stdout(io.StringIO()),
      ):
        eng_r.execute(schema.Passport())
      self.assertEqual(retry_seen, [{}, {}])

      for mode, act_id, expect_self in (
          ("pc_fail", "fpc", True),
          ("crash", "cr", False),
      ):
        rb_seen.clear()
        wf_rb = schema.Lightflow.from_dict({
            "name": f"oss_rb_{mode}",
            "actions": [
                {"id": "fpc", "python_import": f"{mod_name}.fail_pc_act"},
                {"id": "cr", "python_import": f"{mod_name}.crash_act"},
                {"id": "rb", "python_import": f"{mod_name}.rb_act"},
            ],
            "stages": [{
                "name": "lp",
                "repeat_until": {
                    "max_iterations": 1,
                    "until": "true",
                    "stages": [{
                        "name": "work",
                        "post_condition": "payload.outputs.work.ok == true",
                        "python_action": {"action_id": act_id},
                        "rollback_action": {"action_id": "rb"},
                    }],
                },
            }],
        })
        eng_rb = engine.LightflowEngine(wf_rb)
        eng_rb.compile()
        with contextlib.redirect_stdout(io.StringIO()):
          eng_rb.execute(schema.Passport())
        self.assertEqual(len(rb_seen), 1)
        self.assertEqual(rb_seen[0]["stage"], "work")
        if expect_self:
          self.assertEqual(
              rb_seen[0]["outputs"]["work"],
              {"created_id": "res-42", "ok": False},
          )
        else:
          self.assertNotIn("work", rb_seen[0]["outputs"])

      rb_seen.clear()
      wf_sub = schema.Lightflow.from_dict({
          "name": "oss_sub_rb",
          "actions": [{"id": "rb", "python_import": f"{mod_name}.rb_act"}],
          "stages": [{
              "name": "lp",
              "repeat_until": {
                  "max_iterations": 1,
                  "until": "true",
                  "stages": [{
                      "name": "audit",
                      "post_condition": "payload.outputs.audit.ok == true",
                      "subagent_action": {"prompt_template": "Audit"},
                      "rollback_action": {"action_id": "rb"},
                  }],
              },
          }],
      })
      eng_sub = engine.LightflowEngine(
          wf_sub, subagent_executor=lambda req: {"ok": False, "draft": "v1"}
      )
      eng_sub.compile()
      with contextlib.redirect_stdout(io.StringIO()):
        eng_sub.execute(schema.Passport())
      self.assertEqual(len(rb_seen), 1)
      self.assertEqual(
          rb_seen[0]["outputs"]["audit"], {"ok": False, "draft": "v1"}
      )

      rb_seen.clear()
      wf_gate = schema.Lightflow.from_dict({
          "name": "oss_gate_rb",
          "actions": [{"id": "rb", "python_import": f"{mod_name}.rb_act"}],
          "stages": [{
              "name": "lp",
              "repeat_until": {
                  "max_iterations": 1,
                  "until": "true",
                  "stages": [{
                      "name": "gate",
                      "operator_action": {"instructions_template": "Approve?"},
                      "rollback_action": {"action_id": "rb"},
                  }],
              },
          }],
      })
      eng_g = engine.LightflowEngine(wf_gate)
      eng_g.compile()
      pp_g = schema.Passport()
      with contextlib.redirect_stdout(io.StringIO()):
        with self.assertRaises(engine.OperatorActionSuspended):
          eng_g.execute_stage("lp__1__gate", pp_g)
        p_dict = engine.payload_to_dict(pp_g.payload)
        eng_g.apply_stage_result(p_dict, "lp__1__gate", {"reason": "no"})
        engine.set_payload(pp_g.payload, p_dict)
        failed_st = engine.add_stamp(
            pp_g,
            "lp__1__gate",
            schema.StampStatus.FAILED,
            "rejected",
            reason=schema.Stamp.REJECTED,
        )
        st_g_exp = eng_g.get_stage("lp__1__gate")
        self.assertIsNotNone(st_g_exp)
        assert st_g_exp is not None
        eng_g.run_rollback_if_defined(
            "lp__1__gate", st_g_exp, pp_g, p_dict, failed_st
        )
      self.assertEqual(len(rb_seen), 1)
      self.assertEqual(rb_seen[0]["outputs"]["gate"], {"reason": "no"})

      wf_p = schema.Lightflow.from_dict({
          "name": "oss_poll_loop",
          "actions": [{"id": "pt", "python_import": f"{mod_name}.poll_tick"}],
          "stages": [{
              "name": "lp",
              "repeat_until": {
                  "max_iterations": 2,
                  "until": "false",
                  "stages": [{
                      "name": "wait",
                      "polling_policy": {
                          "condition": "payload.outputs.wait.done == true",
                          "interval_seconds": 1,
                          "timeout_seconds": 30,
                          "max_attempts": 2,
                          "poll_tick_action": {"action_id": "pt"},
                      },
                  }],
              },
          }],
      })
      eng_p = engine.LightflowEngine(wf_p)
      eng_p.compile()
      pp_p = schema.Passport()
      with (
          mock.patch.object(time, "sleep"),
          contextlib.redirect_stdout(io.StringIO()),
      ):
        eng_p.execute(pp_p)
        engine.add_stamp(
            pp_p,
            "lp__1__wait",
            schema.StampStatus.PENDING,
            "resumed",
            reason=schema.Stamp.POLL_RESUME,
        )
        eng_p.execute(pp_p)
        engine.add_stamp(
            pp_p,
            "lp__2__wait",
            schema.StampStatus.PENDING,
            "resumed",
            reason=schema.Stamp.POLL_RESUME,
        )
        eng_p.execute(pp_p)
      self.assertNotIn("wait", poll_seen[0]["outputs"])
      self.assertEqual(
          poll_seen[1]["outputs"]["wait"], {"ticks": 1, "done": False}
      )
      self.assertEqual(
          poll_seen[2]["outputs"]["wait"], {"ticks": 2, "done": False}
      )
      self.assertEqual(poll_seen[3]["index"], 2)
      self.assertNotIn("wait", poll_seen[3]["outputs"])
      self.assertEqual(poll_seen[3]["prev"]["wait"], {"ticks": 3, "done": True})

      rb_seen.clear()
      poll_crash_n = {"n": 0}

      def poll_crash_tick(payload, loop=None):
        self.assertIsNotNone(loop)
        poll_crash_n["n"] += 1
        if poll_crash_n["n"] == 1:
          return {"job_id": "job-7", "done": False}
        raise RuntimeError("poll_tick_2_boom")

      mod.poll_crash_tick = poll_crash_tick
      wf_prb = schema.Lightflow.from_dict({
          "name": "oss_poll_rb_loop",
          "actions": [
              {"id": "pc", "python_import": f"{mod_name}.poll_crash_tick"},
              {"id": "rb", "python_import": f"{mod_name}.rb_act"},
          ],
          "stages": [{
              "name": "lp",
              "repeat_until": {
                  "max_iterations": 1,
                  "until": "true",
                  "stages": [{
                      "name": "wait",
                      "python_action": {"action_id": "pc"},
                      "polling_policy": {
                          "condition": "payload.outputs.wait.done == true",
                          "interval_seconds": 1,
                          "timeout_seconds": 30,
                      },
                      "rollback_action": {"action_id": "rb"},
                  }],
              },
          }],
      })
      eng_prb = engine.LightflowEngine(wf_prb)
      eng_prb.compile()
      with (
          mock.patch.object(time, "sleep"),
          contextlib.redirect_stdout(io.StringIO()),
      ):
        eng_prb.execute(schema.Passport())
      self.assertEqual(len(rb_seen), 1)
      self.assertEqual(rb_seen[0]["stage"], "wait")
      self.assertEqual(
          rb_seen[0]["outputs"]["wait"], {"job_id": "job-7", "done": False}
      )

      wf_s = schema.Lightflow.from_dict({
          "name": "oss_sec_loop",
          "secret_keys": ["api_token"],
          "actions": [
              {"id": "em", "python_import": f"{mod_name}.emit_sec"},
              {"id": "lk", "python_import": f"{mod_name}.leak_sec"},
          ],
          "stages": [{
              "name": "lp",
              "repeat_until": {
                  "max_iterations": 2,
                  "until": "false",
                  "stages": [
                      {"name": "emit", "python_action": {"action_id": "em"}},
                      {
                          "name": "check",
                          "run_after": ["emit"],
                          "python_action": {"action_id": "lk"},
                      },
                  ],
              },
          }],
      })
      eng_s = engine.LightflowEngine(wf_s)
      eng_s.compile()
      sec_buf = io.StringIO()
      with contextlib.redirect_stdout(sec_buf):
        pp_s = eng_s.execute(schema.Passport())
      self.assertNotIn(secret_val, sec_buf.getvalue())
      for st in pp_s.stamps:
        self.assertNotIn(secret_val, st.message)
      completed_check = [
          s
          for s in pp_s.stamps
          if s.stage_name == "lp__1__check"
          and s.status == schema.StampStatus.COMPLETED
      ]
      self.assertEqual(len(completed_check), 1)
      self.assertEqual(completed_check[0].message, "saw <redacted>")
      failed_stamps = [
          s
          for s in pp_s.stamps
          if s.stage_name == "lp__2__check"
          and s.status == schema.StampStatus.FAILED
      ]
      self.assertEqual(len(failed_stamps), 1)
      self.assertIn(
          "failed with <redacted> and <redacted>", failed_stamps[0].message
      )

      def fail_sec_pc(payload, loop=None):
        return {"api_token": secret_val, "ok": False}

      def rb_sec(payload, loop=None):
        self.assertIsNotNone(loop)
        tok = loop["outputs"]["work"]["api_token"]
        return {"cleaned": True}, f"rolled back {tok}"

      mod.fail_sec_pc = fail_sec_pc
      mod.rb_sec = rb_sec
      wf_rbs = schema.Lightflow.from_dict({
          "name": "oss_rb_sec_loop",
          "secret_keys": ["api_token"],
          "actions": [
              {"id": "w", "python_import": f"{mod_name}.fail_sec_pc"},
              {"id": "rb", "python_import": f"{mod_name}.rb_sec"},
          ],
          "stages": [{
              "name": "lp",
              "repeat_until": {
                  "max_iterations": 1,
                  "until": "true",
                  "stages": [{
                      "name": "work",
                      "post_condition": "payload.outputs.work.ok == true",
                      "python_action": {"action_id": "w"},
                      "rollback_action": {"action_id": "rb"},
                  }],
              },
          }],
      })
      eng_rbs = engine.LightflowEngine(wf_rbs)
      eng_rbs.compile()
      rbs_buf = io.StringIO()
      with contextlib.redirect_stdout(rbs_buf):
        pp_rbs = eng_rbs.execute(schema.Passport())
      self.assertNotIn(secret_val, rbs_buf.getvalue())
      for st in pp_rbs.stamps:
        self.assertNotIn(secret_val, st.message)

      bump_seen: list[dict[str, Any]] = []

      def bump_act(payload, loop=None):
        self.assertIsNotNone(loop)
        bump_seen.append(copy.deepcopy(loop))
        return {
            "score": loop["vars"]["target_score"],
            "prev_score": loop["prev"].get("score", {}).get("score", 0),
        }

      mod.bump_act = bump_act

      def _make_bump_wf(n: int, scores: list[int]) -> schema.Lightflow:
        return schema.Lightflow.from_dict({
            "name": "oss_bump_loop",
            "actions": [{"id": "b", "python_import": f"{mod_name}.bump_act"}],
            "stages": [{
                "name": "lp",
                "repeat_until": {
                    "max_iterations": n,
                    "until": "payload.outputs.score.score >= 9",
                    "on_max_iterations": "FAIL",
                    "iteration_vars": {"target_score": scores},
                    "stages": [
                        {"name": "score", "python_action": {"action_id": "b"}}
                    ],
                },
            }],
        })

      eng_b1 = engine.LightflowEngine(_make_bump_wf(1, [5]))
      eng_b1.compile()
      pp_b = schema.Passport()
      with contextlib.redirect_stdout(io.StringIO()):
        eng_b1.execute(pp_b)
      eng_b2 = engine.LightflowEngine(_make_bump_wf(2, [5, 10]))
      eng_b2.compile()
      engine.add_stamp(pp_b, "lp", schema.StampStatus.PENDING, "re-armed")
      with contextlib.redirect_stdout(io.StringIO()):
        eng_b2.execute(pp_b)
      self.assertEqual(len(bump_seen), 2)
      self.assertEqual(bump_seen[1]["index"], 2)
      self.assertEqual(bump_seen[1]["max_iterations"], 2)
      self.assertEqual(bump_seen[1]["vars"], {"target_score": 10})
      self.assertEqual(bump_seen[1]["prev"]["score"]["score"], 5)

  def test_issue59_iter1_unreachable_prev_and_and_expr_folding(self) -> None:
    with tempfile.TemporaryDirectory() as tmp:
      init_mesh = os.path.join(tmp, "init.blend")
      with open(init_mesh, "w", encoding="utf-8") as f:
        f.write("mesh-v1")
      prompts_seen: list[tuple[str, str, list[str]]] = []

      def sub_exec(req):
        prompts_seen.append(
            (req.stage_name, req.prompt, list(req.context_files))
        )
        if req.stage_name.endswith("__build_initial"):
          return {"mesh": init_mesh, "score": 6}
        if req.stage_name.endswith("__plan"):
          return {"plan": "fix_uv"}
        if req.stage_name.endswith("__refine"):
          return {"mesh": "refined.blend", "score": 9}
        return {"ok": True}

      wf = schema.Lightflow.from_dict({
          "name": "oss_issue59_wf",
          "strict_expressions": True,
          "stages": [{
              "name": "craft",
              "repeat_until": {
                  "max_iterations": 3,
                  "until": (
                      "(succeeded('build_initial') &&"
                      " payload.outputs.build_initial.score >= 9) ||"
                      " (succeeded('refine') && payload.outputs.refine.score"
                      " >= 9)"
                  ),
                  "stages": [
                      {
                          "name": "refine",
                          "run_after": ["plan"],
                          "run_if": "loop.prev.build_initial.score < 9",
                          "post_condition": (
                              "payload.outputs.refine.score >"
                              " loop.prev.build_initial.score"
                          ),
                          "subagent_action": {
                              "prompt_template": (
                                  "Refine ${loop.prev.build_initial.mesh} via"
                                  " ${payload.outputs.plan.plan}"
                              ),
                              "context_files": ["loop.prev.build_initial.mesh"],
                          },
                      },
                      {
                          "name": "build_initial",
                          "run_if": "loop.is_first",
                          "subagent_action": {
                              "prompt_template": "Build initial mesh"
                          },
                      },
                      {
                          "name": "plan",
                          "run_if": "!loop.is_first",
                          "subagent_action": {
                              "prompt_template": (
                                  "Plan fixes for"
                                  " ${loop.prev.build_initial.mesh}"
                              ),
                              "role_template": (
                                  "Planner after"
                                  " ${loop.prev.build_initial.mesh}"
                              ),
                          },
                      },
                  ],
              },
          }],
      })
      eng = engine.LightflowEngine(wf, subagent_executor=sub_exec)
      eng.compile()
      by_name = {st.name: st for st in eng.workflow.stages}
      self.assertEqual(by_name["craft__1__refine"].run_if, "false")
      self.assertEqual(by_name["craft__2__build_initial"].run_if, "false")
      self.assertEqual(by_name["craft__3__build_initial"].run_if, "false")
      self.assertIsNone(
          eng.loop_metadata.until_guard_for_stage("craft__2__build_initial")
      )
      self.assertNotIn("&& (true)", by_name["craft__2__plan"].run_if)
      self.assertIsNotNone(
          eng.loop_metadata.until_guard_for_stage("craft__2__plan")
      )
      craft_spec = eng.loop_metadata.get_collector("craft")
      self.assertIsNotNone(craft_spec)
      assert craft_spec is not None
      self.assertEqual(craft_spec.reachable_iterations("build_initial"), 1)
      self.assertEqual(craft_spec.reachable_iterations("plan"), 2)
      self.assertEqual(craft_spec.reachable_iterations("refine"), 2)

      with contextlib.redirect_stdout(io.StringIO()):
        pp = eng.execute(schema.Passport())
      final_p = engine.payload_to_dict(pp.payload)
      self.assertEqual(final_p["outputs"]["craft"]["iterations_run"], 2)
      self.assertTrue(final_p["outputs"]["craft"]["converged"])
      self.assertEqual(
          [p[0] for p in prompts_seen],
          ["craft__1__build_initial", "craft__2__plan", "craft__2__refine"],
      )
      self.assertIn(init_mesh, prompts_seen[1][1])
      self.assertIn("fix_uv", prompts_seen[2][1])
      self.assertEqual(prompts_seen[2][2], [os.path.realpath(init_mesh)])
      init2_stamps = [
          s for s in pp.stamps if s.stage_name == "craft__2__build_initial"
      ]
      self.assertEqual(len(init2_stamps), 1)
      self.assertEqual(init2_stamps[0].message, "Skipped via condition: false")

    wf_typo = schema.Lightflow.from_dict({
        "name": "oss_i59_typo",
        "stages": [{
            "name": "lp",
            "repeat_until": {
                "max_iterations": 2,
                "until": "true",
                "stages": [{
                    "name": "s1",
                    "run_if": "!loop.is_first",
                    "subagent_action": {
                        "prompt_template": "${loop.prev.ghost.x}"
                    },
                }],
            },
        }],
    })
    with self.assertRaisesRegex(engine.EngineError, "unknown inner stage"):
      engine.LightflowEngine(wf_typo).compile()

    for rule in ("NONE_FAILED", "ALL_DONE"):
      wf_nf = schema.Lightflow.from_dict({
          "name": f"oss_i59_{rule}",
          "stages": [{
              "name": "lp",
              "repeat_until": {
                  "max_iterations": 2,
                  "until": "true",
                  "stages": [
                      {
                          "name": "a",
                          "run_if": "!loop.is_first",
                          "subagent_action": {"prompt_template": "A"},
                      },
                      {
                          "name": "join",
                          "run_after": ["a"],
                          "trigger_rule": rule,
                          "subagent_action": {
                              "prompt_template": "${loop.prev.a.x}"
                          },
                      },
                  ],
              },
          }],
      })
      with self.assertRaisesRegex(
          engine.EngineError, "unconditionally on iteration 1"
      ):
        engine.LightflowEngine(wf_nf).compile()

    wf_dead = schema.Lightflow.from_dict({
        "name": "oss_i59_all_dead_iter",
        "stages": [{
            "name": "lp",
            "repeat_until": {
                "max_iterations": 3,
                "until": "false",
                "stages": [{
                    "name": "step",
                    "run_if": "loop.index != 2",
                    "subagent_action": {"prompt_template": "Go"},
                }],
            },
        }],
    })
    eng_dead = engine.LightflowEngine(wf_dead)
    eng_dead.compile()
    dead_spec = eng_dead.loop_metadata.get_collector("lp")
    self.assertIsNotNone(dead_spec)
    assert dead_spec is not None
    self.assertEqual(dead_spec.reachable_iterations("step"), 1)

    wf_sk = schema.Lightflow.from_dict({
        "name": "oss_i59_sk",
        "actions": [{"id": "a", "python_import": "mods.f"}],
        "stages": [{
            "name": "lp",
            "repeat_until": {
                "max_iterations": 2,
                "until": "true",
                "stages": [{
                    "name": "s1",
                    "run_if": "!loop.is_first",
                    "python_action": {
                        "action_id": "a",
                        "static_kwargs": {"x": "${loop.prev.s1.v}"},
                    },
                }],
            },
        }],
    })
    with self.assertRaisesRegex(engine.EngineError, "loop\\.prev\\.\\*"):
      engine.LightflowEngine(wf_sk).compile()

  def test_live_loop_skip_logs_and_stamps_compact_continuation_guard(
      self,
  ) -> None:
    wf = schema.Lightflow.from_dict({
        "name": "oss_live_compact_skip",
        "stages": [{
            "name": "lp",
            "repeat_until": {
                "max_iterations": 3,
                "until": "payload.outputs.step.done == true",
                "stages": [{
                    "name": "step",
                    "run_if": "payload.go == true",
                    "subagent_action": {
                        "prompt_template": "Pass ${loop.index}",
                    },
                }],
            },
        }],
    })
    eng = engine.LightflowEngine(wf, subagent_executor=lambda _: {"done": True})
    eng.compile()
    pp = schema.Passport()
    engine.set_payload(pp.payload, {"go": True})
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
      eng.execute(pp)

    out = buf.getvalue()
    self.assertIn(
        "skipped: run_if is false"
        " (!(payload.outputs.step.done == true) && (payload.go == true))",
        out,
    )
    self.assertNotIn("!failed('lp__1__step')", out)
    self.assertNotIn("!skipped('lp__1__step')", out)

    skip_stamps = [
        s for s in pp.stamps if s.stage_name in ("lp__2__step", "lp__3__step")
    ]
    self.assertEqual(len(skip_stamps), 2)
    for st_skip in skip_stamps:
      self.assertEqual(
          st_skip.message,
          "Skipped via condition:"
          " !(payload.outputs.step.done == true) && (payload.go == true)",
      )

  def test_compact_run_if_hides_non_entry_join_and_collector_wrappers(
      self,
  ) -> None:
    wf = schema.Lightflow.from_dict({
        "name": "oss_split_phase_compact",
        "stages": [
            {
                "name": "prep",
                "run_if": "payload.run_prep == true",
                "subagent_action": {"prompt_template": "Prep"},
            },
            {
                "name": "lp",
                "run_after": ["prep"],
                "repeat_until": {
                    "max_iterations": 2,
                    "until": "payload.outputs.join.done == true",
                    "stages": [
                        {
                            "name": "init",
                            "run_if": "loop.is_first",
                            "subagent_action": {"prompt_template": "Init"},
                        },
                        {
                            "name": "refine",
                            "run_if": "!loop.is_first",
                            "subagent_action": {"prompt_template": "Refine"},
                        },
                        {
                            "name": "join",
                            "run_after": ["init", "refine"],
                            "trigger_rule": "NONE_FAILED",
                            "subagent_action": {"prompt_template": "Join"},
                        },
                    ],
                },
            },
        ],
    })
    eng = engine.LightflowEngine(wf, subagent_executor=lambda _: {"done": True})
    eng.compile()
    by_name = {s.name: s for s in eng.workflow.stages}
    col_disp, _, _ = eng.loop_metadata.compact_run_if(
        "lp", by_name["lp"].run_if
    )
    self.assertEqual(col_disp, "")
    join1_disp, is_entry_1, _ = eng.loop_metadata.compact_run_if(
        "lp__1__join", by_name["lp__1__join"].run_if
    )
    self.assertEqual(join1_disp, "")
    self.assertFalse(is_entry_1)
    join2_disp, is_entry, _ = eng.loop_metadata.compact_run_if(
        "lp__2__join", by_name["lp__2__join"].run_if
    )
    self.assertEqual(join2_disp, "!(payload.outputs.join.done == true)")
    self.assertFalse(is_entry)

    pp = schema.Passport()
    engine.set_payload(pp.payload, {"run_prep": True})
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
      eng.execute(pp)
    self.assertNotIn("succeeded('lp__2__", buf.getvalue())
    j2_stamps = [s for s in pp.stamps if s.stage_name == "lp__2__join"]
    self.assertEqual(len(j2_stamps), 1)
    self.assertEqual(
        j2_stamps[0].message,
        "Skipped via condition: !(payload.outputs.join.done == true)",
    )

    pp_skip = schema.Passport()
    engine.set_payload(pp_skip.payload, {"run_prep": False})
    skip_buf = io.StringIO()
    with contextlib.redirect_stdout(skip_buf):
      eng.execute(pp_skip)
    self.assertNotIn("succeeded(", skip_buf.getvalue())
    j1_skip = [s for s in pp_skip.stamps if s.stage_name == "lp__1__join"]
    self.assertEqual(len(j1_skip), 1)
    self.assertEqual(
        j1_skip[0].message,
        "Skipped via condition: upstream loop dependency skipped",
    )
    col_stamps = [s for s in pp_skip.stamps if s.stage_name == "lp"]
    self.assertEqual(len(col_stamps), 1)
    self.assertEqual(
        col_stamps[0].message,
        "Skipped via condition: upstream loop dependency skipped",
    )

    wf2 = schema.Lightflow.from_dict({
        "name": "oss_split_phase_outer_inner_compact",
        "stages": [
            {
                "name": "prep",
                "subagent_action": {"prompt_template": "Prep"},
            },
            {
                "name": "lp",
                "run_after": ["prep"],
                "run_if": "payload.allow_loop == true",
                "repeat_until": {
                    "max_iterations": 2,
                    "until": "payload.outputs.join.done == true",
                    "stages": [
                        {
                            "name": "init",
                            "run_if": "loop.is_first",
                            "subagent_action": {"prompt_template": "Init"},
                        },
                        {
                            "name": "join",
                            "run_after": ["init"],
                            "trigger_rule": "NONE_FAILED",
                            "run_if": "payload.allow_join == true",
                            "subagent_action": {"prompt_template": "Join"},
                        },
                    ],
                },
            },
        ],
    })
    eng2 = engine.LightflowEngine(
        wf2, subagent_executor=lambda _: {"done": True}
    )
    eng2.compile()
    by_name2 = {s.name: s for s in eng2.workflow.stages}
    self.assertEqual(
        eng2.loop_metadata.compact_run_if("lp", by_name2["lp"].run_if)[0],
        "payload.allow_loop == true",
    )
    self.assertEqual(
        eng2.loop_metadata.compact_run_if(
            "lp__1__join", by_name2["lp__1__join"].run_if
        )[0],
        "(payload.allow_loop == true) && (payload.allow_join == true)",
    )
    self.assertEqual(
        eng2.loop_metadata.compact_run_if(
            "lp__2__join", by_name2["lp__2__join"].run_if
        )[0],
        "!(payload.outputs.join.done == true) && (payload.allow_join == true)",
    )

  def test_loop_abort_skip_diagnostics_and_zero_iteration_collector(
      self,
  ) -> None:
    wf_fail = schema.Lightflow.from_dict({
        "name": "oss_loop_fail_skip_diag",
        "stages": [{
            "name": "lp",
            "repeat_until": {
                "max_iterations": 2,
                "until": "payload.outputs.step.done == true",
                "stages": [
                    {
                        "name": "step",
                        "post_condition": "payload.outputs.step.ok == true",
                        "subagent_action": {"prompt_template": "Step"},
                    },
                    {
                        "name": "cleanup",
                        "run_after": ["step"],
                        "trigger_rule": "ALL_DONE",
                        "subagent_action": {"prompt_template": "Cleanup"},
                    },
                ],
            },
        }],
    })
    eng_f = engine.LightflowEngine(
        wf_fail, subagent_executor=lambda _: {"ok": False, "done": False}
    )
    eng_f.compile()
    pp_f = schema.Passport()
    with contextlib.redirect_stdout(io.StringIO()):
      eng_f.execute(pp_f)
    latest_f = engine.latest_stamps_by_stage(pp_f.stamps)
    self.assertEqual(
        latest_f["lp__2__cleanup"].status,
        schema.StampStatus.SKIPPED,
    )
    self.assertIn(
        "previous iteration 1 of loop 'lp' failed",
        latest_f["lp__2__cleanup"].message,
    )

    wf_zero = schema.Lightflow.from_dict({
        "name": "oss_loop_zero_iter_diag",
        "stages": [{
            "name": "lp",
            "repeat_until": {
                "max_iterations": 2,
                "until": "payload.outputs.step.done == true",
                "stages": [{
                    "name": "step",
                    "run_if": "payload.flag == true",
                    "subagent_action": {"prompt_template": "Never"},
                }],
            },
        }],
    })
    eng_z = engine.LightflowEngine(
        wf_zero, subagent_executor=lambda _: {"done": False}
    )
    eng_z.compile()
    pp_z = schema.Passport()
    engine.set_payload(pp_z.payload, {"flag": False})
    with contextlib.redirect_stdout(io.StringIO()):
      eng_z.execute(pp_z)
    latest_z = engine.latest_stamps_by_stage(pp_z.stamps)
    self.assertIn(
        "iteration 1 of loop 'lp' skipped all stages",
        latest_z["lp__2__step"].message,
    )
    self.assertIn(
        "finished with no iterations executed", latest_z["lp"].message
    )


if __name__ == "__main__":
  unittest.main()
