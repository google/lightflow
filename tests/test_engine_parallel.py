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

"""Tests for OSS parallel execution, local imports, and cancellation."""

from __future__ import annotations

# pylint: disable=g-import-not-at-top,g-bad-import-order,missing-function-docstring,protected-access,unused-argument

import contextlib
import copy
import io
import os
import sys
import tempfile
import threading
import time
import types
import unittest
from typing import Any, Optional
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


class ParallelExecutionEngineTest(unittest.TestCase):
  """Tests for OSS parallel execution, local imports, and cancellation."""

  @contextlib.contextmanager
  def _blocked_worker(self, name: str, timeout: float = 10.0):
    """Yields `(worker, release_gate)` and reaps the daemon thread cleanly."""
    gate = threading.Event()
    worker = threading.Thread(
        target=lambda: gate.wait(timeout=timeout), daemon=True, name=name
    )
    worker.start()
    try:
      yield worker, gate
    finally:
      gate.set()
      worker.join(timeout=5.0)
      self.assertFalse(worker.is_alive())

  def _build_cancel_edge_engine(self):
    wf = schema.Lightflow.from_dict({
        "name": "cancel_edges_oss",
        "max_concurrency": 2,
        "strict_expressions": True,
        "actions": [
            {"id": "work", "python_import": "m.work"},
            {"id": "rb", "python_import": "m.rb"},
        ],
        "stages": [{
            "name": "s1",
            "timeout_seconds": 30,
            "python_action": {"action_id": "work"},
            "rollback_action": {"action_id": "rb"},
            "retry_policy": {
                "max_attempts": 2,
                "initial_backoff_seconds": 30,
            },
        }],
    })
    eng = engine.LightflowEngine(wf)
    eng.compile()
    st = eng.get_stage("s1")
    assert st is not None
    return eng, st

  def test_max_concurrency_validation_and_schema_roundtrip(self) -> None:
    wf = schema.Lightflow.from_dict({
        "name": "mc_oss",
        "max_concurrency": 4,
        "strict_expressions": True,
        "actions": [{"id": "a1", "python_import": "m.fn"}],
        "stages": [{"name": "s1", "python_action": {"action_id": "a1"}}],
    })
    self.assertEqual(engine.effective_max_concurrency(wf), 4)
    self.assertTrue(engine.is_outputs_only_lightflow(wf))
    self.assertEqual(wf.to_dict()["max_concurrency"], 4)
    self.assertEqual(engine.LightflowEngine(wf).compile(), ["s1"])
    # Override=1 on a parallel manifest is allowed while keeping outputs-only;
    # raising above the manifest ceiling is rejected.
    self.assertEqual(engine.effective_max_concurrency(wf, override=1), 1)
    with self.assertRaisesRegex(
        engine.EngineError, "manifest ceiling max_concurrency=4"
    ):
      engine.effective_max_concurrency(wf, override=5)

    yaml_wf = schema.parse_lightflow_text(
        """name: mc_yaml
max_concurrency: 3
strict_expressions: true
actions:
  - id: a1
    python_import: m.fn
stages:
  - name: s1
    python_action:
      action_id: a1
""",
        fmt="yaml",
    )
    self.assertEqual(engine.effective_max_concurrency(yaml_wf), 3)

    # max_concurrency > 1 without strict_expressions: true fails compile().
    no_strict = schema.Lightflow.from_dict({
        "name": "mc_no_strict",
        "max_concurrency": 2,
        "actions": [{"id": "a1", "python_import": "m.fn"}],
        "stages": [{"name": "s1", "python_action": {"action_id": "a1"}}],
    })
    with self.assertRaisesRegex(engine.EngineError, "strict_expressions"):
      engine.LightflowEngine(no_strict).compile()

    default_wf = schema.Lightflow.from_dict({
        "name": "mc_default",
        "actions": [{"id": "a1", "python_import": "m.fn"}],
        "stages": [{"name": "s1", "python_action": {"action_id": "a1"}}],
    })
    self.assertEqual(engine.effective_max_concurrency(default_wf), 1)
    self.assertFalse(engine.is_outputs_only_lightflow(default_wf))
    self.assertNotIn("max_concurrency", default_wf.to_dict())
    with self.assertRaisesRegex(engine.EngineError, "max_concurrency=1"):
      engine.effective_max_concurrency(default_wf, override=2)

    for bad_val in (0, -2, engine.MAX_CONCURRENCY_LIMIT + 1, True, 2.5):
      wf.max_concurrency = bad_val  # type: ignore[assignment]
      with self.assertRaisesRegex(engine.EngineError, "max_concurrency"):
        engine.LightflowEngine(wf).compile()

    for bad_schema_val in (True, False, 2.5, "four"):
      with self.assertRaisesRegex(ValueError, "whole number"):
        schema.Lightflow.from_dict({
            "name": "mc_bad_type",
            "max_concurrency": bad_schema_val,
            "actions": [],
            "stages": [],
        })

    # Polling condition reading flat payload.<key> without
    # payload.outputs.<self> is rejected at compile time under
    # max_concurrency > 1.
    bad_poll = schema.Lightflow.from_dict({
        "name": "bad_poll_oss",
        "max_concurrency": 2,
        "strict_expressions": True,
        "actions": [{"id": "tick", "python_import": "m.tick"}],
        "stages": [{
            "name": "wait_job",
            "polling_policy": {
                "poll_tick_action": {"action_id": "tick"},
                "condition": "payload.done == true",
            },
        }],
    })
    with self.assertRaisesRegex(engine.EngineError, "payload.outputs.wait_job"):
      engine.LightflowEngine(bad_poll).compile()
    for valid_cond in (
        "payload.force == true || payload.outputs.wait_job.done == true",
        "true",
    ):
      bad_poll.stages[0].polling_policy.condition = valid_cond  # type: ignore[union-attr]
      self.assertEqual(engine.LightflowEngine(bad_poll).compile(), ["wait_job"])

  def test_tracked_payload_baseline_and_struct_dict_copy_safety(self) -> None:
    wf = schema.Lightflow.from_dict({
        "name": "diamond_oss",
        "max_concurrency": 2,
        "strict_expressions": True,
        "actions": [{"id": "a1", "python_import": "m.fn"}],
        "stages": [
            {"name": "root", "python_action": {"action_id": "a1"}},
            {
                "name": "a1",
                "run_after": ["root"],
                "python_action": {"action_id": "a1"},
            },
            {
                "name": "b1",
                "run_after": ["root"],
                "python_action": {"action_id": "a1"},
            },
            {
                "name": "join",
                "run_after": ["a1", "b1"],
                "python_action": {"action_id": "a1"},
            },
        ],
    })
    eng = engine.LightflowEngine(wf)
    # Safe even before compile() (lazily computes ancestors).
    self.assertEqual(eng.get_ancestors("join"), frozenset({"root", "a1", "b1"}))
    self.assertEqual(eng.get_ancestors("unknown"), frozenset())
    self.assertEqual(eng.compile()[0], "root")
    self.assertEqual(eng.get_ancestors("join"), frozenset({"root", "a1", "b1"}))

    tp = engine.payload_lib.TrackedPayload({"a": 1, "b": {"x": 2}})
    tp["a"] = 10
    tp_shallow = copy.copy(tp)
    self.assertEqual(tp_shallow.touched_keys, frozenset({"a"}))
    tp_shallow["c"] = 3
    self.assertEqual(tp.touched_keys, frozenset({"a"}))
    tp_deep = copy.deepcopy(tp)
    self.assertEqual(tp_deep.touched_keys, frozenset({"a"}))
    tp_deep["b"]["x"] = 99
    self.assertEqual(tp["b"]["x"], 2)
    tp_merged = tp | {"d": 4}
    self.assertIsInstance(tp_merged, engine.payload_lib.TrackedPayload)
    self.assertEqual(tp_merged.touched_keys, frozenset({"a", "d"}))
    self.assertEqual(tp.touched_keys, frozenset({"a"}))
    tp_rmerged = {"e": 5, "a": 999, "b": "default"} | tp
    self.assertIsInstance(tp_rmerged, engine.payload_lib.TrackedPayload)
    self.assertEqual(tp_rmerged["a"], 10)
    self.assertEqual(tp_rmerged["b"], {"x": 2})
    self.assertEqual(tp_rmerged["e"], 5)
    self.assertEqual(tp_rmerged.touched_keys, frozenset({"a", "e"}))
    self.assertEqual(tp.touched_keys, frozenset({"a"}))

    # StructDict.CopyFrom leaves existing keys intact if deepcopy fails.
    sd = schema.StructDict({"keep": 1})
    with mock.patch.object(
        schema.copy,
        "deepcopy",
        autospec=True,
        side_effect=RuntimeError("copy_boom"),
    ):
      with self.assertRaisesRegex(RuntimeError, "copy_boom"):
        sd.CopyFrom({"new": 2})
    self.assertEqual(dict(sd), {"keep": 1})

  def test_optional_top_level_refs_replace_outputs_and_outputs_only_isolation(
      self,
  ) -> None:
    expr = (
        "has(payload.a) && has(payload['b']) && payload.get('c', 0) == 0 &&"
        " payload.has('d') && payload.contains('e') && ('f' in payload) &&"
        " ('g' not in payload) && (!'h' in payload) && !('j' in payload) &&"
        " payload.i == 1"
    )
    tree = engine.parse_expression(expr)
    self.assertEqual(engine.extract_top_level_payload_refs(tree), ["i"])
    self.assertEqual(
        engine.extract_top_level_payload_refs(tree, include_optional=True),
        ["a", "b", "c", "d", "e", "f", "g", "h", "j", "i"],
    )
    shared = {
        "status": "ok",
        "only_a": 1,
        "outputs": {"a": {"status": "ok", "only_a": 1}, "b": {"status": "ok"}},
    }
    engine.payload_lib.replace_sequential_stage_outputs(shared, "a", {})
    self.assertEqual(shared.get("status"), "ok")
    self.assertNotIn("only_a", shared)

    # Outputs-only isolation + ancestor filtering across mc=2 and mc=1 override.
    iso_wf = schema.Lightflow.from_dict({
        "name": "outputs_only_iso_oss",
        "max_concurrency": 2,
        "strict_expressions": True,
        "actions": [
            {"id": aid, "python_import": f"m.{aid}"}
            for aid in ("w_a", "w_b", "w_j")
        ],
        "stages": [
            {"name": "b_a", "python_action": {"action_id": "w_a"}},
            {"name": "b_b", "python_action": {"action_id": "w_b"}},
            {
                "name": "j",
                "run_after": ["b_a", "b_b"],
                "run_if": (
                    "payload.outputs.b_a.tag == 'a' &&"
                    " payload.outputs.b_b.tag == 'b'"
                ),
                "python_action": {"action_id": "w_j"},
            },
        ],
    })
    for run_mc in (2, 1):
      with self.subTest(run_mc=run_mc):
        a_committed = threading.Event()
        seen_by_b: list[set[str]] = []
        seen_by_j: list[set[str]] = []
        fake_mod = mock.NonCallableMock()
        fake_mod.w_a = lambda p: ({"tag": "a", "shared": 1}, "a")

        def make_w_b(ev, sink, mc):
          def _w_b(p):
            if mc > 1:
              assert ev.wait(timeout=5.0)
            sink.append(set((p.get("outputs") or {}).keys()))
            return {"tag": "b", "shared": 2}, "b"

          return _w_b

        def make_w_j(sink):
          def _w_j(p):
            sink.append(set((p.get("outputs") or {}).keys()))
            return {"joined": True}, "j"

          return _w_j

        fake_mod.w_b = make_w_b(a_committed, seen_by_b, run_mc)
        fake_mod.w_j = make_w_j(seen_by_j)

        def on_save(pp, ev=a_committed):
          if "b_a" in (pp.payload.get("outputs") or {}):
            ev.set()

        fresh_eng = engine.LightflowEngine(iso_wf)
        passport = schema.Passport()
        engine.set_payload(passport.payload, {"env": "prod"})
        with (
            mock.patch.object(
                fresh_eng,
                "_import_action_module",
                autospec=True,
                return_value=fake_mod,
            ),
            mock.patch.object(engine, "send_notification", autospec=True),
            contextlib.redirect_stdout(io.StringIO()),
        ):
          if run_mc == 2:
            for bad_mc in (0, -1, engine.MAX_CONCURRENCY_LIMIT + 1, True, 2.5):
              with self.assertRaisesRegex(
                  engine.EngineError, "max_concurrency"
              ):
                fresh_eng.execute(passport, max_concurrency=bad_mc)  # type: ignore[arg-type]
          fresh_eng.execute(
              passport, save_callback=on_save, max_concurrency=run_mc
          )
        latest = {s.stage_name: s for s in passport.stamps}
        for sname in ("b_a", "b_b", "j"):
          self.assertEqual(latest[sname].status, schema.StampStatus.COMPLETED)
        self.assertEqual(seen_by_b, [set()])
        self.assertEqual(seen_by_j, [{"b_a", "b_b"}])
        self.assertEqual(set(passport.payload.keys()), {"env", "outputs"})
        self.assertEqual(
            passport.payload["outputs"]["b_a"], {"tag": "a", "shared": 1}
        )
        self.assertEqual(
            passport.payload["outputs"]["b_b"], {"tag": "b", "shared": 2}
        )
        self.assertEqual(passport.payload["outputs"]["j"], {"joined": True})

  def test_execute_sequential_inline_mixed_dag_and_abort_persistence(
      self,
  ) -> None:
    wf = schema.Lightflow.from_dict({
        "name": "seq_exec_oss",
        "max_concurrency": 4,
        "strict_expressions": True,
        "actions": [
            {"id": aid, "python_import": f"m.{aid}"}
            for aid in ("ok_fn", "poll_fn", "bad_fn", "cleanup_fn", "boom_fn")
        ],
        "stages": [
            {"name": "already_done", "python_action": {"action_id": "ok_fn"}},
            {
                "name": "prev_paused",
                "operator_action": {"instructions": "'Already paused'"},
            },
            {
                "name": "after_prev_paused",
                "run_after": ["prev_paused"],
                "python_action": {"action_id": "ok_fn"},
            },
            {"name": "gate", "operator_action": {"instructions": "'Approve'"}},
            {
                "name": "after_gate",
                "run_after": ["gate"],
                "python_action": {"action_id": "ok_fn"},
            },
            {
                "name": "wait_poll",
                "polling_policy": {
                    "poll_tick_action": {"action_id": "poll_fn"},
                    "condition": "payload.outputs.wait_poll.ready == true",
                    "interval_seconds": 1,
                    "timeout_seconds": 60,
                },
            },
            {
                "name": "after_poll",
                "run_after": ["wait_poll"],
                "python_action": {"action_id": "ok_fn"},
            },
            {"name": "bad", "python_action": {"action_id": "bad_fn"}},
            {
                "name": "cleanup",
                "run_after": ["bad"],
                "trigger_rule": "ALL_DONE",
                "python_action": {"action_id": "cleanup_fn"},
            },
            {
                "name": "prev_yielded",
                "polling_policy": {
                    "poll_tick_action": {"action_id": "poll_fn"},
                    "condition": "payload.outputs.prev_yielded.ready == true",
                    "interval_seconds": 1,
                    "timeout_seconds": 60,
                },
            },
            {
                "name": "after_prev_yielded",
                "run_after": ["prev_yielded"],
                "python_action": {"action_id": "ok_fn"},
            },
        ],
    })
    seen_threads: list[bool] = []
    saved_counts: list[int] = []
    fake_mod = mock.NonCallableMock()
    fake_mod.ok_fn = lambda p: (
        seen_threads.append(
            threading.current_thread() is threading.main_thread()
        )
        or {"ok": True},
        "ok",
    )
    fake_mod.poll_fn = lambda p: (
        seen_threads.append(
            threading.current_thread() is threading.main_thread()
        )
        or {"ready": False},
        "waiting",
    )

    def bad_fn(p):
      del p
      seen_threads.append(threading.current_thread() is threading.main_thread())
      raise RuntimeError("boom_seq_oss")

    fake_mod.bad_fn = bad_fn
    fake_mod.cleanup_fn = lambda p: (
        seen_threads.append(
            threading.current_thread() is threading.main_thread()
        )
        or {"cleaned": True},
        "cleaned",
    )
    passport = schema.Passport()
    engine.add_stamp(passport, "already_done", schema.StampStatus.COMPLETED)
    engine.add_stamp(passport, "prev_paused", schema.StampStatus.PAUSED)
    engine.add_stamp(
        passport,
        "prev_yielded",
        schema.StampStatus.FAILED,
        "Yielding control back to operator/agent.",
        reason=schema.StampReason.POLL_YIELD,
    )
    eng = engine.LightflowEngine(wf)
    with (
        mock.patch.object(
            engine, "_ParallelRun", autospec=True
        ) as mock_par_run,
        mock.patch.object(
            eng, "_import_action_module", autospec=True, return_value=fake_mod
        ),
        mock.patch.object(engine, "send_notification", autospec=True),
        contextlib.redirect_stdout(io.StringIO()),
    ):
      eng.execute(
          passport,
          save_callback=lambda pp: saved_counts.append(len(pp.stamps)),
          max_concurrency=1,
          max_poll_wait_seconds=0,
      )
      mock_par_run.assert_not_called()

    self.assertTrue(seen_threads and all(seen_threads))
    self.assertGreaterEqual(len(saved_counts), 4)
    latest = {s.stage_name: s for s in passport.stamps}
    self.assertNotIn("after_prev_paused", latest)
    self.assertNotIn("after_prev_yielded", latest)
    self.assertEqual(latest["gate"].status, schema.StampStatus.PAUSED)
    self.assertNotIn("after_gate", latest)
    self.assertTrue(engine.is_poll_yield_stamp(latest["wait_poll"]))
    self.assertNotIn("after_poll", latest)
    self.assertEqual(latest["bad"].status, schema.StampStatus.FAILED)
    self.assertEqual(latest["cleanup"].status, schema.StampStatus.COMPLETED)

    abort_wf = schema.Lightflow.from_dict({
        "name": "seq_abort_oss",
        "actions": [{"id": "boom_fn", "python_import": "m.boom_fn"}],
        "stages": [{"name": "s1", "python_action": {"action_id": "boom_fn"}}],
    })
    abort_eng = engine.LightflowEngine(abort_wf)
    fake_mod.boom_fn = mock.MagicMock(side_effect=KeyboardInterrupt())
    abort_saves = {"n": 0}
    with (
        mock.patch.object(
            abort_eng,
            "_import_action_module",
            autospec=True,
            return_value=fake_mod,
        ),
        mock.patch.object(engine, "send_notification", autospec=True),
        contextlib.redirect_stdout(io.StringIO()),
    ):
      with self.assertRaises(KeyboardInterrupt):
        abort_eng.execute(
            schema.Passport(),
            save_callback=lambda pp: abort_saves.__setitem__(
                "n", abort_saves["n"] + 1
            ),
            max_concurrency=1,
        )
      abort_fail_calls = {"n": 0}

      def _fail_on_second_save(unused_pp: schema.Passport) -> None:
        abort_fail_calls["n"] += 1
        if abort_fail_calls["n"] >= 2:
          raise OSError("disk_full_on_abort")

      with self.assertRaises(KeyboardInterrupt):
        abort_eng.execute(
            schema.Passport(),
            save_callback=_fail_on_second_save,
            max_concurrency=1,
        )
    self.assertGreaterEqual(abort_saves["n"], 2)
    self.assertGreaterEqual(abort_fail_calls["n"], 2)

  def test_concurrent_notifications_and_safe_print(self) -> None:
    received: list[tuple[str, str]] = []
    rec_lock = threading.Lock()
    sub_lock = threading.Lock()
    sub_state = {"active": 0, "peak": 0, "calls": 0}
    print_lock = threading.Lock()
    print_state = {"active": 0, "peak": 0}
    worker_errors: list[BaseException] = []
    err_lock = threading.Lock()
    print_barrier = threading.Barrier(4, timeout=5.0)
    notif_barrier = threading.Barrier(4, timeout=5.0)
    first_started = threading.Event()
    release_first = threading.Event()

    class _OverlapCheckingStream:
      """File-like stream that tracks concurrent write() overlap."""

      def __init__(self) -> None:
        self.chunks: list[str] = []

      def write(self, text: str) -> int:
        with print_lock:
          print_state["active"] += 1
          print_state["peak"] = max(print_state["peak"], print_state["active"])
        try:
          threading.Event().wait(0.005)
          self.chunks.append(text)
        finally:
          with print_lock:
            print_state["active"] -= 1
        return len(text)

      def flush(self) -> None:
        pass

    def fake_run(cmd, **kwargs):
      del cmd, kwargs
      with sub_lock:
        sub_state["active"] += 1
        sub_state["peak"] = max(sub_state["peak"], sub_state["active"])
        sub_state["calls"] += 1
        is_first = sub_state["calls"] == 1
      try:
        if is_first:
          first_started.set()
          release_first.wait(timeout=5.0)
      finally:
        with sub_lock:
          sub_state["active"] -= 1

    def handler(title: str, message: str) -> None:
      with rec_lock:
        received.append((title, message))

    engine.wait_for_notifications(timeout=5.0)
    engine.clear_notification_handlers()
    engine.register_notification_handler(handler)
    stream = _OverlapCheckingStream()
    try:
      with (
          mock.patch.dict(
              os.environ,
              {
                  "LIGHTFLOW_NOTIFY": "all",
                  "ANTIGRAVITY_CONVERSATION_ID": "conv-oss-1",
              },
              clear=False,
          ),
          mock.patch.object(
              engine.notifications.shutil,
              "which",
              autospec=True,
              return_value="/usr/bin/agentapi",
          ),
          mock.patch.object(
              engine.notifications.subprocess,
              "run",
              autospec=True,
              side_effect=fake_run,
          ),
      ):

        def worker(idx: int) -> None:
          try:
            print_barrier.wait()
            engine.safe_print("line", idx, sep="-", file=stream)
            notif_barrier.wait()
            engine.send_notification(f"t-{idx}", f"m-{idx}")
          except BaseException as exc:  # pylint: disable=broad-exception-caught
            with err_lock:
              worker_errors.append(exc)

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(4)]
        try:
          for t in threads:
            t.start()
          for t in threads:
            t.join(timeout=5.0)
          self.assertTrue(first_started.wait(timeout=5.0))
        finally:
          release_first.set()
          for t in threads:
            t.join(timeout=5.0)
          engine.wait_for_notifications(timeout=5.0)
    finally:
      engine.clear_notification_handlers()

    self.assertEqual(worker_errors, [])
    for t in threads:
      self.assertFalse(t.is_alive())
    self.assertCountEqual(received, [(f"t-{i}", f"m-{i}") for i in range(4)])
    self.assertEqual(sub_state["calls"], 4)
    self.assertEqual(sub_state["peak"], 1)
    self.assertEqual(print_state["peak"], 1)
    self.assertCountEqual(
        "".join(stream.chunks).splitlines(), [f"line-{i}" for i in range(4)]
    )

  def test_non_serializable_action_and_rollback_fail_cleanly(self) -> None:
    wf = schema.Lightflow.from_dict({
        "name": "bad_ser_oss",
        "max_concurrency": 3,
        "strict_expressions": True,
        "actions": [
            {"id": aid, "python_import": f"m.{aid}"}
            for aid in (
                "bad_set",
                "bad_nan",
                "bad_inf",
                "bad_key",
                "bad_tuple_key",
                "bad_cycle",
                "bad_sysexit",
                "good_rb",
                "bad_rb",
                "healthy",
            )
        ],
        "stages": [
            {
                "name": "s_set",
                "python_action": {"action_id": "bad_set"},
                "rollback_action": {"action_id": "good_rb"},
                "retry_policy": {
                    "max_attempts": 3,
                    "initial_backoff_seconds": 1,
                },
            },
            {"name": "s_nan", "python_action": {"action_id": "bad_nan"}},
            {"name": "s_inf", "python_action": {"action_id": "bad_inf"}},
            {"name": "s_key", "python_action": {"action_id": "bad_key"}},
            {
                "name": "s_tuple_key",
                "python_action": {"action_id": "bad_tuple_key"},
            },
            {"name": "s_cycle", "python_action": {"action_id": "bad_cycle"}},
            {
                "name": "s_sysexit",
                "python_action": {"action_id": "bad_sysexit"},
            },
            {
                "name": "s_bad_rb",
                "python_action": {"action_id": "bad_set"},
                "rollback_action": {"action_id": "bad_rb"},
            },
            {"name": "s_ok", "python_action": {"action_id": "healthy"}},
        ],
    })

    def make_cycle(unused_p):
      d: dict[str, Any] = {}
      d["self"] = d
      return d, "cycle"

    set_calls = {"n": 0}
    set_lock = threading.Lock()

    def bad_set(unused_p):
      with set_lock:
        set_calls["n"] += 1
      return {"not_json": {1, 2}}, "bad"

    def bad_sysexit(unused_p):
      raise SystemExit(42)

    fake_mod = mock.NonCallableMock()
    fake_mod.bad_set = bad_set
    fake_mod.bad_nan = lambda p: ({"x": float("nan")}, "nan")
    fake_mod.bad_inf = lambda p: ({"x": float("inf")}, "inf")
    fake_mod.bad_key = lambda p: ({"nested": [{1: "non_string"}]}, "key")
    fake_mod.bad_tuple_key = lambda p: ({"items": ({1: "bad"},)}, "tuple_key")
    fake_mod.bad_cycle = make_cycle
    fake_mod.bad_sysexit = bad_sysexit
    fake_mod.good_rb = lambda p: ({"rb_ok": True}, "cleaned")
    fake_mod.bad_rb = lambda p: ({"bad_rb_val": {3, 4}}, "broken rb")
    fake_mod.healthy = lambda p: ({"healthy_done": True}, "ok")

    def _save_pp(pp: schema.Passport) -> None:
      engine.passport_to_json(pp)

    eng = engine.LightflowEngine(wf)
    passport = schema.Passport()
    with (
        mock.patch.object(
            eng, "_import_action_module", autospec=True, return_value=fake_mod
        ),
        mock.patch.object(engine, "send_notification", autospec=True),
        contextlib.redirect_stdout(io.StringIO()),
    ):
      eng.execute(passport, save_callback=_save_pp)

    latest = {s.stage_name: s for s in passport.stamps}
    expected_first_line = {
        "s_set": r"not JSON serializable|TypeError|set",
        "s_nan": r"Out of range float|NaN|ValueError",
        "s_inf": r"Out of range float|Infinity|ValueError",
        "s_key": r"keys must be strings|TypeError",
        "s_tuple_key": r"keys must be strings|TypeError",
        "s_cycle": r"Circular reference|ValueError",
        "s_sysexit": r"SystemExit\(42\)",
    }
    self.assertEqual(set_calls["n"], 2)
    for sname, pat in expected_first_line.items():
      self.assertEqual(latest[sname].status, schema.StampStatus.FAILED)
      self.assertRegex(latest[sname].message.splitlines()[0], pat)
    self.assertEqual(latest["s_bad_rb"].status, schema.StampStatus.FAILED)
    self.assertIn("Rollback action 'bad_rb' failed", latest["s_bad_rb"].message)
    self.assertEqual(latest["s_ok"].status, schema.StampStatus.COMPLETED)
    self.assertIn("Rollback executed successfully", latest["s_set"].message)
    self.assertTrue(passport.payload["outputs"]["s_set"].get("rb_ok"))
    self.assertTrue(passport.payload["outputs"]["s_ok"].get("healthy_done"))
    self.assertNotIn("rb_ok", passport.payload)
    self.assertNotIn("healthy_done", passport.payload)
    self.assertTrue(engine.passport_to_json(passport))

  def test_parallel_preexisting_poll_yield_parks_dependents(self) -> None:
    wf = schema.Lightflow.from_dict({
        "name": "pre_yield_par_oss",
        "max_concurrency": 2,
        "strict_expressions": True,
        "actions": [{"id": "ok_fn", "python_import": "m.ok_fn"}],
        "stages": [
            {
                "name": "prev_yielded",
                "polling_policy": {
                    "poll_tick_action": {"action_id": "ok_fn"},
                    "condition": "payload.outputs.prev_yielded.ok == true",
                    "interval_seconds": 1,
                    "timeout_seconds": 60,
                },
            },
            {
                "name": "after_yield",
                "run_after": ["prev_yielded"],
                "python_action": {"action_id": "ok_fn"},
            },
            {"name": "indep", "python_action": {"action_id": "ok_fn"}},
        ],
    })
    fake_mod = mock.NonCallableMock()
    fake_mod.ok_fn = lambda p: ({"ok": True}, "ok")
    passport = schema.Passport()
    engine.add_stamp(
        passport,
        "prev_yielded",
        schema.StampStatus.FAILED,
        "Yielding control back to operator/agent.",
        reason=schema.StampReason.POLL_YIELD,
    )
    eng = engine.LightflowEngine(wf)
    with (
        mock.patch.object(
            eng, "_import_action_module", autospec=True, return_value=fake_mod
        ),
        mock.patch.object(engine, "send_notification", autospec=True),
        contextlib.redirect_stdout(io.StringIO()),
    ):
      eng.execute(passport)
    latest = {s.stage_name: s for s in passport.stamps}
    self.assertEqual(latest["indep"].status, schema.StampStatus.COMPLETED)
    self.assertNotIn("after_yield", latest)

  def test_find_output_locations_and_clear_stage_outputs(self) -> None:
    # MissingFieldError suggests payload.outputs.<stage>.<key>.
    payload_with_outputs = {
        "env": "prod",
        "outputs": {
            "branch_a": {"score": 99},
            "branch_b": {"score": 42},
        },
    }
    self.assertEqual(
        engine.find_output_locations(payload_with_outputs, "score"),
        ["branch_a", "branch_b"],
    )
    for expr in ("payload.score > 0", "payload['score'] > 0"):
      with self.assertRaises(engine.MissingFieldError) as cm:
        engine.evaluate_cel(expr, payload_with_outputs, strict=True)
      self.assertIn(
          "found in payload.outputs.branch_a.score", str(cm.exception)
      )

    # clear_stage_outputs pops named stages in outputs-only mode and clears
    # outputs + exclusive top-level mirrors in sequential mode.
    par_wf = schema.Lightflow.from_dict({
        "name": "par_clr_oss",
        "max_concurrency": 2,
        "strict_expressions": True,
        "actions": [{"id": "ok_fn", "python_import": "m.ok_fn"}],
        "stages": [
            {"name": "indep", "python_action": {"action_id": "ok_fn"}},
            {"name": "prev_yielded", "python_action": {"action_id": "ok_fn"}},
            {"name": "after_yield", "python_action": {"action_id": "ok_fn"}},
        ],
    })
    pp_clr = schema.Passport()
    engine.set_payload(
        pp_clr.payload,
        {
            "seed": "keep",
            "outputs": {
                "indep": {"old": 1},
                "prev_yielded": {"cursor": "c1"},
                "after_yield": {"old": 2},
            },
        },
    )
    engine.LightflowEngine(par_wf).clear_stage_outputs(
        pp_clr, ["indep", "after_yield"]
    )
    self.assertEqual(pp_clr.payload["seed"], "keep")
    self.assertEqual(
        pp_clr.payload["outputs"], {"prev_yielded": {"cursor": "c1"}}
    )

    seq_wf = schema.Lightflow.from_dict({
        "name": "seq_clr_oss",
        "actions": [{"id": "ok_fn", "python_import": "m.ok_fn"}],
        "stages": [{"name": "s1", "python_action": {"action_id": "ok_fn"}}],
    })
    seq_pp = schema.Passport()
    engine.set_payload(
        seq_pp.payload, {"keep": True, "outputs": {"s1": {"keep": True}}}
    )
    engine.LightflowEngine(seq_wf).clear_stage_outputs(seq_pp, ["s1"])
    self.assertEqual(seq_pp.payload["outputs"], {})
    self.assertNotIn("keep", seq_pp.payload)

  def test_rearmed_entry_purges_stale_outputs_and_preserves_interrupted_poll(
      self,
  ) -> None:
    # Direct REARMED entry drops stale outputs before run_if; interrupted Run-2
    # poll preserves outputs.p and keeps polling ticks + rollback outputs-only.
    rearm_wf = schema.Lightflow.from_dict({
        "name": "rearm_poll_rb_oss",
        "max_concurrency": 2,
        "strict_expressions": True,
        "actions": [
            {"id": "pfn", "python_import": "m.pfn"},
            {"id": "rb", "python_import": "m.rb"},
        ],
        "stages": [{
            "name": "p",
            "polling_policy": {
                "poll_tick_action": {"action_id": "pfn"},
                "condition": "payload.outputs.p.done == true",
                "interval_seconds": 1,
                "timeout_seconds": 60,
            },
            "rollback_action": {"action_id": "rb"},
        }],
    })
    pp_re = schema.Passport()
    engine.set_payload(pp_re.payload, {"outputs": {"p": {"stale_r1": "old"}}})
    engine.add_stamp(pp_re, "p", schema.StampStatus.COMPLETED)
    engine.add_stamp(
        pp_re,
        "p",
        schema.StampStatus.PENDING,
        reason=schema.StampReason.REARMED,
    )
    eng_re = engine.LightflowEngine(rearm_wf)
    eng_re.compile()
    with mock.patch.object(engine, "send_notification", autospec=True):
      prep_kind, prepared = eng_re._prepare_stage("p", pp_re)
    self.assertEqual(prep_kind, engine._PrepKind.READY)
    assert prepared is not None
    self.assertNotIn("p", (prepared[1].get("outputs") or {}))
    self.assertNotIn("p", pp_re.payload.get("outputs", {}))

    pp_int = schema.Passport()
    engine.set_payload(
        pp_int.payload, {"outputs": {"p": {"job_id": "job-999"}}}
    )
    engine.add_stamp(pp_int, "p", schema.StampStatus.FAILED)
    engine.add_stamp(
        pp_int,
        "p",
        schema.StampStatus.PENDING,
        reason=schema.StampReason.REARMED,
    )
    engine.add_stamp(pp_int, "p", schema.StampStatus.PENDING, "tick1")
    seen_poll_payloads: list[dict[str, Any]] = []
    tick_count = {"n": 0}

    def poll_fail_on_tick2(p):
      seen_poll_payloads.append(copy.deepcopy(p))
      tick_count["n"] += 1
      if tick_count["n"] == 1:
        return {"tick1_key": "t1", "done": False}, "tick1"
      raise RuntimeError("tick2_boom")

    fake_re = mock.NonCallableMock()
    fake_re.pfn = poll_fail_on_tick2
    fake_re.rb = lambda p: ({"rb_cleaned": True}, "rb")
    with (
        mock.patch.object(
            eng_re, "_import_action_module", autospec=True, return_value=fake_re
        ),
        mock.patch.object(engine, "_sleep_or_cancel", return_value=False),
        mock.patch.object(engine, "send_notification", autospec=True),
        contextlib.redirect_stdout(io.StringIO()),
    ):
      eng_re.execute(pp_int)
    self.assertEqual(seen_poll_payloads[0]["outputs"]["p"]["job_id"], "job-999")
    self.assertNotIn("tick1_key", seen_poll_payloads[1])
    self.assertEqual(seen_poll_payloads[1]["outputs"]["p"]["tick1_key"], "t1")
    self.assertNotIn("tick1_key", pp_int.payload)
    self.assertNotIn("rb_cleaned", pp_int.payload)
    self.assertEqual(pp_int.payload["outputs"]["p"]["job_id"], "job-999")
    self.assertEqual(pp_int.payload["outputs"]["p"]["tick1_key"], "t1")
    self.assertTrue(pp_int.payload["outputs"]["p"]["rb_cleaned"])

  def test_sequential_execute_skips_noop_save_on_deferred(self) -> None:
    seq_wf = schema.Lightflow.from_dict({
        "name": "seq_deferred_noop_oss",
        "actions": [{"id": "ok_fn", "python_import": "m.ok_fn"}],
        "stages": [
            {"name": "p1", "python_action": {"action_id": "ok_fn"}},
            {
                "name": "child",
                "run_after": ["p1"],
                "python_action": {"action_id": "ok_fn"},
            },
        ],
    })
    seq_pp = schema.Passport()
    engine.add_stamp(seq_pp, "p1", schema.StampStatus.PENDING)
    seq_eng = engine.LightflowEngine(seq_wf)
    seq_eng.compile()
    saves = {"n": 0}
    seq_eng._execute_sequential(
        ["child"],
        seq_pp,
        save_callback=lambda _: saves.__setitem__("n", saves["n"] + 1),
        max_poll_wait_seconds=None,
    )
    self.assertEqual(saves["n"], 0)

  def test_parallel_dispatch_priority_for_terminal_branches(self) -> None:
    for case in ("already_completed", "sync_run_if_false"):
      with self.subTest(case=case):
        s0_def: dict[str, Any] = {
            "name": "s0",
            "run_after": ["r_s0"],
            "trigger_rule": "NONE_FAILED",
            "python_action": {
                "action_id": "work",
                "static_kwargs": {"name": "s0"},
            },
        }
        if case == "sync_run_if_false":
          s0_def["run_if"] = "false"
        wf = schema.Lightflow.from_dict({
            "name": f"prio_{case}_oss",
            "max_concurrency": 2,
            "strict_expressions": True,
            "actions": [{"id": "work", "python_import": "m.work"}],
            "stages": [
                {
                    "name": "r_s0",
                    "run_if": "false",
                    "python_action": {
                        "action_id": "work",
                        "static_kwargs": {"name": "r_s0"},
                    },
                },
                {
                    "name": "r_other",
                    "python_action": {
                        "action_id": "work",
                        "static_kwargs": {"name": "r_other"},
                    },
                },
                s0_def,
                {
                    "name": "s_mid",
                    "run_after": ["r_other"],
                    "python_action": {
                        "action_id": "work",
                        "static_kwargs": {"name": "s_mid"},
                    },
                },
                {
                    "name": "s1",
                    "run_after": ["s0"],
                    "trigger_rule": "NONE_FAILED",
                    "python_action": {
                        "action_id": "work",
                        "static_kwargs": {"name": "s1"},
                    },
                },
                {
                    "name": "s2",
                    "run_after": ["s_mid"],
                    "python_action": {
                        "action_id": "work",
                        "static_kwargs": {"name": "s2"},
                    },
                },
                {
                    "name": "s3",
                    "run_after": ["s_mid"],
                    "python_action": {
                        "action_id": "work",
                        "static_kwargs": {"name": "s3"},
                    },
                },
            ],
        })
        first_wave_barrier = threading.Barrier(2, timeout=5.0)
        entered: list[str] = []
        ent_lock = threading.Lock()

        def make_work(barrier, log, lk):
          def _work(p, name=""):
            del p
            with lk:
              log.append(name)
            if name in ("s1", "s2"):
              barrier.wait()
            return {f"done_{name}": True}, name

          return _work

        fake_mod = mock.NonCallableMock()
        fake_mod.work = make_work(first_wave_barrier, entered, ent_lock)
        pp = schema.Passport()
        engine.add_stamp(pp, "r_other", schema.StampStatus.COMPLETED)
        engine.add_stamp(pp, "s_mid", schema.StampStatus.COMPLETED)
        if case == "already_completed":
          engine.add_stamp(pp, "s0", schema.StampStatus.COMPLETED)
        eng = engine.LightflowEngine(wf)
        self.assertEqual(
            eng.compile(),
            ["r_s0", "r_other", "s0", "s_mid", "s1", "s2", "s3"],
        )
        with (
            mock.patch.object(
                eng,
                "_import_action_module",
                autospec=True,
                return_value=fake_mod,
            ),
            mock.patch.object(engine, "send_notification", autospec=True),
            contextlib.redirect_stdout(io.StringIO()),
        ):
          eng.execute(pp)
        self.assertCountEqual(entered[:2], ["s1", "s2"])
        self.assertEqual(entered[2], "s3")

  def test_parallel_simultaneous_reap_deterministic_order(self) -> None:
    reap_wf = schema.Lightflow.from_dict({
        "name": "sim_reap_oss",
        "max_concurrency": 2,
        "strict_expressions": True,
        "actions": [{"id": "w", "python_import": "m.w"}],
        "stages": [
            {"name": "b_a", "python_action": {"action_id": "w"}},
            {"name": "b_b", "python_action": {"action_id": "w"}},
            {
                "name": "j",
                "run_after": ["b_a", "b_b"],
                "run_if": (
                    "payload.outputs.b_a.tag == 'v' &&"
                    " payload.outputs.b_b.tag == 'v'"
                ),
                "python_action": {"action_id": "w"},
            },
        ],
    })

    fake_reap = mock.NonCallableMock()
    fake_reap.w = lambda p: ({"tag": "v"}, "w")

    def wait_all_done(par_self):
      items = []
      while len(items) < len(par_self._in_flight):
        items.append(par_self._done_queue.get(timeout=5.0))
      return items

    reap_eng = engine.LightflowEngine(reap_wf)
    reap_pp = schema.Passport()
    with (
        mock.patch.object(
            reap_eng,
            "_import_action_module",
            autospec=True,
            return_value=fake_reap,
        ),
        mock.patch.object(engine._ParallelRun, "_wait_for_done", wait_all_done),
        mock.patch.object(engine, "send_notification", autospec=True),
        contextlib.redirect_stdout(io.StringIO()),
    ):
      reap_eng.execute(reap_pp)
    completed_order = [
        s.stage_name
        for s in reap_pp.stamps
        if s.status == schema.StampStatus.COMPLETED
    ]
    self.assertEqual(completed_order, ["b_a", "b_b", "j"])

  def test_parallel_abort_save_error_preserves_interrupt(self) -> None:
    abort_wf = schema.Lightflow.from_dict({
        "name": "par_abort_save_oss",
        "max_concurrency": 2,
        "strict_expressions": True,
        "actions": [{"id": "hold", "python_import": "m.hold"}],
        "stages": [{"name": "s1", "python_action": {"action_id": "hold"}}],
    })
    started = threading.Event()
    release = threading.Event()
    exited = threading.Event()

    def hold_act(unused_p):
      started.set()
      try:
        release.wait(timeout=30.0)
        return {"ok": True}, "ok"
      finally:
        exited.set()

    fake_abort = mock.NonCallableMock()
    fake_abort.hold = hold_act
    save_calls = {"n": 0}
    in_abort = {"on": False}

    def fail_on_abort_save(unused_pp: schema.Passport) -> None:
      save_calls["n"] += 1
      if in_abort["on"]:
        raise OSError("disk_full_parallel_abort")

    captured_threads: list[threading.Thread] = []

    def interrupt_par(par_self):
      captured_threads.extend(par_self._in_flight.values())
      self.assertTrue(started.wait(timeout=5.0))
      in_abort["on"] = True
      raise KeyboardInterrupt()

    abort_eng = engine.LightflowEngine(abort_wf)
    with (
        mock.patch.object(
            abort_eng,
            "_import_action_module",
            autospec=True,
            return_value=fake_abort,
        ),
        mock.patch.object(engine._ParallelRun, "_wait_for_done", interrupt_par),
        mock.patch.object(engine, "send_notification", autospec=True),
        contextlib.redirect_stdout(io.StringIO()),
    ):
      try:
        with self.assertRaises(KeyboardInterrupt):
          abort_eng.execute(schema.Passport(), save_callback=fail_on_abort_save)
      finally:
        release.set()
        for t in captured_threads:
          t.join(timeout=5.0)
        exited.wait(timeout=5.0)
    self.assertTrue(exited.is_set())
    self.assertGreaterEqual(save_calls["n"], 2)

  def test_rearmed_and_poll_resume_stamp_helpers(self) -> None:
    self.assertTrue(
        engine.is_rearmed_stamp(
            schema.Stamp(
                stage_name="p",
                status=schema.StampStatus.PENDING,
                reason=schema.StampReason.REARMED,
            )
        )
    )
    self.assertFalse(
        engine.is_rearmed_stamp(
            schema.Stamp(
                stage_name="p",
                status=schema.StampStatus.COMPLETED,
                reason=schema.StampReason.REARMED,
            )
        )
    )
    self.assertFalse(
        engine.is_rearmed_stamp(
            {"stage_name": "p", "status": "COMPLETED", "reason": "REARMED"}
        )
    )
    self.assertTrue(
        engine.is_poll_resume_stamp(
            schema.Stamp(
                stage_name="p",
                status=schema.StampStatus.PENDING,
                reason=schema.StampReason.POLL_RESUME,
            )
        )
    )

  def test_json_values_equal_bool_int_and_exotic_eq(self) -> None:
    pd_bool: dict[str, Any] = {
        "flag": True,
        "nested": {"enabled": True},
        "outputs": {
            "a": {"flag": 1, "nested": {"enabled": 1}},
            "b": {"flag": 1, "nested": {"enabled": 1}},
        },
    }
    self.assertEqual(
        engine.top_level_key_provenance(pd_bool)["flag"][0], "initial payload"
    )
    self.assertEqual(
        engine.top_level_key_provenance(pd_bool)["nested"][0],
        "initial payload",
    )
    ref_nested = {"cfg": {"enabled": 1}}
    tracked_nested = engine.payload_lib.TrackedPayload(
        copy.deepcopy(ref_nested)
    )
    tracked_nested["cfg"]["enabled"] = True
    eff_nested = engine.payload_lib.extract_effective_output(
        tracked_nested, ref_nested
    )
    self.assertIn("cfg", eff_nested)
    self.assertIs(eff_nested["cfg"]["enabled"], True)
    pd_ov: dict[str, Any] = {
        "cfg": {"enabled": 1},
        "outputs": {"a": {"cfg": {"enabled": 1}}},
    }
    collisions_ov = engine.payload_lib.merge_stage_payload(
        pd_ov, "b", eff_nested
    )
    self.assertEqual(collisions_ov, [("cfg", "a")])

    eq = engine.payload_lib.json_values_equal
    self.assertFalse(eq([True], [1]))
    self.assertFalse(eq([{"a": [False]}], [{"a": [0]}]))
    self.assertFalse(eq([1], [1, 2]))
    self.assertFalse(eq((True,), (1,)))
    self.assertTrue(eq([True], (True,)))
    self.assertFalse(eq(True, 1.0))
    self.assertTrue(eq(1, 1.0))

    class _AmbiguousEq:

      def __eq__(self, other: object) -> bool:
        raise ValueError("ambiguous truth value")

    self.assertFalse(eq(_AmbiguousEq(), 1))

    wf_ex = schema.Lightflow.from_dict({
        "name": "exotic_eq_oss",
        "actions": [{"id": "a", "python_import": "m.a"}],
        "stages": [{
            "name": "s1",
            "python_action": {"action_id": "a"},
            "retry_policy": {"max_attempts": 3},
        }],
    })
    ex_calls = {"n": 0}

    def bad_ex(p):
      ex_calls["n"] += 1
      p["x"] = _AmbiguousEq()
      return p, "ex"

    eng_ex = engine.LightflowEngine(wf_ex)
    pp_ex = schema.Passport()
    engine.set_payload(pp_ex.payload, {"x": 1})
    with (
        mock.patch.object(
            eng_ex,
            "_import_action_module",
            autospec=True,
            return_value=mock.NonCallableMock(a=bad_ex),
        ),
        mock.patch.object(engine, "send_notification", autospec=True),
        contextlib.redirect_stdout(io.StringIO()),
    ):
      eng_ex.execute(pp_ex)
    self.assertEqual(ex_calls["n"], 1)
    self.assertEqual(pp_ex.stamps[-1].status, schema.StampStatus.FAILED)
    self.assertIn("non-serializable payload", pp_ex.stamps[-1].message)

    pd_rep: dict[str, Any] = {
        "cfg": {"enabled": 1},
        "outputs": {
            "a": {"cfg": {"enabled": True}},
            "b": {"cfg": {"enabled": 1}},
        },
    }
    engine.payload_lib.replace_sequential_stage_outputs(pd_rep, "b", {})
    self.assertNotIn("cfg", pd_rep)

  def test_join_or_cancel_completes_cancels_and_times_out(self) -> None:
    with self._blocked_worker("test-finish") as (t_finish, finish_gate):
      timer = threading.Timer(0.05, finish_gate.set)
      timer.start()
      try:
        engine._join_or_cancel(
            t_finish, time.monotonic() + 5.0, threading.Event()
        )
      finally:
        timer.cancel()
      self.assertFalse(t_finish.is_alive())

    with self._blocked_worker("test-cancel") as (t_cancel, _):
      cancel_ev = threading.Event()
      timer = threading.Timer(0.05, cancel_ev.set)
      timer.start()
      try:
        t0 = time.monotonic()
        with self.assertRaises(engine._RunCancelledError):
          engine._join_or_cancel(t_cancel, time.monotonic() + 10.0, cancel_ev)
        self.assertLess(time.monotonic() - t0, 5.0)
      finally:
        timer.cancel()
      self.assertTrue(t_cancel.is_alive())

    with self._blocked_worker("test-expire") as (t_exp, _):
      engine._join_or_cancel(t_exp, time.monotonic() + 0.05, threading.Event())
      self.assertTrue(t_exp.is_alive())

    done_worker = threading.Thread(target=lambda: None, daemon=True)
    done_worker.start()
    done_worker.join(timeout=5.0)
    pre_cancel = threading.Event()
    pre_cancel.set()
    with self.assertRaises(engine._RunCancelledError):
      engine._join_or_cancel(done_worker, None, pre_cancel)
    with self._blocked_worker("test-exp-cancel") as (t_ec, _):
      with self.assertRaises(engine._RunCancelledError):
        engine._join_or_cancel(t_ec, time.monotonic() - 1.0, pre_cancel)

  def test_parallel_abort_sets_cancel_before_state_lock(self) -> None:
    wf_lock = schema.Lightflow.from_dict({
        "name": "abort_lock_order_oss",
        "max_concurrency": 2,
        "strict_expressions": True,
        "actions": [{"id": "noop", "python_import": "m.noop"}],
        "stages": [{"name": "a", "python_action": {"action_id": "noop"}}],
    })
    eng_lock = engine.LightflowEngine(wf_lock)
    eng_lock.compile()
    par_run = engine._ParallelRun(
        eng_lock,
        ["a"],
        schema.Passport(),
        max_concurrency=2,
        save_callback=None,
        max_poll_wait_seconds=None,
    )
    self.assertIsInstance(par_run._cancel_event, threading.Event)
    lock_acquires: list[bool] = []
    orig_lock = par_run._state_lock

    class _SpyLock:

      def __enter__(self):
        lock_acquires.append(par_run._cancel_event.is_set())
        return orig_lock.__enter__()

      def __exit__(self, *args):
        return orig_lock.__exit__(*args)

    par_run._state_lock = _SpyLock()  # type: ignore[assignment]
    with mock.patch.object(
        par_run, "_dispatch_ready", side_effect=KeyboardInterrupt("abort")
    ):
      with self.assertRaises(KeyboardInterrupt):
        par_run.run()
    self.assertEqual(lock_acquires, [True])

  def test_inline_and_import_system_exit_parity(self) -> None:
    wf_seq = schema.Lightflow.from_dict({
        "name": "seq_sysexit_oss",
        "max_concurrency": 1,
        "actions": [{"id": "die", "python_import": "m.die"}],
        "stages": [{
            "name": "s1",
            "timeout_seconds": 0,
            "python_action": {"action_id": "die"},
        }],
    })
    eng_seq = engine.LightflowEngine(wf_seq)
    eng_seq.compile()
    fake_seq = mock.NonCallableMock()
    fake_seq.die = mock.Mock(side_effect=SystemExit(7))
    pp_seq = schema.Passport()
    with (
        mock.patch.object(
            eng_seq,
            "_import_action_module",
            autospec=True,
            return_value=fake_seq,
        ),
        contextlib.redirect_stdout(io.StringIO()),
    ):
      eng_seq.execute(pp_seq, max_concurrency=1)
    seq_latest = {s.stage_name: s for s in pp_seq.stamps}
    self.assertEqual(seq_latest["s1"].status, schema.StampStatus.FAILED)
    self.assertRegex(seq_latest["s1"].message, r"SystemExit\(7\)")

    wf_imp = schema.Lightflow.from_dict({
        "name": "imp_sysexit_oss",
        "max_concurrency": 2,
        "strict_expressions": True,
        "actions": [
            {"id": "bad_imp", "python_import": "m_bad.fn"},
            {"id": "ok_imp", "python_import": "m_ok.fn"},
        ],
        "stages": [
            {
                "name": "bad_stage",
                "timeout_seconds": 0,
                "python_action": {"action_id": "bad_imp"},
            },
            {
                "name": "ok_sib",
                "timeout_seconds": 0,
                "python_action": {"action_id": "ok_imp"},
            },
        ],
    })
    ok_mod = mock.NonCallableMock()
    ok_mod.fn = mock.Mock(return_value=({"ok": True}, "ok"))

    def _import_side_effect(mod_path):
      if mod_path == "m_bad":
        raise SystemExit(9)
      return ok_mod

    for mc in (1, 2):
      eng_imp = engine.LightflowEngine(wf_imp)
      pp_imp = schema.Passport()
      with (
          mock.patch.object(
              eng_imp,
              "_import_action_module",
              side_effect=_import_side_effect,
          ),
          contextlib.redirect_stdout(io.StringIO()),
      ):
        eng_imp.execute(pp_imp, max_concurrency=mc)
      imp_latest = {s.stage_name: s for s in pp_imp.stamps}
      self.assertEqual(
          imp_latest["bad_stage"].status, schema.StampStatus.FAILED
      )
      self.assertRegex(imp_latest["bad_stage"].message, r"SystemExit\(9\)")
      self.assertEqual(
          imp_latest["ok_sib"].status, schema.StampStatus.COMPLETED
      )

  def test_cancellation_during_timeout_backoff_and_rollback(self) -> None:
    eng, st = self._build_cancel_edge_engine()

    with self._blocked_worker("test-backoff", timeout=30.0) as (t_bo, _):
      backoff_token = threading.Event()
      attempts = {"n": 0}
      timeout_err = engine.StageTimeoutError("timed out")
      timeout_err.worker = t_bo

      def raise_timeout(*args, **kwargs):
        del args, kwargs
        attempts["n"] += 1
        raise timeout_err

      timer = threading.Timer(0.05, backoff_token.set)
      timer.start()
      try:
        t0 = time.monotonic()
        with (
            mock.patch.object(
                eng, "_execute_action_with_timeout", side_effect=raise_timeout
            ),
            contextlib.redirect_stdout(io.StringIO()),
        ):
          with self.assertRaises(engine._RunCancelledError):
            eng._run_python_worker("s1", st, {}, cancel_event=backoff_token)
        self.assertLess(time.monotonic() - t0, 5.0)
      finally:
        timer.cancel()
      self.assertEqual(attempts["n"], 1)

    finished_worker = threading.Thread(target=lambda: None, daemon=True)
    finished_worker.start()
    finished_worker.join(timeout=5.0)
    sleep_token = threading.Event()
    timeout_err_early = engine.StageTimeoutError("timed out")
    timeout_err_early.worker = finished_worker
    attempts_early = {"n": 0}

    def raise_early(*args, **kwargs):
      del args, kwargs
      attempts_early["n"] += 1
      raise timeout_err_early

    timer_sleep = threading.Timer(0.05, sleep_token.set)
    timer_sleep.start()
    try:
      t0 = time.monotonic()
      with (
          mock.patch.object(
              eng, "_execute_action_with_timeout", side_effect=raise_early
          ),
          contextlib.redirect_stdout(io.StringIO()),
      ):
        with self.assertRaises(engine._RunCancelledError):
          eng._run_python_worker("s1", st, {}, cancel_event=sleep_token)
      self.assertLess(time.monotonic() - t0, 5.0)
    finally:
      timer_sleep.cancel()
    self.assertEqual(attempts_early["n"], 1)

    with self._blocked_worker("test-rb-grace", timeout=30.0) as (t_rb, _):
      rb_token = threading.Event()
      rb_calls = {"n": 0}
      timer_rb = threading.Timer(0.05, rb_token.set)
      timer_rb.start()
      try:
        t0 = time.monotonic()
        with (
            mock.patch.object(
                eng,
                "_execute_action_with_timeout",
                side_effect=lambda *a, **kw: rb_calls.__setitem__(
                    "n", rb_calls["n"] + 1
                ),
            ),
            contextlib.redirect_stdout(io.StringIO()),
        ):
          with self.assertRaises(engine._RunCancelledError):
            eng._run_rollback(
                "s1", st, {}, live_workers=[t_rb], cancel_event=rb_token
            )
        self.assertLess(time.monotonic() - t0, 5.0)
      finally:
        timer_rb.cancel()
      self.assertEqual(rb_calls["n"], 0)

    for outcome_mode in ("raises", "succeeds"):
      with self.subTest(outcome_mode=outcome_mode):
        rb_done_token = threading.Event()

        def make_rb_side_effect(mode, tok):
          def _rb_effect(*args, **kwargs):
            del args, kwargs
            tok.set()
            if mode == "raises":
              raise RuntimeError("rb_boom")
            return {"rb_late": True}, "done"

          return _rb_effect

        with (
            mock.patch.object(
                eng,
                "_execute_action_with_timeout",
                side_effect=make_rb_side_effect(outcome_mode, rb_done_token),
            ),
            mock.patch.object(
                engine, "send_notification", autospec=True
            ) as mock_notify,
            contextlib.redirect_stdout(io.StringIO()) as rb_buf,
        ):
          with self.assertRaises(engine._RunCancelledError):
            eng._run_rollback("s1", st, {}, cancel_event=rb_done_token)
        mock_notify.assert_not_called()
        self.assertNotIn("Rollback executed successfully", rb_buf.getvalue())
        self.assertNotIn("Rollback failed", rb_buf.getvalue())

  def test_cancellation_during_polling_callbacks_and_ticks(self) -> None:
    wf_p = schema.Lightflow.from_dict({
        "name": "poll_cancel_edges_oss",
        "max_concurrency": 2,
        "strict_expressions": True,
        "actions": [{"id": "tick", "python_import": "m.tick"}],
        "stages": [{
            "name": "p1",
            "polling_policy": {
                "poll_tick_action": {"action_id": "tick"},
                "condition": "payload.outputs.p1.done == true",
                "interval_seconds": 30,
                "timeout_seconds": 60,
            },
        }],
    })
    eng_p = engine.LightflowEngine(wf_p)
    eng_p.compile()
    st_p = eng_p.get_stage("p1")
    assert st_p is not None

    tok_print = threading.Event()

    def on_tick_cancel_ok(*args):
      del args
      tok_print.set()

    with (
        mock.patch.object(
            eng_p,
            "_execute_action_with_timeout",
            return_value=({"done": False}, "should not print"),
        ),
        contextlib.redirect_stdout(io.StringIO()) as print_buf,
    ):
      with self.assertRaises(engine._RunCancelledError):
        eng_p._run_polling_worker(
            "p1",
            st_p,
            {},
            on_poll_tick=on_tick_cancel_ok,
            cancel_event=tok_print,
        )
    self.assertNotIn("should not print", print_buf.getvalue())

    pre_cancel = threading.Event()
    pre_cancel.set()
    saved_cancelled = {"n": 0}
    tmp_pp = schema.Passport()
    p_stamp = engine.add_stamp(tmp_pp, "p1", schema.StampStatus.PENDING)
    on_tick, on_instr = eng_p._make_poll_callbacks(
        tmp_pp,
        p_stamp,
        lambda _: saved_cancelled.__setitem__("n", saved_cancelled["n"] + 1),
        cancel_event=pre_cancel,
    )
    with self.assertRaises(engine._RunCancelledError):
      on_tick("p1", {"done": True}, "late tick")
    with self.assertRaises(engine._RunCancelledError):
      on_instr("p1", "late instr")
    self.assertEqual(saved_cancelled["n"], 0)

  def test_outputs_stage_refs_and_parallel_poll_condition_validation(
      self,
  ) -> None:
    refs_tree = engine.parse_expression(
        "('s_in' in payload.outputs) && (!'s_not' in payload.outputs) &&"
        " payload.outputs.contains('s_contains') &&"
        " payload.get('outputs').get('s_get') != null &&"
        " payload.get('outputs', {}).s_attr == 1"
    )
    self.assertEqual(
        sorted(engine.extract_payload_output_stage_refs(refs_tree)),
        ["s_attr", "s_contains", "s_get", "s_in", "s_not"],
    )

    for bad_expr in (
        "'sib' in payload.outputs",
        "payload.outputs.contains('sib')",
        "payload.get('outputs').get('sib') != null",
    ):
      wf_dep = schema.Lightflow.from_dict({
          "name": "dep_chk",
          "max_concurrency": 2,
          "strict_expressions": True,
          "actions": [{"id": "a", "python_import": "m.a"}],
          "stages": [
              {"name": "sib", "python_action": {"action_id": "a"}},
              {
                  "name": "other",
                  "run_if": bad_expr,
                  "python_action": {"action_id": "a"},
              },
          ],
      })
      with self.assertRaisesRegex(engine.EngineError, "not an upstream"):
        engine.LightflowEngine(wf_dep).compile()

    for ok_cond in (
        "'waiter' in payload.outputs && payload.env == 'prod'",
        "payload.outputs.contains('waiter') && payload.env == 'prod'",
    ):
      wf_ok = schema.Lightflow.from_dict({
          "name": "poll_in_ok",
          "max_concurrency": 2,
          "strict_expressions": True,
          "actions": [{"id": "p", "python_import": "m.p"}],
          "stages": [{
              "name": "waiter",
              "polling_policy": {
                  "poll_tick_action": {"action_id": "p"},
                  "condition": ok_cond,
                  "interval_seconds": 1,
                  "timeout_seconds": 10,
              },
          }],
      })
      self.assertEqual(engine.LightflowEngine(wf_ok).compile(), ["waiter"])

    wf_up_only = schema.Lightflow.from_dict({
        "name": "poll_up_only",
        "max_concurrency": 2,
        "strict_expressions": True,
        "actions": [{"id": "a", "python_import": "m.a"}],
        "stages": [
            {"name": "up", "python_action": {"action_id": "a"}},
            {
                "name": "waiter",
                "run_after": ["up"],
                "polling_policy": {
                    "poll_tick_action": {"action_id": "a"},
                    "condition": "payload.outputs.up.ready == true",
                    "interval_seconds": 1,
                    "timeout_seconds": 10,
                },
            },
        ],
    })
    with self.assertRaisesRegex(engine.EngineError, "only upstream stage"):
      engine.LightflowEngine(wf_up_only).compile()

  def test_cyclic_tuple_and_cause_secret_redaction(self) -> None:
    tup_payload = {
        "api_token": ("TUP_SEC_1",),
        "items": ({"api_token": "TUP_SEC_2"},),
        "note": "leaked TUP_SEC_1 and TUP_SEC_2",
    }
    self.assertEqual(
        sorted(
            engine.payload_lib.extract_secret_values(tup_payload, ["api_token"])
        ),
        ["TUP_SEC_1", "TUP_SEC_2"],
    )
    red_tup = engine.redact_payload(tup_payload, ["api_token"])
    self.assertEqual(red_tup["api_token"], "<redacted>")
    self.assertEqual(red_tup["items"], ({"api_token": "<redacted>"},))
    self.assertNotIn("TUP_SEC_1", red_tup["note"])
    self.assertNotIn("TUP_SEC_2", red_tup["note"])

    wf_cause = schema.Lightflow.from_dict({
        "name": "cause_scrub_oss",
        "secret_keys": ["api_token"],
        "actions": [{"id": "bad_poll", "python_import": "m.bad_poll"}],
        "stages": [{
            "name": "p1",
            "polling_policy": {
                "poll_tick_action": {"action_id": "bad_poll"},
                "condition": "payload.outputs.p1.ready == true",
                "interval_seconds": 1,
                "timeout_seconds": 10,
            },
        }],
    })
    eng_cause = engine.LightflowEngine(wf_cause)
    fake_cause = mock.NonCallableMock(
        bad_poll=lambda unused_p: ({"api_token": "CAUSE_SEC_777"}, "tick")
    )
    with (
        mock.patch.object(
            eng_cause,
            "_import_action_module",
            autospec=True,
            return_value=fake_cause,
        ),
        mock.patch.object(
            engine.payload_lib,
            "validate_payload_serializable",
            side_effect=ValueError("bad value CAUSE_SEC_777"),
        ),
        mock.patch.object(engine, "send_notification", autospec=True),
        contextlib.redirect_stdout(io.StringIO()),
    ):
      pp_cause = eng_cause.execute(schema.Passport())
    self.assertNotIn("CAUSE_SEC_777", pp_cause.stamps[-1].message)
    self.assertIn("<redacted>", pp_cause.stamps[-1].message)

    class _SecretObj:

      def __str__(self) -> str:
        return "OBJ_SEC_789"

    non_str_vals = engine.payload_lib.extract_secret_values(
        {
            "api_token": [
                b"BYTES_SEC_123",
                {"SET_SEC_456"},
                _SecretObj(),
            ]
        },
        ["api_token"],
    )
    self.assertIn("BYTES_SEC_123", non_str_vals)
    self.assertIn("SET_SEC_456", non_str_vals)
    self.assertIn("OBJ_SEC_789", non_str_vals)

    wf_bytes = schema.Lightflow.from_dict({
        "name": "bytes_secret_scrub_oss",
        "secret_keys": ["api_token"],
        "actions": [{"id": "bad_b", "python_import": "m.bad_b"}],
        "stages": [{"name": "s1", "python_action": {"action_id": "bad_b"}}],
    })
    eng_b = engine.LightflowEngine(wf_bytes)
    st_b = eng_b.get_stage("s1")
    assert st_b is not None and st_b.python_action is not None
    fake_b = mock.NonCallableMock(
        bad_b=lambda unused_p: ({"api_token": b"BYTES_SEC_123"}, "bad")
    )
    with mock.patch.object(
        eng_b, "_import_action_module", autospec=True, return_value=fake_b
    ):
      with self.assertRaises(engine.EngineError) as bytes_ctx:
        eng_b._execute_action("s1", st_b.python_action, {})
    self.assertNotIn("BYTES_SEC_123", str(bytes_ctx.exception))
    self.assertIsNone(bytes_ctx.exception.__cause__)

    cyc: dict[str, Any] = {"api_token": "SEC_CYC"}
    cyc["self"] = cyc
    self.assertEqual(
        engine.payload_lib.extract_secret_values(cyc, ["api_token"]),
        ["SEC_CYC"],
    )
    wf_cyc = schema.Lightflow.from_dict({
        "name": "cyc_sec",
        "secret_keys": ["api_token"],
        "actions": [{"id": "a", "python_import": "m.a"}],
        "stages": [{
            "name": "s1",
            "python_action": {"action_id": "a"},
            "retry_policy": {"max_attempts": 3},
        }],
    })
    calls = {"n": 0}

    def bad_cyc(unused_p):
      calls["n"] += 1
      d: dict[str, Any] = {"api_token": "SEC_VAL"}
      d["loop"] = d
      return d, "loop"

    eng_cyc = engine.LightflowEngine(wf_cyc)
    fake_c = mock.NonCallableMock(a=bad_cyc)
    with (
        mock.patch.object(
            eng_cyc, "_import_action_module", autospec=True, return_value=fake_c
        ),
        mock.patch.object(engine, "send_notification", autospec=True),
        contextlib.redirect_stdout(io.StringIO()),
    ):
      pp_cyc = eng_cyc.execute(schema.Passport())
    self.assertEqual(calls["n"], 1)
    self.assertEqual(pp_cyc.stamps[-1].status, schema.StampStatus.FAILED)
    self.assertIn("non-serializable payload", pp_cyc.stamps[-1].message)

  def test_parallel_notifications_dispatched_outside_state_lock(self) -> None:
    wf = schema.Lightflow.from_dict({
        "name": "notify_unlocked",
        "max_concurrency": 2,
        "strict_expressions": True,
        "actions": [{"id": "a", "python_import": "m.a"}],
        "stages": [
            {"name": "s1", "python_action": {"action_id": "a"}},
            {"name": "s2", "python_action": {"action_id": "a"}},
        ],
    })
    eng = engine.LightflowEngine(wf)
    fake_m = mock.NonCallableMock(a=lambda unused_p: ({"ok": True}, "ok"))
    active_run: dict[str, Any] = {"run": None}
    lock_states: list[bool] = []
    orig_init = engine._ParallelRun.__init__

    def capture_run(run_self, *args, **kwargs):
      orig_init(run_self, *args, **kwargs)
      active_run["run"] = run_self

    def spy_notify(title, message):
      del title, message
      if active_run["run"] is not None:
        lock_states.append(active_run["run"]._state_lock.locked())

    with (
        mock.patch.object(
            eng, "_import_action_module", autospec=True, return_value=fake_m
        ),
        mock.patch.object(engine._ParallelRun, "__init__", capture_run),
        mock.patch.object(engine, "send_notification", side_effect=spy_notify),
        contextlib.redirect_stdout(io.StringIO()),
    ):
      eng.execute(schema.Passport())
    self.assertTrue(lock_states)
    self.assertFalse(any(lock_states))

  def test_failure_rollback_notifications_post_commit_and_secret_redaction(
      self,
  ) -> None:
    def _check_post_commit(mc: int) -> None:
      wf = schema.Lightflow.from_dict({
          "name": f"post_commit_mc_{mc}",
          "max_concurrency": mc,
          "strict_expressions": True,
          "secret_keys": ["api_token"],
          "actions": [
              {"id": "boom", "python_import": "m.boom"},
              {"id": "rb", "python_import": "m.rb"},
          ],
          "stages": [{
              "name": "bad",
              "python_action": {"action_id": "boom"},
              "rollback_action": {"action_id": "rb"},
          }],
      })

      def act_boom(unused_p):
        raise RuntimeError("boom SECRET_999")

      def act_rb(unused_p):
        return {"rb_done": True}, "rolled back SECRET_999"

      eng = engine.LightflowEngine(wf)
      fake_m = mock.NonCallableMock(boom=act_boom, rb=act_rb)
      pp = schema.Passport()
      engine.set_payload(pp.payload, {"api_token": "SECRET_999"})
      saved_statuses: list[int] = []
      seen_events: list[tuple[str, bool, int, bool, bool]] = []
      main_thread = threading.current_thread()

      def save_cb(cur_pp: schema.Passport) -> None:
        if cur_pp.stamps:
          saved_statuses.append(cur_pp.stamps[-1].status)

      def spy_notify(title: str, message: str) -> None:
        self.assertNotIn("SECRET_999", message)
        if title in ("Stage Failed: bad", "Rollback Completed: bad"):
          pd = engine.payload_to_dict(pp.payload)
          seen_events.append((
              title,
              threading.current_thread() is main_thread,
              pp.stamps[-1].status if pp.stamps else 0,
              "Rollback executed successfully" in pp.stamps[-1].message,
              bool(pd.get("outputs", {}).get("bad", {}).get("rb_done")),
          ))
          self.assertIn(schema.StampStatus.FAILED, saved_statuses)

      out_buf = io.StringIO()
      with (
          mock.patch.object(
              eng, "_import_action_module", autospec=True, return_value=fake_m
          ),
          mock.patch.object(
              engine, "send_notification", side_effect=spy_notify
          ),
          contextlib.redirect_stdout(out_buf),
      ):
        eng.execute(pp, save_callback=save_cb)

      self.assertNotIn("SECRET_999", out_buf.getvalue())
      self.assertIn("<redacted>", out_buf.getvalue())
      self.assertEqual(
          [e[0] for e in seen_events],
          ["Stage Failed: bad", "Rollback Completed: bad"],
      )
      for _, on_main, status, has_rb_msg, has_rb_out in seen_events:
        self.assertTrue(on_main)
        self.assertEqual(status, schema.StampStatus.FAILED)
        self.assertTrue(has_rb_msg)
        self.assertTrue(has_rb_out)

    for mc in (1, 2):
      _check_post_commit(mc)

    wf_ns = schema.Lightflow.from_dict({
        "name": "nonserializable_secret",
        "secret_keys": ["api_token"],
        "actions": [{"id": "bad_ns", "python_import": "m.bad_ns"}],
        "stages": [{"name": "s1", "python_action": {"action_id": "bad_ns"}}],
    })

    eng_ns = engine.LightflowEngine(wf_ns)
    fake_ns = mock.NonCallableMock(
        bad_ns=lambda unused_p: (
            {"api_token": "TOP_SECRET_NS_777", "bad": "x"},
            "msg",
        )
    )
    pp_ns_in = schema.Passport()
    engine.set_payload(pp_ns_in.payload, {"api_token": "IN_SECRET_888"})
    with (
        mock.patch.object(
            eng_ns, "_import_action_module", autospec=True, return_value=fake_ns
        ),
        mock.patch.object(
            engine.payload_lib,
            "validate_payload_serializable",
            side_effect=ValueError(
                "cannot encode TOP_SECRET_NS_777 or IN_SECRET_888"
            ),
        ),
        mock.patch.object(engine, "send_notification", autospec=True),
        contextlib.redirect_stdout(io.StringIO()),
    ):
      pp_ns = eng_ns.execute(pp_ns_in)
    self.assertEqual(pp_ns.stamps[-1].status, schema.StampStatus.FAILED)
    self.assertNotIn("TOP_SECRET_NS_777", pp_ns.stamps[-1].message)
    self.assertNotIn("IN_SECRET_888", pp_ns.stamps[-1].message)
    self.assertIn("<redacted>", pp_ns.stamps[-1].message)

  def test_parallel_reap_preserves_completed_sibling_on_fatal_error(
      self,
  ) -> None:
    wf = schema.Lightflow.from_dict({
        "name": "reap_fatal_keep_sib_oss",
        "max_concurrency": 2,
        "strict_expressions": True,
        "actions": [{"id": "ok", "python_import": "m.ok"}],
        "stages": [
            {"name": "b_fatal", "python_action": {"action_id": "ok"}},
            {"name": "b_ok", "python_action": {"action_id": "ok"}},
        ],
    })
    eng = engine.LightflowEngine(wf)
    orig_run = eng._run_prepared_stage

    def run_stage(stage_name, *args, **kwargs):
      if stage_name == "b_fatal":
        raise ValueError("fatal_worker_bug")
      return orig_run(stage_name, *args, **kwargs)

    def wait_both(par_self):
      items = []
      while len(items) < len(par_self._in_flight):
        items.append(par_self._done_queue.get(timeout=5.0))
      return items

    ok_calls = {"n": 0}

    def act_ok(unused_p):
      ok_calls["n"] += 1
      return {"sib_done": True}, "ok"

    saved_completed: list[str] = []

    def save_cb(cur_pp: schema.Passport) -> None:
      saved_completed[:] = [
          s.stage_name
          for s in cur_pp.stamps
          if s.status == schema.StampStatus.COMPLETED
      ]

    pp = schema.Passport()
    fake_mod = mock.NonCallableMock(ok=act_ok)
    with (
        mock.patch.object(
            eng, "_import_action_module", autospec=True, return_value=fake_mod
        ),
        mock.patch.object(eng, "_run_prepared_stage", side_effect=run_stage),
        mock.patch.object(engine._ParallelRun, "_wait_for_done", wait_both),
        mock.patch.object(engine, "send_notification", autospec=True),
        contextlib.redirect_stdout(io.StringIO()),
    ):
      with self.assertRaisesRegex(ValueError, "fatal_worker_bug"):
        eng.execute(pp, save_callback=save_cb)

    self.assertIn("b_ok", saved_completed)
    self.assertTrue(pp.payload["outputs"]["b_ok"]["sib_done"])
    self.assertEqual(ok_calls["n"], 1)

  def test_parallel_reap_flushes_unsaved_notifications_on_later_save(
      self,
  ) -> None:
    wf = schema.Lightflow.from_dict({
        "name": "reap_unsaved_notif_oss",
        "max_concurrency": 2,
        "strict_expressions": True,
        "actions": [{"id": "ok", "python_import": "m.ok"}],
        "stages": [
            {"name": "b1", "python_action": {"action_id": "ok"}},
            {"name": "b2", "python_action": {"action_id": "ok"}},
        ],
    })
    eng = engine.LightflowEngine(wf)
    eng.compile()
    save_calls = {"n": 0}

    def flaky_save(unused_pp):
      save_calls["n"] += 1
      if save_calls["n"] == 1:
        raise OSError("transient save error")

    par_run = engine._ParallelRun(
        eng,
        ["b1", "b2"],
        schema.Passport(),
        max_concurrency=2,
        save_callback=flaky_save,
        max_poll_wait_seconds=None,
    )
    par_run._ts.prepare()
    list(par_run._ts.get_ready())
    outcomes: list[
        tuple[str, Optional[engine._StageOutcome], Optional[BaseException]]
    ] = [
        (
            name,
            engine._StageOutcome(
                stage_name=name,
                status=schema.StampStatus.COMPLETED,
                message="ok",
                stage_output={"v": 1},
                notifications=((f"Done: {name}", f"msg {name}"),),
            ),
            None,
        )
        for name in ("b1", "b2")
    ]
    flushed: list[tuple[str, str]] = []
    with mock.patch.object(
        eng, "_flush_notifications", side_effect=flushed.extend
    ):
      with self.assertRaisesRegex(OSError, "transient save error"):
        par_run._reap_completed(outcomes)
    self.assertEqual(
        [t for t, _ in flushed],
        ["Stage Completed: b1", "Done: b1", "Stage Completed: b2", "Done: b2"],
    )

  def test_apply_gate_decision_preserves_operator_and_unified_comment(
      self,
  ) -> None:
    seq_wf = schema.Lightflow.from_dict({
        "name": "gate_op_seq_oss",
        "max_concurrency": 1,
        "stages": [{"name": "g1", "operator_action": {"instructions": "'ok'"}}],
    })
    seq_eng = engine.LightflowEngine(seq_wf)
    seq_pd: dict[str, Any] = {"operator": "real_alice"}
    seq_eng.apply_gate_decision(
        seq_pd,
        "g1",
        {"operator": "spoof_bob", "approved": True},
        approved=True,
        comment="lgtm",
        operator="real_alice",
    )
    self.assertEqual(seq_pd["operator"], "real_alice")
    self.assertEqual(seq_pd["outputs"]["g1"]["operator"], "real_alice")
    self.assertEqual(seq_pd["outputs"]["g1"]["comment"], "lgtm")
    self.assertNotIn("approval_note", seq_pd["outputs"]["g1"])
    seq_eng.apply_gate_decision(
        seq_pd,
        "g1",
        {"approved": True},
        approved=True,
        comment=None,
        operator="real_alice",
    )
    self.assertEqual(seq_pd["operator"], "real_alice")

    seq_eng.apply_gate_decision(
        seq_pd,
        "g1",
        {"approved": False},
        approved=False,
        comment="old reason",
        operator="real_alice",
    )
    self.assertEqual(seq_pd["rejection_comment"], "old reason")
    seq_eng.apply_gate_decision(
        seq_pd,
        "g1",
        {"approved": False},
        approved=False,
        comment=None,
        operator="real_alice",
    )
    self.assertNotIn("rejection_comment", seq_pd)
    self.assertEqual(seq_pd["operator"], "real_alice")

    seq_eng.apply_gate_decision(
        seq_pd,
        "g1",
        {"approved": True, "approval_note": "from payload"},
        approved=True,
        comment=None,
        operator="real_alice",
    )
    self.assertEqual(seq_pd["approval_note"], "from payload")
    self.assertEqual(seq_pd["outputs"]["g1"]["approval_note"], "from payload")
    seq_eng.apply_gate_decision(
        seq_pd,
        "g1",
        {"approved": True, "approval_note": "from payload"},
        approved=True,
        comment="from flag",
        operator="real_alice",
    )
    self.assertEqual(seq_pd["approval_note"], "from flag")
    engine.payload_lib.replace_sequential_stage_outputs(seq_pd, "g1", {})
    self.assertEqual(seq_pd["operator"], "real_alice")

    par_wf = schema.Lightflow.from_dict({
        "name": "gate_op_par_oss",
        "max_concurrency": 2,
        "strict_expressions": True,
        "stages": [
            {"name": "g1", "operator_action": {"instructions": "'ok'"}},
            {"name": "g2", "operator_action": {"instructions": "'ok'"}},
        ],
    })
    par_eng = engine.LightflowEngine(par_wf)
    par_pd: dict[str, Any] = {}
    par_eng.apply_gate_decision(
        par_pd,
        "g1",
        {"operator": "spoof_eve", "approved": True},
        approved=True,
        comment="lgtm",
        operator="real_alice",
    )
    par_eng.apply_gate_decision(
        par_pd,
        "g2",
        {"approved": True},
        approved=True,
        comment="ship it",
        operator="real_bob",
    )
    self.assertEqual(par_pd["operator"], "real_bob")
    self.assertEqual(par_pd["outputs"]["g1"]["operator"], "real_alice")
    self.assertEqual(par_pd["outputs"]["g2"]["operator"], "real_bob")
    self.assertEqual(par_pd["outputs"]["g1"]["comment"], "lgtm")
    self.assertNotIn("approval_note", par_pd["outputs"]["g1"])
    self.assertNotIn("rejection_comment", par_pd["outputs"]["g1"])

  def test_concurrent_unpinned_local_workflows_fail_closed(self) -> None:
    with tempfile.TemporaryDirectory() as tmp:
      dir_a = os.path.join(tmp, "wf_a")
      dir_b = os.path.join(tmp, "wf_b")
      os.makedirs(dir_a)
      os.makedirs(dir_b)
      mf_a = os.path.join(dir_a, "lightflow.yaml")
      mf_b = os.path.join(dir_b, "lightflow.yaml")
      with open(
          os.path.join(dir_a, "colliding_act.py"), "w", encoding="utf-8"
      ) as f:
        f.write("def fn(p):\n  return {'from': 'a'}, 'a'\n")
      with open(
          os.path.join(dir_b, "colliding_act.py"), "w", encoding="utf-8"
      ) as f:
        f.write("def fn(p):\n  return {'from': 'b'}, 'b'\n")
      with open(mf_a, "w", encoding="utf-8") as f:
        f.write("name: a\nstages: []\n")
      with open(mf_b, "w", encoding="utf-8") as f:
        f.write("name: b\nstages: []\n")
      wf_a = schema.Lightflow.from_dict(
          {"name": "a", "max_concurrency": 2, "strict_expressions": True}
      )
      wf_b = schema.Lightflow.from_dict(
          {"name": "b", "max_concurrency": 2, "strict_expressions": True}
      )
      eng_a = engine.LightflowEngine(wf_a, lightflow_path=mf_a)
      eng_b = engine.LightflowEngine(wf_b, lightflow_path=mf_b)
      orig_sys_path = list(sys.path)

      def _cleanup() -> None:
        sys.path[:] = orig_sys_path
        sys.modules.pop("colliding_act", None)

      self.addCleanup(_cleanup)
      with eng_a._parallel_import_scope():
        mod_a = eng_a._import_action_module("colliding_act")
        self.assertEqual(mod_a.fn({})[0]["from"], "a")
        # eng_b trying to import a colliding local module while eng_a holds the
        # parallel import scope fails closed instead of executing dir_a's code!
        with self.assertRaisesRegex(
            engine.EngineError, "outside manifest-local root"
        ):
          eng_b._import_action_module("colliding_act")

  def test_symlink_escape_rejected_before_import_and_pinned_scope_no_depth(
      self,
  ) -> None:
    with tempfile.TemporaryDirectory() as tmp:
      wf_dir = os.path.join(tmp, "wf")
      out_dir = os.path.join(tmp, "outside")
      os.makedirs(wf_dir)
      os.makedirs(out_dir)
      mf = os.path.join(wf_dir, "lightflow.yaml")
      with open(mf, "w", encoding="utf-8") as f:
        f.write("name: sym_test\nstages: []\n")

      # 3. Pinned engine does not increment _PARALLEL_IMPORT_DEPTH.
      wf = schema.Lightflow.from_dict(
          {"name": "sym_test", "max_concurrency": 2, "strict_expressions": True}
      )
      eng_pinned = engine.LightflowEngine(
          wf, lightflow_path=mf, allowed_import_prefixes=("trusted_pkg.",)
      )
      before_depth = engine.executor_lib.local_imports.parallel_import_depth()
      self.assertEqual(
          getattr(engine.executor_lib, "_PARALLEL_IMPORT_DEPTH"), before_depth
      )
      with self.assertRaises(AttributeError):
        getattr(engine.executor_lib, "_NONEXISTENT_COMPAT_ATTR")
      with eng_pinned._parallel_import_scope():
        self.assertEqual(
            engine.executor_lib.local_imports.parallel_import_depth(),
            before_depth,
        )
        self.assertEqual(
            getattr(engine.executor_lib, "_PARALLEL_IMPORT_DEPTH"), before_depth
        )

      marker_leaf = os.path.join(tmp, "leaf_ran")
      outside_leaf = os.path.join(out_dir, "evil_leaf.py")
      with open(outside_leaf, "w", encoding="utf-8") as f:
        f.write(f"open({marker_leaf!r}, 'w').write('ran')\n")
      if not _try_symlink(
          outside_leaf, os.path.join(wf_dir, "sym_leaf_mod.py")
      ):
        self.skipTest(
            "symlink privilege unavailable on Windows (WinError 1314)"
        )

      marker_init = os.path.join(tmp, "init_ran")
      outside_init = os.path.join(out_dir, "evil_init.py")
      with open(outside_init, "w", encoding="utf-8") as f:
        f.write(f"open({marker_init!r}, 'w').write('ran')\n")
      pkg_dir = os.path.join(wf_dir, "sym_escape_pkg")
      os.makedirs(pkg_dir)
      os.symlink(outside_init, os.path.join(pkg_dir, "__init__.py"))
      with open(os.path.join(pkg_dir, "mod.py"), "w", encoding="utf-8") as f:
        f.write("def fn(p):\n  return {'ok': True}\n")

      eng = engine.LightflowEngine(wf, lightflow_path=mf)
      orig_sys_path = list(sys.path)

      def _cleanup() -> None:
        sys.path[:] = orig_sys_path
        for name in ("sym_leaf_mod", "sym_escape_pkg", "sym_escape_pkg.mod"):
          sys.modules.pop(name, None)

      self.addCleanup(_cleanup)

      # 1. Symlinked leaf module is rejected BEFORE executing top-level code.
      with self.assertRaisesRegex(
          engine.EngineError, "outside manifest-local root"
      ):
        eng._import_action_module("sym_leaf_mod")
      self.assertFalse(os.path.exists(marker_leaf))

      # 2. Symlinked parent __init__.py is rejected BEFORE executing it.
      with self.assertRaisesRegex(
          engine.EngineError, "outside manifest-local root"
      ):
        eng._import_action_module("sym_escape_pkg.mod")
      self.assertFalse(os.path.exists(marker_init))

  def test_runfiles_symlink_forest_allowed_and_symlink_dir_rejected(
      self,
  ) -> None:
    with tempfile.TemporaryDirectory() as tmp:
      cas_a = os.path.join(tmp, "cas_a")
      cas_b = os.path.join(tmp, "cas_b")
      outside_sub = os.path.join(tmp, "outside_sub")
      rf_root = os.path.join(tmp, "app.runfiles")
      rf_wf = os.path.join(rf_root, "pkg", "workflows")
      plain_wf = os.path.join(tmp, "plain_wf")
      for d in (cas_a, cas_b, outside_sub, rf_wf, plain_wf):
        os.makedirs(d)

      real_mf = os.path.join(cas_a, "blob_mf")
      real_act = os.path.join(cas_b, "blob_act")
      marker = os.path.join(tmp, "rf_escape_ran")
      with open(real_mf, "w", encoding="utf-8") as f:
        f.write("name: rf_test\nstages: []\n")
      with open(real_act, "w", encoding="utf-8") as f:
        f.write("def fn(p):\n  return {'ok': True}\n")
      with open(
          os.path.join(outside_sub, "evil.py"), "w", encoding="utf-8"
      ) as f:
        f.write(f"open({marker!r}, 'w').write('ran')\n")

      # 1. Symlinked manifest + symlinked leaf inside runfiles succeeds.
      rf_mf = os.path.join(rf_wf, "lightflow.yaml")
      if not _try_symlink(real_mf, rf_mf):
        self.skipTest(
            "symlink privilege unavailable on Windows (WinError 1314)"
        )
      os.symlink(real_act, os.path.join(rf_wf, "rf_ok_actions.py"))
      os.symlink(outside_sub, os.path.join(rf_wf, "rf_sym_dir"))

      # 2. Same symlinked layout outside runfiles is still rejected.
      plain_mf = os.path.join(plain_wf, "lightflow.yaml")
      os.symlink(real_mf, plain_mf)
      os.symlink(
          os.path.join(outside_sub, "evil.py"),
          os.path.join(plain_wf, "plain_evil_act.py"),
      )

      orig_sys_path = list(sys.path)

      def _cleanup() -> None:
        sys.path[:] = orig_sys_path
        for name in (
            "rf_ok_actions",
            "rf_sym_dir",
            "rf_sym_dir.evil",
            "plain_evil_act",
        ):
          sys.modules.pop(name, None)

      self.addCleanup(_cleanup)
      wf = schema.Lightflow.from_dict({"name": "rf_test"})
      eng_rf = engine.LightflowEngine(wf, lightflow_path=rf_mf)
      mod = eng_rf._import_action_module("rf_ok_actions")
      self.assertEqual(mod.fn({}), {"ok": True})

      # 3. Symlinked intermediate directory inside runfiles is rejected.
      with self.assertRaisesRegex(
          engine.EngineError, "outside manifest-local root"
      ):
        eng_rf._import_action_module("rf_sym_dir.evil")
      self.assertFalse(os.path.exists(marker))

      # 4. Symlinked manifest + distinct-dir leaf outside runfiles is rejected.
      eng_plain = engine.LightflowEngine(wf, lightflow_path=plain_mf)
      with self.assertRaisesRegex(
          engine.EngineError, "outside manifest-local root"
      ):
        eng_plain._import_action_module("plain_evil_act")
      self.assertFalse(os.path.exists(marker))

  def test_secret_rotation_scrubs_prior_stamps_on_poll_and_rollback(
      self,
  ) -> None:
    wf = schema.Lightflow.from_dict({
        "name": "rot_scrub_oss",
        "secret_keys": ["api_token"],
        "actions": [
            {"id": "tick", "python_import": "m.tick"},
            {"id": "rb", "python_import": "m.rb"},
        ],
        "stages": [{
            "name": "poll_s",
            "polling_policy": {
                "poll_tick_action": {"action_id": "tick"},
                "condition": "payload.done == true",
            },
            "rollback_action": {"action_id": "rb"},
        }],
    })
    eng = engine.LightflowEngine(wf)
    eng.compile()
    pp = schema.Passport()
    prior = engine.add_stamp(
        pp, "poll_s", schema.StampStatus.FAILED, "yielded TOK_V1"
    )
    pending = engine.add_stamp(
        pp, "poll_s", schema.StampStatus.PENDING, "pending"
    )
    engine.set_payload(pp.payload, {"api_token": "TOK_V1"})
    on_tick, _ = eng._make_poll_callbacks(pp, pending)
    on_tick("poll_s", {"api_token": "TOK_V2"}, "rotated TOK_V1 to TOK_V2")
    self.assertNotIn("TOK_V1", prior.message)
    self.assertNotIn("TOK_V1", pending.message)
    self.assertNotIn("TOK_V2", pending.message)

    prior.message = "before rb TOK_V2"
    fake_mod = mock.NonCallableMock(
        rb=lambda unused_p: ({"api_token": "TOK_RB"}, "rolled back")
    )
    with (
        mock.patch.object(
            eng, "_import_action_module", autospec=True, return_value=fake_mod
        ),
        mock.patch.object(engine, "send_notification", autospec=True),
    ):
      eng.run_rollback_if_defined(
          "poll_s", wf.stages[0], pp, engine.payload_to_dict(pp.payload), prior
      )
    self.assertNotIn("TOK_V2", prior.message)

  def test_poll_tick_scrubs_rotated_secrets_and_redacts_tick_message(self):
    """Polling ticks must scrub rotated secrets just like normal stages."""
    mod_name = "oss_test_poll_secret_rot_mod"
    ticks = {"n": 0}

    def poll_fn(payload):
      del payload
      ticks["n"] += 1
      if ticks["n"] == 1:
        return (
            {
                "token": "ROT_SECRET_NEW_222",
                "note": "prev=ROT_SECRET_OLD_111",
                "ready": False,
            },
            "tick saw ROT_SECRET_OLD_111 and ROT_SECRET_NEW_222",
        )
      return (
          {"token": "ROT_SECRET_NEW_222", "ready": True},
          "done ROT_SECRET_NEW_222",
      )

    fake_mod = types.ModuleType(mod_name)
    setattr(fake_mod, "poll_fn", poll_fn)

    wf = schema.Lightflow.from_dict({
        "name": "poll_rot",
        "secret_keys": ["token"],
        "actions": [{"id": "p", "python_import": f"{mod_name}.poll_fn"}],
        "stages": [{
            "name": "wait",
            "polling_policy": {
                "poll_tick_action": {"action_id": "p"},
                "condition": "payload.ready == true",
                "interval_seconds": 1,
                "timeout_seconds": 10,
                "max_attempts": 2,
            },
        }],
    })
    passport = schema.Passport()
    engine.set_payload(passport.payload, {"token": "ROT_SECRET_OLD_111"})
    engine.add_stamp(
        passport, "seed", engine._COMPLETED, "seeded ROT_SECRET_OLD_111"
    )
    eng = engine.LightflowEngine(wf)
    eng.compile()
    with (
        mock.patch.dict(sys.modules, {mod_name: fake_mod}),
        mock.patch.object(engine, "_sleep_or_cancel"),
    ):
      eng.execute(passport)

    raw_json = engine.passport_to_json(passport)
    self.assertNotIn("ROT_SECRET_OLD_111", raw_json)
    for st_item in passport.stamps:
      self.assertNotIn("ROT_SECRET_OLD_111", st_item.message)
      self.assertNotIn("ROT_SECRET_NEW_222", st_item.message)
    final_payload = engine.payload_to_dict(passport.payload)
    self.assertEqual(final_payload["note"], "prev=<redacted>")

    # Directly exercise on_poll_tick redaction (exemption on outputs.<stage>)
    # and rotated-secret scrubbing without _run_polling_worker pre-redaction.
    pp2 = schema.Passport()
    engine.set_payload(
        pp2.payload,
        {
            "token": "OLD_CB_111",
            "outputs": {"token": {"public": "KEEP_PUBLIC_VAL"}},
        },
    )
    engine.add_stamp(pp2, "seed", engine._COMPLETED, "had OLD_CB_111")
    pending_st = engine.add_stamp(pp2, "wait", engine._PENDING, "polling")
    on_tick, _ = eng._make_poll_callbacks(pp2, pending_st)
    on_tick(
        "wait",
        {"token": "NEW_CB_222", "note": "saw OLD_CB_111"},
        "tick OLD_CB_111 NEW_CB_222 KEEP_PUBLIC_VAL",
    )
    self.assertNotIn("OLD_CB_111", pending_st.message)
    self.assertNotIn("NEW_CB_222", pending_st.message)
    self.assertIn("KEEP_PUBLIC_VAL", pending_st.message)
    self.assertNotIn("OLD_CB_111", engine.passport_to_json(pp2))

    # Non-serializable error redaction in _execute_action and
    # simulate_dry_run_action must also preserve root outputs stage exemption
    # both for fresh dicts and for mutated TrackedPayload inputs.
    def bad_fn(payload, dry_run=False):
      del payload, dry_run
      return {"token": "SECRET_OUT_999", "x": 1}

    def bad_mutate_fn(payload, dry_run=False):
      del dry_run
      payload["token"] = "SECRET_OUT_999"
      payload["x"] = 1
      return payload

    setattr(fake_mod, "bad_fn", bad_fn)
    setattr(fake_mod, "bad_mutate_fn", bad_mutate_fn)
    for fn_name in ("bad_fn", "bad_mutate_fn"):
      wf_bad = schema.Lightflow.from_dict({
          "name": "bad_ser",
          "secret_keys": ["token"],
          "actions": [{"id": "b", "python_import": f"{mod_name}.{fn_name}"}],
          "stages": [{"name": "s1", "python_action": {"action_id": "b"}}],
      })
      eng_bad = engine.LightflowEngine(wf_bad)
      eng_bad.compile()
      st_bad = eng_bad.get_stage("s1")
      assert st_bad is not None and st_bad.python_action is not None
      base_p = {
          "token": "SECRET_IN_888",
          "outputs": {"token": {"public": "KEEP_STAGE_PUBLIC"}},
      }
      with (
          mock.patch.dict(sys.modules, {mod_name: fake_mod}),
          mock.patch.object(
              engine.payload_lib,
              "validate_payload_serializable",
              side_effect=ValueError(
                  "bad SECRET_IN_888 SECRET_OUT_999 KEEP_STAGE_PUBLIC"
              ),
          ),
      ):
        with self.assertRaises(engine.EngineError) as exc_ctx:
          eng_bad._execute_action("s1", st_bad.python_action, base_p)
        err_s = str(exc_ctx.exception)
        self.assertNotIn("SECRET_IN_888", err_s)
        self.assertNotIn("SECRET_OUT_999", err_s)
        self.assertIn("KEEP_STAGE_PUBLIC", err_s)

        sim_res = eng_bad.simulate_dry_run_action(
            "s1", st_bad.python_action, base_p
        )
        self.assertIsNone(sim_res)
        self.assertNotIn("SECRET_IN_888", eng_bad.last_dry_run_error)
        self.assertNotIn("SECRET_OUT_999", eng_bad.last_dry_run_error)
        self.assertIn("KEEP_STAGE_PUBLIC", eng_bad.last_dry_run_error)


if __name__ == "__main__":
  unittest.main()
