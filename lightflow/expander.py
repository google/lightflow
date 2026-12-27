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

"""Compile-time DAG desugaring for bounded `repeat_until` loops."""

from __future__ import annotations

import ast
import copy
import dataclasses
import graphlib
import keyword
import math
from typing import Any, Callable, Collection, Mapping, Optional, Sequence

# pylint: disable=g-import-not-at-top,g-bad-import-order
try:
  from . import cel_lite
  from . import integrity
  from . import payload as payload_lib
  from . import schema
except ImportError:
  from lightflow import cel_lite  # pyrefly: ignore[missing-import]
  from lightflow import integrity  # pyrefly: ignore[missing-import]
  from lightflow import payload as payload_lib  # pyrefly: ignore[missing-import]
  from lightflow import schema  # pyrefly: ignore[missing-import]
# pylint: enable=g-import-not-at-top,g-bad-import-order

MAX_LOOP_ITERATIONS = 25
MAX_EXPANDED_STAGES = 250
_LOOP_STAGE_SEPARATOR = "__"

_STAGE_STATUS_FUNCTIONS = frozenset(
    {"stage_status", "succeeded", "skipped", "failed"}
)
_LOOP_PREV_SENTINEL = "__lf_loop_prev__"


def expanded_loop_stage_name(
    loop_name: str, iteration: int, inner_name: str
) -> str:
  """Returns the expanded stage name for a loop iteration and inner stage."""
  return (
      f"{loop_name}{_LOOP_STAGE_SEPARATOR}{iteration}"
      f"{_LOOP_STAGE_SEPARATOR}{inner_name}"
  )


def build_loop_continuation_guard(
    loop_name: str,
    prev_iter: int,
    barrier_names: Sequence[str],
    body_stage_names: Sequence[str],
    prev_until: str,
) -> str:
  """Builds the canonical loop continuation guard `C_i` for `prev_iter`."""
  prev_barriers = [
      expanded_loop_stage_name(loop_name, prev_iter, b) for b in barrier_names
  ]
  prev_all = [
      expanded_loop_stage_name(loop_name, prev_iter, s)
      for s in body_stage_names
  ]
  no_fail = " && ".join(f"!failed({b!r})" for b in prev_barriers)
  any_ok = " || ".join(f"succeeded({s!r})" for s in prev_all)
  return f"({no_fail}) && ({any_ok}) && !({prev_until})"


@dataclasses.dataclass(frozen=True)
class LoopCollectorSpec:
  """Compile-time metadata for a single expanded `repeat_until` loop.

  Attributes:
    loop_name: Name of the outer `repeat_until` stage (and synthetic collector).
    max_iterations: Configured static iteration cap (1..25).
    body_stage_names: Inner stage names in manifest order.
    entry_stage_names: Inner stages with no intra-loop `run_after`.
    barrier_stage_names: Terminal inner stages plus parents of `ALL_DONE` inner
      stages.
    until_by_iter: Ordered `(iteration, rewritten_until_expr)` pairs for
      `1..max_iterations`.
    on_max_iterations: Policy string (`"COMPLETE"` or `"FAIL"`).
    include_history: Whether `payload.outputs.<loop_name>` includes `history`.
    iteration_stage_names: Ordered `(iteration, (expanded_stage_names...))`
      pairs for `1..max_iterations`.
    outer_run_after: Original outer `run_after` dependencies on the loop stage.
    outer_run_if: Original outer `run_if` expression on the loop stage.
    raw_until: Original unrewritten `until` expression for display/diagnostics.
    body_run_after: Ordered `(inner_stage_name, (direct_inner_deps...))` pairs.
    iteration_vars: Ordered `(var_name, (per_iter_values...))` pairs for
      `1..max_iterations`.
    reachable_iterations_by_stage: Ordered `(inner_stage_name, count)` pairs
      counting iterations where each stage is not statically unreachable.
  """

  loop_name: str
  max_iterations: int
  body_stage_names: tuple[str, ...]
  entry_stage_names: tuple[str, ...]
  barrier_stage_names: tuple[str, ...]
  until_by_iter: tuple[tuple[int, str], ...]
  on_max_iterations: str
  include_history: bool
  iteration_stage_names: tuple[tuple[int, tuple[str, ...]], ...]
  outer_run_after: tuple[str, ...]
  outer_run_if: str
  raw_until: str
  body_run_after: tuple[tuple[str, tuple[str, ...]], ...] = ()
  iteration_vars: tuple[tuple[str, tuple[Any, ...]], ...] = ()
  reachable_iterations_by_stage: tuple[tuple[str, int], ...] = ()

  def until_for_iteration(self, iteration: int) -> str:
    """Returns the rewritten `until` expression for 1-based `iteration`."""
    for idx, expr in self.until_by_iter:
      if idx == iteration:
        return expr
    raise KeyError(
        f"Iteration {iteration} out of range for loop '{self.loop_name}'."
    )

  def vars_for_iteration(self, iteration: int) -> dict[str, Any]:
    """Returns a deep-copied `{var: value}` dict for 1-based `iteration`."""
    if isinstance(iteration, bool) or not 1 <= iteration <= self.max_iterations:
      raise KeyError(
          f"Iteration {iteration} out of range for loop '{self.loop_name}'."
      )
    return {
        key: copy.deepcopy(values[iteration - 1])
        for key, values in self.iteration_vars
    }

  def stages_for_iteration(self, iteration: int) -> tuple[str, ...]:
    """Returns expanded stage names for 1-based `iteration`."""
    for idx, names in self.iteration_stage_names:
      if idx == iteration:
        return names
    return ()

  def expanded_stage_name(self, iteration: int, inner_name: str) -> str:
    """Returns the expanded stage name for `(iteration, inner_name)`."""
    return expanded_loop_stage_name(self.loop_name, iteration, inner_name)

  def continuation_guard(self, prev_iter: int) -> str:
    """Returns the canonical loop continuation guard `C_i` for `prev_iter`."""
    return build_loop_continuation_guard(
        self.loop_name,
        prev_iter,
        self.barrier_stage_names,
        self.body_stage_names,
        self.until_for_iteration(prev_iter),
    )

  def reachable_iterations(self, inner_name: str) -> int:
    """Returns max statically reachable iterations for `inner_name`."""
    for name, count in self.reachable_iterations_by_stage:
      if name == inner_name:
        return count
    return self.max_iterations


def collect_loop_iteration_snapshots(
    spec: LoopCollectorSpec,
    completed_stages: Collection[str],
    outputs_map: Mapping[str, Any],
) -> tuple[list[int], list[dict[str, Any]], list[str]]:
  """Collects completed loop iterations, inner snapshots, and stage names."""
  executed_iters: list[int] = []
  iter_snapshots: list[dict[str, Any]] = []
  completed_expanded: list[str] = []
  for k in range(1, spec.max_iterations + 1):
    iter_had_completed = False
    snap: dict[str, Any] = {}
    for inner_name in spec.body_stage_names:
      exp_name = spec.expanded_stage_name(k, inner_name)
      if exp_name in completed_stages:
        iter_had_completed = True
        completed_expanded.append(exp_name)
        raw_out = outputs_map.get(exp_name)
        snap[inner_name] = (
            copy.deepcopy(raw_out) if isinstance(raw_out, dict) else {}
        )
      else:
        snap[inner_name] = None
    if iter_had_completed:
      executed_iters.append(k)
      iter_snapshots.append(snap)
  return executed_iters, iter_snapshots, completed_expanded


@dataclasses.dataclass(frozen=True)
class LoopMetadata:
  """Aggregated metadata for all expanded `repeat_until` loops in a Lightflow.

  Attributes:
    collectors: Mapping from synthetic collector stage name `{L}` to its spec.
    stage_to_loop: Mapping from expanded inner stage name `{L}__{i}__{s}` to
      `(loop_name, iteration, inner_stage_name)`.
    until_guard_stages: Mapping from every `C_i`-guarded stage name (iter `i >
      1` entry stages and non-`ALL_SUCCESS` inner stages) to `(loop_name,
      prev_iteration)` for runtime strict-boolean `until` checks.
    guard_inner_run_if: Mapping from each `C_i`-guarded stage name to
      `(is_entry, rewritten_inner_run_if)` for compact guard display and
      deferred dry-run validation.
    iter1_compact_run_if: Mapping from each iteration-1 non-`ALL_SUCCESS`
      guarded stage name to its compacted display condition (omitting synthetic
      `succeeded(...)` wrappers).
  """

  collectors: Mapping[str, LoopCollectorSpec] = dataclasses.field(
      default_factory=dict
  )
  stage_to_loop: Mapping[str, tuple[str, int, str]] = dataclasses.field(
      default_factory=dict
  )
  until_guard_stages: Mapping[str, tuple[str, int]] = dataclasses.field(
      default_factory=dict
  )
  guard_inner_run_if: Mapping[str, tuple[bool, str]] = dataclasses.field(
      default_factory=dict
  )
  iter1_compact_run_if: Mapping[str, str] = dataclasses.field(
      default_factory=dict
  )

  @property
  def has_loops(self) -> bool:
    """Returns True when the workflow contains at least one `repeat_until`."""
    return bool(self.collectors)

  def is_collector(self, stage_name: str) -> bool:
    """Returns True if `stage_name` is a synthetic loop convergence stage."""
    return stage_name in self.collectors

  def get_collector(self, stage_name: str) -> Optional[LoopCollectorSpec]:
    """Returns the `LoopCollectorSpec` for `stage_name`, or None."""
    return self.collectors.get(stage_name)

  def is_loop_internal(self, stage_name: str) -> bool:
    """Returns True if `stage_name` is an expanded inner iteration stage."""
    return stage_name in self.stage_to_loop

  def all_loop_stage_names(self) -> frozenset[str]:
    """Returns all expanded inner stage names plus all collector stage names."""
    return frozenset(self.stage_to_loop) | frozenset(self.collectors)

  def until_guard_for_stage(self, stage_name: str) -> Optional[tuple[str, int]]:
    """Returns `(loop_name, prev_iteration)` if `stage_name` carries `C_i`."""
    return self.until_guard_stages.get(stage_name)

  def compact_run_if(
      self, stage_name: str, run_if: str
  ) -> tuple[str, bool, Optional[str]]:
    """Returns `(display_run_if, is_entry_compact, inner_run_if)`."""
    if not run_if or not self.has_loops:
      return run_if, False, None
    collector_spec = self.collectors.get(stage_name)
    if collector_spec is not None:
      return collector_spec.outer_run_if, False, None
    if stage_name in self.iter1_compact_run_if:
      return self.iter1_compact_run_if[stage_name], False, None
    guard_info = self.until_guard_stages.get(stage_name)
    if guard_info is None:
      return run_if, False, None
    spec = self.collectors.get(guard_info[0])
    if spec is None:
      return run_if, False, None
    short_until = f"!({spec.raw_until})"
    meta = self.guard_inner_run_if.get(stage_name)
    inner_cond = meta[1] if meta is not None else ""
    if meta is not None:
      display = (
          f"{short_until} && ({inner_cond})" if inner_cond else short_until
      )
      return display, meta[0], (inner_cond or None)
    cont_guard = spec.continuation_guard(guard_info[1])
    if cont_guard in run_if:
      return (
          run_if.replace(cont_guard, short_until),
          False,
          (inner_cond or None),
      )
    return run_if, False, (inner_cond or None)

  def build_loop_context(
      self,
      stage_name: str,
      outputs_map: Mapping[str, Any],
      allowed_stages: Collection[str],
  ) -> Optional[dict[str, Any]]:
    """Builds the injected `loop` dict for an expanded `repeat_until` stage."""
    info = self.stage_to_loop.get(stage_name)
    if info is None:
      return None
    loop_name, iter_idx, inner_name = info
    spec = self.collectors.get(loop_name)
    if spec is None:
      return None

    def _iter_outputs(it: int) -> dict[str, dict[str, Any]]:
      out: dict[str, dict[str, Any]] = {}
      for body_stage in spec.body_stage_names:
        exp_name = spec.expanded_stage_name(it, body_stage)
        if exp_name in allowed_stages:
          raw_out = outputs_map.get(exp_name)
          if isinstance(raw_out, dict):
            out[body_stage] = copy.deepcopy(raw_out)
      return out

    return {
        "name": loop_name,
        "stage": inner_name,
        "index": iter_idx,
        "max_iterations": spec.max_iterations,
        "is_first": iter_idx == 1,
        "is_last": iter_idx == spec.max_iterations,
        "vars": spec.vars_for_iteration(iter_idx),
        "outputs": _iter_outputs(iter_idx),
        "prev": _iter_outputs(iter_idx - 1) if iter_idx > 1 else {},
    }


def _and_expr(left: str, right: str) -> str:
  """Conjoins two CEL boolean expressions with safe parenthesization."""
  left_s = left.strip()
  right_s = right.strip()
  if not left_s:
    return right_s
  if not right_s:
    return left_s
  if left_s == "false" or right_s == "false":
    return "false"
  if left_s == "true":
    return right_s
  if right_s == "true":
    return left_s
  return f"({left_s}) && ({right_s})"


def _validate_identifier(name: str, label: str) -> None:
  """Validates that `name` is a non-empty non-keyword Python identifier."""
  if not name or not name.strip():
    raise cel_lite.EngineError(f"{label} is missing a non-empty name.")
  if not name.isidentifier() or keyword.iskeyword(name):
    reason = (
        "a Python keyword"
        if keyword.iskeyword(name)
        else "not a valid identifier"
    )
    raise cel_lite.EngineError(
        f"{label} '{name}' is {reason}. Use letters, digits, and underscores,"
        " starting with a letter or underscore."
    )


def _reject_nested_secret_keys(
    value: Any,
    secret_keys: frozenset[str],
    *,
    loop_name: str,
    var_name: str,
    path: str = "",
) -> None:
  """Recursively rejects any dict key in `iteration_vars` matching secrets."""
  if not secret_keys:
    return
  if isinstance(value, dict):
    for k, v in value.items():
      child_path = f"{path}.{k}" if path else str(k)
      if str(k) in secret_keys:
        raise cel_lite.EngineError(
            f"repeat_until '{loop_name}' iteration_vars['{var_name}'] contains"
            f" secret_keys entry '{k}' at '{child_path}'. Never embed secrets"
            " in compile-time iteration_vars; pass secrets via runtime"
            " --payload or python_action.static_kwargs instead."
        )
      _reject_nested_secret_keys(
          v,
          secret_keys,
          loop_name=loop_name,
          var_name=var_name,
          path=child_path,
      )
  elif isinstance(value, list):
    for idx, item in enumerate(value):
      child_path = f"{path}[{idx}]" if path else f"[{idx}]"
      _reject_nested_secret_keys(
          item,
          secret_keys,
          loop_name=loop_name,
          var_name=var_name,
          path=child_path,
      )


def _value_to_ast(value: Any) -> ast.expr:
  """Converts a JSON-compatible Python scalar/container to a CEL AST node."""
  if value is None or isinstance(value, (bool, int, float, str)):
    return ast.Constant(value=value)
  if isinstance(value, list):
    return ast.List(elts=[_value_to_ast(v) for v in value], ctx=ast.Load())
  if isinstance(value, dict):
    keys: list[Optional[ast.expr]] = [
        ast.Constant(value=str(k)) for k in value.keys()
    ]
    vals = [_value_to_ast(v) for v in value.values()]
    return ast.Dict(keys=keys, values=vals)
  raise cel_lite.EngineError(
      f"Unsupported iteration_vars value type: {type(value).__name__}."
  )


def _is_payload_node(node: ast.AST) -> bool:
  """Returns True when `node` is the bare `payload` identifier."""
  return isinstance(node, ast.Name) and node.id == "payload"


def _is_loop_name(node: ast.AST) -> bool:
  """Returns True when `node` is the bare `loop` identifier."""
  return isinstance(node, ast.Name) and node.id == "loop"


def _is_loop_attr(node: ast.AST, attr_name: str) -> bool:
  """Returns True when `node` is `loop.<attr_name>` or `loop['<attr_name>']`."""
  if isinstance(node, ast.Attribute):
    return _is_loop_name(node.value) and node.attr == attr_name
  if isinstance(node, ast.Subscript):
    return (
        _is_loop_name(node.value)
        and isinstance(node.slice, ast.Constant)
        and node.slice.value == attr_name
    )
  return False


def _loop_prev_target_name(node: ast.AST) -> Optional[str]:
  """If `node` is `loop.prev.<s>` or `loop.prev['s']`, returns `s`."""
  if isinstance(node, ast.Attribute) and _is_loop_attr(node.value, "prev"):
    return node.attr
  if (
      isinstance(node, ast.Subscript)
      and _is_loop_attr(node.value, "prev")
      and isinstance(node.slice, ast.Constant)
      and isinstance(node.slice.value, str)
  ):
    return node.slice.value
  return None


def _is_rooted_on_loop_prev(node: ast.AST) -> bool:
  """Returns True when `node` is an attr/subscript/method chain on `loop.prev`."""
  cur = node
  while True:
    if _loop_prev_target_name(cur) is not None or _is_loop_attr(cur, "prev"):
      return True
    if isinstance(cur, (ast.Attribute, ast.Subscript)):
      cur = cur.value
      continue
    if isinstance(cur, ast.Call) and isinstance(cur.func, ast.Attribute):
      cur = cur.func.value
      continue
    return False


def _make_outputs_stage_attr(expanded_stage_name: str) -> ast.Attribute:
  """Constructs AST node `payload.outputs.<expanded_stage_name>`."""
  return ast.Attribute(
      value=ast.Attribute(
          value=ast.Name(id="payload", ctx=ast.Load()),
          attr=payload_lib.STAGE_OUTPUTS_KEY,
          ctx=ast.Load(),
      ),
      attr=expanded_stage_name,
      ctx=ast.Load(),
  )


def _const_bool(node: ast.AST) -> Optional[bool]:
  """Extracts a compile-time boolean literal from `node`, or None."""
  if isinstance(node, ast.Constant) and isinstance(node.value, bool):
    return node.value
  if isinstance(node, ast.Name):
    if node.id == "true":
      return True
    if node.id == "false":
      return False
  return None


def _const_scalar(node: ast.AST) -> tuple[bool, Any]:
  """Extracts a compile-time scalar constant `(True, val)`, or `(False, None)`."""
  if isinstance(node, ast.Constant) and (
      node.value is None or isinstance(node.value, (bool, int, float, str))
  ):
    return True, node.value
  if isinstance(node, ast.Name):
    if node.id == "true":
      return True, True
    if node.id == "false":
      return True, False
    if node.id in ("null", "None"):
      return True, None
  return False, None


def _eval_const_compare(op: ast.cmpop, left: Any, right: Any) -> Optional[bool]:
  """Evaluates a pure-constant scalar comparison matching CEL-lite semantics."""
  if isinstance(op, ast.Eq):
    return left == right
  if isinstance(op, ast.NotEq):
    return left != right
  if isinstance(op, (ast.Lt, ast.LtE, ast.Gt, ast.GtE)):
    if left is None or right is None:
      return False
    try:
      if isinstance(op, ast.Lt):
        return bool(left < right)
      if isinstance(op, ast.LtE):
        return bool(left <= right)
      if isinstance(op, ast.Gt):
        return bool(left > right)
      return bool(left >= right)
    except TypeError:
      return None
  return None


_BOOL_RESULT_FUNCTIONS = frozenset(
    {"bool", "has", "succeeded", "skipped", "failed"}
)


def _is_guaranteed_bool_ast(node: ast.AST) -> bool:
  """Returns True if `node` always evaluates to a Python `bool` in CEL-lite."""
  if _const_bool(node) is not None:
    return True
  if isinstance(node, (ast.Compare, ast.BoolOp)):
    return True
  if isinstance(node, ast.UnaryOp) and isinstance(
      node.op, (ast.Invert, ast.Not)
  ):
    return True
  if (
      isinstance(node, ast.Call)
      and isinstance(node.func, ast.Name)
      and node.func.id in _BOOL_RESULT_FUNCTIONS
  ):
    return True
  if isinstance(node, ast.IfExp):
    return _is_guaranteed_bool_ast(node.body) and _is_guaranteed_bool_ast(
        node.orelse
    )
  return False


def _fold_constant_ast(node: ast.expr) -> ast.expr:
  """Constant-folds pure boolean/comparison/branch AST subtrees.

  Prunes dead `loop.is_first` / `loop.is_last` / `loop.index` branches while
  preserving runtime checks on earlier short-circuit `BoolOp` operands and
  CEL-lite's boolean return type on `&&`/`||`.

  Args:
    node: Rewritten CEL AST expression node.

  Returns:
    Folded AST expression node.
  """
  if isinstance(node, ast.IfExp):
    folded_test = _fold_constant_ast(node.test)
    test_bool = _const_bool(folded_test)
    if test_bool is not None:
      return _fold_constant_ast(node.body if test_bool else node.orelse)
    return ast.IfExp(
        test=folded_test,
        body=_fold_constant_ast(node.body),
        orelse=_fold_constant_ast(node.orelse),
    )

  if isinstance(node, ast.BoolOp):
    op_cls = type(node.op)
    is_and = isinstance(node.op, ast.And)
    short_val = False if is_and else True
    flat_children: list[ast.expr] = []

    def _flatten_bool(sub: ast.expr) -> None:
      if isinstance(sub, ast.BoolOp) and isinstance(sub.op, op_cls):
        for elem in sub.values:
          _flatten_bool(elem)
      else:
        flat_children.append(sub)

    _flatten_bool(node)
    kept: list[ast.expr] = []
    for child in flat_children:
      folded = _fold_constant_ast(child)
      c_bool = _const_bool(folded)
      if c_bool is short_val:
        if not kept:
          return ast.Constant(value=short_val)
        kept.append(ast.Constant(value=short_val))
        break
      if c_bool is (not short_val):
        continue
      kept.append(folded)
    if not kept:
      return ast.Constant(value=not short_val)
    if len(kept) == 1:
      if _is_guaranteed_bool_ast(kept[0]):
        return kept[0]
      return ast.Call(
          func=ast.Name(id="bool", ctx=ast.Load()),
          args=[kept[0]],
          keywords=[],
      )
    return ast.BoolOp(op=node.op, values=kept)

  if isinstance(node, ast.UnaryOp):
    folded_op = _fold_constant_ast(node.operand)
    if isinstance(node.op, (ast.Invert, ast.Not)):
      c_bool = _const_bool(folded_op)
      if c_bool is not None:
        return ast.Constant(value=not c_bool)
    if (
        isinstance(node.op, (ast.USub, ast.UAdd))
        and isinstance(folded_op, ast.Constant)
        and isinstance(folded_op.value, (int, float))
        and not isinstance(folded_op.value, bool)
    ):
      signed = (
          -folded_op.value
          if isinstance(node.op, ast.USub)
          else +folded_op.value
      )
      return ast.Constant(value=signed)
    return ast.UnaryOp(op=node.op, operand=folded_op)

  if isinstance(node, ast.Compare):
    folded_left = _fold_constant_ast(node.left)
    folded_comps = [_fold_constant_ast(c) for c in node.comparators]
    ok_left, cur_val = _const_scalar(folded_left)
    if ok_left:
      all_const = True
      chain_res = True
      for op, comp_node in zip(node.ops, folded_comps):
        ok_comp, comp_val = _const_scalar(comp_node)
        if not ok_comp:
          all_const = False
          break
        step = _eval_const_compare(op, cur_val, comp_val)
        if step is None:
          all_const = False
          break
        if not step:
          chain_res = False
        cur_val = comp_val
      if all_const:
        return ast.Constant(value=chain_res)
    return ast.Compare(left=folded_left, ops=node.ops, comparators=folded_comps)

  if isinstance(node, ast.BinOp):
    folded_left = _fold_constant_ast(node.left)
    folded_right = _fold_constant_ast(node.right)
    if (
        isinstance(folded_left, ast.Constant)
        and isinstance(folded_right, ast.Constant)
        and isinstance(folded_left.value, int)
        and isinstance(folded_right.value, int)
        and not isinstance(folded_left.value, bool)
        and not isinstance(folded_right.value, bool)
    ):
      lv, rv = folded_left.value, folded_right.value
      if isinstance(node.op, ast.Add):
        return ast.Constant(value=lv + rv)
      if isinstance(node.op, ast.Sub):
        return ast.Constant(value=lv - rv)
      if isinstance(node.op, ast.Mult):
        return ast.Constant(value=lv * rv)
      if isinstance(node.op, ast.FloorDiv) and rv != 0:
        return ast.Constant(value=lv // rv)
      if isinstance(node.op, ast.Mod) and rv != 0:
        return ast.Constant(value=lv % rv)
    return ast.BinOp(
        left=folded_left,
        op=node.op,
        right=folded_right,
    )

  if isinstance(node, ast.Attribute):
    return ast.Attribute(
        value=_fold_constant_ast(node.value),
        attr=node.attr,
        ctx=node.ctx,
    )

  if isinstance(node, ast.Subscript):
    return ast.Subscript(
        value=_fold_constant_ast(node.value),
        slice=_fold_constant_ast(node.slice),
        ctx=node.ctx,
    )

  if isinstance(node, ast.Call):
    return ast.Call(
        func=_fold_constant_ast(node.func),
        args=[_fold_constant_ast(a) for a in node.args],
        keywords=node.keywords,
    )

  if isinstance(node, ast.List):
    return ast.List(
        elts=[_fold_constant_ast(e) for e in node.elts], ctx=node.ctx
    )

  if isinstance(node, ast.Tuple):
    return ast.Tuple(
        elts=[_fold_constant_ast(e) for e in node.elts], ctx=node.ctx
    )

  if isinstance(node, ast.Set):
    return ast.Set(elts=[_fold_constant_ast(e) for e in node.elts])

  if isinstance(node, ast.Dict):
    return ast.Dict(
        keys=[
            _fold_constant_ast(k) if k is not None else None for k in node.keys
        ],
        values=[_fold_constant_ast(v) for v in node.values],
    )

  return node


@dataclasses.dataclass(frozen=True)
class _LoopIterCtx:
  """Immutable per-iteration context for loop expression/stage rewriting."""

  loop_name: str
  iteration: int
  max_iterations: int
  inner_stage_names: frozenset[str]
  iter_vars_for_iter: Mapping[str, Any]

  def expand_name(
      self, inner_name: str, iteration: Optional[int] = None
  ) -> str:
    """Returns `{loop_name}__{it}__{inner_name}` (default: `self.iteration`)."""
    it = self.iteration if iteration is None else iteration
    return expanded_loop_stage_name(self.loop_name, it, inner_name)


def _map_ast_children(
    node: ast.expr, fn: Callable[[ast.expr], ast.expr]
) -> ast.expr:
  """Reconstructs `node` with `fn` applied to each child expression."""
  if isinstance(node, ast.Attribute):
    return ast.Attribute(value=fn(node.value), attr=node.attr, ctx=node.ctx)
  if isinstance(node, ast.Subscript):
    return ast.Subscript(
        value=fn(node.value), slice=fn(node.slice), ctx=node.ctx
    )
  if isinstance(node, ast.Call):
    # For method calls (`obj.method(...)`), rewrite only `obj` so method
    # names like `.get`/`.has`/`.size` are never rewritten as inner stages.
    if isinstance(node.func, ast.Attribute):
      rewritten_func: ast.expr = ast.Attribute(
          value=fn(node.func.value),
          attr=node.func.attr,
          ctx=node.func.ctx,
      )
    else:
      rewritten_func = fn(node.func)
    return ast.Call(
        func=rewritten_func,
        args=[fn(a) for a in node.args],
        keywords=node.keywords,
    )
  if isinstance(node, ast.IfExp):
    return ast.IfExp(
        test=fn(node.test), body=fn(node.body), orelse=fn(node.orelse)
    )
  if isinstance(node, ast.BoolOp):
    return ast.BoolOp(op=node.op, values=[fn(v) for v in node.values])
  if isinstance(node, ast.UnaryOp):
    return ast.UnaryOp(op=node.op, operand=fn(node.operand))
  if isinstance(node, ast.BinOp):
    return ast.BinOp(left=fn(node.left), op=node.op, right=fn(node.right))
  if isinstance(node, ast.List):
    return ast.List(elts=[fn(e) for e in node.elts], ctx=node.ctx)
  if isinstance(node, ast.Tuple):
    return ast.Tuple(elts=[fn(e) for e in node.elts], ctx=node.ctx)
  if isinstance(node, ast.Set):
    return ast.Set(elts=[fn(e) for e in node.elts])
  if isinstance(node, ast.Dict):
    return ast.Dict(
        keys=[fn(k) if k is not None else None for k in node.keys],
        values=[fn(v) for v in node.values],
    )
  return node


def _rewrite_cel_expr(
    expr: str,
    ctx: _LoopIterCtx,
    *,
    context_label: str,
    allow_iter1_prev: bool = False,
) -> str:
  """Rewrites `loop.*` and intra-loop stage refs for a single iteration."""
  if not expr or not expr.strip():
    return expr
  try:
    raw_tree = cel_lite.parse_expression(expr)
  except (SyntaxError, TypeError) as exc:
    raise cel_lite.EngineError(
        f"repeat_until '{ctx.loop_name}' ({context_label}): invalid expression"
        f" {expr!r}: {exc}"
    ) from exc
  if raw_tree is None:
    return expr

  tree = copy.deepcopy(raw_tree)

  def _rewrite_node(node: ast.expr) -> ast.expr:
    # 1. Special-case `has(...)` before descending so `has(loop.prev.<s>...)`
    #    on iteration 1 validates `<s>` and folds cleanly to `false`.
    if (
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id == "has"
        and len(node.args) == 1
    ):
      rewritten_arg = _rewrite_node(node.args[0])
      if ctx.iteration == 1 and _is_rooted_on_loop_prev(node.args[0]):
        return ast.Constant(value=False)
      return ast.Call(func=node.func, args=[rewritten_arg], keywords=[])

    # 2. Stage-status built-ins referencing inner stages.
    if (
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id in _STAGE_STATUS_FUNCTIONS
        and len(node.args) == 1
        and isinstance(node.args[0], ast.Constant)
        and isinstance(node.args[0].value, str)
    ):
      target = node.args[0].value
      if target in ctx.inner_stage_names:
        return ast.Call(
            func=node.func,
            args=[ast.Constant(value=ctx.expand_name(target))],
            keywords=[],
        )
      return node

    # 3. `payload.outputs.get/has/contains('<inner>', ...)`
    if (
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and cel_lite.is_payload_outputs_node(node.func.value)
        and node.func.attr in ("get", "has", "contains")
        and node.args
        and isinstance(node.args[0], ast.Constant)
        and isinstance(node.args[0].value, str)
        and node.args[0].value in ctx.inner_stage_names
    ):
      new_func = ast.Attribute(
          value=_rewrite_node(node.func.value),
          attr=node.func.attr,
          ctx=node.func.ctx,
      )
      new_args = [ast.Constant(value=ctx.expand_name(node.args[0].value))] + [
          _rewrite_node(a) for a in node.args[1:]
      ]
      return ast.Call(func=new_func, args=new_args, keywords=[])

    # 4. `'<inner>' in payload.outputs`, `!'<inner>' in payload.outputs`,
    #    `'<inner>' not in payload.outputs`, and chained `in` comparisons.
    if isinstance(node, ast.Compare):
      new_left = _rewrite_node(node.left)
      new_comps = [_rewrite_node(c) for c in node.comparators]
      chain: list[ast.expr] = [new_left, *new_comps]
      for idx, op in enumerate(node.ops):
        if isinstance(
            op, (ast.In, ast.NotIn)
        ) and cel_lite.is_payload_outputs_node(chain[idx + 1]):
          lhs = chain[idx]
          if len(node.ops) == 1 and idx == 0:
            inverts = 0
            cur = lhs
            while isinstance(cur, ast.UnaryOp) and isinstance(
                cur.op, ast.Invert
            ):
              inverts += 1
              cur = cur.operand
            if (
                isinstance(cur, ast.Constant)
                and isinstance(cur.value, str)
                and cur.value in ctx.inner_stage_names
            ):
              rebuilt: ast.expr = ast.Constant(value=ctx.expand_name(cur.value))
              for _ in range(inverts):
                rebuilt = ast.UnaryOp(op=ast.Invert(), operand=rebuilt)
              chain[idx] = rebuilt
          elif (
              isinstance(lhs, ast.Constant)
              and isinstance(lhs.value, str)
              and lhs.value in ctx.inner_stage_names
          ):
            chain[idx] = ast.Constant(value=ctx.expand_name(lhs.value))
      return ast.Compare(left=chain[0], ops=node.ops, comparators=chain[1:])

    # 5. `loop.vars.<k>` and `loop.vars['k']`
    if isinstance(node, ast.Attribute) and _is_loop_attr(node.value, "vars"):
      var_key = node.attr
      if var_key not in ctx.iter_vars_for_iter:
        declared = ", ".join(sorted(ctx.iter_vars_for_iter)) or "(none)"
        raise cel_lite.EngineError(
            f"repeat_until '{ctx.loop_name}' ({context_label}): unknown"
            f" loop.vars.{var_key}. Declared iteration_vars: {declared}."
        )
      return _value_to_ast(ctx.iter_vars_for_iter[var_key])

    if isinstance(node, ast.Subscript) and _is_loop_attr(node.value, "vars"):
      if not (
          isinstance(node.slice, ast.Constant)
          and isinstance(node.slice.value, str)
      ):
        raise cel_lite.EngineError(
            f"repeat_until '{ctx.loop_name}' ({context_label}): loop.vars"
            " requires a literal string key (e.g. loop.vars.focus)."
        )
      var_key = node.slice.value
      if var_key not in ctx.iter_vars_for_iter:
        declared = ", ".join(sorted(ctx.iter_vars_for_iter)) or "(none)"
        raise cel_lite.EngineError(
            f"repeat_until '{ctx.loop_name}' ({context_label}): unknown"
            f" loop.vars['{var_key}']. Declared iteration_vars: {declared}."
        )
      return _value_to_ast(ctx.iter_vars_for_iter[var_key])

    # 6. `loop.prev.<s>` and `loop.prev['s']`
    prev_target = _loop_prev_target_name(node)
    if prev_target is not None:
      if prev_target not in ctx.inner_stage_names:
        declared = ", ".join(sorted(ctx.inner_stage_names))
        raise cel_lite.EngineError(
            f"repeat_until '{ctx.loop_name}' ({context_label}): loop.prev"
            f" references unknown inner stage '{prev_target}'. Inner stages:"
            f" {declared}."
        )
      if ctx.iteration > 1:
        return _make_outputs_stage_attr(
            ctx.expand_name(prev_target, ctx.iteration - 1)
        )
      if allow_iter1_prev:
        return ast.Constant(value=None)
      return ast.Attribute(
          value=ast.Name(id=_LOOP_PREV_SENTINEL, ctx=ast.Load()),
          attr=prev_target,
          ctx=ast.Load(),
      )

    if isinstance(node, ast.Subscript) and _is_loop_attr(node.value, "prev"):
      raise cel_lite.EngineError(
          f"repeat_until '{ctx.loop_name}' ({context_label}): loop.prev"
          " requires a literal inner stage name (e.g. loop.prev.fix)."
      )

    # 7. `loop.index`, `loop.max_iterations`, `loop.is_first`, `loop.is_last`
    #    (supports both attribute and literal string subscript forms).
    loop_key: Optional[str] = None
    if isinstance(node, ast.Attribute) and _is_loop_name(node.value):
      loop_key = node.attr
    elif (
        isinstance(node, ast.Subscript)
        and _is_loop_name(node.value)
        and isinstance(node.slice, ast.Constant)
        and isinstance(node.slice.value, str)
    ):
      loop_key = node.slice.value
    if loop_key is not None:
      if loop_key == "index":
        return ast.Constant(value=ctx.iteration)
      if loop_key == "max_iterations":
        return ast.Constant(value=ctx.max_iterations)
      if loop_key == "is_first":
        return ast.Constant(value=ctx.iteration == 1)
      if loop_key == "is_last":
        return ast.Constant(value=ctx.iteration == ctx.max_iterations)
      if loop_key == "vars":
        raise cel_lite.EngineError(
            f"repeat_until '{ctx.loop_name}' ({context_label}): 'loop.vars'"
            " must select a specific variable (e.g. loop.vars.focus)."
        )
      if loop_key == "prev":
        raise cel_lite.EngineError(
            f"repeat_until '{ctx.loop_name}' ({context_label}): 'loop.prev'"
            " must select a specific inner stage (e.g. loop.prev.audit)."
        )
      raise cel_lite.EngineError(
          f"repeat_until '{ctx.loop_name}' ({context_label}): unknown loop"
          f" attribute 'loop.{loop_key}'. Supported: loop.index,"
          " loop.max_iterations, loop.is_first, loop.is_last,"
          " loop.vars.<key>, loop.prev.<stage>."
      )

    if _is_loop_name(node):
      raise cel_lite.EngineError(
          f"repeat_until '{ctx.loop_name}' ({context_label}): bare 'loop'"
          " cannot be used as a value; use loop.index, loop.max_iterations,"
          " loop.is_first, loop.is_last, loop.vars.<key>, or loop.prev.<stage>."
      )

    # 8. `payload.outputs.<inner>` and `payload.outputs['<inner>']`
    if isinstance(node, ast.Attribute) and cel_lite.is_payload_outputs_node(
        node.value
    ):
      rewritten_base = _rewrite_node(node.value)
      if node.attr in ctx.inner_stage_names:
        return ast.Attribute(
            value=rewritten_base,
            attr=ctx.expand_name(node.attr),
            ctx=node.ctx,
        )
      return ast.Attribute(value=rewritten_base, attr=node.attr, ctx=node.ctx)

    if (
        isinstance(node, ast.Subscript)
        and cel_lite.is_payload_outputs_node(node.value)
        and isinstance(node.slice, ast.Constant)
        and isinstance(node.slice.value, str)
        and node.slice.value in ctx.inner_stage_names
    ):
      return ast.Subscript(
          value=_rewrite_node(node.value),
          slice=ast.Constant(value=ctx.expand_name(node.slice.value)),
          ctx=node.ctx,
      )

    # 9. Generic recursive descent.
    return _map_ast_children(node, _rewrite_node)

  rewritten_body = _rewrite_node(tree.body)
  folded_body = _fold_constant_ast(rewritten_body)

  if ctx.iteration == 1:
    for sub in ast.walk(folded_body):
      if (
          isinstance(sub, ast.Attribute)
          and isinstance(sub.value, ast.Name)
          and sub.value.id == _LOOP_PREV_SENTINEL
      ):
        raise cel_lite.EngineError(
            f"repeat_until '{ctx.loop_name}' ({context_label}) references"
            f" 'loop.prev.{sub.attr}' unconditionally on iteration 1 (where no"
            " previous iteration exists). Guard it with 'loop.is_first ? ... :"
            f" ...', '!loop.is_first && ...', or 'has(loop.prev.{sub.attr})'."
        )

  try:
    result = cel_lite.unparse_cel(folded_body)
    cel_lite.parse_expression(result)
  except (ValueError, SyntaxError) as exc:
    raise cel_lite.EngineError(
        f"repeat_until '{ctx.loop_name}' ({context_label}): failed to serialize"
        f" rewritten expression from {expr!r}: {exc}"
    ) from exc
  return result


def _rewrite_template_field(
    template: str,
    ctx: _LoopIterCtx,
    *,
    context_label: str,
    allow_iter1_prev: bool = False,
) -> str:
  """Rewrites `${...}` holes inside a `*_template` field while re-escaping `$`."""
  if not template:
    return template
  try:
    chunks = cel_lite.scan_template(template)
  except (SyntaxError, TypeError) as exc:
    raise cel_lite.EngineError(
        f"repeat_until '{ctx.loop_name}' ({context_label}): invalid template:"
        f" {exc}"
    ) from exc
  parts: list[str] = []
  for kind, content in chunks:
    if kind == "text":
      # Unconditionally double every `$` so trailing `$` before `${...}` (e.g.
      # `"$$${loop.index}"`) round-trips cleanly through `scan_template`.
      parts.append(content.replace("$", "$$"))
    else:
      rewritten = _rewrite_cel_expr(
          content,
          ctx,
          context_label=context_label,
          allow_iter1_prev=allow_iter1_prev,
      )
      parts.append(f"${{{rewritten}}}")
  return "".join(parts)


def _eval_static_loop_expr(
    expr: str,
    ctx: _LoopIterCtx,
    *,
    context_label: str,
    field_kind: str = "static_kwargs / dry_run_output",
) -> Any:
  """Evaluates a compile-time-only `loop.*` expression for static fields."""
  try:
    raw_tree = cel_lite.parse_expression(expr)
  except (SyntaxError, TypeError) as exc:
    raise cel_lite.EngineError(
        f"repeat_until '{ctx.loop_name}' ({context_label}): invalid expression"
        f" {expr!r}: {exc}"
    ) from exc
  if raw_tree is None:
    return ""
  is_action_struct = field_kind == "static_kwargs / dry_run_output"
  for sub in ast.walk(raw_tree):
    if _is_payload_node(sub):
      if is_action_struct:
        hint = (
            "read runtime values from the action's `payload` argument (or"
            " `loop['outputs']` with `loop=None`) instead."
        )
      else:
        hint = (
            "use static loop.* / loop.vars.* values or separate run_if"
            " stages instead."
        )
      raise cel_lite.EngineError(
          f"repeat_until '{ctx.loop_name}' ({context_label}): runtime"
          f" 'payload.*' cannot be interpolated into compile-time {field_kind};"
          f" {hint}"
      )
    if _is_loop_attr(sub, "prev"):
      if is_action_struct:
        hint = (
            "declare `loop=None` on the Python action and read `loop['prev']`"
            " instead."
        )
      else:
        hint = (
            "use static loop.* / loop.vars.* values or separate run_if"
            " stages instead."
        )
      raise cel_lite.EngineError(
          f"repeat_until '{ctx.loop_name}' ({context_label}): runtime"
          " 'loop.prev.*' cannot be interpolated into compile-time"
          f" {field_kind}; {hint}"
      )
    if (
        isinstance(sub, ast.Call)
        and isinstance(sub.func, ast.Name)
        and sub.func.id in _STAGE_STATUS_FUNCTIONS
    ):
      raise cel_lite.EngineError(
          f"repeat_until '{ctx.loop_name}' ({context_label}): runtime"
          f" '{sub.func.id}()' cannot be used inside compile-time {field_kind}."
      )
  rewritten = _rewrite_cel_expr(expr, ctx, context_label=context_label)
  rewritten_tree = cel_lite.parse_expression(rewritten)
  undef = cel_lite.extract_undefined_identifiers(rewritten_tree)
  if undef:
    raise cel_lite.EngineError(
        f"repeat_until '{ctx.loop_name}' ({context_label}): undefined"
        f" identifier '{undef[0]}' in {field_kind} expression {expr!r}."
    )
  try:
    return cel_lite.evaluate_cel(rewritten, {}, strict=True)
  except cel_lite.EngineError as exc:
    raise type(exc)(
        f"repeat_until '{ctx.loop_name}' ({context_label}): {exc}"
    ) from exc


def _rewrite_static_value(
    value: Any,
    ctx: _LoopIterCtx,
    *,
    context_label: str,
    field_kind: str = "static_kwargs / dry_run_output",
) -> Any:
  """Recursively substitutes `${loop.*}` in compile-time static fields."""
  if isinstance(value, dict):
    return {
        k: _rewrite_static_value(
            v,
            ctx,
            context_label=f"{context_label}.{k}",
            field_kind=field_kind,
        )
        for k, v in value.items()
    }
  if isinstance(value, list):
    return [
        _rewrite_static_value(
            item,
            ctx,
            context_label=f"{context_label}[{idx}]",
            field_kind=field_kind,
        )
        for idx, item in enumerate(value)
    ]
  if isinstance(value, str) and "${" in value:
    try:
      chunks = cel_lite.scan_template(value)
    except (SyntaxError, TypeError) as exc:
      raise cel_lite.EngineError(
          f"repeat_until '{ctx.loop_name}' ({context_label}): invalid template"
          f" {value!r}: {exc}"
      ) from exc
    if not chunks:
      return ""
    if len(chunks) == 1 and chunks[0][0] == "text":
      return chunks[0][1]
    if len(chunks) == 1 and chunks[0][0] == "expr":
      return _eval_static_loop_expr(
          chunks[0][1],
          ctx,
          context_label=context_label,
          field_kind=field_kind,
      )
    parts: list[str] = []
    for kind, content in chunks:
      if kind == "text":
        parts.append(content)
      else:
        val = _eval_static_loop_expr(
            content,
            ctx,
            context_label=context_label,
            field_kind=field_kind,
        )
        if field_kind == "subagent_action.model" and (
            isinstance(val, bool)
            or not isinstance(val, (str, int, float))
            or (isinstance(val, float) and not math.isfinite(val))
        ):
          raise cel_lite.EngineError(
              f"repeat_until '{ctx.loop_name}' ({context_label}): model"
              " template interpolation must evaluate to a string or finite"
              f" number, got {val!r}."
          )
        parts.append(cel_lite.format_cel_string(val))
    return "".join(parts)
  return value


def _rewrite_python_action_structs(
    action: schema.PythonAction,
    ctx: _LoopIterCtx,
    *,
    context_prefix: str,
) -> None:
  """Rewrites `${loop.*}` in `static_kwargs` and optional `dry_run_output`."""
  sk = payload_lib.static_kwargs_dict(action)
  if sk:
    if "loop" in sk:
      raise cel_lite.EngineError(
          f"repeat_until '{ctx.loop_name}' ({context_prefix}.static_kwargs)"
          " cannot declare reserved key 'loop'; Lightflow injects `loop`"
          " automatically for actions declaring a `loop` parameter."
      )
    rewritten_sk = _rewrite_static_value(
        sk, ctx, context_label=f"{context_prefix}.static_kwargs"
    )
    try:
      payload_lib.validate_payload_serializable(rewritten_sk)
    except Exception as exc:
      raise cel_lite.EngineError(
          f"repeat_until '{ctx.loop_name}' ({context_prefix}.static_kwargs)"
          f" produced non-JSON-serializable value: {exc}"
      ) from exc
    payload_lib.set_action_static_kwargs(action, rewritten_sk)
  dro = payload_lib.dry_run_output_dict(action)
  if dro is not None:
    rewritten_dro = _rewrite_static_value(
        dro, ctx, context_label=f"{context_prefix}.dry_run_output"
    )
    try:
      payload_lib.validate_payload_serializable(rewritten_dro)
    except Exception as exc:
      raise cel_lite.EngineError(
          f"repeat_until '{ctx.loop_name}' ({context_prefix}.dry_run_output)"
          f" produced non-JSON-serializable value: {exc}"
      ) from exc
    payload_lib.set_action_dry_run_output(action, rewritten_dro)


def _validate_outer_post_condition(
    post_condition: str,
    *,
    loop_name: str,
    inner_stage_names: frozenset[str],
) -> None:
  """Rejects `loop.*` or bare inner-stage refs in `L.post_condition`."""
  if not post_condition or not post_condition.strip():
    return
  try:
    tree = cel_lite.parse_expression(post_condition)
  except (SyntaxError, TypeError) as exc:
    raise cel_lite.EngineError(
        f"Stage '{loop_name}' post_condition has invalid expression"
        f" {post_condition!r}: {exc}"
    ) from exc
  if tree is None:
    return
  for sub in ast.walk(tree):
    if _is_loop_name(sub):
      raise cel_lite.EngineError(
          f"Stage '{loop_name}' post_condition runs on the loop collector"
          " outside iteration scope and cannot reference 'loop.*'; read"
          f" 'payload.outputs.{loop_name}.last.<stage>', '.converged', or"
          " '.iterations_run' instead."
      )
  for stage_ref in cel_lite.extract_payload_output_stage_refs(tree):
    if stage_ref in inner_stage_names:
      raise cel_lite.EngineError(
          f"Stage '{loop_name}' post_condition cannot read bare inner stage"
          f" 'payload.outputs.{stage_ref}' directly; read"
          f" 'payload.outputs.{loop_name}.last.{stage_ref}' instead."
      )


@dataclasses.dataclass(frozen=True)
class _ValidatedLoopBlock:
  """Validated metadata extracted from a `repeat_until` container stage."""

  max_iterations: int
  raw_until: str
  inner_stages: list[schema.Stage]
  iter_vars: dict[str, list[Any]]
  on_max_policy: str
  include_history: bool
  entry_names: tuple[str, ...]
  barrier_names: tuple[str, ...]


def _validate_loop_inner_dag(
    loop_name: str,
    inner_stages: Sequence[schema.Stage],
    *,
    all_outer_names: frozenset[str],
    secret_keys: frozenset[str],
) -> tuple[tuple[str, ...], tuple[str, ...]]:
  """Validates inner stage names, acyclicity, entries, and barrier nodes."""
  seen_inner: set[str] = set()
  for inner in inner_stages:
    _validate_identifier(inner.name, f"repeat_until '{loop_name}' inner stage")
    if inner.name.startswith("_"):
      raise cel_lite.EngineError(
          f"repeat_until '{loop_name}': inner stage name '{inner.name}' cannot"
          " start with '_' (private attributes are blocked in CEL, including"
          f" payload.outputs.{loop_name}.last.{inner.name})."
      )
    if _LOOP_STAGE_SEPARATOR in inner.name:
      raise cel_lite.EngineError(
          f"repeat_until '{loop_name}': inner stage name '{inner.name}' cannot"
          f" contain '{_LOOP_STAGE_SEPARATOR}' (reserved for expanded loop"
          f" stage names '{loop_name}__<i>__<stage>')."
      )
    if inner.HasField("repeat_until"):
      raise cel_lite.EngineError(
          f"repeat_until '{loop_name}': nested repeat_until on inner stage"
          f" '{inner.name}' is not supported."
      )
    if inner.name in seen_inner:
      raise cel_lite.EngineError(
          f"repeat_until '{loop_name}': duplicate inner stage name"
          f" '{inner.name}'."
      )
    if inner.name == integrity.PROGRAM_AUDIT_STAGE:
      raise cel_lite.EngineError(
          f"repeat_until '{loop_name}': inner stage name '{inner.name}' is"
          " reserved for Lightflow audit stamps."
      )
    if inner.name in secret_keys:
      raise cel_lite.EngineError(
          f"repeat_until '{loop_name}': inner stage name '{inner.name}'"
          " collides with secret_keys."
      )
    if inner.name in all_outer_names:
      raise cel_lite.EngineError(
          f"repeat_until '{loop_name}': inner stage name '{inner.name}'"
          " collides with an outer stage name. Rename the inner stage to"
          " avoid shadowing."
      )
    seen_inner.add(inner.name)

  children_by_inner: dict[str, list[schema.Stage]] = {
      st.name: [] for st in inner_stages
  }
  ts = graphlib.TopologicalSorter()
  entry_names: list[str] = []
  for inner in inner_stages:
    deps = list(inner.run_after)
    for dep in deps:
      if dep == inner.name:
        raise cel_lite.EngineError(
            f"repeat_until '{loop_name}': inner stage '{inner.name}' cannot"
            " depend on itself."
        )
      if dep not in seen_inner:
        raise cel_lite.EngineError(
            f"repeat_until '{loop_name}': inner stage '{inner.name}' run_after"
            f" references '{dep}', which is not an inner stage of"
            f" '{loop_name}'. Declare outer dependencies on"
            f" '{loop_name}'.run_after instead."
        )
      children_by_inner[dep].append(inner)
    ts.add(inner.name, *deps)
    if not deps:
      if inner.trigger_rule != schema.TriggerRule.ALL_SUCCESS:
        raise cel_lite.EngineError(
            f"repeat_until '{loop_name}': inner entry stage '{inner.name}'"
            " (with empty run_after) cannot set a custom trigger_rule; set"
            f" trigger_rule on outer stage '{loop_name}' instead."
        )
      entry_names.append(inner.name)
  try:
    ts.prepare()
  except graphlib.CycleError as exc:
    raise cel_lite.EngineError(
        f"repeat_until '{loop_name}' inner stages contain a dependency cycle:"
        f" {exc}"
    ) from exc

  barrier_names = tuple(
      inner.name
      for inner in inner_stages
      if (
          not children_by_inner[inner.name]
          or any(
              child.trigger_rule == schema.TriggerRule.ALL_DONE
              for child in children_by_inner[inner.name]
          )
      )
  )
  return tuple(entry_names), barrier_names


def _validate_loop_iteration_vars(
    loop_name: str,
    block: schema.RepeatUntilBlock,
    max_iterations: int,
    secret_keys: frozenset[str],
) -> dict[str, list[Any]]:
  """Validates `repeat_until.iteration_vars` keys, lengths, and serializability."""
  iter_vars = payload_lib.iteration_vars_dict(block)
  for var_key, var_list in iter_vars.items():
    _validate_identifier(
        var_key, f"repeat_until '{loop_name}' iteration_vars key"
    )
    if var_key.startswith("_"):
      raise cel_lite.EngineError(
          f"repeat_until '{loop_name}' iteration_vars key '{var_key}' cannot"
          " start with '_' (private attributes are blocked in CEL)."
      )
    if var_key in secret_keys:
      raise cel_lite.EngineError(
          f"repeat_until '{loop_name}' iteration_vars key '{var_key}' collides"
          " with secret_keys; pass secrets via runtime --payload or"
          " python_action.static_kwargs instead."
      )
    if not isinstance(var_list, list):
      raise cel_lite.EngineError(
          f"repeat_until '{loop_name}' iteration_vars['{var_key}'] must be a"
          f" list, got {type(var_list).__name__}."
      )
    if len(var_list) != max_iterations:
      raise cel_lite.EngineError(
          f"repeat_until '{loop_name}' iteration_vars['{var_key}'] has"
          f" {len(var_list)} item(s), but max_iterations is {max_iterations}."
      )
    try:
      payload_lib.validate_payload_serializable({"_": var_list})
    except Exception as exc:
      raise cel_lite.EngineError(
          f"repeat_until '{loop_name}' iteration_vars['{var_key}'] is not"
          f" JSON-serializable: {exc}"
      ) from exc
    _reject_nested_secret_keys(
        var_list,
        secret_keys,
        loop_name=loop_name,
        var_name=var_key,
    )
  return iter_vars


def _validate_container_stage(
    stage: schema.Stage,
    *,
    all_outer_names: frozenset[str],
    secret_keys: frozenset[str],
) -> _ValidatedLoopBlock:
  """Validates a `repeat_until` stage and returns parsed body metadata."""
  loop_name = stage.name
  _validate_identifier(loop_name, "Stage")
  if loop_name.startswith("_"):
    raise cel_lite.EngineError(
        f"Stage name '{loop_name}' cannot start with '_' (private attributes"
        " are blocked in CEL)."
    )
  if _LOOP_STAGE_SEPARATOR in loop_name:
    raise cel_lite.EngineError(
        f"repeat_until stage name '{loop_name}' cannot contain"
        f" '{_LOOP_STAGE_SEPARATOR}' (reserved for expanded loop stage names"
        " '<loop>__<i>__<stage>')."
    )
  if loop_name == integrity.PROGRAM_AUDIT_STAGE:
    raise cel_lite.EngineError(
        f"Stage name '{loop_name}' is reserved for Lightflow audit stamps."
    )
  if loop_name in secret_keys:
    raise cel_lite.EngineError(
        f"Stage name '{loop_name}' collides with secret_keys; rename the stage."
    )
  if stage.run_if and not stage.run_if.strip():
    raise cel_lite.EngineError(
        f"Stage '{loop_name}' run_if must not be blank whitespace."
    )

  for forbidden_action in (
      "python_action",
      "operator_action",
      "subagent_action",
  ):
    if stage.HasField(forbidden_action):
      raise cel_lite.EngineError(
          f"Stage '{loop_name}' cannot combine repeat_until with"
          f" {forbidden_action}; attach actions to inner repeat_until.stages."
      )
  for forbidden_policy in (
      "retry_policy",
      "polling_policy",
      "rollback_action",
  ):
    if stage.HasField(forbidden_policy):
      raise cel_lite.EngineError(
          f"Stage '{loop_name}' cannot set {forbidden_policy} on a"
          " repeat_until stage; attach it to the specific inner stage(s)"
          " instead."
      )
  if stage.protected_paths:
    raise cel_lite.EngineError(
        f"Stage '{loop_name}' cannot set protected_paths on a repeat_until"
        " stage; set protected_paths on specific inner stage(s) or at"
        " workflow level instead."
    )
  if stage.effects:
    raise cel_lite.EngineError(
        f"Stage '{loop_name}' cannot set effects on a repeat_until stage;"
        " declare effects on the specific inner stage(s) instead."
    )
  if stage.HasField("timeout_seconds"):
    raise cel_lite.EngineError(
        f"Stage '{loop_name}' cannot set timeout_seconds on a repeat_until"
        " stage; set timeout_seconds on specific inner stage(s) instead."
    )

  block = stage.repeat_until
  if block is None:
    raise cel_lite.EngineError(
        f"Stage '{loop_name}' is missing repeat_until configuration."
    )
  max_iterations = block.max_iterations
  if (
      isinstance(max_iterations, bool)
      or not isinstance(max_iterations, int)
      or max_iterations < 1
      or max_iterations > MAX_LOOP_ITERATIONS
  ):
    raise cel_lite.EngineError(
        f"repeat_until '{loop_name}': max_iterations must be an integer"
        f" between 1 and {MAX_LOOP_ITERATIONS}, got {max_iterations!r}."
    )

  raw_until = (block.until or "").strip()
  if not raw_until:
    raise cel_lite.EngineError(
        f"repeat_until '{loop_name}' requires a non-empty 'until' CEL boolean"
        " expression."
    )
  try:
    cel_lite.parse_expression(raw_until)
  except (SyntaxError, TypeError) as exc:
    raise cel_lite.EngineError(
        f"repeat_until '{loop_name}': invalid 'until' expression"
        f" {raw_until!r}: {exc}"
    ) from exc

  inner_stages = list(block.stages)
  if not inner_stages:
    raise cel_lite.EngineError(
        f"repeat_until '{loop_name}' must declare at least one inner stage."
    )

  reserved_prefix = f"{loop_name}{_LOOP_STAGE_SEPARATOR}"
  for outer_name in sorted(all_outer_names):
    if outer_name != loop_name and outer_name.startswith(reserved_prefix):
      raise cel_lite.EngineError(
          f"Stage name '{outer_name}' collides with reserved expansion prefix"
          f" '{reserved_prefix}*' of repeat_until '{loop_name}'."
      )

  entry_names, barrier_names = _validate_loop_inner_dag(
      loop_name,
      inner_stages,
      all_outer_names=all_outer_names,
      secret_keys=secret_keys,
  )
  iter_vars = _validate_loop_iteration_vars(
      loop_name, block, max_iterations, secret_keys
  )

  max_iter_policy = schema.RepeatUntilBlock.MaxIterationsPolicy
  if block.on_max_iterations == max_iter_policy.FAIL:
    on_max_policy = "FAIL"
  elif block.on_max_iterations in (
      max_iter_policy.MAX_ITERATIONS_POLICY_UNSPECIFIED,
      max_iter_policy.COMPLETE,
  ):
    on_max_policy = "COMPLETE"
  else:
    raise cel_lite.EngineError(
        f"repeat_until '{loop_name}': unknown on_max_iterations value"
        f" {block.on_max_iterations!r}; expected COMPLETE or FAIL."
    )

  _validate_outer_post_condition(
      stage.post_condition,
      loop_name=loop_name,
      inner_stage_names=frozenset(st.name for st in inner_stages),
  )

  return _ValidatedLoopBlock(
      max_iterations=max_iterations,
      raw_until=raw_until,
      inner_stages=inner_stages,
      iter_vars=iter_vars,
      on_max_policy=on_max_policy,
      include_history=bool(block.include_history),
      entry_names=entry_names,
      barrier_names=barrier_names,
  )


def _outer_trigger_guard(
    outer_run_after: Sequence[str],
    trigger_rule: int,
) -> str:
  """Builds the outer trigger guard `O` matching `L.trigger_rule`."""
  if not outer_run_after:
    return ""
  if trigger_rule == schema.TriggerRule.ALL_SUCCESS:
    return " && ".join(f"succeeded({dep!r})" for dep in outer_run_after)
  if trigger_rule == schema.TriggerRule.NONE_FAILED:
    return " && ".join(f"!failed({dep!r})" for dep in outer_run_after)
  return ""


def _rewrite_expanded_inner_stage(
    inner: schema.Stage,
    ctx: _LoopIterCtx,
    *,
    upstream_unreachable_iter1: bool = False,
) -> schema.Stage:
  """Clones and rewrites all expressions/templates/structs on one inner stage."""
  cloned = payload_lib.clone_stage(inner)
  cloned.name = ctx.expand_name(inner.name)
  ctx_base = f"stage '{inner.name}' iter {ctx.iteration}"

  if cloned.run_if:
    cloned.run_if = _rewrite_cel_expr(
        cloned.run_if,
        ctx,
        context_label=f"{ctx_base}.run_if",
        allow_iter1_prev=upstream_unreachable_iter1,
    )
    if upstream_unreachable_iter1:
      cloned.run_if = "false"
  body_allow_prev = upstream_unreachable_iter1 or (
      ctx.iteration == 1 and cloned.run_if.strip() == "false"
  )
  if cloned.post_condition:
    cloned.post_condition = _rewrite_cel_expr(
        cloned.post_condition,
        ctx,
        context_label=f"{ctx_base}.post_condition",
        allow_iter1_prev=body_allow_prev,
    )

  if cloned.HasField("python_action") and cloned.python_action:
    _rewrite_python_action_structs(
        cloned.python_action,
        ctx,
        context_prefix=f"{ctx_base}.python_action",
    )
  if cloned.HasField("rollback_action") and cloned.rollback_action:
    _rewrite_python_action_structs(
        cloned.rollback_action,
        ctx,
        context_prefix=f"{ctx_base}.rollback_action",
    )

  if cloned.HasField("operator_action") and cloned.operator_action:
    op = cloned.operator_action
    if op.instructions:
      op.instructions = _rewrite_cel_expr(
          op.instructions,
          ctx,
          context_label=f"{ctx_base}.operator_action.instructions",
          allow_iter1_prev=body_allow_prev,
      )
    if op.instructions_template:
      op.instructions_template = _rewrite_template_field(
          op.instructions_template,
          ctx,
          context_label=f"{ctx_base}.operator_action.instructions_template",
          allow_iter1_prev=body_allow_prev,
      )

  if cloned.HasField("subagent_action") and cloned.subagent_action:
    sub = cloned.subagent_action
    if sub.prompt:
      sub.prompt = _rewrite_cel_expr(
          sub.prompt,
          ctx,
          context_label=f"{ctx_base}.subagent_action.prompt",
          allow_iter1_prev=body_allow_prev,
      )
    if sub.prompt_template:
      sub.prompt_template = _rewrite_template_field(
          sub.prompt_template,
          ctx,
          context_label=f"{ctx_base}.subagent_action.prompt_template",
          allow_iter1_prev=body_allow_prev,
      )
    if sub.role_template:
      sub.role_template = _rewrite_template_field(
          sub.role_template,
          ctx,
          context_label=f"{ctx_base}.subagent_action.role_template",
          allow_iter1_prev=body_allow_prev,
      )
    if sub.model and "${" in sub.model:
      if "\n" in sub.model or "\r" in sub.model:
        raise cel_lite.EngineError(
            f"repeat_until '{ctx.loop_name}'"
            f" ({ctx_base}.subagent_action.model): model template must be a"
            " single-line string (no literal newlines)."
        )
      rewritten_model = _rewrite_static_value(
          sub.model.strip(),
          ctx,
          context_label=f"{ctx_base}.subagent_action.model",
          field_kind="subagent_action.model",
      )
      if (
          not isinstance(rewritten_model, str)
          or not rewritten_model.strip()
          or "\n" in rewritten_model
          or "\r" in rewritten_model
      ):
        raise cel_lite.EngineError(
            f"repeat_until '{ctx.loop_name}'"
            f" ({ctx_base}.subagent_action.model): expanded model must be a"
            f" non-empty single-line string, got {rewritten_model!r}."
        )
      if "${" in rewritten_model:
        raise cel_lite.EngineError(
            f"repeat_until '{ctx.loop_name}'"
            f" ({ctx_base}.subagent_action.model): expanded model contains"
            f" unresolved '${{...}}' template syntax ({rewritten_model!r})."
        )
      sub.model = rewritten_model.strip()
    if sub.context_files:
      rewritten_files = [
          _rewrite_cel_expr(
              cf,
              ctx,
              context_label=f"{ctx_base}.subagent_action.context_files[{idx}]",
              allow_iter1_prev=body_allow_prev,
          )
          for idx, cf in enumerate(sub.context_files)
      ]
      del sub.context_files[:]
      sub.context_files.extend(rewritten_files)

  if cloned.HasField("polling_policy") and cloned.polling_policy:
    poll = cloned.polling_policy
    if poll.condition:
      poll.condition = _rewrite_cel_expr(
          poll.condition,
          ctx,
          context_label=f"{ctx_base}.polling_policy.condition",
          allow_iter1_prev=body_allow_prev,
      )
    if poll.waiting_instructions:
      poll.waiting_instructions = _rewrite_cel_expr(
          poll.waiting_instructions,
          ctx,
          context_label=f"{ctx_base}.polling_policy.waiting_instructions",
          allow_iter1_prev=body_allow_prev,
      )
    if poll.waiting_instructions_template:
      poll.waiting_instructions_template = _rewrite_template_field(
          poll.waiting_instructions_template,
          ctx,
          context_label=(
              f"{ctx_base}.polling_policy.waiting_instructions_template"
          ),
          allow_iter1_prev=body_allow_prev,
      )
    if poll.HasField("poll_tick_action") and poll.poll_tick_action:
      _rewrite_python_action_structs(
          poll.poll_tick_action,
          ctx,
          context_prefix=f"{ctx_base}.polling_policy.poll_tick_action",
      )

  return cloned


def _compute_inner_ancestors(
    body_stage_names: tuple[str, ...],
    direct_inner_deps: Mapping[str, tuple[str, ...]],
) -> dict[str, tuple[str, ...]]:
  """Computes transitive intra-loop ancestors in manifest order."""
  inner_ancestors: dict[str, tuple[str, ...]] = {}
  for name in body_stage_names:
    anc_set: set[str] = set()
    stack = list(direct_inner_deps[name])
    while stack:
      dep_name = stack.pop()
      if dep_name not in anc_set:
        anc_set.add(dep_name)
        stack.extend(direct_inner_deps[dep_name])
    inner_ancestors[name] = tuple(
        cand for cand in body_stage_names if cand in anc_set
    )
  return inner_ancestors


def _wire_expanded_inner_stage(
    expanded_inner: schema.Stage,
    inner: schema.Stage,
    outer_stage: schema.Stage,
    *,
    loop_name: str,
    iteration: int,
    is_entry: bool,
    outer_run_after: tuple[str, ...],
    outer_run_if: str,
    outer_full_guard: str,
    prev_barriers: Sequence[str],
    cont_guard: str,
    inner_ancestors: Mapping[str, tuple[str, ...]],
    until_guard_stages: dict[str, tuple[str, int]],
    guard_inner_run_if: dict[str, tuple[bool, str]],
    iter1_compact_run_if: dict[str, str],
) -> None:
  """Wires `run_after`, `trigger_rule`, and `run_if` guards onto one expanded stage."""
  is_non_all_success = (
      expanded_inner.trigger_rule != schema.TriggerRule.ALL_SUCCESS
  )
  del expanded_inner.run_after[:]
  if iteration == 1:
    if is_entry:
      expanded_inner.run_after.extend(outer_run_after)
      expanded_inner.trigger_rule = outer_stage.trigger_rule
      if outer_run_if:
        expanded_inner.run_if = _and_expr(outer_run_if, expanded_inner.run_if)
      return
    expanded_inner.run_after.extend(
        expanded_loop_stage_name(loop_name, 1, dep) for dep in inner.run_after
    )
    if is_non_all_success and outer_full_guard:
      anc_names = [
          expanded_loop_stage_name(loop_name, 1, a)
          for a in inner_ancestors[inner.name]
      ]
      anc_ok = " || ".join(f"succeeded({a!r})" for a in anc_names)
      iter1_guard = (
          f"({anc_ok}) || ({outer_full_guard})" if anc_ok else outer_full_guard
      )
      raw_inner_rif = expanded_inner.run_if.strip()
      pre_guard_rif = "" if raw_inner_rif == "true" else raw_inner_rif
      expanded_inner.run_if = _and_expr(iter1_guard, expanded_inner.run_if)
      if expanded_inner.run_if != "false":
        iter1_compact_run_if[expanded_inner.name] = _and_expr(
            outer_run_if, pre_guard_rif
        )
    return

  if is_entry:
    expanded_inner.run_after.extend(prev_barriers)
    expanded_inner.trigger_rule = schema.TriggerRule.NONE_FAILED
    raw_inner_rif = expanded_inner.run_if.strip()
    pre_guard_rif = "" if raw_inner_rif == "true" else raw_inner_rif
    expanded_inner.run_if = _and_expr(cont_guard, expanded_inner.run_if)
    if expanded_inner.run_if != "false":
      until_guard_stages[expanded_inner.name] = (loop_name, iteration - 1)
      guard_inner_run_if[expanded_inner.name] = (True, pre_guard_rif)
    return

  expanded_inner.run_after.extend(
      expanded_loop_stage_name(loop_name, iteration, dep)
      for dep in inner.run_after
  )
  if is_non_all_success:
    anc_names = [
        expanded_loop_stage_name(loop_name, iteration, a)
        for a in inner_ancestors[inner.name]
    ]
    anc_ok = " || ".join(f"succeeded({a!r})" for a in anc_names)
    iter_n_guard = f"({anc_ok}) || ({cont_guard})" if anc_ok else cont_guard
    raw_inner_rif = expanded_inner.run_if.strip()
    pre_guard_rif = "" if raw_inner_rif == "true" else raw_inner_rif
    expanded_inner.run_if = _and_expr(iter_n_guard, expanded_inner.run_if)
    if expanded_inner.run_if != "false":
      until_guard_stages[expanded_inner.name] = (loop_name, iteration - 1)
      guard_inner_run_if[expanded_inner.name] = (False, pre_guard_rif)


def _build_loop_collector_stage(
    stage: schema.Stage,
    *,
    loop_name: str,
    max_iterations: int,
    body_stage_names: tuple[str, ...],
    barrier_names: tuple[str, ...],
    outer_full_guard: str,
) -> schema.Stage:
  """Constructs the synthetic convergence collector stage `{loop_name}`."""
  collector = schema.Stage(
      name=loop_name,
      description=(
          stage.description
          or f"Converge repeat_until '{loop_name}' (max {max_iterations})"
      ),
      trigger_rule=schema.TriggerRule.NONE_FAILED,
      post_condition=stage.post_condition,
  )
  collector.run_after.extend(
      expanded_loop_stage_name(loop_name, max_iterations, b)
      for b in barrier_names
  )
  if outer_full_guard:
    iter1_all = [
        expanded_loop_stage_name(loop_name, 1, s) for s in body_stage_names
    ]
    iter1_any_ok = " || ".join(f"succeeded({s!r})" for s in iter1_all)
    collector.run_if = f"({iter1_any_ok}) || ({outer_full_guard})"
  for meta_k, meta_v in stage.metadata.items():
    collector.metadata[meta_k] = meta_v
  return collector


def _expand_single_loop_stage(
    stage: schema.Stage,
    validated: _ValidatedLoopBlock,
    expanded: schema.Lightflow,
    *,
    stage_to_loop: dict[str, tuple[str, int, str]],
    until_guard_stages: dict[str, tuple[str, int]],
    guard_inner_run_if: dict[str, tuple[bool, str]],
    iter1_compact_run_if: dict[str, str],
) -> LoopCollectorSpec:
  """Expands one validated `repeat_until` stage into `expanded`."""
  loop_name = stage.name
  max_iterations = validated.max_iterations
  inner_stages = validated.inner_stages
  body_stage_names = tuple(st.name for st in inner_stages)
  inner_name_set = frozenset(body_stage_names)
  entry_name_set = frozenset(validated.entry_names)
  outer_run_after = tuple(stage.run_after)
  outer_run_if = stage.run_if.strip()
  outer_guard = _outer_trigger_guard(outer_run_after, stage.trigger_rule)
  outer_full_guard = _and_expr(outer_guard, outer_run_if)

  direct_inner_deps = {st.name: tuple(st.run_after) for st in inner_stages}
  inner_ancestors = _compute_inner_ancestors(
      body_stage_names, direct_inner_deps
  )
  until_by_iter_list: list[tuple[int, str]] = []
  iter_stage_names_list: list[tuple[int, tuple[str, ...]]] = []
  topo_inner = list(
      graphlib.TopologicalSorter(direct_inner_deps).static_order()
  )
  inner_by_name = {st.name: st for st in inner_stages}
  reachable_counts: dict[str, int] = {name: 0 for name in body_stage_names}
  loop_statically_dead = False

  for iteration in range(1, max_iterations + 1):
    iter_ctx = _LoopIterCtx(
        loop_name=loop_name,
        iteration=iteration,
        max_iterations=max_iterations,
        inner_stage_names=inner_name_set,
        iter_vars_for_iter={
            k: v[iteration - 1] for k, v in validated.iter_vars.items()
        },
    )
    rewritten_until = _rewrite_cel_expr(
        validated.raw_until, iter_ctx, context_label=f"until[iter={iteration}]"
    )
    until_by_iter_list.append((iteration, rewritten_until))

    prev_barriers: list[str] = []
    cont_guard = ""
    if iteration > 1:
      prev_it = iteration - 1
      prev_barriers = [
          expanded_loop_stage_name(loop_name, prev_it, b)
          for b in validated.barrier_names
      ]
      cont_guard = build_loop_continuation_guard(
          loop_name,
          prev_it,
          validated.barrier_names,
          body_stage_names,
          until_by_iter_list[prev_it - 1][1],
      )

    dead_this_iter: set[str] = set()
    expanded_by_inner: dict[str, schema.Stage] = {}
    for inner_name in topo_inner:
      inner = inner_by_name[inner_name]
      upstream_dead = (
          inner.trigger_rule == schema.TriggerRule.ALL_SUCCESS
          and any(dep in dead_this_iter for dep in inner.run_after)
      )
      expanded_inner = _rewrite_expanded_inner_stage(
          inner,
          iter_ctx,
          upstream_unreachable_iter1=(iteration == 1 and upstream_dead),
      )
      _wire_expanded_inner_stage(
          expanded_inner,
          inner,
          stage,
          loop_name=loop_name,
          iteration=iteration,
          is_entry=inner_name in entry_name_set,
          outer_run_after=outer_run_after,
          outer_run_if=outer_run_if,
          outer_full_guard=outer_full_guard,
          prev_barriers=prev_barriers,
          cont_guard=cont_guard,
          inner_ancestors=inner_ancestors,
          until_guard_stages=until_guard_stages,
          guard_inner_run_if=guard_inner_run_if,
          iter1_compact_run_if=iter1_compact_run_if,
      )
      if upstream_dead or expanded_inner.run_if.strip() == "false":
        dead_this_iter.add(inner_name)
      expanded_by_inner[inner_name] = expanded_inner

    if len(dead_this_iter) == len(body_stage_names):
      loop_statically_dead = True
    if not loop_statically_dead:
      for name in body_stage_names:
        if name not in dead_this_iter:
          reachable_counts[name] += 1

    expanded_this_iter: list[str] = []
    for inner in inner_stages:
      exp_st = expanded_by_inner[inner.name]
      payload_lib.append_stage(expanded, exp_st)
      expanded_this_iter.append(exp_st.name)
      stage_to_loop[exp_st.name] = (loop_name, iteration, inner.name)

    iter_stage_names_list.append((iteration, tuple(expanded_this_iter)))

  collector = _build_loop_collector_stage(
      stage,
      loop_name=loop_name,
      max_iterations=max_iterations,
      body_stage_names=body_stage_names,
      barrier_names=validated.barrier_names,
      outer_full_guard=outer_full_guard,
  )
  payload_lib.append_stage(expanded, collector)
  return LoopCollectorSpec(
      loop_name=loop_name,
      max_iterations=max_iterations,
      body_stage_names=body_stage_names,
      entry_stage_names=validated.entry_names,
      barrier_stage_names=validated.barrier_names,
      until_by_iter=tuple(until_by_iter_list),
      on_max_iterations=validated.on_max_policy,
      include_history=validated.include_history,
      iteration_stage_names=tuple(iter_stage_names_list),
      outer_run_after=outer_run_after,
      outer_run_if=outer_run_if,
      raw_until=validated.raw_until,
      body_run_after=tuple(
          (st.name, direct_inner_deps[st.name]) for st in inner_stages
      ),
      iteration_vars=tuple(
          (key, tuple(copy.deepcopy(vals)))
          for key, vals in validated.iter_vars.items()
      ),
      reachable_iterations_by_stage=tuple(
          (name, reachable_counts[name]) for name in body_stage_names
      ),
  )


def expand_loops(
    lightflow: schema.Lightflow,
) -> tuple[schema.Lightflow, LoopMetadata]:
  """Expands all `repeat_until` stages in `lightflow` into an acyclic DAG.

  Pure and non-mutating: returns `(lightflow, LoopMetadata())` directly when no
  stage defines `repeat_until`, or `(expanded_lightflow, loop_metadata)` where
  each `repeat_until` stage `L` becomes `{L}__{i}__{s}` for `i` in `1..N` plus
  a synthetic convergence stage `{L}`.

  Args:
    lightflow: Raw workflow definition (proto or OSS schema).

  Returns:
    Tuple `(expanded_lightflow, loop_metadata)`.

  Raises:
    EngineError: On invalid `repeat_until` configuration, naming collisions,
      nested loops, unguarded iteration-1 `loop.prev`, secret keys in
      `iteration_vars`, or exceeding `MAX_EXPANDED_STAGES`.
  """
  if not any(st.HasField("repeat_until") for st in lightflow.stages):
    return lightflow, LoopMetadata()

  outer_names_seen: set[str] = set()
  for st in lightflow.stages:
    if st.name in outer_names_seen:
      raise cel_lite.EngineError(
          f"Stage name '{st.name}' is used by more than one stage. Stage names"
          " must be unique."
      )
    outer_names_seen.add(st.name)
  all_outer_names = frozenset(outer_names_seen)
  secret_keys = frozenset(lightflow.secret_keys)

  expanded = payload_lib.clone_lightflow_shell(lightflow)
  collectors: dict[str, LoopCollectorSpec] = {}
  stage_to_loop: dict[str, tuple[str, int, str]] = {}
  until_guard_stages: dict[str, tuple[str, int]] = {}
  guard_inner_run_if: dict[str, tuple[bool, str]] = {}
  iter1_compact_run_if: dict[str, str] = {}
  total_stage_count = 0

  for stage in lightflow.stages:
    if not stage.HasField("repeat_until"):
      total_stage_count += 1
      if total_stage_count > MAX_EXPANDED_STAGES:
        raise cel_lite.EngineError(
            f"Expanded workflow '{lightflow.name}' exceeds the maximum of"
            f" {MAX_EXPANDED_STAGES} stages. Reduce max_iterations or loop"
            " body size."
        )
      payload_lib.append_stage(expanded, stage)
      continue

    validated = _validate_container_stage(
        stage,
        all_outer_names=all_outer_names,
        secret_keys=secret_keys,
    )
    total_stage_count += (
        len(validated.inner_stages) * validated.max_iterations + 1
    )
    if total_stage_count > MAX_EXPANDED_STAGES:
      raise cel_lite.EngineError(
          f"Expanded workflow '{lightflow.name}' exceeds the maximum of"
          f" {MAX_EXPANDED_STAGES} stages (triggered by repeat_until"
          f" '{stage.name}' with {validated.max_iterations} iterations x"
          f" {len(validated.inner_stages)} body stages). Reduce max_iterations"
          " or loop body size."
      )
    collectors[stage.name] = _expand_single_loop_stage(
        stage,
        validated,
        expanded,
        stage_to_loop=stage_to_loop,
        until_guard_stages=until_guard_stages,
        guard_inner_run_if=guard_inner_run_if,
        iter1_compact_run_if=iter1_compact_run_if,
    )

  for orig_stage in lightflow.stages:
    for dep in orig_stage.run_after:
      if dep in stage_to_loop:
        target_loop = stage_to_loop[dep][0]
        raise cel_lite.EngineError(
            f"Stage '{orig_stage.name}' cannot declare run_after on internal"
            f" expanded loop stage '{dep}'; depend on loop stage"
            f" '{target_loop}' instead."
        )

  return (
      expanded,
      LoopMetadata(
          collectors=collectors,
          stage_to_loop=stage_to_loop,
          until_guard_stages=until_guard_stages,
          guard_inner_run_if=guard_inner_run_if,
          iter1_compact_run_if=iter1_compact_run_if,
      ),
  )


def check_shrunk_loop_orphans(
    loop_metadata: LoopMetadata,
    passport: Optional[schema.Passport],
    *,
    loop_name: Optional[str] = None,
    disallowed_completed_loops: Collection[str] = (),
) -> None:
  """Raises `EngineError` if `passport` has stamps beyond `max_iterations`."""
  if (
      passport is None
      or not isinstance(loop_metadata, LoopMetadata)
      or not loop_metadata.has_loops
  ):
    return
  sep = _LOOP_STAGE_SEPARATOR
  latest_by_stage = payload_lib.latest_stamps_by_stage(passport.stamps)
  completed = schema.StampStatus.COMPLETED
  skipped = schema.StampStatus.SKIPPED
  if loop_name is not None:
    spec_only = loop_metadata.get_collector(loop_name)
    targets = [(loop_name, spec_only)] if spec_only is not None else []
  else:
    targets = list(loop_metadata.collectors.items())
  for cur_loop_name, spec in targets:
    col_st = latest_by_stage.get(cur_loop_name)
    col_done = (
        cur_loop_name not in disallowed_completed_loops
        and col_st is not None
        and col_st.status in (completed, skipped)
    )
    prefix = f"{cur_loop_name}{sep}"
    body_set = frozenset(spec.body_stage_names)
    orphan_iters: set[int] = set()
    orphan_stages: set[str] = set()
    removed_inner_stages: set[str] = set()
    for stamp in passport.stamps:
      if payload_lib.is_program_changed_stamp(stamp):
        continue
      s_name = stamp.stage_name
      if not s_name.startswith(prefix):
        continue
      rest = s_name[len(prefix) :]
      parts = rest.split(sep, 1)
      if (
          len(parts) == 2
          and parts[0].isascii()
          and parts[0].isdigit()
          and not (len(parts[0]) > 1 and parts[0].startswith("0"))
          and bool(parts[1])
      ):
        iter_num = int(parts[0])
        if iter_num > spec.max_iterations:
          if col_done and stamp.status == skipped:
            continue
          orphan_iters.add(iter_num)
          orphan_stages.add(s_name)
        elif parts[1] not in body_set:
          removed_inner_stages.add(s_name)
    if orphan_iters:
      min_needed = max(orphan_iters)
      raise cel_lite.EngineError(
          f"Loop '{cur_loop_name}' has recorded passport stamp(s) for"
          f" iteration(s) {sorted(orphan_iters)} beyond current"
          f" max_iterations={spec.max_iterations}"
          f" ({', '.join(sorted(orphan_stages))}). Restore max_iterations >="
          f" {min_needed} in the manifest to continue, or run 'start --force'"
          " to restart."
      )
    if removed_inner_stages:
      raise cel_lite.EngineError(
          f"Loop '{cur_loop_name}' has recorded passport stamp(s) for"
          " removed/renamed inner stage(s)"
          f" ({', '.join(sorted(removed_inner_stages))}) no longer present in"
          " the manifest. Restore the previous loop body in the manifest to"
          " continue, or run 'start --force' to restart."
      )


def check_loop_manifest_compatibility(
    loop_metadata: LoopMetadata,
    passport: Optional[schema.Passport],
    *,
    loop_name: Optional[str] = None,
) -> None:
  """Rejects shrunk, orphaned, retroactive, or post-terminal loop edits."""
  if (
      passport is None
      or not isinstance(loop_metadata, LoopMetadata)
      or not loop_metadata.has_loops
  ):
    return
  check_shrunk_loop_orphans(loop_metadata, passport, loop_name=loop_name)
  latest_stamp = payload_lib.latest_stamps_by_stage(passport.stamps)
  latest_status: dict[str, int] = {
      name: st.status for name, st in latest_stamp.items()
  }
  completed = schema.StampStatus.COMPLETED
  skipped = schema.StampStatus.SKIPPED
  failed = schema.StampStatus.FAILED
  if loop_name is not None:
    spec_only = loop_metadata.get_collector(loop_name)
    targets = [(loop_name, spec_only)] if spec_only is not None else []
  else:
    targets = list(loop_metadata.collectors.items())
  for cur_loop_name, spec in targets:
    col_status = latest_status.get(cur_loop_name)
    if col_status in (completed, skipped):
      missing_stages: list[str] = []
      for k in range(1, spec.max_iterations + 1):
        for inner_name in spec.body_stage_names:
          exp_name = spec.expanded_stage_name(k, inner_name)
          if exp_name not in latest_status:
            missing_stages.append(exp_name)
      if missing_stages:
        preview = ", ".join(missing_stages[:6])
        if len(missing_stages) > 6:
          preview += f", ... (+{len(missing_stages) - 6} more)"
        state_verb = "completed" if col_status == completed else "skipped"
        raise cel_lite.EngineError(
            f"Loop '{cur_loop_name}' already {state_verb}, but the current"
            f" manifest introduces unstarted loop stage(s) ({preview};"
            f" max_iterations={spec.max_iterations}). Restore the previous loop"
            " definition in the manifest to continue, or run 'start --force' to"
            " restart."
        )
      continue

    started_iters = [
        k
        for k in range(1, spec.max_iterations + 1)
        if any(
            spec.expanded_stage_name(k, inner_name) in latest_status
            for inner_name in spec.body_stage_names
        )
    ]
    if not started_iters:
      continue
    max_started_iter = max(started_iters)
    col_stamp = latest_stamp.get(cur_loop_name)
    collector_ran = (
        col_stamp is not None
        and col_stamp.status == failed
        and not payload_lib.is_upstream_failed_stamp(col_stamp)
    )
    retroactive_stages: list[str] = []
    for k in started_iters:
      iter_has_non_terminal = any(
          latest_status[exp_name] not in (completed, skipped)
          for inner_name in spec.body_stage_names
          if (exp_name := spec.expanded_stage_name(k, inner_name))
          in latest_status
      )
      is_closed = (k < max_started_iter) or (
          collector_ran and not iter_has_non_terminal
      )
      if is_closed:
        for inner_name in spec.body_stage_names:
          exp_name = spec.expanded_stage_name(k, inner_name)
          if exp_name not in latest_status:
            retroactive_stages.append(exp_name)
        continue
      for inner_name, deps in spec.body_run_after:
        exp_child = spec.expanded_stage_name(k, inner_name)
        if exp_child not in latest_status:
          continue
        for dep in deps:
          exp_dep = spec.expanded_stage_name(k, dep)
          if exp_dep not in latest_status and exp_dep not in retroactive_stages:
            retroactive_stages.append(exp_dep)
    if retroactive_stages:
      preview = ", ".join(retroactive_stages[:6])
      if len(retroactive_stages) > 6:
        preview += f", ... (+{len(retroactive_stages) - 6} more)"
      raise cel_lite.EngineError(
          f"Loop '{cur_loop_name}' cannot add new inner stage(s) ({preview})"
          " to already-started or finished iteration(s). Restore the previous"
          " loop body in the manifest to continue, or run 'start --force' to"
          " restart."
      )
