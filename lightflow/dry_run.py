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

"""Dry-run DAG simulation and Mermaid status diagram generation."""

from __future__ import annotations

import ast
from collections.abc import Callable
import contextlib
import copy
import dataclasses
import html
import io
import json
import os
import re
from typing import Any, Literal, Mapping, Optional

# pylint: disable=g-import-not-at-top,g-bad-import-order
try:
  from . import engine
  from . import schema
  from . import state
  from . import subagent_dispatch
except ImportError:
  from lightflow import engine  # pyrefly: ignore[missing-import]
  from lightflow import schema  # pyrefly: ignore[missing-import]
  from lightflow import state  # pyrefly: ignore[missing-import]
  from lightflow import subagent_dispatch  # pyrefly: ignore[missing-import]
# pylint: enable=g-import-not-at-top,g-bad-import-order
# pylint: disable=protected-access


def generate_status_mermaid(
    workflow: schema.Lightflow,
    passport: Optional[schema.Passport] = None,
    *,
    loop_metadata: Optional[engine.LoopMetadata] = None,
    expand: bool = True,
    redact_fn: Optional[Callable[[str], str]] = None,
) -> str:
  """Generates a color-coded Mermaid diagram representing the workflow DAG."""
  if expand and any(
      st.HasField("repeat_until") and st.repeat_until for st in workflow.stages
  ):
    workflow, loop_metadata = engine.expand_loops(workflow)

  def _redact_m(text: str) -> str:
    return redact_fn(text) if redact_fn is not None else text

  stage_statuses = {}
  stage_messages = {}
  if passport is not None:
    for stamp in passport.stamps:
      if engine.is_program_changed_stamp(stamp):
        continue
      stage_statuses[stamp.stage_name] = state.effective_status_name(stamp)
      stage_messages[stamp.stage_name] = stamp.message

  node_ids: dict[str, str] = {}
  used_ids: set[str] = set()
  for stage in workflow.stages:
    base_id = re.sub(r"[^a-zA-Z0-9_]", "_", stage.name) or "stage"
    candidate = base_id
    suffix_idx = 2
    while candidate in used_ids:
      candidate = f"{base_id}_{suffix_idx}"
      suffix_idx += 1
    used_ids.add(candidate)
    node_ids[stage.name] = candidate

  lines = ["```mermaid", "graph TD"]

  def _render_stage_mermaid(
      stage: schema.Stage, indent: str
  ) -> tuple[str, str]:
    name = stage.name
    node_id = node_ids[name]
    raw_desc = stage.description or name
    if (
        stage.description
        and loop_metadata is not None
        and loop_metadata.is_loop_internal(name)
    ):
      loop_nm, iter_idx, inner_nm = loop_metadata.stage_to_loop[name]
      loop_spec = loop_metadata.get_collector(loop_nm)
      if loop_spec is not None:
        raw_desc = (
            f"[{iter_idx}/{loop_spec.max_iterations}] {inner_nm}: {raw_desc}"
        )
    desc = html.escape(re.sub(r"[\r\n]+", " ", _redact_m(raw_desc))).replace(
        '"', '\\"'
    )
    status = stage_statuses.get(name, "STATUS_UNSPECIFIED")
    msg = stage_messages.get(name, "")
    rollback_suffix = ""
    if passport is not None and status in ("FAILED", "REJECTED"):
      rb_outcome = state.rollback_outcome(msg)
      if rb_outcome == "rolled_back":
        rollback_suffix = " [rolled back]"
      elif rb_outcome == "failed":
        rollback_suffix = " [rollback failed]"
      elif rb_outcome == "skipped":
        rollback_suffix = " [rollback skipped]"

    is_loop_node = (stage.HasField("repeat_until") and stage.repeat_until) or (
        loop_metadata is not None and loop_metadata.is_collector(name)
    )
    if stage.HasField("python_action") and stage.python_action:
      node_str = (
          f'{indent}{node_id}["{desc} (python_action:'
          f' {stage.python_action.action_id}){rollback_suffix}"]'
      )
    elif stage.HasField("operator_action"):
      node_str = (
          f'{indent}{node_id}{{"{desc} (operator_action){rollback_suffix}"}}'
      )
    elif stage.HasField("subagent_action") and stage.subagent_action:
      toolset = engine.effective_subagent_toolset(stage.subagent_action)
      node_str = (
          f'{indent}{node_id}(["{desc} (subagent_action: {toolset})'
          f'{rollback_suffix}"])'
      )
    elif is_loop_node:
      node_str = (
          f'{indent}{node_id}{{{{"{desc} (repeat_until){rollback_suffix}"}}}}'
      )
    else:
      node_str = f'{indent}{node_id}["{desc}{rollback_suffix}"]'

    if passport is None:
      if stage.HasField("operator_action"):
        style_str = (
            f"  style {node_id} fill:#fff3cd,stroke:#ffc107,stroke-width:2px"
        )
      elif stage.HasField("subagent_action"):
        style_str = (
            f"  style {node_id} fill:#ede9fe,stroke:#6d28d9,stroke-width:2px"
        )
      elif is_loop_node:
        style_str = (
            f"  style {node_id} fill:#e0f2fe,stroke:#0284c7,stroke-width:2px"
        )
      else:
        style_str = (
            f"  style {node_id} fill:#e2f0d9,stroke:#385723,stroke-width:1px"
        )
      return node_str, style_str

    if status == "COMPLETED":
      style_str = (
          f"  style {node_id} fill:#e2f0d9,stroke:#385723,stroke-width:2px"
      )
    elif status in ("SKIPPED", "BLOCKED"):
      style_str = (
          f"  style {node_id}"
          " fill:#f2f2f2,stroke:#7f7f7f,stroke-width:1px,stroke-dasharray: 5 5"
      )
    elif status in ("FAILED", "REJECTED"):
      style_str = (
          f"  style {node_id} fill:#f8cbad,stroke:#c00000,stroke-width:2px"
      )
    elif status == "DISPATCHED":
      style_str = (
          f"  style {node_id} fill:#ede9fe,stroke:#7c3aed,stroke-width:2px"
      )
    elif status in ("PAUSED", "WAITING", "REPAIR"):
      style_str = (
          f"  style {node_id} fill:#fff3cd,stroke:#ffc107,stroke-width:2px"
      )
    else:
      style_str = (
          f"  style {node_id} fill:#ffffff,stroke:#bfbfbf,stroke-width:1px"
      )
    return node_str, style_str

  if loop_metadata is not None and loop_metadata.has_loops:
    stages_by_name = {st.name: st for st in workflow.stages}
    emitted_loops: set[str] = set()
    deferred_styles: list[str] = []
    for stage in workflow.stages:
      loop_info = loop_metadata.stage_to_loop.get(stage.name)
      loop_name = (
          loop_info[0]
          if loop_info is not None
          else (stage.name if loop_metadata.is_collector(stage.name) else None)
      )
      if loop_name is None:
        node_str, style_str = _render_stage_mermaid(stage, "  ")
        lines.append(node_str)
        lines.append(style_str)
        continue
      if loop_name in emitted_loops:
        continue
      spec = loop_metadata.get_collector(loop_name)
      if spec is None:
        node_str, style_str = _render_stage_mermaid(stage, "  ")
        lines.append(node_str)
        lines.append(style_str)
        continue
      emitted_loops.add(loop_name)
      sg_base = f"loop_{re.sub(r'[^a-zA-Z0-9_]', '_', loop_name) or 'block'}"
      sg_id = sg_base
      sg_idx = 2
      while sg_id in used_ids:
        sg_id = f"{sg_base}_{sg_idx}"
        sg_idx += 1
      used_ids.add(sg_id)
      safe_loop_label = html.escape(_redact_m(loop_name)).replace('"', '\\"')
      lines.append(
          f'  subgraph {sg_id} ["repeat_until: {safe_loop_label}'
          f' (max {spec.max_iterations})"]'
      )
      for _, iter_stages in spec.iteration_stage_names:
        for exp_name in iter_stages:
          exp_stage = stages_by_name.get(exp_name)
          if exp_stage is None:
            continue
          node_str, style_str = _render_stage_mermaid(exp_stage, "    ")
          lines.append(node_str)
          deferred_styles.append(style_str)
      collector_stage = stages_by_name.get(loop_name)
      if collector_stage is not None:
        node_str, style_str = _render_stage_mermaid(collector_stage, "    ")
        lines.append(node_str)
        deferred_styles.append(style_str)
      lines.append("  end")
      deferred_styles.append(
          f"  style {sg_id} fill:#f8fafc,stroke:#0284c7,stroke-dasharray: 4 4"
      )
    lines.extend(deferred_styles)
  else:
    for stage in workflow.stages:
      node_str, style_str = _render_stage_mermaid(stage, "  ")
      lines.append(node_str)
      lines.append(style_str)

  for stage in workflow.stages:
    node_id = node_ids[stage.name]
    rule_label = ""
    if stage.trigger_rule == schema.TriggerRule.ALL_DONE:
      rule_label = "ALL_DONE"
    elif stage.trigger_rule == schema.TriggerRule.NONE_FAILED:
      rule_label = "NONE_FAILED"
    display_cond = stage.run_if
    compact_loop_info: Optional[tuple[str, int]] = None
    if stage.run_if and loop_metadata is not None and loop_metadata.has_loops:
      guard_info = loop_metadata.until_guard_for_stage(stage.name)
      if guard_info is not None:
        g_spec = loop_metadata.get_collector(guard_info[0])
        if g_spec is not None:
          cont_guard = _loop_cont_guard_expr(g_spec, guard_info[1])
          inner_cond = _extract_conjoined_inner_run_if(
              stage.run_if, g_spec, guard_info[1]
          )
          if stage.run_if == cont_guard or inner_cond is not None:
            short_until = f"!({g_spec.raw_until})"
            display_cond = (
                f"{short_until} && ({inner_cond})"
                if inner_cond
                else short_until
            )
            cur_info = loop_metadata.stage_to_loop.get(stage.name)
            if cur_info is not None:
              compact_loop_info = (cur_info[0], cur_info[1])
    for parent in stage.run_after:
      parent_id = node_ids.get(parent, re.sub(r"[^a-zA-Z0-9_]", "_", parent))
      edge_rule = rule_label
      if (
          compact_loop_info is not None
          and edge_rule == "NONE_FAILED"
          and loop_metadata is not None
      ):
        parent_info = loop_metadata.stage_to_loop.get(parent)
        if (
            parent_info is not None
            and parent_info[0] == compact_loop_info[0]
            and parent_info[1] < compact_loop_info[1]
        ):
          edge_rule = ""
      if display_cond:
        sanitized_cond = html.escape(
            re.sub(r"[\r\n]+", " ", _redact_m(display_cond)), quote=False
        ).replace('"', "'")
        label = (
            f"{edge_rule} | if: {sanitized_cond}"
            if edge_rule
            else f"if: {sanitized_cond}"
        )
        lines.append(f'  {parent_id} -. "{label}" .-> {node_id}')
      elif edge_rule:
        lines.append(f'  {parent_id} -. "{edge_rule}" .-> {node_id}')
      else:
        lines.append(f"  {parent_id} --> {node_id}")

  lines.append("```")
  return "\n".join(lines)


_generate_status_mermaid = generate_status_mermaid


def _synthesize_mock_schema_payload(json_schema: str) -> dict[str, Any]:
  """Synthesizes a representative dict from an object JSON schema for dry_run."""
  mock_data: dict[str, Any] = {}
  if not json_schema:
    return mock_data
  try:
    schema_dict = json.loads(json_schema)
  except Exception:  # pylint: disable=broad-exception-caught
    return mock_data
  if not isinstance(schema_dict, dict):
    return mock_data
  props = schema_dict.get("properties")
  if not isinstance(props, dict):
    return mock_data

  required_raw = schema_dict.get("required")
  required_fields = (
      set(required_raw) if isinstance(required_raw, list) else None
  )

  for prop_name, prop_schema in props.items():
    if not isinstance(prop_schema, dict):
      continue
    if "default" in prop_schema:
      mock_data[prop_name] = prop_schema["default"]
    elif required_fields and prop_name not in required_fields:
      continue
    elif "enum" in prop_schema and prop_schema["enum"]:
      mock_data[prop_name] = prop_schema["enum"][0]
    else:
      prop_type = prop_schema.get("type")
      if isinstance(prop_type, list) and prop_type:
        prop_type = next((t for t in prop_type if t != "null"), None)
      if prop_type == "boolean":
        mock_data[prop_name] = True
      elif prop_type == "integer":
        mock_data[prop_name] = 1
      elif prop_type == "number":
        mock_data[prop_name] = 1.0
      elif prop_type == "string":
        mock_data[prop_name] = f"<mock_{prop_name}>"
      elif prop_type == "array":
        items = prop_schema.get("items") or {}
        item_type = items.get("type") if isinstance(items, dict) else None
        if item_type == "integer":
          mock_data[prop_name] = [1]
        elif item_type == "string":
          mock_data[prop_name] = [f"<mock_{prop_name}>"]
        else:
          mock_data[prop_name] = []
      elif prop_type == "object":
        mock_data[prop_name] = {}
  return mock_data


def _synthesize_mock_gate_payload(
    operator_action: schema.OperatorAction,
) -> dict[str, Any]:
  """Synthesizes a mock approval dictionary from an operator_action schema for dry_run."""
  mock_data = _synthesize_mock_schema_payload(operator_action.json_schema)
  mock_data["approved"] = True
  mock_data["resolution"] = "APPROVE"
  return mock_data


def _format_declared_effects_lines(
    runner: engine.LightflowEngine,
    ordered_stages: list[str],
    *,
    include_kind: bool = True,
) -> list[str]:
  """Builds compact summary lines for stages declaring `effects`."""
  lines: list[str] = []
  raw_loop_meta = getattr(runner, "loop_metadata", None)
  if isinstance(raw_loop_meta, engine.LoopMetadata) and raw_loop_meta.has_loops:
    loop_meta = raw_loop_meta
  else:
    loop_meta = None
  seen_loop_inner: set[tuple[str, str]] = set()
  for stage_name in ordered_stages:
    st = runner.get_stage(stage_name)
    if not st or not st.effects:
      continue
    if include_kind:
      if st.HasField("subagent_action") and st.subagent_action:
        kind = " (subagent_action)"
      elif st.HasField("operator_action") and st.operator_action:
        kind = " (operator_action)"
      elif st.HasField("polling_policy") and st.polling_policy:
        kind = " (polling_policy)"
      else:
        kind = " (python_action)"
    else:
      kind = ""
    if loop_meta is not None and stage_name in loop_meta.stage_to_loop:
      loop_name, _, inner_name = loop_meta.stage_to_loop[stage_name]
      if (loop_name, inner_name) in seen_loop_inner:
        continue
      seen_loop_inner.add((loop_name, inner_name))
      spec = loop_meta.get_collector(loop_name)
      max_iters = spec.max_iterations if spec is not None else 1
      lines.append(
          f"  - {loop_name} → {inner_name}{kind} (×{max_iters} max):"
          f" {', '.join(st.effects)}"
      )
      continue
    lines.append(f"  - {stage_name}{kind}: {', '.join(st.effects)}")
  return lines


def _extract_root_output_stage(
    node: ast.AST,
) -> Optional[tuple[str, Optional[str]]]:
  """Returns `(stage_name, first_key)` for `payload.outputs.<stage>.<...>`."""
  cur = node
  prev_key: Optional[str] = None
  depth = 0
  while True:
    if isinstance(cur, ast.Attribute):
      key: Optional[str] = cur.attr
      parent = cur.value
    elif isinstance(cur, ast.Subscript):
      if isinstance(cur.slice, ast.Constant) and isinstance(
          cur.slice.value, str
      ):
        key = cur.slice.value
      else:
        key = None
      parent = cur.value
    else:
      return None
    if key is not None and engine.cel_lite._is_payload_outputs_node(parent):
      return (key, prev_key) if depth >= 1 else None
    prev_key = key
    cur = parent
    depth += 1


def _extract_top_level_payload_key(node: ast.AST) -> Optional[str]:
  """Returns `<key>` for `payload.<key>...` (excluding `payload.outputs`)."""
  cur = node
  while True:
    if isinstance(cur, ast.Attribute):
      key: Optional[str] = cur.attr
      parent = cur.value
    elif isinstance(cur, ast.Subscript):
      if isinstance(cur.slice, ast.Constant) and isinstance(
          cur.slice.value, str
      ):
        key = cur.slice.value
      else:
        key = None
      parent = cur.value
    else:
      return None
    if isinstance(parent, ast.Name) and parent.id == "payload":
      if key is not None and key != engine.STAGE_OUTPUTS_KEY:
        return key
      return None
    cur = parent


_DYNAMIC_SCHEMA_KEYWORDS = frozenset({
    "patternProperties",
    "allOf",
    "anyOf",
    "oneOf",
    "if",
    "$ref",
})


def _closed_schema_self_keys(stage_proto: Any) -> Optional[frozenset[str]]:
  """Returns allowed top-level keys when a stage declares a closed schema."""
  raw_schema = ""
  is_gate = False
  if stage_proto.HasField("subagent_action") and stage_proto.subagent_action:
    raw_schema = stage_proto.subagent_action.json_schema or ""
  elif stage_proto.HasField("operator_action") and stage_proto.operator_action:
    raw_schema = stage_proto.operator_action.json_schema or ""
    is_gate = True
  if not raw_schema.strip():
    return None
  try:
    schema_dict = json.loads(raw_schema)
  except (ValueError, TypeError):
    return None
  if not isinstance(schema_dict, dict):
    return None
  if any(k in schema_dict for k in _DYNAMIC_SCHEMA_KEYWORDS):
    return None
  additional_props = schema_dict.get("additionalProperties")
  if (
      isinstance(additional_props, bool)
      and not additional_props
      and isinstance(schema_dict.get("properties"), dict)
  ):
    keys = set(schema_dict["properties"].keys())
    if is_gate:
      keys.update({"approved", "resolution", "operator", "comment"})
    return frozenset(keys)
  return None


def _try_eval_guard(
    node: ast.expr,
    evaluator: engine.SafeCelEvaluator,
    skip_stages: frozenset[str],
    post_view: dict[str, Any],
    *,
    check_all_top_level: bool,
    mock_top_level_keys: frozenset[str] = frozenset(),
    deferred_status_stages: frozenset[str] = frozenset(),
) -> Optional[bool]:
  """Evaluates a boolean guard when independent of mocked/unsimulated stages."""
  expr_ast = ast.Expression(body=node)
  refs = engine.extract_payload_output_stage_refs(expr_ast)
  status_refs = engine.extract_stage_status_refs(expr_ast)
  top_refs = engine.extract_top_level_payload_refs(
      expr_ast, include_optional=True
  )
  has_unbounded_top = any(
      k in mock_top_level_keys
      or (not check_all_top_level and k not in post_view)
      for k in top_refs
  )
  if (
      not any(r in skip_stages for r in refs)
      and not any(r in deferred_status_stages for r in status_refs)
      and not has_unbounded_top
  ):
    try:
      return bool(evaluator._eval(node))
    except Exception:  # pylint: disable=broad-exception-caught
      return None
  if isinstance(node, ast.UnaryOp) and isinstance(
      node.op, (ast.Not, ast.Invert)
  ):
    inner = _try_eval_guard(
        node.operand,
        evaluator,
        skip_stages,
        post_view,
        check_all_top_level=check_all_top_level,
        mock_top_level_keys=mock_top_level_keys,
        deferred_status_stages=deferred_status_stages,
    )
    return (not inner) if inner is not None else None
  if isinstance(node, ast.BoolOp) and isinstance(node.op, ast.And):
    all_true = True
    for val in node.values:
      res = _try_eval_guard(
          val,
          evaluator,
          skip_stages,
          post_view,
          check_all_top_level=check_all_top_level,
          mock_top_level_keys=mock_top_level_keys,
          deferred_status_stages=deferred_status_stages,
      )
      if res is not None and not res:
        return False
      if res is None:
        all_true = False
    return True if all_true else None
  if isinstance(node, ast.BoolOp) and isinstance(node.op, ast.Or):
    all_false = True
    for val in node.values:
      res = _try_eval_guard(
          val,
          evaluator,
          skip_stages,
          post_view,
          check_all_top_level=check_all_top_level,
          mock_top_level_keys=mock_top_level_keys,
          deferred_status_stages=deferred_status_stages,
      )
      if res:
        return True
      if res is None:
        all_false = False
    return False if all_false else None
  return None


def _has_missing_upstream_output_attr(
    expr_str: str,
    post_view: dict[str, Any],
    *,
    skip_stages: frozenset[str] = frozenset(),
    closed_schema_keys_by_stage: Optional[dict[str, frozenset[str]]] = None,
    check_all_top_level: bool = False,
    subagent_stages: frozenset[str] = frozenset(),
    mock_top_level_keys: frozenset[str] = frozenset(),
    stage_statuses: Optional[Mapping[str, str]] = None,
    deferred_status_stages: frozenset[str] = frozenset(),
) -> bool:
  """Returns True if a live branch fails on a concrete or closed-schema key."""
  try:
    tree = engine.parse_expression(expr_str)
  except Exception:  # pylint: disable=broad-exception-caught
    return False
  if tree is None:
    return False
  strict_eval = engine.SafeCelEvaluator(
      {"payload": post_view, "true": True, "false": False, "null": None},
      strict=True,
      stage_statuses=stage_statuses,
  )
  closed_map = closed_schema_keys_by_stage or {}

  def _walk_chain_slices(chain_node: ast.AST) -> bool:
    cur: ast.AST = chain_node
    while isinstance(cur, (ast.Attribute, ast.Subscript)):
      if isinstance(cur, ast.Subscript) and _walk(cur.slice):
        return True
      cur = cur.value
    return False

  def _eval_or_recurse(node: ast.AST) -> bool:
    node_refs = (
        engine.extract_payload_output_stage_refs(ast.Expression(body=node))
        if isinstance(node, ast.expr)
        else []
    )
    if any(r in skip_stages for r in node_refs):
      if isinstance(node, ast.Subscript):
        return _walk(node.value) or _walk(node.slice)
      if isinstance(node, ast.Attribute):
        return _walk(node.value)
      return False
    try:
      strict_eval._eval(node)
    except engine.MissingFieldError:
      return True
    except Exception:  # pylint: disable=broad-exception-caught
      return False
    return False

  def _walk(node: ast.AST) -> bool:
    if isinstance(node, ast.Call):
      if isinstance(node.func, ast.Name) and node.func.id == "has":
        return False
      # For method calls like `payload.outputs.prep.text.strip()`, inspect
      # the receiver (`node.func.value`) and arguments without mistaking the
      # method name itself for a dict key.
      if isinstance(node.func, ast.Attribute):
        return (
            _walk(node.func.value)
            or any(_walk(a) for a in node.args)
            or any(_walk(kw.value) for kw in node.keywords)
        )
    if isinstance(node, ast.IfExp):
      if _walk(node.test):
        return True
      guard = _try_eval_guard(
          node.test,
          strict_eval,
          skip_stages,
          post_view,
          check_all_top_level=check_all_top_level,
          mock_top_level_keys=mock_top_level_keys,
          deferred_status_stages=deferred_status_stages,
      )
      if guard is not None:
        return _walk(node.body if guard else node.orelse)
      return _walk(node.body) or _walk(node.orelse)
    if isinstance(node, ast.BoolOp):
      is_and = isinstance(node.op, ast.And)
      for val in node.values:
        if _walk(val):
          return True
        guard = _try_eval_guard(
            val,
            strict_eval,
            skip_stages,
            post_view,
            check_all_top_level=check_all_top_level,
            mock_top_level_keys=mock_top_level_keys,
            deferred_status_stages=deferred_status_stages,
        )
        if guard is not None and (
            (is_and and not guard) or (not is_and and guard)
        ):
          break
      return False
    root = _extract_root_output_stage(node)
    if root is not None:
      ref_stage, top_key = root
      if ref_stage in skip_stages:
        closed_keys = closed_map.get(ref_stage)
        if (
            closed_keys is not None
            and top_key is not None
            and top_key not in closed_keys
        ):
          return True
        return _walk_chain_slices(node)
      return _eval_or_recurse(node)
    top_payload_key = _extract_top_level_payload_key(node)
    if top_payload_key is not None:
      if top_payload_key in mock_top_level_keys:
        return _walk_chain_slices(node)
      can_check = (
          check_all_top_level
          or top_payload_key in post_view
          or any(
              st in subagent_stages
              for st in engine.find_output_locations(post_view, top_payload_key)
          )
      )
      if can_check:
        return _eval_or_recurse(node)
      return _walk_chain_slices(node)
    return any(_walk(child) for child in ast.iter_child_nodes(node))

  return _walk(tree.body)


def _print_stage_policies(
    stage_proto: Any,
    workflow_proto: Any = None,
    *,
    redact_fn: Optional[Callable[[str], str]] = None,
) -> None:
  """Prints retry/rollback/polling/trigger/check settings in the dry-run trace."""
  _red = redact_fn if redact_fn is not None else (lambda s: s)
  rp = getattr(stage_proto, "retry_policy", None)
  if stage_proto.HasField("retry_policy") and rp:
    attempts, backoff, mult = engine.effective_retry_policy(rp)
    print(f"  Retry: up to {attempts} attempts, backoff {backoff}s ×{mult}")
  rb = getattr(stage_proto, "rollback_action", None)
  if stage_proto.HasField("rollback_action") and rb and rb.action_id:
    print(f"  Rollback: '{rb.action_id}' runs if this stage fails")
  pp = getattr(stage_proto, "polling_policy", None)
  if stage_proto.HasField("polling_policy") and pp:
    interval = pp.interval_seconds if pp.HasField("interval_seconds") else 30
    bound = []
    if pp.HasField("timeout_seconds") and pp.timeout_seconds:
      bound.append(f"timeout {pp.timeout_seconds}s")
    if pp.HasField("max_attempts") and pp.max_attempts:
      bound.append(f"max {pp.max_attempts} attempts")
    print(
        f"  Poll: every {interval}s"
        + (f", {' / '.join(bound)}" if bound else "")
        + " (yields with exit 5 if the condition is not met in time)"
    )
  rule_name = state._trigger_rule_name(stage_proto)
  if rule_name != "ALL_SUCCESS":
    print(f"  Trigger: {rule_name}")
  if getattr(stage_proto, "post_condition", ""):
    print(f"  Post-condition: {_red(stage_proto.post_condition)}")
  if workflow_proto is not None:
    prot_paths = engine.effective_stage_protected_paths(
        workflow_proto, stage_proto
    )
    if prot_paths:
      print(f"  Protected paths: {', '.join(prot_paths)}")
  effects = [_red(e) for e in getattr(stage_proto, "effects", ()) or ()]
  if effects:
    print(f"  Effects: {', '.join(effects)}")


def _is_deferrable_dry_run_eval_error(
    error: Exception,
    output_refs: list[str],
    has_unsimulated_ancestor: bool,
) -> bool:
  """Returns True when a dry-run expression failure should defer to runtime.

  Expressions that explicitly reference ``payload.outputs.<stage>`` are
  handled up-front by the caller (via ``extract_payload_output_stage_refs``).
  This covers the remaining case: an expression over *top-level* payload keys
  (e.g. ``payload.n_high > 0``) that an unsimulated upstream action would have
  populated at runtime. Because a missing key resolves to ``None``, the CEL
  shim surfaces it as an ``EngineError`` chained to a ``TypeError`` whose text
  mentions ``NoneType`` (e.g. ``unsupported operand type(s) ... 'NoneType'``);
  under ``strict_expressions`` it is a ``MissingFieldError`` instead.
  Any other failure (syntax errors, genuine type mismatches, keys missing from
  a seed ``--payload`` when no upstream stage could have produced them) is
  still reported as a real evaluation failure.

  Args:
    error: The exception raised by ``engine.evaluate_cel``.
    output_refs: Explicit ``payload.outputs.<stage>`` references found in the
      expression; non-empty means the caller already handled deferral.
    has_unsimulated_ancestor: Whether any transitive upstream stage could not be
      simulated in this dry run.
  """
  if output_refs or not has_unsimulated_ancestor:
    return False
  cause = error.__cause__
  # Strict mode names the missing key directly; lenient mode only surfaces it
  # once the resulting null hits an operator.
  if isinstance(cause, engine.MissingFieldError):
    return True
  return isinstance(cause, TypeError) and "NoneType" in str(error)


def _print_not_simulated_note(
    stage_name: str,
    unsimulated_stages: set[str],
    runner: Any,
) -> None:
  """Explains in a dry-run trace why a stage produced no simulated output."""
  ancestors = runner.get_ancestors(stage_name)
  upstream = sorted(u for u in unsimulated_stages if u in ancestors)
  if upstream:
    note = f"awaits outputs of: {', '.join(upstream)}"
  else:
    note = "action does not accept dry_run, or its simulation raised"
  print(f"    Dry-Run Output: [NOT SIMULATED ({note})]")


@dataclasses.dataclass(frozen=True)
class _DryRunExprResult:
  """Outcome of evaluating a CEL expression during `run_dry_run`."""

  kind: Literal["ok", "deferred", "failed"]
  value: Any = None
  detail: str = ""
  is_missing_or_null: bool = False
  output_refs: tuple[str, ...] = ()
  top_refs: tuple[str, ...] = ()
  all_top_refs: tuple[str, ...] = ()


@dataclasses.dataclass
class _DryRunContext:
  """Mutable trace state shared across stages during `run_dry_run`."""

  runner: engine.LightflowEngine
  workflow_proto: schema.Lightflow
  current_payload: dict[str, Any]
  initial_base: dict[str, Any]
  outputs_only: bool
  simulated_count: int = 0
  not_simulated_count: int = 0
  gate_count: int = 0
  subagent_count: int = 0
  skipped_count: int = 0
  deferred_stages: set[str] = dataclasses.field(default_factory=set)
  deferred_status_stages: set[str] = dataclasses.field(default_factory=set)
  would_fail_stages: list[str] = dataclasses.field(default_factory=list)
  not_simulated_pairs: list[tuple[str, str]] = dataclasses.field(
      default_factory=list
  )
  seed_keys: dict[str, list[str]] = dataclasses.field(default_factory=dict)
  sim_passport: schema.Passport = dataclasses.field(
      default_factory=schema.Passport
  )
  unsimulated_stages: set[str] = dataclasses.field(default_factory=set)
  poll_condition_unmet: set[str] = dataclasses.field(default_factory=set)
  seeded_mock_stages: set[str] = dataclasses.field(default_factory=set)
  mocked_stages: set[str] = dataclasses.field(default_factory=set)
  closed_schema_keys_by_stage: dict[str, frozenset[str]] = dataclasses.field(
      default_factory=dict
  )
  mock_top_level_keys: set[str] = dataclasses.field(default_factory=set)
  seen_secret_vals: set[str] = dataclasses.field(default_factory=set)
  secret_snapshots: list[dict[str, Any]] = dataclasses.field(
      default_factory=list
  )
  static_secret_values: list[str] = dataclasses.field(default_factory=list)
  loop_summaries: dict[str, dict[str, Any]] = dataclasses.field(
      default_factory=dict
  )

  def record_secrets(self, data: Any) -> None:
    """Snapshots `data` if it introduces previously unseen secret values."""
    secret_keys = self.workflow_proto.secret_keys
    if not secret_keys or not isinstance(data, dict):
      return
    vals = set(engine.payload_lib.extract_secret_values(data, secret_keys))
    if vals - self.seen_secret_vals:
      self.seen_secret_vals.update(vals)
      self.secret_snapshots.append(copy.deepcopy(data))

  def redact(self, text: str) -> str:
    """Redacts `text` against both current and overwritten dry-run secrets."""
    secret_keys = self.workflow_proto.secret_keys
    if (not secret_keys and not self.static_secret_values) or not text:
      return text
    return engine.redact_text_multi(
        text,
        (self.current_payload, *self.secret_snapshots),
        secret_keys,
        extra_secret_values=self.static_secret_values,
    )

  def _isolated_stage_names(self) -> frozenset[str]:
    """Returns stages isolated under `payload.outputs` (mock-safe)."""
    raw = self.runner.outputs_only_stage_names()
    return frozenset(raw) if isinstance(raw, (set, frozenset)) else frozenset()

  def _is_stage_isolated(self, stage_name: str) -> bool:
    """True when `stage_name` writes strictly to `payload.outputs`."""
    if self.outputs_only:
      return True
    raw = self.runner.is_stage_outputs_only(stage_name)
    return isinstance(raw, bool) and raw

  def inspect_expr(
      self,
      stage_name: str,
      expr: str,
      snap: dict[str, Any],
      *,
      include_self_unsim: bool = False,
      record_seed: bool = True,
  ) -> _DryRunExprResult:
    """Evaluates, defers, or flags a dry-run CEL expression."""
    output_refs: list[str] = []
    status_refs: list[str] = []
    top_refs: list[str] = []
    all_top_refs: list[str] = []
    if isinstance(expr, str):
      try:
        expr_ast = engine.parse_expression(expr)
        output_refs = engine.extract_payload_output_stage_refs(expr_ast)
        status_refs = engine.extract_stage_status_refs(expr_ast)
        top_refs = engine.extract_top_level_payload_refs(expr_ast)
        all_top_refs = engine.extract_top_level_payload_refs(
            expr_ast, include_optional=True
        )
      # Malformed expressions fall through so evaluate_cel reports the real
      # parse/eval failure cleanly in the dry-run trace below.
      except Exception:  # pylint: disable=broad-exception-caught
        output_refs = []
    deferred_status_refs = [
        ref for ref in status_refs if ref in self.deferred_status_stages
    ]
    outputs_ns = snap.get(engine.STAGE_OUTPUTS_KEY)
    missing_refs = [
        ref
        for ref in output_refs
        if ref in self.unsimulated_stages
        and (not isinstance(outputs_ns, dict) or ref not in outputs_ns)
    ]
    missing_seed = [k for k in top_refs if k not in snap]
    if self.outputs_only:
      # Keys present in ancestor `payload.outputs` are not `--payload` seeds;
      # let `evaluate_cel(..., strict=True)` run so guarded reads evaluate
      # cleanly and unguarded flat reads fail with the real runtime hint.
      missing_seed = [
          k for k in missing_seed if not engine.find_output_locations(snap, k)
      ]
    elif self.workflow_proto.strict_expressions:
      # Subagent and loop stages stay isolated under `payload.outputs.<stage>`
      # even in sequential mode; let strict evaluation surface the runtime hint
      # instead of falsely deferring as a `--payload` seed.
      isolated_stages = self._isolated_stage_names()
      if isolated_stages:
        missing_seed = [
            k
            for k in missing_seed
            if not any(
                st in isolated_stages
                for st in engine.find_output_locations(snap, k)
            )
        ]
    if deferred_status_refs:
      also = ""
      if missing_seed:
        also = f"; --payload keys: {', '.join(missing_seed)}"
        if record_seed:
          for k in missing_seed:
            self.seed_keys.setdefault(k, []).append(stage_name)
      return _DryRunExprResult(
          kind="deferred",
          detail=(
              f"awaits runtime status of: {', '.join(deferred_status_refs)}"
              f"{also}"
          ),
      )
    if missing_refs:
      also = ""
      if missing_seed:
        also = f"; --payload keys: {', '.join(missing_seed)}"
        if record_seed:
          for k in missing_seed:
            self.seed_keys.setdefault(k, []).append(stage_name)
      return _DryRunExprResult(
          kind="deferred",
          detail=f"awaits outputs of: {', '.join(missing_refs)}{also}",
      )
    if missing_seed:
      if self.outputs_only:
        upstream: list[str] = []
      else:
        ancestors = self.runner.get_ancestors(stage_name)
        isolated_stages = self._isolated_stage_names()
        upstream = sorted(
            u
            for u in self.unsimulated_stages
            if u not in isolated_stages
            and ((include_self_unsim and u == stage_name) or u in ancestors)
        )
      if upstream:
        source = (
            f"payload keys {', '.join(missing_seed)} from"
            f" {', '.join(upstream)} or --payload"
        )
      else:
        source = f"--payload keys: {', '.join(missing_seed)}"
      if record_seed:
        for k in missing_seed:
          self.seed_keys.setdefault(k, []).append(stage_name)
      return _DryRunExprResult(kind="deferred", detail=f"awaits {source}")
    try:
      ancestor_statuses = self.runner.ancestor_stage_statuses(
          self.sim_passport, stage_name
      )
      val = engine.evaluate_cel(
          expr,
          snap,
          strict=bool(self.workflow_proto.strict_expressions),
          stage_statuses=ancestor_statuses,
      )
      return _DryRunExprResult(
          kind="ok",
          value=val,
          output_refs=tuple(output_refs),
          top_refs=tuple(top_refs),
          all_top_refs=tuple(all_top_refs),
      )
    # User-authored CEL can raise varied runtime errors (TypeError, KeyError,
    # ZeroDivisionError, MissingFieldError); defer or report cleanly instead of
    # aborting dry-run.
    except Exception as e:  # pylint: disable=broad-exception-caught
      ancestors = self.runner.get_ancestors(stage_name)
      isolated_stages = self._isolated_stage_names()
      has_unsimulated = not self.outputs_only and (
          (
              include_self_unsim
              and stage_name in self.unsimulated_stages
              and stage_name not in isolated_stages
          )
          or any(
              u in ancestors and u not in isolated_stages
              for u in self.unsimulated_stages
          )
      )
      shown_err = self.redact(str(e))
      if _is_deferrable_dry_run_eval_error(e, output_refs, has_unsimulated):
        return _DryRunExprResult(kind="deferred", detail=shown_err)
      cause = e.__cause__
      is_missing_or_null = (
          isinstance(e, (engine.MissingFieldError, IndexError))
          or isinstance(cause, (engine.MissingFieldError, IndexError))
          or (isinstance(cause, TypeError) and "NoneType" in str(e))
          or (isinstance(cause, ValueError) and "<mock_" in str(e))
      )
      return _DryRunExprResult(
          kind="failed",
          detail=shown_err,
          is_missing_or_null=is_missing_or_null,
          output_refs=tuple(output_refs),
          top_refs=tuple(top_refs),
          all_top_refs=tuple(all_top_refs),
      )

  def record_would_fail(
      self,
      stage_name: str,
      err_msg: str = "",
      *,
      mark_unsimulated: bool = False,
  ) -> None:
    """Marks a stage as `[WOULD FAIL]` in the simulated trace and passport."""
    if err_msg:
      print(f"    ❌ {err_msg}")
    print("  Status: [WOULD FAIL] ❌\n")
    self.would_fail_stages.append(stage_name)
    if mark_unsimulated:
      self.unsimulated_stages.add(stage_name)
    failed_stamp = self.sim_passport.stamps.add()
    failed_stamp.stage_name = stage_name
    failed_stamp.status = schema.StampStatus.FAILED

  def record_mock_stage_output(
      self,
      stage_name: str,
      mock_output: dict[str, Any],
      *,
      outputs_only: bool = False,
  ) -> None:
    """Applies seeded overrides and records a mock gate or subagent output."""
    existing_outputs = self.initial_base.get(engine.STAGE_OUTPUTS_KEY)
    if isinstance(existing_outputs, dict) and isinstance(
        existing_outputs.get(stage_name), dict
    ):
      mock_output.update(existing_outputs[stage_name])
      self.seeded_mock_stages.add(stage_name)
    else:
      self.mocked_stages.add(stage_name)
    if self.outputs_only or outputs_only:
      engine.record_stage_outputs(
          self.current_payload, stage_name, mock_output, replace=True
      )
    else:
      # Preserve explicit `--payload` seeds while letting higher-order stages
      # overwrite earlier stage values (matching runtime top-level rules).
      for k, v in mock_output.items():
        if k != engine.STAGE_OUTPUTS_KEY and k not in self.initial_base:
          self.current_payload[k] = copy.deepcopy(v)
          if stage_name in self.mocked_stages:
            self.mock_top_level_keys.add(k)
          else:
            self.mock_top_level_keys.discard(k)
      engine.record_stage_outputs(self.current_payload, stage_name, mock_output)

  def trace_python_or_poll_stage(
      self,
      stage_name: str,
      stage_proto: schema.Stage,
      stage_input: dict[str, Any],
  ) -> bool:
    """Traces a `python_action` or `polling_policy` stage."""
    target_action: Optional[schema.PythonAction] = None
    poll_policy = (
        stage_proto.polling_policy
        if stage_proto.HasField("polling_policy")
        else None
    )
    is_polling_stage = poll_policy is not None
    if poll_policy is not None:
      if (
          poll_policy.HasField("poll_tick_action")
          and poll_policy.poll_tick_action
      ):
        target_action = poll_policy.poll_tick_action
      else:
        target_action = stage_proto.python_action
      if target_action is not None:
        print(
            "  Action: [POLL] executes"
            f" '{target_action.action_id}' until '{poll_policy.condition}'"
        )
    elif stage_proto.HasField("python_action") and stage_proto.python_action:
      target_action = stage_proto.python_action
      print(
          f"  Action: [RUN] executes python_action '{target_action.action_id}'"
      )
    if target_action is None:
      return True
    static_args = engine.static_kwargs_dict(target_action)
    if static_args:
      shown_static = engine.redact_payload(
          static_args,
          self.workflow_proto.secret_keys,
          exempt_outputs_stage_names=False,
          extra_payloads=(self.current_payload, *self.secret_snapshots),
          extra_secret_values=self.static_secret_values,
      )
      print(f"    Static Args: {shown_static}")
    action_err = self.runner.validate_action_for_dry_run(
        target_action.action_id
    )
    if isinstance(action_err, str) and action_err:
      self.record_would_fail(stage_name, action_err, mark_unsimulated=True)
      return False
    if is_polling_stage:
      sim_input = self.runner.stage_payload_view(
          self.current_payload, stage_name, include_self=True
      )
    else:
      sim_input = stage_input
    seeded_outputs = self.initial_base.get(engine.STAGE_OUTPUTS_KEY)
    seeded_val = (
        seeded_outputs.get(stage_name)
        if isinstance(seeded_outputs, dict)
        else None
    )
    decl_out = engine.dry_run_output_dict(target_action)
    if isinstance(seeded_val, dict):
      sim_payload = {
          k: copy.deepcopy(v)
          for k, v in seeded_val.items()
          if k != engine.STAGE_OUTPUTS_KEY
      }
      collisions = self.runner.apply_stage_result(
          self.current_payload,
          stage_name,
          sim_payload,
          replace=not is_polling_stage,
      )
      if not self._is_stage_isolated(stage_name):
        for k in sim_payload:
          if k != engine.STAGE_OUTPUTS_KEY:
            self.mock_top_level_keys.discard(k)
      self.record_secrets(self.current_payload)
      redacted_seed = engine.redact_payload(
          sim_payload,
          self.workflow_proto.secret_keys,
          exempt_outputs_stage_names=False,
          extra_payloads=(self.current_payload, *self.secret_snapshots),
          extra_secret_values=self.static_secret_values,
      )
      print(
          "    Dry-Run Output (from --payload seed):"
          f" {json.dumps(redacted_seed, default=str)}"
      )
      self.simulated_count += 1
      for key, previous_owner in collisions:
        if key in self.runner.top_level_keys_read:
          print(
              f"    ⚠️ Overwrites top-level payload key '{key}'"
              f" (previously set by {previous_owner}), which an"
              " expression reads"
          )
    elif decl_out is not None:
      try:
        engine.payload_lib.validate_payload_serializable(decl_out)
      except Exception as e:  # pylint: disable=broad-exception-caught
        self.record_would_fail(
            stage_name,
            f"Invalid dry_run_output: {self.redact(str(e))}",
            mark_unsimulated=True,
        )
        return False
      sim_payload = copy.deepcopy(decl_out)
      collisions = self.runner.apply_stage_result(
          self.current_payload,
          stage_name,
          sim_payload,
          replace=not is_polling_stage,
      )
      if not self._is_stage_isolated(stage_name):
        for k in sim_payload:
          if k != engine.STAGE_OUTPUTS_KEY:
            self.mock_top_level_keys.discard(k)
      self.record_secrets(self.current_payload)
      redacted_decl = engine.redact_payload(
          sim_payload,
          self.workflow_proto.secret_keys,
          exempt_outputs_stage_names=False,
          extra_payloads=(self.current_payload, *self.secret_snapshots),
          extra_secret_values=self.static_secret_values,
      )
      print(
          "    Dry-Run Output (declarative):"
          f" {json.dumps(redacted_decl, default=str)}"
      )
      self.simulated_count += 1
      for key, previous_owner in collisions:
        if key in self.runner.top_level_keys_read:
          print(
              f"    ⚠️ Overwrites top-level payload key '{key}'"
              f" (previously set by {previous_owner}), which an"
              " expression reads"
          )
    else:
      simulated = self.runner.simulate_dry_run_action(
          stage_name, target_action, sim_input
      )
      if isinstance(simulated, tuple) and len(simulated) == 2:
        sim_payload, sim_msg = simulated
        collisions = self.runner.apply_stage_result(
            self.current_payload,
            stage_name,
            sim_payload,
            replace=not is_polling_stage,
        )
        if not self._is_stage_isolated(stage_name) and isinstance(
            sim_payload, dict
        ):
          for k in sim_payload:
            if k != engine.STAGE_OUTPUTS_KEY:
              self.mock_top_level_keys.discard(k)
        self.record_secrets(self.current_payload)
        shown_msg = self.redact(sim_msg)
        print(f"    Dry-Run Output: {shown_msg}")
        self.simulated_count += 1
        for key, previous_owner in collisions:
          if key in self.runner.top_level_keys_read:
            print(
                f"    ⚠️ Overwrites top-level payload key '{key}'"
                f" (previously set by {previous_owner}), which an"
                " expression reads"
            )
      else:
        raw_invalid = getattr(self.runner, "last_dry_run_invalid_return", False)
        if isinstance(raw_invalid, bool) and raw_invalid:
          raw_err = getattr(self.runner, "last_dry_run_error", "")
          sim_err = self.redact(raw_err if isinstance(raw_err, str) else "")
          print("    Dry-Run Output: [INVALID RETURN]")
          self.record_would_fail(
              stage_name,
              f"At runtime this stage would FAIL ({sim_err}).",
              mark_unsimulated=True,
          )
          return False
        self.unsimulated_stages.add(stage_name)
        sim_err = getattr(self.runner, "last_dry_run_error", "")
        if sim_err:
          print(
              "    Dry-Run Output: [NOT SIMULATED (dry_run=True raised"
              f" {self.redact(sim_err)})]"
          )
        else:
          _print_not_simulated_note(
              stage_name, self.unsimulated_stages, self.runner
          )
        self.not_simulated_count += 1
        if not self.runner.action_accepts_dry_run(target_action.action_id):
          self.not_simulated_pairs.append((stage_name, target_action.action_id))
    if poll_policy is None:
      return True
    wait_input = self.runner.stage_payload_view(
        self.current_payload, stage_name, include_self=True
    )
    poll_failed = False
    if poll_policy.condition:
      cond_res = self.inspect_expr(
          stage_name,
          poll_policy.condition,
          wait_input,
          include_self_unsim=True,
          record_seed=False,
      )
      if cond_res.kind == "failed":
        print(f"    Poll Condition eval failed: {cond_res.detail}")
        print(
            "    ❌ At runtime this polling stage would FAIL when"
            " evaluating polling_policy.condition."
        )
        poll_failed = True
      elif cond_res.kind == "deferred" or not bool(cond_res.value):
        self.poll_condition_unmet.add(stage_name)
    wait_expr = engine.effective_waiting_instructions_expr(poll_policy)
    if wait_expr:
      wait_res = self.inspect_expr(
          stage_name,
          wait_expr,
          wait_input,
          include_self_unsim=True,
      )
      if wait_res.kind == "failed":
        wait_field = (
            "waiting_instructions_template"
            if poll_policy.waiting_instructions_template
            else "waiting_instructions"
        )
        print(f"    Waiting Instructions eval failed: {wait_res.detail}")
        print(
            "    ❌ At runtime this polling stage would FAIL when"
            f" evaluating {wait_field}."
        )
        poll_failed = True
      elif wait_res.kind == "deferred":
        print(
            "    Waiting Instructions: [DEFERRED TO RUNTIME"
            f" ({wait_res.detail})]"
        )
        self.deferred_stages.add(stage_name)
      else:
        shown_wait = _indent_multiline(
            self.redact(str(wait_res.value)), "      "
        )
        print(f"    Waiting Instructions: {shown_wait}")
    if poll_failed:
      self.record_would_fail(stage_name)
      return False
    return True

  def trace_operator_stage(
      self,
      stage_name: str,
      operator_action: schema.OperatorAction,
      stage_input: dict[str, Any],
  ) -> bool:
    """Traces an `operator_action` gate stage. Returns False on fail."""
    instr_failed = False
    instr_expr = engine.effective_operator_instructions_expr(operator_action)
    instr_res = self.inspect_expr(stage_name, instr_expr, stage_input)
    if instr_res.kind == "failed":
      print(
          "  Action: [SUSPEND] waits at operator_action (instructions"
          f" eval failed: {instr_res.detail})"
      )
      print("    ❌ At runtime this stage would FAIL before pausing.")
      instr_failed = True
    elif instr_res.kind == "deferred":
      print("  Action: [SUSPEND] waits at operator_action")
      print(f"    Instructions: [DEFERRED TO RUNTIME ({instr_res.detail})]")
      self.deferred_stages.add(stage_name)
    elif not str(instr_res.value or "").strip():
      print(
          "  Action: [SUSPEND] waits at operator_action (instructions"
          " evaluated to an empty or whitespace-only string)"
      )
      print("    ❌ At runtime this stage would FAIL before pausing.")
      instr_failed = True
    else:
      print("  Action: [SUSPEND] waits at operator_action")
      shown_instr = _indent_multiline(
          self.redact(str(instr_res.value)), "      "
      )
      print(f"    Instructions: {shown_instr}")
    if instr_failed:
      self.record_would_fail(stage_name, mark_unsimulated=True)
      return False
    is_isolated = self._is_stage_isolated(stage_name)
    if is_isolated:
      print(f"    Output Namespace: payload.outputs.{stage_name}")
    else:
      print(
          f"    Output Namespace: payload.outputs.{stage_name}"
          " (and top-level payload)"
      )
    if operator_action.json_schema:
      print(f"    Payload Schema: {operator_action.json_schema}")
    resume_command = self.runner.build_resume_command(
        stage_name, operator_action
    )
    if resume_command:
      print(f"    Resume With: {resume_command}")
      print(f"      {engine.resume_note(operator_action.json_schema)}")
    mock_gate = _synthesize_mock_gate_payload(operator_action)
    mock_gate.setdefault("operator", self.current_payload.get("operator", ""))
    self.gate_count += 1
    self.record_mock_stage_output(
        stage_name, mock_gate, outputs_only=is_isolated
    )
    return True

  def _eval_loop_until_expr(
      self,
      stage_name: str,
      spec: engine.LoopCollectorSpec,
      iter_idx: int,
      stage_input: dict[str, Any],
      *,
      indent: str = "    ",
  ) -> tuple[Literal["ok", "deferred", "failed"], Optional[bool], bool]:
    """Evaluates rewritten `until` with strict-bool and open-mock deferral."""
    until_expr = spec.until_for_iteration(iter_idx)
    res = self.inspect_expr(stage_name, until_expr, stage_input)
    ancestors = self.runner.get_ancestors(stage_name)
    isolated_stages = self._isolated_stage_names()
    top_keys_touched = res.all_top_refs or res.top_refs
    has_open_mock_ancestor = not self.outputs_only and any(
        u in self.mocked_stages
        and u not in isolated_stages
        and u not in self.closed_schema_keys_by_stage
        for u in ancestors
    )
    references_mock = (
        any(r in self.mocked_stages for r in res.output_refs)
        or (
            not self.outputs_only
            and any(k in self.mock_top_level_keys for k in top_keys_touched)
        )
        or (has_open_mock_ancestor and bool(top_keys_touched))
    )
    references_unsimulated_top = (
        not self.outputs_only
        and bool(top_keys_touched)
        and any(
            u in ancestors and u not in isolated_stages
            for u in self.unsimulated_stages
        )
    )
    skip_stages = frozenset(self.mocked_stages | self.unsimulated_stages)
    check_all_top_level = self.outputs_only or not has_open_mock_ancestor
    mock_top_keys = frozenset(self.mock_top_level_keys)
    ancestor_statuses = self.runner.ancestor_stage_statuses(
        self.sim_passport, stage_name
    )
    deferred_status_set = frozenset(self.deferred_status_stages)

    if res.kind == "failed":
      if (
          references_mock
          and res.is_missing_or_null
          and not _has_missing_upstream_output_attr(
              until_expr,
              stage_input,
              skip_stages=skip_stages,
              closed_schema_keys_by_stage=self.closed_schema_keys_by_stage,
              check_all_top_level=check_all_top_level,
              subagent_stages=isolated_stages,
              mock_top_level_keys=mock_top_keys,
              stage_statuses=ancestor_statuses,
              deferred_status_stages=deferred_status_set,
          )
      ):
        print(
            f"{indent}Until '{self.redact(spec.raw_until)}' -> [DEFERRED TO"
            f" RUNTIME (synthesized mock: {res.detail})]"
        )
        self.deferred_stages.add(stage_name)
        return "deferred", None, True
      print(f"{indent}Loop until eval failed: {res.detail}")
      print(
          f"{indent}❌ At runtime this stage would FAIL when evaluating"
          f" loop '{spec.loop_name}' until."
      )
      self.record_would_fail(stage_name, mark_unsimulated=True)
      return "failed", None, references_mock

    if res.kind == "deferred":
      if (
          self.workflow_proto.strict_expressions
          and _has_missing_upstream_output_attr(
              until_expr,
              stage_input,
              skip_stages=skip_stages,
              closed_schema_keys_by_stage=self.closed_schema_keys_by_stage,
              check_all_top_level=False,
              subagent_stages=isolated_stages,
              mock_top_level_keys=mock_top_keys,
              stage_statuses=ancestor_statuses,
              deferred_status_stages=deferred_status_set,
          )
      ):
        print(
            f"{indent}Until '{self.redact(spec.raw_until)}' -> references"
            " missing upstream/closed-schema attribute on a live branch"
            " (would FAIL at runtime)"
        )
        self.record_would_fail(stage_name, mark_unsimulated=True)
        return "failed", None, references_mock
      print(
          f"{indent}Until '{self.redact(spec.raw_until)}' -> [DEFERRED TO"
          f" RUNTIME ({res.detail})]"
      )
      self.deferred_stages.add(stage_name)
      return "deferred", None, True

    if not isinstance(res.value, bool):
      if (
          (references_mock or references_unsimulated_top)
          and res.value is None
          and not self.workflow_proto.strict_expressions
          and not _has_missing_upstream_output_attr(
              until_expr,
              stage_input,
              skip_stages=skip_stages,
              closed_schema_keys_by_stage=self.closed_schema_keys_by_stage,
              check_all_top_level=check_all_top_level,
              subagent_stages=isolated_stages,
              mock_top_level_keys=mock_top_keys,
              stage_statuses=ancestor_statuses,
              deferred_status_stages=deferred_status_set,
          )
      ):
        why = (
            "synthesized mock returned null"
            if references_mock
            else "unsimulated stage(s) may set top-level payload"
        )
        print(
            f"{indent}Until '{self.redact(spec.raw_until)}' -> [DEFERRED TO"
            f" RUNTIME ({why})]"
        )
        self.deferred_stages.add(stage_name)
        return "deferred", None, True
      shown_val = self.redact(repr(res.value))
      print(
          f"{indent}Until '{self.redact(spec.raw_until)}' -> non-boolean"
          f" {type(res.value).__name__} ({shown_val}) (would FAIL at runtime)"
      )
      self.record_would_fail(stage_name, mark_unsimulated=True)
      return "failed", None, references_mock

    if (
        self.workflow_proto.strict_expressions
        and references_mock
        and _has_missing_upstream_output_attr(
            until_expr,
            stage_input,
            skip_stages=skip_stages,
            closed_schema_keys_by_stage=self.closed_schema_keys_by_stage,
            check_all_top_level=check_all_top_level,
            subagent_stages=isolated_stages,
            mock_top_level_keys=mock_top_keys,
            stage_statuses=ancestor_statuses,
            deferred_status_stages=deferred_status_set,
        )
    ):
      print(
          f"{indent}Until '{self.redact(spec.raw_until)}' -> references"
          " missing upstream/closed-schema attribute on a short-circuited"
          " branch (would FAIL at runtime)"
      )
      self.record_would_fail(stage_name, mark_unsimulated=True)
      return "failed", None, references_mock

    return "ok", res.value, references_mock

  def check_loop_until_guard(
      self,
      stage_name: str,
      stage_input: dict[str, Any],
  ) -> Literal["ok", "deferred", "failed"]:
    """Mirrors runtime `_check_loop_until_guard` on iteration 2+ stages."""
    loop_meta = getattr(self.runner, "loop_metadata", None)
    if not isinstance(loop_meta, engine.LoopMetadata):
      return "ok"
    until_guard = loop_meta.until_guard_for_stage(stage_name)
    if until_guard is None:
      return "ok"
    guard_loop_name, prev_iter = until_guard
    guard_spec = loop_meta.get_collector(guard_loop_name)
    if guard_spec is None:
      return "ok"
    latest_sim: dict[str, int] = {}
    for st in self.sim_passport.stamps:
      latest_sim[st.stage_name] = st.status
    prev_barriers = [
        guard_spec.expanded_stage_name(prev_iter, b)
        for b in guard_spec.barrier_stage_names
    ]
    prev_stages = guard_spec.stages_for_iteration(prev_iter)
    if any(
        latest_sim.get(b) == schema.StampStatus.FAILED for b in prev_barriers
    ):
      return "ok"
    if not any(
        latest_sim.get(s) == schema.StampStatus.COMPLETED for s in prev_stages
    ):
      return "ok"
    status, u_val, references_mock = self._eval_loop_until_expr(
        stage_name, guard_spec, prev_iter, stage_input, indent="  "
    )
    if status == "ok" and u_val and references_mock:
      print(
          f"  Until '{self.redact(guard_spec.raw_until)}' -> True on"
          " synthesized mock [DEFERRED TO RUNTIME to trace iteration"
          f" {prev_iter + 1}/{guard_spec.max_iterations}]"
      )
      self.deferred_stages.add(stage_name)
      self.deferred_status_stages.add(stage_name)
      return "deferred"
    return status

  def trace_loop_collector_stage(self, stage_name: str) -> tuple[bool, bool]:
    """Traces a synthetic `repeat_until` collector stage `{L}`."""
    spec = self.runner.loop_metadata.get_collector(stage_name)
    if spec is None:
      self.record_would_fail(
          stage_name,
          f"Missing loop metadata for collector '{stage_name}'.",
          mark_unsimulated=True,
      )
      return False, False
    print(
        f"  Action: [LOOP] repeat_until '{stage_name}'"
        f" (max_iterations={spec.max_iterations},"
        f" on_max_iterations={spec.on_max_iterations})"
    )
    print(f"    Output Namespace: payload.outputs.{stage_name}")

    latest_sim: dict[str, int] = {}
    for st in self.sim_passport.stamps:
      latest_sim[st.stage_name] = st.status
    outputs_ns = self.current_payload.get(engine.STAGE_OUTPUTS_KEY)
    outputs_map = outputs_ns if isinstance(outputs_ns, dict) else {}

    executed_iters: list[int] = []
    iter_snapshots: list[dict[str, Any]] = []
    touches_mock = False
    for k in range(1, spec.max_iterations + 1):
      iter_had_completed = False
      snap: dict[str, Any] = {}
      for inner_name in spec.body_stage_names:
        exp_name = spec.expanded_stage_name(k, inner_name)
        if latest_sim.get(exp_name) == schema.StampStatus.COMPLETED:
          iter_had_completed = True
          if (
              exp_name in self.mocked_stages
              or exp_name in self.unsimulated_stages
          ):
            touches_mock = True
          raw_out = outputs_map.get(exp_name)
          snap[inner_name] = (
              copy.deepcopy(raw_out) if isinstance(raw_out, dict) else {}
          )
        else:
          snap[inner_name] = None
      if iter_had_completed:
        executed_iters.append(k)
        iter_snapshots.append(snap)

    iterations_run = len(executed_iters)
    until_deferred = False
    until_uses_mock = False
    if iterations_run == 0:
      converged = False
      last_snap: dict[str, Any] = {name: None for name in spec.body_stage_names}
    else:
      last_k = executed_iters[-1]
      last_snap = iter_snapshots[-1]
      stage_input = self.runner.stage_payload_view(
          self.current_payload, stage_name, include_self=False
      )
      u_status, u_val, until_uses_mock = self._eval_loop_until_expr(
          stage_name, spec, last_k, stage_input
      )
      if u_status == "failed":
        self.loop_summaries[stage_name] = {
            "name": stage_name,
            "max_iterations": spec.max_iterations,
            "on_max_iterations": spec.on_max_iterations,
            "include_history": spec.include_history,
            "until": self.redact(spec.raw_until),
            "body_stages": list(spec.body_stage_names),
            "simulated_iterations_run": iterations_run,
            "converged": None,
            "status": "FAILED",
        }
        return False, False
      if u_status == "deferred":
        converged = True
        until_deferred = True
      else:
        assert u_val is not None
        converged = u_val

    uses_mock = touches_mock or until_deferred or until_uses_mock
    if (
        not converged
        and not until_deferred
        and spec.on_max_iterations == "FAIL"
    ):
      if not uses_mock:
        print(
            f"    ❌ Loop '{stage_name}' did not converge after"
            f" {iterations_run}/{spec.max_iterations} iteration(s)"
            " (on_max_iterations=FAIL; would FAIL at runtime)."
        )
        self.loop_summaries[stage_name] = {
            "name": stage_name,
            "max_iterations": spec.max_iterations,
            "on_max_iterations": spec.on_max_iterations,
            "include_history": spec.include_history,
            "until": self.redact(spec.raw_until),
            "body_stages": list(spec.body_stage_names),
            "simulated_iterations_run": iterations_run,
            "converged": False,
            "status": "FAILED",
        }
        self.record_would_fail(stage_name, mark_unsimulated=True)
        return False, False
      print(
          "    Until evaluated to False on synthesized/unsimulated outputs"
          " (on_max_iterations=FAIL checked at runtime)."
      )

    self.loop_summaries[stage_name] = {
        "name": stage_name,
        "max_iterations": spec.max_iterations,
        "on_max_iterations": spec.on_max_iterations,
        "include_history": spec.include_history,
        "until": self.redact(spec.raw_until),
        "body_stages": list(spec.body_stage_names),
        "simulated_iterations_run": iterations_run,
        "converged": None if (until_deferred or until_uses_mock) else converged,
        "status": "COMPLETED",
    }

    collector_output: dict[str, Any] = {
        "iterations_run": iterations_run,
        "max_iterations": spec.max_iterations,
        "converged": converged,
        "last": last_snap,
    }
    if spec.include_history:
      collector_output["history"] = iter_snapshots

    if uses_mock:
      self.record_mock_stage_output(
          stage_name, collector_output, outputs_only=True
      )
    else:
      self.runner.apply_stage_result(
          self.current_payload,
          stage_name,
          collector_output,
          replace=True,
          outputs_only=True,
      )
    self.simulated_count += 1
    redacted_out = engine.redact_payload(
        collector_output,
        self.workflow_proto.secret_keys,
        exempt_outputs_stage_names=False,
        extra_payloads=(self.current_payload, *self.secret_snapshots),
        extra_secret_values=self.static_secret_values,
    )
    print(f"    Dry-Run Output: {json.dumps(redacted_out, default=str)}")
    return True, uses_mock

  def _trace_subagent_context_files(
      self,
      stage_name: str,
      subagent_action: schema.SubagentAction,
      safe_input: dict[str, Any],
      toolset: str,
  ) -> bool:
    """Traces `subagent_action.context_files`. Returns False on fail."""
    file_lines: list[str] = []
    concrete_paths: list[str] = []
    for idx, file_expr in enumerate(subagent_action.context_files):
      file_res = self.inspect_expr(stage_name, file_expr, safe_input)
      if file_res.kind == "failed":
        print(
            f"    ❌ context_files[{idx}] eval failed ({file_res.detail});"
            " would FAIL at runtime."
        )
        return False
      if file_res.kind == "deferred":
        file_lines.append(
            f"{file_expr} [DEFERRED TO RUNTIME ({file_res.detail})]"
        )
        self.deferred_stages.add(stage_name)
      elif isinstance(file_res.value, str):
        if not file_res.value.strip():
          print(
              f"    ❌ context_files[{idx}] evaluated to an empty string;"
              " would FAIL at runtime."
          )
          return False
        if any(ch in file_res.value for ch in ("\x00", "\n", "\r")):
          print(
              f"    ❌ context_files[{idx}] contains a control character"
              " (NUL/CR/LF); would FAIL at runtime."
          )
          return False
        file_lines.append(self.redact(file_res.value))
        concrete_paths.append(file_res.value)
      elif isinstance(file_res.value, (list, tuple)):
        for item in file_res.value:
          if not isinstance(item, str) or not item.strip():
            print(
                f"    ❌ context_files[{idx}] contains an empty or non-string"
                f" path ({item!r}); would FAIL at runtime."
            )
            return False
          if any(ch in item for ch in ("\x00", "\n", "\r")):
            print(
                f"    ❌ context_files[{idx}] contains a control character"
                " (NUL/CR/LF); would FAIL at runtime."
            )
            return False
          file_lines.append(self.redact(item))
          concrete_paths.append(item)
      else:
        print(
            f"    ❌ context_files[{idx}] must evaluate to a file path"
            " string or list of strings, got"
            f" {type(file_res.value).__name__}; would FAIL at runtime."
        )
        return False
    if file_lines:
      label = (
          "Context Files (will inline <= 128 KiB)"
          if toolset == "NONE"
          else "Context Files"
      )
      print(f"    {label}: {', '.join(file_lines)}")
    base_dir = self.runner._manifest_base_dir()
    for raw_p in concrete_paths:
      expanded = os.path.expanduser(raw_p.strip())
      resolved = (
          expanded
          if os.path.isabs(expanded)
          else os.path.join(base_dir, expanded)
      )
      try:
        is_dir = os.path.isdir(resolved)
        is_file = os.path.isfile(resolved)
      except (OSError, ValueError):
        is_dir = False
        is_file = False
      if is_dir:
        print(
            "    ❌ context_files path is a directory, not a regular file"
            f" (would FAIL at runtime): {self.redact(raw_p)}"
        )
        return False
      if not is_file:
        print(
            "    ⚠️ Context file not found on disk (may be created at"
            f" runtime): {self.redact(raw_p)}"
        )
    return True

  def trace_subagent_stage(
      self,
      stage_name: str,
      subagent_action: schema.SubagentAction,
      stage_input: dict[str, Any],
  ) -> bool:
    """Traces a `subagent_action` stage. Returns False on fail."""
    safe_input = engine.redact_payload(
        stage_input,
        self.workflow_proto.secret_keys,
        extra_secret_values=self.static_secret_values,
    )
    subagent_failed = False
    prompt_expr = engine.effective_subagent_prompt_expr(subagent_action)
    prompt_res = self.inspect_expr(stage_name, prompt_expr, safe_input)
    if prompt_res.kind == "failed":
      print(
          "  Action: [SUBAGENT] dispatches isolated subagent (prompt eval"
          f" failed: {prompt_res.detail})"
      )
      print("    ❌ At runtime this stage would FAIL before dispatching.")
      subagent_failed = True
    elif prompt_res.kind == "deferred":
      print("  Action: [SUBAGENT] dispatches isolated subagent")
      print(f"    Prompt: [DEFERRED TO RUNTIME ({prompt_res.detail})]")
      self.deferred_stages.add(stage_name)
    elif not isinstance(prompt_res.value, str) or not prompt_res.value.strip():
      if not isinstance(prompt_res.value, str):
        print(
            "  Action: [SUBAGENT] dispatches isolated subagent (prompt must"
            " evaluate to a non-empty string, got"
            f" {type(prompt_res.value).__name__})"
        )
      else:
        print(
            "  Action: [SUBAGENT] dispatches isolated subagent (prompt"
            " evaluated to an empty or whitespace-only string)"
        )
      print("    ❌ At runtime this stage would FAIL before dispatching.")
      subagent_failed = True
    else:
      print("  Action: [SUBAGENT] dispatches isolated subagent")
      shown_prompt = _indent_multiline(self.redact(prompt_res.value), "      ")
      print(f"    Prompt: {shown_prompt}")
    toolset = engine.effective_subagent_toolset(subagent_action)
    workspace = engine.effective_subagent_workspace(subagent_action)
    if (
        subagent_action.context_files
        and not subagent_failed
        and not self._trace_subagent_context_files(
            stage_name, subagent_action, safe_input, toolset
        )
    ):
      subagent_failed = True
    role_expr = engine.effective_subagent_role_expr(subagent_action)
    role_display: Optional[str] = None
    if role_expr and not subagent_failed:
      role_res = self.inspect_expr(stage_name, role_expr, safe_input)
      if role_res.kind == "failed":
        print(
            f"    ❌ role_template eval failed ({role_res.detail});"
            " would FAIL at runtime."
        )
        subagent_failed = True
      elif role_res.kind == "deferred":
        role_display = f"[DEFERRED TO RUNTIME ({role_res.detail})]"
        self.deferred_stages.add(stage_name)
      elif not isinstance(role_res.value, str) or not role_res.value.strip():
        print(
            "    ❌ role_template evaluated to an empty or non-string value;"
            " would FAIL at runtime."
        )
        subagent_failed = True
      else:
        trimmed_role = self.redact(role_res.value).strip()
        if not trimmed_role or "\n" in trimmed_role or "\r" in trimmed_role:
          print(
              "    ❌ role_template evaluated to a multi-line or empty string;"
              " would FAIL at runtime."
          )
          subagent_failed = True
        else:
          role_display = trimmed_role
    elif subagent_action.role:
      role_display = subagent_action.role
    if subagent_failed:
      self.record_would_fail(stage_name, mark_unsimulated=True)
      return False
    toolset_label = subagent_dispatch.format_toolset_label(toolset)
    meta_parts: list[str] = [f"toolset={toolset_label}"]
    if subagent_action.subagent_type:
      meta_parts.append(f"subagent_type={subagent_action.subagent_type}")
    if workspace != "inherit":
      meta_parts.append(f"workspace={workspace}")
    if subagent_action.model:
      meta_parts.append(f"model={subagent_action.model}")
    if role_display:
      meta_parts.append(f"role={role_display}")
    if subagent_action.inherit_context:
      meta_parts.append("inherit_context=true")
    max_repairs = engine.effective_subagent_max_repairs(subagent_action)
    if max_repairs > 0:
      meta_parts.append(f"max_repairs={max_repairs}")
    print(f"    Subagent Config: {', '.join(meta_parts)}")
    if workspace in ("branch", "share"):
      print(
          f"    ⚠️ Ephemeral workspace '{workspace}': edits"
          " vanish when the subagent exits; commit/push or return patches in"
          " JSON output."
      )
    if subagent_action.inherit_context and self.workflow_proto.secret_keys:
      print(
          "    ⚠️ inherit_context=true shares recent parent conversation"
          " turns with the subagent; avoid pasting secrets in the main chat."
      )
    print(f"    Output Namespace: payload.outputs.{stage_name}")
    schema_str = (
        subagent_action.json_schema
        if subagent_action.json_schema and subagent_action.json_schema.strip()
        else '{"type": "object"}'
    )
    print(f"    Output Schema: {schema_str}")
    mock_subagent = _synthesize_mock_schema_payload(schema_str)
    self.subagent_count += 1
    self.record_mock_stage_output(stage_name, mock_subagent, outputs_only=True)
    return True

  def trace_stage_post_condition(
      self,
      stage_name: str,
      stage_proto: schema.Stage,
      *,
      uses_synthesized_mock: bool = False,
  ) -> bool:
    """Traces `stage.post_condition` on the post-stage payload view."""
    if not stage_proto.post_condition:
      return True
    pc_display = self.redact(stage_proto.post_condition)
    if stage_name in self.poll_condition_unmet:
      print(
          f"  Post-condition '{pc_display}' -> [DEFERRED TO"
          " RUNTIME (awaits polling condition)]"
      )
      self.deferred_stages.add(stage_name)
      return True
    is_subagent = stage_proto.HasField("subagent_action") and bool(
        stage_proto.subagent_action
    )
    if (
        is_subagent
        and engine.effective_subagent_max_repairs(stage_proto.subagent_action)
        > 0
        and self.workflow_proto.secret_keys
    ):
      base_payload = copy.deepcopy(self.current_payload)
      raw_outputs = base_payload.get(engine.STAGE_OUTPUTS_KEY)
      self_out = (
          raw_outputs.pop(stage_name, None)
          if isinstance(raw_outputs, dict)
          else None
      )
      redacted_base = engine.redact_payload(
          base_payload,
          self.workflow_proto.secret_keys,
          extra_secret_values=self.static_secret_values,
      )
      if self_out is not None:
        outputs_map = redacted_base.setdefault(engine.STAGE_OUTPUTS_KEY, {})
        if isinstance(outputs_map, dict):
          outputs_map[stage_name] = self_out
      post_view = self.runner.stage_payload_view(
          redacted_base, stage_name, include_self=True
      )
    else:
      post_view = self.runner.stage_payload_view(
          self.current_payload, stage_name, include_self=True
      )
    res = self.inspect_expr(
        stage_name,
        stage_proto.post_condition,
        post_view,
        include_self_unsim=True,
        record_seed=False,
    )
    ancestors = self.runner.get_ancestors(stage_name)
    subagent_stages = self._isolated_stage_names()
    is_stage_isolated = self._is_stage_isolated(stage_name)
    top_keys_touched = res.all_top_refs or res.top_refs
    has_open_mock_ancestor = not self.outputs_only and any(
        u in self.mocked_stages
        and u not in subagent_stages
        and u not in self.closed_schema_keys_by_stage
        for u in ancestors
    )
    references_upstream_mock = (
        any(r in self.mocked_stages for r in res.output_refs)
        or (
            not self.outputs_only
            and any(k in self.mock_top_level_keys for k in top_keys_touched)
        )
        or (has_open_mock_ancestor and bool(top_keys_touched))
    )
    references_mock = references_upstream_mock or (
        uses_synthesized_mock
        and (
            stage_name in res.output_refs
            or (
                not self.outputs_only
                and not is_stage_isolated
                and bool(top_keys_touched)
            )
        )
    )
    references_unsimulated_top = (
        not self.outputs_only
        and bool(top_keys_touched)
        and (
            (not is_stage_isolated and stage_name in self.unsimulated_stages)
            or any(
                u in ancestors and u not in subagent_stages
                for u in self.unsimulated_stages
            )
        )
    )
    skip_stages = frozenset(self.mocked_stages | self.unsimulated_stages)
    check_all_top_level = self.outputs_only or (
        not has_open_mock_ancestor
        and (is_stage_isolated or not uses_synthesized_mock)
    )
    mock_top_keys = frozenset(self.mock_top_level_keys)
    ancestor_statuses = self.runner.ancestor_stage_statuses(
        self.sim_passport, stage_name
    )
    deferred_status_set = frozenset(self.deferred_status_stages)
    if res.kind == "failed":
      if (
          references_mock
          and res.is_missing_or_null
          and not _has_missing_upstream_output_attr(
              stage_proto.post_condition,
              post_view,
              skip_stages=skip_stages,
              closed_schema_keys_by_stage=self.closed_schema_keys_by_stage,
              check_all_top_level=check_all_top_level,
              subagent_stages=subagent_stages,
              mock_top_level_keys=mock_top_keys,
              stage_statuses=ancestor_statuses,
              deferred_status_stages=deferred_status_set,
          )
      ):
        print(
            f"  Post-condition '{pc_display}' -> [DEFERRED TO"
            f" RUNTIME (synthesized mock: {res.detail})]"
        )
        self.deferred_stages.add(stage_name)
        return True
      print(f"  Post-condition eval failed: {res.detail}")
      print(
          "    ❌ At runtime this stage would FAIL when evaluating"
          " post_condition."
      )
      self.record_would_fail(stage_name)
      return False
    if res.kind == "deferred":
      if (
          self.workflow_proto.strict_expressions
          and _has_missing_upstream_output_attr(
              stage_proto.post_condition,
              post_view,
              skip_stages=skip_stages,
              closed_schema_keys_by_stage=self.closed_schema_keys_by_stage,
              check_all_top_level=False,
              subagent_stages=subagent_stages,
              mock_top_level_keys=mock_top_keys,
              stage_statuses=ancestor_statuses,
              deferred_status_stages=deferred_status_set,
          )
      ):
        print(
            f"  Post-condition '{pc_display}' -> references"
            " missing upstream/closed-schema attribute on a live branch"
            " (would FAIL at runtime)"
        )
        self.record_would_fail(stage_name)
        return False
      print(
          f"  Post-condition '{pc_display}' -> [DEFERRED TO"
          f" RUNTIME ({res.detail})]"
      )
      self.deferred_stages.add(stage_name)
      return True
    if not isinstance(res.value, bool):
      if (
          (references_mock or references_unsimulated_top)
          and res.value is None
          and not self.workflow_proto.strict_expressions
          and not _has_missing_upstream_output_attr(
              stage_proto.post_condition,
              post_view,
              skip_stages=skip_stages,
              closed_schema_keys_by_stage=self.closed_schema_keys_by_stage,
              check_all_top_level=check_all_top_level,
              subagent_stages=subagent_stages,
              mock_top_level_keys=mock_top_keys,
              stage_statuses=ancestor_statuses,
              deferred_status_stages=deferred_status_set,
          )
      ):
        why = (
            "synthesized mock returned null"
            if references_mock
            else "unsimulated stage(s) may set top-level payload"
        )
        print(
            f"  Post-condition '{pc_display}' -> [DEFERRED TO RUNTIME ({why})]"
        )
        self.deferred_stages.add(stage_name)
        return True
      shown_val = self.redact(repr(res.value))
      print(
          f"  Post-condition '{pc_display}' -> non-boolean"
          f" {type(res.value).__name__} ({shown_val}) (would FAIL at runtime)"
      )
      self.record_would_fail(stage_name)
      return False
    if res.value:
      if (
          self.workflow_proto.strict_expressions
          and references_mock
          and _has_missing_upstream_output_attr(
              stage_proto.post_condition,
              post_view,
              skip_stages=skip_stages,
              closed_schema_keys_by_stage=self.closed_schema_keys_by_stage,
              check_all_top_level=check_all_top_level,
              subagent_stages=subagent_stages,
              mock_top_level_keys=mock_top_keys,
              stage_statuses=ancestor_statuses,
              deferred_status_stages=deferred_status_set,
          )
      ):
        print(
            f"  Post-condition '{pc_display}' -> references"
            " missing upstream/closed-schema attribute on a short-circuited"
            " branch (would FAIL at runtime)"
        )
        self.record_would_fail(stage_name)
        return False
      print(f"  Post-condition '{pc_display}' -> True")
      return True
    if references_unsimulated_top and (
        stage_name in self.unsimulated_stages or not references_mock
    ):
      if (
          self.workflow_proto.strict_expressions
          and _has_missing_upstream_output_attr(
              stage_proto.post_condition,
              post_view,
              skip_stages=skip_stages,
              closed_schema_keys_by_stage=self.closed_schema_keys_by_stage,
              check_all_top_level=check_all_top_level,
              subagent_stages=subagent_stages,
              mock_top_level_keys=mock_top_keys,
              stage_statuses=ancestor_statuses,
              deferred_status_stages=deferred_status_set,
          )
      ):
        print(
            f"  Post-condition '{pc_display}' -> references"
            " missing upstream/closed-schema attribute on a short-circuited"
            " branch (would FAIL at runtime)"
        )
        self.record_would_fail(stage_name)
        return False
      print(
          f"  Post-condition '{pc_display}' -> [DEFERRED TO"
          " RUNTIME (unsimulated stage(s) may set top-level payload)]"
      )
      self.deferred_stages.add(stage_name)
      return True
    if references_mock:
      if (
          self.workflow_proto.strict_expressions
          and _has_missing_upstream_output_attr(
              stage_proto.post_condition,
              post_view,
              skip_stages=skip_stages,
              closed_schema_keys_by_stage=self.closed_schema_keys_by_stage,
              check_all_top_level=check_all_top_level,
              subagent_stages=subagent_stages,
              mock_top_level_keys=mock_top_keys,
              stage_statuses=ancestor_statuses,
              deferred_status_stages=deferred_status_set,
          )
      ):
        print(
            f"  Post-condition '{pc_display}' -> references"
            " missing upstream/closed-schema attribute on a short-circuited"
            " branch (would FAIL at runtime)"
        )
        self.record_would_fail(stage_name)
        return False
      print(
          f"  Post-condition '{pc_display}' -> False on"
          " synthesized mock (checked at runtime)"
      )
      return True
    print(f"  Post-condition '{pc_display}' -> False (would FAIL at runtime)")
    self.record_would_fail(stage_name)
    return False

  def print_summary(
      self, ordered_stages: list[str], referenced_actions: set[str]
  ) -> Optional[state.LightflowRunFailedError]:
    """Prints the dry-run summary footer and returns any failure to raise."""
    ran = self.simulated_count + self.not_simulated_count
    parts = [
        f"{len(ordered_stages)} stages",
        (
            f"{ran} would run ({self.simulated_count} simulated,"
            f" {self.not_simulated_count} not simulated)"
        ),
        f"{self.gate_count} operator gate(s)",
    ]
    if self.subagent_count:
      parts.append(f"{self.subagent_count} subagent stage(s)")
    parts.extend([
        f"{len(self.deferred_stages)} deferred to runtime",
        f"{self.skipped_count} skipped",
    ])
    if self.would_fail_stages:
      parts.append(f"❌ {len(self.would_fail_stages)} would fail")
    print("Summary: " + " · ".join(parts))
    dry_fail: Optional[state.LightflowRunFailedError] = None
    if self.would_fail_stages:
      print(
          f"❌ Would fail at runtime: {', '.join(self.would_fail_stages)}. Fix"
          " the issue(s) above before starting."
      )
      dry_fail = state.LightflowRunFailedError(
          f"Dry run: {len(self.would_fail_stages)} stage(s) would fail at"
          f" runtime: {', '.join(self.would_fail_stages)}.",
          already_reported=True,
      )
    unused_actions = sorted(
        a.id
        for a in self.workflow_proto.actions
        if a.id not in referenced_actions
    )
    if unused_actions:
      print(
          f"ℹ️ Unused action id(s) in `actions:`: {', '.join(unused_actions)}"
      )
    if self.seed_keys:
      seed = json.dumps({k: "<value>" for k in self.seed_keys})
      needing: set[str] = set()
      for stages in self.seed_keys.values():
        needing.update(stages)
      needed_by = ", ".join(sorted(needing))
      if self.outputs_only:
        print(
            "💡 Seed these top-level --payload keys to trace the deferred"
            f" branches: --payload='{seed}'  (needed by: {needed_by})"
        )
      else:
        print(
            "💡 Seed these keys to trace the deferred branches (skip any that"
            f" an upstream stage sets at runtime): --payload='{seed}'  (needed"
            f" by: {needed_by})"
        )
    if self.deferred_stages and self.not_simulated_pairs:
      pairs = ", ".join(
          f"{stage} (action '{action_id}')"
          for stage, action_id in self.not_simulated_pairs
      )
      print(
          f"💡 Not simulated: {pairs}. Give those actions a `dry_run`"
          " parameter (return representative output when it is true) or set"
          " `dry_run_output` on the action so the stages deferred on their"
          " outputs can be traced."
      )
    return dry_fail


def _indent_multiline(text: str, prefix: str) -> str:
  """Indents continuation lines of multi-line text under a printed field."""
  return text.replace("\r\n", "\n").replace("\n", f"\n{prefix}")


def _loop_cont_guard_expr(
    spec: engine.LoopCollectorSpec,
    prev_iter: int,
) -> str:
  """Builds the canonical loop continuation guard `C_i` for `prev_iter`."""
  prev_barriers = [
      spec.expanded_stage_name(prev_iter, b) for b in spec.barrier_stage_names
  ]
  prev_all = [
      spec.expanded_stage_name(prev_iter, s) for s in spec.body_stage_names
  ]
  no_fail = " && ".join(f"!failed({b!r})" for b in prev_barriers)
  any_ok = " || ".join(f"succeeded({s!r})" for s in prev_all)
  prev_until = spec.until_for_iteration(prev_iter)
  return f"({no_fail}) && ({any_ok}) && !({prev_until})"


def _extract_conjoined_inner_run_if(
    run_if: str,
    spec: engine.LoopCollectorSpec,
    prev_iter: int,
) -> Optional[str]:
  """Extracts a conjoined inner `run_if` after `C_i` on iteration 2+ stages."""
  cont_guard = _loop_cont_guard_expr(spec, prev_iter)
  prefix = f"({cont_guard}) && ("
  if run_if == cont_guard:
    return None
  if run_if.startswith(prefix) and run_if.endswith(")"):
    return run_if[len(prefix) : -1]
  return None


def _flush_collapsed_loop(
    collapsed_loops: dict[str, dict[str, Any]], loop_name: str
) -> None:
  """Prints the compact summary line for collapsed middle loop iterations."""
  st = collapsed_loops.get(loop_name)
  if not st or st["flushed"] or not st["iters"]:
    return
  st["flushed"] = True
  lo = min(st["iters"])
  hi = max(st["iters"])
  span = f"iteration {lo}" if lo == hi else f"iterations {lo}..{hi}"
  parts = [f"{st['stages']} stage(s)"]
  if st["ran"]:
    parts.append(f"{st['ran']} traced")
  if st["skipped"]:
    parts.append(f"{st['skipped']} skipped")
  if st["deferred"]:
    parts.append(f"{st['deferred']} deferred")
  if st.get("warnings"):
    parts.append(f"{st['warnings']} diagnostic(s) (shown above)")
  if st["failed"]:
    parts.append(f"{st['failed']} would fail (shown above)")
  print(f"... [{loop_name}] {span} validated ({', '.join(parts)}) ...\n")


def _build_dry_run_loops_json(
    loop_meta: Any,
    ctx: _DryRunContext,
) -> Optional[list[dict[str, Any]]]:
  """Builds the optional `loops` list for `dry_run --json` when loops exist."""
  if not isinstance(loop_meta, engine.LoopMetadata) or not loop_meta.has_loops:
    return None
  latest_sim: dict[str, int] = {
      st.stage_name: st.status for st in ctx.sim_passport.stamps
  }
  loops_json: list[dict[str, Any]] = []
  for loop_name, spec in loop_meta.collectors.items():
    if loop_name in ctx.loop_summaries:
      entry = dict(ctx.loop_summaries[loop_name])
      if latest_sim.get(loop_name) == schema.StampStatus.FAILED:
        entry["status"] = "FAILED"
      loops_json.append(entry)
    else:
      st_val = latest_sim.get(loop_name)
      st_name = (
          schema.StampStatus.Name(st_val) if st_val is not None else "NOT_RUN"
      )
      completed_iters = 0
      for k in range(1, spec.max_iterations + 1):
        if any(
            latest_sim.get(s) == schema.StampStatus.COMPLETED
            for s in spec.stages_for_iteration(k)
        ):
          completed_iters += 1
      loops_json.append({
          "name": loop_name,
          "max_iterations": spec.max_iterations,
          "on_max_iterations": spec.on_max_iterations,
          "include_history": spec.include_history,
          "until": ctx.redact(spec.raw_until),
          "body_stages": list(spec.body_stage_names),
          "simulated_iterations_run": completed_iters,
          "converged": False,
          "status": st_name,
      })
  return loops_json


def _collect_referenced_actions(
    workflow_proto: schema.Lightflow,
) -> set[str]:
  """Collects every action_id referenced by any stage in `workflow_proto`."""
  referenced_actions: set[str] = set()
  for st in workflow_proto.stages:
    for action in (
        getattr(st, "python_action", None),
        getattr(st, "rollback_action", None),
        getattr(getattr(st, "polling_policy", None), "poll_tick_action", None),
    ):
      action_id = getattr(action, "action_id", "") if action else ""
      if action_id:
        referenced_actions.add(action_id)
  return referenced_actions


def run_dry_run(
    lightflow: str = "",
    payload: str | dict[str, Any] = "{}",
    log_id: str = "",
    *,
    payload_file: Optional[str] = None,
    workflow: Optional[str] = None,
    max_concurrency: Optional[int | str] = None,
    state_dir: Optional[str] = None,
    json_sink: Optional[dict[str, Any]] = None,
) -> None:
  """Traces the DAG without side effects and reports what would happen.

  Simulated outputs for `python_action` and `poll_tick_action` resolve in
  order: `--payload` `outputs.<stage>` seed > declarative `dry_run_output` >
  calling the action with `dry_run=True` (exceptions raised inside
  `dry_run=True` are surfaced verbatim, redacted); gates get a mock approval
  from their `json_schema`; missing concrete `subagent_action.context_files`
  emit non-fatal warnings while directories or control characters fail;
  conditions that depend on unsimulated upstream outputs, deferred upstream
  statuses, or unseeded `--payload` keys are marked
  `[DEFERRED TO RUNTIME ...]` and traced through; expressions that would
  error are marked `[WOULD FAIL]`. Ends with a `Summary:` line, a
  ready-to-paste `--payload` seed hint when applicable, and the stage →
  action pairs that lack `dry_run` support. Exit 0 when the manifest
  compiles and no stage would fail; exit 1 (after the full trace) when an
  expression would error at runtime. `--payload` may seed `outputs.<stage>`
  to trace past a stage that cannot be simulated.

  Args:
    lightflow: Path to the manifest.
    payload: Seed payload to exercise specific branches (inline JSON,
      `@file.json`, or `@-`).
    log_id: Optional; only used to render concrete `resume` commands.
    payload_file: Path to a JSON file with the seed payload.
    workflow: Deprecated alias for `lightflow`.
    max_concurrency: Optional override for the manifest's `max_concurrency`.
    state_dir: Explicit state root directory (overrides `$LIGHTFLOW_STATE_DIR`
      for safety checks and previewed resume commands).
    json_sink: Optional mutable dict populated with a structured redacted
      dry-run summary for `--json` CLI output.

  Raises:
    state.LightflowRunFailedError: At least one stage would fail at runtime
      (the trace is printed first; exit 1).
    engine.EngineError: The manifest does not compile.
    ValueError: The manifest path does not exist, the payload is invalid, or
      `max_concurrency` override is out of range.
  """
  parsed_mc = state._parse_bounded_int_flag(
      "--max_concurrency",
      max_concurrency,
      min_value=1,
      max_value=engine.MAX_CONCURRENCY_LIMIT,
  )
  norm_state_dir = state.validate_log_id_with_state_dir(log_id, state_dir)
  effective_payload = state._resolve_payload_input(payload, payload_file)
  resolved_lightflow = lightflow or workflow
  if not resolved_lightflow:
    raise ValueError("Missing required '--lightflow' manifest path.")
  workflow_path = state._require_manifest(
      resolved_lightflow, engine.resolve_lightflow_path
  )
  workflow_proto = engine.load_lightflow(workflow_path)

  # Unlike `start`, a dry run may seed `outputs.<stage>` to trace past a
  # stage that cannot be simulated (or a gate).
  initial_payload = state._parse_payload_arg(
      effective_payload, context_label="--payload", allow_outputs=True
  )
  current_payload = engine.normalize_struct_numbers(dict(initial_payload))
  initial_base = copy.deepcopy(current_payload)

  secret_scan_wf = workflow_proto
  if workflow_proto.secret_keys and any(
      st.HasField("repeat_until") and st.repeat_until
      for st in workflow_proto.stages
  ):
    try:
      secret_scan_wf, _ = engine.expand_loops(workflow_proto)
    except engine.EngineError:
      secret_scan_wf = workflow_proto
  static_secret_values = state.collect_static_secret_values(
      secret_scan_wf.stages, workflow_proto.secret_keys
  )

  print(f"=== DRY RUN: {workflow_proto.name} ===")
  shown = engine.redact_payload(
      current_payload,
      workflow_proto.secret_keys,
      extra_secret_values=static_secret_values,
  )
  print(f"Initial Payload: {json.dumps(shown, default=str)}\n")
  current_payload.setdefault("operator", state._current_operator())

  preview_log_id = str(log_id).strip() if log_id else "<log_id>"
  runner = engine.LightflowEngine(
      workflow_proto,
      lightflow_path=workflow_path,
      log_id=preview_log_id or "<log_id>",
  )
  runner.cli_state_dir = norm_state_dir
  # Populate state_dir (without creating any directory) so protected_paths
  # safety checks in dry_run match runtime state/dispatch overlap rules.
  dry_state_dir = ""
  if norm_state_dir is not None:
    dry_state_dir = state.PassportManager(
        str(log_id).strip()
        if (log_id and str(log_id).strip())
        else "dry_run_probe",
        state_root=norm_state_dir,
    ).resolved_path
  else:
    raw_id = str(log_id).strip() if log_id else ""
    expanded_id = os.path.expanduser(raw_id) if raw_id else ""
    is_explicit_path = bool(raw_id) and (
        raw_id.startswith("/")
        or raw_id.startswith("~")
        or os.path.isabs(expanded_id)
    )
    if is_explicit_path:
      dry_state_dir = state.PassportManager(raw_id).resolved_path
    else:
      default_root = state.default_state_root()
      state._validate_state_root_safety(default_root)
      if raw_id:
        try:
          dry_state_dir = state.PassportManager(raw_id).resolved_path
        except ValueError as ve:
          if not str(ve).startswith("Invalid workflow_id"):
            raise
          dry_state_dir = ""
      if not dry_state_dir:
        dry_state_dir = os.path.join(
            default_root, "lightflow_state___dry_run__"
        )
  runner.state_dir = dry_state_dir
  dry_forbidden_roots = runner._protected_forbidden_roots()
  dry_base_dir = runner._manifest_base_dir()
  try:
    ordered_stages = runner.compile()
  except Exception as e:
    raise engine.EngineError(f"Compilation Error: {e}") from e
  active_workflow = (
      runner.workflow
      if isinstance(runner.workflow, schema.Lightflow)
      else workflow_proto
  )
  raw_static = getattr(runner, "_static_secret_values", None)
  if isinstance(raw_static, (list, tuple)):
    static_secret_values = list(raw_static)
  manifest_mc = engine.effective_max_concurrency(active_workflow)
  mc = engine.effective_max_concurrency(active_workflow, parsed_mc)
  outputs_only = manifest_mc > 1

  if outputs_only:
    override_note = (
        f" (overriding manifest max_concurrency={manifest_mc})"
        if parsed_mc is not None and mc != manifest_mc
        else ""
    )
    print(
        f"Concurrency: max_concurrency={mc}{override_note}"
        " (outputs-only mode: stage outputs live under"
        " payload.outputs.<stage>)\n"
    )
  ctx = _DryRunContext(
      runner=runner,
      workflow_proto=active_workflow,
      current_payload=current_payload,
      initial_base=initial_base,
      outputs_only=outputs_only,
      static_secret_values=static_secret_values,
  )
  ctx.record_secrets(initial_base)
  effect_lines = [
      ctx.redact(line)
      for line in _format_declared_effects_lines(
          runner, ordered_stages, include_kind=True
      )
  ]
  if effect_lines:
    print("Declared Effects Summary:")
    for line in effect_lines:
      print(line)
    print()
  print("Simulated Execution Trace:")
  referenced_actions = _collect_referenced_actions(active_workflow)
  raw_loop_meta = getattr(runner, "loop_metadata", None)
  if isinstance(raw_loop_meta, engine.LoopMetadata) and raw_loop_meta.has_loops:
    loop_meta = raw_loop_meta
  else:
    loop_meta = None
  if active_workflow.protected_paths and not runner.subagent_stage_names():
    print(
        "⚠️ Warning: top-level protected_paths only applies to subagent_action"
        " stages (this workflow has none); move them to stage-level"
        " protected_paths to protect python_action/polling_policy stages.\n"
    )
    for raw_prot in active_workflow.protected_paths:
      try:
        engine.integrity.resolve_protected_path(
            raw_prot,
            base_dir=dry_base_dir,
            forbidden_roots=dry_forbidden_roots,
        )
      except engine.EngineError as pe:
        shown_pe = ctx.redact(str(pe))
        print(f"Protected path check failed: {shown_pe}\n")
        err_msg = (
            f"Dry run failed: top-level protected_paths invalid ({shown_pe})."
        )
        if json_sink is not None:
          early_json: dict[str, Any] = {
              "lightflow": workflow_proto.name,
              "log_id": (str(log_id).strip() or None) if log_id else None,
              "state_dir": norm_state_dir,
              "state": "FAILED",
              "summary": {
                  "stages_total": len(ordered_stages),
                  "simulated": 0,
                  "not_simulated": 0,
                  "gates": 0,
                  "subagents": 0,
                  "deferred": 0,
                  "skipped": 0,
                  "would_fail": 0,
              },
              "would_fail_stages": [],
              "deferred_stages": [],
              "seed_keys": {},
              "effects": [
                  line.strip().removeprefix("- ") for line in effect_lines
              ],
              "error": err_msg,
          }
          early_loops = _build_dry_run_loops_json(loop_meta, ctx)
          if early_loops is not None:
            early_json["loops"] = early_loops
          json_sink.clear()
          json_sink.update(early_json)
        raise state.LightflowRunFailedError(
            err_msg,
            already_reported=True,
        ) from None

  seen_loops: set[str] = set()
  collapsed_loops: dict[str, dict[str, Any]] = {}

  def _trace_stage(stage_name: str, stage_proto: schema.Stage) -> None:
    print(f"Stage: {stage_name}")
    if stage_proto.description:
      print(f"  Description: {ctx.redact(stage_proto.description)}")
    if stage_proto.run_after:
      print(f"  Depends On: {', '.join(stage_proto.run_after)}")
    if (
        isinstance(stage_proto, schema.Stage)
        and stage_proto.HasField("timeout_seconds")
        and stage_proto.timeout_seconds is not None
    ):
      if stage_proto.timeout_seconds > 0:
        print(f"  Timeout: {stage_proto.timeout_seconds}s")
      else:
        print("  Timeout: disabled (timeout_seconds: 0)")
    _print_stage_policies(stage_proto, active_workflow, redact_fn=ctx.redact)

    if stage_proto.run_after:
      trigger_res = runner.evaluate_trigger_rule(stage_proto, ctx.sim_passport)
      if (
          isinstance(trigger_res, tuple)
          and len(trigger_res) == 3
          and not trigger_res[0]
      ):
        _, target_status, reason = trigger_res
        print(f"  Trigger Rule: {reason}")
        if (
            target_status == schema.StampStatus.SKIPPED
            and len(stage_proto.run_after) > 1
        ):
          sim_latest = {
              st.stage_name: st.status for st in ctx.sim_passport.stamps
          }
          all_parents_skipped = all(
              sim_latest.get(p) == schema.StampStatus.SKIPPED
              for p in stage_proto.run_after
          )
          if not all_parents_skipped:
            if loop_meta is not None and loop_meta.is_loop_internal(stage_name):
              target_label = loop_meta.stage_to_loop[stage_name][2]
            else:
              target_label = stage_name
            print(
                "  💡 If this stage is meant to converge after complementary"
                " run_if branches, set `trigger_rule: NONE_FAILED` on"
                f" '{target_label}' (ALL_SUCCESS skips it when any branch was"
                " skipped; ALL_DONE would also run it after a failure)."
            )
        print("  Status: [SKIPPED]\n")
        ctx.skipped_count += 1
        sim_stamp = ctx.sim_passport.stamps.add()
        sim_stamp.stage_name = stage_name
        sim_stamp.status = target_status
        return

    stage_input = runner.stage_payload_view(ctx.current_payload, stage_name)
    until_guard_status = ctx.check_loop_until_guard(stage_name, stage_input)
    if until_guard_status == "failed":
      return
    should_run = True
    would_fail = False
    if stage_proto.run_if:
      if until_guard_status == "deferred":
        inner_run_if: Optional[str] = None
        if loop_meta is not None:
          g_info = loop_meta.until_guard_for_stage(stage_name)
          if g_info is not None:
            g_spec = loop_meta.get_collector(g_info[0])
            if g_spec is not None:
              inner_run_if = _extract_conjoined_inner_run_if(
                  stage_proto.run_if, g_spec, g_info[1]
              )
        if inner_run_if:
          inner_res = ctx.inspect_expr(stage_name, inner_run_if, stage_input)
          ancestors = runner.get_ancestors(stage_name)
          isolated_stages = ctx._isolated_stage_names()
          top_keys_touched = inner_res.all_top_refs or inner_res.top_refs
          has_open_mock_anc = not ctx.outputs_only and any(
              u in ctx.mocked_stages
              and u not in isolated_stages
              and u not in ctx.closed_schema_keys_by_stage
              for u in ancestors
          )
          refs_mock = (
              any(r in ctx.mocked_stages for r in inner_res.output_refs)
              or (
                  not ctx.outputs_only
                  and any(
                      k in ctx.mock_top_level_keys for k in top_keys_touched
                  )
              )
              or (has_open_mock_anc and bool(top_keys_touched))
          )
          skip_set = frozenset(ctx.mocked_stages | ctx.unsimulated_stages)
          chk_top = ctx.outputs_only or not has_open_mock_anc
          anc_statuses = runner.ancestor_stage_statuses(
              ctx.sim_passport, stage_name
          )
          def_statuses = frozenset(ctx.deferred_status_stages)
          mock_tops = frozenset(ctx.mock_top_level_keys)
          if inner_res.kind == "failed":
            if (
                refs_mock
                and inner_res.is_missing_or_null
                and not _has_missing_upstream_output_attr(
                    inner_run_if,
                    stage_input,
                    skip_stages=skip_set,
                    closed_schema_keys_by_stage=ctx.closed_schema_keys_by_stage,
                    check_all_top_level=chk_top,
                    subagent_stages=isolated_stages,
                    mock_top_level_keys=mock_tops,
                    stage_statuses=anc_statuses,
                    deferred_status_stages=def_statuses,
                )
            ):
              print(
                  f"  Condition '{ctx.redact(inner_run_if)}' -> [DEFERRED TO"
                  f" RUNTIME (synthesized mock: {inner_res.detail})]"
              )
              ctx.deferred_stages.add(stage_name)
              ctx.deferred_status_stages.add(stage_name)
              should_run = True
            else:
              print(f"  Condition evaluation failed: {inner_res.detail}")
              would_fail = True
          elif inner_res.kind == "deferred":
            if (
                active_workflow.strict_expressions
                and _has_missing_upstream_output_attr(
                    inner_run_if,
                    stage_input,
                    skip_stages=skip_set,
                    closed_schema_keys_by_stage=ctx.closed_schema_keys_by_stage,
                    check_all_top_level=False,
                    subagent_stages=isolated_stages,
                    mock_top_level_keys=mock_tops,
                    stage_statuses=anc_statuses,
                    deferred_status_stages=def_statuses,
                )
            ):
              print(
                  f"  Condition '{ctx.redact(inner_run_if)}' -> references"
                  " missing upstream/closed-schema attribute on a live branch"
                  " (would FAIL at runtime)"
              )
              would_fail = True
            else:
              print(
                  f"  Condition '{ctx.redact(inner_run_if)}' -> [DEFERRED TO"
                  f" RUNTIME ({inner_res.detail})]"
              )
              ctx.deferred_stages.add(stage_name)
              ctx.deferred_status_stages.add(stage_name)
              should_run = True
          elif (
              active_workflow.strict_expressions
              and refs_mock
              and _has_missing_upstream_output_attr(
                  inner_run_if,
                  stage_input,
                  skip_stages=skip_set,
                  closed_schema_keys_by_stage=ctx.closed_schema_keys_by_stage,
                  check_all_top_level=chk_top,
                  subagent_stages=isolated_stages,
                  mock_top_level_keys=mock_tops,
                  stage_statuses=anc_statuses,
                  deferred_status_stages=def_statuses,
              )
          ):
            print(
                f"  Condition '{ctx.redact(inner_run_if)}' -> references"
                " missing upstream/closed-schema attribute on a"
                " short-circuited branch (would FAIL at runtime)"
            )
            would_fail = True
          else:
            should_run = bool(inner_res.value)
            if should_run:
              print(
                  f"  Condition '{ctx.redact(inner_run_if)}' -> True"
                  " (loop until deferred to runtime)"
              )
              ctx.deferred_stages.add(stage_name)
              ctx.deferred_status_stages.add(stage_name)
            else:
              print(f"  Condition '{ctx.redact(inner_run_if)}' -> False")
        else:
          print(
              f"  Condition '{ctx.redact(stage_proto.run_if)}' -> [DEFERRED TO"
              " RUNTIME (loop until deferred)]"
          )
          ctx.deferred_stages.add(stage_name)
          ctx.deferred_status_stages.add(stage_name)
          should_run = True
      else:
        run_res = ctx.inspect_expr(stage_name, stage_proto.run_if, stage_input)
        if run_res.kind == "failed":
          print(f"  Condition evaluation failed: {run_res.detail}")
          would_fail = True
        elif run_res.kind == "deferred":
          print(
              f"  Condition '{ctx.redact(stage_proto.run_if)}' -> [DEFERRED TO"
              f" RUNTIME ({run_res.detail})]"
          )
          ctx.deferred_stages.add(stage_name)
          ctx.deferred_status_stages.add(stage_name)
          should_run = True
        else:
          should_run = bool(run_res.value)
          print(
              f"  Condition '{ctx.redact(stage_proto.run_if)}' -> {should_run}"
          )

    if would_fail:
      # At runtime this stage is stamped FAILED, not SKIPPED: say so, and
      # keep tracing so downstream collateral is visible too.
      ctx.record_would_fail(stage_name)
      return

    if not should_run:
      ctx.deferred_stages.discard(stage_name)
      ctx.deferred_status_stages.discard(stage_name)
      print("  Status: [SKIPPED]\n")
      ctx.skipped_count += 1
      sim_stamp = ctx.sim_passport.stamps.add()
      sim_stamp.stage_name = stage_name
      sim_stamp.status = schema.StampStatus.SKIPPED
      return

    if (
        stage_proto.run_after
        and state._trigger_rule_name(stage_proto) == "ALL_SUCCESS"
        and any(p in ctx.deferred_status_stages for p in stage_proto.run_after)
    ):
      ctx.deferred_status_stages.add(stage_name)

    stage_protected = engine.effective_stage_protected_paths(
        active_workflow, stage_proto
    )
    if stage_protected:
      prot_err = ""
      for raw_prot in stage_protected:
        try:
          engine.integrity.resolve_protected_path(
              raw_prot,
              base_dir=dry_base_dir,
              forbidden_roots=dry_forbidden_roots,
          )
        except engine.EngineError as pe:
          prot_err = str(pe)
          break
      if prot_err:
        print(f"  Protected path check failed: {ctx.redact(prot_err)}")
        ctx.record_would_fail(stage_name, mark_unsimulated=True)
        return

    is_polling = stage_proto.HasField("polling_policy") and bool(
        stage_proto.polling_policy
    )
    pre_stage_payload = (
        copy.deepcopy(ctx.current_payload)
        if stage_proto.post_condition and not is_polling
        else None
    )
    pre_mock_top_keys = (
        set(ctx.mock_top_level_keys)
        if stage_proto.post_condition and not is_polling
        else None
    )
    uses_mock = False
    if is_polling or (
        stage_proto.HasField("python_action") and stage_proto.python_action
    ):
      if not ctx.trace_python_or_poll_stage(
          stage_name, stage_proto, stage_input
      ):
        return
    elif (
        stage_proto.HasField("operator_action") and stage_proto.operator_action
    ):
      if not ctx.trace_operator_stage(
          stage_name, stage_proto.operator_action, stage_input
      ):
        return
      uses_mock = stage_name not in ctx.seeded_mock_stages
      if uses_mock:
        closed_keys = _closed_schema_self_keys(stage_proto)
        if closed_keys is not None:
          ctx.closed_schema_keys_by_stage[stage_name] = closed_keys
    elif (
        stage_proto.HasField("subagent_action") and stage_proto.subagent_action
    ):
      if not ctx.trace_subagent_stage(
          stage_name, stage_proto.subagent_action, stage_input
      ):
        return
      uses_mock = stage_name not in ctx.seeded_mock_stages
      if uses_mock:
        closed_keys = _closed_schema_self_keys(stage_proto)
        if closed_keys is not None:
          ctx.closed_schema_keys_by_stage[stage_name] = closed_keys
    elif isinstance(
        runner.is_loop_collector(stage_name), bool
    ) and runner.is_loop_collector(stage_name):
      ok, uses_mock = ctx.trace_loop_collector_stage(stage_name)
      if not ok:
        return
      if uses_mock and loop_meta is not None:
        col_spec = loop_meta.get_collector(stage_name)
        if col_spec is not None:
          col_keys = {"iterations_run", "max_iterations", "converged", "last"}
          if col_spec.include_history:
            col_keys.add("history")
          ctx.closed_schema_keys_by_stage[stage_name] = frozenset(col_keys)
    ctx.record_secrets(ctx.current_payload)

    if not ctx.trace_stage_post_condition(
        stage_name, stage_proto, uses_synthesized_mock=uses_mock
    ):
      if pre_stage_payload is not None:
        ctx.current_payload = pre_stage_payload
      if pre_mock_top_keys is not None:
        ctx.mock_top_level_keys = pre_mock_top_keys
      ctx.mocked_stages.discard(stage_name)
      ctx.seeded_mock_stages.discard(stage_name)
      ctx.closed_schema_keys_by_stage.pop(stage_name, None)
      return

    sim_stamp = ctx.sim_passport.stamps.add()
    sim_stamp.stage_name = stage_name
    sim_stamp.status = schema.StampStatus.COMPLETED
    print()

  for stage_name in ordered_stages:
    stage_proto = runner.get_stage(stage_name)
    if not stage_proto:
      continue

    loop_info = (
        loop_meta.stage_to_loop.get(stage_name)
        if loop_meta is not None
        else None
    )
    loop_spec = (
        loop_meta.get_collector(loop_info[0])
        if loop_meta is not None and loop_info is not None
        else None
    )
    if (
        loop_info is not None
        and loop_spec is not None
        and loop_info[0] not in seen_loops
    ):
      seen_loops.add(loop_info[0])
      print(
          f"=== Loop: {loop_spec.loop_name}"
          f" (max_iterations={loop_spec.max_iterations},"
          f" on_max_iterations={loop_spec.on_max_iterations},"
          f" until: {ctx.redact(loop_spec.raw_until)}) ==="
      )

    if loop_meta is not None and loop_meta.is_collector(stage_name):
      _flush_collapsed_loop(collapsed_loops, stage_name)
    elif (
        loop_info is not None
        and loop_spec is not None
        and loop_info[1] == loop_spec.max_iterations
    ):
      _flush_collapsed_loop(collapsed_loops, loop_info[0])

    is_collapsed_middle = (
        loop_info is not None
        and loop_spec is not None
        and 3 <= loop_info[1] <= loop_spec.max_iterations - 1
    )
    if is_collapsed_middle:
      assert loop_info is not None
      col_loop_name, col_iter_idx, _ = loop_info
      pre_fail = len(ctx.would_fail_stages)
      pre_skip = ctx.skipped_count
      pre_not_sim = ctx.not_simulated_count
      buf = io.StringIO()
      try:
        with contextlib.redirect_stdout(buf):
          _trace_stage(stage_name, stage_proto)
      except Exception:
        captured = buf.getvalue()
        if captured:
          print(captured, end="")
        raise
      col_st = collapsed_loops.setdefault(
          col_loop_name,
          {
              "iters": set(),
              "stages": 0,
              "ran": 0,
              "skipped": 0,
              "deferred": 0,
              "warnings": 0,
              "failed": 0,
              "flushed": False,
          },
      )
      col_st["iters"].add(col_iter_idx)
      col_st["stages"] += 1
      captured = buf.getvalue()
      sim_raised = ctx.not_simulated_count > pre_not_sim and bool(
          getattr(runner, "last_dry_run_error", "")
      )
      has_diag_warning = (
          "⚠️ Context file not found" in captured
          or "⚠️ Overwrites top-level" in captured
      )
      if len(ctx.would_fail_stages) > pre_fail:
        col_st["failed"] += 1
        print(captured, end="")
      elif sim_raised or has_diag_warning:
        col_st["warnings"] += 1
        print(captured, end="")
        if not sim_raised:
          if ctx.skipped_count > pre_skip:
            col_st["skipped"] += 1
          else:
            col_st["ran"] += 1
      elif ctx.skipped_count > pre_skip:
        col_st["skipped"] += 1
      else:
        col_st["ran"] += 1
      if stage_name in ctx.deferred_stages:
        col_st["deferred"] += 1
    else:
      _trace_stage(stage_name, stage_proto)

  for pending_loop in list(collapsed_loops):
    _flush_collapsed_loop(collapsed_loops, pending_loop)

  dry_fail = ctx.print_summary(ordered_stages, referenced_actions)
  if json_sink is not None:
    final_json: dict[str, Any] = {
        "lightflow": workflow_proto.name,
        "log_id": (str(log_id).strip() or None) if log_id else None,
        "state_dir": norm_state_dir,
        "state": "FAILED" if dry_fail is not None else "OK",
        "summary": {
            "stages_total": len(ordered_stages),
            "simulated": ctx.simulated_count,
            "not_simulated": ctx.not_simulated_count,
            "gates": ctx.gate_count,
            "subagents": ctx.subagent_count,
            "deferred": len(ctx.deferred_stages),
            "skipped": ctx.skipped_count,
            "would_fail": len(ctx.would_fail_stages),
        },
        "would_fail_stages": list(ctx.would_fail_stages),
        "deferred_stages": sorted(ctx.deferred_stages),
        "seed_keys": {k: sorted(v) for k, v in ctx.seed_keys.items()},
        "effects": [line.strip().removeprefix("- ") for line in effect_lines],
        "error": str(dry_fail) if dry_fail is not None else None,
    }
    final_loops = _build_dry_run_loops_json(loop_meta, ctx)
    if final_loops is not None:
      final_json["loops"] = final_loops
    json_sink.clear()
    json_sink.update(final_json)
  if dry_fail is not None:
    raise dry_fail
