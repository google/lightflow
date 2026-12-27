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

"""Color-coded Mermaid DAG diagram generation for Lightflow manifests and runs."""

from __future__ import annotations

from collections.abc import Callable
import html
import re
from typing import Optional

# pylint: disable=g-import-not-at-top,g-bad-import-order
try:
  from . import engine
  from . import schema
except ImportError:
  from lightflow import engine  # pyrefly: ignore[missing-import]
  from lightflow import schema  # pyrefly: ignore[missing-import]
# pylint: enable=g-import-not-at-top,g-bad-import-order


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
      stage_statuses[stamp.stage_name] = engine.effective_status_name(stamp)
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
      rb_outcome = engine.rollback_outcome(msg)
      if rb_outcome == "rolled_back":
        rollback_suffix = " [rolled back]"
      elif rb_outcome == "failed":
        rollback_suffix = " [rollback failed]"
      elif rb_outcome == "skipped":
        rollback_suffix = " [rollback skipped]"

    is_loop_node = (stage.HasField("repeat_until") and stage.repeat_until) or (
        loop_metadata is not None and loop_metadata.is_collector(name)
    )
    poll_policy = (
        stage.polling_policy if stage.HasField("polling_policy") else None
    )
    if stage.HasField("python_action") and stage.python_action:
      poll_tag = ", polling_policy" if poll_policy is not None else ""
      node_str = (
          f'{indent}{node_id}["{desc} (python_action:'
          f' {stage.python_action.action_id}{poll_tag}){rollback_suffix}"]'
      )
    elif poll_policy is not None:
      tick_action = (
          poll_policy.poll_tick_action
          if poll_policy.HasField("poll_tick_action")
          else None
      )
      tick_act = tick_action.action_id if tick_action is not None else ""
      poll_label = (
          f"polling_policy: {tick_act}" if tick_act else "polling_policy"
      )
      node_str = f'{indent}{node_id}["{desc} ({poll_label}){rollback_suffix}"]'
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
    display_cond, is_entry_compact, _ = (
        loop_metadata.compact_run_if(stage.name, stage.run_if)
        if loop_metadata is not None
        else (stage.run_if, False, None)
    )
    compact_loop_info: Optional[tuple[str, int]] = None
    if is_entry_compact and loop_metadata is not None:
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
