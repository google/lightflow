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

import copy
import dataclasses
import html
import json
import re
from typing import Any, Literal, Optional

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
) -> str:
  """Generates a color-coded Mermaid diagram representing the workflow DAG."""
  stage_statuses = {}
  stage_messages = {}
  if passport is not None:
    for stamp in passport.stamps:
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

  for stage in workflow.stages:
    name = stage.name
    node_id = node_ids[name]
    desc = html.escape(stage.description or name).replace('"', '\\"')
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

    if stage.HasField("python_action") and stage.python_action:
      node_str = (
          f'  {node_id}["{desc} (python_action:'
          f' {stage.python_action.action_id}){rollback_suffix}"]'
      )
    elif stage.HasField("operator_action"):
      node_str = f'  {node_id}{{"{desc} (operator_action){rollback_suffix}"}}'
    elif stage.HasField("subagent_action") and stage.subagent_action:
      toolset = engine.effective_subagent_toolset(stage.subagent_action)
      node_str = (
          f'  {node_id}(["{desc} (subagent_action: {toolset})'
          f'{rollback_suffix}"])'
      )
    else:
      node_str = f'  {node_id}["{desc}{rollback_suffix}"]'
    lines.append(node_str)

    if passport is None:
      if stage.HasField("operator_action"):
        lines.append(
            f"  style {node_id} fill:#fff3cd,stroke:#ffc107,stroke-width:2px"
        )
      elif stage.HasField("subagent_action"):
        lines.append(
            f"  style {node_id} fill:#ede9fe,stroke:#6d28d9,stroke-width:2px"
        )
      else:
        lines.append(
            f"  style {node_id} fill:#e2f0d9,stroke:#385723,stroke-width:1px"
        )
      continue

    if status == "COMPLETED":
      lines.append(
          f"  style {node_id} fill:#e2f0d9,stroke:#385723,stroke-width:2px"
      )
    elif status in ("SKIPPED", "BLOCKED"):
      lines.append(
          f"  style {node_id}"
          " fill:#f2f2f2,stroke:#7f7f7f,stroke-width:1px,stroke-dasharray: 5 5"
      )
    elif status in ("FAILED", "REJECTED"):
      lines.append(
          f"  style {node_id} fill:#f8cbad,stroke:#c00000,stroke-width:2px"
      )
    elif status == "DISPATCHED":
      lines.append(
          f"  style {node_id} fill:#ede9fe,stroke:#7c3aed,stroke-width:2px"
      )
    elif status in ("PAUSED", "WAITING"):
      lines.append(
          f"  style {node_id} fill:#fff3cd,stroke:#ffc107,stroke-width:2px"
      )
    else:
      lines.append(
          f"  style {node_id} fill:#ffffff,stroke:#bfbfbf,stroke-width:1px"
      )

  for stage in workflow.stages:
    node_id = node_ids[stage.name]
    for parent in stage.run_after:
      parent_id = node_ids.get(parent, re.sub(r"[^a-zA-Z0-9_]", "_", parent))
      if stage.run_if:
        sanitized_cond = stage.run_if.replace('"', "'")
        lines.append(f'  {parent_id} -. "if: {sanitized_cond}" .-> {node_id}')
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


def _print_stage_policies(stage_proto: Any) -> None:
  """Prints retry/rollback/polling/trigger settings in the dry-run trace."""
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
  would_fail_stages: list[str] = dataclasses.field(default_factory=list)
  not_simulated_pairs: list[tuple[str, str]] = dataclasses.field(
      default_factory=list
  )
  seed_keys: dict[str, list[str]] = dataclasses.field(default_factory=dict)
  sim_passport: schema.Passport = dataclasses.field(
      default_factory=schema.Passport
  )
  unsimulated_stages: set[str] = dataclasses.field(default_factory=set)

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
    top_refs: list[str] = []
    if isinstance(expr, str):
      try:
        expr_ast = engine.parse_expression(expr)
        output_refs = engine.extract_payload_output_stage_refs(expr_ast)
        top_refs = engine.extract_top_level_payload_refs(expr_ast)
      # Malformed expressions fall through so evaluate_cel reports the real
      # parse/eval failure cleanly in the dry-run trace below.
      except Exception:  # pylint: disable=broad-exception-caught
        output_refs = []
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
      # Subagent outputs stay isolated under `payload.outputs.<stage>` even in
      # sequential mode; let strict evaluation surface the runtime hint instead
      # of falsely deferring as a `--payload` seed.
      subagent_stages = self.runner.subagent_stage_names()
      if subagent_stages:
        missing_seed = [
            k
            for k in missing_seed
            if not any(
                st in subagent_stages
                for st in engine.find_output_locations(snap, k)
            )
        ]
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
        upstream = sorted(
            u
            for u in self.unsimulated_stages
            if (include_self_unsim and u == stage_name) or u in ancestors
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
      val = engine.evaluate_cel(
          expr,
          snap,
          strict=bool(self.workflow_proto.strict_expressions),
      )
      return _DryRunExprResult(kind="ok", value=val)
    # User-authored CEL can raise varied runtime errors (TypeError, KeyError,
    # ZeroDivisionError, MissingFieldError); defer or report cleanly instead of
    # aborting dry-run.
    except Exception as e:  # pylint: disable=broad-exception-caught
      ancestors = self.runner.get_ancestors(stage_name)
      has_unsimulated = not self.outputs_only and (
          (include_self_unsim and stage_name in self.unsimulated_stages)
          or any(u in ancestors for u in self.unsimulated_stages)
      )
      shown_err = engine.redact_text(
          str(e), self.current_payload, self.workflow_proto.secret_keys
      )
      if _is_deferrable_dry_run_eval_error(e, output_refs, has_unsimulated):
        return _DryRunExprResult(kind="deferred", detail=shown_err)
      return _DryRunExprResult(kind="failed", detail=shown_err)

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
      print(f"    Static Args: {static_args}")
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
      shown_msg = engine.redact_text(
          sim_msg, self.current_payload, self.workflow_proto.secret_keys
      )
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
      self.unsimulated_stages.add(stage_name)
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
    if poll_policy.waiting_instructions:
      wait_res = self.inspect_expr(
          stage_name,
          poll_policy.waiting_instructions,
          wait_input,
          include_self_unsim=True,
      )
      if wait_res.kind == "failed":
        print(f"    Waiting Instructions eval failed: {wait_res.detail}")
        print(
            "    ❌ At runtime this polling stage would FAIL when"
            " evaluating waiting_instructions."
        )
        poll_failed = True
      elif wait_res.kind == "deferred":
        print(
            "    Waiting Instructions: [DEFERRED TO RUNTIME"
            f" ({wait_res.detail})]"
        )
        self.deferred_stages.add(stage_name)
      else:
        shown_wait = engine.redact_text(
            str(wait_res.value),
            self.current_payload,
            self.workflow_proto.secret_keys,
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
    instr_res = self.inspect_expr(
        stage_name, operator_action.instructions, stage_input
    )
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
      shown_instr = engine.redact_text(
          str(instr_res.value),
          self.current_payload,
          self.workflow_proto.secret_keys,
      )
      print(f"    Instructions: {shown_instr}")
    if instr_failed:
      self.record_would_fail(stage_name, mark_unsimulated=True)
      return False
    if self.outputs_only:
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
    self.record_mock_stage_output(stage_name, mock_gate)
    return True

  def _trace_subagent_context_files(
      self,
      stage_name: str,
      subagent_action: schema.SubagentAction,
      safe_input: dict[str, Any],
      toolset: str,
  ) -> bool:
    """Traces `subagent_action.context_files`. Returns False on fail."""
    file_lines: list[str] = []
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
        file_lines.append(
            engine.redact_text(
                file_res.value,
                self.current_payload,
                self.workflow_proto.secret_keys,
            )
        )
      elif isinstance(file_res.value, (list, tuple)):
        for item in file_res.value:
          if not isinstance(item, str) or not item.strip():
            print(
                f"    ❌ context_files[{idx}] contains an empty or non-string"
                f" path ({item!r}); would FAIL at runtime."
            )
            return False
          file_lines.append(
              engine.redact_text(
                  item, self.current_payload, self.workflow_proto.secret_keys
              )
          )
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
    return True

  def trace_subagent_stage(
      self,
      stage_name: str,
      subagent_action: schema.SubagentAction,
      stage_input: dict[str, Any],
  ) -> bool:
    """Traces a `subagent_action` stage. Returns False on fail."""
    safe_input = engine.redact_payload(
        stage_input, self.workflow_proto.secret_keys
    )
    subagent_failed = False
    prompt_res = self.inspect_expr(
        stage_name, subagent_action.prompt, safe_input
    )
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
      shown_prompt = engine.redact_text(
          prompt_res.value,
          self.current_payload,
          self.workflow_proto.secret_keys,
      )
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
    if subagent_action.role:
      meta_parts.append(f"role={subagent_action.role}")
    if subagent_action.inherit_context:
      meta_parts.append("inherit_context=true")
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
          " parameter (return representative output when it is true) so the"
          " stages deferred on their outputs can be traced."
      )
    return dry_fail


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
) -> None:
  """Traces the DAG without side effects and reports what would happen.

  Actions whose callable accepts a `dry_run` parameter are called with
  `dry_run=True` and their output drives downstream conditions; gates get
  a mock approval from their `json_schema`; conditions that depend on
  unsimulated upstream outputs or unseeded `--payload` keys are marked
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

  print(f"=== DRY RUN: {workflow_proto.name} ===")
  shown = engine.redact_payload(current_payload, workflow_proto.secret_keys)
  print(f"Initial Payload: {json.dumps(shown, default=str)}\n")
  current_payload.setdefault("operator", state._current_operator())

  preview_log_id = str(log_id).strip() if log_id else "<log_id>"
  runner = engine.LightflowEngine(
      workflow_proto,
      lightflow_path=workflow_path,
      log_id=preview_log_id or "<log_id>",
  )
  try:
    ordered_stages = runner.compile()
  except Exception as e:
    raise engine.EngineError(f"Compilation Error: {e}") from e
  manifest_mc = engine.effective_max_concurrency(workflow_proto)
  mc = engine.effective_max_concurrency(workflow_proto, parsed_mc)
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
  print("Simulated Execution Trace:")
  referenced_actions = _collect_referenced_actions(workflow_proto)
  ctx = _DryRunContext(
      runner=runner,
      workflow_proto=workflow_proto,
      current_payload=current_payload,
      initial_base=initial_base,
      outputs_only=outputs_only,
  )

  for stage_name in ordered_stages:
    stage_proto = runner.get_stage(stage_name)
    if not stage_proto:
      continue

    print(f"Stage: {stage_name}")
    if stage_proto.description:
      print(f"  Description: {stage_proto.description}")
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
    _print_stage_policies(stage_proto)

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
          print(
              "  💡 If this stage is meant to converge after complementary"
              " run_if branches, set `trigger_rule: NONE_FAILED` on"
              f" '{stage_name}' (ALL_SUCCESS skips it when any branch was"
              " skipped; ALL_DONE would also run it after a failure)."
          )
        print("  Status: [SKIPPED]\n")
        ctx.skipped_count += 1
        sim_stamp = ctx.sim_passport.stamps.add()
        sim_stamp.stage_name = stage_name
        sim_stamp.status = target_status
        continue

    stage_input = runner.stage_payload_view(ctx.current_payload, stage_name)
    should_run = True
    would_fail = False
    if stage_proto.run_if:
      run_res = ctx.inspect_expr(stage_name, stage_proto.run_if, stage_input)
      if run_res.kind == "failed":
        print(f"  Condition evaluation failed: {run_res.detail}")
        would_fail = True
      elif run_res.kind == "deferred":
        print(
            f"  Condition '{stage_proto.run_if}' -> [DEFERRED TO RUNTIME"
            f" ({run_res.detail})]"
        )
        ctx.deferred_stages.add(stage_name)
        should_run = True
      else:
        should_run = run_res.value
        print(f"  Condition '{stage_proto.run_if}' -> {should_run}")

    if would_fail:
      # At runtime this stage is stamped FAILED, not SKIPPED: say so, and
      # keep tracing so downstream collateral is visible too.
      ctx.record_would_fail(stage_name)
      continue

    if not should_run:
      print("  Status: [SKIPPED]\n")
      ctx.skipped_count += 1
      sim_stamp = ctx.sim_passport.stamps.add()
      sim_stamp.stage_name = stage_name
      sim_stamp.status = schema.StampStatus.SKIPPED
      continue

    if (
        stage_proto.HasField("polling_policy") and stage_proto.polling_policy
    ) or (stage_proto.HasField("python_action") and stage_proto.python_action):
      if not ctx.trace_python_or_poll_stage(
          stage_name, stage_proto, stage_input
      ):
        continue
    elif (
        stage_proto.HasField("operator_action") and stage_proto.operator_action
    ):
      if not ctx.trace_operator_stage(
          stage_name, stage_proto.operator_action, stage_input
      ):
        continue
    elif (
        stage_proto.HasField("subagent_action") and stage_proto.subagent_action
    ):
      if not ctx.trace_subagent_stage(
          stage_name, stage_proto.subagent_action, stage_input
      ):
        continue

    sim_stamp = ctx.sim_passport.stamps.add()
    sim_stamp.stage_name = stage_name
    sim_stamp.status = schema.StampStatus.COMPLETED
    print()

  dry_fail = ctx.print_summary(ordered_stages, referenced_actions)
  if dry_fail is not None:
    raise dry_fail
