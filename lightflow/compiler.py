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

"""Manifest loading, JSON Schema helpers, and DAG compilation for Lightflow."""

from __future__ import annotations

import ast
import difflib
import graphlib
import json
import keyword
import os
from typing import Any, Optional

# pylint: disable=g-import-not-at-top,g-bad-import-order
try:
  from . import cel_lite
  from . import integrity
  from . import schema
  from . import subagent_dispatch
except ImportError:
  from lightflow import cel_lite  # pyrefly: ignore[missing-import]
  from lightflow import integrity  # pyrefly: ignore[missing-import]
  from lightflow import schema  # pyrefly: ignore[missing-import]
  from lightflow import subagent_dispatch  # pyrefly: ignore[missing-import]
# pylint: enable=g-import-not-at-top,g-bad-import-order

EngineError = cel_lite.EngineError
_STAGE_OUTPUTS_KEY = "outputs"
parse_expression = cel_lite.parse_expression
extract_payload_output_stage_refs = cel_lite.extract_payload_output_stage_refs
extract_top_level_payload_refs = cel_lite.extract_top_level_payload_refs
extract_payload_key_refs = cel_lite.extract_payload_key_refs
has_opaque_payload_access = cel_lite.has_opaque_payload_access


def effective_subagent_toolset(action: schema.SubagentAction) -> str:
  """Returns the normalized toolset name (`READ_WRITE`, `READ_ONLY`, `NONE`)."""
  raw = getattr(action, "toolset", 0)
  if raw in (0, schema.SubagentAction.TOOLSET_UNSPECIFIED):
    return "READ_WRITE"
  if raw == schema.SubagentAction.READ_WRITE:
    return "READ_WRITE"
  if raw == schema.SubagentAction.READ_ONLY:
    return "READ_ONLY"
  if raw == schema.SubagentAction.NONE:
    return "NONE"
  raise EngineError(
      f"Unknown subagent_action.toolset {raw!r}; expected READ_WRITE,"
      " READ_ONLY, or NONE."
  )


def effective_subagent_workspace(action: schema.SubagentAction) -> str:
  """Returns the normalized workspace mode (`inherit`, `branch`, `share`)."""
  raw = getattr(action, "workspace", 0)
  if raw in (
      0,
      schema.SubagentAction.WORKSPACE_MODE_UNSPECIFIED,
      schema.SubagentAction.INHERIT,
  ):
    return "inherit"
  if raw == schema.SubagentAction.BRANCH:
    return "branch"
  if raw == schema.SubagentAction.SHARE:
    return "share"
  raise EngineError(
      f"Unknown subagent_action.workspace {raw!r}; expected INHERIT, BRANCH,"
      " or SHARE."
  )


MAX_SUBAGENT_REPAIRS = 10


def effective_subagent_max_repairs(
    action: schema.SubagentAction,
) -> int:
  """Returns validated `subagent_action.max_repairs` (0..10)."""
  raw = getattr(action, "max_repairs", None)
  if raw is None:
    return 0
  if isinstance(raw, bool) or not isinstance(raw, int):
    raise EngineError(
        "subagent_action.max_repairs must be an integer between 0 and"
        f" {MAX_SUBAGENT_REPAIRS}, got {raw!r}."
    )
  if raw < 0 or raw > MAX_SUBAGENT_REPAIRS:
    raise EngineError(
        "subagent_action.max_repairs must be between 0 and"
        f" {MAX_SUBAGENT_REPAIRS}, got {raw}."
    )
  return raw


def effective_stage_protected_paths(
    workflow: schema.Lightflow,
    stage: schema.Stage,
) -> tuple[str, ...]:
  """Returns deduplicated `protected_paths` checked for `stage`."""
  is_subagent = stage.HasField("subagent_action") and bool(
      stage.subagent_action
  )
  raw_paths: list[str] = []
  if is_subagent:
    raw_paths.extend(workflow.protected_paths)
  raw_paths.extend(stage.protected_paths)
  seen: set[str] = set()
  out: list[str] = []
  for item in raw_paths:
    norm = item.strip() if isinstance(item, str) else str(item)
    if norm and norm not in seen:
      seen.add(norm)
      out.append(norm)
  return tuple(out)


def load_lightflow(path: str) -> schema.Lightflow:
  """Parses the manifest at `path` (YAML, JSON, or textproto)."""
  return schema.load_lightflow(path)


def resolve_lightflow_path(lightflow_path: str) -> str:
  """Resolves a manifest file path, or a directory holding a default one."""
  resolved = schema.resolve_lightflow_path(lightflow_path)
  if os.path.isdir(resolved):
    raise FileNotFoundError(
        "No Lightflow manifest (lightflow.yaml, lightflow.yml, lightflow.json,"
        f" lightflow.textproto) found in directory: {lightflow_path}"
    )
  return resolved


def validate_json_schema(instance: Any, schema_dict: dict[str, Any]) -> None:
  """Validates `instance` against a JSON schema; raises ValueError if not."""
  try:
    schema.validate_json_schema(instance=instance, schema_dict=schema_dict)
  except Exception as e:  # pylint: disable=broad-exception-caught
    raise ValueError(str(e)) from e


def check_json_schema(schema_dict: dict[str, Any]) -> None:
  """Raises if `schema_dict` is not itself a valid JSON schema."""
  schema.check_json_schema(schema_dict)


def _did_you_mean(name: str, candidates: Any) -> str:
  """Returns " Did you mean 'x'?" for the closest candidate, or "".

  Args:
    name: The unknown identifier.
    candidates: Known identifiers to compare against.
  """
  matches = difflib.get_close_matches(
      str(name), [str(c) for c in candidates], n=1, cutoff=0.6
  )
  return f" Did you mean '{matches[0]}'?" if matches else ""


def _payload_placeholder(json_schema: Any) -> str:
  """Renders a pasteable `--payload` for a gate schema, or "" if none needed.

  `--resolution` already sets `approved`, so a schema that requires nothing
  else needs no `--payload` at all. Otherwise each remaining required key gets
  a typed placeholder (`"ticket": "<string>"`), which beats the generic
  `<JSON matching the stage json_schema>` because it can be edited in place.

  Args:
    json_schema: The gate's JSON schema (string or parsed dict), or empty.

  Returns:
    The `--payload='...'` argument to append, or "" when none is needed.
  """
  if not json_schema:
    return ""
  schema_obj: Any = json_schema
  if isinstance(json_schema, str):
    try:
      schema_obj = json.loads(json_schema)
    except (TypeError, ValueError):
      return "--payload='<JSON matching the stage json_schema>'"
  if not isinstance(schema_obj, dict):
    return "--payload='<JSON matching the stage json_schema>'"
  required = [k for k in schema_obj.get("required") or [] if k != "approved"]
  if not required:
    return ""
  props = schema_obj.get("properties") or {}
  parts = []
  for key in required:
    spec = props.get(key) if isinstance(props, dict) else None
    spec = spec if isinstance(spec, dict) else {}
    choices = list(spec["enum"]) if spec.get("enum") else []
    if "const" in spec:
      choices = [spec["const"]]
    if len(choices) == 1:
      # Only one legal value: write it, so the command pastes as-is.
      value = json.dumps(choices[0])
    elif choices and all(isinstance(v, str) for v in choices):
      value = '"<' + "|".join(choices) + '>"'
    elif choices:
      value = "<" + "|".join(json.dumps(v) for v in choices) + ">"
    else:
      kind = spec.get("type")
      kind = kind[0] if isinstance(kind, list) and kind else kind
      value = {
          "integer": "<integer>",
          "number": "<number>",
          "boolean": "<true|false>",
          "array": "[...]",
          "object": "{...}",
      }.get(str(kind), '"<string>"')
    parts.append(f'"{key}": {value}')
  return "--payload='{" + ", ".join(parts) + "}'"


def _schema_required_keys(json_schema: Any) -> Optional[list[str]]:
  """Returns the schema's `required` list, or None if it cannot be parsed."""
  if not json_schema:
    return []
  schema_obj: Any = json_schema
  if isinstance(json_schema, str):
    try:
      schema_obj = json.loads(json_schema)
    except (TypeError, ValueError):
      return None
  if not isinstance(schema_obj, dict):
    return None
  required = schema_obj.get("required")
  if required is None:
    return []
  if not isinstance(required, list):
    return None
  return [str(k) for k in required]


def _schema_optional_keys(
    json_schema: Any, required_keys: list[str]
) -> list[str]:
  """Returns non-required schema property keys (excluding `approved`)."""
  if not json_schema:
    return []
  schema_obj: Any = json_schema
  if isinstance(json_schema, str):
    try:
      schema_obj = json.loads(json_schema)
    except (TypeError, ValueError):
      return []
  if not isinstance(schema_obj, dict):
    return []
  props = schema_obj.get("properties")
  if not isinstance(props, dict):
    return []
  req_set = set(required_keys) | {"approved"}
  return [str(k) for k in props if str(k) not in req_set]


def resume_note(json_schema: Any) -> str:
  """One-line explanation printed under `Resume with:` for a paused gate.

  The generated resume command omits `approved` from `--payload` because
  `--resolution=APPROVE` records it, yet the printed JSON Schema may list
  `approved` under `required`. Without this note a reader sees a required key
  missing from the command and has to go find out why. The note names exactly
  which keys `--payload` still needs and how to decline.

  Args:
    json_schema: The stage's operator_action JSON Schema string or dict.

  Returns:
    A parenthesized one-line note explaining `--resolution=APPROVE` and
    remaining required `--payload` keys.
  """
  required = _schema_required_keys(json_schema)
  if required is None:
    needs = "--payload only needs: the keys the schema requires."
  else:
    others = [k for k in required if k != "approved"]
    if others:
      needs = f"--payload only needs: {', '.join(others)}."
    else:
      optional = _schema_optional_keys(json_schema, required)
      if optional:
        needs = (
            f"no --payload is needed (optional fields: {', '.join(optional)})."
        )
      else:
        needs = "no --payload is needed."
  return (
      f"(--resolution=APPROVE records approved=true for you; {needs}"
      ' To decline: --resolution=REJECT --comment="<reason>".)'
  )


MAX_CONCURRENCY_LIMIT = 64


def effective_max_concurrency(
    lightflow: schema.Lightflow,
    override: Optional[int] = None,
) -> int:
  """Resolves and validates `max_concurrency` from override or manifest."""
  if (
      lightflow.HasField("max_concurrency")
      and lightflow.max_concurrency is not None
  ):
    manifest_mc: Any = lightflow.max_concurrency
    if (
        isinstance(manifest_mc, bool)
        or not isinstance(manifest_mc, int)
        or not (1 <= manifest_mc <= MAX_CONCURRENCY_LIMIT)
    ):
      raise EngineError(
          "Workflow max_concurrency must be between 1 and"
          f" {MAX_CONCURRENCY_LIMIT}, got {manifest_mc}."
      )
  else:
    manifest_mc = 1

  if override is None:
    return manifest_mc

  if (
      isinstance(override, bool)
      or not isinstance(override, int)
      or not (1 <= override <= MAX_CONCURRENCY_LIMIT)
  ):
    raise EngineError(
        "max_concurrency override must be between 1 and"
        f" {MAX_CONCURRENCY_LIMIT}, got {override}."
    )
  if override > manifest_mc:
    if manifest_mc <= 1:
      raise EngineError(
          f"Cannot raise max_concurrency to {override} on sequential workflow"
          f" '{lightflow.name}' (manifest max_concurrency=1). Parallel"
          " execution isolates stage outputs under `payload.outputs.<stage>`"
          " (never top-level `payload.<key>`); set `max_concurrency` and"
          " `strict_expressions: true` in the manifest to opt in."
      )
    raise EngineError(
        f"Cannot raise max_concurrency to {override} above manifest ceiling"
        f" max_concurrency={manifest_mc} on workflow '{lightflow.name}'. CLI"
        f" `--max_concurrency` can only throttle down (1..{manifest_mc});"
        " raise `max_concurrency` in the manifest if higher parallelism is"
        " safe."
    )
  return override


def is_outputs_only_lightflow(lightflow: schema.Lightflow) -> bool:
  """True when `lightflow` opts into parallel outputs-only payload mode."""
  return effective_max_concurrency(lightflow) > 1


class CompilerMixin:
  """Mixin providing DAG validation, expression checking, and compilation."""

  lightflow: schema.Lightflow
  lightflow_path: Optional[str]
  _action_imports: dict[str, str]
  _stages_by_name: dict[str, schema.Stage]
  _top_level_keys_read: set[str]
  _ancestors_by_stage: Optional[dict[str, set[str]]]
  _compiled_order: Optional[list[str]]

  def is_outputs_only_mode(self) -> bool:
    """True when the manifest declares `max_concurrency > 1`."""
    return is_outputs_only_lightflow(self.lightflow)

  @property
  def top_level_keys_read(self) -> frozenset[str]:
    """Top-level keys read by expressions (`payload.<key>` and optional checks like `has()`/`in`), per `compile()`."""
    return frozenset(self._top_level_keys_read)

  @property
  def workflow(self) -> schema.Lightflow:
    return self.lightflow

  @workflow.setter
  def workflow(self, value: schema.Lightflow) -> None:
    self.lightflow = value

  @property
  def workflow_path(self) -> Optional[str]:
    return self.lightflow_path

  @workflow_path.setter
  def workflow_path(self, value: Optional[str]) -> None:
    self.lightflow_path = value

  @property
  def _strict_expressions(self) -> bool:
    """Whether the manifest opted into strict expression field access."""
    return bool(self.lightflow.strict_expressions)

  def get_stage(self, stage_name: str) -> Optional[schema.Stage]:
    """Returns the stage object by name, or None if not found."""
    return self._stages_by_name.get(stage_name)

  def get_downstream_dependents(self, stage_name: str) -> list[str]:
    """Returns every stage that transitively depends on the given stage."""
    children: dict[str, list[str]] = {}
    for stage in self.lightflow.stages:
      for parent in stage.run_after:
        children.setdefault(parent, []).append(stage.name)

    dependents: set[str] = set()
    frontier = list(children.get(stage_name, []))
    while frontier:
      current = frontier.pop()
      if current in dependents:
        continue
      dependents.add(current)
      frontier.extend(children.get(current, []))

    dependents.discard(stage_name)
    return sorted(dependents)

  def _validate_actions_and_stage_names(self) -> None:
    """Validates action ID uniqueness and stage name identifier rules."""
    action_ids: set[str] = set()
    for action in self.workflow.actions:
      if not action.id or not action.id.strip():
        raise EngineError("Action definition is missing a non-empty 'id'.")
      if action.id in action_ids:
        raise EngineError(
            f"Action ID '{action.id}' is defined more than once under"
            " workflow.actions."
        )
      action_ids.add(action.id)

    stage_names: set[str] = set()
    secret_key_set = set(self.workflow.secret_keys)
    for stage in self.workflow.stages:
      if not stage.name or not stage.name.strip():
        raise EngineError("Stage definition is missing a non-empty 'name'.")
      if stage.name in stage_names:
        raise EngineError(
            f"Stage name '{stage.name}' is used by more than one stage. Stage"
            " names must be unique."
        )
      if not stage.name.isidentifier() or keyword.iskeyword(stage.name):
        reason = (
            "a Python keyword"
            if keyword.iskeyword(stage.name)
            else "not a valid identifier"
        )
        raise EngineError(
            f"Stage name '{stage.name}' is {reason}. Stage names are used for"
            " dotted access in expressions (payload.outputs.<name>.<key>), so"
            " use letters, digits, and underscores, starting with a letter or"
            " underscore."
        )
      if stage.name == integrity.PROGRAM_AUDIT_STAGE:
        raise EngineError(
            f"Stage name '{stage.name}' is reserved for Lightflow audit stamps."
        )
      if stage.name in secret_key_set:
        raise EngineError(
            f"Stage name '{stage.name}' collides with secret_keys; rename the"
            f" stage and store sensitive values under key '{stage.name}'"
            " inside the stage output instead."
        )
      stage_names.add(stage.name)

    for idx, p_path in enumerate(self.workflow.protected_paths):
      if not isinstance(p_path, str) or not p_path.strip() or "\x00" in p_path:
        raise EngineError(
            f"Workflow protected_paths[{idx}] must be a valid non-empty path"
            " string."
        )

  def _validate_stage(
      self,
      stage: schema.Stage,
      parsed_expressions: dict[str, list[tuple[str, Optional[ast.Expression]]]],
  ) -> None:
    """Validates a single stage's dependencies, actions, policies, and expressions."""
    for dep in stage.run_after:
      if dep not in self._stages_by_name:
        raise EngineError(
            f"Stage '{stage.name}' depends on non-existent stage '{dep}'."
            + _did_you_mean(dep, self._stages_by_name)
        )
    if stage.HasField("python_action") and stage.python_action:
      action_id = stage.python_action.action_id
      if action_id not in self._action_imports:
        raise EngineError(
            f"Stage '{stage.name}' references unregistered action ID"
            f" '{action_id}'."
            + _did_you_mean(action_id, self._action_imports)
            + f" Defined actions: {list(self._action_imports.keys())}"
        )
    if (
        stage.HasField("polling_policy")
        and stage.polling_policy
        and stage.polling_policy.HasField("poll_tick_action")
        and stage.polling_policy.poll_tick_action
    ):
      action_id = stage.polling_policy.poll_tick_action.action_id
      if action_id not in self._action_imports:
        raise EngineError(
            f"Stage '{stage.name}' polling tick references unregistered"
            f" action ID '{action_id}'. Defined actions:"
            f" {list(self._action_imports.keys())}"
        )
    if stage.HasField("rollback_action") and stage.rollback_action:
      action_id = stage.rollback_action.action_id
      if action_id not in self._action_imports:
        raise EngineError(
            f"Stage '{stage.name}' rollback references unregistered action ID"
            f" '{action_id}'. Defined actions:"
            f" {list(self._action_imports.keys())}"
        )
    if (
        not stage.HasField("python_action")
        and not stage.HasField("operator_action")
        and not stage.HasField("subagent_action")
        and not stage.HasField("polling_policy")
    ):
      raise EngineError(
          f"Stage '{stage.name}' has no defined action (specify"
          " python_action, operator_action, subagent_action, or"
          " polling_policy)."
      )
    if stage.HasField("polling_policy") and stage.polling_policy:
      if stage.HasField("subagent_action") and stage.subagent_action:
        raise EngineError(
            f"Stage '{stage.name}': subagent_action cannot be combined with"
            " polling_policy."
        )
      if stage.HasField("retry_policy") and stage.retry_policy:
        raise EngineError(
            f"Stage '{stage.name}' combines polling_policy with"
            " retry_policy. Configure polling_policy.max_attempts instead."
        )
      if not stage.polling_policy.HasField(
          "poll_tick_action"
      ) and not stage.HasField("python_action"):
        raise EngineError(
            f"Stage '{stage.name}' defines a polling policy but has no"
            " execution actions (specify poll_tick_action or python_action)."
        )
      if stage.polling_policy.HasField("poll_tick_action") and stage.HasField(
          "python_action"
      ):
        raise EngineError(
            f"Stage '{stage.name}' defines both python_action and"
            " polling_policy.poll_tick_action. Specify only one."
        )
    if stage.HasField("retry_policy") and stage.retry_policy:
      policy = stage.retry_policy
      if policy.HasField("max_attempts") and policy.max_attempts is not None:
        if policy.max_attempts < 1 or policy.max_attempts > 20:
          raise EngineError(
              f"Stage '{stage.name}': retry_policy.max_attempts must be"
              f" between 1 and 20, got {policy.max_attempts}."
          )
      if (
          policy.HasField("initial_backoff_seconds")
          and policy.initial_backoff_seconds is not None
      ):
        if (
            policy.initial_backoff_seconds < 1
            or policy.initial_backoff_seconds > 3600
        ):
          raise EngineError(
              f"Stage '{stage.name}': retry_policy.initial_backoff_seconds"
              " must be between 1 and 3600, got"
              f" {policy.initial_backoff_seconds}."
          )
      if (
          policy.HasField("backoff_multiplier")
          and policy.backoff_multiplier is not None
      ):
        if policy.backoff_multiplier < 1.0 or policy.backoff_multiplier > 10.0:
          raise EngineError(
              f"Stage '{stage.name}': retry_policy.backoff_multiplier"
              " must be between 1.0 and 10.0, got"
              f" {policy.backoff_multiplier}."
          )

    if stage.HasField("polling_policy") and stage.polling_policy:
      policy = stage.polling_policy
      if (
          policy.HasField("interval_seconds")
          and policy.interval_seconds is not None
      ):
        if policy.interval_seconds < 1 or policy.interval_seconds > 3600:
          raise EngineError(
              f"Stage '{stage.name}': polling_policy.interval_seconds must"
              f" be between 1 and 3600, got {policy.interval_seconds}."
          )
      if (
          policy.HasField("timeout_seconds")
          and policy.timeout_seconds is not None
      ):
        if policy.timeout_seconds < 0 or policy.timeout_seconds > 86400:
          raise EngineError(
              f"Stage '{stage.name}': polling_policy.timeout_seconds must"
              f" be between 0 and 86400, got {policy.timeout_seconds}."
          )
      if policy.HasField("max_attempts") and policy.max_attempts is not None:
        if policy.max_attempts < 0 or policy.max_attempts > 1000:
          raise EngineError(
              f"Stage '{stage.name}': polling_policy.max_attempts must"
              f" be between 0 and 1000, got {policy.max_attempts}."
          )
      if (
          policy.HasField("timeout_seconds")
          and policy.timeout_seconds == 0
          and not (policy.HasField("max_attempts") and policy.max_attempts)
      ):
        raise EngineError(
            f"Stage '{stage.name}': polling_policy.timeout_seconds is 0"
            " (unbounded), which requires a positive"
            " polling_policy.max_attempts (1-1000) so polling can still yield."
        )
      if not policy.condition or not policy.condition.strip():
        raise EngineError(
            f"Stage '{stage.name}': polling_policy.condition must be a"
            " non-empty expression."
        )
      try:
        cond_tree = parse_expression(policy.condition)
      except (SyntaxError, ValueError) as e:
        raise EngineError(
            f"Stage '{stage.name}': polling_policy.condition is not a"
            f" parseable expression: {e}"
        ) from e
      parsed_expressions.setdefault(stage.name, []).append(
          ("polling_policy.condition", cond_tree)
      )
      if policy.waiting_instructions:
        if not policy.waiting_instructions.strip():
          raise EngineError(
              f"Stage '{stage.name}': polling_policy.waiting_instructions"
              " cannot be an empty or whitespace-only expression."
          )
        try:
          wait_instr_tree = parse_expression(policy.waiting_instructions)
        except (SyntaxError, ValueError) as e:
          hint = ""
          if "exceeds maximum" not in str(e):
            hint = (
                ". It is evaluated, not emitted verbatim, so a constant has"
                " to be quoted inside the string -- \"'some text'\" rather"
                ' than "some text".'
            )
          raise EngineError(
              f"Stage '{stage.name}': polling_policy.waiting_instructions is"
              f" not a parseable expression: {e}{hint}"
          ) from e
        parsed_expressions.setdefault(stage.name, []).append(
            ("polling_policy.waiting_instructions", wait_instr_tree)
        )
    if stage.run_if:
      if not stage.run_if.strip():
        raise EngineError(
            f"Stage '{stage.name}': run_if cannot be an empty or"
            " whitespace-only expression."
        )
      try:
        run_if_tree = parse_expression(stage.run_if)
      except (SyntaxError, ValueError) as e:
        raise EngineError(
            f"Stage '{stage.name}': run_if is not a parseable expression: {e}"
        ) from e
      parsed_expressions.setdefault(stage.name, []).append(
          ("run_if", run_if_tree)
      )
    if stage.HasField("operator_action") and stage.operator_action:
      if stage.HasField("python_action") and stage.python_action:
        raise EngineError(
            f"Stage '{stage.name}': cannot set both python_action and"
            " operator_action."
        )
      if stage.HasField("polling_policy") and stage.polling_policy:
        raise EngineError(
            f"Stage '{stage.name}': operator_action cannot be combined"
            " with polling_policy."
        )
      if stage.HasField("retry_policy") and stage.retry_policy:
        raise EngineError(
            f"Stage '{stage.name}' combines operator_action with"
            " retry_policy. Retry policies apply only to python_action"
            " stages."
        )
      expression = stage.operator_action.instructions
      if not expression or not expression.strip():
        raise EngineError(
            f"Stage '{stage.name}': operator_action.instructions must be a"
            " non-empty expression."
        )
      try:
        instr_tree = parse_expression(expression)
      except (SyntaxError, ValueError) as e:
        hint = ""
        if "exceeds maximum" not in str(e):
          hint = (
              ". It is evaluated, not emitted verbatim, so a constant has to"
              " be quoted inside the string -- \"'some text'\" rather than"
              ' "some text".'
          )
        raise EngineError(
            f"Stage '{stage.name}': operator_action.instructions is not a"
            f" parseable expression: {e}{hint}"
        ) from e
      parsed_expressions.setdefault(stage.name, []).append(
          ("operator_action.instructions", instr_tree)
      )

    if (
        stage.HasField("operator_action")
        and stage.operator_action
        and stage.operator_action.json_schema
    ):
      try:
        schema_dict = json.loads(stage.operator_action.json_schema)
        check_json_schema(schema_dict)
      except Exception as e:
        raise EngineError(
            f"Stage '{stage.name}': operator_action has an invalid"
            f" json_schema: {e}"
        ) from e
      required_keys = (
          schema_dict.get("required") if isinstance(schema_dict, dict) else None
      )
      if (
          isinstance(required_keys, list)
          and _STAGE_OUTPUTS_KEY in required_keys
      ):
        raise EngineError(
            f"Stage '{stage.name}': operator_action.json_schema cannot require"
            f" reserved key '{_STAGE_OUTPUTS_KEY}'."
        )
    if stage.HasField("subagent_action") and stage.subagent_action:
      self._validate_subagent_action(stage, parsed_expressions)
    if stage.HasField("timeout_seconds") and stage.timeout_seconds is not None:
      if stage.timeout_seconds < 0 or stage.timeout_seconds > 86400:
        raise EngineError(
            f"Stage '{stage.name}': timeout_seconds must be between 0 and"
            f" 86400, got {stage.timeout_seconds}."
        )
    for idx, p_path in enumerate(stage.protected_paths):
      if not isinstance(p_path, str) or not p_path.strip() or "\x00" in p_path:
        raise EngineError(
            f"Stage '{stage.name}': protected_paths[{idx}] must be a valid"
            " non-empty path string."
        )
    if stage.protected_paths and stage.HasField("operator_action"):
      raise EngineError(
          f"Stage '{stage.name}': protected_paths cannot be set on"
          " operator_action stages."
      )
    for idx, effect in enumerate(stage.effects):
      if not isinstance(effect, str) or not effect.strip():
        raise EngineError(
            f"Stage '{stage.name}': effects[{idx}] must be a non-empty string."
        )
    if stage.post_condition:
      if not stage.post_condition.strip():
        raise EngineError(
            f"Stage '{stage.name}': post_condition cannot be an empty or"
            " whitespace-only expression."
        )
      try:
        post_cond_tree = parse_expression(stage.post_condition)
      except (SyntaxError, ValueError) as e:
        raise EngineError(
            f"Stage '{stage.name}': post_condition is not a parseable"
            f" expression: {e}"
        ) from e
      parsed_expressions.setdefault(stage.name, []).append(
          ("post_condition", post_cond_tree)
      )
      if (
          stage.HasField("subagent_action")
          and stage.subagent_action
          and effective_subagent_max_repairs(stage.subagent_action) > 0
      ):
        self._validate_subagent_secret_expr(
            stage.name, "post_condition", post_cond_tree
        )

  def _validate_subagent_secret_expr(
      self,
      stage_name: str,
      field_label: str,
      tree: Optional[ast.Expression],
  ) -> None:
    """Rejects direct or opaque `secret_keys` access in subagent expressions."""
    if not self.workflow.secret_keys:
      return
    secret_set = set(self.workflow.secret_keys)
    leaked = [
        key for key in extract_payload_key_refs(tree) if key in secret_set
    ]
    if leaked:
      raise EngineError(
          f"Stage '{stage_name}' ({field_label}) references secret_keys"
          f" {sorted(leaked)!r}; secret values are redacted before subagent"
          f" dispatch and cannot be referenced in {field_label}."
      )
    if has_opaque_payload_access(tree):
      raise EngineError(
          f"Stage '{stage_name}' ({field_label}) uses dynamic payload key"
          " access or stringifies a whole payload container while"
          " `secret_keys` is configured; reference explicit non-secret keys"
          " instead."
      )

  def _validate_subagent_action(
      self,
      stage: schema.Stage,
      parsed_expressions: dict[str, list[tuple[str, Optional[ast.Expression]]]],
  ) -> None:
    """Validates a `subagent_action` stage's prompt, files, toolset & schema."""
    subagent_dispatch.validate_stage_name(stage.name)
    if stage.HasField("python_action") and stage.python_action:
      raise EngineError(
          f"Stage '{stage.name}': cannot set both python_action and"
          " subagent_action."
      )
    if stage.HasField("operator_action") and stage.operator_action:
      raise EngineError(
          f"Stage '{stage.name}': cannot set both operator_action and"
          " subagent_action."
      )
    if stage.HasField("polling_policy") and stage.polling_policy:
      raise EngineError(
          f"Stage '{stage.name}': subagent_action cannot be combined with"
          " polling_policy."
      )
    if stage.HasField("retry_policy") and stage.retry_policy:
      raise EngineError(
          f"Stage '{stage.name}' combines subagent_action with retry_policy."
          " Retry policies are not supported on subagent_action stages; use"
          " 'resume' to retry failed subagent stages."
      )
    action = stage.subagent_action
    assert action is not None
    if not action.prompt or not action.prompt.strip():
      raise EngineError(
          f"Stage '{stage.name}': subagent_action.prompt must be a non-empty"
          " expression."
      )
    if action.json_schema and action.json_schema.strip():
      try:
        schema_dict = json.loads(action.json_schema)
        if not isinstance(schema_dict, dict):
          raise ValueError("json_schema must be a JSON object.")
        check_json_schema(schema_dict)
      except Exception as e:
        raise EngineError(
            f"Stage '{stage.name}': subagent_action has an invalid"
            f" json_schema: {e}"
        ) from e
      schema_type = schema_dict.get("type")
      if schema_type != "object":
        raise EngineError(
            f"Stage '{stage.name}': subagent_action.json_schema must describe"
            f" a JSON object (type: 'object'), got type={schema_type!r}."
        )
      required_keys = schema_dict.get("required")
      if (
          isinstance(required_keys, list)
          and _STAGE_OUTPUTS_KEY in required_keys
      ):
        raise EngineError(
            f"Stage '{stage.name}': subagent_action.json_schema cannot require"
            f" reserved key '{_STAGE_OUTPUTS_KEY}'."
        )
    effective_subagent_toolset(action)
    effective_subagent_workspace(action)
    effective_subagent_max_repairs(action)
    try:
      prompt_tree = parse_expression(action.prompt)
    except (SyntaxError, ValueError) as e:
      hint = ""
      if "exceeds maximum" not in str(e):
        hint = (
            ". It is evaluated, not emitted verbatim, so a constant has to"
            " be quoted inside the string -- \"'some text'\" rather than"
            ' "some text".'
        )
      raise EngineError(
          f"Stage '{stage.name}': subagent_action.prompt is not a parseable"
          f" expression: {e}{hint}"
      ) from e
    parsed_expressions.setdefault(stage.name, []).append(
        ("subagent_action.prompt", prompt_tree)
    )
    self._validate_subagent_secret_expr(
        stage.name, "subagent_action.prompt", prompt_tree
    )
    for idx, file_expr in enumerate(action.context_files):
      if not file_expr or not file_expr.strip():
        raise EngineError(
            f"Stage '{stage.name}': subagent_action.context_files[{idx}]"
            " cannot be empty or whitespace-only."
        )
      try:
        file_tree = parse_expression(file_expr)
      except (SyntaxError, ValueError) as e:
        hint = ""
        if "exceeds maximum" not in str(e):
          hint = (
              ". Wrap literal paths in quotes (e.g. \"'docs/spec.md'\") or"
              " reference payload.outputs.<stage>.<key>."
          )
        raise EngineError(
            f"Stage '{stage.name}': subagent_action.context_files[{idx}] is"
            f" not a parseable expression: {e}{hint}"
        ) from e
      label = f"subagent_action.context_files[{idx}]"
      parsed_expressions.setdefault(stage.name, []).append((label, file_tree))
      self._validate_subagent_secret_expr(stage.name, label, file_tree)

  def _build_topological_sorter(self) -> graphlib.TopologicalSorter[str]:
    """Builds a fresh `TopologicalSorter` over the workflow DAG."""
    ts: graphlib.TopologicalSorter[str] = graphlib.TopologicalSorter()
    for stage in self.workflow.stages:
      ts.add(stage.name, *stage.run_after)
    return ts

  def _compute_ancestors_by_stage(self) -> dict[str, set[str]]:
    """Computes transitive `run_after` ancestors for every stage."""
    direct_parents = {
        stage.name: set(stage.run_after) for stage in self.workflow.stages
    }
    ancestors_by_stage: dict[str, set[str]] = {}
    for stage in self.workflow.stages:
      visited: set[str] = set()
      stack = list(direct_parents.get(stage.name, ()))
      while stack:
        parent = stack.pop()
        if parent not in visited:
          visited.add(parent)
          stack.extend(direct_parents.get(parent, ()))
      ancestors_by_stage[stage.name] = visited
    return ancestors_by_stage

  def get_ancestors(self, stage_name: str) -> frozenset[str]:
    """Returns transitive `run_after` ancestors of `stage_name`."""
    if self._ancestors_by_stage is None:
      self._ancestors_by_stage = self._compute_ancestors_by_stage()
    return frozenset(self._ancestors_by_stage.get(stage_name, ()))

  def _ensure_compiled(self) -> list[str]:
    """Compiles the workflow on first use so DAG metadata is populated."""
    if self._compiled_order is None:
      return self.compile()
    return list(self._compiled_order)

  def compile(self) -> list[str]:
    """Sorts the workflow stages topologically and returns execution order."""
    self._validate_actions_and_stage_names()
    manifest_mc = effective_max_concurrency(self.lightflow)
    if manifest_mc > 1 and not self._strict_expressions:
      raise EngineError(
          f"Workflow '{self.lightflow.name}' sets"
          f" max_concurrency={manifest_mc} without `strict_expressions: true`."
          " Parallel workflows store stage outputs only under"
          " `payload.outputs.<stage>` and require `strict_expressions: true` so"
          " accidental top-level `payload.<key>` reads fail loudly instead of"
          " silently evaluating to null."
      )

    ts: graphlib.TopologicalSorter[str] = graphlib.TopologicalSorter()
    parsed_expressions: dict[
        str, list[tuple[str, Optional[ast.Expression]]]
    ] = {}
    for stage in self.workflow.stages:
      self._validate_stage(stage, parsed_expressions)
      ts.add(stage.name, *stage.run_after)

    try:
      execution_order = list(ts.static_order())
    except Exception as e:
      raise EngineError(f"Workflow contains cyclical dependencies: {e}") from e

    self._validate_payload_output_dependencies(parsed_expressions)
    self._top_level_keys_read = set()
    for trees in parsed_expressions.values():
      for _, tree in trees:
        self._top_level_keys_read.update(
            extract_top_level_payload_refs(tree, include_optional=True)
        )
    self._compiled_order = list(execution_order)
    return execution_order

  def _validate_payload_output_dependencies(
      self,
      parsed_expressions: dict[str, list[tuple[str, Optional[ast.Expression]]]],
  ) -> None:
    """Validates `payload.outputs.<stage>` references against `run_after`."""
    ancestors_by_stage = self._compute_ancestors_by_stage()
    self._ancestors_by_stage = ancestors_by_stage
    outputs_only = self.is_outputs_only_mode()

    for stage in self.workflow.stages:
      ancestors = ancestors_by_stage.get(stage.name, set())
      for field_label, tree in parsed_expressions.get(stage.name, ()):
        output_refs = extract_payload_output_stage_refs(tree)
        for ref_stage in output_refs:
          if ref_stage not in self._stages_by_name:
            raise EngineError(
                f"Stage '{stage.name}' ({field_label}) references"
                f" 'payload.outputs.{ref_stage}', but '{ref_stage}' is not a"
                " stage in this workflow."
                f"{_did_you_mean(ref_stage, self._stages_by_name)}"
            )
          if ref_stage == stage.name and field_label not in (
              "polling_policy.condition",
              "polling_policy.waiting_instructions",
              "post_condition",
          ):
            raise EngineError(
                f"Stage '{stage.name}' ({field_label}) cannot reference its"
                f" own output 'payload.outputs.{ref_stage}' before executing."
            )
          if ref_stage != stage.name and ref_stage not in ancestors:
            raise EngineError(
                f"Stage '{stage.name}' ({field_label}) references"
                f" 'payload.outputs.{ref_stage}', but '{ref_stage}' is not an"
                " upstream dependency in `run_after`."
            )
        if outputs_only and field_label == "polling_policy.condition":
          top_refs = extract_top_level_payload_refs(tree, include_optional=True)
          if stage.name not in output_refs:
            if top_refs:
              raise EngineError(
                  f"Stage '{stage.name}' (polling_policy.condition) reads"
                  f" top-level payload key(s) {sorted(top_refs)!r} without"
                  f" referencing 'payload.outputs.{stage.name}'. Under"
                  " max_concurrency > 1, polling ticks write only to"
                  " `payload.outputs.<stage>`, so top-level keys never change"
                  " between ticks and this poll would wait until timeout. Use"
                  f" `payload.outputs.{stage.name}.<key>` instead."
              )
            if output_refs:
              raise EngineError(
                  f"Stage '{stage.name}' (polling_policy.condition) reads only"
                  f" upstream stage output(s) {sorted(output_refs)!r} without"
                  f" referencing 'payload.outputs.{stage.name}'. Upstream"
                  " stage outputs never change between polling ticks, so this"
                  " poll cannot converge. Reference"
                  f" `payload.outputs.{stage.name}.<key>` instead."
              )
