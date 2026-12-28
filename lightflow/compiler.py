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
  from . import expander
  from . import integrity
  from . import payload as payload_lib
  from . import schema
  from . import subagent_dispatch
except ImportError:
  from lightflow import cel_lite  # pyrefly: ignore[missing-import]
  from lightflow import expander  # pyrefly: ignore[missing-import]
  from lightflow import integrity  # pyrefly: ignore[missing-import]
  from lightflow import payload as payload_lib  # pyrefly: ignore[missing-import]
  from lightflow import schema  # pyrefly: ignore[missing-import]
  from lightflow import subagent_dispatch  # pyrefly: ignore[missing-import]
# pylint: enable=g-import-not-at-top,g-bad-import-order

EngineError = cel_lite.EngineError
parse_expression = cel_lite.parse_expression
scan_template = cel_lite.scan_template
template_to_cel = cel_lite.template_to_cel
extract_stage_status_refs = cel_lite.extract_stage_status_refs
extract_undefined_identifiers = cel_lite.extract_undefined_identifiers
extract_payload_output_stage_refs = cel_lite.extract_payload_output_stage_refs
extract_top_level_payload_refs = cel_lite.extract_top_level_payload_refs
extract_payload_key_refs = cel_lite.extract_payload_key_refs
has_opaque_payload_access = cel_lite.has_opaque_payload_access


def _effective_expr_or_template(
    owner: str,
    expr_field: str,
    expr_val: str,
    tmpl_field: str,
    tmpl_val: str,
    *,
    empty_template_msg: str,
    return_expr_fallback: bool = True,
) -> str:
  """Resolves mutually exclusive expression vs `*_template` fields to CEL."""
  if expr_val and tmpl_val:
    raise EngineError(
        f"{owner} cannot set both '{expr_field}' and '{tmpl_field}'; choose"
        " one."
    )
  if tmpl_val:
    if not tmpl_val.strip():
      raise EngineError(f"{owner}.{tmpl_field} {empty_template_msg}")
    return template_to_cel(tmpl_val)
  return expr_val if return_expr_fallback else ""


def effective_operator_instructions_expr(
    action: schema.OperatorAction,
) -> str:
  """Returns the CEL expression for an `operator_action`'s instructions."""
  return _effective_expr_or_template(
      "operator_action",
      "instructions",
      action.instructions,
      "instructions_template",
      action.instructions_template,
      empty_template_msg="must be a non-empty template.",
  )


def effective_waiting_instructions_expr(
    policy: schema.PollingPolicy,
) -> str:
  """Returns the CEL expression for a `polling_policy`'s waiting guidance."""
  return _effective_expr_or_template(
      "polling_policy",
      "waiting_instructions",
      policy.waiting_instructions,
      "waiting_instructions_template",
      policy.waiting_instructions_template,
      empty_template_msg="cannot be an empty or whitespace-only template.",
  )


def effective_subagent_prompt_expr(action: schema.SubagentAction) -> str:
  """Returns the CEL expression for a `subagent_action`'s prompt."""
  return _effective_expr_or_template(
      "subagent_action",
      "prompt",
      action.prompt,
      "prompt_template",
      action.prompt_template,
      empty_template_msg="must be a non-empty template.",
  )


def effective_subagent_role_expr(action: schema.SubagentAction) -> str:
  """Returns the CEL expression for `role_template`, or '' when static."""
  return _effective_expr_or_template(
      "subagent_action",
      "role",
      action.role,
      "role_template",
      action.role_template,
      empty_template_msg="cannot be an empty or whitespace-only template.",
      return_expr_fallback=False,
  )


def _check_range(
    stage_name: str,
    obj: Any,
    field_name: str,
    label: str,
    lo: float,
    hi: float,
) -> None:
  """Validates an optional numeric field against `[lo, hi]`."""
  if not obj.HasField(field_name):
    return
  val = getattr(obj, field_name)
  if val is not None and (val < lo or val > hi):
    raise EngineError(
        f"Stage '{stage_name}': {label} must be between {lo} and {hi},"
        f" got {val}."
    )


def _parse_expr_or_template(
    stage_name: str,
    owner: str,
    expr_field: str,
    expr_val: str,
    tmpl_field: str,
    tmpl_val: str,
    *,
    required: bool,
) -> Optional[tuple[str, Optional[ast.Expression]]]:
  """Validates and parses an expression or `*_template` field pair.

  Args:
    stage_name: Owning stage name for error context.
    owner: Policy/action field owner name (e.g. `"operator_action"`).
    expr_field: Expression field name.
    expr_val: Raw expression string.
    tmpl_field: Template field name.
    tmpl_val: Raw template string.
    required: When False and both fields are empty, returns None.

  Returns:
    `(qualified_field_label, parsed_ast)`, or None when optional and unset.
  """
  if expr_val and tmpl_val:
    raise EngineError(
        f"Stage '{stage_name}': {owner} cannot set both '{expr_field}' and"
        f" '{tmpl_field}'; choose one."
    )
  if tmpl_val:
    if not tmpl_val.strip():
      suffix = (
          "must be a non-empty template."
          if required
          else "cannot be an empty or whitespace-only template."
      )
      raise EngineError(f"Stage '{stage_name}': {owner}.{tmpl_field} {suffix}")
    try:
      tree = parse_expression(template_to_cel(tmpl_val))
    except (SyntaxError, ValueError) as e:
      raise EngineError(
          f"Stage '{stage_name}': {owner}.{tmpl_field} is not a valid"
          f" template: {e}"
      ) from e
    return f"{owner}.{tmpl_field}", tree
  if not expr_val:
    if not required:
      return None
    raise EngineError(
        f"Stage '{stage_name}': {owner}.{expr_field} must be a non-empty"
        f" expression (or set {tmpl_field})."
    )
  if not expr_val.strip():
    suffix = (
        f"must be a non-empty expression (or set {tmpl_field})."
        if required
        else "cannot be an empty or whitespace-only expression."
    )
    raise EngineError(f"Stage '{stage_name}': {owner}.{expr_field} {suffix}")
  try:
    tree = parse_expression(expr_val)
  except (SyntaxError, ValueError) as e:
    hint = ""
    if "exceeds maximum" not in str(e):
      hint = (
          ". It is evaluated, not emitted verbatim, so a constant has to be"
          " quoted inside the string -- \"'some text'\" rather than"
          f' "some text" (or use {tmpl_field} for plain text with'
          " ${...} interpolation)."
      )
    raise EngineError(
        f"Stage '{stage_name}': {owner}.{expr_field} is not a parseable"
        f" expression: {e}{hint}"
    ) from e
  return f"{owner}.{expr_field}", tree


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
  lightflow = schema.load_lightflow(path)
  if not lightflow.stages:
    raise EngineError(
        f"Workflow manifest '{path}' must define at least one stage."
    )
  return lightflow


def resolve_lightflow_path(lightflow_path: str) -> str:
  """Resolves a manifest file path, or a directory holding a default one."""
  resolved = schema.resolve_lightflow_path(lightflow_path)
  if os.path.isdir(resolved):
    raise FileNotFoundError(
        "No Lightflow manifest (lightflow.yaml, lightflow.yml, lightflow.json,"
        f" lightflow.textproto) found in directory: {lightflow_path}"
    )
  return resolved


def _iter_json_schema_errors(
    instance: Any, schema_dict: dict[str, Any], max_errors: int
) -> Optional[list[Any]]:
  """Collects Draft7 errors or runs stdlib fallback when jsonschema is absent."""
  return schema.iter_json_schema_errors(instance, schema_dict, max_errors)


def validate_json_schema(instance: Any, schema_dict: dict[str, Any]) -> None:
  """Validates `instance` against a JSON schema; raises ValueError if not."""
  max_collected = 50
  max_displayed = 10

  def _sort_key(err: Any) -> tuple[Any, str]:
    path_key = tuple(
        (0, p) if isinstance(p, int) else (1, str(p)) for p in err.absolute_path
    )
    return (path_key, err.message)

  raw_errors = _iter_json_schema_errors(
      instance, schema_dict, max_collected + 1
  )
  if not raw_errors:
    return
  truncated = len(raw_errors) > max_collected
  errors = sorted(raw_errors[:max_collected], key=_sort_key)
  if len(errors) == 1 and not truncated:
    raise ValueError(str(errors[0])) from errors[0]
  formatted: list[str] = []
  for err in errors[:max_displayed]:
    path = ".".join(str(p) for p in err.absolute_path)
    loc = f" at '{path}'" if path else ""
    formatted.append(f"- {err.message}{loc}")
  if len(errors) > max_displayed or truncated:
    extra = len(errors) - max_displayed
    suffix = "+" if truncated else ""
    formatted.append(f"- ... ({extra}{suffix} more error(s))")
  count_label = f"{len(errors)}+" if truncated else str(len(errors))
  raise ValueError(
      f"{count_label} JSON schema validation errors:\n" + "\n".join(formatted)
  ) from errors[0]


def check_json_schema(schema_dict: dict[str, Any]) -> None:
  """Raises if `schema_dict` is not itself a valid JSON schema."""
  schema.check_json_schema(schema_dict)


def _parse_and_validate_stage_schema(
    stage_name: str,
    owner_label: str,
    raw_schema: str,
    *,
    require_object_type: bool = False,
) -> None:
  """Parses and validates a stage's JSON Schema, rejecting reserved keys."""
  try:
    schema_dict = json.loads(raw_schema)
    if require_object_type and not isinstance(schema_dict, dict):
      raise ValueError("json_schema must be a JSON object.")
    check_json_schema(schema_dict)
  except Exception as e:
    raise EngineError(
        f"Stage '{stage_name}': {owner_label} has an invalid json_schema: {e}"
    ) from e
  if require_object_type:
    schema_type = schema_dict.get("type")
    if schema_type != "object":
      raise EngineError(
          f"Stage '{stage_name}': {owner_label}.json_schema must describe a"
          f" JSON object (type: 'object'), got type={schema_type!r}."
      )
  required_keys = (
      schema_dict.get("required") if isinstance(schema_dict, dict) else None
  )
  if (
      isinstance(required_keys, list)
      and payload_lib.STAGE_OUTPUTS_KEY in required_keys
  ):
    raise EngineError(
        f"Stage '{stage_name}': {owner_label}.json_schema cannot require"
        f" reserved key '{payload_lib.STAGE_OUTPUTS_KEY}'."
    )


def _validate_retry_policy(stage: schema.Stage) -> None:
  """Validates numeric bounds on a stage's `retry_policy`."""
  policy = stage.retry_policy
  assert policy is not None
  _check_range(
      stage.name, policy, "max_attempts", "retry_policy.max_attempts", 1, 20
  )
  _check_range(
      stage.name,
      policy,
      "initial_backoff_seconds",
      "retry_policy.initial_backoff_seconds",
      1,
      3600,
  )
  _check_range(
      stage.name,
      policy,
      "backoff_multiplier",
      "retry_policy.backoff_multiplier",
      1.0,
      10.0,
  )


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
  schema_obj = _parse_schema_dict(json_schema)
  if schema_obj is None:
    if cel_lite.is_windows_shell():
      return "--payload=@payload.json"
    return "--payload='<JSON matching the stage json_schema>'"
  required = [k for k in schema_obj.get("required") or [] if k != "approved"]
  if not required:
    return ""
  if cel_lite.is_windows_shell():
    return "--payload=@payload.json"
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


def _parse_schema_dict(json_schema: Any) -> Optional[dict[str, Any]]:
  """Parses a JSON Schema string or dict, returning None if invalid."""
  schema_obj: Any = json_schema
  if isinstance(json_schema, str):
    try:
      schema_obj = json.loads(json_schema)
    except (TypeError, ValueError):
      return None
  return schema_obj if isinstance(schema_obj, dict) else None


def _schema_required_keys(json_schema: Any) -> Optional[list[str]]:
  """Returns the schema's `required` list, or None if it cannot be parsed."""
  if not json_schema:
    return []
  schema_obj = _parse_schema_dict(json_schema)
  if schema_obj is None:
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
  schema_obj = _parse_schema_dict(json_schema) if json_schema else None
  if schema_obj is None:
    return []
  props = schema_obj.get("properties")
  if not isinstance(props, dict):
    return []
  req_set = set(required_keys) | {"approved"}
  return [str(k) for k in props if str(k) not in req_set]


def _schema_mentions_approved(json_schema: Any) -> bool:
  """Returns True when `json_schema` expects or openly accepts `approved`."""
  schema_obj = _parse_schema_dict(json_schema) if json_schema else None
  if schema_obj is None:
    return True
  req = schema_obj.get("required")
  if isinstance(req, list) and "approved" in req:
    return True
  props = schema_obj.get("properties")
  if isinstance(props, dict) and props:
    return "approved" in props
  addl = schema_obj.get("additionalProperties")
  return not (isinstance(addl, bool) and not addl)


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
  approve_clause = (
      "--resolution=APPROVE records approved=true for you;"
      if _schema_mentions_approved(json_schema)
      else "--resolution=APPROVE approves the gate;"
  )
  return (
      f"({approve_clause} {needs}"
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


def collect_static_secret_values(stages: Any, secret_keys: Any) -> list[str]:
  """Extracts non-empty secret strings from stage `static_kwargs`/`dry_run_output`."""
  if not secret_keys:
    return []
  values: list[str] = []
  seen: set[str] = set()

  def _scan(stage_list: Any) -> None:
    for st in stage_list:
      actions_to_scan = []
      if st.HasField("python_action") and st.python_action:
        actions_to_scan.append(st.python_action)
      if st.HasField("rollback_action") and st.rollback_action:
        actions_to_scan.append(st.rollback_action)
      if (
          st.HasField("polling_policy")
          and st.polling_policy
          and st.polling_policy.HasField("poll_tick_action")
          and st.polling_policy.poll_tick_action
      ):
        actions_to_scan.append(st.polling_policy.poll_tick_action)
      for act in actions_to_scan:
        for data_dict in (
            payload_lib.static_kwargs_dict(act),
            payload_lib.dry_run_output_dict(act),
        ):
          if not data_dict:
            continue
          for val in payload_lib.extract_secret_values(
              data_dict, secret_keys, exempt_outputs_stage_names=False
          ):
            if val not in seen:
              seen.add(val)
              values.append(val)
      if st.HasField("repeat_until") and st.repeat_until:
        _scan(st.repeat_until.stages)

  _scan(stages)
  return values


class CompilerMixin:
  """Mixin providing DAG validation, expression checking, and compilation."""

  _raw_lightflow: schema.Lightflow
  lightflow: schema.Lightflow
  lightflow_path: Optional[str]
  _loop_metadata: expander.LoopMetadata
  _static_secret_values: tuple[str, ...]
  _action_imports: dict[str, str]
  _stages_by_name: dict[str, schema.Stage]
  _top_level_keys_read: set[str]
  _ancestors_by_stage: Optional[dict[str, set[str]]]
  _compiled_order: Optional[list[str]]

  def is_outputs_only_mode(self) -> bool:
    """True when the manifest declares `max_concurrency > 1`."""
    return is_outputs_only_lightflow(self.lightflow)

  @property
  def loop_metadata(self) -> expander.LoopMetadata:
    """Compile-time metadata for expanded `repeat_until` loops."""
    return self._loop_metadata

  def is_loop_collector(self, stage_name: str) -> bool:
    """True when `stage_name` is a synthetic `repeat_until` collector stage."""
    return self._loop_metadata.is_collector(stage_name)

  def subagent_stage_names(self) -> frozenset[str]:
    """Returns names of all `subagent_action` stages (always outputs-only)."""
    return frozenset(
        name
        for name, stage in self._stages_by_name.items()
        if stage.HasField("subagent_action") and bool(stage.subagent_action)
    )

  def outputs_only_stage_names(self) -> frozenset[str]:
    """Returns stages always isolated under `payload.outputs.<stage>`."""
    return (
        self.subagent_stage_names() | self._loop_metadata.all_loop_stage_names()
    )

  def is_stage_outputs_only(self, stage_name: str) -> bool:
    """True when `stage_name` writes only to `payload.outputs.<stage>`."""
    if self.is_outputs_only_mode():
      return True
    if self._loop_metadata.is_collector(
        stage_name
    ) or self._loop_metadata.is_loop_internal(stage_name):
      return True
    stage = self._stages_by_name.get(stage_name)
    return bool(
        stage is not None
        and stage.HasField("subagent_action")
        and stage.subagent_action
    )

  def _rebuild_indexes(self) -> None:
    """Rebuilds per-manifest lookup tables and static secret cache."""
    self._action_imports = {
        action.id: action.python_import for action in self.lightflow.actions
    }
    self._stages_by_name = {
        stage.name: stage for stage in self.lightflow.stages
    }
    self._ancestors_by_stage = None
    self._static_secret_values = tuple(
        collect_static_secret_values(
            self.lightflow.stages, self.lightflow.secret_keys
        )
    )

  def _expand_raw_lightflow(self) -> None:
    """Expands `repeat_until` blocks from `_raw_lightflow` into active indexes."""
    expanded_wf, loop_meta = expander.expand_loops(self._raw_lightflow)
    self.lightflow = expanded_wf
    self._loop_metadata = loop_meta
    self._rebuild_indexes()

  @property
  def top_level_keys_read(self) -> frozenset[str]:
    """Top-level keys read by expressions (`payload.<key>` and optional checks like `has()`/`in`), per `compile()`."""
    return frozenset(self._top_level_keys_read)

  @property
  def workflow(self) -> schema.Lightflow:
    return self.lightflow

  @workflow.setter
  def workflow(self, value: schema.Lightflow) -> None:
    self._raw_lightflow = value
    self.lightflow = value
    self._loop_metadata = expander.LoopMetadata()
    self._compiled_order = None
    self._top_level_keys_read = set()
    self._rebuild_indexes()

  @property
  def workflow_path(self) -> Optional[str]:
    return self.lightflow_path

  @workflow_path.setter
  def workflow_path(self, value: Optional[str]) -> None:
    self.lightflow_path = value

  @property
  def strict_expressions(self) -> bool:
    """Whether the manifest opted into strict expression field access."""
    return bool(self.lightflow.strict_expressions)

  @property
  def static_secret_values(self) -> tuple[str, ...]:
    """Static secret values declared in manifest kwargs/dry_run outputs."""
    return self._static_secret_values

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
    for action in self.lightflow.actions:
      if not action.id or not action.id.strip():
        raise EngineError("Action definition is missing a non-empty 'id'.")
      if action.id in action_ids:
        raise EngineError(
            f"Action ID '{action.id}' is defined more than once under"
            " workflow.actions."
        )
      if action.python_import and not all(
          part.isidentifier() for part in action.python_import.split(".")
      ):
        raise EngineError(
            f"Action ID '{action.id}' has an invalid python_import"
            f" '{action.python_import}'. Use dotted"
            " 'package.module.function_name' syntax (not 'module:func')."
        )
      action_ids.add(action.id)

    if not self.lightflow.name.strip() and not self.lightflow.stages:
      raise EngineError(
          "Workflow manifest is empty: define 'name' and at least one stage."
      )

    stage_names: set[str] = set()
    secret_key_set = set(self.lightflow.secret_keys)
    for stage in self.lightflow.stages:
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

    for idx, p_path in enumerate(self.lightflow.protected_paths):
      if not isinstance(p_path, str) or not p_path.strip() or "\x00" in p_path:
        raise EngineError(
            f"Workflow protected_paths[{idx}] must be a valid non-empty path"
            " string."
        )

  def _validate_dry_run_output(
      self,
      stage_name: str,
      field_label: str,
      action: schema.PythonAction,
  ) -> None:
    """Validates an action's declarative `dry_run_output`, if set."""
    decl_out = payload_lib.dry_run_output_dict(action)
    if decl_out is None:
      return
    if payload_lib.STAGE_OUTPUTS_KEY in decl_out:
      raise EngineError(
          f"Stage '{stage_name}': {field_label}.dry_run_output cannot contain"
          f" reserved key '{payload_lib.STAGE_OUTPUTS_KEY}' (provide the"
          " stage's own return dict directly)."
      )
    try:
      payload_lib.validate_payload_serializable(decl_out)
    except Exception as e:
      raise EngineError(
          f"Stage '{stage_name}': {field_label}.dry_run_output is not"
          f" JSON-serializable: {e}"
      ) from e

  def _check_registered_action(
      self, stage_name: str, action_id: str, *, role_prefix: str = ""
  ) -> None:
    """Raises `EngineError` if `action_id` is not registered in the manifest."""
    if action_id not in self._action_imports:
      prefix = f" {role_prefix}" if role_prefix else ""
      raise EngineError(
          f"Stage '{stage_name}'{prefix} references unregistered action ID"
          f" '{action_id}'."
          + _did_you_mean(action_id, self._action_imports)
          + f" Defined actions: {list(self._action_imports.keys())}"
      )

  def _validate_static_kwargs(
      self,
      stage_name: str,
      field_label: str,
      action: schema.PythonAction,
  ) -> None:
    """Rejects engine-injected parameter names in `static_kwargs`."""
    kwargs_dict = payload_lib.static_kwargs_dict(action)
    for reserved_key in ("payload", "dry_run"):
      if reserved_key in kwargs_dict:
        raise EngineError(
            f"Stage '{stage_name}': {field_label}.static_kwargs cannot set"
            f" reserved key '{reserved_key}' (Lightflow passes"
            f" '{reserved_key}' automatically)."
        )

  def _validate_stage_actions(
      self,
      stage: schema.Stage,
      parsed_expressions: dict[str, list[tuple[str, Optional[ast.Expression]]]],
  ) -> None:
    """Validates action bindings, rollback rules, and loop collector `until`."""
    if stage.HasField("python_action") and stage.python_action:
      self._check_registered_action(stage.name, stage.python_action.action_id)
      self._validate_static_kwargs(
          stage.name, "python_action", stage.python_action
      )
      self._validate_dry_run_output(
          stage.name, "python_action", stage.python_action
      )
    if (
        stage.HasField("polling_policy")
        and stage.polling_policy
        and stage.polling_policy.HasField("poll_tick_action")
        and stage.polling_policy.poll_tick_action
    ):
      self._check_registered_action(
          stage.name,
          stage.polling_policy.poll_tick_action.action_id,
          role_prefix="polling tick",
      )
      self._validate_static_kwargs(
          stage.name,
          "polling_policy.poll_tick_action",
          stage.polling_policy.poll_tick_action,
      )
      self._validate_dry_run_output(
          stage.name,
          "polling_policy.poll_tick_action",
          stage.polling_policy.poll_tick_action,
      )
    if stage.HasField("rollback_action") and stage.rollback_action:
      self._check_registered_action(
          stage.name,
          stage.rollback_action.action_id,
          role_prefix="rollback",
      )
      self._validate_static_kwargs(
          stage.name, "rollback_action", stage.rollback_action
      )
      if stage.rollback_action.HasField("dry_run_output"):
        raise EngineError(
            f"Stage '{stage.name}': rollback_action cannot set dry_run_output."
        )
    is_collector = self.is_loop_collector(stage.name)
    if (
        not is_collector
        and not stage.HasField("python_action")
        and not stage.HasField("operator_action")
        and not stage.HasField("subagent_action")
        and not stage.HasField("polling_policy")
    ):
      raise EngineError(
          f"Stage '{stage.name}' has no defined action (specify"
          " python_action, operator_action, subagent_action, or"
          " polling_policy)."
      )
    if is_collector:
      spec = self._loop_metadata.get_collector(stage.name)
      assert spec is not None
      for iter_idx, until_expr in spec.until_by_iter:
        try:
          until_tree = parse_expression(until_expr)
        except (SyntaxError, ValueError) as e:
          raise EngineError(
              f"Stage '{stage.name}': repeat_until.until (iteration"
              f" {iter_idx}) is not a parseable expression: {e}"
          ) from e
        parsed_expressions.setdefault(stage.name, []).append(
            (f"repeat_until.until[iter={iter_idx}]", until_tree)
        )

  def _validate_polling_policy(
      self,
      stage: schema.Stage,
      parsed_expressions: dict[str, list[tuple[str, Optional[ast.Expression]]]],
  ) -> None:
    """Validates a stage's `polling_policy` bounds, actions, and expressions."""
    policy = stage.polling_policy
    assert policy is not None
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
    if not policy.HasField("poll_tick_action") and not stage.HasField(
        "python_action"
    ):
      raise EngineError(
          f"Stage '{stage.name}' defines a polling policy but has no"
          " execution actions (specify poll_tick_action or python_action)."
      )
    if policy.HasField("poll_tick_action") and stage.HasField("python_action"):
      raise EngineError(
          f"Stage '{stage.name}' defines both python_action and"
          " polling_policy.poll_tick_action. Specify only one."
      )
    _check_range(
        stage.name,
        policy,
        "interval_seconds",
        "polling_policy.interval_seconds",
        1,
        3600,
    )
    _check_range(
        stage.name,
        policy,
        "timeout_seconds",
        "polling_policy.timeout_seconds",
        0,
        86400,
    )
    _check_range(
        stage.name,
        policy,
        "max_attempts",
        "polling_policy.max_attempts",
        0,
        1000,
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
    wait_parsed = _parse_expr_or_template(
        stage.name,
        "polling_policy",
        "waiting_instructions",
        policy.waiting_instructions,
        "waiting_instructions_template",
        policy.waiting_instructions_template,
        required=False,
    )
    if wait_parsed is not None:
      parsed_expressions.setdefault(stage.name, []).append(wait_parsed)

  def _validate_operator_action(
      self,
      stage: schema.Stage,
      parsed_expressions: dict[str, list[tuple[str, Optional[ast.Expression]]]],
  ) -> None:
    """Validates an `operator_action` stage's conflicts, instructions & schema."""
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
    op_action = stage.operator_action
    assert op_action is not None
    instr_parsed = _parse_expr_or_template(
        stage.name,
        "operator_action",
        "instructions",
        op_action.instructions,
        "instructions_template",
        op_action.instructions_template,
        required=True,
    )
    assert instr_parsed is not None
    parsed_expressions.setdefault(stage.name, []).append(instr_parsed)
    if op_action.json_schema:
      _parse_and_validate_stage_schema(
          stage.name, "operator_action", op_action.json_schema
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
    self._validate_stage_actions(stage, parsed_expressions)
    if stage.HasField("polling_policy") and stage.polling_policy:
      self._validate_polling_policy(stage, parsed_expressions)
    if stage.HasField("retry_policy") and stage.retry_policy:
      _validate_retry_policy(stage)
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
      self._validate_operator_action(stage, parsed_expressions)
    if stage.HasField("subagent_action") and stage.subagent_action:
      self._validate_subagent_action(stage, parsed_expressions)
    _check_range(
        stage.name, stage, "timeout_seconds", "timeout_seconds", 0, 86400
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
    if not self.lightflow.secret_keys:
      return
    secret_set = set(self.lightflow.secret_keys)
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
    if stage.HasField("retry_policy") and stage.retry_policy:
      raise EngineError(
          f"Stage '{stage.name}' combines subagent_action with retry_policy."
          " Retry policies are not supported on subagent_action stages; use"
          " 'resume' to retry failed subagent stages."
      )
    action = stage.subagent_action
    assert action is not None
    if action.role and action.role_template:
      raise EngineError(
          f"Stage '{stage.name}': subagent_action cannot set both 'role' and"
          " 'role_template'; choose one."
      )
    if action.model:
      if "${" in action.model:
        raise EngineError(
            f"Stage '{stage.name}': subagent_action.model contains unresolved"
            f" '${{...}}' template syntax ({action.model!r}). 'model' is a"
            " static model name; inside repeat_until, only compile-time"
            " loop.* / loop.vars.* templates are expanded."
        )
      if (
          not action.model.strip()
          or "\n" in action.model
          or "\r" in action.model
      ):
        raise EngineError(
            f"Stage '{stage.name}': subagent_action.model must be a non-empty"
            " single-line model name."
        )
    prompt_parsed = _parse_expr_or_template(
        stage.name,
        "subagent_action",
        "prompt",
        action.prompt,
        "prompt_template",
        action.prompt_template,
        required=True,
    )
    assert prompt_parsed is not None
    prompt_label, prompt_tree = prompt_parsed
    if action.json_schema and action.json_schema.strip():
      _parse_and_validate_stage_schema(
          stage.name,
          "subagent_action",
          action.json_schema,
          require_object_type=True,
      )
    effective_subagent_toolset(action)
    effective_subagent_workspace(action)
    effective_subagent_max_repairs(action)
    parsed_expressions.setdefault(stage.name, []).append(
        (prompt_label, prompt_tree)
    )
    self._validate_subagent_secret_expr(stage.name, prompt_label, prompt_tree)
    if action.role_template:
      if not action.role_template.strip():
        raise EngineError(
            f"Stage '{stage.name}': subagent_action.role_template cannot be an"
            " empty or whitespace-only template."
        )
      try:
        role_chunks = scan_template(action.role_template.strip())
        role_expr = template_to_cel(action.role_template)
        role_tree = parse_expression(role_expr)
      except (SyntaxError, ValueError) as e:
        raise EngineError(
            f"Stage '{stage.name}': subagent_action.role_template is not a"
            f" valid template: {e}"
        ) from e
      if any(
          kind == "text" and ("\n" in chunk or "\r" in chunk)
          for kind, chunk in role_chunks
      ):
        raise EngineError(
            f"Stage '{stage.name}': subagent_action.role_template must be a"
            " single-line template (no literal newlines)."
        )
      parsed_expressions.setdefault(stage.name, []).append(
          ("subagent_action.role_template", role_tree)
      )
      self._validate_subagent_secret_expr(
          stage.name, "subagent_action.role_template", role_tree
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
    for stage in self.lightflow.stages:
      ts.add(stage.name, *stage.run_after)
    return ts

  def _compute_ancestors_by_stage(self) -> dict[str, set[str]]:
    """Computes transitive `run_after` ancestors for every stage."""
    direct_parents = {
        stage.name: set(stage.run_after) for stage in self.lightflow.stages
    }
    ancestors_by_stage: dict[str, set[str]] = {}
    for stage in self.lightflow.stages:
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
    snapshot = (
        self.lightflow,
        self._loop_metadata,
        self._action_imports,
        self._stages_by_name,
        self._ancestors_by_stage,
        self._static_secret_values,
        self._top_level_keys_read,
    )
    self._compiled_order = None
    try:
      self._expand_raw_lightflow()
      self._validate_actions_and_stage_names()
      manifest_mc = effective_max_concurrency(self.lightflow)
      if manifest_mc > 1 and not self.strict_expressions:
        raise EngineError(
            f"Workflow '{self.lightflow.name}' sets"
            f" max_concurrency={manifest_mc} without `strict_expressions:"
            " true`. Parallel workflows store stage outputs only under"
            " `payload.outputs.<stage>` and require `strict_expressions: true`"
            " so accidental top-level `payload.<key>` reads fail loudly"
            " instead of silently evaluating to null."
        )

      ts: graphlib.TopologicalSorter[str] = graphlib.TopologicalSorter()
      parsed_expressions: dict[
          str, list[tuple[str, Optional[ast.Expression]]]
      ] = {}
      for stage in self.lightflow.stages:
        self._validate_stage(stage, parsed_expressions)
        ts.add(stage.name, *stage.run_after)

      try:
        execution_order = list(ts.static_order())
      except Exception as e:
        raise EngineError(
            f"Workflow contains cyclical dependencies: {e}"
        ) from e

      self._validate_expression_identifiers(parsed_expressions)
      self._validate_payload_output_dependencies(parsed_expressions)
      self._top_level_keys_read = set()
      for trees in parsed_expressions.values():
        for _, tree in trees:
          self._top_level_keys_read.update(
              extract_top_level_payload_refs(tree, include_optional=True)
          )
      self._compiled_order = list(execution_order)
      return execution_order
    except Exception:
      (
          self.lightflow,
          self._loop_metadata,
          self._action_imports,
          self._stages_by_name,
          self._ancestors_by_stage,
          self._static_secret_values,
          self._top_level_keys_read,
      ) = snapshot
      self._compiled_order = None
      raise

  def _validate_expression_identifiers(
      self,
      parsed_expressions: dict[str, list[tuple[str, Optional[ast.Expression]]]],
  ) -> None:
    """Rejects undefined bare identifiers in compiled CEL expressions."""
    for stage in self.lightflow.stages:
      for field_label, tree in parsed_expressions.get(stage.name, ()):
        undefined = extract_undefined_identifiers(tree)
        if not undefined:
          continue
        if field_label in (
            "operator_action.instructions",
            "subagent_action.prompt",
            "polling_policy.waiting_instructions",
        ):
          hint = (
              " Did you forget inner quotes for a literal string (\"'...'\")"
              f" or want '{field_label}_template'?"
          )
        elif field_label.startswith("subagent_action.context_files"):
          hint = (
              " Wrap literal paths in quotes (e.g. \"'docs/spec.md'\") or"
              " reference payload.outputs.<stage>.<key>."
          )
        else:
          hint = (
              " Only 'payload' (and literals true/false/null) are in scope;"
              " did you forget 'payload.' or inner quotes?"
          )
        raise EngineError(
            f"Stage '{stage.name}' ({field_label}) references undefined"
            f" identifier(s) {undefined!r}.{hint}"
        )

  def _validate_payload_output_dependencies(
      self,
      parsed_expressions: dict[str, list[tuple[str, Optional[ast.Expression]]]],
  ) -> None:
    """Validates `payload.outputs.<stage>` references against `run_after`."""
    ancestors_by_stage = self._compute_ancestors_by_stage()
    self._ancestors_by_stage = ancestors_by_stage
    outputs_only = self.is_outputs_only_mode()

    for stage in self.lightflow.stages:
      ancestors = ancestors_by_stage.get(stage.name, set())
      stage_loop_info = self._loop_metadata.stage_to_loop.get(stage.name)
      if stage_loop_info is not None:
        stage_loop_owner: Optional[str] = stage_loop_info[0]
      elif self._loop_metadata.is_collector(stage.name):
        stage_loop_owner = stage.name
      else:
        stage_loop_owner = None
      is_collector_stage = self._loop_metadata.is_collector(stage.name)
      for field_label, tree in parsed_expressions.get(stage.name, ()):
        effective_owner = (
            None
            if (is_collector_stage and field_label == "post_condition")
            else stage_loop_owner
        )
        output_refs = extract_payload_output_stage_refs(tree)
        for ref_stage in output_refs:
          if ref_stage not in self._stages_by_name:
            raise EngineError(
                f"Stage '{stage.name}' ({field_label}) references"
                f" 'payload.outputs.{ref_stage}', but '{ref_stage}' is not a"
                " stage in this workflow."
                f"{_did_you_mean(ref_stage, self._stages_by_name)}"
            )
          ref_loop_info = self._loop_metadata.stage_to_loop.get(ref_stage)
          if ref_loop_info is not None and ref_loop_info[0] != effective_owner:
            raise EngineError(
                f"Stage '{stage.name}' ({field_label}) cannot directly read"
                f" internal expanded loop stage 'payload.outputs.{ref_stage}';"
                f" read 'payload.outputs.{ref_loop_info[0]}.last' or '.history'"
                " instead."
            )
          if ref_stage == stage.name and field_label not in (
              "polling_policy.condition",
              "polling_policy.waiting_instructions",
              "polling_policy.waiting_instructions_template",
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
        status_refs = extract_stage_status_refs(tree)
        for ref_stage in status_refs:
          if ref_stage not in self._stages_by_name:
            raise EngineError(
                f"Stage '{stage.name}' ({field_label}) checks status of"
                f" '{ref_stage}', which is not a stage in this workflow."
                f"{_did_you_mean(ref_stage, self._stages_by_name)}"
            )
          ref_loop_info = self._loop_metadata.stage_to_loop.get(ref_stage)
          if ref_loop_info is not None and ref_loop_info[0] != effective_owner:
            raise EngineError(
                f"Stage '{stage.name}' ({field_label}) cannot check status of"
                f" internal expanded loop stage '{ref_stage}'; check loop stage"
                f" '{ref_loop_info[0]}' instead."
            )
          if ref_stage == stage.name:
            raise EngineError(
                f"Stage '{stage.name}' ({field_label}) cannot check its own"
                " status via stage_status/succeeded/skipped/failed."
            )
          if ref_stage not in ancestors:
            raise EngineError(
                f"Stage '{stage.name}' ({field_label}) checks status of"
                f" '{ref_stage}', which is not an upstream dependency in"
                " `run_after`."
            )
        if (
            self.is_stage_outputs_only(stage.name)
            and field_label == "polling_policy.condition"
        ):
          top_refs = extract_top_level_payload_refs(tree, include_optional=True)
          if stage.name not in output_refs:
            if top_refs:
              scope_reason = (
                  "Under max_concurrency > 1"
                  if outputs_only
                  else "Inside a repeat_until loop"
              )
              raise EngineError(
                  f"Stage '{stage.name}' (polling_policy.condition) reads"
                  f" top-level payload key(s) {sorted(top_refs)!r} without"
                  f" referencing 'payload.outputs.{stage.name}'."
                  f" {scope_reason}, polling ticks write only to"
                  " `payload.outputs.<stage>`, so top-level keys never change"
                  " between ticks and this poll would wait until timeout. Use"
                  f" `payload.outputs.{stage.name}.<key>` instead."
              )
            if output_refs or status_refs:
              upstream_refs = sorted(set(output_refs) | set(status_refs))
              raise EngineError(
                  f"Stage '{stage.name}' (polling_policy.condition) reads only"
                  f" upstream stage output/status {upstream_refs!r} without"
                  f" referencing 'payload.outputs.{stage.name}'. Upstream"
                  " stage outputs and statuses never change between polling"
                  " ticks, so this poll cannot converge. Reference"
                  f" `payload.outputs.{stage.name}.<key>` instead."
              )
