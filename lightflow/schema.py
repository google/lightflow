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

"""Pure-Python schema definitions and YAML/JSON/Textproto loaders for Lightflow OSS.

Provides zero-protoc dataclass models with Protobuf compatibility shims so
workflows can be authored in YAML (.yaml/.yml), JSON (.json), or
Textproto (.textproto) across local CLI and Python environments.
"""

from __future__ import annotations

# pylint: disable=g-import-not-at-top,g-bad-import-order,g-long-ternary,invalid-name,missing-function-docstring,protected-access

import copy
import dataclasses

dataclass = dataclasses.dataclass
field = dataclasses.field
import datetime
import difflib
import enum
import json
import os
import re
from typing import Any, Optional

try:
  import yaml
except ImportError:
  yaml = None


def _opt_int(
    data: dict[str, Any],
    key: str,
    context: str,
    *,
    expected: str = "a whole number of seconds/attempts (an integer)",
) -> Optional[int]:
  """Reads an optional whole-number field, rejecting fractional values.

  `int(0.2)` would silently become 0 and then fail a later range check with a
  misleading "got 0". Report the raw value instead so the author sees what
  they actually wrote.

  Args:
    data: The policy mapping from the manifest.
    key: Field name to read.
    context: Policy name for the error message.
    expected: Human-readable description of the expected integer unit.

  Returns:
    The integer value, or None when the key is absent or null.

  Raises:
    ValueError: The value is a bool, fractional, or otherwise not a whole
      number.
  """
  if key not in data or data[key] is None:
    return None
  raw = data[key]
  if isinstance(raw, bool):
    raise ValueError(f"{context}.{key} must be a whole number, got {raw!r}.")
  if isinstance(raw, int):
    return raw
  if isinstance(raw, float) and raw.is_integer():
    return int(raw)
  if isinstance(raw, str) and raw.strip().lstrip("-").isdigit():
    return int(raw.strip())
  raise ValueError(
      f"{context}.{key} must be {expected}, got {raw!r}. Fractional values are"
      " not supported."
  )


def _reject_unknown_keys(
    data: dict[str, Any], allowed: set[str], context: str
) -> None:
  """Raises ValueError if `data` contains keys outside `allowed`."""
  if not isinstance(data, dict):
    return
  unknown = sorted(set(data.keys()) - allowed)
  if not unknown:
    return
  key = unknown[0]
  matches = difflib.get_close_matches(
      str(key), sorted(allowed), n=1, cutoff=0.6
  )
  hint = f" Did you mean '{matches[0]}'?" if matches else ""
  allowed_list = ", ".join(sorted(allowed))
  raise ValueError(
      f"Unknown field '{key}' in {context}.{hint} Allowed fields:"
      f" {allowed_list}."
  )


def _parse_str_list(raw: Any, context: str) -> list[str]:
  """Parses an optional string or list of strings from a manifest mapping."""
  if raw is None:
    return []
  if isinstance(raw, str):
    return [raw]
  if isinstance(raw, list):
    items: list[str] = []
    for idx, item in enumerate(raw):
      if not isinstance(item, str):
        hint = (
            ' (quote YAML strings containing ": ")'
            if isinstance(item, dict)
            else ""
        )
        raise ValueError(
            f"{context}[{idx}] must be a string, got"
            f" {type(item).__name__} ({item!r}){hint}."
        )
      items.append(item)
    return items
  raise ValueError(
      f"{context} must be a list of strings, got {type(raw).__name__}."
  )


def _parse_opt_str(raw: Any, context: str) -> str:
  """Parses an optional string field, rejecting non-string YAML scalars."""
  if raw is None:
    return ""
  if not isinstance(raw, str):
    raise ValueError(
        f"{context} must be a string, got {type(raw).__name__} ({raw!r})."
    )
  return raw


def _str_or_empty(raw: Any) -> str:
  """Stringifies an optional field without collapsing falsy YAML scalars."""
  if raw is None:
    return ""
  if isinstance(raw, bool):
    return "true" if raw else "false"
  return str(raw)


class TriggerRule(enum.IntEnum):
  """Stage trigger rule evaluating upstream dependencies."""

  ALL_SUCCESS = 0
  ALL_DONE = 1
  NONE_FAILED = 2

  @classmethod
  def Name(cls, val: int | str) -> str:  # pylint: disable=invalid-name
    if isinstance(val, str):
      return val.upper()
    return cls(val).name

  @classmethod
  def from_value(cls, val: Any) -> TriggerRule:
    if isinstance(val, TriggerRule):
      return val
    if val is None or (isinstance(val, str) and not val.strip()):
      return cls.ALL_SUCCESS
    if isinstance(val, int) and not isinstance(val, bool):
      return cls(val)
    if isinstance(val, str):
      norm = val.strip().upper()
      if norm in cls.__members__:
        return cls[norm]
      if norm.isdigit():
        return cls(int(norm))
    raise ValueError(
        f"Unknown trigger_rule {val!r}; expected one of"
        f" {', '.join(cls.__members__)}."
    )


class StampStatus(enum.IntEnum):
  """Execution status recorded on a Passport Stamp."""

  STATUS_UNSPECIFIED = 0
  PENDING = 1
  COMPLETED = 2
  SKIPPED = 3
  FAILED = 4
  PAUSED = 5

  @classmethod
  def Name(cls, val: int | str) -> str:  # pylint: disable=invalid-name
    if isinstance(val, str):
      return val.upper()
    return cls(val).name

  @classmethod
  def from_value(cls, val: Any) -> StampStatus:
    if isinstance(val, StampStatus):
      return val
    if isinstance(val, int) and not isinstance(val, bool):
      return cls(val)
    if isinstance(val, str):
      norm = val.strip().upper()
      if norm in cls.__members__:
        return cls[norm]
      if norm.isdigit():
        return cls(int(norm))
    return cls.STATUS_UNSPECIFIED


class SubagentToolset(enum.IntEnum):
  """Capability boundary for a subagent_action's toolset."""

  TOOLSET_UNSPECIFIED = 0
  READ_WRITE = 1
  READ_ONLY = 2
  NONE = 3

  @classmethod
  def Name(cls, val: int | str) -> str:  # pylint: disable=invalid-name
    if isinstance(val, str):
      return val.upper()
    return cls(val).name

  @classmethod
  def from_value(cls, val: Any) -> SubagentToolset:
    if isinstance(val, SubagentToolset):
      return val
    if val is None or (isinstance(val, str) and not val.strip()):
      return cls.TOOLSET_UNSPECIFIED
    if isinstance(val, int) and not isinstance(val, bool):
      try:
        return cls(val)
      except ValueError as e:
        raise ValueError(
            f"Unknown subagent_action.toolset {val!r}; expected one of"
            f" {', '.join(m for m in cls.__members__ if m != 'TOOLSET_UNSPECIFIED')}."
        ) from e
    if isinstance(val, str):
      norm = val.strip().upper()
      if norm in cls.__members__:
        return cls[norm]
      if norm.isdigit():
        return cls.from_value(int(norm))
    raise ValueError(
        f"Unknown subagent_action.toolset {val!r}; expected one of"
        f" {', '.join(m for m in cls.__members__ if m != 'TOOLSET_UNSPECIFIED')}."
    )


class SubagentWorkspace(enum.IntEnum):
  """Workspace isolation mode for a subagent_action."""

  WORKSPACE_MODE_UNSPECIFIED = 0
  INHERIT = 1
  BRANCH = 2
  SHARE = 3

  @classmethod
  def Name(cls, val: int | str) -> str:  # pylint: disable=invalid-name
    if isinstance(val, str):
      return val.upper()
    return cls(val).name

  @classmethod
  def from_value(cls, val: Any) -> SubagentWorkspace:
    if isinstance(val, SubagentWorkspace):
      return val
    if val is None or (isinstance(val, str) and not val.strip()):
      return cls.WORKSPACE_MODE_UNSPECIFIED
    if isinstance(val, int) and not isinstance(val, bool):
      try:
        return cls(val)
      except ValueError as e:
        raise ValueError(
            f"Unknown subagent_action.workspace {val!r}; expected one of"
            f" {', '.join(m for m in cls.__members__ if m != 'WORKSPACE_MODE_UNSPECIFIED')}."
        ) from e
    if isinstance(val, str):
      norm = val.strip().upper()
      if norm in cls.__members__:
        return cls[norm]
      if norm.isdigit():
        return cls.from_value(int(norm))
    raise ValueError(
        f"Unknown subagent_action.workspace {val!r}; expected one of"
        f" {', '.join(m for m in cls.__members__ if m != 'WORKSPACE_MODE_UNSPECIFIED')}."
    )


class StampReason(enum.IntEnum):
  """Why a stamp was written when it represents a control-flow transition.

  Valid StampStatus pairings: REJECTED/UPSTREAM_FAILED/POLL_YIELD pair with
  FAILED; REARMED/POLL_RESUME/SUBAGENT_DISPATCH/SUBAGENT_REPAIR pair with
  PENDING; PROGRAM_CHANGED pairs with STATUS_UNSPECIFIED (workflow-level audit
  marker with stage_name `"__program__"`).
  """

  REASON_UNSPECIFIED = 0
  REJECTED = 1  # FAILED: an operator declined the gate
  UPSTREAM_FAILED = 2  # FAILED: a dependency failed or was rejected
  POLL_YIELD = 3  # FAILED: a polling stage yielded control back
  REARMED = 4  # PENDING: re-armed for retry/cascade (outputs stale)
  POLL_RESUME = 5  # PENDING: queued to continue a yielded poll
  SUBAGENT_DISPATCH = (
      6  # PENDING: dispatched to external subagent runner (exit 6)
  )
  SUBAGENT_REPAIR = (
      7  # PENDING: queued to re-dispatch a subagent after validation fail
  )
  PROGRAM_CHANGED = (
      8  # STATUS_UNSPECIFIED: manifest or action code changed mid-run
  )

  @classmethod
  def Name(cls, val: int | str) -> str:  # pylint: disable=invalid-name
    if isinstance(val, str):
      return val.upper()
    return cls(val).name

  @classmethod
  def from_value(cls, val: Any) -> StampReason:
    if isinstance(val, StampReason):
      return val
    if isinstance(val, int) and not isinstance(val, bool):
      try:
        return cls(val)
      except ValueError:
        return cls.REASON_UNSPECIFIED
    if isinstance(val, str):
      norm = val.strip().upper()
      if norm in cls.__members__:
        return cls[norm]
      if norm.isdigit():
        try:
          return cls(int(norm))
        except ValueError:
          return cls.REASON_UNSPECIFIED
    return cls.REASON_UNSPECIFIED


class Resolution(enum.IntEnum):
  """Operator action resolution outcome."""

  RESOLUTION_UNSPECIFIED = 0
  APPROVE = 1
  REJECT = 2

  @classmethod
  def Name(cls, val: int | str) -> str:  # pylint: disable=invalid-name
    if isinstance(val, str):
      return val.upper()
    return cls(val).name

  @classmethod
  def from_value(cls, val: Any) -> Resolution:
    if isinstance(val, Resolution):
      return val
    if val is None or (isinstance(val, str) and not val.strip()):
      return cls.RESOLUTION_UNSPECIFIED
    if isinstance(val, int) and not isinstance(val, bool):
      return cls(val)
    if isinstance(val, str):
      norm = val.strip().upper()
      if norm in cls.__members__:
        return cls[norm]
      if norm.isdigit():
        return cls(int(norm))
    raise ValueError(
        f"Unknown resolution {val!r}; expected one of"
        f" {', '.join(cls.__members__)}."
    )


class TimestampValue:
  """Lightweight ISO-8601 UTC timestamp with Protobuf Timestamp compatibility."""

  def __init__(self, iso_string: Optional[str] = None):
    self._iso: str = iso_string or ""

  def GetCurrentTime(self) -> None:  # pylint: disable=invalid-name
    now = datetime.datetime.now(datetime.timezone.utc)
    self._iso = now.strftime("%Y-%m-%dT%H:%M:%S.%fZ")

  def CopyFrom(self, other: TimestampValue | str) -> None:  # pylint: disable=invalid-name
    if isinstance(other, TimestampValue):
      self._iso = other._iso
    else:
      self._iso = str(other)

  def ToJsonString(self) -> str:  # pylint: disable=invalid-name
    if not self._iso:
      self.GetCurrentTime()
    return self._iso

  def __str__(self) -> str:
    return self.ToJsonString()

  def __repr__(self) -> str:
    return f"TimestampValue({self._iso!r})"


class StructDict(dict):
  """Dictionary wrapper with Protobuf Struct compatibility shims."""

  @property
  def fields(self) -> dict[str, Any]:
    return self

  def Clear(self) -> None:  # pylint: disable=invalid-name
    self.clear()

  def CopyFrom(self, other: dict[str, Any]) -> None:  # pylint: disable=invalid-name
    copied = copy.deepcopy(dict(other))
    self.clear()
    self.update(copied)

  def to_dict(self) -> dict[str, Any]:
    return copy.deepcopy(dict(self))


@dataclass
class PythonAction:
  """Runs a registered Python function in the engine registry."""

  action_id: str = ""
  static_kwargs: StructDict = field(default_factory=StructDict)
  dry_run_output: Optional[dict[str, Any]] = None

  def __post_init__(self) -> None:
    if not isinstance(self.static_kwargs, StructDict):
      self.static_kwargs = StructDict(self.static_kwargs or {})
    if self.dry_run_output is not None and not isinstance(
        self.dry_run_output, StructDict
    ):
      if not isinstance(self.dry_run_output, dict):
        raise ValueError(
            "PythonAction.dry_run_output must be a mapping (dict), got"
            f" {type(self.dry_run_output).__name__}."
        )
      self.dry_run_output = StructDict(self.dry_run_output)

  def HasField(self, name: str) -> bool:  # pylint: disable=invalid-name
    if name == "action_id":
      return bool(self.action_id)
    if name == "static_kwargs":
      return bool(self.static_kwargs)
    if name == "dry_run_output":
      return self.dry_run_output is not None
    return False

  def to_dict(self) -> dict[str, Any]:
    res: dict[str, Any] = {"action_id": self.action_id}
    if self.static_kwargs:
      res["static_kwargs"] = dict(self.static_kwargs)
    if self.dry_run_output is not None:
      res["dry_run_output"] = dict(self.dry_run_output)
    return res

  @classmethod
  def from_dict(cls, data: dict[str, Any]) -> PythonAction:
    if not data:
      return cls()
    _reject_unknown_keys(
        data, {"action_id", "static_kwargs", "dry_run_output"}, "PythonAction"
    )
    raw_kwargs = data.get("static_kwargs") or {}
    normalized_kwargs = _unwrap_proto_struct_fields(raw_kwargs)
    dry_run_output: Optional[StructDict] = None
    if "dry_run_output" in data and data["dry_run_output"] is not None:
      raw_dry = data["dry_run_output"]
      if not isinstance(raw_dry, dict):
        raise ValueError(
            "PythonAction.dry_run_output must be a mapping (dict), got"
            f" {type(raw_dry).__name__}."
        )
      dry_run_output = StructDict(_unwrap_proto_struct_fields(raw_dry))
    return cls(
        action_id=_str_or_empty(data.get("action_id")),
        static_kwargs=StructDict(normalized_kwargs),
        dry_run_output=dry_run_output,
    )


@dataclass
class OperatorAction:
  """Pauses execution and waits for operator/agent approval and payload."""

  instructions: str = ""
  instructions_template: str = ""
  json_schema: str = ""

  def HasField(self, name: str) -> bool:  # pylint: disable=invalid-name
    val = getattr(self, name, None)
    return bool(val)

  def to_dict(self) -> dict[str, Any]:
    res: dict[str, Any] = {}
    if self.instructions or not self.instructions_template:
      res["instructions"] = self.instructions
    if self.instructions_template:
      res["instructions_template"] = self.instructions_template
    if self.json_schema:
      res["json_schema"] = self.json_schema
    return res

  @classmethod
  def from_dict(cls, data: dict[str, Any]) -> OperatorAction:
    if not data:
      return cls()
    _reject_unknown_keys(
        data,
        {"instructions", "instructions_template", "json_schema"},
        "OperatorAction",
    )
    schema_val = data.get("json_schema")
    if isinstance(schema_val, dict):
      schema_val = json.dumps(schema_val)
    return cls(
        instructions=_str_or_empty(data.get("instructions")),
        instructions_template=_str_or_empty(data.get("instructions_template")),
        json_schema=_str_or_empty(schema_val),
    )


@dataclass
class SubagentAction:
  """Dispatches an isolated subagent with controlled context, files, and toolset."""

  Toolset = SubagentToolset  # Class-level alias for Protobuf compatibility
  TOOLSET_UNSPECIFIED = SubagentToolset.TOOLSET_UNSPECIFIED
  READ_WRITE = SubagentToolset.READ_WRITE
  READ_ONLY = SubagentToolset.READ_ONLY
  NONE = SubagentToolset.NONE

  WorkspaceMode = (
      SubagentWorkspace  # Class-level alias for Protobuf compatibility
  )
  WORKSPACE_MODE_UNSPECIFIED = SubagentWorkspace.WORKSPACE_MODE_UNSPECIFIED
  INHERIT = SubagentWorkspace.INHERIT
  BRANCH = SubagentWorkspace.BRANCH
  SHARE = SubagentWorkspace.SHARE

  prompt: str = ""
  prompt_template: str = ""
  json_schema: str = ""
  context_files: list[str] = field(default_factory=list)
  toolset: SubagentToolset = SubagentToolset.TOOLSET_UNSPECIFIED
  role: str = ""
  role_template: str = ""
  subagent_type: str = ""
  workspace: SubagentWorkspace = SubagentWorkspace.WORKSPACE_MODE_UNSPECIFIED
  model: str = ""
  inherit_context: bool = False
  max_repairs: Optional[int] = None

  def HasField(self, name: str) -> bool:  # pylint: disable=invalid-name
    if name == "toolset":
      return self.toolset != SubagentToolset.TOOLSET_UNSPECIFIED
    if name == "workspace":
      return self.workspace != SubagentWorkspace.WORKSPACE_MODE_UNSPECIFIED
    if name == "inherit_context":
      return bool(self.inherit_context)
    if name == "max_repairs":
      return self.max_repairs is not None
    val = getattr(self, name, None)
    return bool(val)

  def to_dict(self) -> dict[str, Any]:
    res: dict[str, Any] = {}
    if self.prompt:
      res["prompt"] = self.prompt
    if self.prompt_template:
      res["prompt_template"] = self.prompt_template
    if self.json_schema:
      res["json_schema"] = self.json_schema
    if self.context_files:
      res["context_files"] = list(self.context_files)
    if self.toolset != SubagentToolset.TOOLSET_UNSPECIFIED:
      res["toolset"] = SubagentToolset.Name(self.toolset)
    if self.role:
      res["role"] = self.role
    if self.role_template:
      res["role_template"] = self.role_template
    if self.subagent_type:
      res["subagent_type"] = self.subagent_type
    if self.workspace != SubagentWorkspace.WORKSPACE_MODE_UNSPECIFIED:
      res["workspace"] = SubagentWorkspace.Name(self.workspace)
    if self.model:
      res["model"] = self.model
    if self.inherit_context:
      res["inherit_context"] = True
    if self.max_repairs is not None:
      res["max_repairs"] = self.max_repairs
    return res

  @classmethod
  def from_dict(cls, data: dict[str, Any]) -> SubagentAction:
    if not data:
      return cls()
    if not isinstance(data, dict):
      raise ValueError(
          f"SubagentAction must be a mapping, got {type(data).__name__}."
      )
    _reject_unknown_keys(
        data,
        {
            "prompt",
            "prompt_template",
            "json_schema",
            "context_files",
            "toolset",
            "role",
            "role_template",
            "subagent_type",
            "workspace",
            "model",
            "inherit_context",
            "max_repairs",
        },
        "SubagentAction",
    )
    schema_val = data.get("json_schema", "")
    if isinstance(schema_val, dict):
      schema_val = json.dumps(schema_val)
    raw_files = data.get("context_files")
    if raw_files is None:
      context_files: list[str] = []
    elif isinstance(raw_files, str):
      context_files = [raw_files]
    elif isinstance(raw_files, list):
      context_files = []
      for idx, item in enumerate(raw_files):
        if not isinstance(item, str):
          raise ValueError(
              f"SubagentAction.context_files[{idx}] must be an expression"
              f" string, got {type(item).__name__} ({item!r})."
          )
        context_files.append(item)
    else:
      raise ValueError(
          "SubagentAction.context_files must be a list of expression strings,"
          f" got {type(raw_files).__name__}."
      )
    raw_inherit = data.get("inherit_context", False)
    if not isinstance(raw_inherit, bool):
      raise ValueError(
          "SubagentAction.inherit_context must be a boolean, got"
          f" {raw_inherit!r}."
      )
    if "toolset" in data and data["toolset"] is None:
      raise ValueError(
          "SubagentAction.toolset cannot be null; omit it for READ_WRITE or"
          " specify 'READ_WRITE', 'READ_ONLY', or 'NONE'."
      )
    if "workspace" in data and data["workspace"] is None:
      raise ValueError(
          "SubagentAction.workspace cannot be null; omit it for INHERIT or"
          " specify 'INHERIT', 'BRANCH', or 'SHARE'."
      )
    return cls(
        prompt=_str_or_empty(data.get("prompt")),
        prompt_template=_str_or_empty(data.get("prompt_template")),
        json_schema=_str_or_empty(schema_val),
        context_files=context_files,
        toolset=SubagentToolset.from_value(
            data.get("toolset", SubagentToolset.TOOLSET_UNSPECIFIED)
        ),
        role=_str_or_empty(data.get("role")),
        role_template=_str_or_empty(data.get("role_template")),
        subagent_type=_str_or_empty(data.get("subagent_type")),
        workspace=SubagentWorkspace.from_value(
            data.get("workspace", SubagentWorkspace.WORKSPACE_MODE_UNSPECIFIED)
        ),
        model=_str_or_empty(data.get("model")),
        inherit_context=raw_inherit,
        max_repairs=_opt_int(
            data,
            "max_repairs",
            "SubagentAction",
            expected="a whole number of repair attempts (an integer)",
        ),
    )


@dataclass
class RetryPolicy:
  """Stage retry configuration with exponential backoff."""

  max_attempts: Optional[int] = None
  initial_backoff_seconds: Optional[int] = None
  backoff_multiplier: Optional[float] = None

  def HasField(self, name: str) -> bool:  # pylint: disable=invalid-name
    return getattr(self, name, None) is not None

  def to_dict(self) -> dict[str, Any]:
    res: dict[str, Any] = {}
    if self.max_attempts is not None:
      res["max_attempts"] = self.max_attempts
    if self.initial_backoff_seconds is not None:
      res["initial_backoff_seconds"] = self.initial_backoff_seconds
    if self.backoff_multiplier is not None:
      res["backoff_multiplier"] = self.backoff_multiplier
    return res

  @classmethod
  def from_dict(cls, data: dict[str, Any]) -> RetryPolicy:
    if not data:
      return cls()
    _reject_unknown_keys(
        data,
        {"max_attempts", "initial_backoff_seconds", "backoff_multiplier"},
        "RetryPolicy",
    )
    return cls(
        max_attempts=_opt_int(data, "max_attempts", "RetryPolicy"),
        initial_backoff_seconds=_opt_int(
            data, "initial_backoff_seconds", "RetryPolicy"
        ),
        backoff_multiplier=(
            float(data["backoff_multiplier"])
            if "backoff_multiplier" in data
            and data["backoff_multiplier"] is not None
            else None
        ),
    )


@dataclass
class PollingPolicy:
  """Re-executes stage periodically until a condition evaluates to true."""

  condition: str = ""
  interval_seconds: Optional[int] = None
  timeout_seconds: Optional[int] = None
  max_attempts: Optional[int] = None
  poll_tick_action: Optional[PythonAction] = None
  waiting_instructions: str = ""
  waiting_instructions_template: str = ""

  def HasField(self, name: str) -> bool:  # pylint: disable=invalid-name
    val = getattr(self, name, None)
    if name == "poll_tick_action":
      return val is not None and bool(val.action_id)
    if name in ("waiting_instructions", "waiting_instructions_template"):
      return bool(val)
    return val is not None

  def to_dict(self) -> dict[str, Any]:
    res: dict[str, Any] = {"condition": self.condition}
    if self.interval_seconds is not None:
      res["interval_seconds"] = self.interval_seconds
    if self.timeout_seconds is not None:
      res["timeout_seconds"] = self.timeout_seconds
    if self.max_attempts is not None:
      res["max_attempts"] = self.max_attempts
    if self.poll_tick_action and self.poll_tick_action.action_id:
      res["poll_tick_action"] = self.poll_tick_action.to_dict()
    if self.waiting_instructions:
      res["waiting_instructions"] = self.waiting_instructions
    if self.waiting_instructions_template:
      res["waiting_instructions_template"] = self.waiting_instructions_template
    return res

  @classmethod
  def from_dict(cls, data: dict[str, Any]) -> PollingPolicy:
    if not data:
      return cls()
    _reject_unknown_keys(
        data,
        {
            "condition",
            "interval_seconds",
            "timeout_seconds",
            "max_attempts",
            "poll_tick_action",
            "waiting_instructions",
            "waiting_instructions_template",
        },
        "PollingPolicy",
    )
    tick = data.get("poll_tick_action")
    return cls(
        condition=_str_or_empty(data.get("condition")),
        interval_seconds=_opt_int(data, "interval_seconds", "PollingPolicy"),
        timeout_seconds=_opt_int(data, "timeout_seconds", "PollingPolicy"),
        max_attempts=_opt_int(data, "max_attempts", "PollingPolicy"),
        poll_tick_action=(
            PythonAction.from_dict(tick) if isinstance(tick, dict) else None
        ),
        waiting_instructions=_str_or_empty(data.get("waiting_instructions")),
        waiting_instructions_template=_str_or_empty(
            data.get("waiting_instructions_template")
        ),
    )


class MaxIterationsPolicy(enum.IntEnum):
  """Behavior when `repeat_until` finishes `max_iterations` without `until`."""

  MAX_ITERATIONS_POLICY_UNSPECIFIED = 0
  COMPLETE = 1
  FAIL = 2

  @classmethod
  def Name(cls, val: int | str) -> str:  # pylint: disable=invalid-name
    if isinstance(val, str):
      return val.upper()
    return cls(val).name

  @classmethod
  def from_value(cls, val: Any) -> MaxIterationsPolicy:
    if isinstance(val, MaxIterationsPolicy):
      return val
    if val is None or (isinstance(val, str) and not val.strip()):
      return cls.MAX_ITERATIONS_POLICY_UNSPECIFIED
    if isinstance(val, int) and not isinstance(val, bool):
      try:
        return cls(val)
      except ValueError:
        pass
    if isinstance(val, str):
      norm = val.strip().upper()
      if norm in cls.__members__:
        return cls[norm]
      if norm.isdigit():
        try:
          return cls(int(norm))
        except ValueError:
          pass
    raise ValueError(
        f"Unknown on_max_iterations policy {val!r}; expected one of"
        " COMPLETE, FAIL."
    )


@dataclass
class RepeatUntilBlock:
  """Bounded compile-time desugared loop block attached to a Stage."""

  MaxIterationsPolicy = MaxIterationsPolicy
  MAX_ITERATIONS_POLICY_UNSPECIFIED = (
      MaxIterationsPolicy.MAX_ITERATIONS_POLICY_UNSPECIFIED
  )
  COMPLETE = MaxIterationsPolicy.COMPLETE
  FAIL = MaxIterationsPolicy.FAIL

  max_iterations: int = 0
  until: str = ""
  stages: list[Stage] = field(default_factory=list)
  iteration_vars: dict[str, list[Any]] = field(default_factory=dict)
  on_max_iterations: MaxIterationsPolicy = (
      MaxIterationsPolicy.MAX_ITERATIONS_POLICY_UNSPECIFIED
  )
  include_history: bool = False

  def HasField(self, name: str) -> bool:  # pylint: disable=invalid-name
    val = getattr(self, name, None)
    if name == "include_history":
      return bool(val)
    if name == "on_max_iterations":
      return val != MaxIterationsPolicy.MAX_ITERATIONS_POLICY_UNSPECIFIED
    return bool(val)

  def to_dict(self) -> dict[str, Any]:
    res: dict[str, Any] = {}
    if self.max_iterations:
      res["max_iterations"] = self.max_iterations
    if self.until:
      res["until"] = self.until
    if self.stages:
      res["stages"] = [s.to_dict() for s in self.stages]
    if self.iteration_vars:
      res["iteration_vars"] = {
          k: copy.deepcopy(v) for k, v in self.iteration_vars.items()
      }
    if (
        self.on_max_iterations
        != MaxIterationsPolicy.MAX_ITERATIONS_POLICY_UNSPECIFIED
    ):
      res["on_max_iterations"] = MaxIterationsPolicy.Name(
          self.on_max_iterations
      )
    if self.include_history:
      res["include_history"] = True
    return res

  @classmethod
  def from_dict(cls, data: dict[str, Any]) -> RepeatUntilBlock:
    if not data:
      return cls()
    _reject_unknown_keys(
        data,
        {
            "max_iterations",
            "until",
            "stages",
            "iteration_vars",
            "on_max_iterations",
            "include_history",
        },
        "RepeatUntilBlock",
    )
    max_iters = _opt_int(
        data,
        "max_iterations",
        "RepeatUntilBlock",
        expected="a whole number (an integer)",
    )
    raw_stages = data.get("stages")
    stages_list: list[Stage] = []
    if raw_stages is not None:
      if not isinstance(raw_stages, list):
        raise ValueError(
            "RepeatUntilBlock.stages must be a list of stages, got"
            f" {type(raw_stages).__name__}."
        )
      for item in raw_stages:
        if isinstance(item, dict):
          stages_list.append(Stage.from_dict(item))
        elif isinstance(item, Stage):
          stages_list.append(item)
        else:
          raise ValueError(
              "RepeatUntilBlock.stages entries must be stage mappings, got"
              f" {type(item).__name__}."
          )
    raw_vars = parsers.unwrap_proto_list_map(data.get("iteration_vars"))
    parsed_vars: dict[str, list[Any]] = {}
    for k, v in raw_vars.items():
      if not isinstance(k, str):
        raise ValueError(
            "RepeatUntilBlock.iteration_vars keys must be strings, got"
            f" {type(k).__name__}."
        )
      if not isinstance(v, list):
        raise ValueError(
            f"RepeatUntilBlock.iteration_vars['{k}'] must be a list, got"
            f" {type(v).__name__}."
        )
      parsed_vars[k] = copy.deepcopy(v)
    raw_hist = data.get("include_history", False)
    if raw_hist is None:
      raw_hist = False
    if not isinstance(raw_hist, bool):
      raise ValueError(
          "RepeatUntilBlock.include_history must be a boolean, got"
          f" {raw_hist!r}."
      )
    return cls(
        max_iterations=0 if max_iters is None else max_iters,
        until=_parse_opt_str(data.get("until"), "RepeatUntilBlock.until"),
        stages=stages_list,
        iteration_vars=parsed_vars,
        on_max_iterations=MaxIterationsPolicy.from_value(
            data.get(
                "on_max_iterations",
                MaxIterationsPolicy.MAX_ITERATIONS_POLICY_UNSPECIFIED,
            )
        ),
        include_history=raw_hist,
    )


@dataclass
class Stage:
  """A single stage node in a Lightflow DAG."""

  TriggerRule = TriggerRule  # Class-level alias for Protobuf compatibility

  name: str = ""
  description: str = ""
  run_after: list[str] = field(default_factory=list)
  python_action: Optional[PythonAction] = None
  operator_action: Optional[OperatorAction] = None
  subagent_action: Optional[SubagentAction] = None
  repeat_until: Optional[RepeatUntilBlock] = None
  run_if: str = ""
  trigger_rule: TriggerRule = TriggerRule.ALL_SUCCESS
  retry_policy: Optional[RetryPolicy] = None
  polling_policy: Optional[PollingPolicy] = None
  rollback_action: Optional[PythonAction] = None
  metadata: dict[str, str] = field(default_factory=dict)
  timeout_seconds: Optional[int] = None
  post_condition: str = ""
  protected_paths: list[str] = field(default_factory=list)
  effects: list[str] = field(default_factory=list)

  def HasField(self, name: str) -> bool:  # pylint: disable=invalid-name
    val = getattr(self, name, None)
    if name in ("python_action", "rollback_action"):
      return val is not None and bool(val.action_id)
    if name in ("operator_action", "subagent_action", "repeat_until"):
      return val is not None
    if name in ("retry_policy", "polling_policy"):
      return val is not None
    if name == "timeout_seconds":
      return val is not None
    return bool(val)

  def to_dict(self) -> dict[str, Any]:
    res: dict[str, Any] = {"name": self.name}
    if self.description:
      res["description"] = self.description
    if self.run_after:
      res["run_after"] = list(self.run_after)
    if self.HasField("python_action") and self.python_action:
      res["python_action"] = self.python_action.to_dict()
    if self.HasField("operator_action") and self.operator_action:
      res["operator_action"] = self.operator_action.to_dict()
    if self.HasField("subagent_action") and self.subagent_action:
      res["subagent_action"] = self.subagent_action.to_dict()
    if self.HasField("repeat_until") and self.repeat_until:
      res["repeat_until"] = self.repeat_until.to_dict()
    if self.run_if:
      res["run_if"] = self.run_if
    if self.trigger_rule != TriggerRule.ALL_SUCCESS:
      res["trigger_rule"] = TriggerRule.Name(self.trigger_rule)
    if self.HasField("retry_policy") and self.retry_policy:
      res["retry_policy"] = self.retry_policy.to_dict()
    if self.HasField("polling_policy") and self.polling_policy:
      res["polling_policy"] = self.polling_policy.to_dict()
    if self.HasField("rollback_action") and self.rollback_action:
      res["rollback_action"] = self.rollback_action.to_dict()
    if self.metadata:
      res["metadata"] = dict(self.metadata)
    if self.timeout_seconds is not None:
      res["timeout_seconds"] = self.timeout_seconds
    if self.post_condition:
      res["post_condition"] = self.post_condition
    if self.protected_paths:
      res["protected_paths"] = list(self.protected_paths)
    if self.effects:
      res["effects"] = list(self.effects)
    return res

  @classmethod
  def from_dict(cls, data: dict[str, Any]) -> Stage:
    if not data:
      return cls()
    _reject_unknown_keys(
        data,
        {
            "name",
            "description",
            "run_after",
            "python_action",
            "operator_action",
            "subagent_action",
            "repeat_until",
            "run_if",
            "trigger_rule",
            "retry_policy",
            "polling_policy",
            "rollback_action",
            "metadata",
            "timeout_seconds",
            "post_condition",
            "protected_paths",
            "effects",
        },
        f"Stage '{data.get('name', '<unnamed>')}'",
    )
    run_after_raw = data.get("run_after") or []
    if isinstance(run_after_raw, str):
      run_after = [run_after_raw]
    else:
      run_after = [str(x) for x in run_after_raw]

    py_act = data.get("python_action")
    op_act = data.get("operator_action")
    sub_act = data.get("subagent_action")
    rep_block = data.get("repeat_until")
    if sub_act is not None and not isinstance(sub_act, dict):
      raise ValueError(
          f"Stage '{data.get('name', '<unnamed>')}': subagent_action must be a"
          f" mapping, got {type(sub_act).__name__}."
      )
    if rep_block is not None and not isinstance(rep_block, dict):
      raise ValueError(
          f"Stage '{data.get('name', '<unnamed>')}': repeat_until must be a"
          f" mapping, got {type(rep_block).__name__}."
      )
    if rep_block is not None:
      for other_name, other_val in (
          ("python_action", py_act),
          ("operator_action", op_act),
          ("subagent_action", sub_act),
      ):
        if other_val is not None:
          raise ValueError(
              f"Stage '{data.get('name', '<unnamed>')}': cannot combine"
              f" repeat_until with {other_name}; attach actions to inner"
              " repeat_until.stages."
          )
    retry = data.get("retry_policy")
    poll = data.get("polling_policy")
    rollback = data.get("rollback_action")

    return cls(
        name=_str_or_empty(data.get("name")),
        description=_str_or_empty(data.get("description")),
        run_after=run_after,
        python_action=(
            PythonAction.from_dict(py_act)
            if isinstance(py_act, dict)
            else (
                PythonAction(action_id=str(py_act))
                if isinstance(py_act, str)
                else None
            )
        ),
        operator_action=(
            OperatorAction.from_dict(op_act)
            if isinstance(op_act, dict)
            else None
        ),
        subagent_action=(
            SubagentAction.from_dict(sub_act)
            if isinstance(sub_act, dict)
            else None
        ),
        repeat_until=(
            RepeatUntilBlock.from_dict(rep_block)
            if isinstance(rep_block, dict)
            else None
        ),
        run_if=_str_or_empty(data.get("run_if")),
        trigger_rule=TriggerRule.from_value(
            data.get("trigger_rule", TriggerRule.ALL_SUCCESS)
        ),
        retry_policy=(
            RetryPolicy.from_dict(retry) if isinstance(retry, dict) else None
        ),
        polling_policy=(
            PollingPolicy.from_dict(poll) if isinstance(poll, dict) else None
        ),
        rollback_action=(
            PythonAction.from_dict(rollback)
            if isinstance(rollback, dict)
            else (
                PythonAction(action_id=str(rollback))
                if isinstance(rollback, str)
                else None
            )
        ),
        metadata={
            str(k): str(v) for k, v in (data.get("metadata") or {}).items()
        },
        timeout_seconds=_opt_int(
            data, "timeout_seconds", f"Stage '{data.get('name', '?')}'"
        ),
        post_condition=_parse_opt_str(
            data.get("post_condition"),
            f"Stage '{data.get('name', '?')}'.post_condition",
        ),
        protected_paths=_parse_str_list(
            data.get("protected_paths"),
            f"Stage '{data.get('name', '?')}'.protected_paths",
        ),
        effects=_parse_str_list(
            data.get("effects"),
            f"Stage '{data.get('name', '?')}'.effects",
        ),
    )


@dataclass
class ActionDefinition:
  """Maps an action ID to a fully-qualified Python callable import path."""

  id: str = ""
  python_import: str = ""

  def to_dict(self) -> dict[str, Any]:
    return {"id": self.id, "python_import": self.python_import}

  @classmethod
  def from_dict(cls, data: dict[str, Any]) -> ActionDefinition:
    if not data:
      return cls()
    _reject_unknown_keys(data, {"id", "python_import"}, "ActionDefinition")
    return cls(
        id=_str_or_empty(data.get("id")),
        python_import=_str_or_empty(data.get("python_import")),
    )


@dataclass
class Lightflow:
  """Top-level Lightflow DAG manifest definition."""

  name: str = ""
  description: str = ""
  actions: list[ActionDefinition] = field(default_factory=list)
  stages: list[Stage] = field(default_factory=list)
  metadata: dict[str, str] = field(default_factory=dict)
  runner_target: str = ""
  strict_expressions: bool = False
  secret_keys: list[str] = field(default_factory=list)
  max_concurrency: Optional[int] = None
  protected_paths: list[str] = field(default_factory=list)

  def HasField(self, name: str) -> bool:  # pylint: disable=invalid-name
    val = getattr(self, name, None)
    if name == "max_concurrency":
      return val is not None
    return bool(val)

  def to_dict(self) -> dict[str, Any]:
    res: dict[str, Any] = {"name": self.name}
    if self.description:
      res["description"] = self.description
    if self.actions:
      res["actions"] = [a.to_dict() for a in self.actions]
    if self.stages:
      res["stages"] = [s.to_dict() for s in self.stages]
    if self.metadata:
      res["metadata"] = dict(self.metadata)
    if self.runner_target:
      res["runner_target"] = self.runner_target
    if self.strict_expressions:
      res["strict_expressions"] = True
    if self.secret_keys:
      res["secret_keys"] = list(self.secret_keys)
    if self.max_concurrency is not None:
      res["max_concurrency"] = self.max_concurrency
    if self.protected_paths:
      res["protected_paths"] = list(self.protected_paths)
    return res

  @classmethod
  def from_dict(cls, data: dict[str, Any]) -> Lightflow:
    if not data:
      return cls()
    _reject_unknown_keys(
        data,
        {
            "name",
            "description",
            "actions",
            "stages",
            "metadata",
            "runner_target",
            "strict_expressions",
            "secret_keys",
            "max_concurrency",
            "protected_paths",
        },
        "Lightflow",
    )
    raw_actions = data.get("actions") or []
    actions_list: list[ActionDefinition] = []
    if isinstance(raw_actions, dict):
      # Allow shorthand dict in YAML: actions: {fetch_rows: my_pkg.fetch_rows}
      for act_id, py_imp in raw_actions.items():
        if isinstance(py_imp, str):
          actions_list.append(
              ActionDefinition(id=str(act_id), python_import=py_imp)
          )
        elif isinstance(py_imp, dict):
          _reject_unknown_keys(
              py_imp, {"python_import"}, f"ActionDefinition '{act_id}'"
          )
          actions_list.append(
              ActionDefinition(
                  id=str(act_id),
                  python_import=_str_or_empty(py_imp.get("python_import")),
              )
          )
    elif isinstance(raw_actions, list):
      for item in raw_actions:
        if isinstance(item, dict):
          actions_list.append(ActionDefinition.from_dict(item))
        elif isinstance(item, ActionDefinition):
          actions_list.append(item)

    raw_stages = data.get("stages") or []
    stages_list: list[Stage] = []
    if isinstance(raw_stages, list):
      for s in raw_stages:
        if isinstance(s, dict):
          stages_list.append(Stage.from_dict(s))
        elif isinstance(s, Stage):
          stages_list.append(s)

    raw_secret_keys = data.get("secret_keys") or []
    if isinstance(raw_secret_keys, str):
      raw_secret_keys = [raw_secret_keys]

    return cls(
        name=_str_or_empty(data.get("name")),
        description=_str_or_empty(data.get("description")),
        actions=actions_list,
        stages=stages_list,
        metadata={
            str(k): str(v) for k, v in (data.get("metadata") or {}).items()
        },
        runner_target=_str_or_empty(data.get("runner_target")),
        strict_expressions=bool(data.get("strict_expressions", False)),
        secret_keys=[str(k) for k in raw_secret_keys],
        max_concurrency=_opt_int(
            data,
            "max_concurrency",
            "Lightflow",
            expected="a whole number (an integer)",
        ),
        protected_paths=_parse_str_list(
            data.get("protected_paths"), "Lightflow.protected_paths"
        ),
    )


@dataclass
class Stamp:
  """Append-only audit record of entering or exiting a workflow stage."""

  Status = StampStatus  # Class-level alias for Protobuf compatibility
  STATUS_UNSPECIFIED = StampStatus.STATUS_UNSPECIFIED
  PENDING = StampStatus.PENDING
  COMPLETED = StampStatus.COMPLETED
  SKIPPED = StampStatus.SKIPPED
  FAILED = StampStatus.FAILED
  PAUSED = StampStatus.PAUSED
  Reason = StampReason  # Class-level alias for Protobuf compatibility
  REASON_UNSPECIFIED = StampReason.REASON_UNSPECIFIED
  REJECTED = StampReason.REJECTED
  UPSTREAM_FAILED = StampReason.UPSTREAM_FAILED
  POLL_YIELD = StampReason.POLL_YIELD
  REARMED = StampReason.REARMED
  POLL_RESUME = StampReason.POLL_RESUME
  SUBAGENT_DISPATCH = StampReason.SUBAGENT_DISPATCH
  SUBAGENT_REPAIR = StampReason.SUBAGENT_REPAIR
  PROGRAM_CHANGED = StampReason.PROGRAM_CHANGED

  stage_name: str = ""
  status: StampStatus = StampStatus.STATUS_UNSPECIFIED
  timestamp: TimestampValue = field(default_factory=TimestampValue)
  message: str = ""
  instructions: str = ""
  resume_command: str = ""
  reason: StampReason = StampReason.REASON_UNSPECIFIED
  dispatch_id: str = ""

  def to_dict(self) -> dict[str, Any]:
    res: dict[str, Any] = {
        "stage_name": self.stage_name,
        "status": StampStatus.Name(self.status),
        "timestamp": self.timestamp.ToJsonString(),
    }
    if self.message:
      res["message"] = self.message
    if self.instructions:
      res["instructions"] = self.instructions
    if self.resume_command:
      res["resume_command"] = self.resume_command
    if self.reason:
      res["reason"] = StampReason.Name(self.reason)
    if self.dispatch_id:
      res["dispatch_id"] = self.dispatch_id
    return res

  @classmethod
  def from_dict(cls, data: dict[str, Any]) -> Stamp:
    return cls(
        stage_name=str(data.get("stage_name") or data.get("stageName") or ""),
        status=StampStatus.from_value(
            data.get("status", StampStatus.STATUS_UNSPECIFIED)
        ),
        timestamp=TimestampValue(str(data.get("timestamp", ""))),
        message=str(data.get("message", "")),
        instructions=str(data.get("instructions", "")),
        resume_command=str(
            data.get("resume_command") or data.get("resumeCommand") or ""
        ),
        reason=StampReason.from_value(
            data.get("reason", StampReason.REASON_UNSPECIFIED)
        ),
        dispatch_id=str(
            data.get("dispatch_id") or data.get("dispatchId") or ""
        ),
    )


class StampList(list):
  """Repeated Stamp container supporting Protobuf `.add()` syntax."""

  def add(self, **kwargs: Any) -> Stamp:
    stamp = Stamp(**kwargs)
    self.append(stamp)
    return stamp


PASSPORT_FORMAT_VERSION = 1


@dataclass
class Passport:
  """The state ledger passed between stages as payload carrier and stamp log."""

  Stamp = Stamp  # Class-level alias for Protobuf compatibility

  payload: StructDict = field(default_factory=StructDict)
  stamps: StampList = field(default_factory=StampList)
  # Recorded on first `start` so `list`/`status` can label and locate runs.
  lightflow_name: str = ""
  lightflow_path: str = ""
  passport_version: int = PASSPORT_FORMAT_VERSION
  protected_path_snapshots: dict[str, str] = field(default_factory=dict)
  program_digests: dict[str, str] = field(default_factory=dict)

  def __post_init__(self) -> None:
    if not isinstance(self.payload, StructDict):
      self.payload = StructDict(self.payload or {})
    if not isinstance(self.stamps, StampList):
      self.stamps = StampList(
          s if isinstance(s, Stamp) else Stamp.from_dict(s)
          for s in self.stamps or []
      )
    if not isinstance(self.protected_path_snapshots, dict):
      self.protected_path_snapshots = {}
    if not isinstance(self.program_digests, dict):
      self.program_digests = {}

  def to_dict(self) -> dict[str, Any]:
    res: dict[str, Any] = {
        "passport_version": self.passport_version or PASSPORT_FORMAT_VERSION
    }
    if self.payload:
      res["payload"] = dict(self.payload)
    if self.stamps:
      res["stamps"] = [s.to_dict() for s in self.stamps]
    if self.lightflow_name:
      res["lightflow_name"] = self.lightflow_name
    if self.lightflow_path:
      res["lightflow_path"] = self.lightflow_path
    if self.protected_path_snapshots:
      res["protected_path_snapshots"] = dict(self.protected_path_snapshots)
    if self.program_digests:
      res["program_digests"] = dict(self.program_digests)
    return res

  @classmethod
  def from_dict(cls, data: dict[str, Any]) -> Passport:
    if not data:
      return cls()
    payload_data = data.get("payload", {})
    stamps_data = data.get("stamps", [])
    ver = data.get("passport_version")
    if ver is None:
      ver = data.get("passportVersion")
    if ver is None or ver == 0:
      ver = PASSPORT_FORMAT_VERSION
    if "protected_path_snapshots" in data:
      raw_snaps = data["protected_path_snapshots"]
    elif "protectedPathSnapshots" in data:
      raw_snaps = data["protectedPathSnapshots"]
    else:
      raw_snaps = None
    parsed_snaps: dict[str, str] = {}
    if raw_snaps is not None:
      if not isinstance(raw_snaps, dict):
        raise ValueError(
            "Passport.protected_path_snapshots must be a JSON object mapping"
            f" stage names to strings, got {type(raw_snaps).__name__}."
        )
      for k, v in raw_snaps.items():
        if not isinstance(k, str) or not isinstance(v, str):
          raise ValueError(
              "Passport.protected_path_snapshots keys and values must be"
              f" strings, got ({type(k).__name__}, {type(v).__name__})."
          )
        parsed_snaps[k] = v
    if "program_digests" in data:
      raw_digests = data["program_digests"]
    elif "programDigests" in data:
      raw_digests = data["programDigests"]
    else:
      raw_digests = None
    parsed_digests: dict[str, str] = {}
    if raw_digests is not None:
      if not isinstance(raw_digests, dict):
        raise ValueError(
            "Passport.program_digests must be a JSON object mapping"
            f" identifiers to strings, got {type(raw_digests).__name__}."
        )
      for k, v in raw_digests.items():
        if not isinstance(k, str) or not isinstance(v, str):
          raise ValueError(
              "Passport.program_digests keys and values must be"
              f" strings, got ({type(k).__name__}, {type(v).__name__})."
          )
        parsed_digests[k] = v
    return cls(
        payload=StructDict(copy.deepcopy(payload_data)),
        stamps=StampList(
            s if isinstance(s, Stamp) else Stamp.from_dict(s)
            for s in stamps_data
        ),
        lightflow_name=str(
            data.get("lightflow_name") or data.get("lightflowName") or ""
        ),
        lightflow_path=str(
            data.get("lightflow_path") or data.get("lightflowPath") or ""
        ),
        passport_version=int(ver),
        protected_path_snapshots=parsed_snaps,
        program_digests=parsed_digests,
    )


@dataclass
class ResumeLightflowRequest:
  """Request contract for resuming a paused operator action via CLI or API."""

  Resolution = Resolution

  stage_name: str = ""
  resolution: Resolution = Resolution.APPROVE
  payload: StructDict = field(default_factory=StructDict)
  comment: str = ""
  operator: str = ""


# ------------------- TEXTPROTO & STRUCT HELPERS -------------------


# Re-export textproto, YAML, and JSON Schema helpers for backwards compat.
try:
  from . import parsers
except ImportError:
  from lightflow import parsers  # pyrefly: ignore[missing-import]

_unwrap_proto_struct_fields = parsers._unwrap_proto_struct_fields
_unwrap_proto_value = parsers._unwrap_proto_value
_TOKEN_RE = parsers._TOKEN_RE
_tokenize_textproto = parsers._tokenize_textproto
_UNESCAPE_MAP = parsers._UNESCAPE_MAP
_unescape_proto_string = parsers._unescape_proto_string
_REPEATED_KEYS = parsers._REPEATED_KEYS
parse_textproto_to_dict = parsers.parse_textproto_to_dict
_strip_yaml_comment_outside_quotes = parsers._strip_yaml_comment_outside_quotes
_parse_yaml_scalar = parsers._parse_yaml_scalar
_parse_simple_yaml = parsers._parse_simple_yaml
_STDLIB_JSON_SCHEMA_KEYWORDS = parsers._STDLIB_JSON_SCHEMA_KEYWORDS
_STDLIB_JSON_SCHEMA_TYPES = parsers._STDLIB_JSON_SCHEMA_TYPES
_check_json_schema_stdlib = parsers._check_json_schema_stdlib
check_json_schema = parsers.check_json_schema
_matches_json_type = parsers._matches_json_type
_validate_json_schema_stdlib = parsers._validate_json_schema_stdlib
validate_json_schema = parsers.validate_json_schema


def parse_lightflow_text(content: str, fmt: Optional[str] = None) -> Lightflow:
  """Parses a Lightflow manifest from YAML, JSON, or Textproto string."""
  stripped = content.strip()
  if not stripped:
    return Lightflow()

  if fmt:
    fmt_norm = fmt.lower().lstrip(".")
  else:
    if stripped.startswith("{"):
      fmt_norm = "json"
    elif re.search(r"^\s*(?:stages|actions)\s*\{", stripped, re.MULTILINE):
      fmt_norm = "textproto"
    else:
      fmt_norm = "yaml"

  if fmt_norm == "json":
    data = json.loads(stripped)
  elif fmt_norm in ("textproto", "txtpb", "pbtxt"):
    data = parse_textproto_to_dict(stripped)
  elif fmt_norm in ("yaml", "yml"):
    if yaml is not None:
      data = yaml.safe_load(stripped)
    else:
      try:
        data = _parse_simple_yaml(stripped)
      except (ValueError, IndexError, KeyError) as e:
        raise ValueError(
            "Could not parse YAML manifest with the built-in best-effort"
            f" parser ({e}). Install PyYAML (`pip install pyyaml`) for full"
            " YAML support."
        ) from e
    if data is not None and not isinstance(data, dict):
      raise ValueError(
          "Lightflow YAML manifest must be a mapping at top level."
      )
  else:
    raise ValueError(f"Unsupported lightflow manifest format: {fmt}")

  return Lightflow.from_dict(data or {})


def resolve_lightflow_path(path: str) -> str:
  """Resolves a lightflow path or directory to the canonical manifest file."""
  expanded = os.path.expanduser(path)
  if os.path.isdir(expanded):
    for candidate in (
        "lightflow.yaml",
        "lightflow.yml",
        "lightflow.json",
        "lightflow.textproto",
    ):
      cand_path = os.path.join(expanded, candidate)
      if os.path.isfile(cand_path):
        return cand_path
  return expanded


def load_lightflow(path: str) -> Lightflow:
  """Loads a Lightflow manifest from a YAML, JSON, or Textproto file."""
  expanded = resolve_lightflow_path(path)
  _, ext = os.path.splitext(expanded)
  ext_lower = ext.lower()
  fmt = None
  if ext_lower in (".yaml", ".yml"):
    fmt = "yaml"
  elif ext_lower == ".json":
    fmt = "json"
  elif ext_lower in (".textproto", ".txtpb", ".pbtxt"):
    fmt = "textproto"

  with open(expanded, "r", encoding="utf-8") as f:
    return parse_lightflow_text(f.read(), fmt=fmt)
