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

"""Pure-Python Lightweight DAG Workflow Engine ("Lightflow OSS")."""

from __future__ import annotations

# pylint: disable=g-long-ternary

import contextlib
import dataclasses
import enum
import inspect
import json
import math
import os
import queue
import random
import sys
import threading
import time
import traceback
from typing import Any, Callable, Collection, NamedTuple, Optional, Sequence

# pylint: disable=g-import-not-at-top,g-bad-import-order
try:
  from . import cel_lite
  from . import compiler as compiler_lib
  from . import executor as executor_lib
  from . import notifications
  from . import payload as payload_lib
  from . import schema
  from . import subagent_dispatch
except ImportError:
  from lightflow import cel_lite  # pyrefly: ignore[missing-import]
  from lightflow import compiler as compiler_lib  # pyrefly: ignore[missing-import]
  from lightflow import executor as executor_lib  # pyrefly: ignore[missing-import]
  from lightflow import notifications  # pyrefly: ignore[missing-import]
  from lightflow import payload as payload_lib  # pyrefly: ignore[missing-import]
  from lightflow import schema  # pyrefly: ignore[missing-import]
  from lightflow import subagent_dispatch  # pyrefly: ignore[missing-import]
# pylint: enable=g-import-not-at-top,g-bad-import-order

# pylint: disable=protected-access
EngineError = cel_lite.EngineError
StageTimeoutError = cel_lite.StageTimeoutError


_POLL_HEARTBEAT_INTERVAL_SECONDS = 600.0
_SUBAGENT_OUTPUT_PREVIEW_MAX_CHARS = 600


def _format_subagent_output_preview(
    output: dict[str, Any],
    secret_keys: Sequence[str],
    *,
    payload_sources: Sequence[dict[str, Any]] = (),
    max_chars: int = _SUBAGENT_OUTPUT_PREVIEW_MAX_CHARS,
) -> str:
  """Formats a compact, secret-redacted JSON preview (short scalars first)."""
  redacted = redact_payload(
      output, secret_keys, exempt_outputs_stage_names=False
  )
  if isinstance(redacted, dict):

    def _sort_key(k: Any) -> tuple[int, str]:
      v = redacted[k]
      if isinstance(v, (list, dict)):
        return (2, str(k))
      if isinstance(v, str) and len(v) > 80:
        return (1, str(k))
      return (0, str(k))

    ordered = {k: redacted[k] for k in sorted(redacted.keys(), key=_sort_key)}
  else:
    ordered = redacted
  try:
    text = json.dumps(ordered, ensure_ascii=False)
  except (TypeError, ValueError):
    text = str(ordered)
  text = redact_text_multi(
      text, payload_sources, secret_keys, stage_outputs=(output,)
  )
  if len(text) > max_chars:
    return (
        text[: max_chars - 3] + "... (run 'status --verbose' for full output)"
    )
  return text


def _format_poll_elapsed(seconds: float) -> str:
  """Formats elapsed polling duration compactly for console heartbeats."""
  whole = max(0, int(seconds))
  if whole < 60:
    return f"{whole}s"
  minutes, secs = divmod(whole, 60)
  if minutes < 60:
    return f"{minutes}m" if secs == 0 or minutes >= 5 else f"{minutes}m {secs}s"
  hours, mins = divmod(minutes, 60)
  return f"{hours}h {mins}m" if mins else f"{hours}h"


def poll_tick_budget(
    stage_timeout: Optional[int], budget_left: Optional[float]
) -> tuple[Optional[int], bool]:
  """Bounds one polling tick by the polling budget and the stage timeout.

  A tick is bounded by whatever is left of `polling_policy.timeout_seconds` so
  a hung tick cannot outlive the documented polling budget, and by
  `stage.timeout_seconds` when that is tighter. The budget is rounded up to a
  whole second and never below one, so a nearly spent budget still gets its
  last tick instead of a zero timeout that would run unbounded.

  Args:
    stage_timeout: `stage.timeout_seconds`, or None when unset.
    budget_left: Seconds left of the polling budget, or None when unbounded.

  Returns:
    `(tick_timeout, budget_bound)`: the timeout to run the tick under (None
    for unbounded) and whether the polling budget is the binding bound. The
    caller yields on a budget-bound timeout (like running out of budget
    between ticks) and fails on a stage-bound one (like any stage timeout).
  """
  stage_bound = stage_timeout if stage_timeout and stage_timeout > 0 else None
  if budget_left is None:
    return stage_bound, False
  budget = max(1, math.ceil(budget_left))
  if stage_bound is not None and stage_bound < budget:
    return stage_bound, False
  return budget, True


MissingFieldError = cel_lite.MissingFieldError
OperatorActionSuspended = cel_lite.OperatorActionSuspended
SubagentDispatchSuspended = cel_lite.SubagentDispatchSuspended
ManualGateSuspended = cel_lite.ManualGateSuspended

parse_expression = cel_lite.parse_expression
extract_payload_output_stage_refs = cel_lite.extract_payload_output_stage_refs
extract_top_level_payload_refs = cel_lite.extract_top_level_payload_refs
extract_payload_key_refs = cel_lite.extract_payload_key_refs
has_opaque_payload_access = cel_lite.has_opaque_payload_access
find_output_locations = cel_lite.find_output_locations
SafeCelEvaluator = cel_lite.SafeCelEvaluator
evaluate_cel = cel_lite.evaluate_cel

# ------------------- NOTIFICATIONS & UTILS -------------------

summarise = notifications.summarise
register_notification_handler = notifications.register_notification_handler
clear_notification_handlers = notifications.clear_notification_handlers
send_notification = notifications.send_notification
wait_for_notifications = notifications.wait_for_notifications
safe_print = notifications.safe_print

# ------------------- PAYLOAD & PASSPORT HELPERS -------------------

get_timestamp = payload_lib.get_timestamp
STAGE_OUTPUTS_KEY = payload_lib.STAGE_OUTPUTS_KEY
UPSTREAM_FAILED_MESSAGE = payload_lib.UPSTREAM_FAILED_MESSAGE
POLL_YIELD_MARKER = payload_lib.POLL_YIELD_MARKER
REDACTED = payload_lib.REDACTED
redact_text = payload_lib.redact_text
redact_text_multi = payload_lib.redact_text_multi
redact_payload = payload_lib.redact_payload
add_stamp = payload_lib.add_stamp
_PENDING = payload_lib._PENDING
_COMPLETED = payload_lib._COMPLETED
_SKIPPED = payload_lib._SKIPPED
_FAILED = payload_lib._FAILED
_PAUSED = payload_lib._PAUSED
record_stage_outputs = payload_lib.record_stage_outputs
filter_outputs_for_stage = payload_lib.filter_outputs_for_stage
merge_stage_payload = payload_lib.merge_stage_payload
is_poll_yield_stamp = payload_lib.is_poll_yield_stamp
is_rearmed_stamp = payload_lib.is_rearmed_stamp
is_poll_resume_stamp = payload_lib.is_poll_resume_stamp
is_subagent_dispatch_stamp = payload_lib.is_subagent_dispatch_stamp
top_level_key_provenance = payload_lib.top_level_key_provenance
normalize_struct_numbers = payload_lib.normalize_struct_numbers
payload_to_dict = payload_lib.payload_to_dict
set_payload = payload_lib.set_payload
PASSPORT_FORMAT_VERSION = payload_lib.PASSPORT_FORMAT_VERSION
passport_to_json = payload_lib.passport_to_json
passport_from_json = payload_lib.passport_from_json
static_kwargs_dict = payload_lib.static_kwargs_dict
effective_retry_policy = payload_lib.effective_retry_policy

# ------------------- COMPILER & EXECUTOR HELPERS -------------------

load_lightflow = compiler_lib.load_lightflow
resolve_lightflow_path = compiler_lib.resolve_lightflow_path
MAX_CONCURRENCY_LIMIT = compiler_lib.MAX_CONCURRENCY_LIMIT
effective_max_concurrency = compiler_lib.effective_max_concurrency
effective_subagent_toolset = compiler_lib.effective_subagent_toolset
effective_subagent_workspace = compiler_lib.effective_subagent_workspace
is_outputs_only_lightflow = compiler_lib.is_outputs_only_lightflow
validate_json_schema = compiler_lib.validate_json_schema
check_json_schema = compiler_lib.check_json_schema
resume_note = compiler_lib.resume_note
payload_placeholder = compiler_lib._payload_placeholder
CompilerMixin = compiler_lib.CompilerMixin
ActionExecutorMixin = executor_lib.ActionExecutorMixin
_RunCancelledError = executor_lib._RunCancelledError
_raise_if_cancelled = executor_lib._raise_if_cancelled
_join_or_cancel = executor_lib._join_or_cancel
_sleep_or_cancel = executor_lib._sleep_or_cancel

SubagentDispatchRequest = subagent_dispatch.SubagentDispatchRequest
SubagentDispatchReceipt = subagent_dispatch.SubagentDispatchReceipt
SubagentDispatchBundle = subagent_dispatch.SubagentDispatchBundle


def _is_polling_stage(stage: Optional[schema.Stage]) -> bool:
  """True when `stage` defines a polling policy."""
  return bool(
      stage and stage.HasField("polling_policy") and stage.polling_policy
  )


def _is_gate_stage(stage: Optional[schema.Stage]) -> bool:
  """True when `stage` defines an operator-action gate."""
  return bool(
      stage and stage.HasField("operator_action") and stage.operator_action
  )


def _is_subagent_stage(stage: Optional[schema.Stage]) -> bool:
  """True when `stage` defines a subagent action."""
  return bool(
      stage and stage.HasField("subagent_action") and stage.subagent_action
  )


def _is_python_stage(stage: Optional[schema.Stage]) -> bool:
  """True when `stage` defines a Python action."""
  return bool(stage and stage.HasField("python_action") and stage.python_action)


def _print_merge_collisions(
    stage_name: str,
    collisions: list[tuple[str, str]],
    keys_read: Collection[str],
) -> None:
  """Warns about overwritten top-level keys read by an expression."""
  for key, previous_owner in collisions:
    if key not in keys_read:
      continue
    notifications.safe_print(
        f"  ⚠️ [{stage_name}] overwrote top-level payload.{key} (previously"
        f" set by {previous_owner}), which an expression reads; use"
        f" payload.outputs.<stage>.{key} to be explicit.",
        flush=True,
    )


class _PrepKind(enum.Enum):
  """Outcome of coordinator stage preparation before optional worker run."""

  READY = "ready"
  TERMINAL = "terminal"
  DEFERRED = "deferred"


class _PreparedStage(NamedTuple):
  """Prepared stage context handed from coordinator to worker execution."""

  pending_stamp: schema.Stamp
  input_snapshot: dict[str, Any]
  subagent_request: Optional[subagent_dispatch.SubagentDispatchRequest] = None


@dataclasses.dataclass
class _StageOutcome:
  """Result returned by a pure worker executing a Python or polling stage."""

  stage_name: str
  status: schema.StampStatus
  message: str = ""
  instructions: str = ""
  stage_output: Optional[dict[str, Any]] = None
  info_message: str = ""
  error: Optional[Exception] = None
  is_poll_yield: bool = False
  notifications: tuple[tuple[str, str], ...] = ()


# Terminal statuses a trigger rule can assign without running the stage, and the
# icon announced for each. Any other status (e.g. STATUS_UNSPECIFIED while
# parents are still running) is not a lifecycle transition and is not announced.
_TRIGGER_NOTIFICATION_ICONS = {
    schema.StampStatus.FAILED: "❌",
    schema.StampStatus.SKIPPED: "⏭️",
}


# ------------------- LIGHTFLOW ENGINE -------------------


class LightflowEngine(
    compiler_lib.CompilerMixin,
    executor_lib.ActionExecutorMixin,  # pyrefly: ignore[invalid-inheritance]
):
  """Lightweight, pure-Python DAG Lightflow Compiler and In-Process Executor."""

  def __init__(
      self,
      lightflow: Optional[schema.Lightflow] = None,
      lightflow_path: Optional[str] = None,
      log_id: Optional[str] = None,
      allowed_import_prefixes: Optional[Sequence[str]] = None,
      *,
      workflow: Optional[schema.Lightflow] = None,
      workflow_path: Optional[str] = None,
      subagent_executor: Optional[
          Callable[[subagent_dispatch.SubagentDispatchRequest], dict[str, Any]]
      ] = None,
  ):
    if allowed_import_prefixes is not None:
      self.allowed_import_prefixes: Optional[tuple[str, ...]] = tuple(
          p.strip() for p in allowed_import_prefixes if p.strip()
      )
    else:
      env_prefixes = os.environ.get("LIGHTFLOW_ALLOWED_IMPORT_PREFIXES", "")
      if env_prefixes.strip():
        self.allowed_import_prefixes = tuple(
            p.strip() for p in env_prefixes.split(",") if p.strip()
        )
      else:
        self.allowed_import_prefixes = None
    self._init_common(
        lightflow,
        lightflow_path,
        log_id,
        workflow,
        workflow_path,
        subagent_executor=subagent_executor,
    )

  def _init_common(
      self,
      lightflow: Optional[schema.Lightflow],
      lightflow_path: Optional[str],
      log_id: Optional[str],
      workflow: Optional[schema.Lightflow],
      workflow_path: Optional[str],
      *,
      subagent_executor: Optional[
          Callable[[subagent_dispatch.SubagentDispatchRequest], dict[str, Any]]
      ] = None,
  ) -> None:
    """Binds the manifest and builds the per-run indexes (both editions)."""
    resolved_lightflow = lightflow if lightflow is not None else workflow
    if resolved_lightflow is None:
      raise ValueError("LightflowEngine requires a `lightflow` definition.")
    self.lightflow = resolved_lightflow
    self.lightflow_path = (
        lightflow_path if lightflow_path is not None else workflow_path
    )
    self.log_id = log_id
    self._subagent_executor = subagent_executor
    self._pending_subagent_requests: dict[
        str, subagent_dispatch.SubagentDispatchRequest
    ] = {}
    self._action_imports: dict[str, str] = {
        action.id: action.python_import for action in self.lightflow.actions
    }
    # Index stages by name
    self._stages_by_name: dict[str, schema.Stage] = {
        stage.name: stage for stage in self.lightflow.stages
    }
    # Top-level payload keys some expression in this lightflow reads as
    # `payload.<key>`; filled in by `compile()`. Overwrites of any other
    # key cannot change what an expression sees, so they are not warned
    # about.
    self._top_level_keys_read: set[str] = set()
    self._ancestors_by_stage: Optional[dict[str, set[str]]] = None
    self._compiled_order: Optional[list[str]] = None
    self.state_dir: Optional[str] = None

  def stage_payload_view(
      self,
      payload_dict: dict[str, Any],
      stage_name: str,
      *,
      include_self: bool = False,
  ) -> dict[str, Any]:
    """Returns `payload_dict` scoped to ancestor `outputs` in parallel mode."""
    if not self.is_outputs_only_mode():
      return payload_dict
    allowed = set(self.get_ancestors(stage_name))
    if include_self:
      allowed.add(stage_name)
    return filter_outputs_for_stage(payload_dict, allowed)

  def subagent_stage_names(self) -> frozenset[str]:
    """Returns names of all `subagent_action` stages (always outputs-only)."""
    return frozenset(
        name
        for name, stage in self._stages_by_name.items()
        if _is_subagent_stage(stage)
    )

  def apply_stage_result(
      self,
      payload_dict: dict[str, Any],
      stage_name: str,
      stage_output: dict[str, Any],
      *,
      replace: bool = False,
      warn_collisions: bool = False,
      outputs_only: Optional[bool] = None,
  ) -> list[tuple[str, str]]:
    """Records `stage_output` into `payload_dict` for the active payload mode.

    In outputs-only mode (`manifest.max_concurrency > 1`, or when
    `outputs_only=True` as for `subagent_action` stages), writes strictly to
    `payload.outputs.<stage_name>` (honouring `replace`). In sequential mode,
    flat-merges into the top level and mirrors into `payload.outputs.<stage>`
    (preserving legacy accumulation semantics; `replace` is ignored).

    Args:
      payload_dict: Mutable payload dictionary updated in place.
      stage_name: Stage producing `stage_output`.
      stage_output: Output dictionary returned by the stage's action.
      replace: Replace `payload.outputs.<stage_name>` in outputs-only mode.
      warn_collisions: Emit console warnings for top-level overwrites read by an
        expression (sequential mode only).
      outputs_only: Optional override forcing outputs-only isolation regardless
        of `max_concurrency`.

    Returns:
      List of `(key, previous_owner)` top-level collisions (empty in
      outputs-only mode).
    """
    if outputs_only is None:
      use_outputs_only = self.is_outputs_only_mode() or _is_subagent_stage(
          self._stages_by_name.get(stage_name)
      )
    else:
      use_outputs_only = outputs_only
    if use_outputs_only:
      effective_output = payload_lib.extract_effective_output(
          stage_output, payload_dict
      )
      record_stage_outputs(
          payload_dict, stage_name, effective_output, replace=replace
      )
      return []
    collisions = merge_stage_payload(
        payload_dict,
        stage_name,
        stage_output,
        exclude_stages=self.subagent_stage_names(),
    )
    if warn_collisions:
      _print_merge_collisions(stage_name, collisions, self._top_level_keys_read)
    return collisions

  def apply_gate_decision(
      self,
      payload_dict: dict[str, Any],
      stage_name: str,
      input_dict: dict[str, Any],
      *,
      approved: bool,
      comment: Optional[str],
      operator: str,
      stage_order: Optional[Sequence[str]] = None,
  ) -> None:
    """Records a gate APPROVE/REJECT decision into `payload_dict`."""
    resolution = "APPROVE" if approved else "REJECT"
    stage_output: dict[str, Any] = {
        **input_dict,
        "approved": approved,
        "resolution": resolution,
        "operator": operator,
    }
    if comment:
      stage_output["comment"] = comment
    if self.is_outputs_only_mode():
      payload_dict["operator"] = operator
      record_stage_outputs(payload_dict, stage_name, stage_output, replace=True)
      return

    # Sequential (`max_concurrency: 1`) preserves legacy flat + outputs mirror.
    payload_dict.pop("approval_note", None)
    payload_dict.pop("rejection_comment", None)
    payload_dict.update(input_dict)
    if comment:
      payload_dict["approval_note" if approved else "rejection_comment"] = (
          comment
      )
    payload_dict["approved"] = approved
    payload_dict["resolution"] = resolution
    effective_order = (
        stage_order
        if stage_order is not None
        else (self._compiled_order or None)
    )
    payload_lib.replace_sequential_stage_outputs(
        payload_dict,
        stage_name,
        stage_output,
        stage_order=effective_order,
        exclude_stages=self.subagent_stage_names(),
    )
    payload_dict["operator"] = operator

  def scrub_passport_stamps(
      self,
      passport: schema.Passport,
      payload_dict: dict[str, Any],
  ) -> None:
    """Redacts secret values from existing stamps before payload mutation."""
    secret_keys = self.lightflow.secret_keys
    if not secret_keys or not passport.stamps:
      return
    secret_vals = payload_lib.extract_secret_values(payload_dict, secret_keys)
    pattern = payload_lib._compile_secret_pattern(secret_vals)
    if pattern is None:
      return
    for stamp in passport.stamps:
      if stamp.message:
        stamp.message = pattern.sub(lambda _: REDACTED, stamp.message)
      if stamp.instructions:
        stamp.instructions = pattern.sub(lambda _: REDACTED, stamp.instructions)

  def clear_stage_outputs(
      self,
      passport: schema.Passport,
      stages: Collection[str],
      *,
      stage_order: Optional[Sequence[str]] = None,
  ) -> None:
    """Clears recorded outputs for `stages` in the active payload mode."""
    stage_list = list(stages)
    if not stage_list:
      return
    payload_dict = payload_to_dict(passport.payload)
    if self.is_outputs_only_mode():
      outputs = payload_dict.get(STAGE_OUTPUTS_KEY)
      if not isinstance(outputs, dict):
        return
      if not any(name in outputs for name in stage_list):
        return
      self.scrub_passport_stamps(passport, payload_dict)
      for name in stage_list:
        outputs.pop(name, None)
      set_payload(passport.payload, payload_dict)
      return

    self.scrub_passport_stamps(passport, payload_dict)
    effective_order = (
        stage_order
        if stage_order is not None
        else (self._compiled_order or None)
    )
    subagent_stages = self.subagent_stage_names()
    outputs = payload_dict.get(STAGE_OUTPUTS_KEY)
    for name in stage_list:
      if name in subagent_stages:
        if isinstance(outputs, dict):
          outputs.pop(name, None)
        continue
      payload_lib.replace_sequential_stage_outputs(
          payload_dict,
          name,
          {},
          stage_order=effective_order,
          exclude_stages=subagent_stages,
      )
    set_payload(passport.payload, payload_dict)

  def _notify(self, title: str, message: str) -> None:
    """Dispatches a stage or rollback notification via `engine.send_notification`."""
    send_notification(title, message)

  def _flush_notifications(
      self, pending_notifications: list[tuple[str, str]]
  ) -> None:
    """Dispatches buffered notifications in order after state persistence."""
    for title, msg in pending_notifications:
      self._notify(title, msg)

  def _announce_failure(
      self,
      stage_name: str,
      message: str,
      pending_notifications: Optional[list[tuple[str, str]]] = None,
  ) -> None:
    """Prints a stage failure when it happens; the footer summarises it later."""
    lines = (message or "").strip().splitlines()
    notifications.safe_print(
        f"  ❌ [{stage_name}] {lines[0] if lines else 'failed'}", flush=True
    )
    self._emit_notification(
        f"Stage Failed: {stage_name}",
        f"❌ {stage_name}: failed",
        pending_notifications,
    )

  def resume_target(self) -> str:
    """Returns the runner target or CLI command prefix to resume the lightflow."""
    if self.lightflow.runner_target:
      return self.lightflow.runner_target
    argv0 = sys.argv[0] if sys.argv else ""
    normalized = argv0.replace("\\", "/")
    # Under ``python -m pkg.mod`` the interpreter rewrites argv[0] to the
    # module's file path, so argv[0] alone cannot distinguish ``-m`` from a
    # direct ``python path/to/runner.py``; ``__main__.__spec__`` can (it is
    # only populated for ``-m`` / package execution).
    exe_base = os.path.basename(sys.executable or "").lower()
    py_cmd = (
        "python"
        if os.name == "nt" and not exe_base.startswith("python3")
        else "python3"
    )
    main_spec = getattr(sys.modules.get("__main__"), "__spec__", None)
    main_name = getattr(main_spec, "name", "") or ""
    if main_name == "lightflow.__main__" or main_name == "lightflow":
      return f"{py_cmd} -m lightflow"
    if main_name == "lightflow.runner":
      return f"{py_cmd} -m lightflow.runner"
    if normalized.endswith(("lightflow/__main__.py", "lightflow/runner.py")):
      # Direct script invocation from a source checkout: echo the path the
      # user typed so the hint is copy-pasteable from their cwd.
      return f"{py_cmd} {payload_lib._quote_cli_arg(argv0)}"
    if normalized.rsplit("/", 1)[-1].lower() in ("lightflow", "lightflow.exe"):
      # Installed console script
      # (``pip install "git+https://github.com/google/lightflow.git"``).
      return "lightflow"
    return ""

  _resume_target = resume_target

  def resume_prefix(self) -> str:
    """Returns the CLI prefix that resumes this run.

    `python3 -m lightflow`, the script path, or the `lightflow` console
    script, depending on how this process was started.
    """
    return self._resume_target() or "lightflow"

  def build_resume_command(
      self, stage_name: str, operator_action: schema.OperatorAction
  ) -> str:
    """Renders the copy-pasteable command that resolves a paused gate."""
    if not self.log_id:
      return ""

    # No --lightflow: the run records its manifest on `start`, so the command
    # works from any cwd and survives a `resume --lightflow=<moved>`.
    args = [
        "resume",
        f"--log_id={payload_lib._quote_cli_arg(self.log_id)}",
        f"--stage={payload_lib._quote_cli_arg(stage_name)}",
        "--resolution=APPROVE",
    ]
    placeholder = compiler_lib._payload_placeholder(operator_action.json_schema)
    if placeholder:
      args.append(placeholder)

    return f"{self.resume_prefix()} " + " ".join(args)

  def evaluate_trigger_rule(
      self, stage: schema.Stage, passport: schema.Passport
  ) -> tuple[bool, schema.StampStatus, str]:
    """Evaluates if the stage's trigger rule is satisfied by its dependencies."""
    if not stage.run_after:
      return True, schema.StampStatus.PENDING, ""

    latest_status = {}
    for stamp in passport.stamps:
      latest_status[stamp.stage_name] = stamp.status

    completed_count = 0
    failed_count = 0
    paused_count = 0
    skipped_count = 0
    unstarted_count = 0
    last_dep_paused = ""

    for dep in stage.run_after:
      status = latest_status.get(dep, None)
      if status == schema.StampStatus.COMPLETED:
        completed_count += 1
      elif status == schema.StampStatus.SKIPPED:
        skipped_count += 1
      elif status == schema.StampStatus.FAILED:
        failed_count += 1
      elif status == schema.StampStatus.PAUSED:
        paused_count += 1
        last_dep_paused = dep
      else:
        unstarted_count += 1

    if paused_count > 0:
      return (
          False,
          schema.StampStatus.PAUSED,
          f"Suspended: Dependency '{last_dep_paused}' is paused.",
      )

    total_deps = len(stage.run_after)
    rule = stage.trigger_rule

    if rule == schema.TriggerRule.ALL_SUCCESS:
      if completed_count == total_deps:
        return True, schema.StampStatus.PENDING, ""
      else:
        if unstarted_count == 0 and paused_count == 0:
          if failed_count > 0:
            return (
                False,
                schema.StampStatus.FAILED,
                UPSTREAM_FAILED_MESSAGE,
            )
          else:
            return (
                False,
                schema.StampStatus.SKIPPED,
                "Skipped: Upstream dependency was skipped.",
            )
        else:
          return (
              False,
              schema.StampStatus.STATUS_UNSPECIFIED,
              "Waiting for parent stages to finish.",
          )

    elif rule == schema.TriggerRule.ALL_DONE:
      if completed_count + skipped_count + failed_count == total_deps:
        return True, schema.StampStatus.PENDING, ""
      else:
        return (
            False,
            schema.StampStatus.STATUS_UNSPECIFIED,
            "Waiting for parent stages to finish.",
        )

    elif rule == schema.TriggerRule.NONE_FAILED:
      # The join after complementary `run_if` branches: skipped upstreams are
      # expected, failures still cascade.
      if failed_count > 0 and unstarted_count == 0:
        return (
            False,
            schema.StampStatus.FAILED,
            UPSTREAM_FAILED_MESSAGE,
        )
      if completed_count + skipped_count == total_deps:
        return True, schema.StampStatus.PENDING, ""
      return (
          False,
          schema.StampStatus.STATUS_UNSPECIFIED,
          "Waiting for parent stages to finish.",
      )

    return (
        False,
        schema.StampStatus.FAILED,
        f"Failed: Unknown trigger rule '{rule}'.",
    )

  _evaluate_trigger_rule = evaluate_trigger_rule

  def run_rollback_if_defined(
      self,
      stage_name: str,
      stage: schema.Stage,
      passport: schema.Passport,
      payload_dict: dict[str, Any],
      failed_stamp: schema.Stamp,
      live_workers: Collection[threading.Thread] = (),
      *,
      pending_notifications: Optional[list[tuple[str, str]]] = None,
  ) -> None:
    """Runs `rollback_action` (if defined) and commits its output safely."""
    rb_notifications: list[tuple[str, str]] = (
        pending_notifications if pending_notifications is not None else []
    )
    stage_view = self.stage_payload_view(
        payload_dict, stage_name, include_self=True
    )
    rollback_payload, note = self._run_rollback(
        stage_name,
        stage,
        stage_view,
        live_workers=live_workers,
        pending_notifications=rb_notifications,
    )
    if rollback_payload is not None:
      self.scrub_passport_stamps(passport, payload_dict)
      self.apply_stage_result(
          payload_dict, stage_name, rollback_payload, replace=False
      )
      set_payload(passport.payload, payload_dict)
    if note:
      failed_stamp.message += note
    if pending_notifications is None:
      self._flush_notifications(rb_notifications)

  def _fail_outcome(
      self,
      stage_name: str,
      stage: schema.Stage,
      payload_dict: dict[str, Any],
      fail_msg: str,
      *,
      live_workers: Collection[threading.Thread] = (),
      error: Optional[Exception] = None,
      cancel_event: Optional[threading.Event] = None,
  ) -> _StageOutcome:
    """Announces a worker failure, runs rollback if defined, returns outcome."""
    _raise_if_cancelled(cancel_event)
    outcome_notifications: list[tuple[str, str]] = []
    self._announce_failure(
        stage_name,
        self._redact(fail_msg, payload_dict),
        outcome_notifications,
    )
    rb_payload, rb_note = self._run_rollback(
        stage_name,
        stage,
        payload_dict,
        live_workers=live_workers,
        cancel_event=cancel_event,
        pending_notifications=outcome_notifications,
    )
    return _StageOutcome(
        stage_name=stage_name,
        status=_FAILED,
        message=fail_msg + rb_note,
        stage_output=rb_payload,
        error=error,
        notifications=tuple(outcome_notifications),
    )

  def _make_poll_callbacks(
      self,
      passport: schema.Passport,
      pending_stamp: schema.Stamp,
      save_callback: Optional[Callable[[schema.Passport], None]] = None,
      *,
      lock: Optional[contextlib.AbstractContextManager[Any]] = None,
      cancel_event: Optional[threading.Event] = None,
  ) -> tuple[
      Callable[[str, dict[str, Any], str], None],
      Callable[[str, str], None],
  ]:
    """Creates coordinated tick and waiting-instructions callbacks."""

    def on_poll_tick(
        s_name: str,
        new_payload: dict[str, Any],
        message: str,
    ) -> None:
      with lock if lock is not None else contextlib.nullcontext():
        _raise_if_cancelled(cancel_event)
        p_dict = payload_to_dict(passport.payload)
        self.scrub_passport_stamps(passport, p_dict)
        if message and self.lightflow.secret_keys:
          # Redact against both pre-mutation `p_dict` (for overwritten secrets)
          # and `new_payload` (for secrets introduced on this tick).
          message = self._redact(message, {"_in": p_dict, "_out": new_payload})
        self.apply_stage_result(
            p_dict,
            s_name,
            new_payload,
            replace=False,
            warn_collisions=True,
        )
        if message:
          pending_stamp.message = message
        set_payload(passport.payload, p_dict)
        if save_callback:
          save_callback(passport)

    def on_poll_instructions(s_name: str, waiting_instr: str) -> None:
      del s_name
      with lock if lock is not None else contextlib.nullcontext():
        _raise_if_cancelled(cancel_event)
        if waiting_instr != pending_stamp.instructions:
          pending_stamp.instructions = waiting_instr
          if save_callback:
            save_callback(passport)

    return on_poll_tick, on_poll_instructions

  def _run_polling_worker(
      self,
      stage_name: str,
      stage: schema.Stage,
      input_snapshot: dict[str, Any],
      *,
      on_poll_tick: Callable[[str, dict[str, Any], str], None],
      on_poll_instructions: Optional[Callable[[str, str], None]] = None,
      max_poll_wait_seconds: Optional[int] = None,
      cancel_event: Optional[threading.Event] = None,
  ) -> _StageOutcome:
    """Executes a `polling_policy` stage, coordinating Passport updates via callbacks."""
    policy = stage.polling_policy
    assert policy is not None
    interval = (
        policy.interval_seconds
        if policy.HasField("interval_seconds")
        and policy.interval_seconds is not None
        else 30
    )
    timeout = (
        policy.timeout_seconds
        if policy.HasField("timeout_seconds")
        and policy.timeout_seconds is not None
        else 3600
    )
    yield_after_first_tick = False
    wait_cap_active = False
    if max_poll_wait_seconds is not None:
      if max_poll_wait_seconds <= 0:
        yield_after_first_tick = True
      elif timeout <= 0 or max_poll_wait_seconds < timeout:
        timeout = max_poll_wait_seconds
        wait_cap_active = True
    max_attempts = policy.max_attempts or 0
    tick_timeout = (
        stage.timeout_seconds if stage.HasField("timeout_seconds") else None
    )

    if (
        policy.HasField("poll_tick_action")
        and policy.poll_tick_action is not None
    ):
      action = policy.poll_tick_action
    elif stage.HasField("python_action") and stage.python_action is not None:
      action = stage.python_action
    else:
      err_msg = (
          f"Stage '{stage_name}' has a polling policy but defines no"
          " execution actions."
      )
      return _StageOutcome(
          stage_name=stage_name,
          status=_FAILED,
          message=err_msg,
          error=EngineError(err_msg),
      )

    local_payload = input_snapshot
    start_time = time.monotonic()
    attempts = 0
    last_printed_msg: Optional[str] = None
    last_print_time = start_time
    suppressed_ticks = 0
    last_progress_msg = ""
    last_waiting_instr = ""

    while True:
      _raise_if_cancelled(cancel_event)
      attempts += 1
      budget_left = (
          timeout - (time.monotonic() - start_time)
          if timeout > 0 and not yield_after_first_tick
          else None
      )
      tick_budget, budget_bound = poll_tick_budget(tick_timeout, budget_left)
      try:
        new_payload, message = self._execute_action_with_timeout(
            stage_name,
            action,
            local_payload,
            timeout=tick_budget,
            cancel_event=cancel_event,
        )
      except Exception as e:  # pylint: disable=broad-exception-caught
        if cancel_event is not None and cancel_event.is_set():
          raise _RunCancelledError() from None
        if isinstance(e, StageTimeoutError) and budget_bound:
          # The polling budget ran out while a tick was in flight: yield rather
          # than fail (and never roll back).
          elapsed = time.monotonic() - start_time
          if suppressed_ticks > 0 and (
              cancel_event is None or not cancel_event.is_set()
          ):
            notifications.safe_print(
                f"  ⏳ [{stage_name}] ({suppressed_ticks} identical tick(s)"
                f" suppressed, {_format_poll_elapsed(elapsed)} elapsed)",
                flush=True,
            )
            suppressed_ticks = 0
          progress_note = (
              f" (last progress: {last_progress_msg})"
              if last_progress_msg
              else ""
          )
          if wait_cap_active:
            reason_text = (
                f"reached --max_poll_wait_seconds={max_poll_wait_seconds} after"
                f" {elapsed:.1f}s"
            )
          else:
            reason_text = f"polling timed out after {elapsed:.1f}s"
          return _StageOutcome(
              stage_name=stage_name,
              status=_FAILED,
              message=(
                  f"Stage '{stage_name}' {reason_text}"
                  f" while a poll tick was still running{progress_note}."
                  " Yielding control back to operator/agent. State is"
                  " preserved; the tick's worker thread ends with this process."
              ),
              instructions=last_waiting_instr,
              is_poll_yield=True,
          )
        tick_worker = getattr(e, "worker", None)
        return self._fail_outcome(
            stage_name,
            stage,
            local_payload,
            f"Polling tick failed: {e}\n{traceback.format_exc()}",
            live_workers=[tick_worker] if tick_worker else (),
            cancel_event=cancel_event,
        )

      on_poll_tick(stage_name, new_payload, message)
      self.apply_stage_result(
          local_payload,
          stage_name,
          new_payload,
          replace=False,
      )
      if message:
        last_progress_msg = message

      try:
        condition_passed = evaluate_cel(
            policy.condition, local_payload, strict=self._strict_expressions
        )
      except Exception as e:  # pylint: disable=broad-exception-caught
        return self._fail_outcome(
            stage_name,
            stage,
            local_payload,
            f"Condition evaluation failed: {e}\n{traceback.format_exc()}",
            cancel_event=cancel_event,
        )

      if condition_passed:
        completed_msg = (
            f"Polling condition met after {attempts} attempts: {message}"
            if message
            else f"Polling condition met after {attempts} attempts."
        )
        return _StageOutcome(
            stage_name=stage_name,
            status=_COMPLETED,
            message=completed_msg,
            info_message=message,
        )

      waiting_instr = ""
      if policy.waiting_instructions:
        try:
          evaluated_wait = evaluate_cel(
              policy.waiting_instructions,
              local_payload,
              strict=self._strict_expressions,
          )
          waiting_instr = (
              str(evaluated_wait).strip() if evaluated_wait is not None else ""
          )
        except Exception as e:  # pylint: disable=broad-exception-caught
          return self._fail_outcome(
              stage_name,
              stage,
              local_payload,
              "Waiting instructions evaluation failed:"
              f" {e}\n{traceback.format_exc()}",
              cancel_event=cancel_event,
          )
        if waiting_instr != last_waiting_instr:
          last_waiting_instr = waiting_instr
          if on_poll_instructions is not None:
            on_poll_instructions(stage_name, waiting_instr)

      now = time.monotonic()
      elapsed = now - start_time
      if message and (cancel_event is None or not cancel_event.is_set()):
        redacted_msg = self._redact(message, local_payload)
        if attempts == 1 or redacted_msg != last_printed_msg:
          if suppressed_ticks > 0:
            notifications.safe_print(
                f"  ⏳ [{stage_name}] ({suppressed_ticks} identical tick(s)"
                f" suppressed, {_format_poll_elapsed(elapsed)} elapsed)",
                flush=True,
            )
            suppressed_ticks = 0
          notifications.safe_print(
              f"  ⏳ [{stage_name}] {redacted_msg}", flush=True
          )
          last_printed_msg = redacted_msg
          last_print_time = now
        else:
          suppressed_ticks += 1
          if now - last_print_time >= _POLL_HEARTBEAT_INTERVAL_SECONDS:
            notifications.safe_print(
                f"  ⏳ [{stage_name}] still waiting ({attempts} ticks,"
                f" {_format_poll_elapsed(elapsed)} elapsed): {redacted_msg}",
                flush=True,
            )
            suppressed_ticks = 0
            last_print_time = now

      if (
          yield_after_first_tick
          or (timeout > 0 and elapsed >= timeout)
          or (max_attempts > 0 and attempts >= max_attempts)
      ):
        if suppressed_ticks > 0 and (
            cancel_event is None or not cancel_event.is_set()
        ):
          notifications.safe_print(
              f"  ⏳ [{stage_name}] ({suppressed_ticks} identical tick(s)"
              f" suppressed, {_format_poll_elapsed(elapsed)} elapsed)",
              flush=True,
          )
          suppressed_ticks = 0
        progress_note = (
            f" (last progress: {last_progress_msg})"
            if last_progress_msg
            else ""
        )
        if yield_after_first_tick:
          err_msg = (
              f"Stage '{stage_name}' reached --max_poll_wait_seconds=0 after 1"
              f" probe{progress_note}. Yielding control back to"
              " operator/agent. State is preserved."
          )
        elif timeout > 0 and elapsed >= timeout:
          if wait_cap_active:
            err_msg = (
                f"Stage '{stage_name}' reached"
                f" --max_poll_wait_seconds={max_poll_wait_seconds} after"
                f" {elapsed:.1f}s{progress_note}. Yielding control back to"
                " operator/agent. State is preserved."
            )
          else:
            err_msg = (
                f"Stage '{stage_name}' polling timed out after {elapsed:.1f}s"
                f" waiting for external condition{progress_note}. Yielding"
                " control back to operator/agent. State is preserved."
            )
        else:
          err_msg = (
              f"Stage '{stage_name}' polling exceeded max attempts"
              f" ({max_attempts}){progress_note}. Yielding control back to"
              " operator/agent. State is preserved."
          )

        return _StageOutcome(
            stage_name=stage_name,
            status=_FAILED,
            message=err_msg,
            instructions=waiting_instr,
            is_poll_yield=True,
        )

      sleep_for = (
          min(interval, max(0.0, timeout - elapsed))
          if timeout > 0
          else interval
      )
      _sleep_or_cancel(sleep_for, cancel_event)

  def _yield_polling_stage(
      self,
      stage_name: str,
      passport: schema.Passport,
      payload_dict: dict[str, Any],
      err_msg: str,
      *,
      waiting_instructions: str = "",
      pending_notifications: Optional[list[tuple[str, str]]] = None,
  ) -> schema.Passport:
    """Stamps a POLL_YIELD and hands control back to the operator/agent."""
    yield_stamp = add_stamp(
        passport,
        stage_name,
        _FAILED,
        err_msg,
        reason=schema.Stamp.POLL_YIELD,
    )
    if waiting_instructions:
      yield_stamp.instructions = waiting_instructions
    notifications.safe_print(
        f"  ⏳ [{stage_name}] {self._redact(err_msg, payload_dict)}",
        flush=True,
    )
    self._emit_notification(
        f"Stage Waiting: {stage_name}",
        f"⏳ {stage_name}: waiting for an external condition",
        pending_notifications,
    )
    return passport

  def _run_python_worker(
      self,
      stage_name: str,
      stage: schema.Stage,
      input_snapshot: dict[str, Any],
      *,
      cancel_event: Optional[threading.Event] = None,
  ) -> _StageOutcome:
    """Executes a `python_action` stage with retries/rollback without Passport mutation."""
    python_action = stage.python_action
    assert python_action is not None
    max_attempts, initial_backoff, backoff_multiplier = effective_retry_policy(
        stage.retry_policy
        if stage.HasField("retry_policy") and stage.retry_policy
        else None
    )

    timeout = (
        stage.timeout_seconds if stage.HasField("timeout_seconds") else None
    )
    current_backoff = float(initial_backoff)
    attempts = 0
    live_workers: list[threading.Thread] = []

    while True:
      _raise_if_cancelled(cancel_event)
      attempts += 1
      try:
        new_payload, message = self._execute_action_with_timeout(
            stage_name,
            python_action,
            input_snapshot,
            timeout=timeout,
            cancel_event=cancel_event,
        )
        if attempts > 1:
          completed_msg = (
              f"{message} (completed after {attempts} attempts)"
              if message
              else f"Completed after {attempts} attempts."
          )
        else:
          completed_msg = message
        return _StageOutcome(
            stage_name=stage_name,
            status=_COMPLETED,
            message=completed_msg,
            stage_output=new_payload,
            info_message=message,
        )
      except EngineError as e:
        if cancel_event is not None and cancel_event.is_set():
          raise _RunCancelledError() from None
        if isinstance(e, StageTimeoutError) and e.worker is not None:
          live_workers.append(e.worker)
        if attempts < max_attempts and isinstance(e, StageTimeoutError):
          sleep_time = min(current_backoff, 300.0)
          actual_sleep = sleep_time * random.uniform(0.9, 1.1)
          # Spend the backoff letting the timed-out attempt finish; a new
          # attempt never overlaps one that is still running.
          deadline = time.monotonic() + actual_sleep
          for w in live_workers:
            _join_or_cancel(w, deadline, cancel_event)
          if not any(w.is_alive() for w in live_workers):
            live_workers.clear()
            notifications.safe_print(
                f"  Attempt {attempts} timed out for stage '{stage_name}':"
                f" {self._redact(str(e), input_snapshot)}. Retrying (capped"
                f" backoff: {sleep_time:.1f}s, backoff multiplier"
                f" {backoff_multiplier})..."
            )
            _sleep_or_cancel(
                max(0.0, deadline - time.monotonic()), cancel_event
            )
            current_backoff = min(current_backoff * backoff_multiplier, 300.0)
            continue

        fail_msg = (
            str(e) if isinstance(e, StageTimeoutError) else f"Engine error: {e}"
        )
        if attempts < max_attempts and isinstance(e, StageTimeoutError):
          fail_msg += (
              " Not retried: that attempt was still running when the"
              " backoff ended, and a second one would overlap it."
          )
        return self._fail_outcome(
            stage_name,
            stage,
            input_snapshot,
            fail_msg,
            live_workers=live_workers,
            error=e,
            cancel_event=cancel_event,
        )
      except Exception as e:  # pylint: disable=broad-exception-caught
        if cancel_event is not None and cancel_event.is_set():
          raise _RunCancelledError() from None
        if attempts >= max_attempts:
          return self._fail_outcome(
              stage_name,
              stage,
              input_snapshot,
              f"Failed after {attempts}"
              f" attempt{'s' if attempts != 1 else ''}. Last error:"
              f" {e}\n{traceback.format_exc()}",
              cancel_event=cancel_event,
          )

        sleep_time = min(current_backoff, 300.0)
        actual_sleep = sleep_time * random.uniform(0.9, 1.1)
        notifications.safe_print(
            f"  Attempt {attempts} failed for stage '{stage_name}':"
            f" {self._redact(str(e), input_snapshot)}. Retrying in"
            f" {actual_sleep:.1f}s (capped backoff: {sleep_time:.1f}s,"
            f" backoff multiplier {backoff_multiplier})..."
        )
        _sleep_or_cancel(actual_sleep, cancel_event)
        current_backoff = min(current_backoff * backoff_multiplier, 300.0)

  def _execute_operator_stage(
      self,
      stage_name: str,
      stage: schema.Stage,
      passport: schema.Passport,
      payload_dict: dict[str, Any],
      pending_notifications: Optional[list[tuple[str, str]]] = None,
  ) -> schema.Passport:
    """Suspends execution at an `operator_action` gate."""
    operator_action = stage.operator_action
    assert operator_action is not None
    try:
      instructions = str(
          evaluate_cel(
              operator_action.instructions,
              payload_dict,
              strict=self._strict_expressions,
          )
      )
      if not instructions.strip():
        raise ValueError(
            "Operator action instructions evaluated to an empty or"
            " whitespace-only string."
        )
    except Exception as e:  # pylint: disable=broad-exception-caught
      failed_stamp = add_stamp(passport, stage_name, _FAILED)
      failed_stamp.message = (
          "Operator action instructions evaluation failed:"
          f" {e}\n{traceback.format_exc()}"
      )

      self._announce_failure(
          stage_name,
          self._redact(failed_stamp.message, payload_dict),
          pending_notifications,
      )
      return passport

    resume_command = self.build_resume_command(stage_name, operator_action)

    paused_stamp = add_stamp(passport, stage_name, _PAUSED)
    summary = summarise(instructions)
    paused_stamp.message = f"Suspended waiting for operator action: {summary}"
    paused_stamp.instructions = instructions
    paused_stamp.resume_command = resume_command

    self._emit_notification(
        f"Operator Action Suspended: {stage_name}",
        f"⏸️ {stage_name}: suspended",
        pending_notifications,
    )

    raise OperatorActionSuspended(
        self.gate_briefing(
            stage_name,
            self._redact(instructions, payload_dict),
            resume_command,
        )
        + GATE_FOOTER
    )

  def build_subagent_dispatch_request(
      self,
      stage_name: str,
      payload_dict: dict[str, Any],
  ) -> subagent_dispatch.SubagentDispatchRequest:
    """Builds a scoped, secret-redacted dispatch request for `subagent_action`."""
    stage = self._stages_by_name.get(stage_name)
    if not stage or not _is_subagent_stage(stage):
      raise EngineError(f"Stage '{stage_name}' is not a subagent_action stage.")
    action = stage.subagent_action
    assert action is not None
    secret_keys = self.workflow.secret_keys
    redacted_full = redact_payload(payload_dict, secret_keys)
    safe_view = self.stage_payload_view(
        redacted_full, stage_name, include_self=False
    )
    schema_dict = (
        json.loads(action.json_schema)
        if action.json_schema and action.json_schema.strip()
        else subagent_dispatch.default_json_schema()
    )
    timeout_s = 0
    if stage.HasField("timeout_seconds") and stage.timeout_seconds is not None:
      timeout_s = int(stage.timeout_seconds)
    raw_prompt = evaluate_cel(
        action.prompt,
        safe_view,
        strict=self._strict_expressions,
    )
    if not isinstance(raw_prompt, str):
      raise ValueError(
          "Subagent action prompt must evaluate to a non-empty string, got"
          f" {type(raw_prompt).__name__}."
      )
    if not raw_prompt.strip():
      raise ValueError(
          "Subagent action prompt evaluated to an empty or whitespace-only"
          " string."
      )
    prompt_text = redact_text(raw_prompt, payload_dict, secret_keys)
    toolset = effective_subagent_toolset(action)
    evaluated_files = [
        evaluate_cel(expr, safe_view, strict=self._strict_expressions)
        for expr in action.context_files
    ]
    if evaluated_files:
      base_dir = (
          os.path.dirname(os.path.abspath(self.lightflow_path))
          if self.lightflow_path
          else os.getcwd()
      )
      forbidden = (self.state_dir,) if self.state_dir else ()
      context_files = subagent_dispatch.resolve_context_files(
          evaluated_files,
          base_dir=base_dir,
          stage_name=stage_name,
          forbidden_roots=forbidden,
      )
      if toolset == "NONE":
        subagent_dispatch.validate_inline_context_files(
            context_files, stage_name=stage_name
        )
    else:
      context_files = ()
    return subagent_dispatch.SubagentDispatchRequest(
        stage_name=stage_name,
        prompt=prompt_text,
        json_schema=schema_dict,
        context_files=context_files,
        toolset=toolset,
        role=action.role or "",
        subagent_type=action.subagent_type or "",
        workspace=effective_subagent_workspace(action),
        model=action.model or "",
        inherit_context=bool(action.inherit_context),
        timeout_seconds=timeout_s,
    )

  def has_pending_subagent_request(self, stage_name: str) -> bool:
    """Returns True when `execute()` freshly prepared a request for `stage_name`."""
    return stage_name in self._pending_subagent_requests

  def consume_pending_subagent_request(
      self, stage_name: str
  ) -> Optional[subagent_dispatch.SubagentDispatchRequest]:
    """Returns and removes the prepared dispatch snapshot for `stage_name`."""
    return self._pending_subagent_requests.pop(stage_name, None)

  def commit_subagent_result(
      self,
      stage_name: str,
      passport: schema.Passport,
      *,
      status: str,
      output: Any = None,
      error: str = "",
      conversation_ids: Sequence[str] = (),
      elapsed_seconds: Optional[float] = None,
      actor: str = "",
      pending_notifications: Optional[list[tuple[str, str]]] = None,
  ) -> bool:
    """Validates and commits an external `subagent_action` outcome onto `passport`."""
    stage = self.get_stage(stage_name)
    if not stage or not _is_subagent_stage(stage):
      raise EngineError(f"Stage '{stage_name}' is not a subagent_action stage.")
    action = stage.subagent_action
    assert action is not None
    payload_dict = payload_to_dict(passport.payload)
    secret_keys = self.workflow.secret_keys

    def _redact_msg(text: str) -> str:
      return redact_text_multi(
          text,
          (payload_dict,),
          secret_keys,
          stage_outputs=(output,) if isinstance(output, dict) else (),
      )

    def _fail_subagent(raw_msg: str) -> bool:
      failed_stamp = add_stamp(
          passport, stage_name, _FAILED, _redact_msg(raw_msg)
      )
      self.run_rollback_if_defined(
          stage_name,
          stage,
          passport,
          payload_dict,
          failed_stamp,
          pending_notifications=pending_notifications,
      )
      self._announce_failure(
          stage_name,
          _redact_msg(failed_stamp.message),
          pending_notifications,
      )
      return False

    if status != "COMPLETED":
      cid_note = (
          f" (conversations: {', '.join(conversation_ids)})"
          if conversation_ids
          else ""
      )
      return _fail_subagent(
          f"Subagent action failed: {error or 'external runner failed'}"
          f"{cid_note}"
      )
    if not isinstance(output, dict):
      return _fail_subagent(
          "Subagent action output must be a JSON object (dict), got"
          f" {type(output).__name__}."
      )
    if STAGE_OUTPUTS_KEY in output:
      return _fail_subagent(
          "Subagent action output cannot use reserved key"
          f" '{STAGE_OUTPUTS_KEY}'."
      )
    schema_dict = (
        json.loads(action.json_schema)
        if action.json_schema and action.json_schema.strip()
        else subagent_dispatch.default_json_schema()
    )
    try:
      validate_json_schema(output, schema_dict)
    except ValueError as e:
      return _fail_subagent(
          f"Subagent action output failed JSON schema validation: {e}"
      )
    try:
      payload_lib.validate_payload_serializable(output)
    except Exception as e:  # pylint: disable=broad-exception-caught
      return _fail_subagent(
          f"Subagent action output is not serializable in Passport: {e}"
      )

    pre_payload = (
        payload_to_dict(passport.payload) if self.workflow.secret_keys else None
    )
    self.scrub_passport_stamps(passport, payload_dict)
    self.apply_stage_result(
        payload_dict,
        stage_name,
        output,
        replace=True,
        warn_collisions=False,
        outputs_only=True,
    )
    set_payload(passport.payload, payload_dict)
    details: list[str] = []
    if elapsed_seconds is not None:
      details.append(f"elapsed {elapsed_seconds:.1f}s")
    if conversation_ids:
      details.append(f"conversations: {', '.join(conversation_ids)}")
    if actor:
      details.append(f"submitted by {actor}")
    msg = (
        f"Completed subagent_action ({'; '.join(details)})."
        if details
        else "Completed subagent_action."
    )
    add_stamp(passport, stage_name, _COMPLETED, msg)
    notifications.safe_print(f"  ✅ [{stage_name}] {msg}", flush=True)
    sources = (
        (pre_payload, payload_dict)
        if pre_payload is not None
        else (payload_dict,)
    )
    preview = _format_subagent_output_preview(
        output, self.workflow.secret_keys, payload_sources=sources
    )
    notifications.safe_print(f"    Output: {preview}", flush=True)
    self._emit_notification(
        f"Stage Completed: {stage_name}",
        f"✅ {stage_name}: completed",
        pending_notifications,
    )
    return True

  def _invoke_subagent_executor_with_timeout(
      self,
      stage_name: str,
      request: subagent_dispatch.SubagentDispatchRequest,
      *,
      cancel_event: Optional[threading.Event] = None,
  ) -> Any:
    """Runs `self._subagent_executor` with timeout, cancel, and SystemExit."""
    _raise_if_cancelled(cancel_event)
    assert self._subagent_executor is not None
    timeout = request.timeout_seconds
    has_timeout = bool(timeout and timeout > 0)
    if not has_timeout:
      try:
        res = self._subagent_executor(request)
      except SystemExit as exc:
        raise EngineError(
            f"Subagent executor called sys.exit({exc.code!r})."
        ) from exc
      except Exception:
        if cancel_event is not None and cancel_event.is_set():
          raise _RunCancelledError() from None
        raise
      _raise_if_cancelled(cancel_event)
      return res

    result_queue: queue.Queue[tuple[bool, Any]] = queue.Queue()

    def _run_worker() -> None:
      try:
        assert self._subagent_executor is not None
        res = self._subagent_executor(request)
        result_queue.put((True, res))
      except SystemExit as exc:
        result_queue.put((
            False,
            EngineError(f"Subagent executor called sys.exit({exc.code!r})."),
        ))
      except BaseException as exc:  # pylint: disable=broad-exception-caught
        result_queue.put((False, exc))

    worker = threading.Thread(
        target=_run_worker,
        daemon=True,
        name=f"lightflow-subagent-{stage_name}",
    )
    worker.start()
    deadline = time.monotonic() + timeout
    _join_or_cancel(worker, deadline, cancel_event)
    if worker.is_alive():
      err = StageTimeoutError(
          f"Stage '{stage_name}' exceeded timeout_seconds={timeout}. ⚠️ Its"
          " worker thread keeps running until the process exits; a rollback is"
          " only attempted once it has finished."
      )
      err.worker = worker
      raise err
    try:
      success, res = result_queue.get_nowait()
    except queue.Empty as e:
      raise EngineError(
          f"Stage '{stage_name}' subagent executor finished without returning a"
          " result."
      ) from e
    if not success:
      raise res
    _raise_if_cancelled(cancel_event)
    return res

  def _run_subagent_worker(
      self,
      stage_name: str,
      stage: schema.Stage,
      request: subagent_dispatch.SubagentDispatchRequest,
      input_snapshot: dict[str, Any],
      *,
      cancel_event: Optional[threading.Event] = None,
  ) -> _StageOutcome:
    """Executes a `subagent_action` stage in-process via `_subagent_executor`."""
    _raise_if_cancelled(cancel_event)
    live_workers: list[threading.Thread] = []
    try:
      result = self._invoke_subagent_executor_with_timeout(
          stage_name, request, cancel_event=cancel_event
      )
    except _RunCancelledError:
      raise
    except StageTimeoutError as e:
      if e.worker is not None:
        live_workers.append(e.worker)
      return self._fail_outcome(
          stage_name,
          stage,
          input_snapshot,
          str(e),
          live_workers=live_workers,
          cancel_event=cancel_event,
      )
    except Exception as e:  # pylint: disable=broad-exception-caught
      if cancel_event is not None and cancel_event.is_set():
        raise _RunCancelledError() from None
      return self._fail_outcome(
          stage_name,
          stage,
          input_snapshot,
          f"Subagent action failed: {e}\n{traceback.format_exc()}",
          cancel_event=cancel_event,
      )
    if inspect.isawaitable(result):
      if inspect.iscoroutine(result):
        result.close()
      return self._fail_outcome(
          stage_name,
          stage,
          input_snapshot,
          "Subagent executor must be synchronous and return a dict, got an"
          f" awaitable ({type(result).__name__}).",
          cancel_event=cancel_event,
      )
    if not isinstance(result, dict):
      return self._fail_outcome(
          stage_name,
          stage,
          input_snapshot,
          "Subagent action output must be a JSON object (dict), got"
          f" {type(result).__name__}.",
          cancel_event=cancel_event,
      )
    if STAGE_OUTPUTS_KEY in result:
      return self._fail_outcome(
          stage_name,
          stage,
          input_snapshot,
          "Subagent action output cannot use reserved key"
          f" '{STAGE_OUTPUTS_KEY}'.",
          cancel_event=cancel_event,
      )
    try:
      validate_json_schema(result, request.json_schema)
    except ValueError as e:
      detail = redact_text_multi(
          str(e),
          (input_snapshot,),
          self.workflow.secret_keys,
          stage_outputs=(result,),
      )
      return self._fail_outcome(
          stage_name,
          stage,
          input_snapshot,
          f"Subagent action output failed JSON schema validation: {detail}",
          cancel_event=cancel_event,
      )
    try:
      payload_lib.validate_payload_serializable(result)
    except Exception as e:  # pylint: disable=broad-exception-caught
      detail = redact_text_multi(
          str(e),
          (input_snapshot,),
          self.workflow.secret_keys,
          stage_outputs=(result,),
      )
      return self._fail_outcome(
          stage_name,
          stage,
          input_snapshot,
          f"Subagent action output is not serializable in Passport: {detail}",
          cancel_event=cancel_event,
      )
    preview = _format_subagent_output_preview(
        result, self.workflow.secret_keys, payload_sources=(input_snapshot,)
    )
    return _StageOutcome(
        stage_name=stage_name,
        status=_COMPLETED,
        message="Completed subagent_action.",
        stage_output=result,
        info_message=f"subagent_action completed | Output: {preview}",
    )

  def _prepare_stage(
      self,
      stage_name: str,
      passport: schema.Passport,
      save_callback: Optional[Callable[[schema.Passport], None]] = None,
      *,
      pending_notifications: Optional[list[tuple[str, str]]] = None,
      dispatch_id: str = "",
  ) -> tuple[_PrepKind, Optional[_PreparedStage]]:
    """Prepares a stage on the coordinator before optional worker execution.

    Evaluates trigger rules, `run_if`, stamps `PENDING`, and runs inline
    `operator_action` gates. Also serves as defense-in-depth for direct API
    callers that stamp `REARMED` without calling `clear_stage_outputs`,
    purging stale `payload.outputs.<stage>` before any stage starts, skips,
    pauses, or fails.

    Args:
      stage_name: Name of the stage to prepare.
      passport: Current run Passport mutated in place.
      save_callback: Optional persistence callback invoked after stamping.
      pending_notifications: Optional list receiving `(title, message)` tuples
        instead of invoking `send_notification` inline (so `_ParallelRun` can
        dispatch notifications after releasing `_state_lock`).
      dispatch_id: Active dispatch batch ID shared by ready `subagent_action`
        stages prepared in the same run.

    Returns:
      Tuple `(prep_kind, prepared)` where `prepared` is `(pending_stamp,
      input_snapshot)` when `prep_kind is _PrepKind.READY`, else None.
    """
    stage = self._stages_by_name.get(stage_name)
    if not stage:
      raise EngineError(f"Stage '{stage_name}' not found in configuration.")
    is_polling = _is_polling_stage(stage)
    is_gate = _is_gate_stage(stage)
    is_subagent = _is_subagent_stage(stage)
    is_rearmed_entry = False
    if self.is_outputs_only_mode():
      for st in reversed(passport.stamps):
        if st.stage_name == stage_name:
          is_rearmed_entry = is_rearmed_stamp(st)
          break

    # 0. Evaluate trigger rule against parent statuses
    should_run, target_status, reason = self.evaluate_trigger_rule(
        stage, passport
    )
    if not should_run:
      if target_status == schema.StampStatus.PAUSED:
        # Upstream gate is paused; do not stamp PAUSED on this dependent stage.
        raise OperatorActionSuspended(reason)
      if target_status == schema.StampStatus.STATUS_UNSPECIFIED:
        # Still waiting on parent stages; not a lifecycle transition.
        return _PrepKind.DEFERRED, None

      if is_rearmed_entry:
        self.clear_stage_outputs(passport, (stage_name,))
      stamp = add_stamp(passport, stage_name, target_status, reason)
      if reason == UPSTREAM_FAILED_MESSAGE:
        stamp.reason = schema.Stamp.UPSTREAM_FAILED

      # Only terminal outcomes are lifecycle transitions worth announcing.
      icon = _TRIGGER_NOTIFICATION_ICONS.get(target_status)
      if icon:
        if reason == UPSTREAM_FAILED_MESSAGE:
          # Collateral of an upstream failure, not a failure of its own: one
          # ❌ for the root cause is enough, so this title is not a milestone.
          notifications.safe_print(
              f"  ⛔ [{stage_name}] blocked: upstream failed", flush=True
          )
          self._emit_notification(
              f"Stage Blocked: {stage_name}",
              f"⛔ {stage_name}: blocked",
              pending_notifications,
          )
        else:
          status_name = schema.StampStatus.Name(target_status).title()
          # Stamp messages carry a "Skipped: " prefix; the line already
          # says so.
          why = reason.removeprefix("Skipped: ")
          notifications.safe_print(
              f"  ⏭️ [{stage_name}] skipped: {why}", flush=True
          )
          self._emit_notification(
              f"Stage {status_name}: {stage_name}",
              f"{icon} {stage_name}: {status_name.lower()}",
              pending_notifications,
          )
      return _PrepKind.TERMINAL, None

    if is_rearmed_entry:
      self.clear_stage_outputs(passport, (stage_name,))
    payload_dict = payload_to_dict(passport.payload)

    run_if_view = self.stage_payload_view(
        payload_dict, stage_name, include_self=False
    )

    # 1. Evaluate skip condition if set
    if stage.run_if:
      try:
        should_run = evaluate_cel(
            stage.run_if, run_if_view, strict=self._strict_expressions
        )
      except Exception as e:  # pylint: disable=broad-exception-caught
        failed_stamp = add_stamp(passport, stage_name, _FAILED)
        failed_stamp.message = (
            f"Condition evaluation failed: {e}\n{traceback.format_exc()}"
        )
        self._announce_failure(
            stage_name,
            self._redact(failed_stamp.message, payload_dict),
            pending_notifications,
        )
        return _PrepKind.TERMINAL, None

      if not should_run:
        add_stamp(
            passport,
            stage_name,
            _SKIPPED,
            f"Skipped via condition: {stage.run_if}",
        )
        notifications.safe_print(
            f"  ⏭️ [{stage_name}] skipped: run_if is false ({stage.run_if})",
            flush=True,
        )
        self._emit_notification(
            f"Stage Skipped: {stage_name}",
            f"⏭️ {stage_name}: skipped",
            pending_notifications,
        )
        return _PrepKind.TERMINAL, None

    # External subagent_action dispatch prepares before stamping so
    # passport.json transitions atomically to PENDING(SUBAGENT_DISPATCH) in a
    # single save (no intermediate un-reasoned PENDING window and 1 fsync).
    if is_subagent and self._subagent_executor is None:
      try:
        subagent_req = self.build_subagent_dispatch_request(
            stage_name, payload_dict
        )
      except Exception as e:  # pylint: disable=broad-exception-caught
        err_msg = self._redact(
            f"Subagent action preparation failed: {e}\n"
            f"{traceback.format_exc()}",
            payload_dict,
        )
        failed_stamp = add_stamp(passport, stage_name, _FAILED, err_msg)
        self._announce_failure(
            stage_name,
            self._redact(failed_stamp.message, payload_dict),
            pending_notifications,
        )
        return _PrepKind.TERMINAL, None
      effective_did = dispatch_id or subagent_dispatch.next_dispatch_id(
          passport
      )
      self._pending_subagent_requests[stage_name] = subagent_req
      pending_stamp = add_stamp(
          passport,
          stage_name,
          _PENDING,
          "Dispatched for isolated subagent execution"
          f" (dispatch_id={effective_did}).",
          reason=schema.Stamp.SUBAGENT_DISPATCH,
      )
      pending_stamp.dispatch_id = effective_did
      if save_callback:
        save_callback(passport)
      notifications.safe_print(
          f"  🤖 [{stage_name}] dispatched (dispatch_id={effective_did})",
          flush=True,
      )
      self._emit_notification(
          f"Subagent Action Dispatched: {stage_name}",
          f"🤖 {stage_name}: dispatched",
          pending_notifications,
      )
      raise SubagentDispatchSuspended(
          f"Stage '{stage_name}' dispatched for isolated subagent execution"
          f" (dispatch_id={effective_did})."
      )

    # 2. Append PENDING stamp to register started state
    pending_stamp = add_stamp(passport, stage_name, _PENDING)
    if save_callback:
      save_callback(passport)

    self._emit_notification(
        f"Stage Entered: {stage_name}",
        f"🎬 {stage_name}: entered",
        pending_notifications,
    )

    if is_gate:
      # Raises OperatorActionSuspended on pause; returns only if instructions
      # evaluation failed (recording a FAILED stamp).
      self._execute_operator_stage(
          stage_name,
          stage,
          passport,
          run_if_view,
          pending_notifications=pending_notifications,
      )
      return _PrepKind.TERMINAL, None

    if is_subagent:
      try:
        subagent_req = self.build_subagent_dispatch_request(
            stage_name, payload_dict
        )
      except Exception as e:  # pylint: disable=broad-exception-caught
        err_msg = self._redact(
            f"Subagent action preparation failed: {e}\n"
            f"{traceback.format_exc()}",
            payload_dict,
        )
        failed_stamp = add_stamp(passport, stage_name, _FAILED, err_msg)
        self._announce_failure(
            stage_name,
            self._redact(failed_stamp.message, payload_dict),
            pending_notifications,
        )
        return _PrepKind.TERMINAL, None
      return _PrepKind.READY, _PreparedStage(
          pending_stamp=pending_stamp,
          input_snapshot=run_if_view,
          subagent_request=subagent_req,
      )

    if is_polling or _is_python_stage(stage):
      stage_input = (
          self.stage_payload_view(payload_dict, stage_name, include_self=True)
          if is_polling
          else run_if_view
      )
      return _PrepKind.READY, _PreparedStage(
          pending_stamp=pending_stamp, input_snapshot=stage_input
      )

    err_msg = f"Stage '{stage_name}' has no defined action rule."
    failed_stamp = add_stamp(passport, stage_name, _FAILED, err_msg)
    self._announce_failure(
        stage_name,
        self._redact(failed_stamp.message, payload_dict),
        pending_notifications,
    )
    raise EngineError(err_msg)

  def _run_prepared_stage(
      self,
      stage_name: str,
      input_snapshot: dict[str, Any],
      *,
      subagent_request: Optional[
          subagent_dispatch.SubagentDispatchRequest
      ] = None,
      on_poll_tick: Optional[Callable[[str, dict[str, Any], str], None]] = None,
      on_poll_instructions: Optional[Callable[[str, str], None]] = None,
      max_poll_wait_seconds: Optional[int] = None,
      cancel_event: Optional[threading.Event] = None,
  ) -> _StageOutcome:
    """Runs a prepared Python, polling, or in-process subagent stage."""
    stage = self._stages_by_name.get(stage_name)
    if not stage:
      raise EngineError(f"Stage '{stage_name}' not found in configuration.")
    if _is_subagent_stage(stage):
      assert subagent_request is not None
      return self._run_subagent_worker(
          stage_name,
          stage,
          subagent_request,
          input_snapshot,
          cancel_event=cancel_event,
      )
    if _is_polling_stage(stage):
      assert on_poll_tick is not None
      return self._run_polling_worker(
          stage_name,
          stage,
          input_snapshot,
          on_poll_tick=on_poll_tick,
          on_poll_instructions=on_poll_instructions,
          max_poll_wait_seconds=max_poll_wait_seconds,
          cancel_event=cancel_event,
      )
    if _is_python_stage(stage):
      return self._run_python_worker(
          stage_name, stage, input_snapshot, cancel_event=cancel_event
      )
    raise EngineError(f"Stage '{stage_name}' has no defined action rule.")

  def _commit_stage_outcome(
      self,
      outcome: _StageOutcome,
      passport: schema.Passport,
      *,
      pending_notifications: Optional[list[tuple[str, str]]] = None,
  ) -> schema.Passport:
    """Commits a worker's `_StageOutcome` onto `passport` (coordinator-only)."""
    stage_name = outcome.stage_name
    payload_dict = payload_to_dict(passport.payload)
    stage = self._stages_by_name.get(stage_name)
    is_polling = _is_polling_stage(stage)
    is_subagent = _is_subagent_stage(stage)

    if outcome.stage_output is not None:
      replace_stage = not is_polling and outcome.status == _COMPLETED
      self.scrub_passport_stamps(passport, payload_dict)
      self.apply_stage_result(
          payload_dict,
          stage_name,
          outcome.stage_output,
          replace=replace_stage,
          warn_collisions=not is_subagent,
          outputs_only=True if is_subagent else None,
      )
      set_payload(passport.payload, payload_dict)

    if outcome.is_poll_yield:
      return self._yield_polling_stage(
          stage_name,
          passport,
          payload_dict,
          outcome.message,
          waiting_instructions=outcome.instructions,
          pending_notifications=pending_notifications,
      )

    add_stamp(passport, stage_name, outcome.status, outcome.message)
    if outcome.status == _COMPLETED:
      if outcome.info_message:
        notifications.safe_print(
            f"  ℹ️ [{stage_name}]"
            f" {self._redact(outcome.info_message, payload_dict)}"
        )
      self._emit_notification(
          f"Stage Completed: {stage_name}",
          f"✅ {stage_name}: completed",
          pending_notifications,
      )
    for title, msg in outcome.notifications:
      self._emit_notification(title, msg, pending_notifications)
    return passport

  @staticmethod
  def _ensure_failed_stamp(
      passport: schema.Passport, stage_name: str, err: Exception
  ) -> None:
    """Appends a FAILED stamp if `stage_name`'s latest stamp is not FAILED."""
    for stamp in reversed(passport.stamps):
      if stamp.stage_name == stage_name:
        if stamp.status == _FAILED:
          return
        break
    add_stamp(passport, stage_name, _FAILED, str(err))

  def _execute_sequential(
      self,
      compiled: list[str],
      passport: schema.Passport,
      save_callback: Optional[Callable[[schema.Passport], None]],
      *,
      max_poll_wait_seconds: Optional[int],
  ) -> schema.Passport:
    """Runs stages inline on the calling thread (`max_concurrency == 1`)."""
    dispatch_id = subagent_dispatch.next_dispatch_id(passport)
    waiting_shadow: set[str] = set()
    latest_stamps = {s.stage_name: s for s in passport.stamps}
    for name, stamp in latest_stamps.items():
      if (
          stamp.status == _PAUSED
          or is_poll_yield_stamp(stamp)
          or is_subagent_dispatch_stamp(stamp)
      ):
        waiting_shadow.update(self.get_downstream_dependents(name))
    try:
      for stage_name in compiled:
        latest = latest_stamps.get(stage_name)
        if stage_name in waiting_shadow or (
            latest is not None
            and (
                latest.status in (_COMPLETED, _SKIPPED, _FAILED, _PAUSED)
                or is_subagent_dispatch_stamp(latest)
            )
        ):
          continue
        stamps_before = len(passport.stamps)
        pending_notifications: list[tuple[str, str]] = []
        try:
          self._execute_stage_step(
              stage_name,
              passport,
              save_callback=save_callback,
              max_poll_wait_seconds=max_poll_wait_seconds,
              pending_notifications=pending_notifications,
              dispatch_id=dispatch_id,
          )
          if save_callback and len(passport.stamps) > stamps_before:
            save_callback(passport)
          self._flush_notifications(pending_notifications)
          for stamp in passport.stamps[stamps_before:]:
            latest_stamps[stamp.stage_name] = stamp
          latest_after = latest_stamps.get(stage_name)
          if latest_after is not None and is_poll_yield_stamp(latest_after):
            waiting_shadow.update(self.get_downstream_dependents(stage_name))
        except OperatorActionSuspended:
          if save_callback and len(passport.stamps) > stamps_before:
            save_callback(passport)
          self._flush_notifications(pending_notifications)
          for stamp in passport.stamps[stamps_before:]:
            latest_stamps[stamp.stage_name] = stamp
          waiting_shadow.update(self.get_downstream_dependents(stage_name))
        except SubagentDispatchSuspended:
          # _prepare_stage already saved the atomic SUBAGENT_DISPATCH stamp.
          self._flush_notifications(pending_notifications)
          for stamp in passport.stamps[stamps_before:]:
            latest_stamps[stamp.stage_name] = stamp
          waiting_shadow.update(self.get_downstream_dependents(stage_name))
        except (StageTimeoutError, EngineError) as err:
          self._ensure_failed_stamp(passport, stage_name, err)
          if save_callback and len(passport.stamps) > stamps_before:
            save_callback(passport)
          self._flush_notifications(pending_notifications)
          for stamp in passport.stamps[stamps_before:]:
            latest_stamps[stamp.stage_name] = stamp
    except BaseException:
      if save_callback:
        try:
          save_callback(passport)
        except Exception:  # pylint: disable=broad-exception-caught
          pass
      raise
    return passport

  def execute(
      self,
      passport: schema.Passport,
      save_callback: Optional[Callable[[schema.Passport], None]] = None,
      *,
      max_concurrency: Optional[int] = None,
      max_poll_wait_seconds: Optional[int] = None,
  ) -> schema.Passport:
    """Executes all runnable DAG stages up to `max_concurrency`.

    Auto-compiles the workflow if `compile()` has not been called yet so
    DAG ancestor and top-level read metadata are always populated. Unlike
    `execute_stage`,
    stage-level `OperatorActionSuspended`, `StageTimeoutError`, and
    `EngineError` outcomes are recorded as stamps on `passport` (and persisted
    via `save_callback`) rather than raised, allowing independent branches and
    `ALL_DONE` stages to complete.

    Args:
      passport: Run state mutated in place and persisted via `save_callback`.
      save_callback: Optional persistence hook invoked under a single lock on
        stage transitions, poll ticks, and abort recovery. Note: when
        `max_concurrency > 1`, `polling_policy` ticks invoke `save_callback`
        from worker threads (while holding that lock); notification handlers
        always run on the coordinator thread after state is persisted and
        unlocked.
      max_concurrency: Optional override (1..64); defaults to manifest setting.
        When 1, runs sequentially inline without spawning worker threads.
      max_poll_wait_seconds: Optional per-stage polling wait cap in seconds.

    Returns:
      The updated `passport`.

    Raises:
      EngineError: If the workflow fails compilation or `max_concurrency` is
        out of range.
      KeyboardInterrupt: Cancels in-flight workers (if any), persists
        `passport`, and re-raises.
      Exception: Unexpected non-stage-error exceptions cancel in-flight
        workers (if any), persist `passport`, and re-raise.
    """
    effective_concurrency = effective_max_concurrency(
        self.lightflow, max_concurrency
    )
    compiled = self._ensure_compiled()
    if effective_concurrency == 1:
      return self._execute_sequential(
          compiled,
          passport,
          save_callback,
          max_poll_wait_seconds=max_poll_wait_seconds,
      )
    return _ParallelRun(
        self,
        compiled,
        passport,
        max_concurrency=effective_concurrency,
        save_callback=save_callback,
        max_poll_wait_seconds=max_poll_wait_seconds,
    ).run()

  def _execute_stage_step(
      self,
      stage_name: str,
      passport: schema.Passport,
      save_callback: Optional[Callable[[schema.Passport], None]] = None,
      *,
      max_poll_wait_seconds: Optional[int] = None,
      pending_notifications: Optional[list[tuple[str, str]]] = None,
      dispatch_id: str = "",
  ) -> schema.Passport:
    """Runs one stage sequentially without saving the terminal outcome."""
    _, prepared = self._prepare_stage(
        stage_name,
        passport,
        save_callback=save_callback,
        pending_notifications=pending_notifications,
        dispatch_id=dispatch_id,
    )
    if prepared is None:
      return passport
    if pending_notifications:
      self._flush_notifications(pending_notifications)
      pending_notifications.clear()
    if _is_polling_stage(self.get_stage(stage_name)):
      on_poll_tick, on_poll_instructions = self._make_poll_callbacks(
          passport, prepared.pending_stamp, save_callback
      )
    else:
      on_poll_tick, on_poll_instructions = None, None
    outcome = self._run_prepared_stage(
        stage_name,
        prepared.input_snapshot,
        subagent_request=prepared.subagent_request,
        on_poll_tick=on_poll_tick,
        on_poll_instructions=on_poll_instructions,
        max_poll_wait_seconds=max_poll_wait_seconds,
    )
    self._commit_stage_outcome(
        outcome, passport, pending_notifications=pending_notifications
    )
    if outcome.error is not None:
      raise outcome.error
    return passport

  def execute_stage(
      self,
      stage_name: str,
      passport: schema.Passport,
      save_callback: Optional[Callable[[schema.Passport], None]] = None,
      *,
      max_poll_wait_seconds: Optional[int] = None,
  ) -> schema.Passport:
    """Executes a single workflow stage sequentially, updating the Passport.

    Respects outputs-only payload isolation when `manifest.max_concurrency > 1`,
    but does not auto-compile the workflow (call `compile()` first if
    manifest-level validation is desired).

    Args:
      stage_name: Name of the stage to execute.
      passport: Run Passport mutated in place.
      save_callback: Optional persistence callback invoked during execution.
      max_poll_wait_seconds: Optional polling wait cap in seconds.

    Returns:
      The updated `passport`.
    """
    return self._execute_stage_step(
        stage_name,
        passport,
        save_callback=save_callback,
        max_poll_wait_seconds=max_poll_wait_seconds,
    )

  def gate_briefing(
      self, stage_name: str, instructions: str, resume_command: str
  ) -> str:
    """Renders what an operator needs to resolve a paused gate."""
    stage = self.get_stage(stage_name)
    action = stage.operator_action if stage else None
    json_schema = action.json_schema if action else ""
    briefing = (
        f"Lightflow execution suspended at operator action '{stage_name}'."
        f"\n\nInstructions: {instructions}"
    )
    if json_schema:
      briefing += f"\n\nPayload Schema:\n{json_schema}"
    if resume_command:
      briefing += f"\n\nResume with:\n{resume_command}"
      briefing += f"\n  {resume_note(json_schema)}"
    return briefing


class _ParallelRun:
  """Per-run coordinator state for `LightflowEngine.execute`."""

  def __init__(
      self,
      eng: LightflowEngine,
      ordered_stages: list[str],
      passport: schema.Passport,
      *,
      max_concurrency: int,
      save_callback: Optional[Callable[[schema.Passport], None]],
      max_poll_wait_seconds: Optional[int],
  ):
    self._engine = eng
    self._passport = passport
    self._max_concurrency = max_concurrency
    self._save_callback = save_callback
    self._max_poll_wait_seconds = max_poll_wait_seconds
    self._stage_order_index = {name: i for i, name in enumerate(ordered_stages)}
    self._state_lock = threading.Lock()
    self._cancel_event = threading.Event()
    self._ts = eng._build_topological_sorter()
    self._dispatch_id = subagent_dispatch.next_dispatch_id(passport)
    self._in_flight: dict[str, threading.Thread] = {}
    self._done_queue: queue.Queue[
        tuple[str, Optional[_StageOutcome], Optional[BaseException]]
    ] = queue.Queue()

  def _start_worker(
      self,
      stage_name: str,
      input_snapshot: dict[str, Any],
      subagent_request: Optional[subagent_dispatch.SubagentDispatchRequest],
      on_tick: Optional[Callable[[str, dict[str, Any], str], None]],
      on_instr: Optional[Callable[[str, str], None]],
  ) -> None:
    """Starts one daemon worker thread and queues its completion tuple."""

    def _run() -> None:
      try:
        outcome = self._engine._run_prepared_stage(
            stage_name,
            input_snapshot,
            subagent_request=subagent_request,
            on_poll_tick=on_tick,
            on_poll_instructions=on_instr,
            max_poll_wait_seconds=self._max_poll_wait_seconds,
            cancel_event=self._cancel_event,
        )
      except BaseException as exc:  # pylint: disable=broad-exception-caught
        self._done_queue.put((stage_name, None, exc))
      else:
        self._done_queue.put((stage_name, outcome, None))

    # Daemon threads let timeouts and cancellation exit cleanly without
    # blocking interpreter shutdown.
    worker = threading.Thread(
        target=_run, daemon=True, name=f"lightflow-worker-{stage_name}"
    )
    worker.start()
    self._in_flight[stage_name] = worker

  def _dispatch_ready(self, ready_queue: list[str]) -> tuple[list[str], bool]:
    """Dispatches ready stages up to `max_concurrency`, running gates inline."""
    remaining_ready: list[str] = []
    progressed = False
    with self._state_lock:
      latest_stamps = {s.stage_name: s for s in self._passport.stamps}
    # Fast-forward already-terminal stages first so newly unblocked lower-index
    # descendants join ready_queue in topological priority order before bounded
    # worker slots are consumed by higher-index branches.
    runnable: list[str] = []
    for stage_name in ready_queue:
      latest = latest_stamps.get(stage_name)
      if latest is not None:
        if (
            latest.status == _PAUSED
            or is_poll_yield_stamp(latest)
            or is_subagent_dispatch_stamp(latest)
        ):
          continue
        if latest.status in (_COMPLETED, _SKIPPED, _FAILED):
          self._ts.done(stage_name)
          progressed = True
          continue
      runnable.append(stage_name)
    if progressed:
      return runnable, True

    for idx, stage_name in enumerate(runnable):
      stage_proto = self._engine.get_stage(stage_name)
      is_inline = _is_gate_stage(stage_proto) or (
          _is_subagent_stage(stage_proto)
          and self._engine._subagent_executor is None
      )
      if not is_inline and len(self._in_flight) >= self._max_concurrency:
        remaining_ready.append(stage_name)
        continue

      is_polling = _is_polling_stage(stage_proto)
      pending_notifications: list[tuple[str, str]] = []
      prep_kind = _PrepKind.DEFERRED
      prepared = None
      suspended = False
      failed_fast = False
      with self._state_lock:
        try:
          prep_kind, prepared = self._engine._prepare_stage(
              stage_name,
              self._passport,
              save_callback=self._save_callback,
              pending_notifications=pending_notifications,
              dispatch_id=self._dispatch_id,
          )
          if prep_kind is _PrepKind.TERMINAL and self._save_callback:
            self._save_callback(self._passport)
        except OperatorActionSuspended:
          if self._save_callback:
            self._save_callback(self._passport)
          suspended = True
        except SubagentDispatchSuspended:
          # _prepare_stage already saved the atomic SUBAGENT_DISPATCH stamp.
          suspended = True
        except (StageTimeoutError, EngineError) as err:
          self._engine._ensure_failed_stamp(self._passport, stage_name, err)
          if self._save_callback:
            self._save_callback(self._passport)
          failed_fast = True
      self._engine._flush_notifications(pending_notifications)
      if suspended:
        continue
      if failed_fast or prep_kind is _PrepKind.TERMINAL:
        self._ts.done(stage_name)
        return remaining_ready + runnable[idx + 1 :], True
      if prepared is None:
        continue

      if is_polling:
        on_tick, on_instr = self._engine._make_poll_callbacks(
            self._passport,
            prepared.pending_stamp,
            self._save_callback,
            lock=self._state_lock,
            cancel_event=self._cancel_event,
        )
      else:
        on_tick, on_instr = None, None
      self._start_worker(
          stage_name,
          prepared.input_snapshot,
          prepared.subagent_request,
          on_tick,
          on_instr,
      )
    return remaining_ready, progressed

  def _wait_for_done(
      self,
  ) -> list[tuple[str, Optional[_StageOutcome], Optional[BaseException]]]:
    """Blocks briefly for at least one finished worker, draining ready ones."""
    try:
      # Bounded wait ensures Windows delivers SIGINT promptly.
      first = self._done_queue.get(timeout=0.5)
    except queue.Empty:
      return []
    done = [first]
    while True:
      try:
        done.append(self._done_queue.get_nowait())
      except queue.Empty:
        return done

  def _reap_completed(
      self,
      done_items: list[
          tuple[str, Optional[_StageOutcome], Optional[BaseException]]
      ],
  ) -> None:
    """Commits finished worker outcomes in deterministic topological order."""
    fatal_exc: Optional[BaseException] = None
    unsaved_notifications: list[tuple[str, str]] = []

    def _try_save() -> bool:
      nonlocal fatal_exc
      if not self._save_callback:
        return True
      try:
        self._save_callback(self._passport)
        return True
      except BaseException as save_err:  # pylint: disable=broad-exception-caught
        if fatal_exc is None:
          self._cancel_event.set()
          fatal_exc = save_err
        return False

    for stage_name, outcome, exc in sorted(
        done_items,
        key=lambda item: self._stage_order_index.get(item[0], 0),
    ):
      worker = self._in_flight.pop(stage_name, None)
      if worker is not None:
        worker.join(timeout=1.0)
      if exc is not None:
        if isinstance(exc, (StageTimeoutError, EngineError)):
          with self._state_lock:
            self._engine._ensure_failed_stamp(self._passport, stage_name, exc)
            saved = _try_save()
          if saved and unsaved_notifications:
            to_flush = list(unsaved_notifications)
            unsaved_notifications.clear()
            self._engine._flush_notifications(to_flush)
          self._ts.done(stage_name)
          continue
        # Stop still-running workers immediately, but finish committing other
        # already-completed stages in this batch so completed side effects are
        # never lost and duplicated on resume.
        self._cancel_event.set()
        if fatal_exc is None:
          fatal_exc = exc
        continue
      assert outcome is not None
      with self._state_lock:
        self._engine._commit_stage_outcome(
            outcome, self._passport, pending_notifications=unsaved_notifications
        )
        saved = _try_save()
      if saved and unsaved_notifications:
        to_flush = list(unsaved_notifications)
        unsaved_notifications.clear()
        self._engine._flush_notifications(to_flush)
      if not outcome.is_poll_yield:
        self._ts.done(stage_name)
    if fatal_exc is not None:
      raise fatal_exc

  def run(self) -> schema.Passport:
    """Executes the DAG until completion, pause, yield, or fatal abort."""
    with self._engine._parallel_import_scope():
      self._ts.prepare()
      ready_queue: list[str] = []
      try:
        while self._ts.is_active():
          newly_ready = sorted(
              self._ts.get_ready(),
              key=lambda s: self._stage_order_index.get(s, 0),
          )
          if newly_ready:
            ready_queue.extend(newly_ready)
            ready_queue.sort(key=lambda s: self._stage_order_index.get(s, 0))

          ready_queue, progressed = self._dispatch_ready(ready_queue)
          if progressed:
            continue
          if not self._in_flight:
            break

          done_items = self._wait_for_done()
          if done_items:
            self._reap_completed(done_items)
      except BaseException:
        self._cancel_event.set()
        with self._state_lock:
          if self._save_callback:
            try:
              self._save_callback(self._passport)
            except Exception:  # pylint: disable=broad-exception-caught
              pass
        raise
      finally:
        self._cancel_event.set()
    return self._passport


GATE_FOOTER = (
    "\n\nOperator action: follow the Instructions above, then run the Resume"
    " command."
)
