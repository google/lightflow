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

import copy
import os
import random
import sys
import threading
import time
import traceback
from typing import Any, Callable, Collection, Mapping, Optional, Sequence

# pylint: disable=g-import-not-at-top,g-bad-import-order
try:
  from . import cel_lite
  from . import compiler as compiler_lib
  from . import executor as executor_lib
  from . import expander
  from . import integrity
  from . import notifications
  from . import parallel as parallel_lib
  from . import payload as payload_lib
  from . import polling as polling_lib
  from . import schema
  from . import subagent_dispatch
  from . import subagent_lifecycle as subagent_lifecycle_lib
except ImportError:
  from lightflow import cel_lite  # pyrefly: ignore[missing-import]
  from lightflow import compiler as compiler_lib  # pyrefly: ignore[missing-import]
  from lightflow import executor as executor_lib  # pyrefly: ignore[missing-import]
  from lightflow import expander  # pyrefly: ignore[missing-import]
  from lightflow import integrity  # pyrefly: ignore[missing-import]
  from lightflow import notifications  # pyrefly: ignore[missing-import]
  from lightflow import parallel as parallel_lib  # pyrefly: ignore[missing-import]
  from lightflow import payload as payload_lib  # pyrefly: ignore[missing-import]
  from lightflow import polling as polling_lib  # pyrefly: ignore[missing-import]
  from lightflow import schema  # pyrefly: ignore[missing-import]
  from lightflow import subagent_dispatch  # pyrefly: ignore[missing-import]
  from lightflow import subagent_lifecycle as subagent_lifecycle_lib  # pyrefly: ignore[missing-import]
# pylint: enable=g-import-not-at-top,g-bad-import-order

# pylint: disable=protected-access
EngineError = cel_lite.EngineError
StageTimeoutError = cel_lite.StageTimeoutError
_POLL_HEARTBEAT_INTERVAL_SECONDS = polling_lib._POLL_HEARTBEAT_INTERVAL_SECONDS
_SUBAGENT_OUTPUT_PREVIEW_MAX_CHARS = (
    subagent_lifecycle_lib._SUBAGENT_OUTPUT_PREVIEW_MAX_CHARS
)
_format_subagent_output_preview = (
    subagent_lifecycle_lib._format_subagent_output_preview
)
_format_poll_elapsed = polling_lib._format_poll_elapsed
poll_tick_budget = polling_lib.poll_tick_budget


MissingFieldError = cel_lite.MissingFieldError
OperatorActionSuspended = cel_lite.OperatorActionSuspended
SubagentDispatchSuspended = cel_lite.SubagentDispatchSuspended
ManualGateSuspended = cel_lite.ManualGateSuspended

parse_expression = cel_lite.parse_expression
scan_template = cel_lite.scan_template
template_to_cel = cel_lite.template_to_cel
extract_stage_status_refs = cel_lite.extract_stage_status_refs
extract_undefined_identifiers = cel_lite.extract_undefined_identifiers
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
is_subagent_repair_stamp = payload_lib.is_subagent_repair_stamp
is_subagent_redispatch_stamp = payload_lib.is_subagent_redispatch_stamp
is_subagent_repair_exhausted_stamp = (
    payload_lib.is_subagent_repair_exhausted_stamp
)
is_protected_path_failure_stamp = payload_lib.is_protected_path_failure_stamp
cel_stage_status_from_stamp = payload_lib.cel_stage_status_from_stamp
is_program_changed_stamp = payload_lib.is_program_changed_stamp
subagent_repair_attempts_used = payload_lib.subagent_repair_attempts_used
latest_subagent_repair_feedback = payload_lib.latest_subagent_repair_feedback
top_level_key_provenance = payload_lib.top_level_key_provenance
normalize_struct_numbers = payload_lib.normalize_struct_numbers
payload_to_dict = payload_lib.payload_to_dict
set_payload = payload_lib.set_payload
PASSPORT_FORMAT_VERSION = payload_lib.PASSPORT_FORMAT_VERSION
passport_to_json = payload_lib.passport_to_json
passport_from_json = payload_lib.passport_from_json
static_kwargs_dict = payload_lib.static_kwargs_dict
dry_run_output_dict = payload_lib.dry_run_output_dict
effective_retry_policy = payload_lib.effective_retry_policy

# ------------------- COMPILER & EXECUTOR HELPERS -------------------

load_lightflow = compiler_lib.load_lightflow
resolve_lightflow_path = compiler_lib.resolve_lightflow_path
MAX_CONCURRENCY_LIMIT = compiler_lib.MAX_CONCURRENCY_LIMIT
effective_max_concurrency = compiler_lib.effective_max_concurrency
effective_subagent_toolset = compiler_lib.effective_subagent_toolset
effective_subagent_workspace = compiler_lib.effective_subagent_workspace
effective_operator_instructions_expr = (
    compiler_lib.effective_operator_instructions_expr
)
effective_waiting_instructions_expr = (
    compiler_lib.effective_waiting_instructions_expr
)
effective_subagent_prompt_expr = compiler_lib.effective_subagent_prompt_expr
effective_subagent_role_expr = compiler_lib.effective_subagent_role_expr
MAX_SUBAGENT_REPAIRS = compiler_lib.MAX_SUBAGENT_REPAIRS
effective_subagent_max_repairs = compiler_lib.effective_subagent_max_repairs
effective_stage_protected_paths = compiler_lib.effective_stage_protected_paths
is_outputs_only_lightflow = compiler_lib.is_outputs_only_lightflow
collect_static_secret_values = compiler_lib.collect_static_secret_values
expand_loops = expander.expand_loops
LoopCollectorSpec = expander.LoopCollectorSpec
LoopMetadata = expander.LoopMetadata
PROGRAM_AUDIT_STAGE = integrity.PROGRAM_AUDIT_STAGE
compute_program_digests = integrity.compute_program_digests
diff_program_digests = integrity.diff_program_digests
format_program_drift_summary = integrity.format_program_drift_summary
snapshot_protected_paths = integrity.snapshot_protected_paths
diff_protected_snapshots = integrity.diff_protected_snapshots
serialize_protected_snapshot = integrity.serialize_protected_snapshot
deserialize_protected_snapshot = integrity.deserialize_protected_snapshot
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
PollingMixin = polling_lib.PollingMixin
SubagentLifecycleMixin = subagent_lifecycle_lib.SubagentLifecycleMixin
_ParallelRun = parallel_lib._ParallelRun
_is_polling_stage = executor_lib._is_polling_stage
_is_gate_stage = executor_lib._is_gate_stage
_is_subagent_stage = executor_lib._is_subagent_stage
_is_python_stage = executor_lib._is_python_stage
_PrepKind = executor_lib._PrepKind
_PreparedStage = executor_lib._PreparedStage
_DeferredSubagentDispatch = executor_lib._DeferredSubagentDispatch
_StageOutcome = executor_lib._StageOutcome


def check_shrunk_loop_orphans(
    loop_metadata: expander.LoopMetadata,
    passport: Optional[schema.Passport],
    *,
    loop_name: Optional[str] = None,
) -> None:
  """Raises `EngineError` if `passport` has stamps beyond `max_iterations`."""
  if (
      passport is None
      or not isinstance(loop_metadata, expander.LoopMetadata)
      or not loop_metadata.has_loops
  ):
    return
  sep = expander._LOOP_STAGE_SEPARATOR
  if loop_name is not None:
    spec_only = loop_metadata.get_collector(loop_name)
    targets = [(loop_name, spec_only)] if spec_only is not None else []
  else:
    targets = list(loop_metadata.collectors.items())
  for cur_loop_name, spec in targets:
    prefix = f"{cur_loop_name}{sep}"
    body_set = frozenset(spec.body_stage_names)
    orphan_iters: set[int] = set()
    orphan_stages: set[str] = set()
    removed_inner_stages: set[str] = set()
    for stamp in passport.stamps:
      if is_program_changed_stamp(stamp):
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
          orphan_iters.add(iter_num)
          orphan_stages.add(s_name)
        elif parts[1] not in body_set:
          removed_inner_stages.add(s_name)
    if orphan_iters:
      min_needed = max(orphan_iters)
      raise EngineError(
          f"Loop '{cur_loop_name}' has recorded passport stamp(s) for"
          f" iteration(s) {sorted(orphan_iters)} beyond current"
          f" max_iterations={spec.max_iterations}"
          f" ({', '.join(sorted(orphan_stages))}). Restore max_iterations >="
          f" {min_needed} in the manifest to continue, or run 'start --force'"
          " to restart."
      )
    if removed_inner_stages:
      raise EngineError(
          f"Loop '{cur_loop_name}' has recorded passport stamp(s) for"
          " removed/renamed inner stage(s)"
          f" ({', '.join(sorted(removed_inner_stages))}) no longer present in"
          " the manifest. Restore the previous loop body in the manifest to"
          " continue, or run 'start --force' to restart."
      )


def check_loop_manifest_compatibility(
    loop_metadata: expander.LoopMetadata,
    passport: Optional[schema.Passport],
    *,
    loop_name: Optional[str] = None,
) -> None:
  """Rejects shrunk, orphaned, retroactive, or post-terminal loop edits."""
  if (
      passport is None
      or not isinstance(loop_metadata, expander.LoopMetadata)
      or not loop_metadata.has_loops
  ):
    return
  check_shrunk_loop_orphans(loop_metadata, passport, loop_name=loop_name)
  latest_status: dict[str, int] = {}
  latest_stamp: dict[str, schema.Stamp] = {}
  for stamp in passport.stamps:
    if is_program_changed_stamp(stamp):
      continue
    latest_status[stamp.stage_name] = stamp.status
    latest_stamp[stamp.stage_name] = stamp
  if loop_name is not None:
    spec_only = loop_metadata.get_collector(loop_name)
    targets = [(loop_name, spec_only)] if spec_only is not None else []
  else:
    targets = list(loop_metadata.collectors.items())
  for cur_loop_name, spec in targets:
    col_status = latest_status.get(cur_loop_name)
    if col_status in (_COMPLETED, _SKIPPED):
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
        state_verb = "completed" if col_status == _COMPLETED else "skipped"
        raise EngineError(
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
        and col_stamp.status == _FAILED
        and col_stamp.reason != schema.Stamp.UPSTREAM_FAILED
        and (col_stamp.message or "") != UPSTREAM_FAILED_MESSAGE
    )
    retroactive_stages: list[str] = []
    for k in started_iters:
      iter_has_non_terminal = any(
          latest_status[exp_name] not in (_COMPLETED, _SKIPPED)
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
      raise EngineError(
          f"Loop '{cur_loop_name}' cannot add new inner stage(s) ({preview})"
          " to already-started or finished iteration(s). Restore the previous"
          " loop body in the manifest to continue, or run 'start --force' to"
          " restart."
      )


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
    polling_lib.PollingMixin,  # pyrefly: ignore[invalid-inheritance]
    subagent_lifecycle_lib.SubagentLifecycleMixin,  # pyrefly: ignore[invalid-inheritance]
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
    self._raw_lightflow = resolved_lightflow
    self.lightflow = resolved_lightflow
    self._loop_metadata: expander.LoopMetadata = expander.LoopMetadata()
    self.lightflow_path = (
        lightflow_path if lightflow_path is not None else workflow_path
    )
    self.log_id = log_id
    self._subagent_executor = subagent_executor
    self._pending_subagent_requests: dict[
        str, subagent_dispatch.SubagentDispatchRequest
    ] = {}
    self._deferred_subagent_dispatches: dict[str, _DeferredSubagentDispatch] = (
        {}
    )
    self._verified_repair_baselines: set[str] = set()
    self._action_imports: dict[str, str] = {
        action.id: action.python_import for action in self.lightflow.actions
    }
    # Index stages by name
    self._stages_by_name: dict[str, schema.Stage] = {
        stage.name: stage for stage in self.lightflow.stages
    }
    self._static_secret_values: tuple[str, ...] = tuple(
        collect_static_secret_values(
            self.lightflow.stages, self.lightflow.secret_keys
        )
    )
    # Top-level payload keys some expression in this lightflow reads as
    # `payload.<key>`; filled in by `compile()`. Overwrites of any other
    # key cannot change what an expression sees, so they are not warned
    # about.
    self._top_level_keys_read: set[str] = set()
    self._ancestors_by_stage: Optional[dict[str, set[str]]] = None
    self._compiled_order: Optional[list[str]] = None
    self.state_dir: Optional[str] = None
    self.cli_state_dir: Optional[str] = None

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
      use_outputs_only = self.is_stage_outputs_only(stage_name)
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
        exclude_stages=self.outputs_only_stage_names(),
    )
    if warn_collisions:
      _print_merge_collisions(stage_name, collisions, self._top_level_keys_read)
    return collisions

  def _apply_gate_decision_unchecked(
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
    """Applies a gate decision directly into `payload_dict`."""
    resolution = "APPROVE" if approved else "REJECT"
    stage_output: dict[str, Any] = {
        **input_dict,
        "approved": approved,
        "resolution": resolution,
        "operator": operator,
    }
    if comment:
      stage_output["comment"] = comment
    if self.is_stage_outputs_only(stage_name):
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
        exclude_stages=self.outputs_only_stage_names(),
    )
    payload_dict["operator"] = operator

  def ancestor_stage_statuses(
      self,
      passport: Optional[schema.Passport],
      stage_name: str,
  ) -> dict[str, str]:
    """Returns canonical CEL status for transitive `run_after` ancestors."""
    ancestors = self.get_ancestors(stage_name)
    if not ancestors:
      return {}
    latest: dict[str, Any] = {}
    if passport is not None:
      for stamp in passport.stamps:
        if is_program_changed_stamp(stamp):
          continue
        if stamp.stage_name in ancestors:
          latest[stamp.stage_name] = stamp
    return {
        anc: cel_stage_status_from_stamp(latest.get(anc)) for anc in ancestors
    }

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
      stage_statuses: Optional[Mapping[str, str]] = None,
  ) -> None:
    """Records a gate APPROVE/REJECT decision into `payload_dict`."""
    stage = self.get_stage(stage_name)
    if approved and stage is not None and stage.post_condition:
      tentative = copy.deepcopy(payload_dict)
      self._apply_gate_decision_unchecked(
          tentative,
          stage_name,
          input_dict,
          approved=approved,
          comment=comment,
          operator=operator,
          stage_order=stage_order,
      )
      scoped_view = self.stage_payload_view(
          tentative, stage_name, include_self=True
      )
      self.evaluate_stage_post_condition(
          stage_name,
          scoped_view,
          extra_redaction_payloads=(payload_dict, tentative),
          stage_statuses=stage_statuses,
      )
    self._apply_gate_decision_unchecked(
        payload_dict,
        stage_name,
        input_dict,
        approved=approved,
        comment=comment,
        operator=operator,
        stage_order=stage_order,
    )

  def _manifest_base_dir(self) -> str:
    """Returns the manifest directory (or cwd) used to resolve relative paths."""
    if not self.lightflow_path:
      return os.getcwd()
    abs_path = os.path.abspath(self.lightflow_path)
    return abs_path if os.path.isdir(abs_path) else os.path.dirname(abs_path)

  def _protected_forbidden_roots(self) -> tuple[str, ...]:
    """Returns Lightflow-owned directories forbidden inside `protected_paths`."""
    roots: list[str] = []
    if self.state_dir:
      roots.append(self.state_dir)
    try:
      d_root = subagent_dispatch.dispatch_root_dir(create=False)
    except Exception:  # pylint: disable=broad-exception-caught
      d_root = ""
    if d_root and d_root not in roots:
      roots.append(d_root)
    if self.state_dir:
      try:
        d_dir = subagent_dispatch.dispatch_dir_for_run(
            self.state_dir, create_root=False
        )
      except Exception:  # pylint: disable=broad-exception-caught
        d_dir = ""
      if d_dir and d_dir not in roots:
        roots.append(d_dir)
    return tuple(roots)

  def compute_program_digests(
      self,
      *,
      skip_keys: Collection[str] = (),
      allow_sys_modules: bool = True,
  ) -> dict[str, str]:
    """Computes SHA-256 digests of the manifest and declared action modules."""
    return integrity.compute_program_digests(
        self.lightflow_path,
        self._action_imports,
        import_validator=self.validate_import_path,
        allow_manifest_roots=self._allow_manifest_program_roots(),
        skip_keys=skip_keys,
        allow_sys_modules=allow_sys_modules,
    )

  def validate_stage_protected_paths(self, stage_name: str) -> None:
    """Validates `stage_name`'s declared `protected_paths` without hashing."""
    stage = self.get_stage(stage_name)
    if stage is None:
      return
    paths = effective_stage_protected_paths(self.workflow, stage)
    if not paths:
      return
    base_dir = self._manifest_base_dir()
    forbidden = self._protected_forbidden_roots()
    norm_forbidden = integrity._normalize_roots(forbidden)
    for raw_path in paths:
      integrity.resolve_protected_path(
          raw_path,
          base_dir=base_dir,
          forbidden_roots=forbidden,
          _normalized_forbidden_roots=norm_forbidden,
      )

  def snapshot_stage_protected_paths(self, stage_name: str) -> dict[str, str]:
    """Returns a `{path: digest}` snapshot for `stage_name`'s protected paths."""
    stage = self.get_stage(stage_name)
    if stage is None:
      return {}
    paths = effective_stage_protected_paths(self.workflow, stage)
    if not paths:
      return {}
    return integrity.snapshot_protected_paths(
        paths,
        base_dir=self._manifest_base_dir(),
        forbidden_roots=self._protected_forbidden_roots(),
    )

  def verify_protected_path_baseline(
      self, stage_name: str, baseline: dict[str, str]
  ) -> list[str]:
    """Returns human-readable descriptions of any protected paths that changed."""
    del stage_name
    if not baseline:
      return []
    current = integrity.snapshot_protected_paths(
        tuple(baseline.keys()),
        base_dir=self._manifest_base_dir(),
        forbidden_roots=self._protected_forbidden_roots(),
    )
    return integrity.diff_protected_snapshots(baseline, current)

  def validate_persisted_protected_baseline(
      self,
      stage_name: str,
      passport: schema.Passport,
      expected_protected: Sequence[str],
  ) -> dict[str, str]:
    """Validates and returns `stage_name`'s persisted protected baseline."""
    if stage_name not in passport.protected_path_snapshots:
      raise EngineError(
          "missing pre-dispatch baseline for stage"
          f" '{stage_name}'. If protected_paths changed after dispatch,"
          " re-arm the failed stage with 'resume' to capture a fresh baseline."
      )
    baseline = integrity.deserialize_protected_snapshot(
        passport.protected_path_snapshots[stage_name]
    )
    missing_paths = [
        p.strip() for p in expected_protected if p.strip() not in baseline
    ]
    if missing_paths:
      raise EngineError(
          "pre-dispatch protected_paths baseline is missing declared path(s):"
          f" {', '.join(missing_paths)}. If protected_paths changed after"
          " dispatch, re-arm the failed stage with 'resume' to capture a fresh"
          " baseline."
      )
    return baseline

  def _verify_protected_baseline_error(
      self,
      stage_name: str,
      baseline: dict[str, str],
      *,
      stage_label: str = "stage",
      also: bool = False,
      parenthesized: bool = False,
  ) -> tuple[Optional[str], Optional[EngineError]]:
    """Checks `baseline` and returns `(message, error)` when tampered/unreadable."""
    if not baseline:
      return None, None
    try:
      changes = self.verify_protected_path_baseline(stage_name, baseline)
    except EngineError as pe:
      if parenthesized:
        return f" (Also failed protected path verification: {pe})", pe
      return f"Protected path verification failed: {pe}", pe
    if changes:
      joined = "; ".join(changes)
      if parenthesized:
        return f" (Also detected protected path change(s): {joined}.)", None
      if also:
        return f"Also detected protected path change(s): {joined}.", None
      return (
          (
              f"Protected path(s) modified during {stage_label} '{stage_name}':"
              f" {joined}."
          ),
          None,
      )
    return None, None

  def _build_post_condition_view(
      self,
      stage_name: str,
      base_payload: dict[str, Any],
      stage_output: dict[str, Any],
      *,
      outputs_only: Optional[bool] = None,
      redact_base: bool = False,
      extra_redaction_payloads: Sequence[dict[str, Any]] = (),
      extra_secret_values: Collection[str] = (),
  ) -> tuple[dict[str, Any], dict[str, Any]]:
    """Builds `(tentative_payload, scoped_view)` with `stage_output` applied."""
    if redact_base and (self.workflow.secret_keys or extra_secret_values):
      tentative = redact_payload(
          base_payload,
          self.workflow.secret_keys,
          extra_payloads=extra_redaction_payloads,
          extra_secret_values=extra_secret_values,
      )
    else:
      tentative = copy.deepcopy(base_payload)
    self.apply_stage_result(
        tentative,
        stage_name,
        stage_output,
        replace=True,
        warn_collisions=False,
        outputs_only=outputs_only,
    )
    scoped_view = self.stage_payload_view(
        tentative, stage_name, include_self=True
    )
    return tentative, scoped_view

  def evaluate_stage_post_condition(
      self,
      stage_name: str,
      payload_view: dict[str, Any],
      *,
      extra_redaction_payloads: Sequence[dict[str, Any]] = (),
      extra_secret_values: Collection[str] = (),
      stage_statuses: Optional[Mapping[str, str]] = None,
  ) -> None:
    """Evaluates `stage.post_condition`, raising `ValueError` when unmet."""
    stage = self.get_stage(stage_name)
    if stage is None or not stage.post_condition:
      return
    expr = stage.post_condition
    secret_keys = self.workflow.secret_keys

    def _redact_pc(text: str) -> str:
      merged_extra = (*self._static_secret_values, *extra_secret_values)
      if not secret_keys and not merged_extra:
        return text
      return redact_text_multi(
          text,
          (payload_view, *extra_redaction_payloads),
          secret_keys,
          extra_secret_values=merged_extra,
      )

    try:
      passed = evaluate_cel(
          expr,
          payload_view,
          strict=self._strict_expressions,
          stage_statuses=stage_statuses,
      )
    except Exception as e:  # pylint: disable=broad-exception-caught
      msg = _redact_pc(f"Post-condition evaluation failed ({expr}): {e}")
      if secret_keys or extra_secret_values:
        raise ValueError(msg) from None
      raise ValueError(msg) from e
    if not isinstance(passed, bool):
      raise ValueError(
          _redact_pc(
              f"Post-condition '{expr}' must evaluate to a boolean, got"
              f" {type(passed).__name__} ({passed!r})."
          )
      )
    if not passed:
      raise ValueError(
          _redact_pc(
              f"Post-condition failed: '{expr}' evaluated to {passed!r}."
          )
      )

  def check_stage_post_condition(
      self,
      stage_name: str,
      base_payload: dict[str, Any],
      stage_output: dict[str, Any],
      *,
      outputs_only: Optional[bool] = None,
      redact_base: bool = False,
      stage_statuses: Optional[Mapping[str, str]] = None,
  ) -> None:
    """Evaluates `stage.post_condition` on a tentative copy with `stage_output`."""
    stage = self.get_stage(stage_name)
    if stage is None or not stage.post_condition:
      return
    tentative, scoped_view = self._build_post_condition_view(
        stage_name,
        base_payload,
        stage_output,
        outputs_only=outputs_only,
        redact_base=redact_base,
    )
    self.evaluate_stage_post_condition(
        stage_name,
        scoped_view,
        extra_redaction_payloads=(base_payload, tentative),
        stage_statuses=stage_statuses,
    )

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
      if stamp.resume_command:
        stamp.resume_command = pattern.sub(
            lambda _: REDACTED, stamp.resume_command
        )

  def scrub_lost_secrets(
      self,
      passport: schema.Passport,
      pre_payload: dict[str, Any],
      post_payload: dict[str, Any],
  ) -> None:
    """Scrubs rotated or overwritten secrets from stamps and non-secret fields."""
    secret_keys = self.lightflow.secret_keys
    if not secret_keys:
      return
    pre_vals = set(payload_lib.extract_secret_values(pre_payload, secret_keys))
    if not pre_vals:
      return
    post_vals = set(
        payload_lib.extract_secret_values(post_payload, secret_keys)
    )
    lost = sorted(pre_vals - post_vals, key=len, reverse=True)
    if not lost:
      return
    pattern = payload_lib._compile_secret_pattern(lost)
    if pattern is not None:
      for stamp in passport.stamps:
        if stamp.message:
          stamp.message = pattern.sub(lambda _: REDACTED, stamp.message)
        if stamp.instructions:
          stamp.instructions = pattern.sub(
              lambda _: REDACTED, stamp.instructions
          )
        if stamp.resume_command:
          stamp.resume_command = pattern.sub(
              lambda _: REDACTED, stamp.resume_command
          )
    payload_lib.scrub_non_secret_payload_strings(
        post_payload, secret_keys, lost
    )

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
    pre_payload = (
        copy.deepcopy(payload_dict) if self.lightflow.secret_keys else None
    )
    if self.is_outputs_only_mode():
      outputs = payload_dict.get(STAGE_OUTPUTS_KEY)
      if not isinstance(outputs, dict):
        return
      if not any(name in outputs for name in stage_list):
        return
      self.scrub_passport_stamps(passport, payload_dict)
      for name in stage_list:
        outputs.pop(name, None)
      if pre_payload is not None:
        self.scrub_lost_secrets(passport, pre_payload, payload_dict)
      set_payload(passport.payload, payload_dict)
      return

    self.scrub_passport_stamps(passport, payload_dict)
    effective_order = (
        stage_order
        if stage_order is not None
        else (self._compiled_order or None)
    )
    isolated_stages = self.outputs_only_stage_names()
    outputs = payload_dict.get(STAGE_OUTPUTS_KEY)
    for name in stage_list:
      if name in isolated_stages:
        if isinstance(outputs, dict):
          outputs.pop(name, None)
        continue
      payload_lib.replace_sequential_stage_outputs(
          payload_dict,
          name,
          {},
          stage_order=effective_order,
          exclude_stages=isolated_stages,
      )
    if pre_payload is not None:
      self.scrub_lost_secrets(passport, pre_payload, payload_dict)
    set_payload(passport.payload, payload_dict)

  def _notify(self, title: str, message: str) -> None:
    """Dispatches a stage or rollback notification via `engine.send_notification`."""
    send_notification(title, message)

  def _sleep_or_cancel(
      self, seconds: float, cancel_event: Optional[threading.Event]
  ) -> None:
    """Sleeps for `seconds`, delegating to module-level `_sleep_or_cancel`."""
    _sleep_or_cancel(seconds, cancel_event)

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
    ]
    if self.cli_state_dir:
      args.append(
          f"--state_dir={payload_lib._quote_cli_arg(self.cli_state_dir)}"
      )
    args.extend([
        f"--stage={payload_lib._quote_cli_arg(stage_name)}",
        "--resolution=APPROVE",
    ])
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
      if is_program_changed_stamp(stamp):
        continue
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
      tentative_stage_output: Optional[dict[str, Any]] = None,
      extra_redaction_payloads: Sequence[dict[str, Any]] = (),
  ) -> None:
    """Runs `rollback_action` (if defined) and commits its output safely."""
    rb_notifications: list[tuple[str, str]] = (
        pending_notifications if pending_notifications is not None else []
    )
    if tentative_stage_output is not None:
      _, stage_view = self._build_post_condition_view(
          stage_name, payload_dict, tentative_stage_output, outputs_only=True
      )
    else:
      stage_view = self.stage_payload_view(
          payload_dict, stage_name, include_self=True
      )
    pre_rb_payload = (
        copy.deepcopy(payload_dict) if self.workflow.secret_keys else None
    )
    extra_rb_sources = (
        (pre_rb_payload, *extra_redaction_payloads)
        if pre_rb_payload is not None
        else tuple(extra_redaction_payloads)
    )
    rollback_payload, note = self._run_rollback(
        stage_name,
        stage,
        stage_view,
        live_workers=live_workers,
        pending_notifications=rb_notifications,
        extra_redaction_payloads=extra_rb_sources,
        extra_secret_values=self._static_secret_values,
    )
    if rollback_payload is not None:
      self.scrub_passport_stamps(passport, payload_dict)
      self.apply_stage_result(
          payload_dict, stage_name, rollback_payload, replace=False
      )
      if pre_rb_payload is not None:
        self.scrub_lost_secrets(passport, pre_rb_payload, payload_dict)
      set_payload(passport.payload, payload_dict)
    if note:
      if self.workflow.secret_keys or self._static_secret_values:
        extra_outputs = tuple(
            d
            for d in (tentative_stage_output, rollback_payload)
            if isinstance(d, dict)
        )
        rb_sources = (*extra_rb_sources, payload_dict)
        note = redact_text_multi(
            note,
            rb_sources,
            self.workflow.secret_keys,
            stage_outputs=extra_outputs,
            extra_secret_values=self._static_secret_values,
        )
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
      extra_redaction_payloads: Sequence[dict[str, Any]] = (),
      extra_secret_values: Collection[str] = (),
      run_rollback: bool = True,
  ) -> _StageOutcome:
    """Announces a worker failure, runs rollback if defined, returns outcome."""
    _raise_if_cancelled(cancel_event)
    outcome_notifications: list[tuple[str, str]] = []
    redaction_sources = (payload_dict, *extra_redaction_payloads)
    merged_extra_secrets = (*self._static_secret_values, *extra_secret_values)
    redacted_fail_msg = redact_text_multi(
        fail_msg,
        redaction_sources,
        self.workflow.secret_keys,
        extra_secret_values=merged_extra_secrets,
    )
    self._announce_failure(
        stage_name,
        redacted_fail_msg,
        outcome_notifications,
    )
    if run_rollback:
      rb_payload, rb_note = self._run_rollback(
          stage_name,
          stage,
          payload_dict,
          live_workers=live_workers,
          cancel_event=cancel_event,
          pending_notifications=outcome_notifications,
          extra_redaction_payloads=extra_redaction_payloads,
          extra_secret_values=merged_extra_secrets,
      )
    else:
      rb_payload, rb_note = None, ""
    if self.workflow.secret_keys or merged_extra_secrets:
      rb_outputs = (rb_payload,) if isinstance(rb_payload, dict) else ()
      stored_msg = redacted_fail_msg + redact_text_multi(
          rb_note,
          redaction_sources,
          self.workflow.secret_keys,
          stage_outputs=rb_outputs,
          extra_secret_values=merged_extra_secrets,
      )
    else:
      stored_msg = fail_msg + rb_note
    return _StageOutcome(
        stage_name=stage_name,
        status=_FAILED,
        message=stored_msg,
        stage_output=rb_payload,
        error=error,
        notifications=tuple(outcome_notifications),
    )

  def _run_python_worker(
      self,
      stage_name: str,
      stage: schema.Stage,
      input_snapshot: dict[str, Any],
      *,
      cancel_event: Optional[threading.Event] = None,
      ancestor_statuses: Optional[Mapping[str, str]] = None,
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
    seen_retry_secrets: set[str] = set()
    retry_secret_snapshots: list[dict[str, Any]] = []
    if self.workflow.secret_keys:
      init_vals = set(
          payload_lib.extract_secret_values(
              input_snapshot, self.workflow.secret_keys
          )
      )
      if init_vals:
        seen_retry_secrets.update(init_vals)
        retry_secret_snapshots.append(copy.deepcopy(input_snapshot))
    try:
      protected_baseline = self.snapshot_stage_protected_paths(stage_name)
    except EngineError as e:
      return self._fail_outcome(
          stage_name,
          stage,
          input_snapshot,
          f"Protected path snapshot failed: {e}",
          error=e,
          cancel_event=cancel_event,
          extra_redaction_payloads=tuple(retry_secret_snapshots),
          run_rollback=False,
      )

    while True:
      _raise_if_cancelled(cancel_event)
      attempts += 1
      failure_payload = input_snapshot
      protected_checked = False
      post_condition_failed = False
      try:
        new_payload, message = self._execute_action_with_timeout(
            stage_name,
            python_action,
            input_snapshot,
            timeout=timeout,
            cancel_event=cancel_event,
        )
        if self.workflow.secret_keys and isinstance(new_payload, dict):
          att_vals = set(
              payload_lib.extract_secret_values(
                  new_payload, self.workflow.secret_keys
              )
          )
          if att_vals - seen_retry_secrets:
            seen_retry_secrets.update(att_vals)
            retry_secret_snapshots.append(copy.deepcopy(new_payload))
        prot_msg, prot_err = self._verify_protected_baseline_error(
            stage_name, protected_baseline
        )
        if prot_msg:
          return self._fail_outcome(
              stage_name,
              stage,
              input_snapshot,
              prot_msg,
              error=prot_err,
              cancel_event=cancel_event,
              extra_redaction_payloads=tuple(retry_secret_snapshots),
          )
        protected_checked = True
        if stage.post_condition:
          tentative, post_view = self._build_post_condition_view(
              stage_name, input_snapshot, new_payload
          )
          failure_payload = tentative
          post_condition_failed = True
          self.evaluate_stage_post_condition(
              stage_name,
              post_view,
              extra_redaction_payloads=(
                  input_snapshot,
                  tentative,
                  *retry_secret_snapshots,
              ),
              stage_statuses=ancestor_statuses,
          )
          post_condition_failed = False
        if (
            self.workflow.secret_keys or self._static_secret_values
        ) and message:
          message = redact_text_multi(
              message,
              (input_snapshot, *retry_secret_snapshots),
              self.workflow.secret_keys,
              stage_outputs=(
                  (new_payload,) if isinstance(new_payload, dict) else ()
              ),
              extra_secret_values=self._static_secret_values,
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
            prot_msg, prot_err = self._verify_protected_baseline_error(
                stage_name, protected_baseline, also=True
            )
            if prot_msg:
              return self._fail_outcome(
                  stage_name,
                  stage,
                  input_snapshot,
                  f"{e}. {prot_msg}",
                  error=prot_err or e,
                  cancel_event=cancel_event,
                  extra_redaction_payloads=tuple(retry_secret_snapshots),
              )
            shown_timeout = redact_text_multi(
                str(e),
                (input_snapshot, *retry_secret_snapshots),
                self.workflow.secret_keys,
                extra_secret_values=self._static_secret_values,
            )
            notifications.safe_print(
                f"  Attempt {attempts} timed out for stage '{stage_name}':"
                f" {shown_timeout}. Retrying (capped"
                f" backoff: {sleep_time:.1f}s, backoff multiplier"
                f" {backoff_multiplier})..."
            )
            self._sleep_or_cancel(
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
        prot_clause, _ = self._verify_protected_baseline_error(
            stage_name, protected_baseline, parenthesized=True
        )
        if prot_clause:
          fail_msg += prot_clause
        return self._fail_outcome(
            stage_name,
            stage,
            input_snapshot,
            fail_msg,
            live_workers=live_workers,
            error=e,
            cancel_event=cancel_event,
            extra_redaction_payloads=tuple(retry_secret_snapshots),
        )
      except Exception as e:  # pylint: disable=broad-exception-caught
        if cancel_event is not None and cancel_event.is_set():
          raise _RunCancelledError() from None
        extra_redaction = (
            (input_snapshot, *retry_secret_snapshots)
            if failure_payload is not input_snapshot
            else tuple(retry_secret_snapshots)
        )
        if not protected_checked:
          prot_msg, prot_err = self._verify_protected_baseline_error(
              stage_name, protected_baseline, also=True
          )
          if prot_msg:
            return self._fail_outcome(
                stage_name,
                stage,
                failure_payload,
                f"Failed: {e}. {prot_msg}",
                error=prot_err,
                cancel_event=cancel_event,
                extra_redaction_payloads=extra_redaction,
            )
        if attempts >= max_attempts:
          if post_condition_failed:
            fail_msg = (
                str(e)
                if attempts == 1
                else f"Failed after {attempts} attempts. Last error: {e}"
            )
          else:
            fail_msg = (
                f"Failed after {attempts}"
                f" attempt{'s' if attempts != 1 else ''}. Last error:"
                f" {e}\n{traceback.format_exc()}"
            )
          return self._fail_outcome(
              stage_name,
              stage,
              failure_payload,
              fail_msg,
              cancel_event=cancel_event,
              extra_redaction_payloads=extra_redaction,
          )

        sleep_time = min(current_backoff, 300.0)
        actual_sleep = sleep_time * random.uniform(0.9, 1.1)
        shown_err = redact_text_multi(
            str(e),
            (failure_payload, *extra_redaction),
            self.workflow.secret_keys,
            extra_secret_values=self._static_secret_values,
        )
        notifications.safe_print(
            f"  Attempt {attempts} failed for stage '{stage_name}':"
            f" {shown_err}. Retrying in"
            f" {actual_sleep:.1f}s (capped backoff: {sleep_time:.1f}s,"
            f" backoff multiplier {backoff_multiplier})..."
        )
        self._sleep_or_cancel(actual_sleep, cancel_event)
        current_backoff = min(current_backoff * backoff_multiplier, 300.0)

  def _execute_operator_stage(
      self,
      stage_name: str,
      stage: schema.Stage,
      passport: schema.Passport,
      payload_dict: dict[str, Any],
      pending_notifications: Optional[list[tuple[str, str]]] = None,
      *,
      ancestor_statuses: Optional[Mapping[str, str]] = None,
  ) -> schema.Passport:
    """Suspends execution at an `operator_action` gate."""
    operator_action = stage.operator_action
    assert operator_action is not None
    try:
      instr_expr = effective_operator_instructions_expr(operator_action)
      instructions = str(
          evaluate_cel(
              instr_expr,
              payload_dict,
              strict=self._strict_expressions,
              stage_statuses=ancestor_statuses,
          )
      )
      if not instructions.strip():
        raise ValueError(
            "Operator action instructions evaluated to an empty or"
            " whitespace-only string."
        )
    except Exception as e:  # pylint: disable=broad-exception-caught
      failed_stamp = add_stamp(passport, stage_name, _FAILED)
      failed_stamp.message = self._redact(
          "Operator action instructions evaluation failed:"
          f" {e}\n{traceback.format_exc()}",
          payload_dict,
      )

      self._announce_failure(
          stage_name,
          failed_stamp.message,
          pending_notifications,
      )
      return passport

    resume_command = self.build_resume_command(stage_name, operator_action)

    paused_stamp = add_stamp(passport, stage_name, _PAUSED)
    # Redact before truncating so multi-line or boundary-spanning secrets
    # cannot survive as unredacted prefixes in `paused_stamp.message`.
    redacted_instructions = self._redact(instructions, payload_dict)
    summary = summarise(redacted_instructions)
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
            redacted_instructions,
            resume_command,
            payload_dict=payload_dict,
        )
        + GATE_FOOTER
    )

  def _check_loop_until_guard(
      self,
      stage_name: str,
      passport: schema.Passport,
      payload_dict: dict[str, Any],
      run_if_view: dict[str, Any],
      ancestor_statuses: Mapping[str, str],
      *,
      pending_notifications: Optional[list[tuple[str, str]]] = None,
  ) -> bool:
    """Enforces strict-boolean `until` evaluation before `C_i` runs."""
    until_guard = self._loop_metadata.until_guard_for_stage(stage_name)
    if until_guard is None:
      return True
    guard_loop_name, prev_iter = until_guard
    guard_spec = self._loop_metadata.get_collector(guard_loop_name)
    if guard_spec is None:
      return True
    prev_barriers = [
        guard_spec.expanded_stage_name(prev_iter, b)
        for b in guard_spec.barrier_stage_names
    ]
    prev_stages = guard_spec.stages_for_iteration(prev_iter)
    if any(ancestor_statuses.get(b) == "FAILED" for b in prev_barriers):
      return True
    if not any(ancestor_statuses.get(s) == "COMPLETED" for s in prev_stages):
      return True
    prev_until_expr = guard_spec.until_for_iteration(prev_iter)
    try:
      until_val = evaluate_cel(
          prev_until_expr,
          run_if_view,
          strict=self._strict_expressions,
          stage_statuses=ancestor_statuses,
      )
    except Exception as e:  # pylint: disable=broad-exception-caught
      if stage_name in passport.protected_path_snapshots:
        del passport.protected_path_snapshots[stage_name]
      failed_stamp = add_stamp(passport, stage_name, _FAILED)
      failed_stamp.message = self._redact(
          f"Loop '{guard_loop_name}' until evaluation failed after iteration"
          f" {prev_iter}: {e}\n{traceback.format_exc()}",
          payload_dict,
      )
      self._announce_failure(
          stage_name,
          failed_stamp.message,
          pending_notifications,
      )
      return False
    if not isinstance(until_val, bool):
      if stage_name in passport.protected_path_snapshots:
        del passport.protected_path_snapshots[stage_name]
      failed_stamp = add_stamp(passport, stage_name, _FAILED)
      failed_stamp.message = self._redact(
          f"Loop '{guard_loop_name}' until expression '{guard_spec.raw_until}'"
          f" (after iteration {prev_iter}) must evaluate to a boolean, got"
          f" {type(until_val).__name__} ({until_val!r}).",
          payload_dict,
      )
      self._announce_failure(
          stage_name,
          failed_stamp.message,
          pending_notifications,
      )
      return False
    return True

  def _execute_loop_collector_stage(
      self,
      stage_name: str,
      stage: schema.Stage,
      passport: schema.Passport,
      payload_dict: dict[str, Any],
      run_if_view: dict[str, Any],
      ancestor_statuses: Mapping[str, str],
      *,
      pending_notifications: Optional[list[tuple[str, str]]] = None,
  ) -> None:
    """Executes a synthetic `repeat_until` collector stage `{L}` inline."""
    spec = self._loop_metadata.get_collector(stage_name)
    if spec is None:
      raise EngineError(f"Missing loop metadata for collector '{stage_name}'.")
    try:
      check_loop_manifest_compatibility(
          self._loop_metadata, passport, loop_name=stage_name
      )
    except EngineError as e:
      failed_stamp = add_stamp(passport, stage_name, _FAILED)
      failed_stamp.message = self._redact(str(e), payload_dict)
      self._announce_failure(
          stage_name,
          failed_stamp.message,
          pending_notifications,
      )
      raise

    latest_stamps: dict[str, schema.Stamp] = {}
    for st in passport.stamps:
      if is_program_changed_stamp(st):
        continue
      latest_stamps[st.stage_name] = st

    outputs_ns = payload_dict.get(STAGE_OUTPUTS_KEY)
    outputs_map = outputs_ns if isinstance(outputs_ns, dict) else {}
    executed_iters: list[int] = []
    iter_snapshots: list[dict[str, Any]] = []
    for k in range(1, spec.max_iterations + 1):
      iter_had_completed = False
      snap: dict[str, Any] = {}
      for inner_name in spec.body_stage_names:
        exp_name = spec.expanded_stage_name(k, inner_name)
        st = latest_stamps.get(exp_name)
        if st is not None and st.status == _COMPLETED:
          iter_had_completed = True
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
    if iterations_run == 0:
      converged = False
      last_snap: dict[str, Any] = {name: None for name in spec.body_stage_names}
    else:
      last_k = executed_iters[-1]
      last_snap = iter_snapshots[-1]
      last_until_expr = spec.until_for_iteration(last_k)
      try:
        until_val = evaluate_cel(
            last_until_expr,
            run_if_view,
            strict=self._strict_expressions,
            stage_statuses=ancestor_statuses,
        )
      except Exception as e:  # pylint: disable=broad-exception-caught
        failed_stamp = add_stamp(passport, stage_name, _FAILED)
        failed_stamp.message = self._redact(
            f"Loop '{stage_name}' until evaluation failed after iteration"
            f" {last_k}: {e}\n{traceback.format_exc()}",
            payload_dict,
        )
        self._announce_failure(
            stage_name,
            failed_stamp.message,
            pending_notifications,
        )
        return
      if not isinstance(until_val, bool):
        failed_stamp = add_stamp(passport, stage_name, _FAILED)
        failed_stamp.message = self._redact(
            f"Loop '{stage_name}' until expression '{spec.raw_until}' (after"
            f" iteration {last_k}) must evaluate to a boolean, got"
            f" {type(until_val).__name__} ({until_val!r}).",
            payload_dict,
        )
        self._announce_failure(
            stage_name,
            failed_stamp.message,
            pending_notifications,
        )
        return
      converged = until_val

    if not converged and spec.on_max_iterations == "FAIL":
      if iterations_run == 0:
        err_msg = (
            f"Loop '{stage_name}' did not converge: all inner stages in"
            f" iteration 1 were skipped (0/{spec.max_iterations} iterations"
            " ran). Adjust inner run_if conditions or on_max_iterations in the"
            " manifest and run 'resume', or run 'start --force' to restart."
        )
      else:
        err_msg = (
            f"Loop '{stage_name}' did not converge after"
            f" {iterations_run}/{spec.max_iterations} iteration(s)"
            f" (until: {spec.raw_until}). Increase max_iterations (or relax"
            " until) in the manifest and run 'resume', or run 'start --force'"
            " to restart."
        )
      failed_stamp = add_stamp(passport, stage_name, _FAILED)
      failed_stamp.message = self._redact(err_msg, payload_dict)
      self._announce_failure(
          stage_name,
          failed_stamp.message,
          pending_notifications,
      )
      return

    collector_output: dict[str, Any] = {
        "iterations_run": iterations_run,
        "max_iterations": spec.max_iterations,
        "converged": converged,
        "last": last_snap,
    }
    if spec.include_history:
      collector_output["history"] = iter_snapshots

    if stage.post_condition:
      try:
        self.check_stage_post_condition(
            stage_name,
            payload_dict,
            collector_output,
            outputs_only=True,
            stage_statuses=ancestor_statuses,
        )
      except ValueError as e:
        failed_stamp = add_stamp(passport, stage_name, _FAILED)
        failed_stamp.message = self._redact(str(e), payload_dict)
        self._announce_failure(
            stage_name,
            failed_stamp.message,
            pending_notifications,
        )
        return

    pre_payload = (
        copy.deepcopy(payload_dict) if self.workflow.secret_keys else None
    )
    self.scrub_passport_stamps(passport, payload_dict)
    self.apply_stage_result(
        payload_dict,
        stage_name,
        collector_output,
        replace=True,
        warn_collisions=False,
        outputs_only=True,
    )
    if pre_payload is not None:
      self.scrub_lost_secrets(passport, pre_payload, payload_dict)
    set_payload(passport.payload, payload_dict)
    status_word = "converged" if converged else "max_iterations reached"
    summary_msg = (
        f"Loop '{stage_name}' {status_word} after"
        f" {iterations_run}/{spec.max_iterations} iteration(s)."
    )
    add_stamp(passport, stage_name, _COMPLETED, summary_msg)
    notifications.safe_print(
        f"  🔁 [{stage_name}] {status_word} after"
        f" {iterations_run}/{spec.max_iterations} iteration(s)",
        flush=True,
    )
    self._emit_notification(
        f"Stage Completed: {stage_name}",
        f"✅ {stage_name}: completed",
        pending_notifications,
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
        if self.is_stage_outputs_only(stage_name):
          self.clear_stage_outputs(passport, (stage_name,))
        if stage_name in passport.protected_path_snapshots:
          del passport.protected_path_snapshots[stage_name]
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
      if self.is_stage_outputs_only(stage_name):
        self.clear_stage_outputs(passport, (stage_name,))
      if stage_name in passport.protected_path_snapshots:
        del passport.protected_path_snapshots[stage_name]
    payload_dict = payload_to_dict(passport.payload)

    run_if_view = self.stage_payload_view(
        payload_dict, stage_name, include_self=False
    )
    ancestor_statuses = self.ancestor_stage_statuses(passport, stage_name)

    if not self._check_loop_until_guard(
        stage_name,
        passport,
        payload_dict,
        run_if_view,
        ancestor_statuses,
        pending_notifications=pending_notifications,
    ):
      return _PrepKind.TERMINAL, None

    # 1. Evaluate skip condition if set
    if stage.run_if:
      try:
        should_run = evaluate_cel(
            stage.run_if,
            run_if_view,
            strict=self._strict_expressions,
            stage_statuses=ancestor_statuses,
        )
      except Exception as e:  # pylint: disable=broad-exception-caught
        if stage_name in passport.protected_path_snapshots:
          del passport.protected_path_snapshots[stage_name]
        failed_stamp = add_stamp(passport, stage_name, _FAILED)
        failed_stamp.message = self._redact(
            f"Condition evaluation failed: {e}\n{traceback.format_exc()}",
            payload_dict,
        )
        self._announce_failure(
            stage_name,
            failed_stamp.message,
            pending_notifications,
        )
        return _PrepKind.TERMINAL, None

      if not should_run:
        if stage_name in passport.protected_path_snapshots:
          del passport.protected_path_snapshots[stage_name]
        shown_run_if = self._redact(stage.run_if, payload_dict)
        add_stamp(
            passport,
            stage_name,
            _SKIPPED,
            f"Skipped via condition: {shown_run_if}",
        )
        notifications.safe_print(
            f"  ⏭️ [{stage_name}] skipped: run_if is false ({shown_run_if})",
            flush=True,
        )
        self._emit_notification(
            f"Stage Skipped: {stage_name}",
            f"⏭️ {stage_name}: skipped",
            pending_notifications,
        )
        return _PrepKind.TERMINAL, None

    # External subagent_action dispatch prepares and buffers until the final
    # wave finishes so protected_path_snapshots + PENDING(SUBAGENT_DISPATCH)
    # commit together in a single atomic save (zero crash window between stamp
    # and baseline, and baselines always capture post-wave filesystem state).
    if is_subagent and self._subagent_executor is None:
      return self._prepare_external_subagent_stage(
          stage_name,
          stage,
          passport,
          payload_dict,
          pending_notifications=pending_notifications,
          dispatch_id=dispatch_id,
      )

    # Capture any pending SUBAGENT_REPAIR feedback before appending PENDING.
    in_proc_repair_attempt = 0
    in_proc_repair_feedback = ""
    in_proc_prior_repairs = 0
    existing_repair_stamp: Optional[schema.Stamp] = None
    if is_subagent:
      in_proc_prior_repairs = subagent_repair_attempts_used(
          passport, stage_name
      )
      in_proc_repair_attempt, in_proc_repair_feedback = (
          latest_subagent_repair_feedback(passport, stage_name)
      )
      if in_proc_repair_attempt > 0:
        for st in reversed(passport.stamps):
          if st.stage_name == stage_name:
            existing_repair_stamp = st
            break

    # 2. Append PENDING stamp to register started state (reusing an existing
    # SUBAGENT_REPAIR stamp so a crash mid-repair preserves attempt count and
    # feedback without clobbering or double-counting SUBAGENT_REPAIR).
    if existing_repair_stamp is not None:
      pending_stamp = existing_repair_stamp
    else:
      pending_stamp = add_stamp(passport, stage_name, _PENDING)
      if save_callback:
        save_callback(passport)

    self._emit_notification(
        f"Stage Entered: {stage_name}",
        f"🎬 {stage_name}: entered",
        pending_notifications,
    )

    if self.is_loop_collector(stage_name):
      self._execute_loop_collector_stage(
          stage_name,
          stage,
          passport,
          payload_dict,
          run_if_view,
          ancestor_statuses,
          pending_notifications=pending_notifications,
      )
      return _PrepKind.TERMINAL, None

    if is_gate:
      # Raises OperatorActionSuspended on pause; returns only if instructions
      # evaluation failed (recording a FAILED stamp).
      self._execute_operator_stage(
          stage_name,
          stage,
          passport,
          run_if_view,
          pending_notifications=pending_notifications,
          ancestor_statuses=ancestor_statuses,
      )
      return _PrepKind.TERMINAL, None

    if is_subagent:
      return self._prepare_inprocess_subagent_stage(
          stage_name,
          stage,
          passport,
          payload_dict,
          run_if_view,
          pending_stamp,
          in_proc_repair_attempt=in_proc_repair_attempt,
          in_proc_repair_feedback=in_proc_repair_feedback,
          prior_repair_attempts=in_proc_prior_repairs,
          pending_notifications=pending_notifications,
      )

    if is_polling or _is_python_stage(stage):
      stage_input = (
          self.stage_payload_view(payload_dict, stage_name, include_self=True)
          if is_polling
          else run_if_view
      )
      return _PrepKind.READY, _PreparedStage(
          pending_stamp=pending_stamp,
          input_snapshot=stage_input,
          ancestor_statuses=ancestor_statuses,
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
      initial_repair_attempt: int = 0,
      secret_redaction_values: Collection[str] = (),
      initial_protected_baseline: Optional[dict[str, str]] = None,
      ancestor_statuses: Optional[Mapping[str, str]] = None,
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
          initial_repair_attempt=initial_repair_attempt,
          secret_redaction_values=secret_redaction_values,
          initial_protected_baseline=initial_protected_baseline,
          ancestor_statuses=ancestor_statuses,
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
          ancestor_statuses=ancestor_statuses,
      )
    if _is_python_stage(stage):
      return self._run_python_worker(
          stage_name,
          stage,
          input_snapshot,
          cancel_event=cancel_event,
          ancestor_statuses=ancestor_statuses,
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

    pre_payload = (
        copy.deepcopy(payload_dict) if self.workflow.secret_keys else None
    )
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
      if pre_payload is not None:
        self.scrub_lost_secrets(passport, pre_payload, payload_dict)
      set_payload(passport.payload, payload_dict)

    commit_sources = (
        (pre_payload, payload_dict)
        if pre_payload is not None
        else (payload_dict,)
    )
    if (
        self.workflow.secret_keys or self._static_secret_values
    ) and outcome.message:
      commit_msg = redact_text_multi(
          outcome.message,
          commit_sources,
          self.workflow.secret_keys,
          extra_secret_values=self._static_secret_values,
      )
    else:
      commit_msg = outcome.message

    if outcome.is_poll_yield:
      return self._yield_polling_stage(
          stage_name,
          passport,
          payload_dict,
          commit_msg,
          waiting_instructions=outcome.instructions,
          pending_notifications=pending_notifications,
      )

    if stage_name in passport.protected_path_snapshots:
      del passport.protected_path_snapshots[stage_name]
    for rep_msg in outcome.repair_stamps:
      if self.workflow.secret_keys or self._static_secret_values:
        redacted_rep = redact_text_multi(
            rep_msg,
            commit_sources,
            self.workflow.secret_keys,
            extra_secret_values=self._static_secret_values,
        )
      else:
        redacted_rep = rep_msg
      add_stamp(
          passport,
          stage_name,
          _PENDING,
          redacted_rep,
          reason=schema.Stamp.SUBAGENT_REPAIR,
      )
    add_stamp(passport, stage_name, outcome.status, commit_msg)
    if outcome.status == _COMPLETED:
      if outcome.info_message:
        shown_info = redact_text_multi(
            outcome.info_message,
            commit_sources,
            self.workflow.secret_keys,
            extra_secret_values=self._static_secret_values,
        )
        notifications.safe_print(f"  ℹ️ [{stage_name}] {shown_info}")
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
    latest_stamps = {
        s.stage_name: s
        for s in passport.stamps
        if not is_program_changed_stamp(s)
    }
    for name, stamp in latest_stamps.items():
      if (
          stamp.status == _PAUSED
          or is_poll_yield_stamp(stamp)
          or is_subagent_dispatch_stamp(stamp)
      ):
        waiting_shadow.update(self.get_downstream_dependents(name))
    for name in self._deferred_subagent_dispatches:
      waiting_shadow.update(self.get_downstream_dependents(name))
    try:
      for stage_name in compiled:
        latest = latest_stamps.get(stage_name)
        if (
            stage_name in waiting_shadow
            or stage_name in self._deferred_subagent_dispatches
            or (
                latest is not None
                and (
                    latest.status in (_COMPLETED, _SKIPPED, _FAILED, _PAUSED)
                    or is_subagent_dispatch_stamp(latest)
                )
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
          # Deferred until wave-end atomic snapshot + SUBAGENT_DISPATCH commit.
          self._flush_notifications(pending_notifications)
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
    check_loop_manifest_compatibility(self._loop_metadata, passport)
    result = passport
    self._deferred_subagent_dispatches.clear()
    self._verified_repair_baselines.clear()
    try:
      self._verify_pending_repair_protected_baselines(result, save_callback)
      for _ in range(len(compiled) + 1):
        if effective_concurrency == 1:
          result = self._execute_sequential(
              compiled,
              result,
              save_callback,
              max_poll_wait_seconds=max_poll_wait_seconds,
          )
        else:
          result = _ParallelRun(
              self,
              compiled,
              result,
              max_concurrency=effective_concurrency,
              save_callback=save_callback,
              max_poll_wait_seconds=max_poll_wait_seconds,
          ).run()
        snap_errors = self._commit_or_fail_deferred_subagents(
            result, save_callback
        )
        if not snap_errors:
          return result
    except BaseException:
      for stage_name in self._deferred_subagent_dispatches:
        self._pending_subagent_requests.pop(stage_name, None)
      self._deferred_subagent_dispatches.clear()
      raise
    finally:
      self._deferred_subagent_dispatches.clear()
      self._verified_repair_baselines.clear()
    return result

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
        initial_repair_attempt=prepared.initial_repair_attempt,
        secret_redaction_values=prepared.secret_redaction_values,
        initial_protected_baseline=prepared.initial_protected_baseline,
        ancestor_statuses=prepared.ancestor_statuses,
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

  def _ensure_expanded(self) -> None:
    """Expands `repeat_until` blocks if not yet expanded (for `execute_stage`)."""
    if self._compiled_order is not None or self._loop_metadata.has_loops:
      return
    if any(
        s.HasField("repeat_until") and s.repeat_until
        for s in self._raw_lightflow.stages
    ):
      self._expand_raw_lightflow()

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
    self._ensure_expanded()
    self._deferred_subagent_dispatches.clear()
    self._verified_repair_baselines.clear()
    try:
      return self._execute_stage_step(
          stage_name,
          passport,
          save_callback=save_callback,
          max_poll_wait_seconds=max_poll_wait_seconds,
      )
    except SubagentDispatchSuspended:
      try:
        errors = self._commit_or_fail_deferred_subagents(
            passport, save_callback
        )
        if stage_name in errors:
          raise errors[stage_name] from None
        if self._deferred_subagent_dispatches:
          errors = self._commit_or_fail_deferred_subagents(
              passport, save_callback
          )
          if stage_name in errors:
            raise errors[stage_name] from None
      finally:
        for pending_stage in self._deferred_subagent_dispatches:
          self._pending_subagent_requests.pop(pending_stage, None)
        self._deferred_subagent_dispatches.clear()
      raise
    except BaseException:
      for pending_stage in self._deferred_subagent_dispatches:
        self._pending_subagent_requests.pop(pending_stage, None)
      self._deferred_subagent_dispatches.clear()
      raise
    finally:
      self._deferred_subagent_dispatches.clear()
      self._verified_repair_baselines.clear()

  def gate_briefing(
      self,
      stage_name: str,
      instructions: str,
      resume_command: str,
      *,
      payload_dict: Optional[dict[str, Any]] = None,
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
    if stage and stage.post_condition:
      shown_pc = redact_text_multi(
          stage.post_condition,
          (payload_dict,) if payload_dict is not None else (),
          self.workflow.secret_keys,
          extra_secret_values=self._static_secret_values,
      )
      briefing += f"\n\nPost-condition:\n{shown_pc}"
    if resume_command:
      briefing += f"\n\nResume with:\n{resume_command}"
      briefing += f"\n  {resume_note(json_schema)}"
    return briefing


GATE_FOOTER = (
    "\n\nOperator action: follow the Instructions above, then run the Resume"
    " command."
)
