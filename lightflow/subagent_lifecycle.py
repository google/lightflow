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

"""Subagent stage preparation, receipt commit, repair loop, and wave dispatch."""

from __future__ import annotations

import copy
import inspect
import json
import queue
import threading
import time
import traceback
from typing import Any, Callable, Collection, Mapping, Optional, Sequence, TYPE_CHECKING

# pylint: disable=g-import-not-at-top,g-bad-import-order
try:
  from . import cel_lite
  from . import compiler as compiler_lib
  from . import executor as executor_lib
  from . import integrity
  from . import notifications
  from . import payload as payload_lib
  from . import schema
  from . import subagent_dispatch
except ImportError:
  from lightflow import cel_lite  # pyrefly: ignore[missing-import]
  from lightflow import compiler as compiler_lib  # pyrefly: ignore[missing-import]
  from lightflow import executor as executor_lib  # pyrefly: ignore[missing-import]
  from lightflow import integrity  # pyrefly: ignore[missing-import]
  from lightflow import notifications  # pyrefly: ignore[missing-import]
  from lightflow import payload as payload_lib  # pyrefly: ignore[missing-import]
  from lightflow import schema  # pyrefly: ignore[missing-import]
  from lightflow import subagent_dispatch  # pyrefly: ignore[missing-import]
# pylint: enable=g-import-not-at-top,g-bad-import-order

# pylint: disable=protected-access
EngineError = cel_lite.EngineError
StageTimeoutError = cel_lite.StageTimeoutError
SubagentDispatchSuspended = cel_lite.SubagentDispatchSuspended
evaluate_cel = cel_lite.evaluate_cel
summarise = notifications.summarise
STAGE_OUTPUTS_KEY = payload_lib.STAGE_OUTPUTS_KEY
add_stamp = payload_lib.add_stamp
payload_to_dict = payload_lib.payload_to_dict
set_payload = payload_lib.set_payload
redact_payload = payload_lib.redact_payload
redact_text_multi = payload_lib.redact_text_multi
is_program_changed_stamp = payload_lib.is_program_changed_stamp
is_subagent_dispatch_stamp = payload_lib.is_subagent_dispatch_stamp
is_subagent_repair_stamp = payload_lib.is_subagent_repair_stamp
is_protected_path_failure_stamp = payload_lib.is_protected_path_failure_stamp
subagent_repair_attempts_used = payload_lib.subagent_repair_attempts_used
latest_subagent_repair_feedback = payload_lib.latest_subagent_repair_feedback
_PENDING = payload_lib._PENDING
_COMPLETED = payload_lib._COMPLETED
_FAILED = payload_lib._FAILED
effective_subagent_toolset = compiler_lib.effective_subagent_toolset
effective_subagent_workspace = compiler_lib.effective_subagent_workspace
effective_subagent_max_repairs = compiler_lib.effective_subagent_max_repairs
effective_subagent_prompt_expr = compiler_lib.effective_subagent_prompt_expr
effective_subagent_role_expr = compiler_lib.effective_subagent_role_expr
effective_stage_protected_paths = compiler_lib.effective_stage_protected_paths
validate_json_schema = compiler_lib.validate_json_schema
_RunCancelledError = executor_lib._RunCancelledError
_raise_if_cancelled = executor_lib._raise_if_cancelled
_join_or_cancel = executor_lib._join_or_cancel
_is_subagent_stage = executor_lib._is_subagent_stage
_PrepKind = executor_lib._PrepKind
_PreparedStage = executor_lib._PreparedStage
_DeferredSubagentDispatch = executor_lib._DeferredSubagentDispatch
_StageOutcome = executor_lib._StageOutcome

_SUBAGENT_OUTPUT_PREVIEW_MAX_CHARS = 600


def _format_subagent_output_preview(
    output: dict[str, Any],
    secret_keys: Sequence[str],
    *,
    payload_sources: Sequence[dict[str, Any]] = (),
    extra_secret_values: Collection[str] = (),
    max_chars: int = _SUBAGENT_OUTPUT_PREVIEW_MAX_CHARS,
) -> str:
  """Formats a compact, secret-redacted JSON preview (short scalars first)."""
  redacted = redact_payload(
      output,
      secret_keys,
      exempt_outputs_stage_names=False,
      extra_secret_values=extra_secret_values,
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
      text,
      payload_sources,
      secret_keys,
      stage_outputs=(output,),
      extra_secret_values=extra_secret_values,
  )
  if len(text) > max_chars:
    return (
        text[: max_chars - 3] + "... (run 'status --verbose' for full output)"
    )
  return text


class SubagentLifecycleMixin:
  """Mixin managing `subagent_action` dispatch, receipt commits, and repair."""

  if TYPE_CHECKING:
    # pylint: disable=unused-argument,missing-function-docstring
    workflow: schema.Lightflow
    lightflow_path: Optional[str]
    state_dir: Optional[str]
    _strict_expressions: bool
    _static_secret_values: tuple[str, ...]
    _stages_by_name: dict[str, schema.Stage]
    _subagent_executor: Optional[
        Callable[[subagent_dispatch.SubagentDispatchRequest], dict[str, Any]]
    ]
    _pending_subagent_requests: dict[
        str, subagent_dispatch.SubagentDispatchRequest
    ]
    _deferred_subagent_dispatches: dict[str, _DeferredSubagentDispatch]
    _verified_repair_baselines: set[str]

    def _manifest_base_dir(self) -> str:
      ...

    def get_stage(self, stage_name: str) -> Optional[schema.Stage]:
      ...

    def stage_payload_view(
        self,
        payload_dict: dict[str, Any],
        stage_name: str,
        *,
        include_self: bool = False,
    ) -> dict[str, Any]:
      ...

    def _redact(self, text: str, payload_dict: dict[str, Any]) -> str:
      ...

    def _emit_notification(
        self,
        title: str,
        message: str,
        pending_notifications: Optional[list[tuple[str, str]]] = None,
    ) -> None:
      ...

    def _flush_notifications(
        self, pending_notifications: list[tuple[str, str]]
    ) -> None:
      ...

    def _announce_failure(
        self,
        stage_name: str,
        message: str,
        pending_notifications: Optional[list[tuple[str, str]]] = None,
    ) -> None:
      ...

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
    ) -> None:
      ...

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
      ...

    def scrub_passport_stamps(
        self,
        passport: schema.Passport,
        payload_dict: dict[str, Any],
    ) -> None:
      ...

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
      ...

    def validate_stage_protected_paths(self, stage_name: str) -> None:
      ...

    def scrub_lost_secrets(
        self,
        passport: schema.Passport,
        pre_payload: dict[str, Any],
        post_payload: dict[str, Any],
    ) -> None:
      ...

    def snapshot_stage_protected_paths(self, stage_name: str) -> dict[str, str]:
      ...

    def verify_protected_path_baseline(
        self, stage_name: str, baseline: dict[str, str]
    ) -> list[str]:
      ...

    def validate_persisted_protected_baseline(
        self,
        stage_name: str,
        passport: schema.Passport,
        expected_protected: Sequence[str],
    ) -> dict[str, str]:
      ...

    def _verify_protected_baseline_error(
        self,
        stage_name: str,
        baseline: dict[str, str],
        *,
        stage_label: str = "stage",
        also: bool = False,
        parenthesized: bool = False,
    ) -> tuple[Optional[str], Optional[EngineError]]:
      ...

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
      ...

    def ancestor_stage_statuses(
        self,
        passport: Optional[schema.Passport],
        stage_name: str,
    ) -> dict[str, str]:
      ...

    def evaluate_stage_post_condition(
        self,
        stage_name: str,
        payload_view: dict[str, Any],
        *,
        extra_redaction_payloads: Sequence[dict[str, Any]] = (),
        extra_secret_values: Collection[str] = (),
        stage_statuses: Optional[Mapping[str, str]] = None,
    ) -> None:
      ...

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
      ...

    # pylint: enable=unused-argument,missing-function-docstring

  def subagent_stage_names(self) -> frozenset[str]:
    """Returns names of all `subagent_action` stages (always outputs-only)."""
    return frozenset(
        name
        for name, stage in self._stages_by_name.items()
        if _is_subagent_stage(stage)
    )

  def build_subagent_dispatch_request(
      self,
      stage_name: str,
      payload_dict: dict[str, Any],
      *,
      repair_attempt: int = 0,
      repair_max: int = 0,
      repair_feedback: str = "",
      extra_redaction_payloads: Sequence[dict[str, Any]] = (),
      extra_secret_values: Collection[str] = (),
      stage_statuses: Optional[Mapping[str, str]] = None,
  ) -> subagent_dispatch.SubagentDispatchRequest:
    """Builds a scoped, secret-redacted dispatch request for `subagent_action`."""
    stage = self._stages_by_name.get(stage_name)
    if not stage or not _is_subagent_stage(stage):
      raise EngineError(f"Stage '{stage_name}' is not a subagent_action stage.")
    action = stage.subagent_action
    assert action is not None
    secret_keys = self.workflow.secret_keys
    merged_extra_secrets = (*self._static_secret_values, *extra_secret_values)
    redacted_full = redact_payload(
        payload_dict,
        secret_keys,
        extra_payloads=extra_redaction_payloads,
        extra_secret_values=merged_extra_secrets,
    )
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
    prompt_expr = effective_subagent_prompt_expr(action)
    raw_prompt = evaluate_cel(
        prompt_expr,
        safe_view,
        strict=self._strict_expressions,
        stage_statuses=stage_statuses,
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
    redaction_sources = (payload_dict, *extra_redaction_payloads)
    prompt_text = redact_text_multi(
        raw_prompt,
        redaction_sources,
        secret_keys,
        extra_secret_values=merged_extra_secrets,
    )
    if repair_feedback:
      safe_feedback = redact_text_multi(
          repair_feedback,
          redaction_sources,
          secret_keys,
          extra_secret_values=merged_extra_secrets,
      )
      attempt_label = (
          f"repair attempt {repair_attempt} of {repair_max}"
          if repair_max >= repair_attempt
          else f"repair attempt {repair_attempt}"
      )
      req_target = (
          "required schema and post-condition"
          if stage.post_condition
          else "required schema"
      )
      prompt_text = (
          f"{prompt_text}\n\n---\n"
          f"PREVIOUS ATTEMPT FAILED VALIDATION ({attempt_label}):\n"
          f"{safe_feedback}\n\n"
          "Fix the issue above and return a valid JSON object matching the"
          f" {req_target}."
      )
    toolset = effective_subagent_toolset(action)
    evaluated_files = [
        evaluate_cel(
            expr,
            safe_view,
            strict=self._strict_expressions,
            stage_statuses=stage_statuses,
        )
        for expr in action.context_files
    ]
    if evaluated_files:
      base_dir = self._manifest_base_dir()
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
    role_expr = effective_subagent_role_expr(action)
    if role_expr:
      raw_role = evaluate_cel(
          role_expr,
          safe_view,
          strict=self._strict_expressions,
          stage_statuses=stage_statuses,
      )
      if not isinstance(raw_role, str) or not raw_role.strip():
        raise ValueError(
            "Subagent action role_template must evaluate to a non-empty string."
        )
      role_text = redact_text_multi(
          raw_role,
          redaction_sources,
          secret_keys,
          extra_secret_values=merged_extra_secrets,
      ).strip()
      if not role_text or "\n" in role_text or "\r" in role_text:
        raise ValueError(
            "Subagent action role_template must evaluate to a non-empty"
            " single-line string (no newlines)."
        )
    else:
      role_text = action.role or ""
    return subagent_dispatch.SubagentDispatchRequest(
        stage_name=stage_name,
        prompt=prompt_text,
        json_schema=schema_dict,
        context_files=context_files,
        toolset=toolset,
        role=role_text,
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
      allow_repair: bool = True,
      audit_note: str = "",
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

    def _clear_protected_baseline() -> None:
      if stage_name in passport.protected_path_snapshots:
        del passport.protected_path_snapshots[stage_name]

    def _redact_msg(text: str) -> str:
      return redact_text_multi(
          text,
          (payload_dict,),
          secret_keys,
          stage_outputs=(output,) if isinstance(output, dict) else (),
          extra_secret_values=self._static_secret_values,
      )

    def _fail_subagent(
        raw_msg: str, *, include_tentative: bool = False
    ) -> bool:
      _clear_protected_baseline()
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
          tentative_stage_output=(
              output if include_tentative and isinstance(output, dict) else None
          ),
      )
      if secret_keys and failed_stamp.message:
        failed_stamp.message = _redact_msg(failed_stamp.message)
      self._announce_failure(
          stage_name,
          _redact_msg(failed_stamp.message),
          pending_notifications,
      )
      return False

    # Verify protected-path baseline first (never auto-repair tampered paths).
    expected_protected = effective_stage_protected_paths(self.workflow, stage)
    latest_stage_stamp = None
    for st in reversed(list(passport.stamps)):
      if st.stage_name == stage_name:
        latest_stage_stamp = st
        break
    is_active_dispatch = latest_stage_stamp is not None and (
        is_subagent_dispatch_stamp(latest_stage_stamp)
        or is_subagent_repair_stamp(latest_stage_stamp)
    )
    has_snapshot = stage_name in passport.protected_path_snapshots
    protected_changes: list[str] = []
    protected_check_err = ""
    if has_snapshot:
      raw_baseline = passport.protected_path_snapshots[stage_name]
      try:
        baseline = integrity.deserialize_protected_snapshot(raw_baseline)
        missing_paths = [p for p in expected_protected if p not in baseline]
        if missing_paths:
          protected_check_err = (
              "Pre-dispatch protected_paths baseline is missing declared"
              f" path(s): {', '.join(missing_paths)}."
          )
        else:
          protected_changes = self.verify_protected_path_baseline(
              stage_name, baseline
          )
      except EngineError as e:
        protected_check_err = str(e)
    elif expected_protected:
      if is_active_dispatch:
        protected_check_err = (
            "Missing pre-dispatch protected_paths baseline for stage"
            f" '{stage_name}'."
        )
      elif status == "COMPLETED":
        if is_protected_path_failure_stamp(latest_stage_stamp):
          raise EngineError(
              f"Stage '{stage_name}' failed a protected_paths check;"
              " verify/restore protected_paths and re-arm with bare 'resume'"
              " instead of submitting directly."
          )
        try:
          self.validate_stage_protected_paths(stage_name)
        except EngineError as e:
          raise EngineError(
              f"Stage '{stage_name}' has invalid protected_paths: {e}"
          ) from e

    if status != "COMPLETED":
      cid_note = (
          f" (conversations: {', '.join(conversation_ids)})"
          if conversation_ids
          else ""
      )
      prot_note = ""
      if protected_changes:
        prot_note += (
            " (Also detected protected path change(s):"
            f" {'; '.join(protected_changes)}.)"
        )
      if protected_check_err:
        prot_note += (
            f" (Also failed protected path verification: {protected_check_err})"
        )
      return _fail_subagent(
          f"Subagent action failed: {error or 'external runner failed'}"
          f"{cid_note}{prot_note}"
      )
    if protected_check_err:
      return _fail_subagent(
          f"Protected path verification failed: {protected_check_err}"
      )
    if protected_changes:
      return _fail_subagent(
          f"Protected path(s) modified during subagent stage '{stage_name}':"
          f" {'; '.join(protected_changes)}."
      )
    repairable_error = ""
    post_cond_failed = False
    if not isinstance(output, dict):
      repairable_error = (
          "Subagent action output must be a JSON object (dict), got"
          f" {type(output).__name__}."
      )
    elif STAGE_OUTPUTS_KEY in output:
      repairable_error = (
          "Subagent action output cannot use reserved key"
          f" '{STAGE_OUTPUTS_KEY}'."
      )
    else:
      schema_dict = (
          json.loads(action.json_schema)
          if action.json_schema and action.json_schema.strip()
          else subagent_dispatch.default_json_schema()
      )
      try:
        validate_json_schema(output, schema_dict)
      except ValueError as e:
        repairable_error = (
            f"Subagent action output failed JSON schema validation: {e}"
        )
      if not repairable_error:
        try:
          payload_lib.validate_payload_serializable(output)
        except Exception as e:  # pylint: disable=broad-exception-caught
          repairable_error = (
              f"Subagent action output is not serializable in Passport: {e}"
          )
      if not repairable_error and stage.post_condition:
        try:
          self.check_stage_post_condition(
              stage_name,
              payload_dict,
              output,
              outputs_only=True,
              redact_base=effective_subagent_max_repairs(action) > 0,
              stage_statuses=self.ancestor_stage_statuses(passport, stage_name),
          )
        except ValueError as e:
          repairable_error = str(e)
          post_cond_failed = True

    if repairable_error:
      max_repairs = effective_subagent_max_repairs(action)
      used = subagent_repair_attempts_used(passport, stage_name)
      if allow_repair and used < max_repairs:
        attempt_num = used + 1
        redacted_err = _redact_msg(repairable_error)
        if len(redacted_err) > 2000:
          redacted_err = redacted_err[:1997] + "..."
        summary = summarise(redacted_err)
        repair_stamp = add_stamp(
            passport,
            stage_name,
            _PENDING,
            f"Repair {attempt_num}/{max_repairs} queued: {summary}",
            reason=schema.Stamp.SUBAGENT_REPAIR,
        )
        repair_stamp.instructions = redacted_err
        notifications.safe_print(
            f"  🔁 [{stage_name}] Validation failed (repair"
            f" {attempt_num}/{max_repairs} queued): {summary}",
            flush=True,
        )
        return False
      suffix = (
          f" (exhausted {max_repairs}/{max_repairs} repair attempt(s))"
          if allow_repair and max_repairs > 0
          else ""
      )
      return _fail_subagent(
          repairable_error + suffix, include_tentative=post_cond_failed
      )

    _clear_protected_baseline()
    repairs_used = subagent_repair_attempts_used(passport, stage_name)
    raw_outputs = payload_dict.get(STAGE_OUTPUTS_KEY)
    prev_stage_out = (
        raw_outputs.get(stage_name)
        if self.workflow.secret_keys and isinstance(raw_outputs, dict)
        else None
    )
    pre_payload = (
        copy.deepcopy(payload_dict) if self.workflow.secret_keys else None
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
    if pre_payload is not None:
      self.scrub_lost_secrets(passport, pre_payload, payload_dict)
    set_payload(passport.payload, payload_dict)
    details: list[str] = []
    if repairs_used > 0:
      details.append(f"repaired after {repairs_used} attempt(s)")
    if elapsed_seconds is not None:
      details.append(f"elapsed {elapsed_seconds:.1f}s")
    if conversation_ids:
      details.append(f"conversations: {', '.join(conversation_ids)}")
    if actor:
      details.append(f"submitted by {actor}")
    if audit_note:
      details.append(_redact_msg(audit_note))
    msg = (
        f"Completed subagent_action ({'; '.join(details)})."
        if details
        else "Completed subagent_action."
    )
    add_stamp(passport, stage_name, _COMPLETED, msg)
    notifications.safe_print(f"  ✅ [{stage_name}] {msg}", flush=True)
    sources = (
        ({STAGE_OUTPUTS_KEY: {stage_name: prev_stage_out}}, payload_dict)
        if prev_stage_out is not None
        else (payload_dict,)
    )
    preview = _format_subagent_output_preview(
        output,
        self.workflow.secret_keys,
        payload_sources=sources,
        extra_secret_values=self._static_secret_values,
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
      initial_repair_attempt: int = 0,
      secret_redaction_values: Collection[str] = (),
      initial_protected_baseline: Optional[dict[str, str]] = None,
      ancestor_statuses: Optional[Mapping[str, str]] = None,
      cancel_event: Optional[threading.Event] = None,
  ) -> _StageOutcome:
    """Executes a `subagent_action` stage in-process via `_subagent_executor`."""
    _raise_if_cancelled(cancel_event)
    assert stage.subagent_action is not None
    max_repairs = effective_subagent_max_repairs(stage.subagent_action)
    extra_secrets: set[str] = set(self._static_secret_values)
    if self.workflow.secret_keys:
      extra_secrets.update(
          v for v in secret_redaction_values if isinstance(v, str) and v
      )
      extra_secrets.update(
          payload_lib.extract_secret_values(
              input_snapshot, self.workflow.secret_keys
          )
      )
    if initial_protected_baseline is not None:
      expected_protected = effective_stage_protected_paths(self.workflow, stage)
      missing_paths = [
          p for p in expected_protected if p not in initial_protected_baseline
      ]
      if missing_paths:
        err = EngineError(
            "Pre-dispatch protected_paths baseline is missing declared"
            f" path(s): {', '.join(missing_paths)}."
        )
        return self._fail_outcome(
            stage_name,
            stage,
            input_snapshot,
            f"Protected path snapshot failed: {err}",
            error=err,
            cancel_event=cancel_event,
            extra_secret_values=extra_secrets,
            run_rollback=False,
        )
      protected_baseline = dict(initial_protected_baseline)
    else:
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
            extra_secret_values=extra_secrets,
            run_rollback=False,
        )

    def _protected_failure_note() -> str:
      clause, _ = self._verify_protected_baseline_error(
          stage_name, protected_baseline, parenthesized=True
      )
      return clause or ""

    current_request = request
    max_attempt = max(max_repairs, initial_repair_attempt)
    in_proc_repairs: list[str] = []

    def _with_repairs(outcome: _StageOutcome) -> _StageOutcome:
      if in_proc_repairs:
        outcome.repair_stamps = tuple(in_proc_repairs)
      return outcome

    for attempt in range(initial_repair_attempt, max_attempt + 1):
      _raise_if_cancelled(cancel_event)
      live_workers: list[threading.Thread] = []
      try:
        result = self._invoke_subagent_executor_with_timeout(
            stage_name, current_request, cancel_event=cancel_event
        )
      except _RunCancelledError:
        raise
      except StageTimeoutError as e:
        if e.worker is not None:
          live_workers.append(e.worker)
        prot_note = _protected_failure_note()
        return _with_repairs(
            self._fail_outcome(
                stage_name,
                stage,
                input_snapshot,
                f"{e}{prot_note}",
                live_workers=live_workers,
                error=e,
                cancel_event=cancel_event,
                extra_secret_values=extra_secrets,
            )
        )
      except EngineError as e:
        if cancel_event is not None and cancel_event.is_set():
          raise _RunCancelledError() from None
        prot_note = _protected_failure_note()
        return _with_repairs(
            self._fail_outcome(
                stage_name,
                stage,
                input_snapshot,
                f"Subagent action failed: {e}{prot_note}",
                error=e,
                cancel_event=cancel_event,
                extra_secret_values=extra_secrets,
            )
        )
      except Exception as e:  # pylint: disable=broad-exception-caught
        if cancel_event is not None and cancel_event.is_set():
          raise _RunCancelledError() from None
        prot_note = _protected_failure_note()
        return _with_repairs(
            self._fail_outcome(
                stage_name,
                stage,
                input_snapshot,
                "Subagent action failed:"
                f" {e}{prot_note}\n{traceback.format_exc()}",
                cancel_event=cancel_event,
                extra_secret_values=extra_secrets,
            )
        )
      if self.workflow.secret_keys and isinstance(result, dict):
        extra_secrets.update(
            payload_lib.extract_secret_values(
                result,
                self.workflow.secret_keys,
                exempt_outputs_stage_names=False,
            )
        )
      prot_msg, prot_err = self._verify_protected_baseline_error(
          stage_name, protected_baseline, stage_label="subagent stage"
      )
      if prot_msg:
        if inspect.iscoroutine(result):
          result.close()
        return _with_repairs(
            self._fail_outcome(
                stage_name,
                stage,
                input_snapshot,
                prot_msg,
                error=prot_err,
                cancel_event=cancel_event,
                extra_secret_values=extra_secrets,
            )
        )
      if inspect.isawaitable(result):
        if inspect.iscoroutine(result):
          result.close()
        return _with_repairs(
            self._fail_outcome(
                stage_name,
                stage,
                input_snapshot,
                "Subagent executor must be synchronous and return a dict, got"
                f" an awaitable ({type(result).__name__}).",
                cancel_event=cancel_event,
                extra_secret_values=extra_secrets,
            )
        )

      repairable_error = ""
      post_cond_failed = False
      if not isinstance(result, dict):
        repairable_error = (
            "Subagent action output must be a JSON object (dict), got"
            f" {type(result).__name__}."
        )
      elif STAGE_OUTPUTS_KEY in result:
        repairable_error = (
            "Subagent action output cannot use reserved key"
            f" '{STAGE_OUTPUTS_KEY}'."
        )
      else:
        try:
          validate_json_schema(result, current_request.json_schema)
        except ValueError as e:
          detail = redact_text_multi(
              str(e),
              (input_snapshot,),
              self.workflow.secret_keys,
              stage_outputs=(result,),
              extra_secret_values=extra_secrets,
          )
          repairable_error = (
              f"Subagent action output failed JSON schema validation: {detail}"
          )
        if not repairable_error:
          try:
            payload_lib.validate_payload_serializable(result)
          except Exception as e:  # pylint: disable=broad-exception-caught
            detail = redact_text_multi(
                str(e),
                (input_snapshot,),
                self.workflow.secret_keys,
                stage_outputs=(result,),
                extra_secret_values=extra_secrets,
            )
            repairable_error = (
                "Subagent action output is not serializable in Passport:"
                f" {detail}"
            )
        if not repairable_error and stage.post_condition:
          _, post_view = self._build_post_condition_view(
              stage_name,
              input_snapshot,
              result,
              outputs_only=True,
              redact_base=max_repairs > 0,
              extra_secret_values=extra_secrets,
          )
          try:
            self.evaluate_stage_post_condition(
                stage_name,
                post_view,
                extra_redaction_payloads=(input_snapshot,),
                extra_secret_values=extra_secrets,
                stage_statuses=ancestor_statuses,
            )
          except ValueError as e:
            repairable_error = redact_text_multi(
                str(e),
                (input_snapshot,),
                self.workflow.secret_keys,
                stage_outputs=(result,),
                extra_secret_values=extra_secrets,
            )
            post_cond_failed = True

      if repairable_error:
        if attempt < max_repairs:
          next_attempt = attempt + 1
          feedback = redact_text_multi(
              repairable_error,
              (input_snapshot,),
              self.workflow.secret_keys,
              stage_outputs=(result,) if isinstance(result, dict) else (),
              extra_secret_values=extra_secrets,
          )
          if len(feedback) > 2000:
            feedback = feedback[:1997] + "..."
          notifications.safe_print(
              f"  🔁 [{stage_name}] Validation failed (repair"
              f" {next_attempt}/{max_repairs}): {summarise(feedback)}",
              flush=True,
          )
          in_proc_repairs.append(
              f"In-process repair {next_attempt}/{max_repairs} triggered:"
              f" {summarise(feedback)}"
          )
          try:
            current_request = self.build_subagent_dispatch_request(
                stage_name,
                input_snapshot,
                repair_attempt=next_attempt,
                repair_max=max_repairs,
                repair_feedback=feedback,
                extra_secret_values=extra_secrets,
                stage_statuses=ancestor_statuses,
            )
          except Exception as e:  # pylint: disable=broad-exception-caught
            fail_payload = input_snapshot
            if post_cond_failed and isinstance(result, dict):
              fail_payload, _ = self._build_post_condition_view(
                  stage_name, input_snapshot, result, outputs_only=True
              )
            return _with_repairs(
                self._fail_outcome(
                    stage_name,
                    stage,
                    fail_payload,
                    f"Subagent action repair preparation failed: {e}",
                    cancel_event=cancel_event,
                    extra_redaction_payloads=(input_snapshot,),
                    extra_secret_values=extra_secrets,
                )
            )
          continue
        suffix = (
            f" (exhausted {max_repairs}/{max_repairs} repair attempt(s))"
            if max_repairs > 0
            else ""
        )
        fail_payload = input_snapshot
        if post_cond_failed and isinstance(result, dict):
          fail_payload, _ = self._build_post_condition_view(
              stage_name, input_snapshot, result, outputs_only=True
          )
        return _with_repairs(
            self._fail_outcome(
                stage_name,
                stage,
                fail_payload,
                repairable_error + suffix,
                cancel_event=cancel_event,
                extra_redaction_payloads=(input_snapshot,),
                extra_secret_values=extra_secrets,
            )
        )

      preview = _format_subagent_output_preview(
          result,
          self.workflow.secret_keys,
          payload_sources=(input_snapshot,),
          extra_secret_values=extra_secrets,
      )
      completed_msg = (
          f"Completed subagent_action (repaired after {attempt} attempt(s))."
          if attempt > 0
          else "Completed subagent_action."
      )
      return _with_repairs(
          _StageOutcome(
              stage_name=stage_name,
              status=_COMPLETED,
              message=completed_msg,
              stage_output=result,
              info_message=f"subagent_action completed | Output: {preview}",
          )
      )
    raise EngineError(
        f"Stage '{stage_name}' subagent repair loop exited unexpectedly."
    )

  def _verify_pending_repair_protected_baselines(
      self,
      passport: schema.Passport,
      save_callback: Optional[Callable[[schema.Passport], None]] = None,
  ) -> bool:
    """Verifies carried-over `protected_paths` baselines for `REPAIR` stages.

    Runs at wave entry before sibling Python workers launch so sibling writes
    cannot race against a repair stage's pre-dispatch baseline and disk hashing
    never runs under `_ParallelRun._state_lock`.

    Args:
      passport: Run Passport mutated in place if any baseline fails.
      save_callback: Optional persistence hook called if any stage fails.

    Returns:
      True if any `REPAIR` stage failed baseline verification.
    """
    self._verified_repair_baselines.clear()
    latest_by_stage: dict[str, schema.Stamp] = {}
    for st in passport.stamps:
      if is_program_changed_stamp(st):
        continue
      latest_by_stage[st.stage_name] = st
    payload_dict: Optional[dict[str, Any]] = None
    fail_notifs: list[tuple[str, str]] = []
    # Pass 1: verify all REPAIR baselines on disk before any rollback runs so
    # one failing repair stage's rollback cannot affect a sibling's check.
    failures: list[tuple[str, schema.Stage, str]] = []
    for stage_name, st in latest_by_stage.items():
      if not is_subagent_repair_stamp(st):
        continue
      stage = self.get_stage(stage_name)
      if stage is None or not _is_subagent_stage(stage):
        continue
      expected_protected = effective_stage_protected_paths(self.workflow, stage)
      if not expected_protected:
        continue
      repair_base_err = ""
      try:
        persisted = self.validate_persisted_protected_baseline(
            stage_name, passport, expected_protected
        )
      except EngineError as e:
        repair_base_err = f"Protected path verification failed: {e}"
      else:
        prot_msg, _ = self._verify_protected_baseline_error(
            stage_name, persisted, stage_label="subagent stage"
        )
        if prot_msg:
          repair_base_err = prot_msg
      if repair_base_err:
        failures.append((stage_name, stage, repair_base_err))
      else:
        self._verified_repair_baselines.add(stage_name)

    # Pass 2: record failures and run rollbacks deterministically.
    failed_any = bool(failures)
    for stage_name, stage, repair_base_err in failures:
      if stage_name in passport.protected_path_snapshots:
        del passport.protected_path_snapshots[stage_name]
      self._deferred_subagent_dispatches.pop(stage_name, None)
      self._pending_subagent_requests.pop(stage_name, None)
      if payload_dict is None:
        payload_dict = payload_to_dict(passport.payload)
      err_msg = self._redact(repair_base_err, payload_dict)
      failed_stamp = add_stamp(passport, stage_name, _FAILED, err_msg)
      self.run_rollback_if_defined(
          stage_name,
          stage,
          passport,
          payload_dict,
          failed_stamp,
          pending_notifications=fail_notifs,
      )
      self._announce_failure(
          stage_name,
          self._redact(failed_stamp.message, payload_dict),
          fail_notifs,
      )
    if failed_any:
      if save_callback:
        save_callback(passport)
      self._flush_notifications(fail_notifs)
    return failed_any

  def _prepare_external_subagent_stage(
      self,
      stage_name: str,
      stage: schema.Stage,
      passport: schema.Passport,
      payload_dict: dict[str, Any],
      *,
      pending_notifications: Optional[list[tuple[str, str]]] = None,
      dispatch_id: str = "",
  ) -> tuple[_PrepKind, Optional[_PreparedStage]]:
    """Prepares and buffers an external `subagent_action` stage for wave commit."""
    assert stage.subagent_action is not None
    repair_attempt, repair_feedback = latest_subagent_repair_feedback(
        passport, stage_name
    )
    repair_max = effective_subagent_max_repairs(stage.subagent_action)
    expected_protected = effective_stage_protected_paths(self.workflow, stage)
    if (
        repair_attempt > 0
        and expected_protected
        and stage_name not in self._verified_repair_baselines
    ):
      repair_base_err = ""
      try:
        persisted = self.validate_persisted_protected_baseline(
            stage_name, passport, expected_protected
        )
      except EngineError as e:
        if stage_name in passport.protected_path_snapshots:
          del passport.protected_path_snapshots[stage_name]
        repair_base_err = f"Protected path verification failed: {e}"
      else:
        prot_msg, _ = self._verify_protected_baseline_error(
            stage_name, persisted, stage_label="subagent stage"
        )
        if prot_msg:
          if stage_name in passport.protected_path_snapshots:
            del passport.protected_path_snapshots[stage_name]
          repair_base_err = prot_msg
      if repair_base_err:
        err_msg = self._redact(repair_base_err, payload_dict)
        failed_stamp = add_stamp(passport, stage_name, _FAILED, err_msg)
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
            self._redact(failed_stamp.message, payload_dict),
            pending_notifications,
        )
        return _PrepKind.TERMINAL, None
    ancestor_statuses = self.ancestor_stage_statuses(passport, stage_name)
    try:
      subagent_req = self.build_subagent_dispatch_request(
          stage_name,
          payload_dict,
          repair_attempt=repair_attempt,
          repair_max=repair_max,
          repair_feedback=repair_feedback,
          stage_statuses=ancestor_statuses,
      )
    except Exception as e:  # pylint: disable=broad-exception-caught
      err_msg = self._redact(
          f"Subagent action preparation failed: {e}\n{traceback.format_exc()}",
          payload_dict,
      )
      if stage_name in passport.protected_path_snapshots:
        del passport.protected_path_snapshots[stage_name]
      failed_stamp = add_stamp(passport, stage_name, _FAILED, err_msg)
      if repair_attempt > 0:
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
          self._redact(failed_stamp.message, payload_dict),
          pending_notifications,
      )
      return _PrepKind.TERMINAL, None
    effective_did = dispatch_id or subagent_dispatch.next_dispatch_id(passport)
    self._pending_subagent_requests[stage_name] = subagent_req
    if repair_attempt > 0 and repair_max >= repair_attempt:
      repair_prefix = f"repair {repair_attempt}/{repair_max}, "
      print_detail = f" repair {repair_attempt}/{repair_max}"
    elif repair_attempt > 0:
      repair_prefix = f"repair {repair_attempt}, "
      print_detail = f" repair {repair_attempt}"
    else:
      repair_prefix = ""
      print_detail = ""
    self._deferred_subagent_dispatches[stage_name] = _DeferredSubagentDispatch(
        stage_name=stage_name,
        repair_prefix=repair_prefix,
        print_detail=print_detail,
        is_repair=repair_attempt > 0,
    )
    raise SubagentDispatchSuspended(
        f"Stage '{stage_name}' dispatched for isolated subagent execution"
        f" (dispatch_id={effective_did})."
    )

  def _prepare_inprocess_subagent_stage(
      self,
      stage_name: str,
      stage: schema.Stage,
      passport: schema.Passport,
      payload_dict: dict[str, Any],
      run_if_view: dict[str, Any],
      pending_stamp: schema.Stamp,
      *,
      in_proc_repair_attempt: int,
      in_proc_repair_feedback: str,
      prior_repair_attempts: int = 0,
      pending_notifications: Optional[list[tuple[str, str]]] = None,
  ) -> tuple[_PrepKind, Optional[_PreparedStage]]:
    """Prepares an in-process `subagent_action` stage for worker execution."""
    assert stage.subagent_action is not None
    repair_max = effective_subagent_max_repairs(stage.subagent_action)
    expected_protected = effective_stage_protected_paths(self.workflow, stage)
    persisted_baseline: Optional[dict[str, str]] = None
    if expected_protected and (
        in_proc_repair_attempt > 0
        or stage_name in passport.protected_path_snapshots
    ):
      try:
        persisted_baseline = self.validate_persisted_protected_baseline(
            stage_name, passport, expected_protected
        )
      except EngineError as e:
        err_msg = self._redact(
            f"Protected path verification failed: {e}", payload_dict
        )
        if stage_name in passport.protected_path_snapshots:
          del passport.protected_path_snapshots[stage_name]
        failed_stamp = add_stamp(passport, stage_name, _FAILED, err_msg)
        if in_proc_repair_attempt > 0:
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
            self._redact(failed_stamp.message, payload_dict),
            pending_notifications,
        )
        return _PrepKind.TERMINAL, None
    ancestor_statuses = self.ancestor_stage_statuses(passport, stage_name)
    try:
      subagent_req = self.build_subagent_dispatch_request(
          stage_name,
          payload_dict,
          repair_attempt=in_proc_repair_attempt,
          repair_max=repair_max if in_proc_repair_attempt > 0 else 0,
          repair_feedback=in_proc_repair_feedback,
          stage_statuses=ancestor_statuses,
      )
    except Exception as e:  # pylint: disable=broad-exception-caught
      err_msg = self._redact(
          f"Subagent action preparation failed: {e}\n{traceback.format_exc()}",
          payload_dict,
      )
      if stage_name in passport.protected_path_snapshots:
        del passport.protected_path_snapshots[stage_name]
      failed_stamp = add_stamp(passport, stage_name, _FAILED, err_msg)
      if in_proc_repair_attempt > 0:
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
          self._redact(failed_stamp.message, payload_dict),
          pending_notifications,
      )
      return _PrepKind.TERMINAL, None
    secret_redaction_values: tuple[str, ...] = ()
    if self.workflow.secret_keys:
      secret_redaction_values = tuple(
          sorted(
              set(
                  payload_lib.extract_secret_values(
                      payload_dict, self.workflow.secret_keys
                  )
              )
          )
      )
    return _PrepKind.READY, _PreparedStage(
        pending_stamp=pending_stamp,
        input_snapshot=run_if_view,
        subagent_request=subagent_req,
        initial_repair_attempt=max(
            in_proc_repair_attempt, prior_repair_attempts
        ),
        secret_redaction_values=secret_redaction_values,
        initial_protected_baseline=persisted_baseline,
        ancestor_statuses=ancestor_statuses,
    )

  def _commit_or_fail_deferred_subagents(
      self,
      passport: schema.Passport,
      save_callback: Optional[Callable[[schema.Passport], None]] = None,
  ) -> dict[str, EngineError]:
    """Atomically snapshots and commits deferred subagent dispatches.

    First fails closed any already-persisted `DISPATCHED` stage whose declared
    `protected_paths` baseline is missing. Then validates/snapshots every
    deferred external `subagent_action` (deduplicating identical path sets
    within the wave). If any stage fails snapshotting or fails closed, only the
    failing stages are stamped `FAILED` and persisted so another wave can run
    downstream `ALL_DONE` / `ALL_SUCCESS` transitions before surviving deferred
    subagents capture fresh baselines and commit atomically in a single save.

    Args:
      passport: Run Passport mutated in place.
      save_callback: Optional persistence hook invoked when changes occur.

    Returns:
      Mapping of stage names to `EngineError` for any stage that failed
      snapshotting or failed closed on a missing baseline.
    """
    latest_by_stage: dict[str, schema.Stamp] = {}
    for st in passport.stamps:
      if is_program_changed_stamp(st):
        continue
      latest_by_stage[st.stage_name] = st
    payload_dict: Optional[dict[str, Any]] = None
    errors: dict[str, EngineError] = {}
    fail_notifs: list[tuple[str, str]] = []
    changed = False

    # 1. Fail closed already-persisted DISPATCHED stages whose declared
    # protected_paths baseline is missing, corrupt, or incomplete.
    for stage_name, st in latest_by_stage.items():
      if not is_subagent_dispatch_stamp(st):
        continue
      stage = self.get_stage(stage_name)
      if stage is None:
        continue
      expected_protected = effective_stage_protected_paths(self.workflow, stage)
      if not expected_protected:
        continue
      try:
        self.validate_persisted_protected_baseline(
            stage_name, passport, expected_protected
        )
      except EngineError as err:
        if stage_name in passport.protected_path_snapshots:
          del passport.protected_path_snapshots[stage_name]
        if payload_dict is None:
          payload_dict = payload_to_dict(passport.payload)
        err_msg = self._redact(
            f"Protected path verification failed: {err}", payload_dict
        )
        failed_stamp = add_stamp(passport, stage_name, _FAILED, err_msg)
        self.run_rollback_if_defined(
            stage_name,
            stage,
            passport,
            payload_dict,
            failed_stamp,
            pending_notifications=fail_notifs,
        )
        self._pending_subagent_requests.pop(stage_name, None)
        self._announce_failure(
            stage_name,
            self._redact(failed_stamp.message, payload_dict),
            fail_notifs,
        )
        errors[stage_name] = err
        changed = True

    # 2. Snapshot every deferred subagent stage (caching identical path sets
    # order-insensitively across the wave). Repair stages already verified
    # their carried-over baseline in `_prepare_stage` before deferring, so
    # re-snapshotting here incorporates any authorized in-wave sibling writes.
    snap_cache: dict[tuple[str, ...], dict[str, str]] = {}
    stage_snaps: dict[str, dict[str, str]] = {}
    for stage_name in list(self._deferred_subagent_dispatches):
      stage = self.get_stage(stage_name)
      if stage is None:
        continue
      expected_protected = effective_stage_protected_paths(self.workflow, stage)
      if not expected_protected:
        continue
      cache_key = tuple(sorted({p.strip() for p in expected_protected}))
      if cache_key in snap_cache:
        stage_snaps[stage_name] = snap_cache[cache_key]
        continue
      try:
        snap = self.snapshot_stage_protected_paths(stage_name)
      except EngineError as e:
        item = self._deferred_subagent_dispatches.pop(stage_name, None)
        self._pending_subagent_requests.pop(stage_name, None)
        if stage_name in passport.protected_path_snapshots:
          del passport.protected_path_snapshots[stage_name]
        if payload_dict is None:
          payload_dict = payload_to_dict(passport.payload)
        err_msg = self._redact(
            f"Protected path snapshot failed: {e}", payload_dict
        )
        failed_stamp = add_stamp(passport, stage_name, _FAILED, err_msg)
        if item is not None and item.is_repair:
          self.run_rollback_if_defined(
              stage_name,
              stage,
              passport,
              payload_dict,
              failed_stamp,
              pending_notifications=fail_notifs,
          )
        self._announce_failure(
            stage_name,
            self._redact(failed_stamp.message, payload_dict),
            fail_notifs,
        )
        errors[stage_name] = e
        changed = True
        continue
      snap_cache[cache_key] = snap
      stage_snaps[stage_name] = snap

    # 3. If anything failed this wave, persist only the failures so wave-2
    # ALL_DONE cleanup and ALL_SUCCESS blocking finish before surviving
    # deferred subagents lock in their baselines.
    if errors:
      if changed and save_callback:
        save_callback(passport)
      self._flush_notifications(fail_notifs)
      return errors

    # 4. Final wave: atomically write snapshots + SUBAGENT_DISPATCH stamps
    # under one shared dispatch_id in a single save, then announce dispatches.
    deferred_items = list(self._deferred_subagent_dispatches.values())
    if not deferred_items:
      return {}

    wave_did = subagent_dispatch.next_dispatch_id(passport)
    pending_notifications: list[tuple[str, str]] = []
    try:
      for item in deferred_items:
        snap = stage_snaps.get(item.stage_name)
        if snap:
          passport.protected_path_snapshots[item.stage_name] = (
              integrity.serialize_protected_snapshot(snap)
          )
        stamp_msg = (
            "Dispatched for isolated subagent execution"
            f" ({item.repair_prefix}dispatch_id={wave_did})."
        )
        pending_stamp = add_stamp(
            passport,
            item.stage_name,
            _PENDING,
            stamp_msg,
            reason=schema.Stamp.SUBAGENT_DISPATCH,
        )
        pending_stamp.dispatch_id = wave_did
        self._emit_notification(
            f"Subagent Action Dispatched: {item.stage_name}",
            f"🤖 {item.stage_name}: dispatched",
            pending_notifications,
        )
      if save_callback:
        save_callback(passport)
    except BaseException:
      for item in deferred_items:
        self._pending_subagent_requests.pop(item.stage_name, None)
      self._deferred_subagent_dispatches.clear()
      raise
    self._deferred_subagent_dispatches.clear()
    for item in deferred_items:
      notifications.safe_print(
          f"  🤖 [{item.stage_name}] dispatched{item.print_detail}"
          f" (dispatch_id={wave_did})",
          flush=True,
      )
    self._flush_notifications(pending_notifications)
    return {}
