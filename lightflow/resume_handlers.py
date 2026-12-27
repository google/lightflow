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

"""CLI `resume` parsing, gate resolution, subagent submit, and re-arming."""

from __future__ import annotations

from collections.abc import Collection, Sequence
import copy
import dataclasses
import difflib
import json
from typing import Any, NoReturn, Optional

# pylint: disable=g-import-not-at-top,g-bad-import-order
try:
  from . import engine
  from . import schema
  from . import state as state_lib
  from . import status_view as status_view_lib
  from . import subagent_dispatch
except ImportError:
  from lightflow import engine  # pyrefly: ignore[missing-import]
  from lightflow import schema  # pyrefly: ignore[missing-import]
  from lightflow import state as state_lib  # pyrefly: ignore[missing-import]
  from lightflow import status_view as status_view_lib  # pyrefly: ignore[missing-import]
  from lightflow import subagent_dispatch  # pyrefly: ignore[missing-import]
# pylint: enable=g-import-not-at-top,g-bad-import-order

LightflowAlreadyCompletedError = state_lib.LightflowAlreadyCompletedError
LightflowAlreadyPausedError = state_lib.LightflowAlreadyPausedError
PassportManager = state_lib.PassportManager
effective_status_name = state_lib.effective_status_name


@dataclasses.dataclass(frozen=True)
class _ResumeOptions:
  """Validated pre-lock CLI options for `LightflowRunnerCLI.resume`."""

  stage: Optional[str]
  cascade: bool
  payload_explicit: bool
  effective_payload: str | dict[str, Any]
  poll_wait_cap: Optional[int]
  concurrency_override: Optional[int]
  operator: str
  actor: str
  resolution_given: bool
  is_reject: bool
  norm_status: str
  error: str
  comment: Optional[str]
  redispatch: bool = False
  stop_before_python: bool = False


@dataclasses.dataclass
class _ResumeContext:
  """Mutable per-invocation state shared across `resume` helpers."""

  workflow_proto: schema.Lightflow
  workflow_path: str
  pm: PassportManager
  passport: schema.Passport
  mc_note: str
  opts: _ResumeOptions
  cli_state_dir: Optional[str] = None
  latest_status: dict[str, int] = dataclasses.field(default_factory=dict)
  latest_stamp_by_stage: dict[str, schema.Stamp] = dataclasses.field(
      default_factory=dict
  )
  runner: Optional[engine.LightflowEngine] = None
  ordered_stages: list[str] = dataclasses.field(default_factory=list)
  announced: bool = False
  program_audited: bool = False
  reopening_rejected: bool = False
  deferred_rollback_stages: list[str] = dataclasses.field(default_factory=list)

  def refresh_latest(self) -> None:
    """Rebuilds the per-stage latest status and stamp maps from `passport`."""
    self.latest_stamp_by_stage = engine.latest_stamps_by_stage(
        self.passport.stamps
    )
    self.latest_status = {
        name: stamp.status for name, stamp in self.latest_stamp_by_stage.items()
    }

  def has_dispatched_subagents(self) -> bool:
    """Returns True if any stage's latest stamp is an open subagent dispatch."""
    return any(
        engine.is_subagent_dispatch_stamp(st)
        for st in self.latest_stamp_by_stage.values()
    )

  def has_pending_subagent_repairs(self) -> bool:
    """Returns True if any stage is queued for automatic subagent repair."""
    return any(
        engine.is_subagent_repair_stamp(st)
        for st in self.latest_stamp_by_stage.values()
    )

  def announce(self, header: str) -> None:
    """Prints the resume header and Passport path at most once per call."""
    if not self.announced:
      print(header)
      print(f"Passport: {self.pm.passport_file}")
      self.announced = True


def _parse_resume_options(
    *,
    stage: Optional[str],
    cascade: bool,
    payload: Optional[str | dict[str, Any]],
    payload_file: Optional[str],
    resolution: Optional[str],
    comment: Optional[str],
    operator: Optional[str],
    status: Optional[str],
    error: Optional[str],
    redispatch: bool = False,
    stop_before_python: bool = False,
    max_poll_wait_seconds: Optional[int | str],
    max_concurrency: Optional[int | str],
) -> _ResumeOptions:
  """Parses and validates `resume` flags before acquiring the run lock."""
  payload_explicit = (payload_file is not None) or (payload is not None)
  effective_payload = state_lib.resolve_payload_input(
      "{}" if payload is None else payload, payload_file
  )
  poll_wait_cap = state_lib.parse_bounded_int_flag(
      "--max_poll_wait_seconds", max_poll_wait_seconds, min_value=0
  )
  concurrency_override = state_lib.parse_bounded_int_flag(
      "--max_concurrency",
      max_concurrency,
      min_value=1,
      max_value=engine.MAX_CONCURRENCY_LIMIT,
  )
  # `operator` is who decided (recorded in the payload); `actor` is the full
  # audit identity for stamp messages, keeping the session that made the call
  # visible when an operator is supplied explicitly.
  session = state_lib.current_operator()
  actor = (
      f"{operator} (via {session})"
      if operator and operator != session
      else session
  )
  resolved_operator = operator or session

  resolution_given = resolution is not None and bool(str(resolution).strip())
  norm_resolution = (
      str(resolution).upper().strip() if resolution_given else "APPROVE"
  )
  if norm_resolution not in ("APPROVE", "REJECT", "1", "2"):
    raise ValueError(
        f"Invalid resolution '{resolution}'. Must be 'APPROVE' or 'REJECT'."
    )
  is_reject = norm_resolution in ("REJECT", "2")
  norm_status = (
      str(status).upper().strip()
      if status is not None and str(status).strip()
      else ""
  )
  if norm_status and norm_status not in ("COMPLETED", "FAILED"):
    raise ValueError(
        f"Invalid --status '{status}'. Must be 'COMPLETED' or 'FAILED'."
    )
  norm_error = str(error).strip() if error is not None else ""
  if norm_error and norm_status != "FAILED":
    raise ValueError(
        "'--error' requires '--status=FAILED' on a subagent_action stage."
    )
  if norm_status == "FAILED" and payload_explicit:
    raise ValueError(
        "Cannot combine '--status=FAILED' with '--payload' / '--payload_file'."
    )
  # A decision only means something against a named stage. Without `--stage`
  # the call would fall through to the generic "re-arm failed stages and
  # continue" path, silently turning a REJECT or FAILED report into a resume.
  # Refuse before the lock is taken so no state is read or mutated.
  if stage is None and (resolution_given or comment):
    raise ValueError(
        "'--resolution' and '--comment' apply to a paused operator_action"
        " gate and require '--stage=<gate>'. To continue a failed run"
        " instead, omit them."
    )
  if stage is None and (norm_status or norm_error):
    raise ValueError(
        "'--status' and '--error' apply to a subagent_action stage and"
        " require '--stage=<subagent>'."
    )
  if not isinstance(redispatch, bool):
    raise ValueError(
        f"Invalid '--redispatch' value {redispatch!r}: expected true or false."
    )
  if not isinstance(stop_before_python, bool):
    raise ValueError(
        f"Invalid '--stop_before_python' value {stop_before_python!r}:"
        " expected true or false."
    )
  if redispatch:
    if stage is None:
      raise ValueError("'--redispatch' requires '--stage=<subagent>'.")
    if payload_explicit:
      raise ValueError(
          "Cannot combine '--redispatch' with '--payload' / '--payload_file'."
      )
    if resolution_given or comment:
      raise ValueError(
          "Cannot combine '--redispatch' with '--resolution' or '--comment'."
      )
    if norm_status or norm_error:
      raise ValueError(
          "Cannot combine '--redispatch' with '--status' or '--error'."
      )
  return _ResumeOptions(
      stage=stage,
      cascade=cascade,
      payload_explicit=payload_explicit,
      effective_payload=effective_payload,
      poll_wait_cap=poll_wait_cap,
      concurrency_override=concurrency_override,
      operator=resolved_operator,
      actor=actor,
      resolution_given=resolution_given,
      is_reject=is_reject,
      norm_status=norm_status,
      error=norm_error,
      comment=comment,
      redispatch=redispatch,
      stop_before_python=stop_before_python,
  )


def _validate_operator_approval_payload(
    stage: str,
    effective_payload: str | dict[str, Any],
    action_stage: schema.OperatorAction,
    payload_dict: dict[str, Any],
    secret_keys: Sequence[str],
    *,
    outputs_only: bool,
    stage_outputs_only: Optional[bool] = None,
    exclude_stages: Collection[str] = (),
    gate_state: str = "PAUSED",
    extra_secret_values: Collection[str] = (),
) -> dict[str, Any]:
  """Parses and validates an `APPROVE` resume payload for an operator gate."""
  copy_to_stage_output = (
      outputs_only if stage_outputs_only is None else stage_outputs_only
  )
  input_dict = state_lib.parse_payload_arg(
      effective_payload,
      context_label=f"Operator action stage '{stage}' resume payload",
      allow_outputs=False,
  )
  approved_value = input_dict.get("approved", True)
  if not (isinstance(approved_value, bool) and approved_value):
    raise ValueError(
        f"Operator action stage '{stage}' resume payload sets"
        f" approved={input_dict['approved']!r} but --resolution is APPROVE"
        " (the default). To reject the gate, pass --resolution=REJECT; to"
        " approve it, drop 'approved' from the payload (it is set to true"
        " automatically)."
    )
  if not action_stage.json_schema:
    return input_dict
  try:
    schema_dict = json.loads(action_stage.json_schema)
  except json.JSONDecodeError as e:
    raise ValueError(
        f"Failed to parse stage operator action json_schema configuration: {e}"
    ) from e
  validation_dict = dict(input_dict)
  if isinstance(schema_dict, dict):
    props = schema_dict.get("properties")
    req_keys = schema_dict.get("required")
    if (isinstance(props, dict) and "approved" in props) or (
        isinstance(req_keys, list) and "approved" in req_keys
    ):
      input_dict.setdefault("approved", True)
      validation_dict.setdefault("approved", True)
    if isinstance(req_keys, list):
      stage_output_keys: set[str] = set()
      if not outputs_only:
        excluded = set(exclude_stages)
        raw_outputs = payload_dict.get(engine.STAGE_OUTPUTS_KEY)
        if isinstance(raw_outputs, dict):
          for st_name, stage_out in raw_outputs.items():
            if st_name not in excluded and isinstance(stage_out, dict):
              stage_output_keys.update(stage_out.keys())
      for req_key in req_keys:
        if (
            isinstance(req_key, str)
            and req_key not in validation_dict
            and req_key in payload_dict
            and req_key not in stage_output_keys
            and req_key not in (
                "outputs",
                "operator",
                "resolution",
                "approved",
                "approval_note",
                "rejection_comment",
            )
        ):
          validation_dict[req_key] = payload_dict[req_key]
          if copy_to_stage_output:
            input_dict[req_key] = payload_dict[req_key]
  try:
    engine.validate_json_schema(validation_dict, schema_dict)
  except ValueError as e:
    detail = engine.redact_text_multi(
        str(e),
        (payload_dict,),
        secret_keys,
        stage_outputs=(input_dict,),
        extra_secret_values=extra_secret_values,
    )
    sep = "\n" if "\n" in detail else " "
    raise ValueError(
        "Operator action resume payload failed JSON schema"
        f" validation: {detail}{sep}(gate remains {gate_state}; fix --payload"
        " and retry)."
    ) from (None if (detail != str(e) or secret_keys) else e)
  return input_dict


def _validate_subagent_resume_payload(
    stage: str,
    effective_payload: str | dict[str, Any],
    subagent_action: schema.SubagentAction,
    passport: schema.Passport,
    secret_keys: Sequence[str],
    *,
    extra_secret_values: Collection[str] = (),
) -> dict[str, Any]:
  """Parses and validates a manual `--stage=<subagent> --payload` submission."""
  input_dict = state_lib.parse_payload_arg(
      effective_payload,
      context_label=f"Subagent action stage '{stage}' resume payload",
      allow_outputs=False,
  )
  raw_schema = subagent_action.json_schema
  schema_dict = (
      json.loads(raw_schema)
      if raw_schema and raw_schema.strip()
      else subagent_dispatch.default_json_schema()
  )
  cur_payload_dict = engine.payload_to_dict(passport.payload)
  try:
    engine.validate_json_schema(input_dict, schema_dict)
  except ValueError as e:
    detail = engine.redact_text_multi(
        str(e),
        (cur_payload_dict,),
        secret_keys,
        stage_outputs=(input_dict,),
        extra_secret_values=extra_secret_values,
    )
    shown_schema = (
        raw_schema.strip()
        if raw_schema and raw_schema.strip()
        else json.dumps(schema_dict)
    )
    raise ValueError(
        f"Subagent action stage '{stage}' payload failed JSON schema"
        f" validation: {detail}\n"
        f"  Expected Output Schema: {shown_schema}\n"
        f"  Stage '{stage}' remains unchanged; fix the JSON and retry"
        f" '--stage={stage} --payload=<JSON>'."
    ) from (None if (detail != str(e) or secret_keys) else e)
  try:
    engine.payload_lib.validate_payload_serializable(input_dict)
  except Exception as e:
    detail = engine.redact_text_multi(
        str(e),
        (cur_payload_dict,),
        secret_keys,
        stage_outputs=(input_dict,),
        extra_secret_values=extra_secret_values,
    )
    raise ValueError(
        f"Subagent action stage '{stage}' payload is not serializable: {detail}"
    ) from (None if (detail != str(e) or secret_keys) else e)
  return input_dict


def _check_redispatch_failed_abort(stage: str, stamp: Any) -> None:
  """Raises `LightflowRunFailedError` if a FAILED stage must not auto-redispatch."""
  if engine.is_protected_path_failure_stamp(stamp):
    raise state_lib.LightflowRunFailedError(
        f"Cannot '--redispatch' subagent stage '{stage}': stage failed a"
        " protected_paths check. Inspect/restore protected_paths first, then"
        " re-arm explicitly with bare 'resume'."
    )
  rb_outcome = state_lib.rollback_outcome(getattr(stamp, "message", "") or "")
  if rb_outcome in ("failed", "skipped"):
    if rb_outcome == "failed":
      rb_desc = "its rollback_action ALSO FAILED"
    else:
      rb_desc = "its rollback_action was SKIPPED"
    raise state_lib.LightflowRunFailedError(
        f"Cannot '--redispatch' subagent stage '{stage}': {rb_desc}. Verify"
        " partially applied side effects by hand first, then re-arm"
        " explicitly with bare 'resume'."
    )
  if engine.is_subagent_repair_exhausted_stamp(stamp):
    raise state_lib.LightflowRunFailedError(
        f"Cannot '--redispatch' subagent stage '{stage}': automatic repair"
        " budget (max_repairs) was already exhausted. Fix the root cause,"
        f" submit output directly via '--stage={stage} --payload=<JSON>', or"
        " re-arm explicitly with bare 'resume'."
    )


def _resolve_resume_target_stage(
    active_workflow: schema.Lightflow, stage: Optional[str]
) -> Optional[schema.Stage]:
  """Looks up `--stage` on `active_workflow`, raising on unknown names."""
  if stage is None:
    return None
  stage_def = next((s for s in active_workflow.stages if s.name == stage), None)
  if stage_def is None:
    stage_names = [s.name for s in active_workflow.stages]
    close = difflib.get_close_matches(stage, stage_names, n=1, cutoff=0.6)
    hint = f" Did you mean '{close[0]}'?" if close else ""
    raise ValueError(
        f"Unknown stage '{stage}'.{hint} Stages in this lightflow:"
        f" {stage_names}."
    )
  return stage_def


def _select_rearm_targets(
    runner: engine.LightflowEngine,
    passport: schema.Passport,
    latest_stamp: dict[str, schema.Stamp],
    latest_status: dict[str, int],
    failed_stages: list[str],
    *,
    stage: Optional[str],
    skip_stages: Optional[set[str]],
    skip_python_stages: bool = False,
) -> list[str]:
  """Selects root failed/yielded stages to re-arm (explicit or implicit)."""
  if stage:
    current = latest_status.get(stage)
    if current != schema.StampStatus.FAILED:
      status_name = (
          effective_status_name(latest_stamp[stage]).title()
          if stage in latest_stamp
          else "Unstarted"
      )
      raise ValueError(
          f"Stage '{stage}' is not failed. Current status: {status_name}."
          f" Failed stages: {', '.join(failed_stages) or 'none'}."
      )
    if skip_python_stages and engine.is_python_or_polling_stage(
        runner.get_stage(stage)
    ):
      return []
    return [stage]
  if not failed_stages:
    return []
  # Only root failures are re-armed implicitly: REJECTED gates need an
  # explicit --stage, and BLOCKED collateral whose upstream is still FAILED
  # is picked up when cascade is True.
  blocked_by_failed_upstream = set()
  for failed_name in failed_stages:
    blocked_by_failed_upstream.update(
        runner.get_downstream_dependents(failed_name)
    )
  has_dispatched = any(
      engine.is_subagent_dispatch_stamp(st)
      or engine.is_subagent_repair_stamp(st)
      for st in latest_stamp.values()
  )
  newly_failed = bool(
      skip_stages
      and any(
          s in latest_stamp
          and latest_stamp[s].status == schema.StampStatus.FAILED
          and not state_lib.latest_stamp_is_poll_yield(passport, s)
          for s in skip_stages
      )
  )
  return [
      name
      for name in failed_stages
      if (not skip_stages or name not in skip_stages)
      and effective_status_name(latest_stamp[name]) != "REJECTED"
      and not (
          skip_python_stages
          and engine.is_python_or_polling_stage(runner.get_stage(name))
      )
      and not (
          (has_dispatched or newly_failed)
          and state_lib.latest_stamp_is_poll_yield(passport, name)
      )
      and (
          effective_status_name(latest_stamp[name]) != "BLOCKED"
          or name not in blocked_by_failed_upstream
      )
  ]


def _clear_and_report_rearmed(
    runner: engine.LightflowEngine,
    ordered_stages: list[str],
    passport: schema.Passport,
    rearmed: list[str],
    failed_roots: set[str],
    repolled: set[str],
    *,
    is_redispatch: bool,
) -> None:
  """Clears snapshots/stale outputs for `rearmed` stages and prints summary."""
  for stage_name in rearmed:
    if stage_name in passport.protected_path_snapshots:
      del passport.protected_path_snapshots[stage_name]
  failed = [s for s in rearmed if s in failed_roots]
  isolated_stages = runner.outputs_only_stage_names()
  if runner.is_outputs_only_mode():
    to_clear = [s for s in rearmed if s not in repolled]
  else:
    to_clear = [
        s
        for s in rearmed
        if s not in repolled and (s in failed_roots or s in isolated_stages)
    ]
  runner.clear_stage_outputs(passport, to_clear, stage_order=ordered_stages)
  polls = [s for s in rearmed if s in repolled]
  downstream = [
      s for s in rearmed if s not in failed_roots and s not in repolled
  ]
  parts = []
  if failed:
    label = (
        "Re-dispatched subagent stage(s)"
        if is_redispatch
        else "Re-armed failed stage(s)"
    )
    parts.append(f"{label}: {', '.join(failed)}")
  if polls:
    parts.append(f"Polling again: {', '.join(polls)}")
  line = "; ".join(parts)
  if downstream:
    line += f" (+{len(downstream)} downstream: {', '.join(downstream)})"
  print(line)


class ResumeHandlersMixin(state_lib.CLIRunnerHost):
  """Mixin implementing `resume`, gate decisions, subagent overrides, and re-arming."""

  def resume(
      self,
      lightflow: str = "",
      log_id: str = "",
      stage: Optional[str] = None,
      payload: Optional[str | dict[str, Any]] = None,
      resolution: Optional[str] = None,
      comment: Optional[str] = None,
      operator: Optional[str] = None,
      cascade: bool = True,
      *,
      status: Optional[str] = None,
      error: Optional[str] = None,
      redispatch: bool = False,
      stop_before_python: bool = False,
      payload_file: Optional[str] = None,
      state_dir: Optional[str] = None,
      workflow: Optional[str] = None,
      max_poll_wait_seconds: Optional[int | str] = None,
      max_concurrency: Optional[int | str] = None,
  ) -> None:
    """Resolves a paused gate, submits a subagent result, or continues a run.

    With `--stage` naming a paused `operator_action`: records the operator's
    decision (`--resolution=APPROVE` sets `approved=true`; REJECT sets it
    false and stops the run) merged with `--payload`, then continues. With
    `--stage` naming a dispatched (or failed) `subagent_action`: submits its
    JSON output via `--payload` (or records failure via `--status=FAILED
    --error=...`), validates against its `json_schema`, and continues. Without
    `--stage`: auto-ingests any ready subagent receipts, re-arms failed stages
    (and their dependents), and continues without re-running completed stages;
    `--payload` keys are merged into the Passport first, which is how to supply
    a top-level key a stage failed on. `--lightflow` is only needed for runs
    that predate manifest tracking or whose manifest has moved.

    Args:
      lightflow: Path to the manifest; inferred from the Passport if omitted.
      log_id: Run identifier.
      stage: Paused `operator_action` stage or `subagent_action` stage to
        resolve/submit (omit to continue a failed or dispatched run).
      payload: JSON object, `@file.json`, or `@-`; validated against the stage's
        `json_schema` (plus injected `approved` for gates).
      resolution: `APPROVE` (default when omitted) or `REJECT`. Passing it
        explicitly on a *rejected* gate re-opens the gate and applies the
        decision in one call; omitting it only re-opens (pauses) the gate.
        Requires `--stage`.
      comment: Optional operator comment recorded on the stamp. Requires
        `--stage`.
      operator: Optional operator identity; defaults to the current user.
      cascade: When re-arming or recovering a named failed stage, also re-arm
        its dependents (default true).
      status: `COMPLETED` or `FAILED` when reporting a `subagent_action` outcome
        manually. Requires `--stage`.
      error: Optional error detail recorded when `--status=FAILED` is passed for
        a `subagent_action` stage.
      redispatch: Ingest ready receipts (preserving sibling `COMPLETED`
        receipts) and re-dispatch a failed `subagent_action` stage in one step.
        Requires `--stage=<subagent>`.
      stop_before_python: When True, ingest subagent receipts and advance
        non-Python stages (CEL guards, `run_if`, `repeat_until` convergence,
        subagent dispatch/repairs, operator gates) but exit 7
        (`STOPPED_BEFORE_PYTHON`) before running any `python_action`,
        `polling_policy`, or `rollback_action`.
      payload_file: Path to a JSON file with the payload.
      state_dir: Explicit state root directory (overrides `$LIGHTFLOW_STATE_DIR`
        and embeds `--state_dir=...` in printed resume commands).
      workflow: Deprecated alias for `lightflow`.
      max_poll_wait_seconds: Optional per-stage polling wait cap in seconds (`0`
        runs one poll tick and yields immediately with exit 5 if unmet).
      max_concurrency: Optional override for the manifest's `max_concurrency`
        (1..64; applies to this invocation only and is not persisted across
        `resume`). Sequential (`max_concurrency: 1`) manifests reject overrides
        > 1; parallel manifests accept `--max_concurrency=1` for sequential
        debugging while keeping outputs-only isolation.

    Raises:
      LightflowStateNotFoundError: No state exists for `log_id` (exit 3).
      LightflowAlreadyCompletedError: Nothing left to run.
      LightflowRunFailedError: A stage failed or a gate was rejected (exit 1).
      LightflowWaitingError: A polling stage yielded (exit 5).
      LightflowSubagentDispatchedError: Subagent stage(s) remain dispatched
        (exit 6).
      LightflowStoppedBeforePythonError: Stopped before a Python, polling, or
        rollback stage under `--stop_before_python` (exit 7).
      LightflowRunningError: Another process holds the run's lock (exit 4).
      ValueError: Bad arguments, a payload that fails the stage schema, an
        unknown `--stage`, or a manifest of a different lightflow.
    """
    if not log_id:
      raise ValueError("Missing required '--log_id' run identifier.")
    opts = _parse_resume_options(
        stage=stage,
        cascade=cascade,
        payload=payload,
        payload_file=payload_file,
        resolution=resolution,
        comment=comment,
        operator=operator,
        status=status,
        error=error,
        redispatch=redispatch,
        stop_before_python=stop_before_python,
        max_poll_wait_seconds=max_poll_wait_seconds,
        max_concurrency=max_concurrency,
    )
    norm_state_dir = state_lib.validate_log_id_with_state_dir(log_id, state_dir)
    pm = self._make_passport_manager(log_id, state_dir=norm_state_dir)

    with pm.lock(exclusive=True, remove_if_uninitialized=True):
      # 1. Load existing state. Unlike `start`, absence is an error here: it
      # means the log_id is wrong, or the run was never begun.
      passport = pm.load_passport()
      if not passport:
        self._last_json_result, err = state_lib.build_not_found_error(
            pm, log_id, norm_state_dir, context="resume"
        )
        raise err

      # 2. Parse configuration (from --lightflow, else the path the run
      # recorded when it started).
      workflow_path = state_lib.manifest_for_run(
          lightflow or workflow, passport, log_id, engine.resolve_lightflow_path
      )
      workflow_proto = engine.load_lightflow(workflow_path)
      state_lib.check_same_lightflow(
          passport, workflow_proto.name, pm.workflow_id
      )
      mc_note = status_view_lib.concurrency_note(
          workflow_proto, opts.concurrency_override
      )
      state_lib.record_manifest_path(
          pm,
          passport,
          workflow_path,
          workflow_proto.name,
          explicit=bool(lightflow or workflow),
      )

      ctx = _ResumeContext(
          workflow_proto=workflow_proto,
          workflow_path=workflow_path,
          pm=pm,
          passport=passport,
          mc_note=mc_note,
          opts=opts,
          cli_state_dir=norm_state_dir,
      )
      ctx.refresh_latest()

      runner, _ = self._compile_runner(ctx)
      active_workflow = (
          runner.lightflow
          if isinstance(runner.lightflow, schema.Lightflow)
          else workflow_proto
      )
      stage_def = _resolve_resume_target_stage(active_workflow, stage)
      is_subagent_target = (
          stage_def is not None
          and stage_def.HasField("subagent_action")
          and bool(stage_def.subagent_action)
      )
      if (
          (opts.norm_status or opts.error)
          and stage_def is not None
          and not is_subagent_target
      ):
        raise ValueError(
            "'--status' and '--error' apply only to subagent_action stages,"
            f" not stage '{stage}'."
        )

      if opts.redispatch:
        assert stage is not None
        self._redispatch_subagent_stage(
            ctx, stage, is_subagent_target=is_subagent_target
        )
        return

      # 2b. Manual submission, failure reporting, or FAILED-stage recovery for
      # a `subagent_action` stage (`--stage=<subagent> --payload='{...}'` or
      # `--stage=<subagent> --status=FAILED --error='...'`).
      stage_is_dispatched = (
          stage is not None
          and stage in ctx.latest_stamp_by_stage
          and (
              engine.is_subagent_dispatch_stamp(
                  ctx.latest_stamp_by_stage[stage]
              )
              or engine.is_subagent_repair_stamp(
                  ctx.latest_stamp_by_stage[stage]
              )
          )
      )
      stage_is_failed_subagent = (
          is_subagent_target
          and stage is not None
          and stage in ctx.latest_stamp_by_stage
          and effective_status_name(ctx.latest_stamp_by_stage[stage])
          == "FAILED"
          and (opts.payload_explicit or bool(opts.norm_status))
      )
      if is_subagent_target and (opts.resolution_given or opts.comment):
        raise ValueError(
            "'--resolution' and '--comment' apply only to operator_action"
            f" gates, not subagent_action stage '{stage}'."
        )
      if stage_is_dispatched or stage_is_failed_subagent:
        assert stage is not None
        self._resume_subagent_stage(
            ctx,
            stage,
            is_dispatched=stage_is_dispatched,
            is_failed_subagent=stage_is_failed_subagent,
        )
        return
      if is_subagent_target and (
          opts.norm_status or opts.error or opts.payload_explicit
      ):
        assert stage is not None
        status_name = (
            effective_status_name(ctx.latest_stamp_by_stage[stage]).title()
            if stage in ctx.latest_stamp_by_stage
            else "Unstarted"
        )
        raise ValueError(
            f"Subagent action stage '{stage}' is not dispatched (current"
            f" status: {status_name})."
        )

      # 2c. Auto-ingest any ready per-stage subagent receipts on disk before
      # evaluating paused gates or continuing the DAG.
      ingested_stages = self._auto_ingest_on_resume(ctx)

      # 3. Anything other than answering a paused gate is a plain
      # continuation, which re-arms failed stages on the way in.
      if (
          stage is not None
          and stage in ctx.latest_stamp_by_stage
          and effective_status_name(ctx.latest_stamp_by_stage[stage])
          == "REJECTED"
      ):
        decided = (
            bool(
                opts.effective_payload
                and opts.effective_payload not in ("{}", "")
            )
            or opts.resolution_given
            or bool(opts.comment)
        )
        if decided:
          ctx.reopening_rejected = True
        else:
          print(
              f"Re-opening rejected gate '{stage}' (no --payload/--resolution"
              " given, so it pauses there; pass them to decide in one call)."
          )

      if stage is None or (
          not ctx.reopening_rejected
          and ctx.latest_status.get(stage) != schema.StampStatus.PAUSED
      ):
        self._resume_execution(ctx, ingested_stages=ingested_stages)
        return

      if (
          stage_def is None
          or not stage_def.HasField("operator_action")
          or not stage_def.operator_action
      ):
        raise ValueError(
            f"Operator action stage '{stage}' not found in configuration."
        )
      self._resolve_operator_gate(ctx, stage, stage_def.operator_action)

  def _auto_ingest_on_resume(self, ctx: _ResumeContext) -> list[str]:
    """Ingests any ready on-disk subagent receipts and refreshes `ctx`."""
    if not ctx.has_dispatched_subagents():
      return []
    runner, ordered_stages = self._compile_runner(ctx)
    resume_header = (
        f"Resuming execution of lightflow '{ctx.workflow_proto.name}'"
        f"{ctx.mc_note}..."
    )

    def _on_before_auto_ingest() -> None:
      self._audit_program_drift_once(ctx, save=False)
      ctx.announce(resume_header)

    ingested = self._ingest_subagent_dispatches(
        runner,
        ordered_stages,
        ctx.passport,
        ctx.pm,
        on_before_ingest=_on_before_auto_ingest,
        deferred_rollback_out=ctx.deferred_rollback_stages,
    )
    if ingested:
      ctx.refresh_latest()
    return ingested

  def _stop_before_python_ctx(
      self, ctx: _ResumeContext, next_stages: Sequence[str]
  ) -> NoReturn:
    """Exits 7 (`STOPPED_BEFORE_PYTHON`) with current paused/waiting context."""
    runner, ordered_stages = self._compile_runner(ctx)
    part = state_lib.partition_stages_by_status(
        ordered_stages, ctx.latest_stamp_by_stage
    )
    self._handle_stopped_before_python_outcome(
        runner,
        ordered_stages,
        ctx.passport,
        ctx.pm,
        next_python_stages=next_stages,
        paused=part.paused,
        yielded=part.waiting,
    )

  def _stop_if_no_blocking_failures(
      self,
      ctx: _ResumeContext,
      ordered_stages: list[str],
      next_sbp: Sequence[str],
      *,
      ignore_stages: Collection[str] = (),
      always_blocking_failed: Collection[str] = (),
      only_python_or_ingested_failed: bool = False,
  ) -> None:
    """Exits 7 unless a higher-precedence stage blocks early exit."""
    if not next_sbp:
      return
    runner, _ = self._compile_runner(ctx)
    part = state_lib.partition_stages_by_status(
        ordered_stages, ctx.latest_stamp_by_stage
    )
    if not ctx.deferred_rollback_stages and (part.dispatched or part.repairing):
      return
    if only_python_or_ingested_failed:
      blocking_failed = [
          s
          for s in part.failed
          if s in always_blocking_failed
          or engine.is_python_or_polling_stage(runner.get_stage(s))
      ]
    else:
      blocking_failed = [
          s
          for s in part.failed
          if s in always_blocking_failed or s not in ignore_stages
      ]
    blocking_rejected = [s for s in part.rejected if s not in ignore_stages]
    if not blocking_failed and not blocking_rejected:
      self._stop_before_python_ctx(ctx, next_sbp)

  def _compile_runner(
      self, ctx: _ResumeContext
  ) -> tuple[engine.LightflowEngine, list[str]]:
    """Compiles and caches the engine and stage order for `ctx`."""
    if ctx.runner is None:
      runner = self._make_engine(
          ctx.workflow_proto,
          ctx.workflow_path,
          ctx.pm.workflow_id,
          state_dir=ctx.pm.resolved_path,
          cli_state_dir=ctx.cli_state_dir,
      )
      runner.stop_before_python = ctx.opts.stop_before_python
      try:
        ctx.ordered_stages = runner.compile()
      except Exception as e:
        raise engine.EngineError(f"Compilation Error: {e}") from e
      engine.check_loop_manifest_compatibility(
          runner.loop_metadata, ctx.passport
      )
      ctx.runner = runner
    return ctx.runner, ctx.ordered_stages

  def _audit_program_drift_once(
      self,
      ctx: _ResumeContext,
      *,
      gate_stage: Optional[str] = None,
      save: bool = True,
  ) -> bool:
    """Runs `audit_program_drift` at most once per `resume` invocation."""
    if ctx.program_audited:
      return False
    runner, _ = self._compile_runner(ctx)
    dirty = status_view_lib.audit_program_drift(
        runner, ctx.passport, ctx.pm, gate_stage=gate_stage, save=save
    )
    ctx.program_audited = True
    return dirty

  def _cascade_rearm_dependents(
      self,
      ctx: _ResumeContext,
      stage: str,
      *,
      reran_notice: str,
      stamp_message: str,
      cascade: bool = True,
  ) -> None:
    """Re-arms downstream dependents and clears stale outputs for `stage`."""
    runner, ordered_stages = self._compile_runner(ctx)
    rearmed_deps: list[str] = []
    if cascade:
      rearm_deps, reran = state_lib.collect_cascaded_dependents(
          runner,
          [stage],
          ctx.latest_stamp_by_stage,
          include_pending_roots={stage},
      )
      for dep in sorted(reran):
        print(f"↻ {dep} re-armed: {reran_notice}")
      rearmed_deps = [dep for dep in ordered_stages if dep in rearm_deps]
      for dep in rearmed_deps:
        rearmed_stamp = engine.add_stamp(
            ctx.passport,
            dep,
            schema.StampStatus.PENDING,
            reason=schema.Stamp.REARMED,
        )
        rearmed_stamp.message = stamp_message
      if rearmed_deps:
        ctx.refresh_latest()
    for name in (stage, *rearmed_deps):
      if name in ctx.passport.protected_path_snapshots:
        del ctx.passport.protected_path_snapshots[name]
    isolated_stages = runner.outputs_only_stage_names()
    if runner.is_outputs_only_mode():
      to_clear = [stage, *rearmed_deps]
    else:
      to_clear = [
          stage,
          *(dep for dep in rearmed_deps if dep in isolated_stages),
      ]
    runner.clear_stage_outputs(
        ctx.passport,
        to_clear,
        stage_order=ordered_stages,
    )

  def _rearm_yielded_polls_if_idle(
      self, ctx: _ResumeContext, *, save: bool
  ) -> None:
    """Re-arms yielded polls when no subagent dispatches or repairs remain."""
    if (
        ctx.opts.stop_before_python
        or ctx.has_dispatched_subagents()
        or ctx.has_pending_subagent_repairs()
    ):
      return
    _, ordered_stages = self._compile_runner(ctx)
    if (
        state_lib.rearm_yielded_polls(
            ordered_stages, ctx.passport, ctx.opts.actor
        )
        and save
    ):
      ctx.pm.save_passport(ctx.passport)

  def _continue_after_stage(self, ctx: _ResumeContext, header: str) -> None:
    """Prints the resume header (unless already shown) and runs the engine."""
    runner, ordered_stages = self._compile_runner(ctx)
    ctx.announce(header)
    self._execute_engine_loop(
        runner,
        ordered_stages,
        ctx.passport,
        ctx.pm,
        max_poll_wait_seconds=ctx.opts.poll_wait_cap,
        max_concurrency=ctx.opts.concurrency_override,
        deferred_rollbacks=ctx.deferred_rollback_stages,
    )

  def _redispatch_subagent_stage(
      self,
      ctx: _ResumeContext,
      stage: str,
      *,
      is_subagent_target: bool,
  ) -> None:
    """Ingests ready receipts and re-dispatches a failed subagent in one step."""
    if not is_subagent_target:
      raise ValueError(
          "'--redispatch' applies only to subagent_action stages, not stage"
          f" '{stage}'."
      )
    cur_stamp = ctx.latest_stamp_by_stage.get(stage)
    cur_eff = effective_status_name(cur_stamp) if cur_stamp is not None else ""
    if cur_eff not in ("DISPATCHED", "FAILED", "REPAIR"):
      shown = cur_eff.title() if cur_eff else "Unstarted"
      raise ValueError(
          f"Cannot '--redispatch' subagent stage '{stage}' from status"
          f" '{shown}' (expected DISPATCHED, FAILED, or REPAIR)."
      )

    # Enforce fail-fast abort invariants BEFORE ingesting siblings or mutating
    # passport.json.
    if cur_eff == "FAILED":
      _check_redispatch_failed_abort(stage, cur_stamp)
    dispatched_to_check = [
        s_name
        for s_name, st in ctx.latest_stamp_by_stage.items()
        if engine.is_subagent_dispatch_stamp(st)
    ]
    if stage in dispatched_to_check:
      dispatched_to_check = [stage] + [
          s_name for s_name in dispatched_to_check if s_name != stage
      ]
    if dispatched_to_check:
      d_dir = subagent_dispatch.dispatch_dir_for_run(
          ctx.pm.resolved_path, create_root=False
      )
      for disp_stage in dispatched_to_check:
        seen_dids = engine.trailing_dispatch_ids(
            ctx.passport.stamps, disp_stage
        )
        found = subagent_dispatch.find_latest_receipt_detail(
            d_dir, seen_dids, disp_stage
        )
        if found is not None:
          _, rec_status, rec_detail, _ = found
          if rec_status == "CORRUPT":
            raise engine.EngineError(rec_detail)
        else:
          disp_stamp = ctx.latest_stamp_by_stage[disp_stage]
          did = getattr(disp_stamp, "dispatch_id", "") or ""
          path_hint = subagent_dispatch.format_expected_receipt_hint(
              d_dir, did, disp_stage, seen_dispatch_ids=seen_dids
          )
          if disp_stage == stage:
            raise ValueError(
                f"Cannot '--redispatch' subagent stage '{stage}': it is still"
                f" DISPATCHED with no receipt on disk.{path_hint} Wait for the"
                " in-flight subagent to finish, or report failure explicitly"
                f" via '--stage={stage} --status=FAILED --error=<reason>'"
                " first."
            )
          raise ValueError(
              f"Cannot '--redispatch' subagent stage '{stage}': sibling"
              f" subagent stage '{disp_stage}' is still DISPATCHED with no"
              f" receipt on disk.{path_hint} Wait for all in-flight sibling"
              " subagents to finish, or report sibling failure explicitly via"
              f" '--stage={disp_stage} --status=FAILED --error=<reason>'"
              f" before re-dispatching '{stage}'."
          )

    runner, ordered_stages = self._compile_runner(ctx)
    header = (
        f"Re-dispatching subagent stage '{stage}' in lightflow"
        f" '{ctx.workflow_proto.name}'{ctx.mc_note}..."
    )

    if ctx.has_dispatched_subagents():

      def _on_before_ingest() -> None:
        self._audit_program_drift_once(ctx, save=False)
        ctx.announce(header)

      ingested = self._ingest_subagent_dispatches(
          runner,
          ordered_stages,
          ctx.passport,
          ctx.pm,
          on_before_ingest=_on_before_ingest,
          deferred_rollback_out=ctx.deferred_rollback_stages,
      )
      if ingested:
        ctx.refresh_latest()
      if ctx.deferred_rollback_stages:
        self._stop_before_python_ctx(ctx, ctx.deferred_rollback_stages)

    post_stamp = ctx.latest_stamp_by_stage.get(stage)
    post_eff = (
        effective_status_name(post_stamp) if post_stamp is not None else ""
    )
    if post_eff == "DISPATCHED":
      did = getattr(post_stamp, "dispatch_id", "") or ""
      d_dir = subagent_dispatch.dispatch_dir_for_run(
          ctx.pm.resolved_path, create_root=False, warn_on_mismatch=False
      )
      path_hint = subagent_dispatch.format_expected_receipt_hint(
          d_dir, did, stage
      )
      raise ValueError(
          f"Cannot '--redispatch' subagent stage '{stage}': it is still"
          f" DISPATCHED with no receipt on disk.{path_hint} Wait for the"
          " in-flight subagent to finish, or report failure explicitly via"
          f" '--stage={stage} --status=FAILED --error=<reason>' first."
      )
    if post_eff == "COMPLETED":
      print(
          f"ℹ️ Subagent stage '{stage}' already completed via its on-disk"
          " receipt; continuing without re-dispatching."
      )
      self._audit_program_drift_once(ctx)
      self._rearm_yielded_polls_if_idle(ctx, save=True)
      self._continue_after_stage(
          ctx,
          f"Resuming execution of lightflow after subagent stage '{stage}'"
          f"{ctx.mc_note}...",
      )
      return
    if post_eff == "REPAIR":
      print(
          f"ℹ️ Subagent stage '{stage}' is queued for automatic repair;"
          " materializing repair dispatch..."
      )
      self._audit_program_drift_once(ctx)
      self._continue_after_stage(ctx, header)
      return
    if post_eff != "FAILED":
      raise ValueError(
          f"Cannot '--redispatch' subagent stage '{stage}': unexpected status"
          f" '{post_eff or 'Unstarted'}' after receipt ingestion."
      )
    _check_redispatch_failed_abort(stage, post_stamp)

    self._audit_program_drift_once(ctx, save=False)
    self._rearm_failed_stages(
        runner,
        ordered_stages,
        ctx.passport,
        stage,
        ctx.opts.cascade,
        ctx.opts.actor or ctx.opts.operator,
        is_redispatch=True,
    )
    payload_dict = engine.payload_to_dict(ctx.passport.payload)
    payload_dict["operator"] = ctx.opts.operator
    engine.set_payload(ctx.passport.payload, payload_dict)
    ctx.pm.save_passport(ctx.passport)
    self._continue_after_stage(ctx, header)

  def _resume_subagent_stage(
      self,
      ctx: _ResumeContext,
      stage: str,
      *,
      is_dispatched: bool,
      is_failed_subagent: bool,
  ) -> None:
    """Handles receipt ingest, manual submit, or failure for a subagent."""
    opts = ctx.opts
    runner, _ = self._compile_runner(ctx)
    stage_proto = runner.get_stage(stage)
    if (
        not stage_proto
        or not stage_proto.HasField("subagent_action")
        or not stage_proto.subagent_action
    ):
      raise ValueError(
          f"Subagent action stage '{stage}' not found in configuration."
      )
    if is_failed_subagent and opts.norm_status == "FAILED":
      raise ValueError(
          f"Subagent action stage '{stage}' is already failed. Pass"
          " '--payload=<JSON>' to supply a valid output, or omit"
          " '--status' to re-dispatch it."
      )
    if is_dispatched and not opts.payload_explicit and not opts.norm_status:
      self._resume_dispatched_subagent_receipt(ctx, stage)
      return
    if opts.norm_status == "FAILED":
      self._fail_subagent_stage_manually(ctx, stage)
      return
    if opts.norm_status == "COMPLETED" and not opts.payload_explicit:
      alt_hint = (
          "or omit '--status' to re-dispatch it"
          if is_failed_subagent
          else "or omit '--status' to ingest an on-disk receipt"
      )
      raise ValueError(
          f"Subagent action stage '{stage}' with '--status=COMPLETED' requires"
          " '--payload=<JSON>', '--payload=@file.json', or"
          f" '--payload_file=<file.json>' ({alt_hint})."
      )
    self._submit_subagent_stage_manually(
        ctx,
        stage,
        stage_proto.subagent_action,
        is_failed_subagent=is_failed_subagent,
    )

  def _resume_dispatched_subagent_receipt(
      self, ctx: _ResumeContext, stage: str
  ) -> None:
    """Ingests an on-disk receipt for a dispatched subagent and continues."""
    runner, ordered_stages = self._compile_runner(ctx)
    header = (
        f"Resuming execution of lightflow after subagent stage '{stage}'"
        f"{ctx.mc_note}..."
    )

    def _on_before_ingest() -> None:
      self._audit_program_drift_once(ctx, save=False)
      ctx.announce(header)

    deferred_siblings: list[str] = []
    self._ingest_subagent_dispatches(
        runner,
        ordered_stages,
        ctx.passport,
        ctx.pm,
        on_before_ingest=_on_before_ingest,
        deferred_rollback_out=ctx.deferred_rollback_stages,
        deferred_sibling_out=deferred_siblings,
    )
    ctx.refresh_latest()
    if ctx.deferred_rollback_stages:
      if stage in ctx.deferred_rollback_stages or stage in deferred_siblings:
        self._stop_before_python_ctx(ctx, ctx.deferred_rollback_stages)
      self._stop_if_no_blocking_failures(
          ctx, ordered_stages, ctx.deferred_rollback_stages
      )
    if (
        stage in ctx.latest_stamp_by_stage
        and engine.is_subagent_dispatch_stamp(ctx.latest_stamp_by_stage[stage])
    ):
      did = getattr(ctx.latest_stamp_by_stage[stage], "dispatch_id", "") or ""
      d_dir = subagent_dispatch.dispatch_dir_for_run(
          ctx.pm.resolved_path, create_root=False, warn_on_mismatch=False
      )
      seen_dids = engine.trailing_dispatch_ids(ctx.passport.stamps, stage)
      path_hint = subagent_dispatch.format_expected_receipt_hint(
          d_dir,
          did,
          stage,
          seen_dispatch_ids=seen_dids,
          include_runner=True,
      )
      raise ValueError(
          f"Subagent stage '{stage}' is awaiting a result.{path_hint}"
          f" Write result_{stage}.json and run 'resume', or pass"
          f" '--stage={stage} --payload=<JSON>' (or"
          f" '--stage={stage} --status=FAILED --error=<reason>')."
      )
    self._audit_program_drift_once(ctx)
    self._rearm_yielded_polls_if_idle(ctx, save=True)
    self._continue_after_stage(ctx, header)

  def _fail_subagent_stage_manually(
      self, ctx: _ResumeContext, stage: str
  ) -> None:
    """Commits a manual `--status=FAILED` report on a subagent stage."""
    runner, ordered_stages = self._compile_runner(ctx)
    self._audit_program_drift_once(ctx, save=False)
    manual_notifs: list[tuple[str, str]] = []
    try:
      runner.commit_subagent_result(
          stage,
          ctx.passport,
          status="FAILED",
          error=ctx.opts.error or f"Marked failed by {ctx.opts.actor}.",
          actor=ctx.opts.actor,
          allow_repair=False,
          pending_notifications=manual_notifs,
      )
    except engine.RollbackDeferredError as rb_err:
      self._stop_before_python_ctx(ctx, (rb_err.stage_name,))
    ctx.pm.save_passport(ctx.passport)
    for title, msg in manual_notifs:
      engine.send_notification(title, msg)
    self._ingest_subagent_dispatches(
        runner,
        ordered_stages,
        ctx.passport,
        ctx.pm,
        deferred_rollback_out=ctx.deferred_rollback_stages,
    )
    ctx.refresh_latest()
    self._continue_after_stage(
        ctx,
        f"Resuming execution after failure of subagent stage '{stage}'"
        f"{ctx.mc_note}...",
    )

  def _submit_subagent_stage_manually(
      self,
      ctx: _ResumeContext,
      stage: str,
      subagent_action: schema.SubagentAction,
      *,
      is_failed_subagent: bool,
  ) -> None:
    """Validates and commits a manual `--payload` output on a subagent stage."""
    runner, ordered_stages = self._compile_runner(ctx)
    input_dict = _validate_subagent_resume_payload(
        stage,
        ctx.opts.effective_payload,
        subagent_action,
        ctx.passport,
        ctx.workflow_proto.secret_keys,
        extra_secret_values=runner.static_secret_values,
    )
    stage_proto = runner.get_stage(stage)
    expected_protected = (
        engine.effective_stage_protected_paths(ctx.workflow_proto, stage_proto)
        if stage_proto is not None
        else ()
    )
    if is_failed_subagent and expected_protected:
      if engine.is_protected_path_failure_stamp(
          ctx.latest_stamp_by_stage.get(stage)
      ):
        raise ValueError(
            f"Subagent action stage '{stage}' failed a protected_paths check;"
            " verify/restore protected_paths and re-arm with bare 'resume'"
            " instead of submitting directly."
        )
      try:
        runner.validate_stage_protected_paths(stage)
      except engine.EngineError as e:
        raise ValueError(
            f"Subagent action stage '{stage}' has invalid protected_paths: {e}"
        ) from e
    if stage_proto is not None and stage_proto.post_condition:
      sub_payload_dict = engine.payload_to_dict(ctx.passport.payload)
      try:
        runner.check_stage_post_condition(
            stage,
            sub_payload_dict,
            input_dict,
            outputs_only=True,
            redact_base=engine.effective_subagent_max_repairs(subagent_action)
            > 0,
            stage_statuses=runner.ancestor_stage_statuses(ctx.passport, stage),
        )
      except ValueError as e:
        redacted_err = engine.redact_text_multi(
            str(e),
            (sub_payload_dict,),
            ctx.workflow_proto.secret_keys,
            stage_outputs=(input_dict,),
            extra_secret_values=runner.static_secret_values,
        )
        stage_state = "FAILED" if is_failed_subagent else "DISPATCHED"
        sep = "\n" if "\n" in redacted_err else " "
        raise ValueError(
            f"Subagent action stage '{stage}' payload failed post_condition:"
            f" {redacted_err}{sep}(stage remains {stage_state}; fix --payload"
            " and retry)."
        ) from (
            None
            if (redacted_err != str(e) or ctx.workflow_proto.secret_keys)
            else e
        )
    self._audit_program_drift_once(ctx, save=False)
    if is_failed_subagent:
      self._cascade_rearm_dependents(
          ctx,
          stage,
          reran_notice=(
              "its ALL_DONE rule ran it on the failure path; it will run again"
              " at the end."
          ),
          stamp_message=(
              f"Re-armed by {ctx.opts.actor} after subagent stage '{stage}' was"
              " recovered."
          ),
          cascade=ctx.opts.cascade,
      )
    audit_note = ""
    overridden_receipt_notice = ""
    if not is_failed_subagent:
      dispatch_dir = subagent_dispatch.dispatch_dir_for_run(
          ctx.pm.resolved_path, create_root=False
      )
      seen_dids = engine.trailing_dispatch_ids(ctx.passport.stamps, stage)
      found = subagent_dispatch.find_latest_receipt_detail(
          dispatch_dir, seen_dids, stage
      )
      if found is not None:
        h_did, rec_status, rec_detail, rec_output = found
        if rec_status in ("FAILED", "CORRUPT"):
          summary_detail = ""
          if rec_detail:
            stage_outputs: list[dict[str, Any]] = [input_dict]
            if rec_output is not None:
              stage_outputs.append(rec_output)
            summary_detail = engine.summarise(
                runner.redact_text(
                    rec_detail,
                    engine.payload_to_dict(ctx.passport.payload),
                    stage_outputs=stage_outputs,
                )
            )
          if summary_detail:
            audit_note = (
                f"overrode on-disk {rec_status} receipt ({h_did}):"
                f" {summary_detail}"
            )
          else:
            audit_note = f"overrode on-disk {rec_status} receipt ({h_did})"
          overridden_receipt_notice = (
              f"ℹ️ Overriding on-disk {rec_status} receipt for '{stage}'"
              f" ({h_did}) with manual --payload."
          )
    manual_notifs: list[tuple[str, str]] = []
    try:
      committed = runner.commit_subagent_result(
          stage,
          ctx.passport,
          status="COMPLETED",
          output=input_dict,
          actor=ctx.opts.actor,
          allow_repair=False,
          pending_notifications=manual_notifs,
          audit_note=audit_note,
      )
    except engine.RollbackDeferredError as rb_err:
      self._stop_before_python_ctx(ctx, (rb_err.stage_name,))
    if committed and overridden_receipt_notice:
      print(overridden_receipt_notice)
    ctx.pm.save_passport(ctx.passport)
    for title, msg in manual_notifs:
      engine.send_notification(title, msg)
    self._ingest_subagent_dispatches(
        runner,
        ordered_stages,
        ctx.passport,
        ctx.pm,
        deferred_rollback_out=ctx.deferred_rollback_stages,
    )
    ctx.refresh_latest()
    self._stop_if_no_blocking_failures(
        ctx, ordered_stages, ctx.deferred_rollback_stages
    )
    self._rearm_yielded_polls_if_idle(ctx, save=True)
    self._continue_after_stage(
        ctx,
        f"Resuming execution of lightflow after subagent stage '{stage}'"
        f"{ctx.mc_note}...",
    )

  def _reopen_rejected_gate(self, ctx: _ResumeContext, stage: str) -> None:
    """Re-opens a `REJECTED` gate in place and cascades downstream re-arms."""
    opts = ctx.opts
    # Re-open in place so the caller's --resolution/--payload are applied now.
    ctx.reopening_rejected = True
    reopened = engine.add_stamp(
        ctx.passport,
        stage,
        schema.StampStatus.PAUSED,
        f"Re-opened after rejection by {opts.actor}.",
    )
    for prior in reversed(list(ctx.passport.stamps)):
      if (
          prior.stage_name == stage
          and prior.status == schema.StampStatus.PAUSED
          and prior is not reopened
      ):
        reopened.instructions = prior.instructions
        reopened.resume_command = state_lib.resume_cmd_with_state_dir(
            prior.resume_command, ctx.cli_state_dir
        )
        break
    ctx.refresh_latest()
    # Downstream stages were stamped as blocked collateral by the rejection;
    # re-arm them so the decision can flow through.
    self._cascade_rearm_dependents(
        ctx,
        stage,
        reran_notice=(
            "its ALL_DONE rule ran it after the rejection; it will run again at"
            " the end."
        ),
        stamp_message=(
            f"Re-armed by {opts.actor} after gate '{stage}' was re-opened."
        ),
    )
    print(f"Re-opening rejected gate '{stage}' to apply your decision...")

  def _resolve_operator_gate(
      self,
      ctx: _ResumeContext,
      stage: str,
      action_stage: schema.OperatorAction,
  ) -> None:
    """Applies APPROVE or REJECT to a paused gate and continues."""
    if ctx.deferred_rollback_stages:
      runner, ordered_stages = self._compile_runner(ctx)
      ignore: Collection[str] = (
          {stage, *runner.get_downstream_dependents(stage)}
          if ctx.reopening_rejected
          else ()
      )
      self._stop_if_no_blocking_failures(
          ctx,
          ordered_stages,
          ctx.deferred_rollback_stages,
          ignore_stages=ignore,
      )
    payload_dict = engine.payload_to_dict(ctx.passport.payload)
    if ctx.opts.is_reject:
      self._reject_operator_gate(ctx, stage, payload_dict)
      return
    self._approve_operator_gate(ctx, stage, action_stage, payload_dict)

  def _reject_operator_gate(
      self,
      ctx: _ResumeContext,
      stage: str,
      payload_dict: dict[str, Any],
  ) -> None:
    """Records a `REJECT` decision on an operator gate and runs rollback."""
    runner, ordered_stages = self._compile_runner(ctx)
    opts = ctx.opts
    if opts.stop_before_python and engine.has_rollback_action(
        runner.get_stage(stage)
    ):
      self._stop_before_python_ctx(
          ctx, tuple(dict.fromkeys((*ctx.deferred_rollback_stages, stage)))
      )
    input_dict: dict[str, Any] = {}
    if opts.effective_payload and opts.effective_payload not in ("{}", ""):
      input_dict = state_lib.parse_payload_arg(
          opts.effective_payload,
          context_label=f"Operator action stage '{stage}' resume payload",
          allow_outputs=False,
      )
    self._audit_program_drift_once(
        ctx,
        gate_stage=None if ctx.reopening_rejected else stage,
        save=False,
    )
    pre_payload = (
        copy.deepcopy(payload_dict) if ctx.workflow_proto.secret_keys else None
    )
    runner.scrub_passport_stamps(ctx.passport, payload_dict)
    if ctx.reopening_rejected:
      self._reopen_rejected_gate(ctx, stage)
      payload_dict = engine.payload_to_dict(ctx.passport.payload)
    effective_comment = opts.comment
    if effective_comment and ctx.workflow_proto.secret_keys:
      pre_sources = (
          (pre_payload, payload_dict)
          if pre_payload is not None
          else (payload_dict,)
      )
      effective_comment = engine.redact_text_multi(
          effective_comment,
          pre_sources,
          ctx.workflow_proto.secret_keys,
          stage_outputs=(input_dict,) if input_dict else (),
          extra_secret_values=runner.static_secret_values,
      )
    runner.apply_gate_decision(
        payload_dict,
        stage,
        input_dict,
        approved=False,
        comment=effective_comment,
        operator=opts.operator,
        stage_order=ordered_stages,
    )
    if pre_payload is not None:
      runner.scrub_lost_secrets(ctx.passport, pre_payload, payload_dict)
    engine.set_payload(ctx.passport.payload, payload_dict)

    failed_stamp = engine.add_stamp(
        ctx.passport, stage, schema.StampStatus.FAILED
    )
    reject_msg = f"{state_lib.REJECTED_PREFIX}{opts.actor}."
    if effective_comment:
      reject_msg += f" Reason: {effective_comment}"
    if ctx.workflow_proto.secret_keys:
      redaction_sources = (
          (pre_payload, payload_dict)
          if pre_payload is not None
          else (payload_dict,)
      )
      reject_msg = engine.redact_text_multi(
          reject_msg,
          redaction_sources,
          ctx.workflow_proto.secret_keys,
          stage_outputs=(input_dict,) if input_dict else (),
          extra_secret_values=runner.static_secret_values,
      )
    failed_stamp.message = reject_msg
    failed_stamp.reason = schema.Stamp.REJECTED

    # Run rollback if defined on this stage; defer rollback notifications
    # until after passport persistence and Stage Rejected.
    rb_notifications: list[tuple[str, str]] = []
    stage_proto = runner.get_stage(stage)
    if stage_proto:
      runner.run_rollback_if_defined(
          stage,
          stage_proto,
          ctx.passport,
          payload_dict,
          failed_stamp,
          pending_notifications=rb_notifications,
          extra_redaction_payloads=(
              (pre_payload,) if pre_payload is not None else ()
          ),
      )

    ctx.pm.save_passport(ctx.passport)
    engine.send_notification(
        f"Stage Rejected: {stage}", f"🛑 {stage}: rejected"
    )
    for title, msg in rb_notifications:
      engine.send_notification(title, msg)

    self._continue_after_stage(
        ctx,
        "Resuming execution after rejection of stage"
        f" '{stage}'{ctx.mc_note}...",
    )

  def _approve_operator_gate(
      self,
      ctx: _ResumeContext,
      stage: str,
      action_stage: schema.OperatorAction,
      payload_dict: dict[str, Any],
  ) -> None:
    """Validates and commits an `APPROVE` decision on an operator gate."""
    runner, ordered_stages = self._compile_runner(ctx)
    opts = ctx.opts
    input_dict = _validate_operator_approval_payload(
        stage,
        opts.effective_payload,
        action_stage,
        payload_dict,
        ctx.workflow_proto.secret_keys,
        outputs_only=runner.is_outputs_only_mode(),
        stage_outputs_only=runner.is_stage_outputs_only(stage),
        exclude_stages=runner.outputs_only_stage_names(),
        gate_state="REJECTED" if ctx.reopening_rejected else "PAUSED",
        extra_secret_values=runner.static_secret_values,
    )
    pre_payload = (
        copy.deepcopy(payload_dict) if ctx.workflow_proto.secret_keys else None
    )
    effective_comment = opts.comment
    if effective_comment and ctx.workflow_proto.secret_keys:
      pre_sources = (
          (pre_payload, payload_dict)
          if pre_payload is not None
          else (payload_dict,)
      )
      effective_comment = engine.redact_text_multi(
          effective_comment,
          pre_sources,
          ctx.workflow_proto.secret_keys,
          stage_outputs=(input_dict,) if input_dict else (),
          extra_secret_values=runner.static_secret_values,
      )
    try:
      runner.apply_gate_decision(
          payload_dict,
          stage,
          input_dict,
          approved=True,
          comment=effective_comment,
          operator=opts.operator,
          stage_order=ordered_stages,
          stage_statuses=runner.ancestor_stage_statuses(ctx.passport, stage),
      )
    except ValueError as e:
      err_sources = (
          (pre_payload, payload_dict)
          if pre_payload is not None
          else (payload_dict,)
      )
      redacted_err = engine.redact_text_multi(
          str(e),
          err_sources,
          ctx.workflow_proto.secret_keys,
          stage_outputs=(input_dict,),
          extra_secret_values=runner.static_secret_values,
      )
      gate_state = "REJECTED" if ctx.reopening_rejected else "PAUSED"
      raise ValueError(
          f"Operator action stage '{stage}' payload failed post_condition:"
          f" {redacted_err} (gate remains {gate_state}; fix --payload and"
          " retry)."
      ) from (
          None
          if (redacted_err != str(e) or ctx.workflow_proto.secret_keys)
          else e
      )
    self._audit_program_drift_once(
        ctx,
        gate_stage=None if ctx.reopening_rejected else stage,
        save=False,
    )
    if ctx.reopening_rejected:
      self._reopen_rejected_gate(ctx, stage)
      payload_dict = engine.payload_to_dict(ctx.passport.payload)
      runner.apply_gate_decision(
          payload_dict,
          stage,
          input_dict,
          approved=True,
          comment=effective_comment,
          operator=opts.operator,
          stage_order=ordered_stages,
          validate_post_condition=False,
      )
    if pre_payload is not None:
      runner.scrub_passport_stamps(ctx.passport, pre_payload)
      runner.scrub_lost_secrets(ctx.passport, pre_payload, payload_dict)
    engine.set_payload(ctx.passport.payload, payload_dict)

    stamp = engine.add_stamp(ctx.passport, stage, schema.StampStatus.COMPLETED)
    stamp_msg = f"Resumed and approved by {opts.actor}."
    if effective_comment:
      stamp_msg += f" Note: {effective_comment}"
    if ctx.workflow_proto.secret_keys:
      redaction_sources = (
          (pre_payload, payload_dict)
          if pre_payload is not None
          else (payload_dict,)
      )
      stamp_msg = engine.redact_text_multi(
          stamp_msg,
          redaction_sources,
          ctx.workflow_proto.secret_keys,
          stage_outputs=(input_dict,) if input_dict else (),
          extra_secret_values=runner.static_secret_values,
      )
    stamp.message = stamp_msg

    ctx.refresh_latest()
    self._rearm_yielded_polls_if_idle(ctx, save=False)
    ctx.pm.save_passport(ctx.passport)
    engine.send_notification(
        f"Stage Completed: {stage}", f"✅ {stage}: completed"
    )

    self._continue_after_stage(
        ctx,
        f"Resuming execution of lightflow starting at stage '{stage}'"
        f"{ctx.mc_note}...",
    )

  def _resume_execution(
      self,
      ctx: _ResumeContext,
      *,
      ingested_stages: Optional[list[str]] = None,
  ) -> None:
    """Re-arms failed stages, then runs whatever is left of the graph."""
    runner, ordered_stages = self._compile_runner(ctx)
    opts = ctx.opts
    stage = opts.stage

    # A gate blocks everything downstream of it, and only the operator can
    # decide APPROVE or REJECT, so there is nothing useful to do here (unless
    # a subagent dispatch or failure needs attention first).
    dispatched = [
        name
        for name in ordered_stages
        if name in ctx.latest_stamp_by_stage
        and engine.is_subagent_dispatch_stamp(ctx.latest_stamp_by_stage[name])
    ]
    paused = sorted(
        name
        for name, status in ctx.latest_status.items()
        if status == schema.StampStatus.PAUSED
    )
    blocked_by_waiters = state_lib.compute_blocked_by_waiters(
        runner, ctx.latest_stamp_by_stage
    )
    if (
        paused
        and not dispatched
        and not ctx.has_pending_subagent_repairs()
        and not ingested_stages
        and not state_lib.runnable_pending_stages(
            ordered_stages,
            ctx.passport.stamps,
            blocked_stages=blocked_by_waiters,
            include_unstarted=stage is None,
        )
        and not any(
            status == schema.StampStatus.FAILED
            for status in ctx.latest_status.values()
        )
    ):
      stage_note = ""
      if stage and stage not in paused:
        stage_status = (
            effective_status_name(ctx.latest_stamp_by_stage[stage]).title()
            if stage in ctx.latest_stamp_by_stage
            else "Unstarted"
        )
        stage_note = (
            f"Stage '{stage}' is not paused (current status: {stage_status}). "
        )
      self._record_passport_json_result(
          runner, ordered_stages, ctx.passport, ctx.pm, state="PAUSED"
      )
      raise LightflowAlreadyPausedError(
          f"{stage_note}Lightflow is paused at operator action(s)"
          f" {', '.join(paused)}. Answer with 'resume --stage={paused[0]}"
          " --resolution=APPROVE' (or REJECT)."
      )

    if (
        not ingested_stages
        and ordered_stages
        and all(
            ctx.latest_status.get(name)
            in (
                schema.StampStatus.COMPLETED,
                schema.StampStatus.SKIPPED,
            )
            for name in ordered_stages
        )
    ):
      self._record_passport_json_result(
          runner, ordered_stages, ctx.passport, ctx.pm, state="COMPLETED"
      )
      raise LightflowAlreadyCompletedError(
          "Lightflow has already completed successfully. Use 'start --force'"
          " to restart."
      )

    extra_payload: dict[str, Any] = {}
    if opts.effective_payload and opts.effective_payload not in ("{}", ""):
      extra_payload = state_lib.parse_payload_arg(
          opts.effective_payload,
          context_label="Resume payload",
          allow_outputs=False,
      )
    non_yield_failed = [
        name
        for name in ordered_stages
        if name in ctx.latest_stamp_by_stage
        and ctx.latest_stamp_by_stage[name].status == schema.StampStatus.FAILED
        and not state_lib.latest_stamp_is_poll_yield(ctx.passport, name)
        and effective_status_name(ctx.latest_stamp_by_stage[name]) != "REJECTED"
    ]
    repairing = [
        name
        for name in ordered_stages
        if name in ctx.latest_stamp_by_stage
        and engine.is_subagent_repair_stamp(ctx.latest_stamp_by_stage[name])
    ]
    subagents_open = dispatched or repairing
    if (
        extra_payload
        and stage is None
        and subagents_open
        and not ingested_stages
        and not non_yield_failed
    ):
      kind_label = "dispatched" if dispatched else "queued-for-repair"
      raise ValueError(
          f"Lightflow has {kind_label} subagent stage(s)"
          f" ({', '.join(subagents_open)}) awaiting results; pass"
          f" '--stage={subagents_open[0]} --payload=...' to submit output for"
          " a stage instead of bare '--payload'."
      )
    if stage and ctx.latest_status.get(stage) != schema.StampStatus.FAILED:
      failed_stages = sorted(
          name
          for name, st_status in ctx.latest_status.items()
          if st_status == schema.StampStatus.FAILED
      )
      status_name = (
          effective_status_name(ctx.latest_stamp_by_stage[stage]).title()
          if stage in ctx.latest_stamp_by_stage
          else "Unstarted"
      )
      raise ValueError(
          f"Stage '{stage}' is not failed. Current status: {status_name}."
          f" Failed stages: {', '.join(failed_stages) or 'none'}."
      )

    if opts.stop_before_python:
      next_sbp = list(ctx.deferred_rollback_stages)
      if (
          stage
          and stage not in next_sbp
          and engine.is_python_or_polling_stage(runner.get_stage(stage))
      ):
        next_sbp.append(stage)
      ingested_set = set(ingested_stages or ())
      if stage is not None:
        ignore = {stage} | (
            set(runner.get_downstream_dependents(stage))
            if opts.cascade
            else set()
        )
        self._stop_if_no_blocking_failures(
            ctx,
            ordered_stages,
            next_sbp,
            ignore_stages=ignore,
            always_blocking_failed=ingested_set - {stage},
        )
      else:
        self._stop_if_no_blocking_failures(
            ctx,
            ordered_stages,
            next_sbp,
            always_blocking_failed=ingested_set,
            only_python_or_ingested_failed=True,
        )

    audit_dirty = self._audit_program_drift_once(ctx, save=False)

    if ctx.deferred_rollback_stages:
      rearmed: list[str] = []
    else:
      rearmed = self._rearm_failed_stages(
          runner,
          ordered_stages,
          ctx.passport,
          stage,
          opts.cascade,
          opts.actor or opts.operator,
          skip_stages=set(ingested_stages or ()),
          skip_python_stages=opts.stop_before_python,
      )
    if rearmed or extra_payload:
      state_lib.merge_payload_with_secret_scrub(
          runner, ctx.passport, extra_payload, operator=opts.operator
      )
      ctx.pm.save_passport(ctx.passport)
    elif audit_dirty:
      ctx.pm.save_passport(ctx.passport)

    for interrupted_name in state_lib.interrupted_stages(
        ordered_stages, ctx.passport.stamps
    ):
      print(
          f"⚠️ Stage '{interrupted_name}' was interrupted mid-run and will be"
          " executed again; make sure it is idempotent."
      )
    self._continue_after_stage(
        ctx,
        f"Resuming execution of lightflow '{ctx.workflow_proto.name}'"
        f"{ctx.mc_note}...",
    )

  def _rearm_failed_stages(
      self,
      runner: engine.LightflowEngine,
      ordered_stages: list[str],
      passport: schema.Passport,
      stage: Optional[str] = None,
      cascade: bool = True,
      operator: Optional[str] = None,
      *,
      skip_stages: Optional[set[str]] = None,
      is_redispatch: bool = False,
      skip_python_stages: bool = False,
  ) -> list[str]:
    """Marks failed stages eligible to run again, preserving completed work.

    Lightflow hands control back to its caller when a stage fails: the
    traceback is pushed to the operator, the process exits non-zero, and the
    operator -- a human or an AI agent -- repairs the underlying action. Both
    `start` and `resume` call this on the way back in, which closes that loop.
    The alternative recovery, `start --force`, discards the passport and
    re-runs every stage that already succeeded.

    Re-arming appends a fresh PENDING stamp rather than deleting the FAILED
    one. The passport keeps the full audit trail of the failed attempt while
    the engine loop, which skips only COMPLETED, SKIPPED and FAILED stages,
    sees the stage as eligible again.

    Args:
      runner: Compiled engine, used to walk `run_after` edges.
      ordered_stages: Topologically ordered stage names.
      passport: Passport to stamp. Mutated in place; the caller saves it.
      stage: Specific failed stage to re-arm. Defaults to every failed stage.
      cascade: Also re-arm stages that transitively depend on the re-armed
        stages. They were stamped FAILED or SKIPPED as collateral of the
        upstream failure, so they must re-run for the workflow to complete.
      operator: Optional operator or agent ID recorded on the re-arm stamp.
      skip_stages: Optional set of failed stage names to leave un-rearmed (used
        when an agent receipt just failed in the same `resume` call).
      is_redispatch: When True, stamp root stages with a `--redispatch` message
        so prior `max_repairs` attempts are preserved across re-dispatch.
      skip_python_stages: When True, leave failed/yielded `python_action` and
        `polling_policy` stages untouched instead of re-arming them.

    Returns:
      The re-armed stage names in topological order (a summary line naming
      roots and downstream stages is printed). Empty if nothing to re-arm.

    Raises:
      ValueError: If `stage` is named but is not in a failed state.
    """
    latest_stamp = engine.latest_stamps_by_stage(passport.stamps)
    latest_status = {name: stamp.status for name, stamp in latest_stamp.items()}

    failed_stages = sorted(
        name
        for name, status in latest_status.items()
        if status == schema.StampStatus.FAILED
    )

    # 1. Resolve which stages the caller is asking to re-arm.
    targets = _select_rearm_targets(
        runner,
        passport,
        latest_stamp,
        latest_status,
        failed_stages,
        stage=stage,
        skip_stages=skip_stages,
        skip_python_stages=skip_python_stages,
    )
    if not targets:
      return []

    # 2. Expand to the collateral subgraph.
    # When cascading, re-arm downstream dependents stamped FAILED, SKIPPED, or
    # PAUSED, plus `ALL_DONE` stages that ran solely on the failure path (so
    # cleanup/summary stages re-run after recovery). Independent stages that
    # never ran carry no stamp and are already eligible.
    # Separate non-yield root failures from live POLL_YIELD targets before
    # cascading so POLL_YIELD stages downstream of a retried failure (e.g. an
    # ALL_DONE poll on the failure path) receive REARMED and clear stale state.
    initial_polls = {
        s for s in targets if state_lib.latest_stamp_is_poll_yield(passport, s)
    }
    failed_roots = {s for s in targets if s not in initial_polls}
    cascaded_from_failures: set[str] = set()
    if cascade:
      for target in failed_roots:
        cascaded_from_failures.update(runner.get_downstream_dependents(target))
    repolled = initial_polls - cascaded_from_failures

    rearm = set(targets)
    reran: set[str] = set()
    if cascade:
      cascaded_rearm, reran = state_lib.collect_cascaded_dependents(
          runner,
          targets,
          latest_stamp,
          include_pending_roots=failed_roots,
      )
      rearm.update(cascaded_rearm)
    for dep in sorted(reran):
      print(
          f"↻ {dep} re-armed: its ALL_DONE rule ran it on the failure path;"
          " it will run again at the end."
      )

    # 3. Append re-arm stamps in topological order for a readable audit log.
    for stage_name in ordered_stages:
      if stage_name not in rearm:
        continue
      previous = effective_status_name(latest_stamp[stage_name]).title()
      stamp = engine.add_stamp(
          passport,
          stage_name,
          schema.StampStatus.PENDING,
          reason=(
              schema.Stamp.POLL_RESUME
              if stage_name in repolled
              else schema.Stamp.REARMED
          ),
      )
      if is_redispatch and stage_name in failed_roots:
        stamp.message = (
            f"Re-dispatched by {operator} via --redispatch"
            f" (previous status: {previous})."
        )
      else:
        stamp.message = (
            f"Re-armed for retry by {operator} (previous status: {previous})."
        )

    rearmed = [s for s in ordered_stages if s in rearm]
    if rearmed:
      _clear_and_report_rearmed(
          runner,
          ordered_stages,
          passport,
          rearmed,
          failed_roots,
          repolled,
          is_redispatch=is_redispatch,
      )
    return rearmed
