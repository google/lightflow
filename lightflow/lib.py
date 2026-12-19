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

"""Library for managing Lightflow OSS execution loop and Passport state."""

from __future__ import annotations

from collections.abc import Callable, Collection, Sequence
import dataclasses
import difflib
import json
import os
import sys
from typing import Any, Optional

# pylint: disable=g-import-not-at-top,g-bad-import-order,protected-access
try:
  from . import dry_run as dry_run_lib
  from . import engine
  from . import schema
  from . import state as state_lib
  from . import subagent_dispatch
  from . import visualizer
except ImportError:
  from lightflow import dry_run as dry_run_lib  # pyrefly: ignore[missing-import]
  from lightflow import engine  # pyrefly: ignore[missing-import]
  from lightflow import schema  # pyrefly: ignore[missing-import]
  from lightflow import state as state_lib  # pyrefly: ignore[missing-import]
  from lightflow import subagent_dispatch  # pyrefly: ignore[missing-import]
  from lightflow import visualizer  # pyrefly: ignore[missing-import]
# pylint: enable=g-import-not-at-top,g-bad-import-order
# Re-export state and dry-run symbols for backwards compatibility.
StateCorruptedError = state_lib.StateCorruptedError
LightflowAlreadyPausedError = state_lib.LightflowAlreadyPausedError
LightflowAlreadyCompletedError = state_lib.LightflowAlreadyCompletedError
LightflowRunFailedError = state_lib.LightflowRunFailedError
LightflowStateNotFoundError = state_lib.LightflowStateNotFoundError
LightflowRunningError = state_lib.LightflowRunningError
LightflowWaitingError = state_lib.LightflowWaitingError
LightflowSubagentDispatchedError = state_lib.LightflowSubagentDispatchedError
EXIT_FAILED = state_lib.EXIT_FAILED
EXIT_SUSPENDED = state_lib.EXIT_SUSPENDED
EXIT_NO_STATE = state_lib.EXIT_NO_STATE
EXIT_RUNNING = state_lib.EXIT_RUNNING
EXIT_WAITING = state_lib.EXIT_WAITING
EXIT_DISPATCHED = state_lib.EXIT_DISPATCHED
_STAMP_ICONS = state_lib._STAMP_ICONS
_REJECTED_PREFIX = state_lib._REJECTED_PREFIX
_current_operator = state_lib._current_operator
PassportManager = state_lib.PassportManager
resolve_lightflow_path = state_lib.resolve_lightflow_path
_parse_bounded_int_flag = state_lib._parse_bounded_int_flag
_latest_stamp_is_poll_yield = state_lib._latest_stamp_is_poll_yield
_rearm_yielded_polls = state_lib._rearm_yielded_polls
_ROLLBACK_FAILED_RE = state_lib._ROLLBACK_FAILED_RE
_LAST_PROGRESS_RE = state_lib._LAST_PROGRESS_RE
effective_status_name = state_lib.effective_status_name
run_state = state_lib.run_state
_is_execution_pending_stamp = state_lib._is_execution_pending_stamp
_interrupted_stages = state_lib._interrupted_stages
_missing_top_level_keys_from_failures = (
    state_lib._missing_top_level_keys_from_failures
)
_continue_command = state_lib._continue_command
_raise_for_run_state = state_lib._raise_for_run_state
_parse_payload_arg = state_lib._parse_payload_arg
_resolve_payload_input = state_lib._resolve_payload_input
RunSummary = state_lib.RunSummary
default_state_root = state_lib.default_state_root
collect_runs = state_lib.collect_runs
_STATE_ICONS = state_lib._STATE_ICONS
_require_manifest = state_lib._require_manifest
_manifest_for_run = state_lib._manifest_for_run
_check_same_lightflow = state_lib._check_same_lightflow
_record_manifest_path = state_lib._record_manifest_path
_describe_discarded_state = state_lib._describe_discarded_state
_collect_cascaded_dependents = state_lib._collect_cascaded_dependents
_stamp_epoch = state_lib._stamp_epoch
_manifest_cell = state_lib._manifest_cell
_format_duration = state_lib._format_duration
_format_age = state_lib._format_age
generate_status_mermaid = dry_run_lib.generate_status_mermaid


def _concurrency_note(workflow_proto: Any, override: Optional[int]) -> str:
  """Validates `override` and formats the `(max_concurrency=...)` suffix."""
  manifest_mc = engine.effective_max_concurrency(workflow_proto)
  effective_mc = engine.effective_max_concurrency(workflow_proto, override)
  if override is not None and effective_mc != manifest_mc:
    return (
        f" (max_concurrency={effective_mc},"
        f" overriding manifest max_concurrency={manifest_mc})"
    )
  if effective_mc > 1:
    return f" (max_concurrency={effective_mc})"
  return ""


def _bundle_exists_on_disk(dispatch_dir: str, dispatch_id: str) -> bool:
  """Returns True if `batch_dir` or bundle files already exist for `dispatch_id`."""
  if not dispatch_id:
    return False
  try:
    batch_dir = subagent_dispatch.batch_dir_for_dispatch(
        dispatch_dir, dispatch_id
    )
  except (ValueError, engine.EngineError):
    return False
  return (
      os.path.exists(batch_dir)
      or os.path.islink(batch_dir)
      or os.path.exists(os.path.join(batch_dir, f"dispatch_{dispatch_id}.json"))
      or os.path.exists(os.path.join(batch_dir, f"run_{dispatch_id}.py"))
  )


def _requests_from_manifest(
    manifest_path: str, stage_names: list[str]
) -> Optional[list[subagent_dispatch.SubagentDispatchRequest]]:
  """Rebuilds `SubagentDispatchRequest` objects from a verified manifest."""
  return subagent_dispatch.load_requests_from_manifest(
      manifest_path, stage_names
  )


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


@dataclasses.dataclass
class _ResumeContext:
  """Mutable per-invocation state shared across `resume` helpers."""

  workflow_proto: schema.Lightflow
  workflow_path: str
  pm: PassportManager
  passport: schema.Passport
  mc_note: str
  opts: _ResumeOptions
  latest_status: dict[str, int] = dataclasses.field(default_factory=dict)
  latest_stamp_by_stage: dict[str, schema.Stamp] = dataclasses.field(
      default_factory=dict
  )
  runner: Optional[engine.LightflowEngine] = None
  ordered_stages: list[str] = dataclasses.field(default_factory=list)
  announced: bool = False

  def refresh_latest(self) -> None:
    """Rebuilds the per-stage latest status and stamp maps from `passport`."""
    self.latest_status = {}
    self.latest_stamp_by_stage = {}
    for stamp in self.passport.stamps:
      self.latest_status[stamp.stage_name] = stamp.status
      self.latest_stamp_by_stage[stamp.stage_name] = stamp

  def has_dispatched_subagents(self) -> bool:
    """Returns True if any stage's latest stamp is an open subagent dispatch."""
    return any(
        engine.is_subagent_dispatch_stamp(st)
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
    max_poll_wait_seconds: Optional[int | str],
    max_concurrency: Optional[int | str],
) -> _ResumeOptions:
  """Parses and validates `resume` flags before acquiring the run lock."""
  payload_explicit = (payload_file is not None) or (payload is not None)
  effective_payload = _resolve_payload_input(
      "{}" if payload is None else payload, payload_file
  )
  poll_wait_cap = _parse_bounded_int_flag(
      "--max_poll_wait_seconds", max_poll_wait_seconds, min_value=0
  )
  concurrency_override = _parse_bounded_int_flag(
      "--max_concurrency",
      max_concurrency,
      min_value=1,
      max_value=engine.MAX_CONCURRENCY_LIMIT,
  )
  # `operator` is who decided (recorded in the payload); `actor` is the full
  # audit identity for stamp messages, keeping the session that made the call
  # visible when an operator is supplied explicitly.
  session = _current_operator()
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
  )


def _validate_operator_approval_payload(
    stage: str,
    effective_payload: str | dict[str, Any],
    action_stage: schema.OperatorAction,
    payload_dict: dict[str, Any],
    secret_keys: Sequence[str],
    *,
    outputs_only: bool,
    exclude_stages: Collection[str] = (),
) -> dict[str, Any]:
  """Parses and validates an `APPROVE` resume payload for an operator gate."""
  input_dict = _parse_payload_arg(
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
          if outputs_only:
            input_dict[req_key] = payload_dict[req_key]
  try:
    engine.validate_json_schema(validation_dict, schema_dict)
  except ValueError as e:
    detail = engine.redact_text(
        str(e),
        {"_in": payload_dict, "_out": input_dict},
        secret_keys,
    )
    raise ValueError(
        "Operator action resume payload failed JSON schema"
        f" validation: {detail}"
    ) from (None if (detail != str(e) or secret_keys) else e)
  return input_dict


def _validate_subagent_resume_payload(
    stage: str,
    effective_payload: str | dict[str, Any],
    subagent_action: schema.SubagentAction,
    passport: schema.Passport,
    secret_keys: Sequence[str],
) -> dict[str, Any]:
  """Parses and validates a manual `--stage=<subagent> --payload` submission."""
  input_dict = _parse_payload_arg(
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
    )
    raise ValueError(
        f"Subagent action stage '{stage}' payload is not serializable: {detail}"
    ) from (None if (detail != str(e) or secret_keys) else e)
  return input_dict


def _format_stage_status_line(
    stage_name: str,
    name: str,
    stage_stamp: Optional[schema.Stamp],
    payload_dict: dict[str, Any],
    secret_keys: Sequence[str],
    *,
    running: bool,
) -> str:
  """Formats a single stage's compact status line for `status` output."""
  if not name or stage_stamp is None:
    return f"  ⬜ {stage_name}: not started"
  detail = ""
  if name in ("FAILED", "REJECTED", "PENDING", "SKIPPED", "WAITING"):
    message = engine.redact_text(
        stage_stamp.message or "", payload_dict, secret_keys
    )
    if name == "WAITING":
      # Lead with what the operator needs: the last progress seen.
      m = _LAST_PROGRESS_RE.search(message)
      progress = m.group(1) if m else ""
      if "max_poll_wait_seconds" in message:
        why = "polling reached wait cap"
      elif "timed out" in message:
        why = "polling timed out"
      else:
        why = "polling exhausted max attempts"
      summary = f"{why}; last progress: {progress}" if progress else why
    else:
      rb_outcome = (
          state_lib.rollback_outcome(stage_stamp.message or "")
          if name in ("FAILED", "REJECTED")
          else ""
      )
      summary_src = message
      if rb_outcome:
        for marker in (
            "\nRollback executed successfully",
            "\nRollback action '",
            "\nRollback skipped",
        ):
          if marker in summary_src:
            summary_src = summary_src.split(marker, 1)[0]
            break
      summary = engine.summarise(summary_src).removeprefix("Skipped: ")
      if rb_outcome == "rolled_back":
        summary = f"{summary} · rolled back" if summary else "rolled back"
      elif rb_outcome == "failed":
        summary = (
            f"{summary} · rollback FAILED" if summary else "rollback FAILED"
        )
      elif rb_outcome == "skipped":
        summary = (
            f"{summary} · rollback SKIPPED" if summary else "rollback SKIPPED"
        )
    detail = f" ({summary})" if summary else ""
  elif name == "DISPATCHED":
    did = getattr(stage_stamp, "dispatch_id", "") or ""
    detail = f" (dispatch_id={did})" if did else ""
  elif name == "BLOCKED":
    detail = " (upstream failed or was rejected)"
  # Keep `not detail` so a mid-poll PENDING stamp carrying tick progress
  # surfaces as `pending (<progress>)` rather than hiding its progress text.
  if not running and not detail and _is_execution_pending_stamp(stage_stamp):
    return (
        f"  ⚠️ {stage_name}: interrupted (was in flight when the process"
        " exited; will re-run on resume)"
    )
  icon = _STAMP_ICONS.get(name, "•")
  return f"  {icon} {stage_name}: {name.lower()}{detail}"


def _print_dispatched_subagents_status(
    lightflow_proto: schema.Lightflow,
    runner: engine.LightflowEngine,
    pm: PassportManager,
    passport: schema.Passport,
    latest: dict[str, schema.Stamp],
    dispatched: list[str],
    *,
    has_failures: bool = False,
) -> None:
  """Prints handoff hints for currently `DISPATCHED` subagent stages."""
  dispatch_dir = subagent_dispatch.dispatch_dir_for_run(
      pm.resolved_path, create_root=False
  )
  resume_cmd = _continue_command(
      runner,
      pm.workflow_id,
      include_lightflow=not passport.lightflow_path,
  )
  by_did: dict[str, list[str]] = {}
  for s_name in dispatched:
    did = getattr(latest[s_name], "dispatch_id", "") or "unknown"
    by_did.setdefault(did, []).append(s_name)
  for did, s_names in by_did.items():
    ready_all: list[str] = []
    for s_name in s_names:
      seen_dids: list[str] = []
      for hist in reversed(list(passport.stamps)):
        if hist.stage_name != s_name:
          continue
        if not engine.is_subagent_dispatch_stamp(hist):
          break
        h_did = getattr(hist, "dispatch_id", "") or ""
        if h_did and h_did not in seen_dids:
          seen_dids.append(h_did)
      for h_did in seen_dids:
        if subagent_dispatch.list_ready_receipt_stages(
            dispatch_dir, h_did, [s_name]
        ):
          ready_all.append(s_name)
          break
    print(
        f"\nDispatched subagent stage(s) [dispatch_id={did}]:"
        f" {', '.join(s_names)}"
    )
    print(
        subagent_dispatch.format_status_dispatch_hint(
            lightflow_proto.name,
            dispatch_dir,
            "" if did == "unknown" else did,
            s_names,
            resume_command=resume_cmd,
            ready_override=ready_all,
        )
    )
    if has_failures:
      ingest_cmds = ", ".join(f"{resume_cmd} --stage={s}" for s in s_names)
      print(
          "  Note: bare 'resume' also re-arms failed stage(s). To ingest"
          f" receipt(s) without re-running failed stage(s): {ingest_cmds}"
      )


def _env_preservation_note() -> str:
  """Returns a one-line reminder to keep custom Lightflow env vars set."""
  env_note = subagent_dispatch.active_env_note()
  if not env_note:
    return ""
  return f"Note: {env_note} when running the resume command above."


def _print_failed_subagents_status(
    runner: engine.LightflowEngine,
    pm: PassportManager,
    passport: schema.Passport,
    stages_by_name: dict[str, schema.Stage],
    failed_subagents: list[str],
    *,
    include_env_note: bool = True,
) -> None:
  """Prints schema and recovery hints for failed `subagent_action` stages."""
  resume_cmd = _continue_command(
      runner,
      pm.workflow_id,
      include_lightflow=not passport.lightflow_path,
  )
  schema_lines = []
  for s_name in failed_subagents:
    sub_act = stages_by_name[s_name].subagent_action
    raw_schema = (
        sub_act.json_schema.strip()
        if sub_act and sub_act.json_schema and sub_act.json_schema.strip()
        else '{"type": "object"}'
    )
    schema_lines.append(f"  Output Schema ({s_name}): {raw_schema}")
  if len(failed_subagents) == 1:
    submit_block = (
        "\n  Or submit output directly:"
        f" {resume_cmd} --stage={failed_subagents[0]} --payload='<JSON>'"
    )
  else:
    submit_lines = [
        f"    {resume_cmd} --stage={s_name} --payload='<JSON>'"
        for s_name in failed_subagents
    ]
    submit_block = "\n  Or submit output directly:\n" + "\n".join(submit_lines)
  env_line = _env_preservation_note() if include_env_note else ""
  env_suffix = f"\n  {env_line}" if env_line else ""
  print(
      f"\nFailed subagent stage(s): {', '.join(failed_subagents)}\n"
      + "\n".join(schema_lines)
      + f"\n  Re-dispatch with: {resume_cmd}"
      + submit_block
      + env_suffix
  )


def _print_verbose_status(
    lightflow_proto: schema.Lightflow,
    passport: schema.Passport,
    runner: engine.LightflowEngine,
    ordered_stages: list[str],
    payload_dict: dict[str, Any],
    *,
    compiled_ok: bool,
) -> None:
  """Prints verbose payload, provenance, stamp log, and Mermaid graph."""
  secret_keys = lightflow_proto.secret_keys
  print("\nPASSPORT PAYLOAD (JSON):")
  print(
      json.dumps(
          engine.redact_payload(payload_dict, secret_keys),
          indent=2,
          default=str,
      )
  )

  if not (compiled_ok and runner.is_outputs_only_mode()):
    provenance = engine.top_level_key_provenance(
        payload_dict,
        stage_order=ordered_stages,
        exclude_stages=runner.subagent_stage_names(),
    )
    if provenance:
      print("\nTOP-LEVEL KEY PROVENANCE (payload.<key> ← last writer):")
      for key, (owner, others) in sorted(provenance.items()):
        also = f"  (also set by: {', '.join(others)})" if others else ""
        print(f"  {key} ← {owner}{also}")

  print("\nSTAGE STAMPS LOG:")
  pending_since: dict[str, float] = {}
  for stamp in passport.stamps:
    if engine.is_subagent_dispatch_stamp(stamp):
      status_name = "Dispatched"
    else:
      status_name = schema.StampStatus.Name(stamp.status).title()
    time_str = stamp.timestamp.ToJsonString()
    redacted_msg = engine.redact_text(stamp.message, payload_dict, secret_keys)
    if redacted_msg and "\n" in redacted_msg:
      redacted_msg = redacted_msg.replace("\n", "\n    ")
    msg = f": {redacted_msg}" if redacted_msg else ""
    # Elapsed time from the stage's most recent PENDING stamp to this
    # terminal stamp, so slow stages stand out in the audit log.
    took = ""
    epoch = _stamp_epoch(stamp)
    if stamp.status == schema.StampStatus.PENDING:
      if _is_execution_pending_stamp(
          stamp
      ) or engine.is_subagent_dispatch_stamp(stamp):
        pending_since[stamp.stage_name] = epoch
      else:
        pending_since.pop(stamp.stage_name, None)
    elif stamp.stage_name in pending_since and epoch:
      started = pending_since.pop(stamp.stage_name)
      if started:
        took = f" (took {_format_duration(epoch - started)})"
    print(
        f"  [{time_str}] Stage '{stamp.stage_name}' -> {status_name}{msg}{took}"
    )

  print("\nLIGHTFLOW STATUS DIAGRAM:")
  print(generate_status_mermaid(lightflow_proto, passport))


class LightflowRunnerCLI:
  """CLI interface for executing, inspecting, and resuming Lightflow DAGs.

  Core Lifecycle & Exit Codes:
    - start --lightflow=<path> --log_id=<id> [--payload='{...}' |
      --payload=@file.json | --payload_file=<file.json>]
      [--max_concurrency=<1..64>] [--max_poll_wait_seconds=<N>] [--dry_run]:
      Starts a new run (or previews the DAG trace with --dry_run).
      * Exit 0: Completed all stages.
      * Exit 2 (SUSPENDED): Paused at an `operator_action` checkpoint. Follow
        the printed Instructions, then `resume` with a payload matching the
        Payload Schema.
      * Exit 5 (WAITING): A polling stage yielded before its external
        condition was met. Nothing to fix; run `resume` once it is.
      * Exit 6 (DISPATCHED): One or more `subagent_action` stages were
        dispatched for isolated subagent execution. Follow the printed handoff
        instructions, then run `resume` to auto-ingest results and continue.
      * Exit 1 (FAILED): A stage failed. Fix the root cause and run `resume`
        (never `start --force`, which wipes the Passport and repeats completed
        upstream side effects; it prints what it discarded).
    - resume [--lightflow=<path>] --log_id=<id> [--stage=<gate_or_subagent>
      --resolution=APPROVE|REJECT --status=COMPLETED|FAILED --error=<msg>
      --payload='{...}' | --payload=@file.json | --payload_file=<file.json>]
      [--max_concurrency=<1..64>] [--max_poll_wait_seconds=<N>]
      [--cascade=false]:
      Resolves a paused `operator_action` gate, submits or fails a dispatched
      (or failed) `subagent_action` stage, or re-arms failed stages and their
      downstream dependents without re-running completed upstream stages.
      On a rejected gate, an explicit --resolution re-opens it and applies the
      decision in one call. --lightflow is only needed if the manifest moved
      (the new path is then recorded for later commands).
    - dry_run --lightflow=<path> [--payload='{...}']
      [--max_concurrency=<1..64>]:
      Validates the DAG, expressions, schemas, and output-isolation rules
      without external side effects.
    - render --lightflow=<path>:
      Prints a Mermaid diagram of the workflow DAG.
    - list [--state_dir=<dir>]:
      Lists every saved run (log ID, lightflow, state, last activity,
      manifest) plus orphan lock files. Exit 0.
    - status [--lightflow=<path>] --log_id=<id> [--verbose]:
      Prints each stage's latest status and any dispatched subagent handoff or
      paused gate's Instructions, Payload Schema, and resume command. Exits
      like the run: 0 completed, 1 failed, rejected, or interrupted, 2 paused,
      3 no saved state, 4 running in another process, 5 waiting on a polling
      stage, 6 dispatched subagent stage(s). `--verbose` adds the Passport
      payload, full stamp log, and Mermaid progress diagram.
    - visualize [--lightflow=<path>] [--log_id=<id>] [--output=<file.html>]:
      Generates a standalone interactive HTML5 DAG & Passport visualizer.
    - cleanup --log_id=<id> [--lightflow=<path>]:
      Deletes the saved Passport state directory for `--log_id`.
  """

  def __init__(
      self,
      *,
      subagent_executor: Optional[
          Callable[[subagent_dispatch.SubagentDispatchRequest], dict[str, Any]]
      ] = None,
  ) -> None:
    self._subagent_executor = subagent_executor

  def _make_engine(
      self,
      workflow_proto: schema.Lightflow,
      workflow_path: str,
      log_id: str,
      *,
      state_dir: Optional[str] = None,
  ) -> engine.LightflowEngine:
    """Builds a `LightflowEngine` bound to this CLI's executor and state dir."""
    eng = engine.LightflowEngine(
        workflow_proto,
        lightflow_path=workflow_path,
        log_id=log_id,
        subagent_executor=self._subagent_executor,
    )
    eng.state_dir = state_dir
    return eng

  def start(
      self,
      lightflow: str = "",
      log_id: str = "",
      force: bool = False,
      payload: str | dict[str, Any] = "{}",
      dry_run: bool = False,
      *,
      payload_file: Optional[str] = None,
      workflow: Optional[str] = None,
      max_poll_wait_seconds: Optional[int | str] = None,
      max_concurrency: Optional[int | str] = None,
  ) -> None:
    """Starts a new run, or continues an existing one for the same log ID.

    Prints the Passport path, one progress line per stage, and on a pause the
    gate's Instructions, Payload Schema, and exact `resume` command. Exit 0
    when every stage finished, 2 when paused at an `operator_action`, 1 when
    a stage failed (the footer prints the `resume` command to continue with).

    Args:
      lightflow: Path to the manifest (YAML/JSON/textproto).
      log_id: Run identifier; state lives under `$LIGHTFLOW_STATE_DIR`.
      force: Discard any existing state for `log_id` first (re-runs completed
        stages and repeats their side effects).
      payload: Initial payload as inline JSON, `@file.json`, or `@-` (stdin).
      dry_run: Equivalent to the `dry_run` subcommand.
      payload_file: Path to a JSON file with the initial payload (alternative to
        `--payload=@file.json`).
      workflow: Deprecated alias for `lightflow`.
      max_poll_wait_seconds: Optional per-stage polling wait cap in seconds (`0`
        runs one poll tick and yields immediately with exit 5 if unmet).
      max_concurrency: Optional override for the manifest's `max_concurrency`
        (1..64; applies to this invocation only and is not persisted across
        `resume`). Sequential (`max_concurrency: 1`) manifests reject overrides
        > 1; parallel manifests accept `--max_concurrency=1` for sequential
        debugging while keeping outputs-only isolation.

    Raises:
      LightflowAlreadyPausedError: The run is paused at a gate; use `resume`.
      LightflowAlreadyCompletedError: The run already completed; use `--force`
        to rerun from scratch.
      LightflowRunFailedError: A stage failed or a gate was rejected (exit 1).
      LightflowWaitingError: A polling stage yielded (exit 5).
      LightflowSubagentDispatchedError: Subagent stage(s) were dispatched
        externally (exit 6).
      LightflowRunningError: Another process holds the run's lock (exit 4).
      ValueError: Bad arguments, a payload that uses a reserved key, or a
        manifest whose name differs from the run's recorded lightflow.
    """
    effective_payload = _resolve_payload_input(payload, payload_file)
    poll_wait_cap = _parse_bounded_int_flag(
        "--max_poll_wait_seconds", max_poll_wait_seconds, min_value=0
    )
    concurrency_override = _parse_bounded_int_flag(
        "--max_concurrency",
        max_concurrency,
        min_value=1,
        max_value=engine.MAX_CONCURRENCY_LIMIT,
    )
    if dry_run:
      self.dry_run(
          lightflow=lightflow,
          payload=effective_payload,
          log_id=log_id,
          workflow=workflow,
          max_concurrency=concurrency_override,
      )
      return
    resolved_lightflow = lightflow or workflow
    if not resolved_lightflow:
      raise ValueError("Missing required '--lightflow' manifest path.")
    workflow_path = _require_manifest(
        resolved_lightflow, engine.resolve_lightflow_path
    )
    # Parse and compile the manifest before taking the lock so a bad path or
    # a manifest error cannot leave an orphan lock file behind.
    workflow_proto = engine.load_lightflow(workflow_path)
    pm = PassportManager(log_id)
    runner = self._make_engine(
        workflow_proto,
        workflow_path,
        pm.workflow_id,
        state_dir=pm.resolved_path,
    )
    try:
      ordered_stages = runner.compile()
    except Exception as e:
      raise engine.EngineError(f"Compilation Error: {e}") from e
    mc_note = _concurrency_note(workflow_proto, concurrency_override)

    # Validate the payload before taking the lock, so a rejected payload
    # cannot leave an orphan lock file either.
    initial_payload = _parse_payload_arg(
        effective_payload, context_label="--payload", allow_outputs=False
    )

    with pm.lock(exclusive=True, remove_if_uninitialized=True):
      if force:
        previous = pm.load_passport()
        if previous is not None:
          print(_describe_discarded_state(pm.workflow_id, previous))
        pm.delete_state(remove_lock=False)
        subagent_dispatch.cleanup_dispatch_dir(pm.resolved_path)

      passport = pm.load_passport()
      announced_start = False
      if passport:
        _check_same_lightflow(passport, workflow_proto.name, pm.workflow_id)
        if not passport.lightflow_name or not passport.lightflow_path:
          # Backfill for runs started before the manifest was recorded.
          passport.lightflow_name = workflow_proto.name
          passport.lightflow_path = os.path.abspath(workflow_path)
          pm.save_passport(passport)

        def _announce_start() -> None:
          nonlocal announced_start
          if not announced_start:
            print(
                f"Resuming execution of lightflow '{workflow_proto.name}'"
                f"{mc_note}..."
            )
            print(f"Passport: {pm.passport_file}")
            announced_start = True

        ingested = self._ingest_subagent_dispatches(
            runner,
            ordered_stages,
            passport,
            pm,
            on_before_ingest=_announce_start,
        )
        latest_status = {}
        latest_stamp_by_stage = {}
        for stamp in passport.stamps:
          latest_status[stamp.stage_name] = stamp.status
          latest_stamp_by_stage[stamp.stage_name] = stamp

        has_dispatched = any(
            engine.is_subagent_dispatch_stamp(st)
            for st in latest_stamp_by_stage.values()
        )
        if not has_dispatched and not ingested:
          ordered_set = set(ordered_stages)
          paused_stages = [
              stage_name
              for stage_name in ordered_stages
              if latest_status.get(stage_name) == schema.StampStatus.PAUSED
          ] + sorted(
              stage_name
              for stage_name, status in latest_status.items()
              if status == schema.StampStatus.PAUSED
              and stage_name not in ordered_set
          )
          if paused_stages:
            if len(paused_stages) == 1:
              raise LightflowAlreadyPausedError(
                  "Lightflow is paused at operator action"
                  f" '{paused_stages[0]}'. Please run 'resume'."
              )
            raise LightflowAlreadyPausedError(
                "Lightflow is paused at operator actions"
                f" {', '.join(paused_stages)}. Please run 'resume'."
            )

        if (
            not ingested
            and ordered_stages
            and all(
                latest_status.get(stage)
                in (
                    schema.StampStatus.COMPLETED,
                    schema.StampStatus.SKIPPED,
                )
                for stage in ordered_stages
            )
        ):
          raise LightflowAlreadyCompletedError(
              "Lightflow has already completed successfully. Use --force to"
              " restart."
          )

        rearmed = self._rearm_failed_stages(
            runner,
            ordered_stages,
            passport,
            operator=_current_operator(),
            skip_stages=set(ingested),
        )
        payload_updated = False
        if initial_payload:
          payload_dict = engine.payload_to_dict(passport.payload)
          runner.scrub_passport_stamps(passport, payload_dict)
          payload_dict.update(initial_payload)
          engine.set_payload(passport.payload, payload_dict)
          payload_updated = True
        if rearmed or payload_updated:
          pm.save_passport(passport)

      if not passport:
        passport = schema.Passport()
        passport.lightflow_name = workflow_proto.name
        passport.lightflow_path = os.path.abspath(workflow_path)
        if "operator" not in initial_payload:
          initial_payload["operator"] = _current_operator()

        engine.set_payload(passport.payload, initial_payload)
        pm.save_passport(passport)
        print(
            f"Starting execution of lightflow '{workflow_proto.name}'"
            f"{mc_note}..."
        )
        print(f"Passport: {pm.passport_file}")
      else:
        for interrupted_name in _interrupted_stages(
            ordered_stages, passport.stamps
        ):
          print(
              f"⚠️ Stage '{interrupted_name}' was interrupted mid-run and will"
              " be executed again; make sure it is idempotent."
          )
        if not announced_start:
          print(
              f"Resuming execution of lightflow '{workflow_proto.name}'"
              f"{mc_note}..."
          )
          print(f"Passport: {pm.passport_file}")
      self._execute_engine_loop(
          runner,
          ordered_stages,
          passport,
          pm,
          max_poll_wait_seconds=poll_wait_cap,
          max_concurrency=concurrency_override,
      )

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
      payload_file: Optional[str] = None,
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
      payload_file: Path to a JSON file with the payload.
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
        max_poll_wait_seconds=max_poll_wait_seconds,
        max_concurrency=max_concurrency,
    )
    pm = PassportManager(log_id)

    with pm.lock(exclusive=True, remove_if_uninitialized=True):
      passport = pm.load_passport()
      if not passport:
        raise LightflowStateNotFoundError(
            f"No execution state found for log ID '{log_id}'. Nothing to"
            " resume; use 'start' to begin a new run, or 'list' to"
            " find the right log ID."
        )
      workflow_path = _manifest_for_run(
          lightflow or workflow, passport, log_id, engine.resolve_lightflow_path
      )
      workflow_proto = engine.load_lightflow(workflow_path)
      _check_same_lightflow(passport, workflow_proto.name, pm.workflow_id)
      mc_note = _concurrency_note(workflow_proto, opts.concurrency_override)
      _record_manifest_path(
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
      )
      ctx.refresh_latest()

      stage_def = (
          next((s for s in workflow_proto.stages if s.name == stage), None)
          if stage is not None
          else None
      )
      if stage is not None and stage_def is None:
        stage_names = [s.name for s in workflow_proto.stages]
        close = difflib.get_close_matches(stage, stage_names, n=1, cutoff=0.6)
        hint = f" Did you mean '{close[0]}'?" if close else ""
        raise ValueError(
            f"Unknown stage '{stage}'.{hint} Stages in this lightflow:"
            f" {stage_names}."
        )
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

      stage_is_dispatched = (
          stage is not None
          and stage in ctx.latest_stamp_by_stage
          and engine.is_subagent_dispatch_stamp(
              ctx.latest_stamp_by_stage[stage]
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

      ingested_stages: list[str] = []
      if ctx.has_dispatched_subagents():
        runner, ordered_stages = self._compile_runner(ctx)
        resume_header = (
            f"Resuming execution of lightflow '{workflow_proto.name}'"
            f"{mc_note}..."
        )
        ingested_stages = self._ingest_subagent_dispatches(
            runner,
            ordered_stages,
            passport,
            pm,
            on_before_ingest=lambda: ctx.announce(resume_header),
        )
        if ingested_stages:
          ctx.refresh_latest()

      if (
          stage is not None
          and stage in ctx.latest_stamp_by_stage
          and effective_status_name(ctx.latest_stamp_by_stage[stage])
          == "REJECTED"
      ):
        self._reopen_rejected_gate(ctx, stage)

      if stage is None or (
          ctx.latest_status.get(stage) != schema.StampStatus.PAUSED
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
      )
      try:
        ctx.ordered_stages = runner.compile()
      except Exception as e:
        raise engine.EngineError(f"Compilation Error: {e}") from e
      ctx.runner = runner
    return ctx.runner, ctx.ordered_stages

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
      rearm_deps, reran = _collect_cascaded_dependents(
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
    runner.clear_stage_outputs(
        ctx.passport,
        [stage, *rearmed_deps] if runner.is_outputs_only_mode() else [stage],
        stage_order=ordered_stages,
    )

  def _rearm_yielded_polls_if_idle(
      self, ctx: _ResumeContext, *, save: bool
  ) -> None:
    """Re-arms yielded polls when no subagent dispatches remain open."""
    if ctx.has_dispatched_subagents():
      return
    _, ordered_stages = self._compile_runner(ctx)
    if (
        _rearm_yielded_polls(ordered_stages, ctx.passport, ctx.opts.actor)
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
    )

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
    if opts.resolution_given or opts.comment:
      raise ValueError(
          "'--resolution' and '--comment' apply only to operator_action"
          f" gates, not subagent_action stage '{stage}'."
      )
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
    self._ingest_subagent_dispatches(
        runner,
        ordered_stages,
        ctx.passport,
        ctx.pm,
        on_before_ingest=lambda: ctx.announce(header),
    )
    ctx.refresh_latest()
    if (
        stage in ctx.latest_stamp_by_stage
        and engine.is_subagent_dispatch_stamp(ctx.latest_stamp_by_stage[stage])
    ):
      did = getattr(ctx.latest_stamp_by_stage[stage], "dispatch_id", "") or ""
      d_dir = subagent_dispatch.dispatch_dir_for_run(
          ctx.pm.resolved_path, create_root=False
      )
      path_hint = ""
      if did:
        b_dir = subagent_dispatch.batch_dir_for_dispatch(d_dir, did)
        r_path = subagent_dispatch.result_path_for_stage(d_dir, did, stage)
        s_path = os.path.join(b_dir, f"run_{did}.py")
        path_hint = f" Expected receipt: {r_path} (runner script: {s_path})."
      raise ValueError(
          f"Subagent stage '{stage}' is awaiting a result.{path_hint}"
          f" Write result_{stage}.json and run 'resume', or pass"
          f" '--stage={stage} --payload=<JSON>' (or"
          f" '--stage={stage} --status=FAILED --error=<reason>')."
      )
    self._rearm_yielded_polls_if_idle(ctx, save=True)
    self._continue_after_stage(ctx, header)

  def _fail_subagent_stage_manually(
      self, ctx: _ResumeContext, stage: str
  ) -> None:
    """Commits a manual `--status=FAILED` report on a subagent stage."""
    runner, ordered_stages = self._compile_runner(ctx)
    manual_notifs: list[tuple[str, str]] = []
    runner.commit_subagent_result(
        stage,
        ctx.passport,
        status="FAILED",
        error=ctx.opts.error or f"Marked failed by {ctx.opts.actor}.",
        actor=ctx.opts.actor,
        pending_notifications=manual_notifs,
    )
    ctx.pm.save_passport(ctx.passport)
    for title, msg in manual_notifs:
      engine.send_notification(title, msg)
    self._ingest_subagent_dispatches(
        runner, ordered_stages, ctx.passport, ctx.pm
    )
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
    )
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
    manual_notifs: list[tuple[str, str]] = []
    runner.commit_subagent_result(
        stage,
        ctx.passport,
        status="COMPLETED",
        output=input_dict,
        actor=ctx.opts.actor,
        pending_notifications=manual_notifs,
    )
    ctx.pm.save_passport(ctx.passport)
    for title, msg in manual_notifs:
      engine.send_notification(title, msg)
    self._ingest_subagent_dispatches(
        runner, ordered_stages, ctx.passport, ctx.pm
    )
    ctx.refresh_latest()
    self._rearm_yielded_polls_if_idle(ctx, save=True)
    self._continue_after_stage(
        ctx,
        f"Resuming execution of lightflow after subagent stage '{stage}'"
        f"{ctx.mc_note}...",
    )

  def _reopen_rejected_gate(self, ctx: _ResumeContext, stage: str) -> None:
    """Re-opens a `REJECTED` gate in place if a decision is supplied."""
    opts = ctx.opts
    rejected_stamp = ctx.latest_stamp_by_stage.get(stage)
    if (
        rejected_stamp is None
        or effective_status_name(rejected_stamp) != "REJECTED"
    ):
      return
    decided = (
        bool(
            opts.effective_payload and opts.effective_payload not in ("{}", "")
        )
        or opts.resolution_given
        or bool(opts.comment)
    )
    if not decided:
      print(
          f"Re-opening rejected gate '{stage}' (no --payload/--resolution"
          " given, so it pauses there; pass them to decide in one call)."
      )
      return
    # Re-open in place so the caller's --resolution/--payload are applied now.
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
        reopened.resume_command = prior.resume_command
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
    input_dict: dict[str, Any] = {}
    if opts.effective_payload and opts.effective_payload not in ("{}", ""):
      input_dict = _parse_payload_arg(
          opts.effective_payload,
          context_label=f"Operator action stage '{stage}' resume payload",
          allow_outputs=False,
      )
    runner.scrub_passport_stamps(ctx.passport, payload_dict)
    runner.apply_gate_decision(
        payload_dict,
        stage,
        input_dict,
        approved=False,
        comment=opts.comment,
        operator=opts.operator,
        stage_order=ordered_stages,
    )
    engine.set_payload(ctx.passport.payload, payload_dict)

    failed_stamp = engine.add_stamp(
        ctx.passport, stage, schema.StampStatus.FAILED
    )
    reject_msg = f"{_REJECTED_PREFIX}{opts.actor}."
    if opts.comment:
      reject_msg += f" Reason: {opts.comment}"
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
        exclude_stages=runner.subagent_stage_names(),
    )
    runner.scrub_passport_stamps(ctx.passport, payload_dict)
    runner.apply_gate_decision(
        payload_dict,
        stage,
        input_dict,
        approved=True,
        comment=opts.comment,
        operator=opts.operator,
        stage_order=ordered_stages,
    )
    engine.set_payload(ctx.passport.payload, payload_dict)

    stamp = engine.add_stamp(ctx.passport, stage, schema.StampStatus.COMPLETED)
    stamp_msg = f"Resumed and approved by {opts.actor}."
    if opts.comment:
      stamp_msg += f" Note: {opts.comment}"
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
    if (
        paused
        and not dispatched
        and not ingested_stages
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
      raise LightflowAlreadyPausedError(
          f"{stage_note}Lightflow is paused at operator action(s)"
          f" {', '.join(paused)}. Answer with 'resume --stage={paused[0]}"
          " --resolution=APPROVE|REJECT'."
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
      raise LightflowAlreadyCompletedError(
          "Lightflow has already completed successfully. Use 'start --force'"
          " to restart."
      )

    extra_payload: dict[str, Any] = {}
    if opts.effective_payload and opts.effective_payload not in ("{}", ""):
      extra_payload = _parse_payload_arg(
          opts.effective_payload,
          context_label="Resume payload",
          allow_outputs=False,
      )
    non_yield_failed = [
        name
        for name in ordered_stages
        if name in ctx.latest_stamp_by_stage
        and ctx.latest_stamp_by_stage[name].status == schema.StampStatus.FAILED
        and not _latest_stamp_is_poll_yield(ctx.passport, name)
        and effective_status_name(ctx.latest_stamp_by_stage[name]) != "REJECTED"
    ]
    if (
        extra_payload
        and stage is None
        and dispatched
        and not ingested_stages
        and not non_yield_failed
    ):
      raise ValueError(
          "Lightflow has dispatched subagent stage(s)"
          f" ({', '.join(dispatched)}) awaiting results; pass"
          f" '--stage={dispatched[0]} --payload=...' to submit output for a"
          " stage instead of bare '--payload'."
      )

    rearmed = self._rearm_failed_stages(
        runner,
        ordered_stages,
        ctx.passport,
        stage,
        opts.cascade,
        opts.actor or opts.operator,
        skip_stages=set(ingested_stages or ()),
    )
    if rearmed or extra_payload:
      payload_dict = engine.payload_to_dict(ctx.passport.payload)
      if extra_payload:
        runner.scrub_passport_stamps(ctx.passport, payload_dict)
        payload_dict.update(extra_payload)
      payload_dict["operator"] = opts.operator
      engine.set_payload(ctx.passport.payload, payload_dict)
      ctx.pm.save_passport(ctx.passport)

    for interrupted_name in _interrupted_stages(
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
  ) -> list[str]:
    """Marks failed stages eligible to run again, preserving completed work.

    Prints one summary line naming the root stage(s) re-armed and, separately,
    the downstream stages (skipped or blocked because of them) that will run
    again as a consequence.

    Args:
      runner: Compiled engine, used to walk `run_after` edges.
      ordered_stages: Topologically ordered stage names.
      passport: Passport to stamp. Mutated in place; the caller saves it.
      stage: Specific failed stage to re-arm. Defaults to every root failure.
      cascade: Also re-arm stages downstream of the re-armed ones.
      operator: LDAP or agent ID recorded on the re-arm stamp.
      skip_stages: Optional set of failed stage names to leave un-rearmed (used
        when an agent receipt just failed in the same `resume` call).

    Returns:
      Every re-armed stage, in topological order.
    """
    latest_status = {}
    latest_stamp = {}
    for stamp in passport.stamps:
      latest_status[stamp.stage_name] = stamp.status
      latest_stamp[stamp.stage_name] = stamp

    failed_stages = sorted(
        name
        for name, status in latest_status.items()
        if status == schema.StampStatus.FAILED
    )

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
      targets = [stage]
    else:
      if not failed_stages:
        return []
      # Only root failures are re-armed implicitly: REJECTED gates need an
      # explicit --stage, and BLOCKED collateral whose upstream is still FAILED
      # is picked up below when cascade is True.
      blocked_by_failed_upstream = set()
      for failed_name in failed_stages:
        blocked_by_failed_upstream.update(
            runner.get_downstream_dependents(failed_name)
        )
      has_dispatched = any(
          engine.is_subagent_dispatch_stamp(st) for st in latest_stamp.values()
      )
      newly_failed = bool(
          skip_stages
          and any(
              s in latest_stamp
              and latest_stamp[s].status == schema.StampStatus.FAILED
              and not _latest_stamp_is_poll_yield(passport, s)
              for s in skip_stages
          )
      )
      targets = [
          name
          for name in failed_stages
          if (not skip_stages or name not in skip_stages)
          and effective_status_name(latest_stamp[name]) != "REJECTED"
          and not (
              (has_dispatched or newly_failed)
              and _latest_stamp_is_poll_yield(passport, name)
          )
          and (
              effective_status_name(latest_stamp[name]) != "BLOCKED"
              or name not in blocked_by_failed_upstream
          )
      ]

    # Separate non-yield root failures from live POLL_YIELD targets before
    # cascading so POLL_YIELD stages downstream of a retried failure (e.g. an
    # ALL_DONE poll on the failure path) receive REARMED and clear stale state.
    initial_polls = {
        s for s in targets if _latest_stamp_is_poll_yield(passport, s)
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
      cascaded_rearm, reran = _collect_cascaded_dependents(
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
      stamp.message = (
          f"Re-armed for retry by {operator} (previous status: {previous})."
      )

    rearmed = [s for s in ordered_stages if s in rearm]
    if rearmed:
      failed = [s for s in rearmed if s in failed_roots]
      to_clear = (
          [s for s in rearmed if s not in repolled]
          if runner.is_outputs_only_mode()
          else failed
      )
      runner.clear_stage_outputs(passport, to_clear, stage_order=ordered_stages)
      polls = [s for s in rearmed if s in repolled]
      downstream = [
          s for s in rearmed if s not in failed_roots and s not in repolled
      ]
      parts = []
      if failed:
        parts.append(f"Re-armed failed stage(s): {', '.join(failed)}")
      if polls:
        parts.append(f"Polling again: {', '.join(polls)}")
      line = "; ".join(parts)
      if downstream:
        line += f" (+{len(downstream)} downstream: {', '.join(downstream)})"
      print(line)
    return rearmed

  def status(
      self,
      lightflow: str = "",
      log_id: str = "",
      verbose: bool = False,
      *,
      workflow: Optional[str] = None,
  ) -> None:
    """Prints a compact run summary and signals the run's state.

    Args:
      lightflow: Path to the Lightflow manifest. Optional when the run was
        started by a version that records the manifest path in the Passport.
      log_id: Run identifier whose Passport to inspect.
      verbose: Also print the Passport payload, the full stamp log, and the
        Mermaid progress diagram.
      workflow: Deprecated alias for `lightflow`.

    Raises:
      LightflowStateNotFoundError: No state exists for `log_id` (exit 3).
      LightflowRunningError: Another process is executing the run (exit 4).
      LightflowAlreadyPausedError: The run is paused at a gate (exit 2).
      LightflowRunFailedError: A stage failed or a gate was rejected, or the
        run was interrupted with stages unfinished (exit 1).
      LightflowWaitingError: A polling stage yielded before its condition was
        met (exit 5).
      ValueError: `--lightflow` names a different lightflow than the run's.
    """
    if not log_id:
      raise ValueError("Missing required '--log_id' run identifier.")
    pm = PassportManager(log_id)
    passport, running = pm.read_snapshot()
    if not passport:
      if running:
        raise LightflowRunningError(
            f"Lightflow '{log_id}' is currently initializing in another"
            " process; check 'status' again shortly."
        )
      state_root = os.path.dirname(pm.resolved_path)
      where = (
          f"under {state_root}"
          if os.path.isdir(state_root)
          else f"under {state_root} (that directory does not exist)"
      )
      raise LightflowStateNotFoundError(
          f"No execution state found for log ID '{log_id}' {where}."
          " Check LIGHTFLOW_STATE_DIR, or run 'list'."
      )
    lightflow_path = _manifest_for_run(
        lightflow or workflow, passport, log_id, engine.resolve_lightflow_path
    )
    lightflow_proto = engine.load_lightflow(lightflow_path)
    _check_same_lightflow(passport, lightflow_proto.name, pm.workflow_id)
    explicit_path = bool(lightflow or workflow)
    recorded_path = passport.lightflow_path or ""
    if (
        not running
        and explicit_path
        and recorded_path
        and os.path.abspath(lightflow_path) != recorded_path
    ):
      # A read verb that writes: re-recording a moved manifest is the one
      # mutation `status` performs, and it does so under the run lock on a
      # fresh copy so a concurrent `resume` cannot be overwritten.
      try:
        with pm.lock(exclusive=True, remove_if_uninitialized=True):
          fresh = pm.load_passport()
          if fresh is not None:
            _record_manifest_path(
                pm, fresh, lightflow_path, lightflow_proto.name, explicit=True
            )
            passport = fresh
      except LightflowRunningError:
        running = True

    runner = engine.LightflowEngine(
        lightflow_proto, lightflow_path=lightflow_path, log_id=pm.workflow_id
    )
    compiled_ok = False
    try:
      ordered_stages = runner.compile()
      compiled_ok = True
    except Exception as e:  # pylint: disable=broad-exception-caught
      # `status` only needs an order; still show the run for a manifest that
      # was edited or broke after it started.
      print(
          f"⚠️ Manifest does not compile ({engine.summarise(str(e))});"
          " listing stages in manifest order.",
          file=sys.stderr,
      )
      ordered_stages = [s.name for s in lightflow_proto.stages]

    latest: dict[str, schema.Stamp] = {}
    for stamp in passport.stamps:
      latest[stamp.stage_name] = stamp

    # Effective status per stage. A rejected gate is stamped FAILED, and so is
    # every stage the engine never ran because an upstream stage failed; tell
    # those apart from stages whose own work failed (even ones that ran after a
    # failure, like ALL_DONE cleanups), which are the only ones needing a fix.
    stages_by_name = {s.name: s for s in lightflow_proto.stages}
    effective: dict[str, str] = {}
    for stage_name in ordered_stages:
      stamp = latest.get(stage_name)
      if stamp is None:
        effective[stage_name] = ""
        continue
      effective[stage_name] = effective_status_name(stamp)

    dispatched = [s for s in ordered_stages if effective[s] == "DISPATCHED"]
    paused = [s for s in ordered_stages if effective[s] == "PAUSED"]
    failed = [s for s in ordered_stages if effective[s] == "FAILED"]
    rejected = [s for s in ordered_stages if effective[s] == "REJECTED"]
    waiting = [s for s in ordered_stages if effective[s] == "WAITING"]
    unfinished = [
        s
        for s in ordered_stages
        if effective[s] not in ("COMPLETED", "SKIPPED")
    ]
    # Same precedence as the run footer: a decided failure outranks an open
    # gate, and an open gate outranks a polling yield.
    state = run_state(ordered_stages, passport.stamps, running=running)
    payload_dict = engine.payload_to_dict(passport.payload)
    secret_keys = lightflow_proto.secret_keys

    shown_id = pm.workflow_id
    if not os.path.isabs(os.path.expanduser(shown_id)):
      shown_id = shown_id.lower()
    print(f"Lightflow '{lightflow_proto.name}' (log ID: {shown_id}): {state}")
    print(f"Passport: {pm.passport_file}")
    for stage_name in ordered_stages:
      print(
          _format_stage_status_line(
              stage_name,
              effective[stage_name],
              latest.get(stage_name),
              payload_dict,
              secret_keys,
              running=running,
          )
      )

    if dispatched:
      _print_dispatched_subagents_status(
          lightflow_proto,
          runner,
          pm,
          passport,
          latest,
          dispatched,
          has_failures=bool(failed),
      )

    failed_subagents = [
        s_name
        for s_name in failed
        if s_name in stages_by_name
        and stages_by_name[s_name].HasField("subagent_action")
        and stages_by_name[s_name].subagent_action
    ]
    if failed_subagents:
      _print_failed_subagents_status(
          runner,
          pm,
          passport,
          stages_by_name,
          failed_subagents,
          include_env_note=not dispatched,
      )

    for stage_name in paused:
      stamp = latest[stage_name]
      action = stages_by_name[stage_name].operator_action
      json_schema = action.json_schema if action else ""
      print(f"\nPaused at operator action '{stage_name}':")
      if stamp.instructions:
        shown_instr = engine.redact_text(
            stamp.instructions, payload_dict, secret_keys
        )
        print(f"  Instructions: {shown_instr}")
      if json_schema:
        print(f"  Payload Schema: {json_schema}")
      if stamp.resume_command:
        print(f"  Resume with: {stamp.resume_command}")
        print(f"    {engine.resume_note(json_schema)}")

    for stage_name in waiting:
      stamp = latest[stage_name]
      if stamp.instructions:
        shown_instr = engine.redact_text(
            stamp.instructions, payload_dict, secret_keys
        )
        print(f"\nWaiting on polling stage '{stage_name}':")
        print(f"  Instructions: {shown_instr}")

    if running:
      for stage_name in ordered_stages:
        if effective[stage_name] == "PENDING":
          stamp = latest[stage_name]
          if stamp.instructions:
            shown_instr = engine.redact_text(
                stamp.instructions, payload_dict, secret_keys
            )
            print(f"\nPolling stage '{stage_name}' (in progress):")
            print(f"  Instructions: {shown_instr}")

    if (
        not running
        and state != "COMPLETED"
        and not dispatched
        and not failed_subagents
    ):
      env_line = _env_preservation_note()
      if env_line:
        print(f"\n{env_line}")

    if verbose:
      _print_verbose_status(
          lightflow_proto,
          passport,
          runner,
          ordered_stages,
          payload_dict,
          compiled_ok=compiled_ok,
      )

    rejected_payload_hint = ""
    if rejected and rejected[0] in stages_by_name:
      rej_stage = stages_by_name[rejected[0]]
      if rej_stage.HasField("operator_action") and rej_stage.operator_action:
        rejected_payload_hint = engine.payload_placeholder(
            rej_stage.operator_action.json_schema
        )
    _raise_for_run_state(
        state,
        paused,
        failed,
        rejected,
        unfinished,
        resume_hint=_continue_command(
            runner,
            pm.workflow_id,
            include_lightflow=not passport.lightflow_path,
        ),
        waiting=waiting,
        dispatched=dispatched,
        payload_hint=rejected_payload_hint,
        already_reported_dispatched=bool(dispatched),
    )

  def dry_run(
      self,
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
      max_concurrency: Optional override for the manifest's `max_concurrency`
        (1..64; sequential `max_concurrency: 1` manifests reject overrides > 1,
        while parallel manifests accept `--max_concurrency=1` for sequential
        debugging).

    Raises:
      LightflowRunFailedError: At least one stage would fail at runtime (the
        trace is printed first; exit 1).
      engine.EngineError: The manifest does not compile.
      ValueError: The manifest path does not exist or the payload is invalid.
    """
    dry_run_lib.run_dry_run(
        lightflow=lightflow,
        payload=payload,
        log_id=log_id,
        payload_file=payload_file,
        workflow=workflow,
        max_concurrency=max_concurrency,
    )

  def render(
      self,
      lightflow: str = "",
      *,
      workflow: Optional[str] = None,
  ) -> None:
    """Generates a Mermaid visual representation of the lightflow DAG."""
    resolved_lightflow = lightflow or workflow
    if not resolved_lightflow:
      raise ValueError("Missing required '--lightflow' manifest path.")
    workflow_path = engine.resolve_lightflow_path(resolved_lightflow)
    workflow_proto = engine.load_lightflow(workflow_path)
    print(generate_status_mermaid(workflow_proto))

  def visualize(
      self,
      lightflow: str = "",
      log_id: Optional[str] = None,
      output: Optional[str] = None,
      title: Optional[str] = None,
      *,
      out: Optional[str] = None,
      workflow: Optional[str] = None,
  ) -> str:
    """Generates an interactive Generative UI HTML visualizer for the lightflow."""
    resolved_lightflow = lightflow or workflow
    passport_proto = None
    if log_id:
      pm = PassportManager(log_id)
      passport_proto, _ = pm.read_snapshot()
      if passport_proto is not None:
        workflow_path = _manifest_for_run(
            resolved_lightflow,
            passport_proto,
            log_id,
            engine.resolve_lightflow_path,
        )
      elif not resolved_lightflow:
        raise LightflowStateNotFoundError(
            f"No workflow state found for log ID '{log_id}' in"
            f" {os.path.dirname(pm.resolved_path)} (cannot infer --lightflow)."
        )
      else:
        workflow_path = _require_manifest(
            resolved_lightflow, engine.resolve_lightflow_path
        )
    else:
      if not resolved_lightflow:
        raise ValueError("Missing required '--lightflow' manifest path.")
      workflow_path = _require_manifest(
          resolved_lightflow, engine.resolve_lightflow_path
      )
    workflow_proto = engine.load_lightflow(workflow_path)
    if passport_proto is not None:
      _check_same_lightflow(passport_proto, workflow_proto.name, log_id or "")

    html_content = visualizer.generate_visualizer_html(
        lightflow=workflow_proto,
        passport=passport_proto,
        title=title,
        standalone=True,
    )

    resolved_output = output or out
    if resolved_output:
      out_path = os.path.expanduser(resolved_output)
      os.makedirs(os.path.dirname(os.path.abspath(out_path)), exist_ok=True)
      with open(out_path, "w", encoding="utf-8") as f:
        f.write(html_content)
      return out_path

    return html_content

  def _send_status_notification(
      self,
      runner: engine.LightflowEngine,
      passport: schema.Passport,
      message: str,
      is_failed: bool = False,
  ) -> None:
    """Sends a concise status notification to the active conversation."""
    latest_stamp = {st.stage_name: st for st in passport.stamps}
    latest_status = {name: st.status for name, st in latest_stamp.items()}
    if is_failed:
      title = "Lightflow Failed"
    elif any(
        engine.is_subagent_dispatch_stamp(st) for st in latest_stamp.values()
    ):
      title = "Lightflow Dispatched"
    elif schema.StampStatus.PAUSED in latest_status.values():
      title = "Lightflow Suspended"
    elif all(
        latest_status.get(stage.name)
        in (
            schema.StampStatus.COMPLETED,
            schema.StampStatus.SKIPPED,
        )
        for stage in runner.lightflow.stages
    ):
      title = "Lightflow Completed"
    else:
      title = "Lightflow Status Update"

    engine.send_notification(title, message)

  def _handle_unexpected_failure(
      self,
      runner: engine.LightflowEngine,
      passport: schema.Passport,
      exc: Exception,
  ) -> None:
    """Notifies and logs an unexpected engine failure (already persisted)."""
    redacted_err = engine.redact_text(
        str(exc),
        engine.payload_to_dict(passport.payload),
        runner.workflow.secret_keys,
    )
    self._send_status_notification(
        runner,
        passport,
        f"Execution Failed: {redacted_err}",
        is_failed=True,
    )
    engine.safe_print(f"\nExecution Failed: {redacted_err}")

  def _ingest_subagent_dispatches(
      self,
      runner: engine.LightflowEngine,
      ordered_stages: list[str],
      passport: schema.Passport,
      pm: PassportManager,
      *,
      on_before_ingest: Optional[Callable[[], None]] = None,
  ) -> list[str]:
    """Ingests ready per-stage `result_<stage>.json` receipts in topo order."""
    latest_stamp = {st.stage_name: st for st in passport.stamps}
    stage_dids: dict[str, list[str]] = {}
    dids_to_stages: dict[str, list[str]] = {}
    for s_name in ordered_stages:
      st = latest_stamp.get(s_name)
      if st is None or not engine.is_subagent_dispatch_stamp(st):
        continue
      dids_for_stage: list[str] = []
      for hist in reversed(list(passport.stamps)):
        if hist.stage_name != s_name:
          continue
        if not engine.is_subagent_dispatch_stamp(hist):
          break
        did = getattr(hist, "dispatch_id", "") or ""
        if did and did not in dids_for_stage:
          dids_for_stage.append(did)
      if dids_for_stage:
        stage_dids[s_name] = dids_for_stage
        for did in dids_for_stage:
          dids_to_stages.setdefault(did, []).append(s_name)
    if not dids_to_stages:
      return []
    dispatch_dir = subagent_dispatch.dispatch_dir_for_run(
        pm.resolved_path, create_root=False
    )
    receipts_by_did: dict[
        str, dict[str, subagent_dispatch.SubagentDispatchReceipt]
    ] = {}
    for did, batch_stages in dids_to_stages.items():
      receipts_by_did[did] = subagent_dispatch.read_dispatch_receipts(
          dispatch_dir, did, batch_stages
      )
    ingested: list[str] = []
    for s_name in ordered_stages:
      if s_name not in stage_dids:
        continue
      receipt = None
      for did in stage_dids[s_name]:
        candidate = receipts_by_did.get(did, {}).get(s_name)
        if candidate is not None:
          receipt = candidate
          break
      if receipt is None:
        continue
      if not ingested and on_before_ingest is not None:
        on_before_ingest()
      stage_notifications: list[tuple[str, str]] = []
      runner.commit_subagent_result(
          s_name,
          passport,
          status=receipt.status,
          output=receipt.output,
          error=receipt.error,
          conversation_ids=receipt.conversation_ids,
          elapsed_seconds=receipt.elapsed_seconds,
          pending_notifications=stage_notifications,
      )
      pm.save_passport(passport)
      for title, msg in stage_notifications:
        engine.send_notification(title, msg)
      ingested.append(s_name)
    return ingested

  def _materialize_dispatched_bundle(
      self,
      runner: engine.LightflowEngine,
      passport: schema.Passport,
      pm: PassportManager,
      dispatched: list[str],
      *,
      max_concurrency: Optional[int],
      fail_immediately: bool = True,
  ) -> Optional[
      tuple[
          subagent_dispatch.SubagentDispatchBundle,
          list[subagent_dispatch.SubagentDispatchRequest],
          str,
          int,
      ]
  ]:
    """Writes or reuses one unified dispatch bundle for `dispatched` stages."""
    latest_stamp = {st.stage_name: st for st in passport.stamps}
    dids = sorted(
        {
            getattr(latest_stamp[s], "dispatch_id", "") or ""
            for s in dispatched
            if s in latest_stamp and getattr(latest_stamp[s], "dispatch_id", "")
        },
        key=lambda d: (subagent_dispatch.dispatch_sequence_number(d), d),
    )
    dispatch_dir = subagent_dispatch.dispatch_dir_for_run(pm.resolved_path)
    resume_cmd = _continue_command(
        runner,
        pm.workflow_id,
        include_lightflow=not passport.lightflow_path,
    )
    eff_mc = engine.effective_max_concurrency(runner.workflow, max_concurrency)

    bundle: Optional[subagent_dispatch.SubagentDispatchBundle] = None
    requests: list[subagent_dispatch.SubagentDispatchRequest] = []
    has_fresh_pending = any(
        runner.has_pending_subagent_request(s_name) for s_name in dispatched
    )
    if len(dids) == 1 and not has_fresh_pending:
      existing = subagent_dispatch.load_existing_bundle(
          dispatch_dir,
          dids[0],
          dispatched,
          max_concurrency=eff_mc,
          resume_command=resume_cmd,
      )
      if existing is not None:
        loaded_reqs = _requests_from_manifest(
            existing.manifest_path, dispatched
        )
        if loaded_reqs is not None:
          bundle = existing
          requests = loaded_reqs
          for s_name in dispatched:
            runner.consume_pending_subagent_request(s_name)

    if bundle is None:
      if len(dids) == 1 and not _bundle_exists_on_disk(dispatch_dir, dids[0]):
        dispatch_id = dids[0]
      elif dids and not _bundle_exists_on_disk(dispatch_dir, dids[-1]):
        dispatch_id = dids[-1]
      else:
        dispatch_id = subagent_dispatch.next_dispatch_id(passport)

      payload_dict = engine.payload_to_dict(passport.payload)
      prep_failures: list[str] = []
      for s_name in dispatched:
        req = runner.consume_pending_subagent_request(s_name)
        if req is None:
          try:
            req = runner.build_subagent_dispatch_request(s_name, payload_dict)
          except Exception as e:  # pylint: disable=broad-exception-caught
            err_text = engine.redact_text(
                f"Subagent action dispatch preparation failed: {e}",
                payload_dict,
                runner.workflow.secret_keys,
            )
            engine.add_stamp(
                passport,
                s_name,
                schema.StampStatus.FAILED,
                err_text,
            )
            prep_failures.append(f"{s_name}: {err_text}")
            continue
        requests.append(req)
      target_stages = [req.stage_name for req in requests]
      if target_stages:
        updated = False
        for s_name in target_stages:
          st = latest_stamp.get(s_name)
          if st is None or getattr(st, "dispatch_id", "") != dispatch_id:
            new_st = engine.add_stamp(
                passport,
                s_name,
                schema.StampStatus.PENDING,
                "Dispatched for isolated subagent execution"
                f" (dispatch_id={dispatch_id}).",
                reason=schema.Stamp.SUBAGENT_DISPATCH,
            )
            new_st.dispatch_id = dispatch_id
            updated = True
        if updated or prep_failures:
          pm.save_passport(passport)
        bundle = subagent_dispatch.write_dispatch_bundle(
            dispatch_dir,
            dispatch_id,
            runner.workflow.name,
            requests,
            max_concurrency=eff_mc,
            resume_command=resume_cmd,
            fresh_batch_dir=True,
        )
      elif prep_failures:
        pm.save_passport(passport)

      if prep_failures:
        if not fail_immediately:
          if bundle is None:
            return None
          return bundle, requests, resume_cmd, eff_mc
        headline = (
            "Lightflow failed while preparing subagent dispatch:"
            f" {'; '.join(prep_failures)}"
        )
        self._send_status_notification(
            runner, passport, headline, is_failed=True
        )
        print(f"\n{headline}")
        if bundle is not None:
          print(
              f"  Also dispatched subagent stage(s) [{bundle.dispatch_id}]:"
              f" {', '.join(bundle.stage_names)}"
          )
          print(f"  Dispatch manifest: {bundle.manifest_path}")
        raise LightflowRunFailedError(headline, already_reported=True)
    if bundle is None:
      return None
    return bundle, requests, resume_cmd, eff_mc

  def _raise_dispatched_handoff(
      self,
      runner: engine.LightflowEngine,
      passport: schema.Passport,
      bundle: subagent_dispatch.SubagentDispatchBundle,
      requests: list[subagent_dispatch.SubagentDispatchRequest],
      dispatched: list[str],
      *,
      paused: list[str],
      yielded: list[str],
      resume_cmd: str,
      eff_mc: int,
  ) -> None:
    """Prints the exit-6 subagent dispatch handoff and raises exit 6."""
    banner = subagent_dispatch.format_dispatch_handoff(
        runner.workflow.name,
        bundle,
        requests,
        resume_command=resume_cmd,
        max_concurrency=eff_mc,
    )
    if paused:
      banner += (
          f"\n\n⏸️ Also paused at operator gate(s): {', '.join(paused)}"
          " (resolve after subagent stage(s) finish, or via"
          f" {resume_cmd} --stage={paused[0]} --resolution=APPROVE|REJECT)."
      )
    if yielded:
      banner += (
          "\n\n⏳ Also waiting on external condition(s):"
          f" {', '.join(yielded)} (re-polled once dispatches finish)."
      )
    self._send_status_notification(
        runner,
        passport,
        f"Dispatched {len(dispatched)} subagent stage(s):"
        f" {', '.join(dispatched)}",
    )
    print(f"\n{banner}")
    raise LightflowSubagentDispatchedError(
        banner, already_reported=True, bundle=bundle
    )

  def _execute_engine_loop(
      self,
      runner: engine.LightflowEngine,
      ordered_stages: list[str],
      passport: schema.Passport,
      pm: PassportManager,
      *,
      max_poll_wait_seconds: Optional[int] = None,
      max_concurrency: Optional[int] = None,
  ) -> None:
    """Runs the DAG through `runner.execute` and surfaces the final outcome.

    A polling stage that yields is parked, not broken: everything downstream
    of it is left untouched (no blocked-collateral stamps) while independent
    branches keep running; `resume` re-polls it.

    Args:
      runner: Compiled engine for the manifest.
      ordered_stages: Topological stage order.
      passport: The run's Passport (persisted after every stage).
      pm: Its PassportManager.
      max_poll_wait_seconds: Optional per-stage polling wait cap in seconds.
      max_concurrency: Optional concurrency override; defaults to the manifest's
        `max_concurrency` (1).

    Raises:
      engine.OperatorActionSuspended: A gate paused the run (exit 2).
      LightflowWaitingError: Only polling yields remain (exit 5).
      LightflowRunFailedError: A stage failed or a gate was rejected (exit 1);
        the footer has already been printed (`already_reported`).
    """
    try:
      runner.execute(
          passport,
          save_callback=pm.save_passport,
          max_concurrency=max_concurrency,
          max_poll_wait_seconds=max_poll_wait_seconds,
      )
    except Exception as e:
      self._handle_unexpected_failure(runner, passport, e)
      raise

    latest_status = {}
    for stamp in passport.stamps:
      latest_status[stamp.stage_name] = stamp.status

    failed_stages = []
    for s_name in ordered_stages:
      if latest_status.get(s_name) == schema.StampStatus.FAILED:
        failed_stages.append(s_name)
    latest_stamp_by_stage = {
        stamp.stage_name: stamp for stamp in passport.stamps
    }

    # Open gates win over polling yields, but a genuine failure or rejection
    # wins over an open gate: the footer below then lists the gate too.
    dispatched = [
        s
        for s in ordered_stages
        if s in latest_stamp_by_stage
        and engine.is_subagent_dispatch_stamp(latest_stamp_by_stage[s])
    ]
    paused = [
        s
        for s in ordered_stages
        if latest_status.get(s) == schema.StampStatus.PAUSED
    ]
    kinds = {
        n: effective_status_name(latest_stamp_by_stage[n])
        for n in failed_stages
    }
    yielded = [n for n in failed_stages if kinds[n] == "WAITING"]
    rejected = [n for n in failed_stages if kinds[n] == "REJECTED"]
    blocked = [n for n in failed_stages if kinds[n] == "BLOCKED"]
    roots = [n for n in failed_stages if kinds[n] == "FAILED"]
    payload_dict = (
        engine.payload_to_dict(passport.payload)
        if paused or failed_stages or dispatched
        else {}
    )
    secret_keys = runner.workflow.secret_keys

    def _redact(text: str) -> str:
      return engine.redact_text(text, payload_dict, secret_keys)

    materialized: Optional[
        tuple[
            subagent_dispatch.SubagentDispatchBundle,
            list[subagent_dispatch.SubagentDispatchRequest],
            str,
            int,
        ]
    ] = None
    if dispatched:
      materialized = self._materialize_dispatched_bundle(
          runner,
          passport,
          pm,
          dispatched,
          max_concurrency=max_concurrency,
          fail_immediately=not (roots or rejected),
      )
      latest_stamp_by_stage = {
          stamp.stage_name: stamp for stamp in passport.stamps
      }
      latest_status = {
          stamp.stage_name: stamp.status for stamp in passport.stamps
      }
      dispatched = [
          s
          for s in ordered_stages
          if (st := latest_stamp_by_stage.get(s)) is not None
          and engine.is_subagent_dispatch_stamp(st)
      ]
      failed_stages = [
          s
          for s in ordered_stages
          if latest_status.get(s) == schema.StampStatus.FAILED
      ]
      kinds = {
          n: effective_status_name(latest_stamp_by_stage[n])
          for n in failed_stages
      }
      roots = [n for n in failed_stages if kinds[n] == "FAILED"]

    if materialized is not None and not (roots or rejected):
      bundle, requests, resume_cmd_disp, eff_mc = materialized
      self._raise_dispatched_handoff(
          runner,
          passport,
          bundle,
          requests,
          dispatched,
          paused=paused,
          yielded=yielded,
          resume_cmd=resume_cmd_disp,
          eff_mc=eff_mc,
      )

    if paused and not (roots or rejected):
      briefing = "\n\n".join(
          runner.gate_briefing(
              n,
              _redact(latest_stamp_by_stage[n].instructions),
              latest_stamp_by_stage[n].resume_command,
          )
          for n in paused
      )
      if yielded:
        briefing += (
            "\n\n⏳ Also waiting on external condition(s):"
            f" {', '.join(yielded)} (re-polled on resume)."
        )
      env_line = _env_preservation_note()
      env_suffix = f"\n\n{env_line}" if env_line else ""
      raise engine.OperatorActionSuspended(
          briefing + engine.GATE_FOOTER + env_suffix
      )

    if failed_stages:
      env_line = _env_preservation_note()

      def _msg(name: str) -> str:
        stamp = latest_stamp_by_stage.get(name)
        return (stamp.message or "") if stamp else ""

      resume_cmd = _continue_command(
          runner,
          pm.workflow_id,
          include_lightflow=not passport.lightflow_path,
      )

      # --- Parked on an external condition: not a failure.
      if yielded and not roots and not rejected:
        name = yielded[0]
        if len(yielded) > 1:
          names_str = ", ".join(f"'{n}'" for n in yielded)
          headline = (
              f"⏳ Lightflow is waiting: polling stages {names_str} yielded"
              " before their conditions were met."
          )
        else:
          m = _LAST_PROGRESS_RE.search(_msg(name))
          progress = f" Last progress: {_redact(m.group(1))}." if m else ""
          headline = (
              f"⏳ Lightflow is waiting: polling stage '{name}' yielded before"
              f" its condition was met.{progress}"
          )
        self._send_status_notification(runner, passport, headline)
        print(f"\n{headline}")
        for y_name in yielded:
          if len(yielded) > 1:
            ym = _LAST_PROGRESS_RE.search(_msg(y_name))
            if ym:
              print(f"Last progress ({y_name}): {_redact(ym.group(1))}")
          y_stamp = latest_stamp_by_stage.get(y_name)
          if y_stamp and y_stamp.instructions:
            label = (
                f"Instructions ({y_name}): "
                if len(yielded) > 1
                else "Instructions: "
            )
            print(f"{label}{_redact(y_stamp.instructions)}")
        print(
            "State is preserved. Once the external condition is satisfied,"
            f" continue with:\n  {resume_cmd}"
        )
        if env_line:
          print(env_line)
        raise LightflowWaitingError(headline, already_reported=True)

      # --- Operator said no: terminal unless deliberately re-opened.
      if rejected and not roots:
        gate = rejected[0]
        if len(rejected) > 1:
          headline = (
              "🛑 Lightflow stopped: operator gate(s)"
              f" {', '.join(rejected)} were rejected."
          )
        else:
          headline = (
              f"🛑 Lightflow stopped: operator gate '{gate}' was rejected"
              f" ({engine.summarise(_redact(_msg(gate)))})."
          )
        self._send_status_notification(
            runner, passport, headline, is_failed=True
        )
        print(f"\n{headline}")
        if yielded:
          print(f"⏳ Waiting on external condition: {', '.join(yielded)}")
        if dispatched and materialized is not None:
          disp_bundle = materialized[0]
          print(
              "🤖 Dispatched subagent stage(s) still pending"
              f" [{disp_bundle.dispatch_id}]: {', '.join(dispatched)}"
          )
          print(f"  Dispatch manifest: {disp_bundle.manifest_path}")
          print(
              "  (Run 'status' for full handoff, write atomic"
              " result_<stage>.json, or submit via --stage=<stage>"
              " --payload=@result.json.)"
          )
        if paused:
          print(
              f"⏸️ Open gate(s), still awaiting a decision: {', '.join(paused)}"
          )
        gate_stage = runner.get_stage(gate)
        placeholder = ""
        if (
            gate_stage
            and gate_stage.HasField("operator_action")
            and gate_stage.operator_action
        ):
          placeholder = engine.payload_placeholder(
              gate_stage.operator_action.json_schema
          )
        payload_suffix = f" {placeholder}" if placeholder else ""
        print(
            "Nothing to fix. To re-open the gate and decide again in one"
            f" call:\n  {resume_cmd} --stage={gate} --resolution=APPROVE"
            f"{payload_suffix}\n(or just"
            f" {resume_cmd} --stage={gate} to re-open it and pause there)."
        )
        if env_line:
          print(env_line)
        raise LightflowRunFailedError(headline, already_reported=True)

      # --- Root failure cleared with --cascade=false; downstream still blocked.
      if not roots:
        headline = (
            "Lightflow incomplete. Blocked downstream stage(s) (not re-armed):"
            f" {', '.join(blocked)}"
        )
        self._send_status_notification(
            runner, passport, headline, is_failed=True
        )
        print(f"\n{headline}")
        print(f"⛔ Blocked downstream (not run): {', '.join(blocked)}")
        print(
            "\nContinue with the remaining stage(s) (preserves completed"
            f" stages):\n  {resume_cmd}"
        )
        if env_line:
          print(env_line)
        raise LightflowRunFailedError(headline, already_reported=True)

      # --- Genuine failures: root causes first, collateral summarised.
      err_msg = (
          f"Lightflow failed. Root failure(s): {', '.join(roots or rejected)}"
      )
      self._send_status_notification(runner, passport, err_msg, is_failed=True)
      print(f"\n{err_msg}")
      print("❌ Root failure(s):")
      for s_name in roots:
        raw_msg = _msg(s_name)
        lines = _redact(raw_msg).splitlines()
        first = lines[0] if lines else ""
        rb_outcome = state_lib.rollback_outcome(raw_msg)
        if rb_outcome == "rolled_back":
          rolled = " · rolled back"
        elif rb_outcome == "skipped":
          rolled = " · rollback SKIPPED"
        else:
          rolled = ""
        print(f"  - {s_name}: {first}{rolled}")
        rb_fail = _ROLLBACK_FAILED_RE.search(raw_msg)
        if rb_fail:
          print(
              f"    ⚠️ rollback '{rb_fail.group(1)}' ALSO FAILED:"
              f" {engine.summarise(_redact(rb_fail.group(2)))} — side effects"
              " may be partially applied; verify by hand before resuming."
          )
      if rejected:
        print(f"🛑 Rejected gate(s): {', '.join(rejected)}")
      if yielded:
        print(f"⏳ Waiting on external condition: {', '.join(yielded)}")
      if blocked:
        print(f"⛔ Blocked downstream (not run): {', '.join(blocked)}")
      if dispatched and materialized is not None:
        disp_bundle = materialized[0]
        ingest_cmds = ", ".join(f"{resume_cmd} --stage={s}" for s in dispatched)
        print(
            "🤖 Dispatched subagent stage(s) still pending"
            f" [{disp_bundle.dispatch_id}]: {', '.join(dispatched)}"
        )
        print(f"  Dispatch manifest: {disp_bundle.manifest_path}")
        print(
            "  Ingest receipt(s) without re-running failed stage(s):"
            f" {ingest_cmds}"
        )
        print(
            "  (Run 'status' for full handoff, write atomic"
            " result_<stage>.json, or submit via --stage=<stage>"
            " --payload=@result.json. Bare 'resume' also re-arms failed"
            " stage(s).)"
        )
      if paused:
        print(
            f"⏸️ Open gate(s), still awaiting a decision: {', '.join(paused)}"
        )
      # A failure on an absent *top-level* key is usually a missing --payload
      # value rather than a code bug: say so, and put the key on the command.
      missing_seed_keys = _missing_top_level_keys_from_failures(
          {k: v.message for k, v in latest_stamp_by_stage.items()},
          roots,
      )
      if missing_seed_keys:
        seed = json.dumps({k: "<value>" for k in missing_seed_keys})
        resume_cmd += f" --payload='{seed}'"
        print(
            "\n💡 Stage(s) failed on top-level payload key(s)"
            f" {', '.join(missing_seed_keys)} that were never provided."
            " Supply them with --payload on resume (or fix the expression)."
        )
      failed_subagents = [
          s_name
          for s_name in roots
          if (st_proto := runner.get_stage(s_name)) is not None
          and st_proto.HasField("subagent_action")
          and st_proto.subagent_action
      ]
      if failed_subagents and not missing_seed_keys:
        stages_by_name = {s.name: s for s in runner.workflow.stages}
        mixed_roots = len(failed_subagents) < len(roots)
        _print_failed_subagents_status(
            runner,
            pm,
            passport,
            stages_by_name,
            failed_subagents,
            include_env_note=not mixed_roots,
        )
        if mixed_roots:
          print(
              "\nResume after fixing the root cause (preserves completed"
              f" stages):\n  {resume_cmd}"
          )
          if env_line:
            print(env_line)
      else:
        print(
            "\nResume after fixing the root cause (preserves completed"
            f" stages):\n  {resume_cmd}"
        )
        if env_line:
          print(env_line)
      raise LightflowRunFailedError(err_msg, already_reported=True)

    self._send_status_notification(
        runner, passport, "Lightflow completed successfully!"
    )
    print("\nLightflow completed successfully!")

  def cleanup(
      self,
      lightflow: str = "",
      log_id: str = "",
      *,
      workflow: Optional[str] = None,
  ) -> None:
    """Deletes the saved Passport state and lock file for a log ID.

    External workflow artifacts on disk are untouched.

    Args:
      lightflow: Unused; accepted so every subcommand shares the same flags.
      log_id: Run identifier whose state directory should be removed.
      workflow: Deprecated alias of `lightflow`; unused.
    """
    del lightflow, workflow
    if not log_id:
      raise ValueError(
          "Missing required '--log_id'. Usage: lightflow cleanup --log_id=<id>"
          " (see 'list' for saved runs)."
      )
    pm = PassportManager(log_id)
    try:
      with pm.lock(exclusive=True, remove_if_uninitialized=True):
        pm.delete_state(remove_lock=False)
        removed_dispatch = subagent_dispatch.cleanup_dispatch_dir(
            pm.resolved_path
        )
      dispatch_note = (
          " and its local subagent dispatch directory"
          if removed_dispatch
          else ""
      )
      print(
          f"Successfully cleaned up state for log ID: {log_id} (removed"
          f" {pm.resolved_path}{dispatch_note}; external workflow artifacts on"
          " disk are untouched)"
      )
    except LightflowRunningError as e:
      raise LightflowRunningError(
          f"Cannot clean up state for log ID '{log_id}' because the lightflow"
          " is currently running (exit 4). Wait for it, then retry."
      ) from e

  # Shadows the builtin inside the class body from here on, so any later
  # method annotated with `list[...]` would break at import: keep this last.
  def list(  # pylint: disable=redefined-builtin
      self,
      state_dir: str = "",
  ) -> None:
    """Lists every saved run under the state directory, newest first.

    Reads each `passport.json` under `$LIGHTFLOW_STATE_DIR` (or the default
    state root) and prints one line per run with its log ID, lightflow name,
    coarse state, last activity, and recorded manifest path, plus any orphan
    `.lock` files left behind by an interrupted `start`. Use `status` for the
    authoritative per-stage view of a run.

    Args:
      state_dir: Override the directory to scan.
    """
    runs, orphan_locks, root = collect_runs(state_dir)
    if not os.path.isdir(root):
      print(f"No runs found (state directory does not exist: {root})")
      return
    rows = [
        (
            r.last_activity,
            r.log_id,
            r.lightflow_name or "?",
            r.state,
            _format_age(r.last_activity),
            r.error or _manifest_cell(r.lightflow_path),
        )
        for r in runs
    ]
    if not rows and not orphan_locks:
      print(f"No runs found under {root}")
      return

    print(f"Runs under {root}:")
    id_w = max([len(r[1]) for r in rows] + [6])
    name_w = max([len(r[2]) for r in rows] + [9])
    print(
        f"  {'LOG_ID':<{id_w}}  {'LIGHTFLOW':<{name_w}}  {'STATE':<12} "
        f" {'LAST ACTIVITY':<14}  MANIFEST"
    )
    for _, log_id, name, state, age, manifest in rows:
      icon = _STATE_ICONS.get(state, "•")
      print(
          f"  {log_id:<{id_w}}  {name:<{name_w}}  {icon} {state:<10}  {age:<14}"
          f"  {manifest}"
      )
    for log_id in orphan_locks:
      print(
          f"  ⚠️ orphan lock for '{log_id}' (no state directory);"
          f" remove with 'cleanup --log_id={log_id}'"
      )
