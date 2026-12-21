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

"""Read-only run status, listing, program-drift auditing, and formatting."""

from __future__ import annotations

from collections.abc import Sequence
import json
import os
import re
import sys
from typing import Any, Optional, TYPE_CHECKING

# pylint: disable=g-import-not-at-top,g-bad-import-order
try:
  from . import dry_run as dry_run_lib
  from . import engine
  from . import schema
  from . import state as state_lib
  from . import subagent_dispatch
except ImportError:
  from lightflow import dry_run as dry_run_lib  # pyrefly: ignore[missing-import]
  from lightflow import engine  # pyrefly: ignore[missing-import]
  from lightflow import schema  # pyrefly: ignore[missing-import]
  from lightflow import state as state_lib  # pyrefly: ignore[missing-import]
  from lightflow import subagent_dispatch  # pyrefly: ignore[missing-import]
# pylint: enable=g-import-not-at-top,g-bad-import-order

# pylint: disable=protected-access
LightflowRunningError = state_lib.LightflowRunningError
LightflowStateNotFoundError = state_lib.LightflowStateNotFoundError
PassportManager = state_lib.PassportManager
_LAST_PROGRESS_RE = state_lib._LAST_PROGRESS_RE
_STAMP_ICONS = state_lib._STAMP_ICONS
_STATE_ICONS = state_lib._STATE_ICONS
_check_same_lightflow = state_lib._check_same_lightflow
_continue_command = state_lib._continue_command
_format_age = state_lib._format_age
_format_duration = state_lib._format_duration
_is_execution_pending_stamp = state_lib._is_execution_pending_stamp
_manifest_cell = state_lib._manifest_cell
_manifest_for_run = state_lib._manifest_for_run
_raise_for_run_state = state_lib._raise_for_run_state
_record_manifest_path = state_lib._record_manifest_path
_stamp_epoch = state_lib._stamp_epoch
collect_runs = state_lib.collect_runs
effective_status_name = state_lib.effective_status_name
generate_status_mermaid = dry_run_lib.generate_status_mermaid
run_state = state_lib.run_state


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


def _record_program_digests(
    runner: engine.LightflowEngine, passport: schema.Passport
) -> bool:
  """Records missing manifest/action SHA-256 digests without overwriting."""
  digests = runner.compute_program_digests(
      skip_keys=passport.program_digests.keys(),
      allow_sys_modules=False,
  )
  if not digests:
    return False
  added = False
  for key, digest in digests.items():
    if key not in passport.program_digests:
      passport.program_digests[key] = digest
      added = True
  return added


def _audit_program_drift(
    runner: engine.LightflowEngine,
    passport: schema.Passport,
    pm: PassportManager,
    *,
    gate_stage: Optional[str] = None,
    save: bool = True,
) -> bool:
  """Warns and stamps `PROGRAM_CHANGED` if manifest/actions changed on disk.

  Args:
    runner: Compiled engine used to compute current program digests.
    passport: Run Passport mutated in place.
    pm: Passport manager used when `save=True`.
    gate_stage: Optional paused gate stage name for the drift message.
    save: Whether to persist `passport` immediately upon mutation.

  Returns:
    True if `passport` was modified (legacy backfill or recorded drift).
  """
  current = runner.compute_program_digests(allow_sys_modules=False)
  recorded = dict(passport.program_digests)
  if not current and not recorded:
    return False
  if not recorded:
    passport.program_digests.update(current)
    if save:
      pm.save_passport(passport)
    return True
  changes = engine.diff_program_digests(recorded, current)
  if not changes:
    return False
  summary = engine.format_program_drift_summary(changes)
  where = (
      f"since gate '{gate_stage}' paused"
      if gate_stage
      else "since last checkpoint"
  )
  print(
      f"⚠️ Program changed {where}: {summary}. Recorded in passport audit log."
  )
  engine.add_stamp(
      passport,
      engine.PROGRAM_AUDIT_STAGE,
      schema.StampStatus.STATUS_UNSPECIFIED,
      f"Program source changed {where}: {summary}.",
      reason=schema.Stamp.PROGRAM_CHANGED,
  )
  passport.program_digests.clear()
  passport.program_digests.update(current)
  if save:
    pm.save_passport(passport)
  return True


def _print_declared_effects_banner(
    runner: engine.LightflowEngine, ordered_stages: list[str]
) -> None:
  """Prints a compact upfront summary of stage `effects` on fresh `start`."""
  lines = dry_run_lib._format_declared_effects_lines(
      runner, ordered_stages, include_kind=False
  )
  if not lines:
    return
  print("Declared effects:")
  for line in lines:
    print(line)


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
  if name in ("FAILED", "REJECTED", "PENDING", "SKIPPED", "WAITING", "REPAIR"):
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
    msg_text = stage_stamp.message or ""
    rep_match = re.search(r"\brepair \d+(?:/\d+)?", msg_text)
    parts: list[str] = []
    if rep_match:
      parts.append(rep_match.group(0))
    if did:
      parts.append(f"dispatch_id={did}")
    detail = f" ({', '.join(parts)})" if parts else ""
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
    latest_stamps: Optional[dict[str, Any]] = None,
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
  protected_failed = [
      s_name
      for s_name in failed_subagents
      if latest_stamps
      and engine.is_protected_path_failure_stamp(latest_stamps.get(s_name))
  ]
  submittable = [
      s_name for s_name in failed_subagents if s_name not in protected_failed
  ]
  prot_block = (
      "\n  ⚠️ Verify/restore modified protected_paths before re-dispatching."
      if protected_failed
      else ""
  )
  if len(submittable) == 1:
    submit_block = (
        "\n  Or submit output directly:"
        f" {resume_cmd} --stage={submittable[0]} --payload='<JSON>'"
    )
  elif submittable:
    submit_lines = [
        f"    {resume_cmd} --stage={s_name} --payload='<JSON>'"
        for s_name in submittable
    ]
    submit_block = "\n  Or submit output directly:\n" + "\n".join(submit_lines)
  else:
    submit_block = ""
  env_line = _env_preservation_note() if include_env_note else ""
  env_suffix = f"\n  {env_line}" if env_line else ""
  print(
      f"\nFailed subagent stage(s): {', '.join(failed_subagents)}\n"
      + "\n".join(schema_lines)
      + prot_block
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
    time_str = stamp.timestamp.ToJsonString()
    redacted_msg = engine.redact_text(stamp.message, payload_dict, secret_keys)
    if redacted_msg and "\n" in redacted_msg:
      redacted_msg = redacted_msg.replace("\n", "\n    ")
    msg = f": {redacted_msg}" if redacted_msg else ""
    if engine.is_program_changed_stamp(stamp):
      print(f"  [{time_str}] Program Changed{msg}")
      continue
    if engine.is_subagent_dispatch_stamp(stamp):
      status_name = "Dispatched"
    elif engine.is_subagent_repair_stamp(stamp):
      status_name = "Repair"
    else:
      status_name = schema.StampStatus.Name(stamp.status).title()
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


class StatusViewMixin:
  """Mixin providing `status` and `list` CLI inspection commands."""

  if TYPE_CHECKING:
    # pylint: disable=unused-argument,missing-function-docstring
    def _make_passport_manager(self, log_id: str) -> PassportManager:
      ...

    # pylint: enable=unused-argument,missing-function-docstring

  def status(
      self,
      lightflow: str = "",
      log_id: str = "",
      verbose: bool = False,
      *,
      workflow: Optional[str] = None,
  ) -> None:
    """Prints a compact run summary and signals the run's state.

    Also prints a read-only warning when recorded `program_digests` differ from
    the current manifest or action files on disk (for non-completed,
    non-running runs).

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
      LightflowRunFailedError: A stage failed, a gate was rejected, a subagent
        stage is queued for repair (`REPAIR`), or the run was interrupted with
        stages unfinished (exit 1).
      LightflowWaitingError: A polling stage yielded before its condition was
        met (exit 5).
      LightflowSubagentDispatchedError: Subagent stage(s) are dispatched
        externally (exit 6).
      ValueError: `--lightflow` names a different lightflow than the run's.
    """
    if not log_id:
      raise ValueError("Missing required '--log_id' run identifier.")
    pm = self._make_passport_manager(log_id)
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
      if engine.is_program_changed_stamp(stamp):
        continue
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
    repairing = [s for s in ordered_stages if effective[s] == "REPAIR"]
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
    if passport.program_digests and state not in ("COMPLETED", "RUNNING"):
      current_digests = runner.compute_program_digests(allow_sys_modules=False)
      drift = engine.diff_program_digests(
          dict(passport.program_digests), current_digests
      )
      if drift:
        print(
            "⚠️ Program changed on disk since last checkpoint:"
            f" {engine.format_program_drift_summary(drift)} (will be audited"
            " on resume)."
        )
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
          latest_stamps=latest,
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
      if stages_by_name[stage_name].post_condition:
        print(f"  Post-condition: {stages_by_name[stage_name].post_condition}")
      if stamp.resume_command:
        print(f"  Resume with: {stamp.resume_command}")
        print(f"    {engine.resume_note(json_schema)}")

    for stage_name in repairing:
      stamp = latest[stage_name]
      print(f"\nQueued for repair at subagent stage '{stage_name}':")
      if stamp.instructions:
        shown_instr = engine.redact_text(
            stamp.instructions, payload_dict, secret_keys
        )
        print(f"  Repair Feedback: {shown_instr}")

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
        and state == "PAUSED"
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
    footer_env_note = ""
    if (
        not running
        and state not in ("COMPLETED", "DISPATCHED", "PAUSED")
        and not dispatched
        and not failed_subagents
    ):
      footer_env_note = _env_preservation_note()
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
        repairing=repairing,
        payload_hint=rejected_payload_hint,
        already_reported_dispatched=bool(dispatched),
        env_note=footer_env_note,
    )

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
