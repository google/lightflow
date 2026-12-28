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

from collections.abc import Callable, Mapping, Sequence
import json
import os
import re
import sys
from typing import Any, Optional

# pylint: disable=g-import-not-at-top,g-bad-import-order
try:
  from . import engine
  from . import mermaid as mermaid_lib
  from . import schema
  from . import state as state_lib
  from . import subagent_dispatch
except ImportError:
  from lightflow import engine  # pyrefly: ignore[missing-import]
  from lightflow import mermaid as mermaid_lib  # pyrefly: ignore[missing-import]
  from lightflow import schema  # pyrefly: ignore[missing-import]
  from lightflow import state as state_lib  # pyrefly: ignore[missing-import]
  from lightflow import subagent_dispatch  # pyrefly: ignore[missing-import]
# pylint: enable=g-import-not-at-top,g-bad-import-order

LightflowRunningError = state_lib.LightflowRunningError
PassportManager = state_lib.PassportManager
collect_runs = state_lib.collect_runs
generate_status_mermaid = mermaid_lib.generate_status_mermaid
run_state = state_lib.run_state


def concurrency_note(workflow_proto: Any, override: Optional[int]) -> str:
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


def record_program_digests(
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


def audit_program_drift(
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


def print_declared_effects_banner(
    runner: engine.LightflowEngine,
    ordered_stages: list[str],
    *,
    redact_fn: Optional[Callable[[str], str]] = None,
) -> None:
  """Prints a compact upfront summary of stage `effects` on fresh `start`."""
  lines = state_lib.format_declared_effects_lines(
      runner, ordered_stages, include_kind=False
  )
  if not lines:
    return
  print("Declared effects:")
  for line in lines:
    print(redact_fn(line) if redact_fn is not None else line)


def _format_stage_status_line(
    stage_name: str,
    name: str,
    stage_stamp: Optional[schema.Stamp],
    payload_dict: dict[str, Any],
    secret_keys: Sequence[str],
    *,
    running: bool,
    extra_secret_values: Sequence[str] = (),
    is_loop_collector: bool = False,
) -> str:
  """Formats a single stage's compact status line for `status` output."""
  if not name or stage_stamp is None:
    return f"  ⬜ {stage_name}: not started"
  detail = ""
  if name == "COMPLETED" and is_loop_collector:
    outputs_ns = payload_dict.get(engine.STAGE_OUTPUTS_KEY)
    loop_out = (
        outputs_ns.get(stage_name) if isinstance(outputs_ns, dict) else None
    )
    if (
        isinstance(loop_out, dict)
        and isinstance(loop_out.get("iterations_run"), int)
        and isinstance(loop_out.get("max_iterations"), int)
        and not isinstance(loop_out.get("iterations_run"), bool)
        and not isinstance(loop_out.get("max_iterations"), bool)
    ):
      ir = loop_out["iterations_run"]
      mx = loop_out["max_iterations"]
      unit = "iteration" if mx == 1 else "iterations"
      converged_val = loop_out.get("converged")
      if isinstance(converged_val, bool) and converged_val:
        conv_label = "converged"
      elif ir == 0:
        conv_label = "none executed"
      else:
        conv_label = "max_iterations reached"
      detail = f" ({ir}/{mx} {unit}, {conv_label})"
  elif name in (
      "FAILED",
      "REJECTED",
      "PENDING",
      "SKIPPED",
      "WAITING",
      "REPAIR",
  ):
    message = engine.redact_text_multi(
        stage_stamp.message or "",
        (payload_dict,),
        secret_keys,
        extra_secret_values=extra_secret_values,
    )
    if name == "WAITING":
      # Lead with what the operator needs: the last progress seen.
      m = state_lib.LAST_PROGRESS_RE.search(message)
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
  if (
      not running
      and not detail
      and state_lib.is_execution_pending_stamp(stage_stamp)
  ):
    return (
        f"  ⚠️ {stage_name}: interrupted (was in flight when the process"
        " exited; will re-run on resume)"
    )
  icon = state_lib.STAMP_ICONS.get(name, "•")
  return f"  {icon} {stage_name}: {name.lower()}{detail}"


def _compute_collapsed_skipped_loop_stages(
    loop_meta: Any,
    ordered_stages: Sequence[str],
    effective: Mapping[str, str],
) -> tuple[set[str], dict[str, str]]:
  """Finds trailing all-SKIPPED or all-BLOCKED loop iterations to collapse."""
  hidden: set[str] = set()
  summary_at: dict[str, str] = {}
  if not isinstance(loop_meta, engine.LoopMetadata) or not loop_meta.has_loops:
    return hidden, summary_at
  order_index = {s: idx for idx, s in enumerate(ordered_stages)}
  for loop_name, spec in loop_meta.collectors.items():
    for target_status, icon, verb in (
        ("SKIPPED", "⏭️", "skipped"),
        ("BLOCKED", "⛔", "blocked"),
    ):
      trailing_iters: list[int] = []
      for k in range(spec.max_iterations, 0, -1):
        iter_stages = spec.stages_for_iteration(k)
        if iter_stages and all(
            effective.get(exp_name) == target_status for exp_name in iter_stages
        ):
          trailing_iters.append(k)
        else:
          break
      if not trailing_iters:
        continue
      trailing_iters.reverse()
      collapsed_stages: list[str] = []
      for k in trailing_iters:
        collapsed_stages.extend(spec.stages_for_iteration(k))
      present = [s for s in collapsed_stages if s in order_index]
      if not present:
        continue
      first_stage = min(present, key=lambda s: order_index[s])
      lo, hi = trailing_iters[0], trailing_iters[-1]
      n_stages = len(present)
      stage_word = "stage" if n_stages == 1 else "stages"
      if lo == hi:
        line = (
            f"  {icon} {loop_name}: iteration {lo} {verb}"
            f" ({n_stages} {stage_word})"
        )
      else:
        n_iters = len(trailing_iters)
        line = (
            f"  {icon} {loop_name}: iterations {lo}..{hi} {verb}"
            f" ({n_iters} iterations, {n_stages} {stage_word})"
        )
      hidden.update(present)
      summary_at[first_stage] = line
      break
  return hidden, summary_at


def _print_dispatched_subagents_status(
    lightflow_proto: schema.Lightflow,
    runner: engine.LightflowEngine,
    pm: PassportManager,
    passport: schema.Passport,
    latest: dict[str, schema.Stamp],
    dispatched: list[str],
    *,
    has_failures: bool = False,
    payload_dict: Optional[dict[str, Any]] = None,
) -> tuple[
    str,
    dict[str, tuple[str, str]],
    str,
    Optional[tuple[str, str, bool]],
]:
  """Prints handoff hints for currently `DISPATCHED` subagent stages."""
  dispatch_dir = subagent_dispatch.dispatch_dir_for_run(
      pm.resolved_path, create_root=False
  )
  mismatch_info = subagent_dispatch.dispatch_root_mismatch(
      pm.resolved_path, warn_corrupt=False
  )
  resume_cmd = state_lib.continue_command(
      runner,
      pm.workflow_id,
      include_lightflow=not passport.lightflow_path,
  )
  resolved_payload = (
      payload_dict
      if payload_dict is not None
      else engine.payload_to_dict(passport.payload)
  )
  explicit_sd = bool(getattr(runner, "cli_state_dir", None))
  by_did: dict[str, list[str]] = {}
  for s_name in dispatched:
    did = getattr(latest[s_name], "dispatch_id", "") or "unknown"
    by_did.setdefault(did, []).append(s_name)
  primary_did = ""
  all_receipt_statuses: dict[str, tuple[str, str]] = {}
  for did, s_names in by_did.items():
    if did != "unknown":
      primary_did = did
    ready_all: list[str] = []
    receipt_statuses: dict[str, tuple[str, str]] = {}
    for s_name in s_names:
      seen_dids = engine.trailing_dispatch_ids(passport.stamps, s_name)
      found = subagent_dispatch.find_latest_receipt_detail(
          dispatch_dir, seen_dids, s_name
      )
      if found is not None:
        _, rec_status, rec_detail, rec_output = found
        ready_all.append(s_name)
        if rec_detail:
          rec_detail = engine.summarise(
              runner.redact_text(
                  rec_detail,
                  resolved_payload,
                  stage_outputs=(rec_output,) if rec_output is not None else (),
              )
          )
        receipt_statuses[s_name] = (rec_status, rec_detail)
        all_receipt_statuses[s_name] = (rec_status, rec_detail)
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
            receipt_statuses=receipt_statuses,
            explicit_state_dir=explicit_sd,
            mismatch_info=mismatch_info,
            state_dir=pm.resolved_path,
        )
    )
    if has_failures:
      ingest_cmds = ", ".join(f"{resume_cmd} --stage={s}" for s in s_names)
      print(
          "  Note: bare 'resume' also re-arms failed stage(s). To ingest"
          f" receipt(s) without re-running failed stage(s): {ingest_cmds}"
      )
  return primary_did, all_receipt_statuses, dispatch_dir, mismatch_info


def _format_indented_instruction(
    runner: engine.LightflowEngine,
    text: str,
    payload_dict: dict[str, Any],
) -> str:
  """Redacts and indents multi-line stamp instructions for `status` output."""
  return (
      runner.redact_text(text, payload_dict)
      .replace("\r\n", "\n")
      .replace("\n", "\n    ")
  )


def workflow_has_subagent_stages(workflow: Any) -> bool:
  """Returns True when `workflow` declares any `subagent_action` stage."""
  stages = getattr(workflow, "stages", None) or ()
  for st in stages:
    if engine.is_subagent_stage(st):
      return True
    if st.HasField("repeat_until") and st.repeat_until:
      if any(
          engine.is_subagent_stage(inner) for inner in st.repeat_until.stages
      ):
        return True
  return False


def env_preservation_note(
    *,
    explicit_state_dir: bool = False,
    include_dispatch_dir: bool = True,
    state_dir: str = "",
) -> str:
  """Returns a one-line reminder to keep custom Lightflow env vars set."""
  env_note = subagent_dispatch.active_env_note(
      explicit_state_dir=explicit_state_dir,
      include_dispatch_dir=include_dispatch_dir,
      state_dir=state_dir,
  )
  if not env_note:
    return ""
  return f"Note: {env_note} when running the resume command above."


def print_failed_subagents_status(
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
  resume_cmd = state_lib.continue_command(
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
  payload_hint = (
      "@result.json" if engine.cel_lite.is_windows_shell() else "'<JSON>'"
  )
  if len(submittable) == 1:
    stage_flag = engine.payload_lib.format_cli_flag("--stage", submittable[0])
    submit_block = (
        "\n  Or submit output directly:"
        f" {resume_cmd} {stage_flag} --payload={payload_hint}"
    )
  elif submittable:
    submit_lines = [
        f"    {resume_cmd}"
        f" {engine.payload_lib.format_cli_flag('--stage', s_name)}"
        f" --payload={payload_hint}"
        for s_name in submittable
    ]
    submit_block = "\n  Or submit output directly:\n" + "\n".join(submit_lines)
  else:
    submit_block = ""
  env_line = ""
  if include_env_note:
    env_line = env_preservation_note(
        explicit_state_dir=bool(getattr(runner, "cli_state_dir", None)),
        state_dir=pm.resolved_path,
    )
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
    extra_secret_values: Sequence[str] = (),
) -> None:
  """Prints verbose payload, provenance, stamp log, and Mermaid graph."""
  secret_keys = lightflow_proto.secret_keys
  print("\nPASSPORT PAYLOAD (JSON):")
  print(
      json.dumps(
          engine.redact_payload(
              payload_dict,
              secret_keys,
              extra_secret_values=extra_secret_values,
          ),
          indent=2,
          default=str,
      )
  )

  if not (compiled_ok and runner.is_outputs_only_mode()):
    provenance = engine.top_level_key_provenance(
        payload_dict,
        stage_order=ordered_stages,
        exclude_stages=runner.outputs_only_stage_names(),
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
    redacted_msg = engine.redact_text_multi(
        stamp.message,
        (payload_dict,),
        secret_keys,
        extra_secret_values=extra_secret_values,
    )
    if redacted_msg and "\n" in redacted_msg:
      redacted_msg = redacted_msg.replace("\n", "\n    ")
    if engine.is_program_changed_stamp(stamp):
      msg = f": {redacted_msg}" if redacted_msg else ""
      print(f"  [{time_str}] Program Changed{msg}")
      continue
    if engine.is_subagent_dispatch_stamp(stamp):
      status_name = "Dispatched"
    elif engine.is_subagent_repair_stamp(stamp):
      status_name = "Repair"
    else:
      status_name = schema.StampStatus.Name(stamp.status).title()
    display_msg = redacted_msg.removeprefix(f"{status_name}: ")
    msg = f": {display_msg}" if display_msg else ""
    # Elapsed time from the stage's most recent PENDING stamp to this
    # terminal stamp, so slow stages stand out in the audit log.
    took = ""
    epoch = state_lib.stamp_epoch(stamp)
    if stamp.status == schema.StampStatus.PENDING:
      if state_lib.is_execution_pending_stamp(
          stamp
      ) or engine.is_subagent_dispatch_stamp(stamp):
        pending_since[stamp.stage_name] = epoch
      else:
        pending_since.pop(stamp.stage_name, None)
    elif stamp.stage_name in pending_since and epoch:
      started = pending_since.pop(stamp.stage_name)
      if started:
        took = f" (took {state_lib.format_duration(epoch - started)})"
    print(
        f"  [{time_str}] Stage '{stamp.stage_name}' -> {status_name}{msg}{took}"
    )

  print("\nLIGHTFLOW STATUS DIAGRAM:")
  print(
      generate_status_mermaid(
          lightflow_proto,
          passport,
          loop_metadata=runner.loop_metadata if compiled_ok else None,
          expand=compiled_ok,
          redact_fn=lambda text: engine.redact_text_multi(
              text,
              (payload_dict,),
              secret_keys,
              extra_secret_values=extra_secret_values,
          ),
      )
  )


def _refresh_moved_manifest_path(
    pm: PassportManager,
    passport: schema.Passport,
    lightflow_path: str,
    lightflow_name: str,
) -> tuple[schema.Passport, bool]:
  """Re-records a moved manifest while idle; returns (passport, running)."""
  try:
    with pm.lock(exclusive=True, remove_if_uninitialized=True):
      fresh = pm.load_passport()
      if fresh is not None:
        state_lib.record_manifest_path(
            pm, fresh, lightflow_path, lightflow_name, explicit=True
        )
        return fresh, False
  except LightflowRunningError:
    return passport, True
  return passport, False


def print_paused_gates_status(
    runner: engine.LightflowEngine,
    stages_by_name: Mapping[str, schema.Stage],
    latest: Mapping[str, schema.Stamp],
    paused: Sequence[str],
    payload_dict: dict[str, Any],
    *,
    norm_state_dir: Optional[str],
    loop_compat_error: Optional[str],
) -> None:
  """Prints operator gate instructions, schemas, and resume commands."""
  for stage_name in paused:
    stamp = latest[stage_name]
    paused_stage = stages_by_name.get(stage_name)
    if paused_stage is not None and paused_stage.HasField("operator_action"):
      action = paused_stage.operator_action
    else:
      action = None
    json_schema = action.json_schema if action else ""
    print(f"\nPaused at operator action '{stage_name}':")
    if stamp.instructions:
      shown_instr = _format_indented_instruction(
          runner, stamp.instructions, payload_dict
      )
      print(f"  Instructions: {shown_instr}")
    if json_schema:
      print(f"  Payload Schema: {json_schema}")
    if paused_stage is not None and paused_stage.post_condition:
      shown_pc = runner.redact_text(paused_stage.post_condition, payload_dict)
      print(f"  Post-condition: {shown_pc}")
    if stamp.resume_command and not loop_compat_error:
      shown_resume = state_lib.resume_cmd_with_state_dir(
          stamp.resume_command, norm_state_dir
      )
      print(f"  Resume with: {shown_resume}")
      print(f"    {engine.resume_note(json_schema)}")


def _print_active_stage_instructions(
    runner: engine.LightflowEngine,
    ordered_stages: Sequence[str],
    effective: Mapping[str, str],
    latest: Mapping[str, schema.Stamp],
    repairing: Sequence[str],
    waiting: Sequence[str],
    payload_dict: dict[str, Any],
    *,
    running: bool,
) -> None:
  """Prints repair feedback, waiting guidance, and active polling notes."""
  for stage_name in repairing:
    stamp = latest[stage_name]
    print(f"\nQueued for repair at subagent stage '{stage_name}':")
    if stamp.instructions:
      shown_instr = _format_indented_instruction(
          runner, stamp.instructions, payload_dict
      )
      print(f"  Repair Feedback: {shown_instr}")

  for stage_name in waiting:
    stamp = latest[stage_name]
    if stamp.instructions:
      shown_instr = _format_indented_instruction(
          runner, stamp.instructions, payload_dict
      )
      print(f"\nWaiting on polling stage '{stage_name}':")
      print(f"  Instructions: {shown_instr}")

  if running:
    for stage_name in ordered_stages:
      if effective[stage_name] == "PENDING":
        stamp = latest[stage_name]
        if stamp.instructions:
          shown_instr = _format_indented_instruction(
              runner, stamp.instructions, payload_dict
          )
          print(f"\nPolling stage '{stage_name}' (in progress):")
          print(f"  Instructions: {shown_instr}")


class StatusViewMixin(state_lib.CLIRunnerHost):
  """Mixin providing `status` and `list` CLI inspection commands."""

  def status(
      self,
      lightflow: str = "",
      log_id: str = "",
      verbose: bool = False,
      *,
      state_dir: Optional[str] = None,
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
      state_dir: Explicit state root directory (overrides `$LIGHTFLOW_STATE_DIR`
        and embeds `--state_dir=...` in printed resume commands).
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
    norm_state_dir = state_lib.validate_log_id_with_state_dir(log_id, state_dir)
    pm = self._make_passport_manager(log_id, state_dir=norm_state_dir)
    passport, running = pm.read_snapshot()
    if not passport:
      if running:
        init_msg = (
            f"Lightflow '{log_id}' is currently initializing in another"
            " process; check 'status' again shortly."
        )
        self._last_json_result = {
            "lightflow": None,
            "log_id": pm.workflow_id,
            "state_dir": norm_state_dir,
            "state": "RUNNING",
            "error": init_msg,
        }
        raise LightflowRunningError(init_msg)
      self._last_json_result, err = state_lib.build_not_found_error(
          pm, log_id, norm_state_dir, context="status"
      )
      raise err
    lightflow_path = state_lib.manifest_for_run(
        lightflow or workflow, passport, log_id, engine.resolve_lightflow_path
    )
    lightflow_proto = engine.load_lightflow(lightflow_path)
    state_lib.check_same_lightflow(
        passport, lightflow_proto.name, pm.workflow_id
    )
    explicit_path = bool(lightflow or workflow)
    recorded_path = passport.lightflow_path or ""
    runner = engine.LightflowEngine(
        lightflow_proto, lightflow_path=lightflow_path, log_id=pm.workflow_id
    )
    runner.cli_state_dir = norm_state_dir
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
    loop_compat_error: Optional[str] = None
    if compiled_ok:
      try:
        engine.check_loop_manifest_compatibility(runner.loop_metadata, passport)
      except engine.EngineError as oe:
        loop_compat_error = str(oe)
        print(f"⚠️ {loop_compat_error}", file=sys.stderr)
    if (
        not running
        and explicit_path
        and recorded_path
        and compiled_ok
        and loop_compat_error is None
        and os.path.abspath(lightflow_path) != recorded_path
    ):
      # Only persist a moved manifest path once compile and loop-compatibility
      # succeed so probing an invalid or incompatible manifest stays read-only.
      passport, running = _refresh_moved_manifest_path(
          pm, passport, lightflow_path, lightflow_proto.name
      )

    latest = engine.latest_stamps_by_stage(passport.stamps)

    # Effective status per stage. A rejected gate is stamped FAILED, and so is
    # every stage the engine never ran because an upstream stage failed; tell
    # those apart from stages whose own work failed (even ones that ran after a
    # failure, like ALL_DONE cleanups), which are the only ones needing a fix.
    if compiled_ok and isinstance(runner.lightflow, schema.Lightflow):
      active_workflow = runner.lightflow
    else:
      active_workflow = lightflow_proto
    stages_by_name = {s.name: s for s in active_workflow.stages}
    part = state_lib.partition_stages_by_status(ordered_stages, latest)
    effective = part.effective
    dispatched = part.dispatched
    repairing = part.repairing
    paused = part.paused
    failed = part.failed
    rejected = part.rejected
    waiting = part.waiting
    unfinished = part.unfinished
    # Same precedence as the run footer: a decided failure outranks an open
    # gate, and an open gate outranks a polling yield.
    state = run_state(ordered_stages, passport.stamps, running=running)
    payload_dict = engine.payload_to_dict(passport.payload)
    secret_keys = active_workflow.secret_keys
    raw_static = getattr(runner, "_static_secret_values", None)
    if isinstance(raw_static, (list, tuple)):
      static_secrets = raw_static
    else:
      static_secrets = engine.collect_static_secret_values(
          active_workflow.stages, secret_keys
      )

    shown_id = pm.workflow_id
    if not os.path.isabs(os.path.expanduser(shown_id)):
      shown_id = shown_id.lower()
    display_state = "INCOMPATIBLE" if loop_compat_error else state
    print(
        f"Lightflow '{lightflow_proto.name}' (log ID: {shown_id}):"
        f" {display_state}"
    )
    print(f"Passport: {pm.passport_file}")
    if (
        passport.program_digests
        and state not in ("COMPLETED", "RUNNING")
        and not loop_compat_error
    ):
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
    loop_meta = getattr(runner, "loop_metadata", None) if compiled_ok else None
    if not verbose:
      skip_hidden, skip_summary_at = _compute_collapsed_skipped_loop_stages(
          loop_meta, ordered_stages, effective
      )
    else:
      skip_hidden, skip_summary_at = set(), {}
    for stage_name in ordered_stages:
      if stage_name in skip_summary_at:
        print(skip_summary_at[stage_name])
        continue
      if stage_name in skip_hidden:
        continue
      is_collector = isinstance(
          loop_meta, engine.LoopMetadata
      ) and loop_meta.is_collector(stage_name)
      print(
          _format_stage_status_line(
              stage_name,
              effective[stage_name],
              latest.get(stage_name),
              payload_dict,
              secret_keys,
              running=running,
              extra_secret_values=static_secrets,
              is_loop_collector=is_collector,
          )
      )

    dispatched_did = ""
    dispatched_receipt_statuses: dict[str, tuple[str, str]] = {}
    dispatch_dir = ""
    dispatch_mismatch_info: Optional[tuple[str, str, bool]] = None
    if dispatched:
      (
          dispatched_did,
          dispatched_receipt_statuses,
          dispatch_dir,
          dispatch_mismatch_info,
      ) = _print_dispatched_subagents_status(
          active_workflow,
          runner,
          pm,
          passport,
          latest,
          dispatched,
          has_failures=bool(failed),
          payload_dict=payload_dict,
      )

    failed_subagents = [
        s_name
        for s_name in failed
        if s_name in stages_by_name
        and stages_by_name[s_name].HasField("subagent_action")
        and stages_by_name[s_name].subagent_action
    ]
    if failed_subagents:
      print_failed_subagents_status(
          runner,
          pm,
          passport,
          stages_by_name,
          failed_subagents,
          include_env_note=not dispatched,
          latest_stamps=latest,
      )

    print_paused_gates_status(
        runner,
        stages_by_name,
        latest,
        paused,
        payload_dict,
        norm_state_dir=norm_state_dir,
        loop_compat_error=loop_compat_error,
    )
    _print_active_stage_instructions(
        runner,
        ordered_stages,
        effective,
        latest,
        repairing,
        waiting,
        payload_dict,
        running=running,
    )

    has_subagents = workflow_has_subagent_stages(active_workflow)
    if (
        not running
        and state == "PAUSED"
        and not dispatched
        and not failed_subagents
        and not loop_compat_error
    ):
      env_line = env_preservation_note(
          explicit_state_dir=bool(norm_state_dir),
          include_dispatch_dir=has_subagents,
          state_dir=pm.resolved_path,
      )
      if env_line:
        print(f"\n{env_line}")

    if verbose:
      _print_verbose_status(
          active_workflow,
          passport,
          runner,
          ordered_stages,
          payload_dict,
          compiled_ok=compiled_ok,
          extra_secret_values=static_secrets,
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
      footer_env_note = env_preservation_note(
          explicit_state_dir=bool(norm_state_dir),
          include_dispatch_dir=has_subagents,
          state_dir=pm.resolved_path,
      )
    resume_hint = state_lib.continue_command(
        runner,
        pm.workflow_id,
        include_lightflow=not passport.lightflow_path,
    )
    json_env_note = ""
    if not running and state != "COMPLETED" and not loop_compat_error:
      json_env_note = env_preservation_note(
          explicit_state_dir=bool(norm_state_dir),
          include_dispatch_dir=has_subagents and dispatch_mismatch_info is None,
          state_dir=pm.resolved_path,
      )
    self._last_json_result = state_lib.build_run_json_result(
        lightflow_name=lightflow_proto.name,
        log_id=shown_id,
        passport_path=pm.passport_file,
        state=display_state,
        ordered_stages=ordered_stages,
        effective=effective,
        latest=latest,
        stages_by_name=stages_by_name,
        payload_dict=payload_dict,
        secret_keys=secret_keys,
        static_secret_values=static_secrets,
        resume_command=(
            resume_hint
            if state != "COMPLETED" and not loop_compat_error
            else ""
        ),
        env_note=json_env_note,
        cli_state_dir=norm_state_dir,
        dispatched=dispatched,
        dispatched_id=dispatched_did,
        dispatch_dir=dispatch_dir,
        dispatch_mismatch_info=dispatch_mismatch_info,
        receipt_statuses=dispatched_receipt_statuses,
        paused=paused,
        failed=failed,
        rejected=rejected,
        waiting=waiting,
        repairing=repairing,
        verbose=verbose,
        passport=passport,
        error=loop_compat_error or "",
    )
    if loop_compat_error:
      for gate_entry in self._last_json_result.get("paused_gates") or ():
        gate_entry["resume_command"] = None
      raise state_lib.LightflowRunFailedError(
          loop_compat_error, already_reported=True
      )
    state_lib.raise_for_run_state(
        state,
        paused,
        failed,
        rejected,
        unfinished,
        resume_hint=resume_hint,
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
    list_result = {
        "state": "OK",
        "state_root": root,
        "state_dir": state_lib.normalize_state_dir(state_dir),
        "runs": [
            {
                "log_id": r.log_id,
                "lightflow": r.lightflow_name or None,
                "state": r.state,
                "last_activity": r.last_activity,
                "lightflow_path": r.lightflow_path or None,
                "error": r.error or None,
            }
            for r in runs
        ],
        "orphan_locks": list(orphan_locks),
    }
    if not os.path.isdir(root):
      print(f"No runs found (state directory does not exist: {root})")
      self._last_json_result = list_result
      return
    rows = [
        (
            r.last_activity,
            r.log_id,
            r.lightflow_name or "?",
            r.state,
            state_lib.format_age(r.last_activity),
            r.error or state_lib.manifest_cell(r.lightflow_path),
        )
        for r in runs
    ]
    if not rows and not orphan_locks:
      print(f"No runs found under {root}")
      self._last_json_result = list_result
      return

    print(f"Runs under {root}:")
    id_w = max([len(r[1]) for r in rows] + [6])
    name_w = max([len(r[2]) for r in rows] + [9])
    print(
        f"  {'LOG_ID':<{id_w}}  {'LIGHTFLOW':<{name_w}}  {'STATE':<12} "
        f" {'LAST ACTIVITY':<14}  MANIFEST"
    )
    for _, log_id, name, state, age, manifest in rows:
      icon = state_lib.STATE_ICONS.get(state, "•")
      print(
          f"  {log_id:<{id_w}}  {name:<{name_w}}  {icon} {state:<10}  {age:<14}"
          f"  {manifest}"
      )
    norm_list_state_dir = state_lib.normalize_state_dir(state_dir)
    if norm_list_state_dir:
      sd_hint = " " + engine.payload_lib.format_cli_flag(
          "--state_dir", norm_list_state_dir
      )
    else:
      sd_hint = ""
    for log_id in orphan_locks:
      print(
          f"  ⚠️ orphan lock for '{log_id}' (no state directory);"
          f" remove with 'cleanup --log_id={log_id}{sd_hint}'"
      )
    self._last_json_result = list_result
