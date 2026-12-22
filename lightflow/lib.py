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

from collections.abc import Callable
import copy
import json
import os
import sys
from typing import Any, Optional

# pylint: disable=g-import-not-at-top,g-bad-import-order
try:
  from . import dispatch_handoff as dispatch_handoff_lib
  from . import dry_run as dry_run_lib
  from . import engine
  from . import resume_handlers as resume_handlers_lib
  from . import schema
  from . import state as state_lib
  from . import status_view as status_view_lib
  from . import subagent_dispatch
  from . import visualizer
except ImportError:
  from lightflow import dispatch_handoff as dispatch_handoff_lib  # pyrefly: ignore[missing-import]
  from lightflow import dry_run as dry_run_lib  # pyrefly: ignore[missing-import]
  from lightflow import engine  # pyrefly: ignore[missing-import]
  from lightflow import resume_handlers as resume_handlers_lib  # pyrefly: ignore[missing-import]
  from lightflow import schema  # pyrefly: ignore[missing-import]
  from lightflow import state as state_lib  # pyrefly: ignore[missing-import]
  from lightflow import status_view as status_view_lib  # pyrefly: ignore[missing-import]
  from lightflow import subagent_dispatch  # pyrefly: ignore[missing-import]
  from lightflow import visualizer  # pyrefly: ignore[missing-import]
# pylint: enable=g-import-not-at-top,g-bad-import-order

# pylint: disable=protected-access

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
_runnable_pending_stages = state_lib._runnable_pending_stages
_missing_top_level_keys_from_failures = (
    state_lib._missing_top_level_keys_from_failures
)
_continue_command = state_lib._continue_command
_raise_for_run_state = state_lib._raise_for_run_state
_parse_payload_arg = state_lib._parse_payload_arg
_resolve_payload_input = state_lib._resolve_payload_input
RunSummary = state_lib.RunSummary
default_state_root = state_lib.default_state_root
normalize_state_dir = state_lib.normalize_state_dir
validate_log_id_with_state_dir = state_lib.validate_log_id_with_state_dir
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
_concurrency_note = status_view_lib._concurrency_note
_bundle_exists_on_disk = dispatch_handoff_lib._bundle_exists_on_disk
_requests_from_manifest = dispatch_handoff_lib._requests_from_manifest
_record_program_digests = status_view_lib._record_program_digests
_audit_program_drift = status_view_lib._audit_program_drift
_ResumeOptions = resume_handlers_lib._ResumeOptions
_ResumeContext = resume_handlers_lib._ResumeContext
_print_declared_effects_banner = status_view_lib._print_declared_effects_banner
_parse_resume_options = resume_handlers_lib._parse_resume_options
_validate_operator_approval_payload = (
    resume_handlers_lib._validate_operator_approval_payload
)
_validate_subagent_resume_payload = (
    resume_handlers_lib._validate_subagent_resume_payload
)
_format_stage_status_line = status_view_lib._format_stage_status_line
_print_dispatched_subagents_status = (
    status_view_lib._print_dispatched_subagents_status
)
_env_preservation_note = status_view_lib._env_preservation_note
_print_failed_subagents_status = status_view_lib._print_failed_subagents_status
_print_verbose_status = status_view_lib._print_verbose_status
StatusViewMixin = status_view_lib.StatusViewMixin
DispatchHandoffMixin = dispatch_handoff_lib.DispatchHandoffMixin
ResumeHandlersMixin = resume_handlers_lib.ResumeHandlersMixin


class LightflowRunnerCLI(
    status_view_lib.StatusViewMixin,
    resume_handlers_lib.ResumeHandlersMixin,
    dispatch_handoff_lib.DispatchHandoffMixin,
):
  """CLI interface for executing, inspecting, and resuming Lightflow DAGs.

  Core Lifecycle & Exit Codes:
    - start --lightflow=<path> --log_id=<id> [--state_dir=<dir>]
      [--payload='{...}' | --payload=@file.json | --payload_file=<file.json>]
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
      * Exit 1 (FAILED / REPAIR): A stage failed, a gate was rejected, or a
        `subagent_action` stage is queued for repair (`REPAIR`). Fix any root
        cause and run `resume` (never `start --force`, which wipes the Passport
        and repeats completed upstream side effects; it prints what it
        discarded).
    - resume [--lightflow=<path>] --log_id=<id> [--state_dir=<dir>]
      [--stage=<gate_or_subagent> --resolution=APPROVE|REJECT
      --status=COMPLETED|FAILED --error=<msg> --redispatch
      --payload='{...}' | --payload=@file.json | --payload_file=<file.json>]
      [--max_concurrency=<1..64>] [--max_poll_wait_seconds=<N>]
      [--cascade=false]:
      Resolves a paused `operator_action` gate, submits/fails/re-dispatches a
      dispatched (or failed) `subagent_action` stage, or re-arms failed stages
      and their downstream dependents without re-running completed upstream
      stages. `--stage=<subagent> --redispatch` ingests any ready receipts
      (preserving sibling COMPLETED receipts) and re-dispatches a failed
      subagent in one command (without resetting `max_repairs`, and aborting on
      missing receipts, `protected_paths` tamper, rollback failures, or
      exhausted repairs). On a rejected gate, an explicit --resolution re-opens
      it and applies the decision in one call. --lightflow is only needed if
      the manifest moved (the new path is then recorded for later commands).
    - dry_run --lightflow=<path> [--payload='{...}'] [--state_dir=<dir>]
      [--max_concurrency=<1..64>]:
      Validates the DAG, expressions, schemas, and output-isolation rules
      without external side effects.
    - render --lightflow=<path>:
      Prints a Mermaid diagram of the workflow DAG.
    - list [--state_dir=<dir>]:
      Lists every saved run (log ID, lightflow, state, last activity,
      manifest) plus orphan lock files. Exit 0.
    - status [--lightflow=<path>] --log_id=<id> [--state_dir=<dir>]
      [--verbose]:
      Prints each stage's latest status and any dispatched subagent handoff
      (including per-stage COMPLETED/FAILED/CORRUPT receipt status) or paused
      gate's Instructions, Payload Schema, and resume command. Exits like the
      run: 0 completed, 1 failed, rejected, interrupted, or queued for repair
      (REPAIR), 2 paused, 3 no saved state, 4 running in another process, 5
      waiting on a polling stage, 6 dispatched subagent stage(s). `--verbose`
      adds the Passport payload, full stamp log, and Mermaid progress diagram.
    - visualize [--lightflow=<path>] [--log_id=<id>] [--state_dir=<dir>]
      [--output=<file.html>]:
      Generates a standalone interactive HTML5 DAG & Passport visualizer.
    - cleanup --log_id=<id> [--state_dir=<dir>] [--lightflow=<path>]:
      Deletes the saved Passport state directory and local subagent dispatch
      bundles for `--log_id`.

  Global Flag:
    - `--json`: Supported on every subcommand. Routes human progress logs to
      stderr and emits a single versioned JSON envelope (`schema_version: 1`)
      on stdout while preserving the exact exit-code contract (0/1/2/3/4/5/6).
  """

  def __init__(
      self,
      *,
      subagent_executor: Optional[
          Callable[[subagent_dispatch.SubagentDispatchRequest], dict[str, Any]]
      ] = None,
  ) -> None:
    self._subagent_executor = subagent_executor
    self._last_json_result: Optional[dict[str, Any]] = None

  def _record_passport_json_result(
      self,
      runner: engine.LightflowEngine,
      ordered_stages: list[str],
      passport: schema.Passport,
      pm: PassportManager,
      *,
      state: str,
      error: str = "",
      env_note: str = "",
      bundle: Any = None,
      resume_command: Optional[str] = None,
  ) -> None:
    """Captures redacted structured run output for `--json` CLI mode."""
    latest = {
        st.stage_name: st
        for st in passport.stamps
        if not engine.is_program_changed_stamp(st)
    }
    effective = {
        s: effective_status_name(latest[s]) if s in latest else ""
        for s in ordered_stages
    }
    stages_by_name = {s.name: s for s in runner.workflow.stages}
    payload_dict = engine.payload_to_dict(passport.payload)
    cli_sd = getattr(runner, "cli_state_dir", None)
    dispatched = [s for s in ordered_stages if effective[s] == "DISPATCHED"]
    repairing = [s for s in ordered_stages if effective[s] == "REPAIR"]
    paused = [s for s in ordered_stages if effective[s] == "PAUSED"]
    failed = [s for s in ordered_stages if effective[s] == "FAILED"]
    rejected = [s for s in ordered_stages if effective[s] == "REJECTED"]
    waiting = [s for s in ordered_stages if effective[s] == "WAITING"]
    dispatched_did = ""
    dispatch_dir = ""
    if dispatched and bundle is None:
      for s_name in dispatched:
        cand_did = getattr(latest[s_name], "dispatch_id", "") or ""
        if cand_did and cand_did != "unknown":
          dispatched_did = cand_did
      dispatch_dir = subagent_dispatch.dispatch_dir_for_run(
          pm.resolved_path, create_root=False
      )
    if resume_command is not None:
      rcmd = resume_command
    elif state != "COMPLETED":
      rcmd = _continue_command(
          runner,
          pm.workflow_id,
          include_lightflow=not passport.lightflow_path,
      )
    else:
      rcmd = ""
    if env_note:
      eff_env_note = env_note
    elif state != "COMPLETED":
      eff_env_note = _env_preservation_note(explicit_state_dir=bool(cli_sd))
    else:
      eff_env_note = ""
    self._last_json_result = state_lib.build_run_json_result(
        lightflow_name=runner.workflow.name,
        log_id=pm.workflow_id,
        passport_path=pm.passport_file,
        state=state,
        ordered_stages=ordered_stages,
        effective=effective,
        latest=latest,
        stages_by_name=stages_by_name,
        payload_dict=payload_dict,
        secret_keys=runner.workflow.secret_keys,
        resume_command=rcmd,
        env_note=eff_env_note,
        cli_state_dir=cli_sd,
        dispatched=dispatched,
        dispatched_id=dispatched_did,
        dispatch_dir=dispatch_dir,
        bundle=bundle,
        paused=paused,
        failed=failed,
        rejected=rejected,
        waiting=waiting,
        repairing=repairing,
        error=error,
    )

  def _make_engine(
      self,
      workflow_proto: schema.Lightflow,
      workflow_path: str,
      log_id: str,
      *,
      state_dir: Optional[str] = None,
      cli_state_dir: Optional[str] = None,
  ) -> engine.LightflowEngine:
    """Builds a `LightflowEngine` bound to this CLI's executor and state dir."""
    eng = engine.LightflowEngine(
        workflow_proto,
        lightflow_path=workflow_path,
        log_id=log_id,
        subagent_executor=self._subagent_executor,
    )
    eng.state_dir = state_dir
    eng.cli_state_dir = cli_state_dir
    return eng

  def _make_passport_manager(
      self, log_id: str, state_dir: Optional[str] = None
  ) -> PassportManager:
    """Builds a `PassportManager` via `lib.PassportManager` (patch seam)."""
    norm_state_dir = state_lib.validate_log_id_with_state_dir(log_id, state_dir)
    if norm_state_dir is not None:
      return PassportManager(log_id, state_root=norm_state_dir)
    return PassportManager(log_id)

  def start(
      self,
      lightflow: str = "",
      log_id: str = "",
      force: bool = False,
      payload: str | dict[str, Any] = "{}",
      dry_run: bool = False,
      *,
      payload_file: Optional[str] = None,
      state_dir: Optional[str] = None,
      workflow: Optional[str] = None,
      max_poll_wait_seconds: Optional[int | str] = None,
      max_concurrency: Optional[int | str] = None,
  ) -> None:
    """Starts a new run, or continues an existing one for the same log ID.

    Prints the Passport path, one progress line per stage, and on a pause or
    subagent dispatch the gate/handoff instructions and exact `resume` command.
    Exit 0 when every stage finished, 2 when paused at an `operator_action`,
    5 when waiting on a polling stage, 6 when `subagent_action` stages were
    dispatched externally, or 1 when a stage failed (the footer prints the
    `resume` command to continue with). Pass `--json` for structured stdout.

    Args:
      lightflow: Path to the lightflow manifest file.
      log_id: Run identifier; state lives under `$LIGHTFLOW_STATE_DIR`.
      force: Discard any existing state for `log_id` first (re-runs completed
        stages and repeats their side effects).
      payload: Initial payload as inline JSON, `@file.json`, or `@-` (stdin).
      dry_run: Equivalent to the `dry_run` subcommand.
      payload_file: Path to a JSON file with the initial payload (alternative to
        `--payload=@file.json`).
      state_dir: Explicit state root directory (overrides `$LIGHTFLOW_STATE_DIR`
        and embeds `--state_dir=...` in printed resume commands).
      workflow: Deprecated alias for `lightflow`.
      max_poll_wait_seconds: Optional per-stage polling wait cap in seconds (`0`
        runs one poll tick and yields immediately with exit 5 if unmet).
      max_concurrency: Optional override for the manifest's `max_concurrency`
        (1..64; applies to this invocation only and is not persisted across
        `resume`). Cannot exceed the manifest's declared `max_concurrency`
        ceiling (sequential `max_concurrency: 1` manifests reject overrides > 1;
        parallel manifests accept throttling down, including
        `--max_concurrency=1` for sequential debugging while keeping
        outputs-only isolation).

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
          state_dir=state_dir,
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
    norm_state_dir = state_lib.validate_log_id_with_state_dir(log_id, state_dir)
    pm = self._make_passport_manager(log_id, state_dir=norm_state_dir)
    runner = self._make_engine(
        workflow_proto,
        workflow_path,
        pm.workflow_id,
        state_dir=pm.resolved_path,
        cli_state_dir=norm_state_dir,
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
      # 3. Reset database state if force requested (and say what went).
      if force:
        previous = pm.load_passport()
        if previous is not None:
          print(_describe_discarded_state(pm.workflow_id, previous))
        recorded_dispatch_root = subagent_dispatch.read_recorded_dispatch_root(
            pm.resolved_path
        )
        pm.delete_state(remove_lock=False)
        subagent_dispatch.cleanup_dispatch_dir(
            pm.resolved_path, recorded_root=recorded_dispatch_root
        )

      # 4. Check for existing runs
      passport = pm.load_passport()
      announced_start = False
      if passport:
        _check_same_lightflow(passport, workflow_proto.name, pm.workflow_id)
        engine.check_loop_manifest_compatibility(runner.loop_metadata, passport)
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

        existing_passport = passport
        program_audited = False

        def _on_before_start_ingest() -> None:
          nonlocal program_audited
          if not program_audited:
            _audit_program_drift(runner, existing_passport, pm, save=False)
            program_audited = True
          _announce_start()

        ingested = self._ingest_subagent_dispatches(
            runner,
            ordered_stages,
            passport,
            pm,
            on_before_ingest=_on_before_start_ingest,
        )
        latest_status = {}
        latest_stamp_by_stage = {}
        for stamp in passport.stamps:
          if engine.is_program_changed_stamp(stamp):
            continue
          latest_status[stamp.stage_name] = stamp.status
          latest_stamp_by_stage[stamp.stage_name] = stamp

        has_dispatched = any(
            engine.is_subagent_dispatch_stamp(st)
            or engine.is_subagent_repair_stamp(st)
            for st in latest_stamp_by_stage.values()
        )
        blocked_by_waiters: set[str] = set()
        for name, st in latest_stamp_by_stage.items():
          if effective_status_name(st) in (
              "PAUSED",
              "WAITING",
              "DISPATCHED",
              "FAILED",
              "REJECTED",
          ):
            blocked_by_waiters.update(runner.get_downstream_dependents(name))
        # 4a. Check if currently paused at operator action (unless a subagent
        # dispatch outranks it or subagent receipts were just ingested and may
        # unblock downstream stages on another branch).
        if (
            not has_dispatched
            and not ingested
            and not _runnable_pending_stages(
                ordered_stages,
                passport.stamps,
                blocked_stages=blocked_by_waiters,
            )
        ):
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
            self._record_passport_json_result(
                runner, ordered_stages, passport, pm, state="PAUSED"
            )
            if len(paused_stages) == 1:
              raise LightflowAlreadyPausedError(
                  "Lightflow is paused at operator action"
                  f" '{paused_stages[0]}'. Please run 'resume'."
              )
            raise LightflowAlreadyPausedError(
                "Lightflow is paused at operator actions"
                f" {', '.join(paused_stages)}. Please run 'resume'."
            )

        # 4b. Check if fully completed (skip if this call just ingested final
        # agent results so the normal completion banner & notification fire).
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
          self._record_passport_json_result(
              runner,
              ordered_stages,
              passport,
              pm,
              state="COMPLETED",
              resume_command="",
          )
          raise LightflowAlreadyCompletedError(
              "Lightflow has already completed successfully. Use --force to"
              " restart."
          )

        audit_dirty = False
        if not program_audited:
          audit_dirty = _audit_program_drift(runner, passport, pm, save=False)

        # 4c. Re-arm anything that failed (clearing stale outputs before
        # merging caller `--payload` overrides), but never immediately re-arm
        # an agent stage whose FAILED receipt was just ingested in this call.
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
          pre_payload = (
              copy.deepcopy(payload_dict)
              if workflow_proto.secret_keys
              else None
          )
          runner.scrub_passport_stamps(passport, payload_dict)
          payload_dict.update(initial_payload)
          if pre_payload is not None:
            runner.scrub_lost_secrets(passport, pre_payload, payload_dict)
          engine.set_payload(passport.payload, payload_dict)
          payload_updated = True
        if audit_dirty or rearmed or payload_updated:
          pm.save_passport(passport)

      # 5. Initialize the passport state with start payload if not resuming
      if not passport:
        passport = schema.Passport()
        passport.lightflow_name = workflow_proto.name
        passport.lightflow_path = os.path.abspath(workflow_path)
        if "operator" not in initial_payload:
          initial_payload["operator"] = _current_operator()

        engine.set_payload(passport.payload, initial_payload)
        _record_program_digests(runner, passport)
        pm.save_passport(passport)
        print(
            f"Starting execution of lightflow '{workflow_proto.name}'"
            f"{mc_note}..."
        )
        print(f"Passport: {pm.passport_file}")
        _print_declared_effects_banner(
            runner,
            ordered_stages,
            redact_fn=lambda text: engine.redact_text_multi(
                text,
                (initial_payload,),
                workflow_proto.secret_keys,
                extra_secret_values=runner._static_secret_values,
            ),
        )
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

  def dry_run(
      self,
      lightflow: str = "",
      payload: str | dict[str, Any] = "{}",
      log_id: str = "",
      *,
      payload_file: Optional[str] = None,
      state_dir: Optional[str] = None,
      workflow: Optional[str] = None,
      max_concurrency: Optional[int | str] = None,
  ) -> None:
    """Traces the DAG without side effects and reports what would happen.

    Actions with declarative `dry_run_output` use those outputs directly;
    otherwise actions whose callable accepts a `dry_run` parameter are called
    with `dry_run=True` and their output drives downstream conditions; gates
    get a mock approval from their `json_schema`; conditions that depend on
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
      state_dir: Explicit state root directory (overrides `$LIGHTFLOW_STATE_DIR`
        for safety checks and previewed resume commands).
      workflow: Deprecated alias for `lightflow`.
      max_concurrency: Optional override for the manifest's `max_concurrency`
        (1..64; cannot exceed the manifest's declared `max_concurrency` ceiling;
        parallel manifests accept throttling down, including
        `--max_concurrency=1` for sequential debugging).

    Raises:
      LightflowRunFailedError: At least one stage would fail at runtime (the
        trace is printed first; exit 1).
      engine.EngineError: The manifest does not compile.
      ValueError: The manifest path does not exist or the payload is invalid.
    """
    sink: dict[str, Any] = {}
    try:
      dry_run_lib.run_dry_run(
          lightflow=lightflow,
          payload=payload,
          log_id=log_id,
          payload_file=payload_file,
          state_dir=state_dir,
          workflow=workflow,
          max_concurrency=max_concurrency,
          json_sink=sink,
      )
    finally:
      if sink:
        self._last_json_result = sink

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
    mermaid = generate_status_mermaid(workflow_proto)
    print(mermaid)
    self._last_json_result = {
        "lightflow": workflow_proto.name,
        "state": "OK",
        "mermaid": mermaid,
    }

  def visualize(
      self,
      lightflow: str = "",
      log_id: Optional[str] = None,
      output: Optional[str] = None,
      title: Optional[str] = None,
      *,
      out: Optional[str] = None,
      state_dir: Optional[str] = None,
      workflow: Optional[str] = None,
  ) -> str:
    """Generates a standalone interactive HTML5 visualizer for the lightflow.

    Args:
      lightflow: Path to the lightflow manifest file.
      log_id: Optional log ID to load execution passport state from disk.
      output: Optional path to write the standalone HTML artifact to.
      title: Optional custom display title.
      out: Optional alias for `output`.
      state_dir: Explicit state root directory (overrides `$LIGHTFLOW_STATE_DIR`
        when loading `--log_id`).
      workflow: Deprecated alias for `lightflow`.

    Returns:
      The generated HTML string, or writes it to the output file.

    Raises:
      ValueError: If no manifest path can be resolved or the manifest name
        mismatches the run's recorded lightflow.
      LightflowStateNotFoundError: If `log_id` has no state on disk and
        `--lightflow` was not given.
    """
    resolved_lightflow = lightflow or workflow
    norm_state_dir = state_lib.validate_log_id_with_state_dir(
        log_id or "", state_dir
    )
    passport_proto = None
    if log_id:
      pm = self._make_passport_manager(log_id, state_dir=norm_state_dir)
      passport_proto, _ = pm.read_snapshot()
      if passport_proto is not None:
        workflow_path = _manifest_for_run(
            resolved_lightflow,
            passport_proto,
            log_id,
            engine.resolve_lightflow_path,
        )
      elif not resolved_lightflow:
        self._last_json_result = {
            "lightflow": None,
            "log_id": pm.workflow_id,
            "state_dir": norm_state_dir,
            "state": "NOT_FOUND",
        }
        raise LightflowStateNotFoundError(
            f"No workflow state found for log ID '{log_id}' in"
            f" {os.path.dirname(pm.resolved_path)} (cannot infer --lightflow)."
        )
      else:
        workflow_path = _require_manifest(
            resolved_lightflow, engine.resolve_lightflow_path
        )
    else:
      if norm_state_dir is not None:
        PassportManager("state_dir_probe", state_root=norm_state_dir)
      if not resolved_lightflow:
        raise ValueError("Missing required '--lightflow' manifest path.")
      workflow_path = _require_manifest(
          resolved_lightflow, engine.resolve_lightflow_path
      )
    workflow_proto = engine.load_lightflow(workflow_path)
    loop_compat_warning: Optional[str] = None
    if passport_proto is not None:
      _check_same_lightflow(passport_proto, workflow_proto.name, log_id or "")
      viz_runner = engine.LightflowEngine(
          workflow_proto,
          lightflow_path=workflow_path,
          log_id=log_id or "",
      )
      try:
        viz_runner.compile()
      except Exception:  # pylint: disable=broad-exception-caught
        pass
      else:
        try:
          engine.check_loop_manifest_compatibility(
              viz_runner.loop_metadata, passport_proto
          )
        except engine.EngineError as oe:
          loop_compat_warning = str(oe)
          engine.safe_print(f"⚠️ {loop_compat_warning}", file=sys.stderr)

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
      result_doc: dict[str, Any] = {
          "lightflow": workflow_proto.name,
          "log_id": log_id or None,
          "state_dir": norm_state_dir,
          "state": "OK",
          "output_path": out_path,
      }
      if loop_compat_warning:
        result_doc["warning"] = loop_compat_warning
      self._last_json_result = result_doc
      return out_path

    result_doc = {
        "lightflow": workflow_proto.name,
        "log_id": log_id or None,
        "state_dir": norm_state_dir,
        "state": "OK",
        "output_path": None,
        "html": html_content,
    }
    if loop_compat_warning:
      result_doc["warning"] = loop_compat_warning
    self._last_json_result = result_doc
    return html_content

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

    # After iterating through all stages, check if there are any failures.
    latest_stamp_by_stage = {
        stamp.stage_name: stamp
        for stamp in passport.stamps
        if not engine.is_program_changed_stamp(stamp)
    }
    latest_status = {
        name: stamp.status for name, stamp in latest_stamp_by_stage.items()
    }
    failed_stages = [
        s_name
        for s_name in ordered_stages
        if latest_status.get(s_name) == schema.StampStatus.FAILED
    ]

    # Precedence: FAILED/REJECTED (1) > DISPATCHED (6) > PAUSED (2) > WAITING.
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
      return engine.redact_text_multi(
          text,
          (payload_dict,),
          secret_keys,
          extra_secret_values=runner._static_secret_values,
      )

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
          stamp.stage_name: stamp
          for stamp in passport.stamps
          if not engine.is_program_changed_stamp(stamp)
      }
      latest_status = {
          name: stamp.status for name, stamp in latest_stamp_by_stage.items()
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
      if _record_program_digests(runner, passport):
        pm.save_passport(passport)
      bundle, requests, resume_cmd_disp, eff_mc = materialized
      self._record_passport_json_result(
          runner,
          ordered_stages,
          passport,
          pm,
          state="DISPATCHED",
          bundle=bundle,
          resume_command=resume_cmd_disp,
      )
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
      if _record_program_digests(runner, passport):
        pm.save_passport(passport)
      cli_sd = getattr(runner, "cli_state_dir", None)
      briefing = "\n\n".join(
          runner.gate_briefing(
              n,
              _redact(latest_stamp_by_stage[n].instructions),
              state_lib._resume_cmd_with_state_dir(
                  latest_stamp_by_stage[n].resume_command, cli_sd
              ),
              payload_dict=payload_dict,
          )
          for n in paused
      )
      if yielded:
        briefing += (
            "\n\n⏳ Also waiting on external condition(s):"
            f" {', '.join(yielded)} (re-polled on resume)."
        )
      env_line = _env_preservation_note(
          explicit_state_dir=bool(getattr(runner, "cli_state_dir", None))
      )
      env_suffix = f"\n\n{env_line}" if env_line else ""
      self._record_passport_json_result(
          runner,
          ordered_stages,
          passport,
          pm,
          state="PAUSED",
          env_note=env_line,
      )
      raise engine.OperatorActionSuspended(
          briefing + engine.GATE_FOOTER + env_suffix
      )

    if failed_stages:
      env_line = _env_preservation_note(
          explicit_state_dir=bool(getattr(runner, "cli_state_dir", None))
      )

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
        if _record_program_digests(runner, passport):
          pm.save_passport(passport)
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
        self._record_passport_json_result(
            runner,
            ordered_stages,
            passport,
            pm,
            state="WAITING",
            resume_command=resume_cmd,
            env_note=env_line,
        )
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
        self._record_passport_json_result(
            runner,
            ordered_stages,
            passport,
            pm,
            state="REJECTED",
            error=headline,
            resume_command=resume_cmd,
            env_note=env_line,
            bundle=materialized[0] if materialized is not None else None,
        )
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
        self._record_passport_json_result(
            runner,
            ordered_stages,
            passport,
            pm,
            state="INCOMPLETE",
            error=headline,
            resume_command=resume_cmd,
            env_note=env_line,
        )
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
            latest_stamps=latest_stamp_by_stage,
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
      self._record_passport_json_result(
          runner,
          ordered_stages,
          passport,
          pm,
          state="FAILED",
          error=err_msg,
          resume_command=resume_cmd,
          env_note=env_line,
          bundle=materialized[0] if materialized is not None else None,
      )
      raise LightflowRunFailedError(err_msg, already_reported=True)

    self._send_status_notification(
        runner, passport, "Lightflow completed successfully!"
    )
    print("\nLightflow completed successfully!")
    self._record_passport_json_result(
        runner,
        ordered_stages,
        passport,
        pm,
        state="COMPLETED",
        resume_command="",
    )

  def cleanup(
      self,
      lightflow: str = "",
      log_id: str = "",
      *,
      state_dir: Optional[str] = None,
      workflow: Optional[str] = None,
  ) -> None:
    """Deletes Passport state, lock file, and local dispatch bundles for a run.

    External workflow artifacts on disk are untouched.

    Args:
      lightflow: Unused; accepted so every subcommand shares the same flags.
      log_id: Run identifier whose state directory should be removed.
      state_dir: Explicit state root directory (overrides
        `$LIGHTFLOW_STATE_DIR`).
      workflow: Deprecated alias of `lightflow`; unused.
    """
    del lightflow, workflow
    if not log_id:
      raise ValueError(
          "Missing required '--log_id'. Usage: lightflow cleanup --log_id=<id>"
          " (see 'list' for saved runs)."
      )

    pm = self._make_passport_manager(log_id, state_dir=state_dir)
    existed_lock = os.path.exists(pm.resolved_path + ".lock")
    try:
      with pm.lock(exclusive=True, remove_if_uninitialized=True):
        existed_state = os.path.exists(pm.resolved_path) or os.path.islink(
            pm.resolved_path
        )
        recorded_dispatch_root = subagent_dispatch.read_recorded_dispatch_root(
            pm.resolved_path
        )
        pm.delete_state(remove_lock=False)
        removed_dispatch = subagent_dispatch.cleanup_dispatch_dir(
            pm.resolved_path, recorded_root=recorded_dispatch_root
        )
      cleanup_result = {
          "log_id": log_id,
          "state_dir": state_lib.normalize_state_dir(state_dir),
          "state": "OK",
          "state_path": pm.resolved_path,
          "cleaned_state": bool(existed_state),
          "cleaned_dispatch": bool(removed_dispatch),
          "removed_orphan_lock": bool(
              existed_lock and not existed_state and not removed_dispatch
          ),
      }
      if not existed_state and not removed_dispatch:
        if existed_lock:
          print(f"Removed orphan lock file for log ID: {log_id}.")
        else:
          print(
              f"No execution state found for log ID: {log_id} (nothing to clean"
              " up)."
          )
        self._last_json_result = cleanup_result
        return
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
      self._last_json_result = cleanup_result
    except LightflowRunningError as e:
      raise LightflowRunningError(
          f"Cannot clean up state for log ID '{log_id}' because the lightflow"
          " is currently running (exit 4). Wait for it, then retry."
      ) from e
