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

from collections.abc import Callable, Sequence
import json
import os
import sys
from typing import Any, NoReturn, Optional

# pylint: disable=g-import-not-at-top,g-bad-import-order
try:
  from . import dispatch_handoff as dispatch_handoff_lib
  from . import dry_run as dry_run_lib
  from . import engine
  from . import replay as replay_lib
  from . import resume_handlers as resume_handlers_lib
  from . import rewind as rewind_lib
  from . import schema
  from . import state as state_lib
  from . import status_view as status_view_lib
  from . import subagent_dispatch
  from . import visualizer
except ImportError:
  from lightflow import dispatch_handoff as dispatch_handoff_lib  # pyrefly: ignore[missing-import]
  from lightflow import dry_run as dry_run_lib  # pyrefly: ignore[missing-import]
  from lightflow import engine  # pyrefly: ignore[missing-import]
  from lightflow import replay as replay_lib  # pyrefly: ignore[missing-import]
  from lightflow import resume_handlers as resume_handlers_lib  # pyrefly: ignore[missing-import]
  from lightflow import rewind as rewind_lib  # pyrefly: ignore[missing-import]
  from lightflow import schema  # pyrefly: ignore[missing-import]
  from lightflow import state as state_lib  # pyrefly: ignore[missing-import]
  from lightflow import status_view as status_view_lib  # pyrefly: ignore[missing-import]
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
LightflowStoppedBeforePythonError = state_lib.LightflowStoppedBeforePythonError
EXIT_FAILED = state_lib.EXIT_FAILED
EXIT_SUSPENDED = state_lib.EXIT_SUSPENDED
EXIT_NO_STATE = state_lib.EXIT_NO_STATE
EXIT_RUNNING = state_lib.EXIT_RUNNING
EXIT_WAITING = state_lib.EXIT_WAITING
EXIT_DISPATCHED = state_lib.EXIT_DISPATCHED
EXIT_STOPPED_BEFORE_PYTHON = state_lib.EXIT_STOPPED_BEFORE_PYTHON
PassportManager = state_lib.PassportManager
resolve_lightflow_path = state_lib.resolve_lightflow_path
effective_status_name = state_lib.effective_status_name
run_state = state_lib.run_state
RunSummary = state_lib.RunSummary
default_state_root = state_lib.default_state_root
normalize_state_dir = state_lib.normalize_state_dir
validate_log_id_with_state_dir = state_lib.validate_log_id_with_state_dir
collect_runs = state_lib.collect_runs
generate_status_mermaid = dry_run_lib.generate_status_mermaid
StatusViewMixin = status_view_lib.StatusViewMixin
DispatchHandoffMixin = dispatch_handoff_lib.DispatchHandoffMixin
ResumeHandlersMixin = resume_handlers_lib.ResumeHandlersMixin
ReplayMixin = replay_lib.ReplayMixin
RewindMixin = rewind_lib.RewindMixin

# Backwards-compatibility aliases for external callers and tests.
_collect_cascaded_dependents = state_lib.collect_cascaded_dependents
_interrupted_stages = state_lib.interrupted_stages
_is_execution_pending_stamp = state_lib.is_execution_pending_stamp


class LightflowRunnerCLI(
    status_view_lib.StatusViewMixin,
    resume_handlers_lib.ResumeHandlersMixin,
    dispatch_handoff_lib.DispatchHandoffMixin,
    rewind_lib.RewindMixin,
    replay_lib.ReplayMixin,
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
      * Exit 7 (STOPPED_BEFORE_PYTHON): Returned by `resume
        --stop_before_python` when the next runnable stage is a `python_action`,
        `polling_policy`, or `rollback_action`. Run `resume` without
        `--stop_before_python` in the host shell to continue.
      * Exit 1 (FAILED / REPAIR): A stage failed, a gate was rejected, or a
        `subagent_action` stage is queued for repair (`REPAIR`). Fix any root
        cause and run `resume` (never `start --force`, which wipes the Passport
        and repeats completed upstream side effects; it prints what it
        discarded).
    - resume [--lightflow=<path>] --log_id=<id> [--state_dir=<dir>]
      [--stage=<gate_or_subagent> --resolution=APPROVE|REJECT
      --status=COMPLETED|FAILED --error=<msg> --redispatch
      --stop_before_python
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
    - rewind --log_id=<id> --from_stage=<stage> [--lightflow=<path>]
      [--comment=<msg>] [--operator=<user>] [--state_dir=<dir>]:
      Rewinds `--from_stage` (or an entire `repeat_until` loop) and all
      downstream dependents to `PENDING` (`REARMED`), clearing their outputs
      and stale `protected_path_snapshots` while preserving completed upstream
      stages. Follow with `resume --log_id=<id>`. Exit 0.
    - replay --log_id=<id> --stage=<stage> [--lightflow=<path>]
      [--payload='{...}' | --payload=@file.json | --payload_file=<file.json>]
      [--state_dir=<dir>]:
      Read-only single-stage sandbox against cached upstream Passport outputs
      without mutating `passport.json` or dispatch files. Runs a `python_action`
      or single `polling_policy` probe tick, or renders a `subagent_action` or
      `operator_action` preview (refuses `repeat_until` collectors). Exit 0.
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
      on stdout while preserving the exact exit-code contract
      (0/1/2/3/4/5/6/7).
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

  @property
  def last_json_result(self) -> Optional[dict[str, Any]]:
    """Last structured `--json` payload captured by this CLI runner."""
    return self._last_json_result

  @last_json_result.setter
  def last_json_result(self, value: Optional[dict[str, Any]]) -> None:
    self._last_json_result = value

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
      next_python_stages: Sequence[str] = (),
  ) -> None:
    """Captures redacted structured run output for `--json` CLI mode."""
    latest = engine.latest_stamps_by_stage(passport.stamps)
    part = state_lib.partition_stages_by_status(ordered_stages, latest)
    effective = part.effective
    stages_by_name = {s.name: s for s in runner.lightflow.stages}
    payload_dict = engine.payload_to_dict(passport.payload)
    cli_sd = getattr(runner, "cli_state_dir", None)
    dispatched = part.dispatched
    repairing = part.repairing
    paused = part.paused
    failed = part.failed
    rejected = part.rejected
    waiting = part.waiting
    dispatched_did = ""
    dispatch_dir = ""
    if dispatched and bundle is None:
      for s_name in dispatched:
        cand_did = getattr(latest[s_name], "dispatch_id", "") or ""
        if cand_did and cand_did != "unknown":
          dispatched_did = cand_did
      dispatch_dir = subagent_dispatch.dispatch_dir_for_run(
          pm.resolved_path, create_root=False, warn_on_mismatch=False
      )
    if resume_command is not None:
      rcmd = resume_command
    elif state != "COMPLETED":
      rcmd = state_lib.continue_command(
          runner,
          pm.workflow_id,
          include_lightflow=not passport.lightflow_path,
      )
    else:
      rcmd = ""
    if env_note:
      eff_env_note = env_note
    elif state != "COMPLETED":
      eff_env_note = status_view_lib.env_preservation_note(
          explicit_state_dir=bool(cli_sd),
          include_dispatch_dir=status_view_lib.workflow_has_subagent_stages(
              runner.lightflow
          ),
          state_dir=pm.resolved_path,
      )
    else:
      eff_env_note = ""
    self._last_json_result = state_lib.build_run_json_result(
        lightflow_name=runner.lightflow.name,
        log_id=pm.workflow_id,
        passport_path=pm.passport_file,
        state=state,
        ordered_stages=ordered_stages,
        effective=effective,
        latest=latest,
        stages_by_name=stages_by_name,
        payload_dict=payload_dict,
        secret_keys=runner.lightflow.secret_keys,
        static_secret_values=runner.static_secret_values,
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
        next_python_stages=next_python_stages,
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

  def _prepare_existing_passport_for_start(
      self,
      runner: engine.LightflowEngine,
      ordered_stages: list[str],
      workflow_proto: schema.Lightflow,
      workflow_path: str,
      passport: schema.Passport,
      pm: PassportManager,
      initial_payload: dict[str, Any],
      mc_note: str,
  ) -> bool:
    """Validates, ingests receipts, re-arms failures, and merges payload."""
    state_lib.check_same_lightflow(
        passport, workflow_proto.name, pm.workflow_id
    )
    engine.check_loop_manifest_compatibility(runner.loop_metadata, passport)
    if not passport.lightflow_name or not passport.lightflow_path:
      # Backfill for runs started before the manifest was recorded.
      passport.lightflow_name = workflow_proto.name
      passport.lightflow_path = os.path.abspath(workflow_path)
      pm.save_passport(passport)

    announced_start = False

    def _announce_start() -> None:
      nonlocal announced_start
      if not announced_start:
        print(
            f"Resuming execution of lightflow '{workflow_proto.name}'"
            f"{mc_note}..."
        )
        print(f"Passport: {pm.passport_file}")
        announced_start = True

    program_audited = False

    def _on_before_start_ingest() -> None:
      nonlocal program_audited
      if not program_audited:
        status_view_lib.audit_program_drift(runner, passport, pm, save=False)
        program_audited = True
      _announce_start()

    ingested = self._ingest_subagent_dispatches(
        runner,
        ordered_stages,
        passport,
        pm,
        on_before_ingest=_on_before_start_ingest,
    )
    latest_stamp_by_stage = engine.latest_stamps_by_stage(passport.stamps)
    latest_status = {
        name: stamp.status for name, stamp in latest_stamp_by_stage.items()
    }

    has_dispatched = any(
        engine.is_subagent_dispatch_stamp(st)
        or engine.is_subagent_repair_stamp(st)
        for st in latest_stamp_by_stage.values()
    )
    blocked_by_waiters = state_lib.compute_blocked_by_waiters(
        runner, latest_stamp_by_stage
    )
    # 4a. Check if currently paused at operator action (unless a subagent
    # dispatch outranks it or subagent receipts were just ingested and may
    # unblock downstream stages on another branch).
    if (
        not has_dispatched
        and not ingested
        and not state_lib.runnable_pending_stages(
            ordered_stages,
            passport.stamps,
            blocked_stages=blocked_by_waiters,
            include_unstarted=True,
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
        env_line = status_view_lib.env_preservation_note(
            explicit_state_dir=bool(getattr(runner, "cli_state_dir", None)),
            include_dispatch_dir=status_view_lib.workflow_has_subagent_stages(
                runner.lightflow
            ),
            state_dir=pm.resolved_path,
        )
        self._record_passport_json_result(
            runner,
            ordered_stages,
            passport,
            pm,
            state="PAUSED",
            env_note=env_line,
        )
        stages_by_name = {s.name: s for s in runner.lightflow.stages}
        status_view_lib.print_paused_gates_status(
            runner,
            stages_by_name,
            latest_stamp_by_stage,
            paused_stages,
            engine.payload_to_dict(passport.payload),
            norm_state_dir=getattr(runner, "cli_state_dir", None),
            loop_compat_error=None,
        )
        if env_line:
          print(f"\n{env_line}")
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
      audit_dirty = status_view_lib.audit_program_drift(
          runner, passport, pm, save=False
      )

    # 4c. Re-arm anything that failed (clearing stale outputs before
    # merging caller `--payload` overrides), but never immediately re-arm
    # an agent stage whose FAILED receipt was just ingested in this call.
    rearmed = self._rearm_failed_stages(
        runner,
        ordered_stages,
        passport,
        operator=state_lib.current_operator(),
        skip_stages=set(ingested),
    )
    payload_updated = False
    if initial_payload:
      state_lib.merge_payload_with_secret_scrub(
          runner, passport, initial_payload
      )
      payload_updated = True
    if audit_dirty or rearmed or payload_updated:
      pm.save_passport(passport)
    return announced_start

  def _initialize_fresh_passport(
      self,
      runner: engine.LightflowEngine,
      ordered_stages: list[str],
      workflow_proto: schema.Lightflow,
      workflow_path: str,
      pm: PassportManager,
      initial_payload: dict[str, Any],
      mc_note: str,
  ) -> schema.Passport:
    """Creates, persists, and announces a brand-new run Passport."""
    passport = schema.Passport()
    passport.lightflow_name = workflow_proto.name
    passport.lightflow_path = os.path.abspath(workflow_path)
    if "operator" not in initial_payload:
      initial_payload["operator"] = state_lib.current_operator()

    engine.set_payload(passport.payload, initial_payload)
    status_view_lib.record_program_digests(runner, passport)
    pm.save_passport(passport)
    print(
        f"Starting execution of lightflow '{workflow_proto.name}'{mc_note}..."
    )
    print(f"Passport: {pm.passport_file}")
    status_view_lib.print_declared_effects_banner(
        runner,
        ordered_stages,
        redact_fn=lambda text: engine.redact_text_multi(
            text,
            (initial_payload,),
            workflow_proto.secret_keys,
            extra_secret_values=runner.static_secret_values,
        ),
    )
    return passport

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
    effective_payload = state_lib.resolve_payload_input(payload, payload_file)
    poll_wait_cap = state_lib.parse_bounded_int_flag(
        "--max_poll_wait_seconds", max_poll_wait_seconds, min_value=0
    )
    concurrency_override = state_lib.parse_bounded_int_flag(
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
    workflow_path = state_lib.require_manifest(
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
    mc_note = status_view_lib.concurrency_note(
        workflow_proto, concurrency_override
    )

    # Validate the payload before taking the lock, so a rejected payload
    # cannot leave an orphan lock file either.
    initial_payload = state_lib.parse_payload_arg(
        effective_payload, context_label="--payload", allow_outputs=False
    )
    if status_view_lib.workflow_has_subagent_stages(workflow_proto):
      subagent_dispatch.validate_dispatch_root_dir()

    with pm.lock(exclusive=True, remove_if_uninitialized=True):
      # 3. Reset database state if force requested (and say what went).
      if force:
        previous = pm.load_passport()
        if previous is not None:
          print(state_lib.describe_discarded_state(pm.workflow_id, previous))
        recorded_dispatch_root = subagent_dispatch.read_recorded_dispatch_root(
            pm.resolved_path
        )
        pm.delete_state(remove_lock=False)
        subagent_dispatch.cleanup_dispatch_dir(
            pm.resolved_path, recorded_root=recorded_dispatch_root
        )

      # 4. Check for existing runs
      passport = pm.load_passport()
      if passport:
        announced_start = self._prepare_existing_passport_for_start(
            runner,
            ordered_stages,
            workflow_proto,
            workflow_path,
            passport,
            pm,
            initial_payload,
            mc_note,
        )
        for interrupted_name in state_lib.interrupted_stages(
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
      else:
        # 5. Initialize the passport state with start payload if not resuming
        passport = self._initialize_fresh_passport(
            runner,
            ordered_stages,
            workflow_proto,
            workflow_path,
            pm,
            initial_payload,
            mc_note,
        )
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
        workflow_path = state_lib.manifest_for_run(
            resolved_lightflow,
            passport_proto,
            log_id,
            engine.resolve_lightflow_path,
        )
      elif not resolved_lightflow:
        self._last_json_result, err = state_lib.build_not_found_error(
            pm, log_id, norm_state_dir, context="visualize"
        )
        raise err
      else:
        workflow_path = state_lib.require_manifest(
            resolved_lightflow, engine.resolve_lightflow_path
        )
    else:
      if norm_state_dir is not None:
        PassportManager("state_dir_probe", state_root=norm_state_dir)
      if not resolved_lightflow:
        raise ValueError("Missing required '--lightflow' manifest path.")
      workflow_path = state_lib.require_manifest(
          resolved_lightflow, engine.resolve_lightflow_path
      )
    workflow_proto = engine.load_lightflow(workflow_path)
    viz_lightflow = workflow_proto
    viz_loop_metadata: Optional[engine.LoopMetadata] = None
    loop_compat_warning: Optional[str] = None
    if passport_proto is not None:
      state_lib.check_same_lightflow(
          passport_proto, workflow_proto.name, log_id or ""
      )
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
        viz_lightflow = viz_runner.lightflow
        viz_loop_metadata = viz_runner.loop_metadata
        try:
          engine.check_loop_manifest_compatibility(
              viz_runner.loop_metadata, passport_proto
          )
        except engine.EngineError as oe:
          loop_compat_warning = str(oe)
          engine.safe_print(f"⚠️ {loop_compat_warning}", file=sys.stderr)

    html_content = visualizer.generate_visualizer_html(
        lightflow=viz_lightflow,
        passport=passport_proto,
        title=title,
        standalone=True,
        loop_metadata=viz_loop_metadata,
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

  def _handle_paused_outcome(
      self,
      runner: engine.LightflowEngine,
      ordered_stages: list[str],
      passport: schema.Passport,
      pm: PassportManager,
      latest_stamp_by_stage: dict[str, schema.Stamp],
      payload_dict: dict[str, Any],
      *,
      paused: list[str],
      yielded: list[str],
  ) -> NoReturn:
    """Formats paused gate briefings, records JSON, and raises exit 2."""
    if status_view_lib.record_program_digests(runner, passport):
      pm.save_passport(passport)
    cli_sd = getattr(runner, "cli_state_dir", None)
    briefing = "\n\n".join(
        runner.gate_briefing(
            n,
            runner.redact_text(
                latest_stamp_by_stage[n].instructions, payload_dict
            ),
            state_lib.resume_cmd_with_state_dir(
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
    env_line = status_view_lib.env_preservation_note(
        explicit_state_dir=bool(getattr(runner, "cli_state_dir", None)),
        include_dispatch_dir=status_view_lib.workflow_has_subagent_stages(
            runner.lightflow
        ),
        state_dir=pm.resolved_path,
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

  def _handle_waiting_outcome(
      self,
      runner: engine.LightflowEngine,
      ordered_stages: list[str],
      passport: schema.Passport,
      pm: PassportManager,
      latest_stamp_by_stage: dict[str, schema.Stamp],
      payload_dict: dict[str, Any],
      *,
      yielded: list[str],
      resume_cmd: str,
      env_line: str,
  ) -> NoReturn:
    """Reports polling yields, records JSON, and raises exit 5."""
    if status_view_lib.record_program_digests(runner, passport):
      pm.save_passport(passport)
    name = yielded[0]
    if len(yielded) > 1:
      names_str = ", ".join(f"'{n}'" for n in yielded)
      headline = (
          f"⏳ Lightflow is waiting: polling stages {names_str} yielded"
          " before their conditions were met."
      )
    else:
      first_stamp = latest_stamp_by_stage.get(name)
      first_msg = (first_stamp.message or "") if first_stamp else ""
      m = state_lib.LAST_PROGRESS_RE.search(first_msg)
      progress = (
          f" Last progress: {runner.redact_text(m.group(1), payload_dict)}."
          if m
          else ""
      )
      headline = (
          f"⏳ Lightflow is waiting: polling stage '{name}' yielded before"
          f" its condition was met.{progress}"
      )
    self._send_status_notification(runner, passport, headline)
    print(f"\n{headline}")
    for y_name in yielded:
      y_stamp = latest_stamp_by_stage.get(y_name)
      if len(yielded) > 1:
        y_msg = (y_stamp.message or "") if y_stamp else ""
        ym = state_lib.LAST_PROGRESS_RE.search(y_msg)
        if ym:
          print(
              f"Last progress ({y_name}):"
              f" {runner.redact_text(ym.group(1), payload_dict)}"
          )
      if y_stamp and y_stamp.instructions:
        label = (
            f"Instructions ({y_name}): "
            if len(yielded) > 1
            else "Instructions: "
        )
        print(
            f"{label}{runner.redact_text(y_stamp.instructions, payload_dict)}"
        )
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

  def _handle_rejected_outcome(
      self,
      runner: engine.LightflowEngine,
      ordered_stages: list[str],
      passport: schema.Passport,
      pm: PassportManager,
      latest_stamp_by_stage: dict[str, schema.Stamp],
      payload_dict: dict[str, Any],
      *,
      rejected: list[str],
      yielded: list[str],
      dispatched: list[str],
      paused: list[str],
      bundle: Optional[subagent_dispatch.SubagentDispatchBundle],
      resume_cmd: str,
      env_line: str,
  ) -> NoReturn:
    """Reports rejected operator gates, records JSON, and raises exit 1."""
    gate = rejected[0]
    if len(rejected) > 1:
      headline = (
          "🛑 Lightflow stopped: operator gate(s)"
          f" {', '.join(rejected)} were rejected."
      )
    else:
      gate_stamp = latest_stamp_by_stage.get(gate)
      gate_msg = (gate_stamp.message or "") if gate_stamp else ""
      headline = (
          f"🛑 Lightflow stopped: operator gate '{gate}' was rejected"
          f" ({engine.summarise(runner.redact_text(gate_msg, payload_dict))})."
      )
    self._send_status_notification(runner, passport, headline, is_failed=True)
    print(f"\n{headline}")
    if yielded:
      print(f"⏳ Waiting on external condition: {', '.join(yielded)}")
    if dispatched and bundle is not None:
      print(
          "🤖 Dispatched subagent stage(s) still pending"
          f" [{bundle.dispatch_id}]: {', '.join(dispatched)}"
      )
      print(f"  Dispatch manifest: {bundle.manifest_path}")
      print(
          "  (Run 'status' for full handoff, write atomic"
          " result_<stage>.json, or submit via --stage=<stage>"
          " --payload=@result.json.)"
      )
    if paused:
      print(f"⏸️ Open gate(s), still awaiting a decision: {', '.join(paused)}")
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
        bundle=bundle,
    )
    raise LightflowRunFailedError(headline, already_reported=True)

  def _handle_incomplete_outcome(
      self,
      runner: engine.LightflowEngine,
      ordered_stages: list[str],
      passport: schema.Passport,
      pm: PassportManager,
      *,
      blocked: list[str],
      resume_cmd: str,
      env_line: str,
  ) -> NoReturn:
    """Reports remaining blocked downstream stages and raises exit 1."""
    headline = (
        "Lightflow incomplete. Blocked downstream stage(s) (not re-armed):"
        f" {', '.join(blocked)}"
    )
    self._send_status_notification(runner, passport, headline, is_failed=True)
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

  def _handle_failed_outcome(
      self,
      runner: engine.LightflowEngine,
      ordered_stages: list[str],
      passport: schema.Passport,
      pm: PassportManager,
      latest_stamp_by_stage: dict[str, schema.Stamp],
      payload_dict: dict[str, Any],
      *,
      roots: list[str],
      rejected: list[str],
      yielded: list[str],
      blocked: list[str],
      dispatched: list[str],
      paused: list[str],
      bundle: Optional[subagent_dispatch.SubagentDispatchBundle],
      resume_cmd: str,
      env_line: str,
  ) -> NoReturn:
    """Reports root failures, collateral, recovery hints, and raises exit 1."""
    err_msg = (
        f"Lightflow failed. Root failure(s): {', '.join(roots or rejected)}"
    )
    self._send_status_notification(runner, passport, err_msg, is_failed=True)
    print(f"\n{err_msg}")
    print("❌ Root failure(s):")
    for s_name in roots:
      stamp = latest_stamp_by_stage.get(s_name)
      raw_msg = (stamp.message or "") if stamp else ""
      lines = runner.redact_text(raw_msg, payload_dict).splitlines()
      first = lines[0] if lines else ""
      rb_outcome = state_lib.rollback_outcome(raw_msg)
      if rb_outcome == "rolled_back":
        rolled = " · rolled back"
      elif rb_outcome == "skipped":
        rolled = " · rollback SKIPPED"
      else:
        rolled = ""
      print(f"  - {s_name}: {first}{rolled}")
      rb_fail = state_lib.ROLLBACK_FAILED_RE.search(raw_msg)
      if rb_fail:
        rb_summary = engine.summarise(
            runner.redact_text(rb_fail.group(2), payload_dict)
        )
        print(
            f"    ⚠️ rollback '{rb_fail.group(1)}' ALSO FAILED:"
            f" {rb_summary} — side effects"
            " may be partially applied; verify by hand before resuming."
        )
    if rejected:
      print(f"🛑 Rejected gate(s): {', '.join(rejected)}")
    if yielded:
      print(f"⏳ Waiting on external condition: {', '.join(yielded)}")
    if blocked:
      print(f"⛔ Blocked downstream (not run): {', '.join(blocked)}")
    if dispatched and bundle is not None:
      ingest_cmds = ", ".join(f"{resume_cmd} --stage={s}" for s in dispatched)
      print(
          "🤖 Dispatched subagent stage(s) still pending"
          f" [{bundle.dispatch_id}]: {', '.join(dispatched)}"
      )
      print(f"  Dispatch manifest: {bundle.manifest_path}")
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
      print(f"⏸️ Open gate(s), still awaiting a decision: {', '.join(paused)}")
    # A failure on an absent *top-level* key is usually a missing --payload
    # value rather than a code bug: say so, and put the key on the command.
    missing_seed_keys = state_lib.missing_top_level_keys_from_failures(
        {k: v.message for k, v in latest_stamp_by_stage.items()},
        roots,
    )
    if missing_seed_keys:
      if engine.cel_lite.is_windows_shell():
        resume_cmd += " --payload=@payload.json"
      else:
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
      stages_by_name = {s.name: s for s in runner.lightflow.stages}
      mixed_roots = len(failed_subagents) < len(roots)
      status_view_lib.print_failed_subagents_status(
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
        bundle=bundle,
    )
    raise LightflowRunFailedError(err_msg, already_reported=True)

  def _handle_stopped_before_python_outcome(
      self,
      runner: engine.LightflowEngine,
      ordered_stages: list[str],
      passport: schema.Passport,
      pm: PassportManager,
      *,
      next_python_stages: Sequence[str],
      paused: Sequence[str] = (),
      yielded: Sequence[str] = (),
  ) -> NoReturn:
    """Reports `--stop_before_python` pause, records JSON, and raises exit 7."""
    if status_view_lib.record_program_digests(runner, passport):
      pm.save_passport(passport)
    resume_cmd = state_lib.continue_command(
        runner,
        pm.workflow_id,
        include_lightflow=not passport.lightflow_path,
    )
    env_line = status_view_lib.env_preservation_note(
        explicit_state_dir=bool(getattr(runner, "cli_state_dir", None)),
        include_dispatch_dir=status_view_lib.workflow_has_subagent_stages(
            runner.lightflow
        ),
        state_dir=pm.resolved_path,
    )
    stage_list = ", ".join(next_python_stages)
    headline = (
        f"Paused before Python/polling/rollback stage(s): {stage_list}"
        " (--stop_before_python)."
    )
    print(f"\n⏸️ {headline}")
    if paused:
      print(
          f"  ⏸️ Also paused at operator gate(s): {', '.join(paused)}"
          " (resolve after continuing in host shell)."
      )
    if yielded:
      print(f"  ⏳ Also waiting on polling stage(s): {', '.join(yielded)}.")
    print(f"  Continue in host shell with: {resume_cmd}")
    if env_line:
      print(f"  {env_line}")
    self._record_passport_json_result(
        runner,
        ordered_stages,
        passport,
        pm,
        state="STOPPED_BEFORE_PYTHON",
        env_note=env_line,
        resume_command=resume_cmd,
        next_python_stages=next_python_stages,
    )
    raise LightflowStoppedBeforePythonError(
        headline,
        already_reported=True,
        next_python_stages=next_python_stages,
        env_note=env_line,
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
      deferred_rollbacks: Sequence[str] = (),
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
      deferred_rollbacks: Pre-loop rollback-bearing stage names deferred under
        `runner.stop_before_python`, seeded into `runner.execute` so sibling
        snapshots and bundle materialization wait for the host shell.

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
          deferred_rollbacks=deferred_rollbacks,
      )
    except Exception as e:
      self._handle_unexpected_failure(runner, passport, e)
      raise

    # Precedence: FAILED/REJECTED (1) > DISPATCHED (6) > STOPPED_BEFORE_PYTHON
    # (7) > PAUSED (2) > WAITING (5).
    latest_stamp_by_stage = engine.latest_stamps_by_stage(passport.stamps)
    part = state_lib.partition_stages_by_status(
        ordered_stages, latest_stamp_by_stage
    )
    dispatched = part.dispatched
    paused = part.paused
    yielded = part.waiting
    rejected = part.rejected
    roots = part.failed
    blocked = [s for s in ordered_stages if part.effective[s] == "BLOCKED"]
    has_failed_stages = bool(yielded or rejected or blocked or roots)
    payload_dict = (
        engine.payload_to_dict(passport.payload)
        if paused or has_failed_stages or dispatched
        else {}
    )

    materialized: Optional[
        tuple[
            subagent_dispatch.SubagentDispatchBundle,
            list[subagent_dispatch.SubagentDispatchRequest],
            str,
            int,
        ]
    ] = None
    if dispatched and not (
        runner.stop_before_python and runner.deferred_rollback_stages
    ):
      materialized = self._materialize_dispatched_bundle(
          runner,
          passport,
          pm,
          dispatched,
          max_concurrency=max_concurrency,
          max_poll_wait_seconds=max_poll_wait_seconds,
          fail_immediately=not (roots or rejected),
      )
      latest_stamp_by_stage = engine.latest_stamps_by_stage(passport.stamps)
      part = state_lib.partition_stages_by_status(
          ordered_stages, latest_stamp_by_stage
      )
      dispatched = part.dispatched
      roots = part.failed
      yielded = part.waiting
      rejected = part.rejected
      blocked = [s for s in ordered_stages if part.effective[s] == "BLOCKED"]
      has_failed_stages = bool(yielded or rejected or blocked or roots)

    if materialized is not None and not (roots or rejected):
      if status_view_lib.record_program_digests(runner, passport):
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

    stopped_python = list(runner.stopped_before_python_stages)
    if stopped_python and not (roots or rejected):
      self._handle_stopped_before_python_outcome(
          runner,
          ordered_stages,
          passport,
          pm,
          next_python_stages=stopped_python,
          paused=paused,
          yielded=yielded,
      )

    if paused and not (roots or rejected):
      self._handle_paused_outcome(
          runner,
          ordered_stages,
          passport,
          pm,
          latest_stamp_by_stage,
          payload_dict,
          paused=paused,
          yielded=yielded,
      )

    if has_failed_stages:
      env_line = status_view_lib.env_preservation_note(
          explicit_state_dir=bool(getattr(runner, "cli_state_dir", None)),
          include_dispatch_dir=status_view_lib.workflow_has_subagent_stages(
              runner.lightflow
          ),
          state_dir=pm.resolved_path,
      )
      resume_cmd = state_lib.continue_command(
          runner,
          pm.workflow_id,
          include_lightflow=not passport.lightflow_path,
      )
      if yielded and not roots and not rejected:
        self._handle_waiting_outcome(
            runner,
            ordered_stages,
            passport,
            pm,
            latest_stamp_by_stage,
            payload_dict,
            yielded=yielded,
            resume_cmd=resume_cmd,
            env_line=env_line,
        )
      disp_bundle = materialized[0] if materialized is not None else None
      if rejected and not roots:
        self._handle_rejected_outcome(
            runner,
            ordered_stages,
            passport,
            pm,
            latest_stamp_by_stage,
            payload_dict,
            rejected=rejected,
            yielded=yielded,
            dispatched=dispatched,
            paused=paused,
            bundle=disp_bundle,
            resume_cmd=resume_cmd,
            env_line=env_line,
        )
      if not roots:
        self._handle_incomplete_outcome(
            runner,
            ordered_stages,
            passport,
            pm,
            blocked=blocked,
            resume_cmd=resume_cmd,
            env_line=env_line,
        )
      self._handle_failed_outcome(
          runner,
          ordered_stages,
          passport,
          pm,
          latest_stamp_by_stage,
          payload_dict,
          roots=roots,
          rejected=rejected,
          yielded=yielded,
          blocked=blocked,
          dispatched=dispatched,
          paused=paused,
          bundle=disp_bundle,
          resume_cmd=resume_cmd,
          env_line=env_line,
      )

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
