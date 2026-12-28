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

"""Subagent dispatch bundle materialization, receipt ingestion, and handoff."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
import os
from typing import Any, NoReturn, Optional

# pylint: disable=g-import-not-at-top,g-bad-import-order
try:
  from . import engine
  from . import schema
  from . import state as state_lib
  from . import subagent_dispatch
except ImportError:
  from lightflow import engine  # pyrefly: ignore[missing-import]
  from lightflow import schema  # pyrefly: ignore[missing-import]
  from lightflow import state as state_lib  # pyrefly: ignore[missing-import]
  from lightflow import subagent_dispatch  # pyrefly: ignore[missing-import]
# pylint: enable=g-import-not-at-top,g-bad-import-order

LightflowRunFailedError = state_lib.LightflowRunFailedError
LightflowSubagentDispatchedError = state_lib.LightflowSubagentDispatchedError
PassportManager = state_lib.PassportManager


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


def _verify_dispatched_protected_baselines(
    runner: engine.LightflowEngine,
    passport: schema.Passport,
    dispatched: list[str],
) -> tuple[
    list[str],
    list[str],
    Optional[dict[str, Any]],
    list[tuple[str, str]],
]:
  """Fail-closed check that dispatched stages have persisted baselines."""
  baseline_failures: list[str] = []
  failed_stages: set[str] = set()
  baseline_payload: Optional[dict[str, Any]] = None
  prep_rb_notifs: list[tuple[str, str]] = []
  for s_name in dispatched:
    st_proto = runner.get_stage(s_name)
    expected_prot = (
        engine.effective_stage_protected_paths(runner.lightflow, st_proto)
        if st_proto is not None
        else ()
    )
    if not expected_prot:
      continue
    try:
      runner.validate_persisted_protected_baseline(
          s_name, passport, expected_prot
      )
    except engine.EngineError as be:
      if baseline_payload is None:
        baseline_payload = engine.payload_to_dict(passport.payload)
      try:
        err_text = runner.record_subagent_failure(
            s_name,
            st_proto,
            passport,
            baseline_payload,
            f"Protected path verification failed: {be}",
            pending_notifications=prep_rb_notifs,
            announce=False,
            clear_pending=True,
        )
      except engine.RollbackDeferredError:
        runner.record_stopped_before_python_stage(s_name, is_rollback=True)
        failed_stages.add(s_name)
        continue
      baseline_failures.append(f"{s_name}: {err_text}")
      failed_stages.add(s_name)
  remaining = (
      [s for s in dispatched if s not in failed_stages]
      if failed_stages
      else dispatched
  )
  return remaining, baseline_failures, baseline_payload, prep_rb_notifs


def _try_reuse_existing_bundle(
    runner: engine.LightflowEngine,
    dispatch_dir: str,
    dids: list[str],
    dispatched: list[str],
    *,
    eff_mc: int,
    resume_cmd: str,
    resume_argv: Sequence[str] = (),
    resume_cwd: str = "",
    state_dir: str = "",
    chain_env: Optional[Mapping[str, str]] = None,
) -> Optional[
    tuple[
        subagent_dispatch.SubagentDispatchBundle,
        list[subagent_dispatch.SubagentDispatchRequest],
    ]
]:
  """Reuses an existing on-disk bundle when all stages share one batch."""
  has_fresh_pending = any(
      runner.has_pending_subagent_request(s_name) for s_name in dispatched
  )
  if len(dids) != 1 or has_fresh_pending:
    return None
  existing = subagent_dispatch.load_existing_bundle(
      dispatch_dir,
      dids[0],
      dispatched,
      max_concurrency=eff_mc,
      resume_command=resume_cmd,
      resume_argv=resume_argv,
      resume_cwd=resume_cwd,
      state_dir=state_dir,
      chain_env=chain_env,
  )
  if existing is None:
    return None
  loaded_reqs = subagent_dispatch.load_requests_from_manifest(
      existing.manifest_path, dispatched
  )
  if loaded_reqs is None:
    return None
  for s_name in dispatched:
    runner.consume_pending_subagent_request(s_name)
  return existing, loaded_reqs


def _stamp_coalesced_dispatches(
    runner: engine.LightflowEngine,
    passport: schema.Passport,
    latest_stamp: dict[str, schema.Stamp],
    target_stages: list[str],
    dispatch_id: str,
) -> bool:
  """Stamps stages newly coalesced into `dispatch_id`."""
  updated = False
  for s_name in target_stages:
    st = latest_stamp.get(s_name)
    if st is not None and getattr(st, "dispatch_id", "") == dispatch_id:
      continue
    rep_attempt, _ = engine.latest_subagent_repair_feedback(
        passport, s_name, across_dispatches=True
    )
    st_proto = runner.get_stage(s_name)
    if st_proto is not None and st_proto.subagent_action:
      rep_max = engine.effective_subagent_max_repairs(st_proto.subagent_action)
    else:
      rep_max = 0
    if rep_attempt > 0 and rep_max >= rep_attempt:
      rep_label = (
          f" (repair {rep_attempt}/{rep_max}, dispatch_id={dispatch_id})"
      )
    elif rep_attempt > 0:
      rep_label = f" (repair {rep_attempt}, dispatch_id={dispatch_id})"
    else:
      rep_label = f" (dispatch_id={dispatch_id})"
    new_st = engine.add_stamp(
        passport,
        s_name,
        schema.StampStatus.PENDING,
        f"Dispatched for isolated subagent execution{rep_label}.",
        reason=schema.Stamp.SUBAGENT_DISPATCH,
    )
    new_st.dispatch_id = dispatch_id
    updated = True
  return updated


class DispatchHandoffMixin(state_lib.CLIRunnerHost):
  """Mixin handling exit-6 dispatch bundles, receipt ingest, and notifications."""

  def _send_status_notification(
      self,
      runner: engine.LightflowEngine,
      passport: schema.Passport,
      message: str,
      is_failed: bool = False,
  ) -> None:
    """Sends a concise status notification to the active conversation."""
    latest_stamp = engine.latest_stamps_by_stage(passport.stamps)
    latest_status = {name: st.status for name, st in latest_stamp.items()}
    if is_failed:
      title = "Lightflow Failed"
    elif any(
        engine.is_subagent_dispatch_stamp(st)
        or engine.is_subagent_repair_stamp(st)
        for st in latest_stamp.values()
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
    redacted_err = runner.redact_text(
        str(exc), engine.payload_to_dict(passport.payload)
    )
    self._send_status_notification(
        runner,
        passport,
        f"Execution Failed: {redacted_err}",
        is_failed=True,
    )
    engine.safe_print(f"\nExecution Failed: {redacted_err}")
    self._last_json_result = {
        "lightflow": runner.lightflow.name,
        "log_id": runner.log_id,
        "state_dir": getattr(runner, "cli_state_dir", None),
        "state": "FAILED",
        "error": redacted_err,
    }

  def _ingest_subagent_dispatches(
      self,
      runner: engine.LightflowEngine,
      ordered_stages: list[str],
      passport: schema.Passport,
      pm: PassportManager,
      *,
      on_before_ingest: Optional[Callable[[], None]] = None,
      deferred_rollback_out: Optional[list[str]] = None,
      deferred_sibling_out: Optional[list[str]] = None,
  ) -> list[str]:
    """Ingests ready per-stage `result_<stage>.json` receipts in topo order."""
    latest_stamp = engine.latest_stamps_by_stage(passport.stamps)
    # For each currently-DISPATCHED stage, scan all trailing SUBAGENT_DISPATCH
    # batch IDs since its last non-dispatch stamp (newest first) so coalescing
    # to a fresh batch ID never strands an earlier in-flight receipt.
    stage_dids: dict[str, list[str]] = {}
    for s_name in ordered_stages:
      st = latest_stamp.get(s_name)
      if st is None or not engine.is_subagent_dispatch_stamp(st):
        continue
      dids_for_stage = engine.trailing_dispatch_ids(passport.stamps, s_name)
      if dids_for_stage:
        stage_dids[s_name] = dids_for_stage
    if not stage_dids:
      return []
    dispatch_dir = subagent_dispatch.dispatch_dir_for_run(
        pm.resolved_path, create_root=False
    )
    receipts_by_stage: dict[str, subagent_dispatch.SubagentDispatchReceipt] = {}
    for s_name in ordered_stages:
      if s_name not in stage_dids:
        continue
      for did in stage_dids[s_name]:
        recs = subagent_dispatch.read_dispatch_receipts(
            dispatch_dir, did, [s_name]
        )
        candidate = recs.get(s_name)
        if candidate is not None:
          receipts_by_stage[s_name] = candidate
          break
    ingested: list[str] = []
    ready_stages = [s for s in ordered_stages if s in receipts_by_stage]
    stop_before_python = runner.stop_before_python
    if stop_before_python:
      # Evaluate rollback-bearing stages first so if any receipt defers a
      # rollback, failing siblings stay DISPATCHED alongside it and host-shell
      # `resume` ingests all failures atomically without auto-rearming siblings.
      rb_stages = [
          s
          for s in ready_stages
          if engine.has_rollback_action(runner.get_stage(s))
      ]
      non_rb_stages = [
          s
          for s in ready_stages
          if not engine.has_rollback_action(runner.get_stage(s))
      ]
      stage_passes: list[tuple[list[str], bool]] = [
          (rb_stages, True),
          (non_rb_stages, False),
      ]
    else:
      stage_passes = [(ready_stages, True)]

    deferred_rb_seen = bool(deferred_rollback_out)
    for stage_list, record_deferred in stage_passes:
      allow_failure = not (
          stop_before_python and not record_deferred and deferred_rb_seen
      )
      for s_name in stage_list:
        receipt = receipts_by_stage[s_name]
        if not ingested and on_before_ingest is not None:
          on_before_ingest()
        stage_notifications: list[tuple[str, str]] = []
        try:
          runner.commit_subagent_result(
              s_name,
              passport,
              status=receipt.status,
              output=receipt.output,
              error=receipt.error,
              conversation_ids=receipt.conversation_ids,
              elapsed_seconds=receipt.elapsed_seconds,
              allow_failure=allow_failure,
              pending_notifications=stage_notifications,
          )
        except engine.RollbackDeferredError:
          if record_deferred:
            deferred_rb_seen = True
          if (
              record_deferred
              and deferred_rollback_out is not None
              and s_name not in deferred_rollback_out
          ):
            deferred_rollback_out.append(s_name)
          elif (
              not record_deferred
              and deferred_sibling_out is not None
              and s_name not in deferred_sibling_out
          ):
            deferred_sibling_out.append(s_name)
          continue
        pm.save_passport(passport)
        for title, msg in stage_notifications:
          engine.send_notification(title, msg)
        ingested.append(s_name)
    return ingested

  def _fail_dispatch_preparation(
      self,
      runner: engine.LightflowEngine,
      passport: schema.Passport,
      pm: PassportManager,
      failures: list[str],
      *,
      bundle: Optional[subagent_dispatch.SubagentDispatchBundle] = None,
  ) -> NoReturn:
    """Notifies, prints, records JSON, and raises for dispatch prep failures."""
    headline = (
        "Lightflow failed while preparing subagent dispatch:"
        f" {'; '.join(failures)}"
    )
    self._send_status_notification(runner, passport, headline, is_failed=True)
    print(f"\n{headline}")
    if bundle is not None:
      print(
          f"  Also dispatched subagent stage(s) [{bundle.dispatch_id}]:"
          f" {', '.join(bundle.stage_names)}"
      )
      print(f"  Dispatch manifest: {bundle.manifest_path}")
    self._record_passport_json_result(
        runner,
        [s.name for s in runner.lightflow.stages],
        passport,
        pm,
        state="FAILED",
        error=headline,
        bundle=bundle,
    )
    raise LightflowRunFailedError(headline, already_reported=True)

  def _flush_prep_failures(
      self,
      runner: engine.LightflowEngine,
      passport: schema.Passport,
      pm: PassportManager,
      failures: list[str],
      notifs: list[tuple[str, str]],
      *,
      fail_immediately: bool,
  ) -> None:
    """Persists prep failures, flushes notifications, and optionally raises."""
    pm.save_passport(passport)
    for title, msg in notifs:
      engine.send_notification(title, msg)
    if fail_immediately:
      self._fail_dispatch_preparation(runner, passport, pm, failures)

  def _materialize_dispatched_bundle(
      self,
      runner: engine.LightflowEngine,
      passport: schema.Passport,
      pm: PassportManager,
      dispatched: list[str],
      *,
      max_concurrency: Optional[int],
      max_poll_wait_seconds: Optional[int] = None,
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
    latest_stamp = engine.latest_stamps_by_stage(passport.stamps)
    dids = sorted(
        {
            getattr(latest_stamp[s], "dispatch_id", "") or ""
            for s in dispatched
            if s in latest_stamp and getattr(latest_stamp[s], "dispatch_id", "")
        },
        key=lambda d: (subagent_dispatch.dispatch_sequence_number(d), d),
    )
    prior_inflight = [
        s for s in dispatched if not runner.has_pending_subagent_request(s)
    ]
    dispatch_dir = subagent_dispatch.dispatch_dir_for_run(
        pm.resolved_path, prior_inflight_stages=prior_inflight
    )
    resume_cmd = state_lib.continue_command(
        runner,
        pm.workflow_id,
        include_lightflow=not passport.lightflow_path,
    )
    explicit_state_dir = bool(getattr(runner, "cli_state_dir", None))
    resume_argv = state_lib.continue_exec_argv(
        runner,
        pm.workflow_id,
        include_lightflow=not passport.lightflow_path,
        max_concurrency=max_concurrency,
        max_poll_wait_seconds=max_poll_wait_seconds,
    )
    chain_env = subagent_dispatch.active_chain_env(
        explicit_state_dir=explicit_state_dir
    )
    try:
      resume_cwd = os.getcwd()
    except OSError:
      resume_cwd = ""
    eff_mc = engine.effective_max_concurrency(runner.lightflow, max_concurrency)

    bundle: Optional[subagent_dispatch.SubagentDispatchBundle] = None
    requests: list[subagent_dispatch.SubagentDispatchRequest] = []
    # Single pre-pass fail-closed check: any dispatched stage with declared
    # protected_paths must already carry a valid, complete pre-dispatch
    # baseline snapshot.
    stop_before_python = runner.stop_before_python
    n_dispatched_in = len(dispatched)
    (
        dispatched,
        baseline_failures,
        baseline_payload,
        prep_rb_notifs,
    ) = _verify_dispatched_protected_baselines(runner, passport, dispatched)
    baseline_deferred = (
        len(dispatched) + len(baseline_failures) < n_dispatched_in
    )
    if baseline_failures and (
        not dispatched or (stop_before_python and baseline_deferred)
    ):
      self._flush_prep_failures(
          runner,
          passport,
          pm,
          baseline_failures,
          prep_rb_notifs,
          fail_immediately=fail_immediately,
      )
      return None
    if stop_before_python and baseline_deferred:
      return None

    if not baseline_failures:
      reused = _try_reuse_existing_bundle(
          runner,
          dispatch_dir,
          dids,
          dispatched,
          eff_mc=eff_mc,
          resume_cmd=resume_cmd,
          resume_argv=resume_argv,
          resume_cwd=resume_cwd,
          state_dir=pm.resolved_path,
          chain_env=chain_env,
      )
      if reused is not None:
        bundle, requests = reused

    if bundle is None:
      if len(dids) == 1 and not _bundle_exists_on_disk(dispatch_dir, dids[0]):
        dispatch_id = dids[0]
      elif dids and not _bundle_exists_on_disk(dispatch_dir, dids[-1]):
        dispatch_id = dids[-1]
      else:
        dispatch_id = subagent_dispatch.next_dispatch_id(passport)

      payload_dict = (
          baseline_payload
          if baseline_payload is not None
          else engine.payload_to_dict(passport.payload)
      )
      prep_failures: list[str] = list(baseline_failures)
      prep_deferred = False
      for s_name in dispatched:
        st_proto = runner.get_stage(s_name)
        req = runner.consume_pending_subagent_request(s_name)
        if req is None:
          rep_attempt, rep_feedback = engine.latest_subagent_repair_feedback(
              passport, s_name, across_dispatches=True
          )
          if st_proto is not None and st_proto.subagent_action:
            rep_max = engine.effective_subagent_max_repairs(
                st_proto.subagent_action
            )
          else:
            rep_max = 0
          try:
            req = runner.build_subagent_dispatch_request(
                s_name,
                payload_dict,
                repair_attempt=rep_attempt,
                repair_max=rep_max if rep_attempt > 0 else 0,
                repair_feedback=rep_feedback,
                stage_statuses=runner.ancestor_stage_statuses(passport, s_name),
            )
          except Exception as e:  # pylint: disable=broad-exception-caught
            try:
              err_text = runner.record_subagent_failure(
                  s_name,
                  st_proto,
                  passport,
                  payload_dict,
                  f"Subagent action dispatch preparation failed: {e}",
                  run_rollback=rep_attempt > 0,
                  pending_notifications=prep_rb_notifs,
                  announce=False,
              )
            except engine.RollbackDeferredError:
              runner.record_stopped_before_python_stage(
                  s_name, is_rollback=True
              )
              prep_deferred = True
              continue
            prep_failures.append(f"{s_name}: {err_text}")
            continue
        requests.append(req)
      if stop_before_python and prep_deferred:
        if prep_failures:
          self._flush_prep_failures(
              runner,
              passport,
              pm,
              prep_failures,
              prep_rb_notifs,
              fail_immediately=fail_immediately,
          )
        return None
      target_stages = [req.stage_name for req in requests]
      if target_stages:
        updated = _stamp_coalesced_dispatches(
            runner, passport, latest_stamp, target_stages, dispatch_id
        )
        if updated or prep_failures:
          pm.save_passport(passport)
          for title, msg in prep_rb_notifs:
            engine.send_notification(title, msg)
        bundle = subagent_dispatch.write_dispatch_bundle(
            dispatch_dir,
            dispatch_id,
            runner.lightflow.name,
            requests,
            max_concurrency=eff_mc,
            resume_command=resume_cmd,
            fresh_batch_dir=True,
            explicit_state_dir=explicit_state_dir,
            resume_argv=resume_argv,
            resume_cwd=resume_cwd,
            state_dir=pm.resolved_path,
            chain_env=chain_env,
        )
      elif prep_failures:
        pm.save_passport(passport)
        for title, msg in prep_rb_notifs:
          engine.send_notification(title, msg)

      if prep_failures:
        if not fail_immediately:
          if bundle is None:
            return None
          return bundle, requests, resume_cmd, eff_mc
        self._fail_dispatch_preparation(
            runner, passport, pm, prep_failures, bundle=bundle
        )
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
        runner.lightflow.name,
        bundle,
        requests,
        resume_command=resume_cmd,
        max_concurrency=eff_mc,
        explicit_state_dir=bool(getattr(runner, "cli_state_dir", None)),
        state_dir=getattr(runner, "state_dir", "") or "",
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
