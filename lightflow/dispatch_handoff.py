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

from collections.abc import Callable
import os
from typing import Any, Optional, TYPE_CHECKING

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

# pylint: disable=protected-access
LightflowRunFailedError = state_lib.LightflowRunFailedError
LightflowSubagentDispatchedError = state_lib.LightflowSubagentDispatchedError
PassportManager = state_lib.PassportManager
_continue_command = state_lib._continue_command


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


class DispatchHandoffMixin:
  """Mixin handling exit-6 dispatch bundles, receipt ingest, and notifications."""

  if TYPE_CHECKING:
    _last_json_result: Optional[dict[str, Any]]

    # pylint: disable=unused-argument,missing-function-docstring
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
      ...

    # pylint: enable=unused-argument,missing-function-docstring

  def _send_status_notification(
      self,
      runner: engine.LightflowEngine,
      passport: schema.Passport,
      message: str,
      is_failed: bool = False,
  ) -> None:
    """Sends a concise status notification to the active conversation."""
    latest_stamp = {
        st.stage_name: st
        for st in passport.stamps
        if not engine.is_program_changed_stamp(st)
    }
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
    static_secrets = state_lib.collect_static_secret_values(
        runner.workflow.stages, runner.workflow.secret_keys
    )
    redacted_err = engine.redact_text_multi(
        str(exc),
        (engine.payload_to_dict(passport.payload),),
        runner.workflow.secret_keys,
        extra_secret_values=static_secrets,
    )
    self._send_status_notification(
        runner,
        passport,
        f"Execution Failed: {redacted_err}",
        is_failed=True,
    )
    engine.safe_print(f"\nExecution Failed: {redacted_err}")
    self._last_json_result = {
        "lightflow": runner.workflow.name,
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
  ) -> list[str]:
    """Ingests ready per-stage `result_<stage>.json` receipts in topo order."""
    latest_stamp = {
        st.stage_name: st
        for st in passport.stamps
        if not engine.is_program_changed_stamp(st)
    }
    # For each currently-DISPATCHED stage, scan all trailing SUBAGENT_DISPATCH
    # batch IDs since its last non-dispatch stamp (newest first) so coalescing
    # to a fresh batch ID never strands an earlier in-flight receipt.
    stage_dids: dict[str, list[str]] = {}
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
    for s_name in ordered_stages:
      receipt = receipts_by_stage.get(s_name)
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
    latest_stamp = {
        st.stage_name: st
        for st in passport.stamps
        if not engine.is_program_changed_stamp(st)
    }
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
    # Single pre-pass fail-closed check: any dispatched stage with declared
    # protected_paths must already carry a valid, complete pre-dispatch
    # baseline snapshot.
    baseline_failures: list[str] = []
    failed_baseline_stages: set[str] = set()
    baseline_payload: Optional[dict[str, Any]] = None
    prep_rb_notifs: list[tuple[str, str]] = []
    for s_name in dispatched:
      st_proto = runner.get_stage(s_name)
      expected_prot = (
          engine.effective_stage_protected_paths(runner.workflow, st_proto)
          if st_proto is not None
          else ()
      )
      if expected_prot:
        try:
          runner.validate_persisted_protected_baseline(
              s_name, passport, expected_prot
          )
        except engine.EngineError as be:
          runner.consume_pending_subagent_request(s_name)
          if s_name in passport.protected_path_snapshots:
            del passport.protected_path_snapshots[s_name]
          if baseline_payload is None:
            baseline_payload = engine.payload_to_dict(passport.payload)
          err_text = engine.redact_text_multi(
              f"Protected path verification failed: {be}",
              (baseline_payload,),
              runner.workflow.secret_keys,
              extra_secret_values=runner._static_secret_values,
          )
          failed_st = engine.add_stamp(
              passport,
              s_name,
              schema.StampStatus.FAILED,
              err_text,
          )
          if st_proto is not None:
            runner.run_rollback_if_defined(
                s_name,
                st_proto,
                passport,
                baseline_payload,
                failed_st,
                pending_notifications=prep_rb_notifs,
            )
          baseline_failures.append(f"{s_name}: {err_text}")
          failed_baseline_stages.add(s_name)
    if failed_baseline_stages:
      dispatched = [s for s in dispatched if s not in failed_baseline_stages]
      if not dispatched:
        pm.save_passport(passport)
        for title, msg in prep_rb_notifs:
          engine.send_notification(title, msg)
        if not fail_immediately:
          return None
        headline = (
            "Lightflow failed while preparing subagent dispatch:"
            f" {'; '.join(baseline_failures)}"
        )
        self._send_status_notification(
            runner, passport, headline, is_failed=True
        )
        print(f"\n{headline}")
        self._record_passport_json_result(
            runner,
            [s.name for s in runner.workflow.stages],
            passport,
            pm,
            state="FAILED",
            error=headline,
        )
        raise LightflowRunFailedError(headline, already_reported=True)

    has_fresh_pending = any(
        runner.has_pending_subagent_request(s_name) for s_name in dispatched
    )
    if len(dids) == 1 and not has_fresh_pending and not baseline_failures:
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
          for s_name in dispatched:
            runner.consume_pending_subagent_request(s_name)
          bundle = existing
          requests = loaded_reqs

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
            err_text = engine.redact_text_multi(
                f"Subagent action dispatch preparation failed: {e}",
                (payload_dict,),
                runner.workflow.secret_keys,
                extra_secret_values=runner._static_secret_values,
            )
            failed_st = engine.add_stamp(
                passport,
                s_name,
                schema.StampStatus.FAILED,
                err_text,
            )
            if s_name in passport.protected_path_snapshots:
              del passport.protected_path_snapshots[s_name]
            if rep_attempt > 0 and st_proto is not None:
              runner.run_rollback_if_defined(
                  s_name,
                  st_proto,
                  passport,
                  payload_dict,
                  failed_st,
                  pending_notifications=prep_rb_notifs,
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
            rep_attempt, _ = engine.latest_subagent_repair_feedback(
                passport, s_name, across_dispatches=True
            )
            st_proto = runner.get_stage(s_name)
            if st_proto is not None and st_proto.subagent_action:
              rep_max = engine.effective_subagent_max_repairs(
                  st_proto.subagent_action
              )
            else:
              rep_max = 0
            if rep_attempt > 0 and rep_max >= rep_attempt:
              rep_label = (
                  f" (repair {rep_attempt}/{rep_max},"
                  f" dispatch_id={dispatch_id})"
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
        if updated or prep_failures:
          pm.save_passport(passport)
          for title, msg in prep_rb_notifs:
            engine.send_notification(title, msg)
        bundle = subagent_dispatch.write_dispatch_bundle(
            dispatch_dir,
            dispatch_id,
            runner.workflow.name,
            requests,
            max_concurrency=eff_mc,
            resume_command=resume_cmd,
            fresh_batch_dir=True,
            explicit_state_dir=bool(getattr(runner, "cli_state_dir", None)),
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
        self._record_passport_json_result(
            runner,
            [s.name for s in runner.workflow.stages],
            passport,
            pm,
            state="FAILED",
            error=headline,
            bundle=bundle,
        )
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
        explicit_state_dir=bool(getattr(runner, "cli_state_dir", None)),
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
