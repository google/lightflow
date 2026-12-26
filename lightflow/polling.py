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

"""Polling-policy stage execution, tick coordination, and yielding."""

from __future__ import annotations

import contextlib
import copy
import dataclasses
import math
import threading
import time
import traceback
from typing import Any, Callable, Collection, Mapping, Optional, Sequence, TYPE_CHECKING

# pylint: disable=g-import-not-at-top,g-bad-import-order
try:
  from . import cel_lite
  from . import compiler as compiler_lib
  from . import executor as executor_lib
  from . import notifications
  from . import payload as payload_lib
  from . import schema
except ImportError:
  from lightflow import cel_lite  # pyrefly: ignore[missing-import]
  from lightflow import compiler as compiler_lib  # pyrefly: ignore[missing-import]
  from lightflow import executor as executor_lib  # pyrefly: ignore[missing-import]
  from lightflow import notifications  # pyrefly: ignore[missing-import]
  from lightflow import payload as payload_lib  # pyrefly: ignore[missing-import]
  from lightflow import schema  # pyrefly: ignore[missing-import]
# pylint: enable=g-import-not-at-top,g-bad-import-order

# pylint: disable=protected-access
EngineError = cel_lite.EngineError
StageTimeoutError = cel_lite.StageTimeoutError
evaluate_cel = cel_lite.evaluate_cel
effective_waiting_instructions_expr = (
    compiler_lib.effective_waiting_instructions_expr
)
add_stamp = payload_lib.add_stamp
payload_to_dict = payload_lib.payload_to_dict
_COMPLETED = payload_lib._COMPLETED
_FAILED = payload_lib._FAILED
_RunCancelledError = executor_lib._RunCancelledError
_raise_if_cancelled = executor_lib._raise_if_cancelled
_StageOutcome = executor_lib._StageOutcome

_POLL_HEARTBEAT_INTERVAL_SECONDS = 600.0


def _format_poll_elapsed(seconds: float) -> str:
  """Formats elapsed polling duration compactly for console heartbeats."""
  whole = max(0, int(seconds))
  if whole < 60:
    return f"{whole}s"
  minutes, secs = divmod(whole, 60)
  if minutes < 60:
    return f"{minutes}m" if secs == 0 or minutes >= 5 else f"{minutes}m {secs}s"
  hours, mins = divmod(minutes, 60)
  return f"{hours}h {mins}m" if mins else f"{hours}h"


def poll_tick_budget(
    stage_timeout: Optional[int], budget_left: Optional[float]
) -> tuple[Optional[int], bool]:
  """Bounds one polling tick by the polling budget and the stage timeout.

  A tick is bounded by whatever is left of `polling_policy.timeout_seconds` so
  a hung tick cannot outlive the documented polling budget, and by
  `stage.timeout_seconds` when that is tighter. The budget is rounded up to a
  whole second and never below one, so a nearly spent budget still gets its
  last tick instead of a zero timeout that would run unbounded.

  Args:
    stage_timeout: `stage.timeout_seconds`, or None when unset.
    budget_left: Seconds left of the polling budget, or None when unbounded.

  Returns:
    `(tick_timeout, budget_bound)`: the timeout to run the tick under (None
    for unbounded) and whether the polling budget is the binding bound. The
    caller yields on a budget-bound timeout (like running out of budget
    between ticks) and fails on a stage-bound one (like any stage timeout).
  """
  stage_bound = stage_timeout if stage_timeout and stage_timeout > 0 else None
  if budget_left is None:
    return stage_bound, False
  budget = max(1, math.ceil(budget_left))
  if stage_bound is not None and stage_bound < budget:
    return stage_bound, False
  return budget, True


@dataclasses.dataclass(frozen=True)
class _PollConfig:
  """Resolved polling runtime thresholds and tick action for one stage."""

  action: schema.PythonAction
  interval: int
  timeout: int
  max_attempts: int
  tick_timeout: Optional[int]
  yield_after_first_tick: bool
  wait_cap_active: bool
  max_poll_wait_seconds: Optional[int]


def _resolve_poll_config(
    stage_name: str,
    stage: schema.Stage,
    max_poll_wait_seconds: Optional[int],
) -> tuple[Optional[_PollConfig], Optional[_StageOutcome]]:
  """Resolves polling limits and tick action, or returns a FAILED outcome."""
  policy = stage.polling_policy
  assert policy is not None
  # pylint: disable=g-long-ternary
  interval = (
      policy.interval_seconds
      if policy.HasField("interval_seconds")
      and policy.interval_seconds is not None
      else 30
  )
  timeout = (
      policy.timeout_seconds
      if policy.HasField("timeout_seconds")
      and policy.timeout_seconds is not None
      else 3600
  )
  # pylint: enable=g-long-ternary
  yield_after_first_tick = False
  wait_cap_active = False
  if max_poll_wait_seconds is not None:
    if max_poll_wait_seconds <= 0:
      yield_after_first_tick = True
    elif timeout <= 0 or max_poll_wait_seconds < timeout:
      timeout = max_poll_wait_seconds
      wait_cap_active = True
  if (
      policy.HasField("poll_tick_action")
      and policy.poll_tick_action is not None
  ):
    action = policy.poll_tick_action
  elif stage.HasField("python_action") and stage.python_action is not None:
    action = stage.python_action
  else:
    err_msg = (
        f"Stage '{stage_name}' has a polling policy but defines no"
        " execution actions."
    )
    return None, _StageOutcome(
        stage_name=stage_name,
        status=_FAILED,
        message=err_msg,
        error=EngineError(err_msg),
    )
  return (
      _PollConfig(
          action=action,
          interval=interval,
          timeout=timeout,
          max_attempts=policy.max_attempts or 0,
          tick_timeout=(
              stage.timeout_seconds
              if stage.HasField("timeout_seconds")
              else None
          ),
          yield_after_first_tick=yield_after_first_tick,
          wait_cap_active=wait_cap_active,
          max_poll_wait_seconds=max_poll_wait_seconds,
      ),
      None,
  )


def _format_poll_yield_message(
    stage_name: str,
    cfg: _PollConfig,
    elapsed: float,
    *,
    in_flight: bool,
    last_progress_msg: str,
) -> str:
  """Formats the human-readable POLL_YIELD message for `stage_name`."""
  progress_note = (
      f" (last progress: {last_progress_msg})" if last_progress_msg else ""
  )
  if in_flight:
    if cfg.wait_cap_active:
      reason_text = (
          f"reached --max_poll_wait_seconds={cfg.max_poll_wait_seconds} after"
          f" {elapsed:.1f}s"
      )
    else:
      reason_text = f"polling timed out after {elapsed:.1f}s"
    return (
        f"Stage '{stage_name}' {reason_text} while a poll tick was still"
        f" running{progress_note}. Yielding control back to operator/agent."
        " State is preserved; the tick's worker thread ends with this process."
    )
  if cfg.yield_after_first_tick:
    return (
        f"Stage '{stage_name}' reached --max_poll_wait_seconds=0 after 1"
        f" probe{progress_note}. Yielding control back to operator/agent. State"
        " is preserved."
    )
  if cfg.timeout > 0 and elapsed >= cfg.timeout:
    if cfg.wait_cap_active:
      return (
          f"Stage '{stage_name}' reached"
          f" --max_poll_wait_seconds={cfg.max_poll_wait_seconds} after"
          f" {elapsed:.1f}s{progress_note}. Yielding control back to"
          " operator/agent. State is preserved."
      )
    return (
        f"Stage '{stage_name}' polling timed out after {elapsed:.1f}s waiting"
        f" for external condition{progress_note}. Yielding control back to"
        " operator/agent. State is preserved."
    )
  return (
      f"Stage '{stage_name}' polling exceeded max attempts"
      f" ({cfg.max_attempts}){progress_note}. Yielding control back to"
      " operator/agent. State is preserved."
  )


class _PollProgressReporter:
  """Deduplicates identical poll tick progress lines with periodic heartbeats."""

  def __init__(
      self,
      stage_name: str,
      start_time: float,
      cancel_event: Optional[threading.Event],
  ) -> None:
    self._stage_name = stage_name
    self._start_time = start_time
    self._cancel_event = cancel_event
    self._last_printed_msg: Optional[str] = None
    self._last_print_time = start_time
    self._suppressed_ticks = 0

  def flush_suppressed(self, elapsed: float) -> None:
    """Emits a summary line if consecutive identical ticks were suppressed."""
    if self._suppressed_ticks > 0 and (
        self._cancel_event is None or not self._cancel_event.is_set()
    ):
      notifications.safe_print(
          f"  ⏳ [{self._stage_name}] ({self._suppressed_ticks} identical"
          f" tick(s) suppressed, {_format_poll_elapsed(elapsed)} elapsed)",
          flush=True,
      )
      self._suppressed_ticks = 0

  def emit_tick(self, attempts: int, redacted_msg: str, now: float) -> None:
    """Prints a new progress message or a periodic heartbeat."""
    if not redacted_msg or (
        self._cancel_event is not None and self._cancel_event.is_set()
    ):
      return
    elapsed = now - self._start_time
    if attempts == 1 or redacted_msg != self._last_printed_msg:
      self.flush_suppressed(elapsed)
      notifications.safe_print(
          f"  ⏳ [{self._stage_name}] {redacted_msg}", flush=True
      )
      self._last_printed_msg = redacted_msg
      self._last_print_time = now
      return
    self._suppressed_ticks += 1
    if now - self._last_print_time >= _POLL_HEARTBEAT_INTERVAL_SECONDS:
      notifications.safe_print(
          f"  ⏳ [{self._stage_name}] still waiting ({attempts} ticks,"
          f" {_format_poll_elapsed(elapsed)} elapsed): {redacted_msg}",
          flush=True,
      )
      self._suppressed_ticks = 0
      self._last_print_time = now


class PollingMixin:
  """Mixin providing `polling_policy` tick callbacks, worker loop, and yield."""

  if TYPE_CHECKING:
    # pylint: disable=unused-argument,missing-function-docstring
    lightflow: schema.Lightflow
    strict_expressions: bool
    _static_secret_values: tuple[str, ...]

    def redact_text(
        self,
        text: str,
        *payload_dicts: dict[str, Any],
        stage_outputs: Sequence[dict[str, Any]] = (),
        extra_secret_values: Collection[str] = (),
    ) -> str:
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

    def _commit_stage_payload(
        self,
        passport: schema.Passport,
        payload_dict: dict[str, Any],
        stage_name: str,
        stage_output: dict[str, Any],
        *,
        replace: bool,
        warn_collisions: bool = True,
        outputs_only: Optional[bool] = None,
        pre_payload: Optional[dict[str, Any]] = None,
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

    def snapshot_stage_protected_paths(self, stage_name: str) -> dict[str, str]:
      ...

    def verify_protected_baseline_error(
        self,
        stage_name: str,
        baseline: dict[str, str],
        *,
        stage_label: str = "stage",
        also: bool = False,
        parenthesized: bool = False,
    ) -> tuple[Optional[str], Optional[EngineError]]:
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
        run_rollback: bool = True,
    ) -> _StageOutcome:
      ...

    def _execute_action_with_timeout(
        self,
        stage_name: str,
        action: schema.PythonAction,
        payload_dict: dict[str, Any],
        timeout: Optional[int] = None,
        *,
        cancel_event: Optional[threading.Event] = None,
        include_self_output: bool = False,
    ) -> tuple[dict[str, Any], str]:
      ...

    def evaluate_stage_post_condition(
        self,
        stage_name: str,
        payload_view: dict[str, Any],
        *,
        extra_redaction_payloads: Sequence[dict[str, Any]] = (),
        stage_statuses: Optional[Mapping[str, str]] = None,
    ) -> None:
      ...

    def _sleep_or_cancel(
        self, seconds: float, cancel_event: Optional[threading.Event]
    ) -> None:
      ...

    # pylint: enable=unused-argument,missing-function-docstring

  def _make_poll_callbacks(
      self,
      passport: schema.Passport,
      pending_stamp: schema.Stamp,
      save_callback: Optional[Callable[[schema.Passport], None]] = None,
      *,
      lock: Optional[contextlib.AbstractContextManager[Any]] = None,
      cancel_event: Optional[threading.Event] = None,
  ) -> tuple[
      Callable[[str, dict[str, Any], str], None],
      Callable[[str, str], None],
  ]:
    """Creates coordinated tick and waiting-instructions callbacks."""

    def on_poll_tick(
        s_name: str,
        new_payload: dict[str, Any],
        message: str,
    ) -> None:
      with lock if lock is not None else contextlib.nullcontext():
        _raise_if_cancelled(cancel_event)
        p_dict = payload_to_dict(passport.payload)
        if message and self.lightflow.secret_keys:
          # Redact against both pre-mutation `p_dict` (for overwritten secrets)
          # and `new_payload` (for secrets introduced on this tick).
          message = self.redact_text(
              message, p_dict, stage_outputs=(new_payload,)
          )
        self._commit_stage_payload(
            passport,
            p_dict,
            s_name,
            new_payload,
            replace=False,
            warn_collisions=True,
        )
        if message:
          pending_stamp.message = message
        if save_callback:
          save_callback(passport)

    def on_poll_instructions(s_name: str, waiting_instr: str) -> None:
      del s_name
      with lock if lock is not None else contextlib.nullcontext():
        _raise_if_cancelled(cancel_event)
        if waiting_instr != pending_stamp.instructions:
          pending_stamp.instructions = waiting_instr
          if save_callback:
            save_callback(passport)

    return on_poll_tick, on_poll_instructions

  def _evaluate_poll_waiting_instructions(
      self,
      stage_name: str,
      stage: schema.Stage,
      policy: schema.PollingPolicy,
      local_payload: dict[str, Any],
      *,
      secret_snapshots: Sequence[dict[str, Any]],
      ancestor_statuses: Optional[Mapping[str, str]],
      cancel_event: Optional[threading.Event],
  ) -> tuple[str, Optional[_StageOutcome]]:
    """Evaluates optional waiting guidance, returning `(text, fail_outcome)`."""
    if not (
        policy.waiting_instructions or policy.waiting_instructions_template
    ):
      return "", None
    try:
      wait_expr = effective_waiting_instructions_expr(policy)
      evaluated_wait = evaluate_cel(
          wait_expr,
          local_payload,
          strict=self.strict_expressions,
          stage_statuses=ancestor_statuses,
      )
      waiting_instr = (
          str(evaluated_wait).strip() if evaluated_wait is not None else ""
      )
    except Exception as e:  # pylint: disable=broad-exception-caught
      return "", self._fail_outcome(
          stage_name,
          stage,
          local_payload,
          "Waiting instructions evaluation failed:"
          f" {e}\n{traceback.format_exc()}",
          cancel_event=cancel_event,
          extra_redaction_payloads=secret_snapshots,
      )
    if waiting_instr and (
        self.lightflow.secret_keys or self._static_secret_values
    ):
      waiting_instr = self.redact_text(
          waiting_instr, local_payload, *secret_snapshots
      )
    return waiting_instr, None

  def _run_polling_worker(
      self,
      stage_name: str,
      stage: schema.Stage,
      input_snapshot: dict[str, Any],
      *,
      on_poll_tick: Callable[[str, dict[str, Any], str], None],
      on_poll_instructions: Optional[Callable[[str, str], None]] = None,
      max_poll_wait_seconds: Optional[int] = None,
      cancel_event: Optional[threading.Event] = None,
      ancestor_statuses: Optional[Mapping[str, str]] = None,
  ) -> _StageOutcome:
    """Executes a `polling_policy` stage, coordinating Passport updates via callbacks."""
    policy = stage.polling_policy
    assert policy is not None
    cfg, cfg_error = _resolve_poll_config(
        stage_name, stage, max_poll_wait_seconds
    )
    if cfg_error is not None:
      return cfg_error
    assert cfg is not None

    local_payload = input_snapshot
    secret_tracker = payload_lib.SecretSnapshotTracker(
        self.lightflow.secret_keys, input_snapshot
    )
    start_time = time.monotonic()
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
          extra_redaction_payloads=secret_tracker.snapshots,
          run_rollback=False,
      )
    attempts = 0
    progress_reporter = _PollProgressReporter(
        stage_name, start_time, cancel_event
    )
    last_progress_msg = ""
    last_waiting_instr = ""

    def _commit_poll_tick(
        new_payload: dict[str, Any], redacted_tick_msg: str
    ) -> None:
      nonlocal last_progress_msg
      on_poll_tick(stage_name, new_payload, redacted_tick_msg)
      self.apply_stage_result(
          local_payload, stage_name, new_payload, replace=False
      )
      if redacted_tick_msg:
        last_progress_msg = redacted_tick_msg

    def _build_poll_yield_outcome(
        elapsed: float,
        *,
        in_flight: bool = False,
        waiting_instr: str = "",
    ) -> _StageOutcome:
      progress_reporter.flush_suppressed(elapsed)
      err_msg = _format_poll_yield_message(
          stage_name,
          cfg,
          elapsed,
          in_flight=in_flight,
          last_progress_msg=last_progress_msg,
      )
      instr = last_waiting_instr if in_flight else waiting_instr
      if self.lightflow.secret_keys or self._static_secret_values:
        err_msg = self.redact_text(
            err_msg, local_payload, *secret_tracker.snapshots
        )
        if instr:
          instr = self.redact_text(
              instr, local_payload, *secret_tracker.snapshots
          )
      return _StageOutcome(
          stage_name=stage_name,
          status=_FAILED,
          message=err_msg,
          instructions=instr,
          is_poll_yield=True,
      )

    def _check_poll_protected(
        prefix: str = "",
        *,
        live_workers: Collection[threading.Thread] = (),
    ) -> Optional[_StageOutcome]:
      prot_msg, prot_err = self.verify_protected_baseline_error(
          stage_name, protected_baseline
      )
      if not prot_msg:
        return None
      return self._fail_outcome(
          stage_name,
          stage,
          local_payload,
          f"{prefix}{prot_msg}",
          live_workers=live_workers,
          error=prot_err,
          cancel_event=cancel_event,
          extra_redaction_payloads=secret_tracker.snapshots,
      )

    while True:
      _raise_if_cancelled(cancel_event)
      attempts += 1
      budget_left = (
          cfg.timeout - (time.monotonic() - start_time)
          if cfg.timeout > 0 and not cfg.yield_after_first_tick
          else None
      )
      tick_budget, budget_bound = poll_tick_budget(
          cfg.tick_timeout, budget_left
      )
      try:
        new_payload, message = self._execute_action_with_timeout(
            stage_name,
            cfg.action,
            local_payload,
            timeout=tick_budget,
            cancel_event=cancel_event,
            include_self_output=True,
        )
      except Exception as e:  # pylint: disable=broad-exception-caught
        if cancel_event is not None and cancel_event.is_set():
          raise _RunCancelledError() from None
        tick_worker = getattr(e, "worker", None)
        tick_workers = [tick_worker] if tick_worker else ()
        if isinstance(e, StageTimeoutError) and budget_bound:
          tamper_outcome = _check_poll_protected(live_workers=tick_workers)
          if tamper_outcome is not None:
            return tamper_outcome
          return _build_poll_yield_outcome(
              time.monotonic() - start_time, in_flight=True
          )
        tamper_outcome = _check_poll_protected(
            f"Polling tick failed: {e}. ", live_workers=tick_workers
        )
        if tamper_outcome is not None:
          return tamper_outcome
        return self._fail_outcome(
            stage_name,
            stage,
            local_payload,
            f"Polling tick failed: {e}\n{traceback.format_exc()}",
            live_workers=tick_workers,
            cancel_event=cancel_event,
            extra_redaction_payloads=secret_tracker.snapshots,
        )

      secret_tracker.record(new_payload)
      tamper_outcome = _check_poll_protected()
      if tamper_outcome is not None:
        return tamper_outcome

      if (self.lightflow.secret_keys or self._static_secret_values) and message:
        redacted_tick_msg = self.redact_text(
            message,
            local_payload,
            *secret_tracker.snapshots,
            stage_outputs=(
                (new_payload,) if isinstance(new_payload, dict) else ()
            ),
        )
      else:
        redacted_tick_msg = message

      tentative_payload = copy.deepcopy(local_payload)
      self.apply_stage_result(
          tentative_payload, stage_name, new_payload, replace=False
      )
      try:
        condition_passed = evaluate_cel(
            policy.condition,
            tentative_payload,
            strict=self.strict_expressions,
            stage_statuses=ancestor_statuses,
        )
      except Exception as e:  # pylint: disable=broad-exception-caught
        _commit_poll_tick(new_payload, redacted_tick_msg)
        return self._fail_outcome(
            stage_name,
            stage,
            local_payload,
            f"Condition evaluation failed: {e}\n{traceback.format_exc()}",
            cancel_event=cancel_event,
            extra_redaction_payloads=secret_tracker.snapshots,
        )

      if condition_passed:
        if stage.post_condition:
          try:
            self.evaluate_stage_post_condition(
                stage_name,
                tentative_payload,
                extra_redaction_payloads=(
                    local_payload,
                    *secret_tracker.snapshots,
                ),
                stage_statuses=ancestor_statuses,
            )
          except ValueError as e:
            return self._fail_outcome(
                stage_name,
                stage,
                tentative_payload,
                str(e),
                cancel_event=cancel_event,
                extra_redaction_payloads=(
                    local_payload,
                    *secret_tracker.snapshots,
                ),
            )
        _commit_poll_tick(new_payload, redacted_tick_msg)
        if redacted_tick_msg:
          completed_msg = (
              f"Polling condition met after {attempts} attempts:"
              f" {redacted_tick_msg}"
          )
        else:
          completed_msg = f"Polling condition met after {attempts} attempts."
        return _StageOutcome(
            stage_name=stage_name,
            status=_COMPLETED,
            message=completed_msg,
            info_message=redacted_tick_msg,
        )

      _commit_poll_tick(new_payload, redacted_tick_msg)

      waiting_instr, wait_fail = self._evaluate_poll_waiting_instructions(
          stage_name,
          stage,
          policy,
          local_payload,
          secret_snapshots=secret_tracker.snapshots,
          ancestor_statuses=ancestor_statuses,
          cancel_event=cancel_event,
      )
      if wait_fail is not None:
        return wait_fail
      if waiting_instr != last_waiting_instr:
        last_waiting_instr = waiting_instr
        if on_poll_instructions is not None:
          on_poll_instructions(stage_name, waiting_instr)

      now = time.monotonic()
      elapsed = now - start_time
      progress_reporter.emit_tick(attempts, redacted_tick_msg, now)

      if (
          cfg.yield_after_first_tick
          or (cfg.timeout > 0 and elapsed >= cfg.timeout)
          or (cfg.max_attempts > 0 and attempts >= cfg.max_attempts)
      ):
        return _build_poll_yield_outcome(elapsed, waiting_instr=waiting_instr)

      sleep_for = (
          min(cfg.interval, max(0.0, cfg.timeout - elapsed))
          if cfg.timeout > 0
          else cfg.interval
      )
      self._sleep_or_cancel(sleep_for, cancel_event)

  def _yield_polling_stage(
      self,
      stage_name: str,
      passport: schema.Passport,
      payload_dict: dict[str, Any],
      err_msg: str,
      *,
      waiting_instructions: str = "",
      pending_notifications: Optional[list[tuple[str, str]]] = None,
  ) -> schema.Passport:
    """Stamps a POLL_YIELD and hands control back to the operator/agent."""
    yield_stamp = add_stamp(
        passport,
        stage_name,
        _FAILED,
        err_msg,
        reason=schema.Stamp.POLL_YIELD,
    )
    if waiting_instructions:
      yield_stamp.instructions = waiting_instructions
    notifications.safe_print(
        f"  ⏳ [{stage_name}] {self._redact(err_msg, payload_dict)}",
        flush=True,
    )
    self._emit_notification(
        f"Stage Waiting: {stage_name}",
        f"⏳ {stage_name}: waiting for an external condition",
        pending_notifications,
    )
    return passport
