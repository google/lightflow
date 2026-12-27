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

"""Bounded multi-threaded DAG coordinator for `max_concurrency > 1`."""

from __future__ import annotations

import contextlib
import graphlib
import queue
import threading
from typing import Any, Callable, Collection, Mapping, Optional, Protocol, TYPE_CHECKING

# pylint: disable=g-import-not-at-top,g-bad-import-order
try:
  from . import cel_lite
  from . import executor as executor_lib
  from . import payload as payload_lib
  from . import schema
  from . import subagent_dispatch
except ImportError:
  from lightflow import cel_lite  # pyrefly: ignore[missing-import]
  from lightflow import executor as executor_lib  # pyrefly: ignore[missing-import]
  from lightflow import payload as payload_lib  # pyrefly: ignore[missing-import]
  from lightflow import schema  # pyrefly: ignore[missing-import]
  from lightflow import subagent_dispatch  # pyrefly: ignore[missing-import]
# pylint: enable=g-import-not-at-top,g-bad-import-order

# pylint: disable=protected-access
EngineError = cel_lite.EngineError
StageTimeoutError = cel_lite.StageTimeoutError
OperatorActionSuspended = cel_lite.OperatorActionSuspended
SubagentDispatchSuspended = cel_lite.SubagentDispatchSuspended
_COMPLETED = payload_lib._COMPLETED
_SKIPPED = payload_lib._SKIPPED
_FAILED = payload_lib._FAILED
_PAUSED = payload_lib._PAUSED
is_poll_yield_stamp = payload_lib.is_poll_yield_stamp
latest_stamps_by_stage = payload_lib.latest_stamps_by_stage
is_subagent_dispatch_stamp = payload_lib.is_subagent_dispatch_stamp
_PrepKind = executor_lib._PrepKind
_PreparedStage = executor_lib._PreparedStage
_DeferredSubagentDispatch = executor_lib._DeferredSubagentDispatch
_StageOutcome = executor_lib._StageOutcome
is_gate_stage = executor_lib.is_gate_stage
is_polling_stage = executor_lib.is_polling_stage
is_subagent_stage = executor_lib.is_subagent_stage

if TYPE_CHECKING:
  # pylint: disable=unused-argument,missing-function-docstring

  class _ParallelEngineProtocol(Protocol):
    """Minimal engine interface consumed by `_ParallelRun`."""

    _deferred_subagent_dispatches: dict[str, _DeferredSubagentDispatch]
    _subagent_executor: Optional[
        Callable[[subagent_dispatch.SubagentDispatchRequest], dict[str, Any]]
    ]

    def _build_topological_sorter(self) -> graphlib.TopologicalSorter[str]:
      ...

    def get_stage(self, stage_name: str) -> Optional[schema.Stage]:
      ...

    def is_loop_collector(self, stage_name: str) -> bool:
      ...

    def _prepare_stage(
        self,
        stage_name: str,
        passport: schema.Passport,
        save_callback: Optional[Callable[[schema.Passport], None]] = None,
        *,
        pending_notifications: Optional[list[tuple[str, str]]] = None,
        dispatch_id: str = "",
    ) -> tuple[_PrepKind, Optional[_PreparedStage]]:
      ...

    def _run_prepared_stage(
        self,
        stage_name: str,
        input_snapshot: dict[str, Any],
        *,
        subagent_request: Optional[
            subagent_dispatch.SubagentDispatchRequest
        ] = None,
        initial_repair_attempt: int = 0,
        secret_redaction_values: Collection[str] = (),
        initial_protected_baseline: Optional[dict[str, str]] = None,
        ancestor_statuses: Optional[Mapping[str, str]] = None,
        on_poll_tick: Optional[
            Callable[[str, dict[str, Any], str], None]
        ] = None,
        on_poll_instructions: Optional[Callable[[str, str], None]] = None,
        max_poll_wait_seconds: Optional[int] = None,
        cancel_event: Optional[threading.Event] = None,
    ) -> _StageOutcome:
      ...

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
      ...

    def _commit_stage_outcome(
        self,
        outcome: _StageOutcome,
        passport: schema.Passport,
        *,
        pending_notifications: Optional[list[tuple[str, str]]] = None,
    ) -> schema.Passport:
      ...

    def _ensure_failed_stamp(
        self,
        passport: schema.Passport,
        stage_name: str,
        err: Exception,
    ) -> None:
      ...

    def record_stopped_before_python_stage(
        self, stage_name: str, *, is_rollback: bool = False
    ) -> None:
      ...

    def _discard_in_flight_pending_stamp(
        self, passport: schema.Passport, stage_name: str
    ) -> None:
      ...

    def _flush_notifications(
        self, pending_notifications: list[tuple[str, str]]
    ) -> None:
      ...

    def _parallel_import_scope(self) -> contextlib.AbstractContextManager[None]:
      ...

  # pylint: enable=unused-argument,missing-function-docstring


class _ParallelRun:
  """Per-run coordinator state for `LightflowEngine.execute`."""

  def __init__(
      self,
      eng: _ParallelEngineProtocol,
      ordered_stages: list[str],
      passport: schema.Passport,
      *,
      max_concurrency: int,
      save_callback: Optional[Callable[[schema.Passport], None]],
      max_poll_wait_seconds: Optional[int],
  ):
    self._engine = eng
    self._passport = passport
    self._max_concurrency = max_concurrency
    self._save_callback = save_callback
    self._max_poll_wait_seconds = max_poll_wait_seconds
    self._stage_order_index = {name: i for i, name in enumerate(ordered_stages)}
    self._state_lock = threading.Lock()
    self._cancel_event = threading.Event()
    self._ts = eng._build_topological_sorter()
    self._dispatch_id = subagent_dispatch.next_dispatch_id(passport)
    self._in_flight: dict[str, threading.Thread] = {}
    self._done_queue: queue.Queue[
        tuple[str, Optional[_StageOutcome], Optional[BaseException]]
    ] = queue.Queue()

  def _start_worker(
      self,
      stage_name: str,
      input_snapshot: dict[str, Any],
      subagent_request: Optional[subagent_dispatch.SubagentDispatchRequest],
      on_tick: Optional[Callable[[str, dict[str, Any], str], None]],
      on_instr: Optional[Callable[[str, str], None]],
      initial_repair_attempt: int = 0,
      secret_redaction_values: Collection[str] = (),
      initial_protected_baseline: Optional[dict[str, str]] = None,
      ancestor_statuses: Optional[Mapping[str, str]] = None,
  ) -> None:
    """Starts one daemon worker thread and queues its completion tuple."""

    def _run() -> None:
      try:
        outcome = self._engine._run_prepared_stage(
            stage_name,
            input_snapshot,
            subagent_request=subagent_request,
            initial_repair_attempt=initial_repair_attempt,
            secret_redaction_values=secret_redaction_values,
            initial_protected_baseline=initial_protected_baseline,
            ancestor_statuses=ancestor_statuses,
            on_poll_tick=on_tick,
            on_poll_instructions=on_instr,
            max_poll_wait_seconds=self._max_poll_wait_seconds,
            cancel_event=self._cancel_event,
        )
      except BaseException as exc:  # pylint: disable=broad-exception-caught
        self._done_queue.put((stage_name, None, exc))
      else:
        self._done_queue.put((stage_name, outcome, None))

    # Daemon threads let timeouts and cancellation exit cleanly without
    # blocking interpreter shutdown.
    worker = threading.Thread(
        target=_run, daemon=True, name=f"lightflow-worker-{stage_name}"
    )
    worker.start()
    self._in_flight[stage_name] = worker

  def _dispatch_ready(self, ready_queue: list[str]) -> tuple[list[str], bool]:
    """Dispatches ready stages up to `max_concurrency`, running gates inline."""
    remaining_ready: list[str] = []
    progressed = False
    with self._state_lock:
      latest_stamps = latest_stamps_by_stage(self._passport.stamps)
    # Fast-forward already-terminal stages first so newly unblocked lower-index
    # descendants join ready_queue in topological priority order before bounded
    # worker slots are consumed by higher-index branches.
    runnable: list[str] = []
    for stage_name in ready_queue:
      if stage_name in self._engine._deferred_subagent_dispatches:
        continue
      latest = latest_stamps.get(stage_name)
      if latest is not None:
        if (
            latest.status == _PAUSED
            or is_poll_yield_stamp(latest)
            or is_subagent_dispatch_stamp(latest)
        ):
          continue
        if latest.status in (_COMPLETED, _SKIPPED, _FAILED):
          self._ts.done(stage_name)
          progressed = True
          continue
      runnable.append(stage_name)
    if progressed:
      return runnable, True

    for idx, stage_name in enumerate(runnable):
      stage_proto = self._engine.get_stage(stage_name)
      is_inline = (
          is_gate_stage(stage_proto)
          or self._engine.is_loop_collector(stage_name)
          or (
              is_subagent_stage(stage_proto)
              and self._engine._subagent_executor is None
          )
      )
      if not is_inline and len(self._in_flight) >= self._max_concurrency:
        remaining_ready.append(stage_name)
        continue

      is_polling = is_polling_stage(stage_proto)
      pending_notifications: list[tuple[str, str]] = []
      prep_kind = _PrepKind.DEFERRED
      prepared = None
      suspended = False
      failed_fast = False
      with self._state_lock:
        try:
          prep_kind, prepared = self._engine._prepare_stage(
              stage_name,
              self._passport,
              save_callback=self._save_callback,
              pending_notifications=pending_notifications,
              dispatch_id=self._dispatch_id,
          )
          if prep_kind is _PrepKind.TERMINAL and self._save_callback:
            self._save_callback(self._passport)
        except OperatorActionSuspended:
          if self._save_callback:
            self._save_callback(self._passport)
          suspended = True
        except SubagentDispatchSuspended:
          # Deferred until wave-end atomic snapshot + SUBAGENT_DISPATCH commit.
          suspended = True
        except cel_lite.RollbackDeferredError as rb_err:
          pending_notifications.clear()
          self._engine._discard_in_flight_pending_stamp(
              self._passport, stage_name
          )
          if self._save_callback:
            self._save_callback(self._passport)
          self._engine.record_stopped_before_python_stage(
              rb_err.stage_name, is_rollback=True
          )
          suspended = True
        except (StageTimeoutError, EngineError) as err:
          self._engine._ensure_failed_stamp(self._passport, stage_name, err)
          if self._save_callback:
            self._save_callback(self._passport)
          failed_fast = True
      self._engine._flush_notifications(pending_notifications)
      if suspended:
        continue
      if failed_fast or prep_kind is _PrepKind.TERMINAL:
        self._ts.done(stage_name)
        return remaining_ready + runnable[idx + 1 :], True
      if prepared is None:
        continue

      if is_polling:
        on_tick, on_instr = self._engine._make_poll_callbacks(
            self._passport,
            prepared.pending_stamp,
            self._save_callback,
            lock=self._state_lock,
            cancel_event=self._cancel_event,
        )
      else:
        on_tick, on_instr = None, None
      self._start_worker(
          stage_name,
          prepared.input_snapshot,
          prepared.subagent_request,
          on_tick,
          on_instr,
          initial_repair_attempt=prepared.initial_repair_attempt,
          secret_redaction_values=prepared.secret_redaction_values,
          initial_protected_baseline=prepared.initial_protected_baseline,
          ancestor_statuses=prepared.ancestor_statuses,
      )
    return remaining_ready, progressed

  def _wait_for_done(
      self,
  ) -> list[tuple[str, Optional[_StageOutcome], Optional[BaseException]]]:
    """Blocks briefly for at least one finished worker, draining ready ones."""
    try:
      # Bounded wait ensures Windows delivers SIGINT promptly.
      first = self._done_queue.get(timeout=0.5)
    except queue.Empty:
      return []
    done = [first]
    while True:
      try:
        done.append(self._done_queue.get_nowait())
      except queue.Empty:
        return done

  def _reap_completed(
      self,
      done_items: list[
          tuple[str, Optional[_StageOutcome], Optional[BaseException]]
      ],
  ) -> None:
    """Commits finished worker outcomes in deterministic topological order."""
    fatal_exc: Optional[BaseException] = None
    unsaved_notifications: list[tuple[str, str]] = []

    def _try_save() -> bool:
      nonlocal fatal_exc
      if not self._save_callback:
        return True
      try:
        self._save_callback(self._passport)
        return True
      except BaseException as save_err:  # pylint: disable=broad-exception-caught
        if fatal_exc is None:
          self._cancel_event.set()
          fatal_exc = save_err
        return False

    for stage_name, outcome, exc in sorted(
        done_items,
        key=lambda item: self._stage_order_index.get(item[0], 0),
    ):
      worker = self._in_flight.pop(stage_name, None)
      if worker is not None:
        worker.join(timeout=1.0)
      if exc is not None:
        if isinstance(exc, cel_lite.RollbackDeferredError):
          with self._state_lock:
            self._engine._discard_in_flight_pending_stamp(
                self._passport, stage_name
            )
            self._engine.record_stopped_before_python_stage(
                exc.stage_name, is_rollback=True
            )
            _try_save()
          continue
        if isinstance(exc, (StageTimeoutError, EngineError)):
          with self._state_lock:
            self._engine._ensure_failed_stamp(self._passport, stage_name, exc)
            saved = _try_save()
          if saved and unsaved_notifications:
            to_flush = list(unsaved_notifications)
            unsaved_notifications.clear()
            self._engine._flush_notifications(to_flush)
          self._ts.done(stage_name)
          continue
        # Stop still-running workers immediately, but finish committing other
        # already-completed stages in this batch so completed side effects are
        # never lost and duplicated on resume.
        self._cancel_event.set()
        if fatal_exc is None:
          fatal_exc = exc
        continue
      assert outcome is not None
      with self._state_lock:
        self._engine._commit_stage_outcome(
            outcome, self._passport, pending_notifications=unsaved_notifications
        )
        saved = _try_save()
      if saved and unsaved_notifications:
        to_flush = list(unsaved_notifications)
        unsaved_notifications.clear()
        self._engine._flush_notifications(to_flush)
      if not outcome.is_poll_yield:
        self._ts.done(stage_name)
    if fatal_exc is not None:
      raise fatal_exc

  def run(self) -> schema.Passport:
    """Executes the DAG until completion, pause, yield, or fatal abort."""
    with self._engine._parallel_import_scope():
      self._ts.prepare()
      ready_queue: list[str] = []
      try:
        while self._ts.is_active():
          newly_ready = sorted(
              self._ts.get_ready(),
              key=lambda s: self._stage_order_index.get(s, 0),
          )
          if newly_ready:
            ready_queue.extend(newly_ready)
            ready_queue.sort(key=lambda s: self._stage_order_index.get(s, 0))

          ready_queue, progressed = self._dispatch_ready(ready_queue)
          if progressed:
            continue
          if not self._in_flight:
            break

          done_items = self._wait_for_done()
          if done_items:
            self._reap_completed(done_items)
      except BaseException:
        self._cancel_event.set()
        with self._state_lock:
          if self._save_callback:
            try:
              self._save_callback(self._passport)
            except Exception:  # pylint: disable=broad-exception-caught
              pass
        raise
      finally:
        self._cancel_event.set()
    return self._passport
