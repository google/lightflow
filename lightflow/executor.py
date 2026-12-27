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

"""Action import sandboxing, dry-run simulation, timeout workers, and rollbacks."""

from __future__ import annotations

import contextlib
import copy
import dataclasses
import enum
import functools
import inspect
import os
import queue
import sys
import threading
import time
import traceback
from typing import (
    Any,
    Callable,
    Collection,
    NamedTuple,
    Optional,
    Sequence,
    TYPE_CHECKING,
)

# pylint: disable=g-import-not-at-top,g-bad-import-order
try:
  from . import cel_lite
  from . import local_imports
  from . import notifications
  from . import payload as payload_lib
  from . import schema
  from . import subagent_dispatch
except ImportError:
  from lightflow import cel_lite  # pyrefly: ignore[missing-import]
  from lightflow import local_imports  # pyrefly: ignore[missing-import]
  from lightflow import notifications  # pyrefly: ignore[missing-import]
  from lightflow import payload as payload_lib  # pyrefly: ignore[missing-import]
  from lightflow import schema  # pyrefly: ignore[missing-import]
  from lightflow import subagent_dispatch  # pyrefly: ignore[missing-import]
# pylint: enable=g-import-not-at-top,g-bad-import-order

EngineError = cel_lite.EngineError
StageTimeoutError = cel_lite.StageTimeoutError
redact_text = payload_lib.redact_text
redact_text_multi = payload_lib.redact_text_multi
static_kwargs_dict = payload_lib.static_kwargs_dict

# Backwards-compat references to OSS local-import state (used by tests).
_LOADED_MODULE_HASHES = local_imports.LOADED_MODULE_HASHES
_IMPORT_LOCK = local_imports.IMPORT_LOCK

if not TYPE_CHECKING:

  def __getattr__(name: str) -> Any:  # pylint: disable=invalid-name
    if name == "_PARALLEL_IMPORT_DEPTH":
      return local_imports.parallel_import_depth()
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


class _RunCancelledError(BaseException):
  """Raised inside worker threads when the coordinator aborts the run."""


def _raise_if_cancelled(cancel_event: Optional[threading.Event]) -> None:
  """Raises `_RunCancelledError` when `cancel_event` has been set."""
  if cancel_event is not None and cancel_event.is_set():
    raise _RunCancelledError()


def _join_or_cancel(
    worker: threading.Thread,
    deadline: Optional[float],
    cancel_event: Optional[threading.Event],
) -> None:
  """Joins `worker` until `deadline`, aborting promptly on `cancel_event`."""
  while worker.is_alive():
    _raise_if_cancelled(cancel_event)
    step = 0.05 if cancel_event is not None else None
    if deadline is not None:
      remaining = deadline - time.monotonic()
      if remaining <= 0:
        break
      step = remaining if step is None else min(step, remaining)
    worker.join(timeout=step)
  _raise_if_cancelled(cancel_event)


def _sleep_or_cancel(
    seconds: float, cancel_event: Optional[threading.Event]
) -> None:
  """Sleeps for `seconds`, aborting promptly if `cancel_event` is set."""
  if cancel_event is not None:
    if cancel_event.wait(timeout=max(0.0, seconds)):
      raise _RunCancelledError()
  elif seconds > 0:
    time.sleep(seconds)


def _run_callable_with_timeout(
    fn: Callable[..., Any],
    *,
    args: tuple[Any, ...] = (),
    kwargs: Optional[dict[str, Any]] = None,
    timeout: Optional[int],
    cancel_event: Optional[threading.Event],
    thread_name: str,
    timeout_message: str,
    empty_message: str,
    convert_system_exit: bool = False,
) -> Any:
  """Runs `fn(*args, **kwargs)` optionally bounded by `timeout`/`cancel_event`."""
  _raise_if_cancelled(cancel_event)
  call_kwargs = kwargs or {}
  if not (timeout and timeout > 0):
    try:
      res = fn(*args, **call_kwargs)
    except SystemExit as exc:
      if convert_system_exit:
        raise EngineError(
            f"Subagent executor called sys.exit({exc.code!r})."
        ) from exc
      raise
    except Exception:
      if cancel_event is not None and cancel_event.is_set():
        raise _RunCancelledError() from None
      raise
    _raise_if_cancelled(cancel_event)
    return res

  result_queue: queue.Queue[tuple[bool, Any]] = queue.Queue()

  def _run_worker() -> None:
    try:
      result_queue.put((True, fn(*args, **call_kwargs)))
    except SystemExit as exc:
      if convert_system_exit:
        result_queue.put((
            False,
            EngineError(f"Subagent executor called sys.exit({exc.code!r})."),
        ))
      else:
        result_queue.put((False, exc))
    except BaseException as exc:  # pylint: disable=broad-exception-caught
      result_queue.put((False, exc))

  # Note: Python daemon threads cannot be forcibly terminated. Running on a
  # daemon thread lets timeouts unwind promptly without blocking exit.
  worker = threading.Thread(target=_run_worker, daemon=True, name=thread_name)
  worker.start()
  deadline = time.monotonic() + timeout
  _join_or_cancel(worker, deadline, cancel_event)
  if worker.is_alive():
    err = StageTimeoutError(timeout_message)
    err.worker = worker
    raise err
  try:
    success, res = result_queue.get_nowait()
  except queue.Empty as e:
    raise EngineError(empty_message) from e
  if not success:
    raise res
  _raise_if_cancelled(cancel_event)
  return res


def is_polling_stage(stage: Optional[schema.Stage]) -> bool:
  """True when `stage` defines a polling policy."""
  return bool(
      stage and stage.HasField("polling_policy") and stage.polling_policy
  )


def is_gate_stage(stage: Optional[schema.Stage]) -> bool:
  """True when `stage` defines an operator-action gate."""
  return bool(
      stage and stage.HasField("operator_action") and stage.operator_action
  )


def is_subagent_stage(stage: Optional[schema.Stage]) -> bool:
  """True when `stage` defines a subagent action."""
  return bool(
      stage and stage.HasField("subagent_action") and stage.subagent_action
  )


def is_python_stage(stage: Optional[schema.Stage]) -> bool:
  """True when `stage` defines a Python action."""
  return bool(stage and stage.HasField("python_action") and stage.python_action)


def has_rollback_action(stage: Optional[schema.Stage]) -> bool:
  """True when `stage` defines a rollback action."""
  return bool(
      stage and stage.HasField("rollback_action") and stage.rollback_action
  )


def is_python_or_polling_stage(stage: Optional[schema.Stage]) -> bool:
  """True when `stage` executes user Python (`python_action` or `polling_policy`)."""
  return is_python_stage(stage) or is_polling_stage(stage)


def _callable_accepts_kwarg(
    func: Callable[..., Any], param_name: str, flag_attr: str
) -> bool:
  """Returns True when `func` opts into `param_name` as a keyword arg."""
  flag = getattr(func, flag_attr, None)
  if isinstance(flag, bool):
    return flag
  if isinstance(func, functools.partial):
    if param_name in func.keywords:
      return False
    inner_flag = getattr(func.func, flag_attr, None)
    if isinstance(inner_flag, bool):
      return inner_flag
  try:
    sig = inspect.signature(func)
  except (TypeError, ValueError):
    return False
  param = sig.parameters.get(param_name)
  if param is None:
    return False
  params = list(sig.parameters.values())
  if (
      params
      and params[0] is param
      and param.kind is inspect.Parameter.POSITIONAL_OR_KEYWORD
  ):
    return False
  return param.kind in (
      inspect.Parameter.POSITIONAL_OR_KEYWORD,
      inspect.Parameter.KEYWORD_ONLY,
  )


class _PrepKind(enum.Enum):
  """Outcome of coordinator stage preparation before optional worker run."""

  READY = "ready"
  TERMINAL = "terminal"
  DEFERRED = "deferred"


class _PreparedStage(NamedTuple):
  """Prepared stage context handed from coordinator to worker execution."""

  pending_stamp: schema.Stamp
  input_snapshot: dict[str, Any]
  subagent_request: Optional[subagent_dispatch.SubagentDispatchRequest] = None
  initial_repair_attempt: int = 0
  secret_redaction_values: tuple[str, ...] = ()
  initial_protected_baseline: Optional[dict[str, str]] = None
  ancestor_statuses: Optional[dict[str, str]] = None


@dataclasses.dataclass(frozen=True)
class _DeferredSubagentDispatch:
  """Buffered external `subagent_action` dispatch awaiting atomic commit."""

  stage_name: str
  repair_prefix: str
  print_detail: str
  is_repair: bool = False


@dataclasses.dataclass
class _StageOutcome:
  """Result returned by a pure worker executing a Python or polling stage."""

  stage_name: str
  status: schema.StampStatus
  message: str = ""
  instructions: str = ""
  stage_output: Optional[dict[str, Any]] = None
  info_message: str = ""
  error: Optional[Exception] = None
  is_poll_yield: bool = False
  notifications: tuple[tuple[str, str], ...] = ()
  repair_stamps: tuple[str, ...] = ()


class ActionExecutorMixin:
  """Mixin providing action resolution, worker execution, and rollbacks."""

  lightflow: schema.Lightflow
  lightflow_path: Optional[str]
  _action_imports: dict[str, str]
  _static_secret_values: tuple[str, ...] = ()
  allowed_import_prefixes: Optional[tuple[str, ...]] = None
  last_dry_run_error: str = ""
  last_dry_run_invalid_return: bool = False

  if TYPE_CHECKING:
    # pylint: disable=unused-argument,missing-function-docstring
    _loop_metadata: Any

    def get_ancestors(self, stage_name: str) -> frozenset[str]:
      ...

    # pylint: enable=unused-argument,missing-function-docstring

  def redact_text(
      self,
      text: str,
      *payload_dicts: dict[str, Any],
      stage_outputs: Sequence[dict[str, Any]] = (),
      extra_secret_values: Collection[str] = (),
  ) -> str:
    """Scrubs values under `secret_keys` and static secrets from `text`."""
    extra = (
        (*self._static_secret_values, *extra_secret_values)
        if extra_secret_values
        else self._static_secret_values
    )
    return redact_text_multi(
        text,
        payload_dicts,
        self.lightflow.secret_keys,
        stage_outputs=stage_outputs,
        extra_secret_values=extra,
    )

  def _redact(self, text: str, payload_dict: dict[str, Any]) -> str:
    """Scrubs values held under `secret_keys` from `text`."""
    return self.redact_text(text, payload_dict)

  def _notify(self, title: str, message: str) -> None:
    """Dispatches a stage or rollback notification."""
    notifications.send_notification(title, message)

  def _emit_notification(
      self,
      title: str,
      message: str,
      pending_notifications: Optional[list[tuple[str, str]]] = None,
  ) -> None:
    """Buffers `(title, message)` for post-save delivery or dispatches now."""
    if pending_notifications is not None:
      pending_notifications.append((title, message))
    else:
      self._notify(title, message)

  def validate_import_path(
      self, action_id: str, python_import: str
  ) -> tuple[str, str]:
    """Validates `python_import` and returns `(module_path, func_name)`."""
    if "." not in python_import:
      raise EngineError(
          f"Action ID '{action_id}' has an invalid fully-qualified function"
          f" import path: '{python_import}'. Must be of the form"
          " 'package.module.function_name'."
      )
    module_path, func_name = python_import.rsplit(".", 1)
    if (
        not module_path
        or not func_name
        or any(not p for p in module_path.split("."))
    ):
      raise EngineError(
          f"Action ID '{action_id}' has an invalid fully-qualified function"
          f" import path: '{python_import}'. Must be of the form"
          " 'package.module.function_name'."
      )
    if func_name.startswith("_"):
      raise EngineError(
          f"Execution of private function '{func_name}' is blocked for"
          " security reasons."
      )
    parts = module_path.split(".")
    if any(part.startswith("_") and part != "__main__" for part in parts):
      raise EngineError(
          f"Dynamic import of private module '{module_path}' is blocked for"
          " security reasons."
      )
    self._check_import_prefix(module_path)
    return module_path, func_name

  # --- Platform hooks for action imports. ---------------------------------
  # Resolves modules relative to the manifest and honours
  # `allowed_import_prefixes`. Everything else about resolving an action is
  # shared across these six hooks.

  def _check_import_prefix(self, module_path: str) -> None:
    """Enforces `allowed_import_prefixes` when configured."""
    if not self.allowed_import_prefixes:
      return

    def _matches_prefix(mod: str, raw_prefix: str) -> bool:
      prefix = raw_prefix.rstrip(".")
      if not prefix:
        return False
      return mod == prefix or mod.startswith(prefix + ".")

    if not any(
        _matches_prefix(module_path, p) for p in self.allowed_import_prefixes
    ):
      raise EngineError(
          f"Dynamic import of module '{module_path}' is blocked for security"
          " reasons. Allowed prefixes:"
          f" {list(self.allowed_import_prefixes)}."
      )

  def _allow_manifest_program_roots(self) -> bool:
    """OSS resolves manifest-local action modules unless import prefixes are set."""
    return self.allowed_import_prefixes is None

  def _import_action_module(self, module_path: str) -> Any:
    """Imports `module_path`, preferring a sibling of the manifest when unpinned."""
    return local_imports.import_action_module(
        module_path,
        lightflow_path=self.lightflow_path,
        allowed_import_prefixes=self.allowed_import_prefixes,
    )

  def _evict_stale_local_module_locked(
      self, module_path: str, parts: list[str], local_roots: list[str]
  ) -> None:
    """Evicts shadowed or modified manifest-local modules under `_IMPORT_LOCK`."""
    local_imports.evict_stale_local_module_locked(
        module_path, parts, local_roots
    )

  def _prepare_parallel_imports(self) -> None:
    """Prepares `sys.path` and evicts stale local packages before parallel runs."""
    local_imports.prepare_parallel_imports(
        lightflow_path=self.lightflow_path,
        allowed_import_prefixes=self.allowed_import_prefixes,
        action_imports=self._action_imports,
        validate_import_path=self.validate_import_path,
    )

  @contextlib.contextmanager
  def _parallel_import_scope(self):
    """Prepares local imports and freezes eviction for a parallel run."""
    with local_imports.parallel_import_scope(
        lightflow_path=self.lightflow_path,
        allowed_import_prefixes=self.allowed_import_prefixes,
        action_imports=self._action_imports,
        validate_import_path=self.validate_import_path,
    ):
      yield

  def _missing_dependency_hint(self) -> str:
    """Completes "imports 'x', which ..." when an action's import is missing."""
    return (
        f"is not installed in this Python environment ({sys.executable})."
        " Install it, or guard the import"
    )

  def _missing_action_module_hint(self) -> str:
    """Trailing advice when the action module itself cannot be found."""
    looked = (
        os.path.dirname(os.path.abspath(self.lightflow_path))
        if self.lightflow_path
        else "the current directory"
    )
    return (
        "Lightflow resolves python_import relative to the manifest's"
        f" directory ({looked}) and sys.path; if the manifest moved, move its"
        " actions module with it (or set PYTHONPATH)."
    )

  def _resolve_action_callable(self, action_id: str) -> Callable[..., Any]:
    """Validates and dynamically imports a registered action callable."""
    if getattr(self, "_stop_before_python_active", False):
      raise EngineError(
          f"Refusing to import Python action '{action_id}' while"
          " --stop_before_python is active."
      )
    python_import = self._action_imports.get(action_id)
    if not python_import:
      raise EngineError(
          f"Action ID '{action_id}' is not defined under workflow.actions."
      )
    module_path, func_name = self.validate_import_path(action_id, python_import)
    try:
      module = self._import_action_module(module_path)
    except ModuleNotFoundError as e:
      missing = e.name or ""
      # The action module itself (or one of its parent packages) is missing
      # vs. the action module imports something that is not installed. The
      # two have different fixes, so name the right one.
      is_action_module = (
          not missing
          or missing == module_path
          or module_path.startswith(missing + ".")
      )
      if not is_action_module:
        raise EngineError(
            f"Action module '{module_path}' (action '{action_id}') imports"
            f" '{missing}', which {self._missing_dependency_hint()}. Import"
            " errors are not retried."
        ) from e
      raise EngineError(
          f"Cannot import '{python_import}' for action '{action_id}': {e}."
          f" {self._missing_action_module_hint()}"
      ) from e
    except SystemExit as e:
      raise EngineError(
          f"Cannot import '{python_import}' for action '{action_id}':"
          f" SystemExit({e.code!r}). Import errors are not retried."
      ) from (None if self.lightflow.secret_keys else e)
    except Exception as e:  # pylint: disable=broad-exception-caught
      # SyntaxError, ImportError ("cannot import name"), or any exception the
      # module raises at import time. None of these can succeed on retry.
      raise EngineError(
          f"Cannot import '{python_import}' for action '{action_id}':"
          f" {type(e).__name__}: {e}. Import errors are not retried."
      ) from e
    func = getattr(module, func_name, None)
    if func is None:
      raise EngineError(
          f"Module '{module_path}' has no attribute '{func_name}' (action"
          f" '{action_id}')."
      )
    if not callable(func):
      raise EngineError(
          f"'{python_import}' for action '{action_id}' is not a callable."
      )
    return func

  def _prepare_action_kwargs(
      self,
      stage_name: str,
      action: schema.PythonAction,
      func: Callable[..., Any],
      payload_dict: dict[str, Any],
      *,
      include_self: bool = False,
  ) -> dict[str, Any]:
    """Builds kwargs for a Python action, injecting `loop` when opted in."""
    call_kwargs = static_kwargs_dict(action)
    loop_meta = getattr(self, "_loop_metadata", None)
    if (
        loop_meta is not None
        and loop_meta.is_loop_internal(stage_name)
        and _callable_accepts_kwarg(func, "loop", "supports_loop")
    ):
      allowed = set(self.get_ancestors(stage_name))
      if include_self:
        allowed.add(stage_name)
      raw_outputs = payload_dict.get(payload_lib.STAGE_OUTPUTS_KEY)
      outputs_map = raw_outputs if isinstance(raw_outputs, dict) else {}
      loop_ctx = loop_meta.build_loop_context(stage_name, outputs_map, allowed)
      if loop_ctx is not None:
        call_kwargs["loop"] = loop_ctx
    return call_kwargs

  def _execute_action(
      self,
      stage_name: str,
      action: schema.PythonAction,
      payload_dict: dict[str, Any],
      *,
      include_self_output: bool = False,
  ) -> tuple[dict[str, Any], str]:
    """Runs a PythonAction helper in-process and returns (new_payload, message)."""
    action_id = action.action_id
    func = self._resolve_action_callable(action_id)
    call_kwargs = self._prepare_action_kwargs(
        stage_name,
        action,
        func,
        payload_dict,
        include_self=include_self_output,
    )

    try:
      res = func(
          payload_lib.TrackedPayload(copy.deepcopy(payload_dict)),
          **call_kwargs,
      )
    except SystemExit as e:
      raw_code = e.code
      redacted_code = (
          self._redact(raw_code, payload_dict)
          if isinstance(raw_code, str)
          else raw_code
      )
      shown_code = self._redact(repr(redacted_code), payload_dict)
      raise EngineError(
          f"Stage '{stage_name}' action raised SystemExit({shown_code})."
      ) from (
          None
          if (shown_code != repr(raw_code) or self.lightflow.secret_keys)
          else e
      )
    payload_res = res[0] if isinstance(res, tuple) and len(res) == 2 else res
    message_res = (
        str(res[1]).strip()
        if isinstance(res, tuple) and len(res) == 2 and res[1] is not None
        else ""
    )

    if not isinstance(payload_res, dict):
      raise EngineError(
          f"Action '{action_id}' execution returned an invalid payload type."
          f" Expected dict, got {type(payload_res).__name__}."
      )
    effective_output = payload_lib.extract_effective_output(
        payload_res, payload_dict
    )
    try:
      payload_lib.validate_payload_serializable(effective_output)
    except Exception as e:  # pylint: disable=broad-exception-caught
      # Non-serializable return values are deterministic contract bugs; raise
      # EngineError so retry_policy fails fast without repeating side effects.
      shown_err = self.redact_text(
          str(e), payload_dict, stage_outputs=(effective_output,)
      )
      raise EngineError(
          f"Action '{action_id}' returned a non-serializable payload:"
          f" {shown_err}"
      ) from (
          None if (shown_err != str(e) or self.lightflow.secret_keys) else e
      )

    return effective_output, message_res

  def validate_action_for_dry_run(self, action_id: str) -> Optional[str]:
    """Returns an error string if `action_id` cannot resolve to a callable."""
    try:
      self._resolve_action_callable(action_id)
    except Exception as e:  # pylint: disable=broad-exception-caught
      return str(e)
    return None

  def action_accepts_dry_run(self, action_id: str) -> bool:
    """Returns True if `action_id` resolves to a callable with `dry_run`."""
    try:
      func = self._resolve_action_callable(action_id)
    except Exception:  # pylint: disable=broad-exception-caught
      return False
    return _callable_accepts_kwarg(func, "dry_run", "supports_dry_run")

  def simulate_dry_run_action(
      self,
      stage_name: str,
      action: schema.PythonAction,
      payload_dict: dict[str, Any],
  ) -> Optional[tuple[dict[str, Any], str]]:
    """Simulates a PythonAction if its callable explicitly accepts `dry_run`."""
    self.last_dry_run_error = ""
    self.last_dry_run_invalid_return = False
    if not self.action_accepts_dry_run(action.action_id):
      return None
    try:
      func = self._resolve_action_callable(action.action_id)
    except Exception as e:  # pylint: disable=broad-exception-caught
      self.last_dry_run_error = self._redact(
          f"{type(e).__name__}: {e}", payload_dict
      )
      return None

    call_kwargs = self._prepare_action_kwargs(
        stage_name, action, func, payload_dict
    )

    try:
      call_kwargs["dry_run"] = True
      sim_copy = copy.deepcopy(payload_dict)
      sim_copy["dry_run"] = True
      sim_payload = payload_lib.TrackedPayload(sim_copy)
      res = func(sim_payload, **call_kwargs)
      payload_res = res[0] if isinstance(res, tuple) and len(res) == 2 else res
      message_res = (
          str(res[1])
          if isinstance(res, tuple) and len(res) == 2
          else f"[DRY RUN] Action '{action.action_id}' simulated."
      )
      if not isinstance(payload_res, dict):
        self.last_dry_run_error = (
            f"Action '{action.action_id}' execution returned an invalid payload"
            f" type. Expected dict, got {type(payload_res).__name__}."
        )
        self.last_dry_run_invalid_return = True
        return None
      if "dry_run" not in payload_dict and "dry_run" in payload_res:
        if isinstance(payload_res, payload_lib.TrackedPayload):
          payload_res.pop("dry_run", None)
        else:
          payload_res = {k: v for k, v in payload_res.items() if k != "dry_run"}
      elif (
          "dry_run" in payload_dict
          and isinstance(payload_res, payload_lib.TrackedPayload)
          and "dry_run" not in payload_res.touched_keys
      ):
        dict.__setitem__(payload_res, "dry_run", payload_dict["dry_run"])
      effective_output = payload_lib.extract_effective_output(
          payload_res, payload_dict
      )
      try:
        payload_lib.validate_payload_serializable(effective_output)
      except Exception as e:  # pylint: disable=broad-exception-caught
        shown_err = self.redact_text(
            str(e), payload_dict, stage_outputs=(effective_output,)
        )
        self.last_dry_run_error = (
            f"Action '{action.action_id}' returned a non-serializable payload:"
            f" {shown_err}"
        )
        self.last_dry_run_invalid_return = True
        return None
      return effective_output, message_res
    except Exception as e:  # pylint: disable=broad-exception-caught
      self.last_dry_run_error = self._redact(
          f"{type(e).__name__}: {e}", payload_dict
      )
      return None

  def execute_action_once(
      self,
      stage_name: str,
      action: schema.PythonAction,
      payload_dict: dict[str, Any],
      *,
      timeout: Optional[int] = None,
      include_self_output: bool = False,
  ) -> tuple[dict[str, Any], str]:
    """Public single-attempt action runner (used by read-only `replay`)."""
    return self._execute_action_with_timeout(
        stage_name,
        action,
        payload_dict,
        timeout=timeout,
        include_self_output=include_self_output,
    )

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
    """Runs `_execute_action` optionally bounded by timeout / `cancel_event`."""
    return _run_callable_with_timeout(
        self._execute_action,
        args=(stage_name, action, payload_dict),
        kwargs={"include_self_output": include_self_output},
        timeout=timeout,
        cancel_event=cancel_event,
        thread_name=f"lightflow-stage-{stage_name}",
        timeout_message=(
            f"Stage '{stage_name}' exceeded timeout_seconds={timeout}. ⚠️ Its"
            " worker thread keeps running until the process exits; a retry or"
            " rollback is only attempted once it has finished."
        ),
        empty_message=(
            f"Stage '{stage_name}' worker finished without returning a result."
        ),
    )

  def _run_rollback(
      self,
      stage_name: str,
      stage: schema.Stage,
      payload_dict: dict[str, Any],
      live_workers: Collection[threading.Thread] = (),
      *,
      cancel_event: Optional[threading.Event] = None,
      pending_notifications: Optional[list[tuple[str, str]]] = None,
      extra_redaction_payloads: Sequence[dict[str, Any]] = (),
      extra_secret_values: Collection[str] = (),
  ) -> tuple[Optional[dict[str, Any]], str]:
    """Runs `rollback_action` without mutating a Passport.

    Args:
      stage_name: Name of the failed stage being rolled back.
      stage: Stage configuration object.
      payload_dict: Snapshot payload passed to the rollback action.
      live_workers: Any still-running timed-out attempt threads to join first.
      cancel_event: Optional cooperative cancellation signal.
      pending_notifications: Optional list receiving `(title, message)` tuples
        instead of invoking `_notify` inline so callers can dispatch after
        committing rollback state.
      extra_redaction_payloads: Additional pre-mutation payload snapshots whose
        secret values should also be redacted from rollback logs.
      extra_secret_values: Pre-extracted secret strings to redact from rollback
        logs in addition to values found in payload snapshots.

    Returns:
      Tuple `(rollback_payload, message_to_append)` for the coordinator to
      merge and append to the stage's FAILED stamp.

    Raises:
      _RunCancelledError: If `cancel_event` is set before or during rollback.
    """
    _raise_if_cancelled(cancel_event)
    if not has_rollback_action(stage):
      return None, ""
    if getattr(self, "_stop_before_python_active", False):
      raise cel_lite.RollbackDeferredError(stage_name)

    rollback_action = stage.rollback_action
    assert rollback_action is not None
    action_id = rollback_action.action_id
    # A timed-out attempt may still be finishing; give it the same budget it
    # had before rolling back, rather than racing it or waiting forever.
    grace = (
        stage.timeout_seconds if stage.HasField("timeout_seconds") else None
    ) or 0
    deadline = time.monotonic() + grace
    for w in live_workers:
      _join_or_cancel(w, deadline, cancel_event)
    if any(w.is_alive() for w in live_workers):
      note = (
          f"Rollback '{action_id}' skipped: a timed-out attempt is still"
          " running and rolling back now could race it. Verify by hand."
      )
      notifications.safe_print(f"  ⚠️ {note}")
      self._emit_notification(
          f"Rollback Skipped: {stage_name}",
          f"⚠️ {stage_name}: {note}",
          pending_notifications,
      )
      return None, f"\n{note}"
    notifications.safe_print(
        f"  Stage '{stage_name}' failed. Executing rollback action"
        f" '{action_id}'..."
    )
    rollback_timeout = (
        stage.timeout_seconds if stage.HasField("timeout_seconds") else None
    )
    try:
      rollback_payload, rollback_msg = self._execute_action_with_timeout(
          stage_name,
          stage.rollback_action,
          payload_dict,
          timeout=rollback_timeout,
          cancel_event=cancel_event,
          include_self_output=True,
      )
      _raise_if_cancelled(cancel_event)
      suffix = f": {rollback_msg}" if rollback_msg else "."
      rb_sources = (payload_dict, *extra_redaction_payloads)
      shown_suffix = redact_text_multi(
          suffix,
          rb_sources,
          self.lightflow.secret_keys,
          stage_outputs=(
              (rollback_payload,) if isinstance(rollback_payload, dict) else ()
          ),
          extra_secret_values=extra_secret_values,
      )
      notifications.safe_print(
          f"  Rollback executed successfully{shown_suffix}"
      )
      self._emit_notification(
          f"Rollback Completed: {stage_name}",
          f"🔄 {stage_name}: rolled back",
          pending_notifications,
      )
      return rollback_payload, f"\nRollback executed successfully{suffix}"
    except Exception as rollback_err:  # pylint: disable=broad-exception-caught
      if cancel_event is not None and cancel_event.is_set():
        raise _RunCancelledError() from None
      err_trace = traceback.format_exc()
      rb_sources = (payload_dict, *extra_redaction_payloads)
      shown_err = redact_text_multi(
          str(rollback_err),
          rb_sources,
          self.lightflow.secret_keys,
          extra_secret_values=extra_secret_values,
      )
      notifications.safe_print(f"  Rollback failed: {shown_err}")
      self._emit_notification(
          f"Rollback Failed: {stage_name}",
          f"⚠️ {stage_name}: rollback failed",
          pending_notifications,
      )
      return (
          None,
          (
              f"\nRollback action '{action_id}' failed:"
              f" {rollback_err}\n{err_trace}"
          ),
      )
