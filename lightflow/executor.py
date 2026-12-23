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
import hashlib
import importlib
import importlib.util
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
  from . import notifications
  from . import payload as payload_lib
  from . import schema
  from . import subagent_dispatch
except ImportError:
  from lightflow import cel_lite  # pyrefly: ignore[missing-import]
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

_LOADED_MODULE_HASHES: dict[str, bytes] = {}
_IMPORT_LOCK = threading.RLock()
_PARALLEL_IMPORT_DEPTH = 0


def _file_fingerprint(path: str) -> Optional[bytes]:
  """Returns the SHA-256 digest of a source file, or None if unreadable."""
  try:
    with open(path, "rb") as f:
      return hashlib.sha256(f.read()).digest()
  except OSError:
    return None


def _path_is_within_root(root: str, path: str) -> bool:
  """Returns True when `path` lies inside `root` (after symlink resolution)."""
  try:
    real_root = os.path.normcase(os.path.realpath(root))
    real_path = os.path.normcase(os.path.realpath(path))
    return os.path.commonpath([real_root, real_path]) == real_root
  except ValueError:
    return False


def _is_lexically_within(base_dir: str, target_path: str) -> bool:
  """Returns True when normalized `target_path` lies inside `base_dir`."""
  try:
    base = os.path.normcase(os.path.abspath(base_dir))
    target = os.path.normcase(os.path.abspath(target_path))
    return os.path.commonpath([base, target]) == base
  except ValueError:
    return False


def _has_symlink_parent(base_dir: str, logical_path: str) -> bool:
  """Returns True if a directory between `base_dir` and `logical_path` is a symlink."""
  base = os.path.normcase(os.path.abspath(base_dir))
  cur = os.path.normcase(os.path.dirname(os.path.abspath(logical_path)))
  while cur and cur != base:
    if os.path.islink(cur):
      return True
    nxt = os.path.dirname(cur)
    if nxt == cur:
      break
    cur = nxt
  return False


def _is_inside_runfiles(path: str) -> bool:
  """Returns True when `path` sits inside a build runfiles tree."""
  abs_path = os.path.abspath(path)
  for env_var in ("RUNFILES_DIR", "TEST_SRCDIR", "PYTHON_RUNFILES"):
    root = os.environ.get(env_var, "").strip()
    if root and _is_lexically_within(root, abs_path):
      return True
  return any(p.endswith(".runfiles") for p in abs_path.split(os.sep))


def _is_within_any_root(
    path: str,
    local_roots: list[str],
    manifest_abs: Optional[str] = None,
) -> bool:
  """Returns True when `path` lies inside at least one root in `local_roots`."""
  if any(_path_is_within_root(r, path) for r in local_roots):
    return True
  if not manifest_abs or not os.path.islink(manifest_abs):
    return False
  real_manifest_dir = os.path.dirname(os.path.realpath(manifest_abs))
  if _path_is_within_root(real_manifest_dir, path):
    return True
  if not os.path.islink(path):
    return False
  # Build runfiles symlink each file independently into a content-addressed
  # store; lexical containment with no symlinked intermediate directory keeps
  # resolution pinned to this workflow's runfiles tree.
  return any(
      _is_inside_runfiles(r)
      and _is_lexically_within(r, path)
      and not _has_symlink_parent(r, path)
      for r in local_roots
  )


def _has_local_module_file(parts: list[str], local_roots: list[str]) -> bool:
  """Returns True when `parts` resolves to a `.py` or package file in roots."""
  return any(
      os.path.isfile(os.path.join(r, *parts) + ".py")
      or os.path.isfile(os.path.join(r, *parts, "__init__.py"))
      for r in local_roots
  )


def _verify_local_module_candidates(
    module_path: str,
    parts: list[str],
    local_roots: list[str],
    manifest_abs: Optional[str] = None,
) -> None:
  """Rejects local leaf or parent `__init__.py` symlinks escaping roots."""
  for i in range(1, len(parts)):
    pkg_name = ".".join(parts[:i])
    for root in local_roots:
      pkg_init = os.path.join(root, *parts[:i], "__init__.py")
      if os.path.isfile(pkg_init) and not _is_within_any_root(
          pkg_init, local_roots, manifest_abs
      ):
        raise EngineError(
            f"Action package '{pkg_name}' for '{module_path}' resolves to"
            f" {os.path.realpath(pkg_init)!r} outside manifest-local root(s)"
            f" {local_roots}; symlinks pointing outside the manifest root are"
            " not allowed (or set LIGHTFLOW_ALLOWED_IMPORT_PREFIXES)."
        )
  for root in local_roots:
    for candidate in (
        os.path.join(root, *parts) + ".py",
        os.path.join(root, *parts, "__init__.py"),
    ):
      if os.path.isfile(candidate) and not _is_within_any_root(
          candidate, local_roots, manifest_abs
      ):
        raise EngineError(
            f"Action module '{module_path}' resolves to"
            f" {os.path.realpath(candidate)!r} outside manifest-local root(s)"
            f" {local_roots}; symlinks pointing outside the manifest root are"
            " not allowed (or set LIGHTFLOW_ALLOWED_IMPORT_PREFIXES)."
        )


def _verify_loaded_local_modules(
    module_path: str,
    parts: list[str],
    module: Any,
    local_roots: list[str],
    manifest_abs: Optional[str] = None,
) -> None:
  """Verifies loaded leaf and parent packages stay within `local_roots`."""
  has_local_leaf = _has_local_module_file(parts, local_roots)
  for i in range(1, len(parts)):
    pkg_parts = parts[:i]
    pkg_name = ".".join(pkg_parts)
    parent = sys.modules.get(pkg_name)
    parent_file = (
        getattr(parent, "__file__", None) if parent is not None else None
    )
    has_local_pkg = any(
        os.path.isfile(os.path.join(r, *pkg_parts, "__init__.py"))
        for r in local_roots
    )
    if (has_local_pkg and not parent_file) or (
        (has_local_pkg or has_local_leaf)
        and parent_file
        and not _is_within_any_root(parent_file, local_roots, manifest_abs)
    ):
      raise EngineError(
          f"Action package '{pkg_name}' for '{module_path}' resolved to"
          f" {parent_file!r} outside manifest-local root(s) {local_roots};"
          " avoid concurrent unpinned local workflows with colliding module"
          " names in one process or set LIGHTFLOW_ALLOWED_IMPORT_PREFIXES."
      )
  mod_file = getattr(module, "__file__", None)
  if has_local_leaf and (
      not mod_file
      or not _is_within_any_root(mod_file, local_roots, manifest_abs)
  ):
    raise EngineError(
        f"Action module '{module_path}' resolved to {mod_file!r} outside"
        f" manifest-local root(s) {local_roots}; avoid concurrent unpinned"
        " local workflows with colliding module names in one process or set"
        " LIGHTFLOW_ALLOWED_IMPORT_PREFIXES."
    )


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


def _is_polling_stage(stage: Optional[schema.Stage]) -> bool:
  """True when `stage` defines a polling policy."""
  return bool(
      stage and stage.HasField("polling_policy") and stage.polling_policy
  )


def _is_gate_stage(stage: Optional[schema.Stage]) -> bool:
  """True when `stage` defines an operator-action gate."""
  return bool(
      stage and stage.HasField("operator_action") and stage.operator_action
  )


def _is_subagent_stage(stage: Optional[schema.Stage]) -> bool:
  """True when `stage` defines a subagent action."""
  return bool(
      stage and stage.HasField("subagent_action") and stage.subagent_action
  )


def _is_python_stage(stage: Optional[schema.Stage]) -> bool:
  """True when `stage` defines a Python action."""
  return bool(stage and stage.HasField("python_action") and stage.python_action)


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
    """Imports `module_path`, preferring a sibling of the manifest when unpinned.

    Without `allowed_import_prefixes`, the manifest's directory (and the
    package root enclosing it) are put on `sys.path`, and a module already
    loaded from elsewhere -- or whose source changed on disk since it was
    loaded -- is evicted so the manifest-local edition wins. The loaded
    file's fingerprint is recorded for that staleness check.

    Args:
      module_path: Dotted module path already vetted by `validate_import_path`.

    Returns:
      The imported module.
    """
    parts = module_path.split(".")
    local_roots: list[str] = []
    with _IMPORT_LOCK:
      if self.allowed_import_prefixes is None:
        local_roots = self._ensure_local_sys_path_locked(
            prepend=(_PARALLEL_IMPORT_DEPTH <= 0)
        )
        if _PARALLEL_IMPORT_DEPTH <= 0:
          self._evict_stale_local_module_locked(module_path, parts, local_roots)
    manifest_abs = (
        os.path.abspath(schema.resolve_lightflow_path(self.lightflow_path))
        if self.lightflow_path
        else None
    )
    if self.allowed_import_prefixes is None and local_roots:
      _verify_local_module_candidates(
          module_path, parts, local_roots, manifest_abs
      )
    # Run `importlib.import_module` outside `_IMPORT_LOCK` (Python has its own
    # per-module import lock) so a hung timed-out import cannot deadlock
    # independent parallel branches.
    module = importlib.import_module(module_path)
    if self.allowed_import_prefixes is None and local_roots:
      _verify_loaded_local_modules(
          module_path, parts, module, local_roots, manifest_abs
      )
    mod_file = getattr(module, "__file__", None)
    if mod_file and os.path.isfile(mod_file):
      real_mod_file = os.path.realpath(mod_file)
      fp = _file_fingerprint(real_mod_file)
      if fp is not None:
        with _IMPORT_LOCK:
          # Only record the hash on first load (or after eviction clears the
          # prior entry); never overwrite a loaded module's fingerprint with a
          # mid-run disk edit that was not actually reloaded.
          _LOADED_MODULE_HASHES.setdefault(real_mod_file, fp)
    return module

  def _ensure_local_sys_path_locked(self, *, prepend: bool = True) -> list[str]:
    """Ensures manifest-local import roots are on `sys.path` under `_IMPORT_LOCK`."""
    candidate_dirs = [os.getcwd()]
    local_roots: list[str] = []
    if self.lightflow_path:
      resolved_wf = schema.resolve_lightflow_path(self.lightflow_path)
      wf_dir = os.path.dirname(os.path.abspath(resolved_wf))
      pkg_root = wf_dir
      while os.path.isfile(os.path.join(pkg_root, "__init__.py")):
        parent = os.path.dirname(pkg_root)
        if parent == pkg_root:
          break
        pkg_root = parent
      if pkg_root != wf_dir:
        candidate_dirs.insert(0, pkg_root)
        local_roots.append(pkg_root)
      candidate_dirs.insert(0, wf_dir)
      local_roots.insert(0, wf_dir)
    desired: list[str] = []
    for candidate_dir in candidate_dirs:
      if (
          candidate_dir
          and os.path.isdir(candidate_dir)
          and candidate_dir not in desired
      ):
        desired.append(candidate_dir)
    if desired:
      if prepend:
        if sys.path[: len(desired)] != desired:
          desired_set = set(desired)
          sys.path[:] = desired + [p for p in sys.path if p not in desired_set]
      else:
        existing = set(sys.path)
        for candidate_dir in desired:
          if candidate_dir not in existing:
            sys.path.append(candidate_dir)
            existing.add(candidate_dir)
    return local_roots

  def _evict_stale_local_module_locked(
      self, module_path: str, parts: list[str], local_roots: list[str]
  ) -> None:
    """Evicts shadowed or modified manifest-local modules under `_IMPORT_LOCK`."""
    for root in local_roots:
      local_py = os.path.join(root, *parts) + ".py"
      local_pkg = os.path.join(root, *parts, "__init__.py")
      top_pkg = parts[0]
      top_pkg_init = os.path.join(root, top_pkg, "__init__.py")
      if (
          os.path.isfile(local_py)
          or os.path.isfile(local_pkg)
          or os.path.isfile(top_pkg_init)
      ):
        target_mod = sys.modules.get(module_path)
        existing = target_mod or sys.modules.get(top_pkg)
        existing_file = (
            getattr(existing, "__file__", None) if existing else None
        )
        target_file = (
            getattr(target_mod, "__file__", None)
            if target_mod is not None
            else existing_file
        )
        if existing is not None:
          if existing_file:
            in_same_root = _path_is_within_root(root, existing_file)
          else:
            # PEP 420 namespace packages have `__file__ = None`; check their
            # search locations so concurrent sibling imports never evict an
            # active local namespace package.
            raw_paths = getattr(existing, "__path__", None)
            if not raw_paths:
              spec = getattr(existing, "__spec__", None)
              raw_paths = getattr(spec, "submodule_search_locations", None)
            search_paths = [p for p in raw_paths or () if isinstance(p, str)]
            in_same_root = bool(search_paths) and _path_is_within_root(
                root, search_paths[0]
            )
          stale_on_disk = False
          if in_same_root and target_file and os.path.isfile(target_file):
            real_target = os.path.realpath(target_file)
            current_fp = _file_fingerprint(real_target)
            prev_fp = _LOADED_MODULE_HASHES.get(real_target)
            if (
                prev_fp is not None
                and current_fp is not None
                and current_fp != prev_fp
            ):
              stale_on_disk = True
          if not in_same_root or stale_on_disk:
            for mod_name in list(sys.modules):
              if mod_name == top_pkg or mod_name.startswith(top_pkg + "."):
                evicted = sys.modules.pop(mod_name, None)
                evicted_file = getattr(evicted, "__file__", None)
                if evicted_file:
                  _LOADED_MODULE_HASHES.pop(
                      os.path.realpath(evicted_file), None
                  )
                  if stale_on_disk and _path_is_within_root(root, evicted_file):
                    try:
                      pyc_path = importlib.util.cache_from_source(evicted_file)
                      if os.path.isfile(pyc_path):
                        os.remove(pyc_path)
                    except (OSError, ValueError, NotImplementedError):
                      # Best-effort bytecode cache invalidation on read-only FS.
                      pass
            if stale_on_disk and target_file:
              _LOADED_MODULE_HASHES.pop(os.path.realpath(target_file), None)
            importlib.invalidate_caches()
        break

  def _prepare_parallel_imports(self) -> None:
    """Prepares `sys.path` and evicts stale local packages before parallel runs.

    Running this once on the coordinator before spawning the worker pool
    ensures `sys.path` is ready on cold starts and no worker evicts a shared
    top-level package while a sibling worker is mid-`importlib.import_module`.
    """
    if self.allowed_import_prefixes is not None:
      return
    seen: set[str] = set()
    with _IMPORT_LOCK:
      local_roots = self._ensure_local_sys_path_locked(
          prepend=(_PARALLEL_IMPORT_DEPTH <= 0)
      )
      if _PARALLEL_IMPORT_DEPTH > 0:
        return
      for action_id, python_import in self._action_imports.items():
        try:
          module_path, _ = self.validate_import_path(action_id, python_import)
        except EngineError:
          continue
        if module_path in seen:
          continue
        seen.add(module_path)
        parts = module_path.split(".")
        if module_path in sys.modules or parts[0] in sys.modules:
          self._evict_stale_local_module_locked(module_path, parts, local_roots)

  @contextlib.contextmanager
  def _parallel_import_scope(self):
    """Prepares local imports and freezes eviction for a parallel run."""
    if self.allowed_import_prefixes is not None:
      yield
      return
    global _PARALLEL_IMPORT_DEPTH
    with _IMPORT_LOCK:
      self._prepare_parallel_imports()
      _PARALLEL_IMPORT_DEPTH += 1
    try:
      yield
    finally:
      with _IMPORT_LOCK:
        _PARALLEL_IMPORT_DEPTH = max(0, _PARALLEL_IMPORT_DEPTH - 1)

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
      shown_err = self._redact(
          str(e), {"_in": payload_dict, "_out": payload_res}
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
        shown_err = self._redact(
            str(e), {"_in": payload_dict, "_out": payload_res}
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
    _raise_if_cancelled(cancel_event)
    has_timeout = bool(timeout and timeout > 0)
    if not has_timeout:
      try:
        res = self._execute_action(
            stage_name,
            action,
            payload_dict,
            include_self_output=include_self_output,
        )
      except Exception:
        if cancel_event is not None and cancel_event.is_set():
          raise _RunCancelledError() from None
        raise
      _raise_if_cancelled(cancel_event)
      return res

    result_queue: queue.Queue[tuple[bool, Any]] = queue.Queue()

    def run_worker():
      try:
        res = self._execute_action(
            stage_name,
            action,
            payload_dict,
            include_self_output=include_self_output,
        )
        result_queue.put((True, res))
      except BaseException as exc:  # pylint: disable=broad-exception-caught
        result_queue.put((False, exc))

    # Note: Python daemon threads cannot be forcibly terminated. Running on a
    # daemon thread lets timeouts unwind promptly without blocking exit.
    worker = threading.Thread(
        target=run_worker, daemon=True, name=f"lightflow-stage-{stage_name}"
    )
    worker.start()
    assert timeout is not None
    deadline = time.monotonic() + timeout
    _join_or_cancel(worker, deadline, cancel_event)
    if worker.is_alive():
      err = StageTimeoutError(
          f"Stage '{stage_name}' exceeded timeout_seconds={timeout}. ⚠️ Its"
          " worker thread keeps running until the process exits; a retry or"
          " rollback is only attempted once it has finished."
      )
      err.worker = worker
      raise err
    try:
      success, res = result_queue.get_nowait()
    except queue.Empty as e:
      raise EngineError(
          f"Stage '{stage_name}' worker finished without returning a result."
      ) from e
    if not success:
      raise res
    return res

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
    if not stage.HasField("rollback_action") or not stage.rollback_action:
      return None, ""

    action_id = stage.rollback_action.action_id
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
