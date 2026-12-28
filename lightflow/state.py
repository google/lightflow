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

"""State persistence, advisory file locking, and run lifecycle helpers."""

from __future__ import annotations

from collections.abc import Collection, Mapping, Sequence
import contextlib
import copy
import datetime
import getpass
import importlib
import inspect
import json
import os
import re
import shutil
import sys
import tempfile
import time
from typing import Any, Callable, Literal, NamedTuple, NoReturn, Optional, TYPE_CHECKING

# pylint: disable=g-import-not-at-top,g-bad-import-order
fcntl: Any = None
msvcrt: Any = None
try:
  import fcntl as _fcntl

  fcntl = _fcntl
except ImportError:
  pass

if os.name == "nt":
  try:
    msvcrt = importlib.import_module("msvcrt")
  except ImportError:
    pass

try:
  from . import engine
  from . import json_output
  from . import schema
except ImportError:
  from lightflow import engine  # pyrefly: ignore[missing-import]
  from lightflow import json_output  # pyrefly: ignore[missing-import]
  from lightflow import schema  # pyrefly: ignore[missing-import]
# pylint: enable=g-import-not-at-top,g-bad-import-order


class StateCorruptedError(Exception):
  """Raised when workflow state file is present but corrupted."""


class LightflowAlreadyPausedError(Exception):
  """Raised when a run is paused at an operator gate (exit 2).

  `start` refuses to restart such a run; `status` and a `resume` that
  stopped at another gate use it to signal the paused state.
  """


class LightflowAlreadyCompletedError(Exception):
  """Raised by `start` and `resume` on a run that already completed."""


class LightflowRunFailedError(Exception):
  """Raised when a stage failed, a gate was rejected, or stages are unfinished.

  Attributes:
    already_reported: True when the raiser already printed a full footer, so the
      runner should only set the exit code and not print the message again.
    env_note: Optional trailing reminder to preserve custom environment
      variables when running the printed resume command.
  """

  def __init__(
      self,
      message: str,
      *,
      already_reported: bool = False,
      env_note: str = "",
  ):
    super().__init__(message)
    self.already_reported = already_reported
    self.env_note = env_note


class LightflowStateNotFoundError(Exception):
  """Raised by `status` and `resume` when the log ID has no saved state."""


class LightflowRunningError(RuntimeError):
  """Raised when another process holds the run's lock (exit 4).

  Subclasses RuntimeError only so callers written against the earlier bare
  `RuntimeError` keep working.
  """


class LightflowWaitingError(Exception):
  """Raised when a polling stage yielded and the run awaits an external event.

  Nothing is broken: the run is parked (exit 5). Continue with `resume` once
  the external condition is met.

  Attributes:
    already_reported: True when the raiser already printed a full footer.
    env_note: Optional trailing reminder to preserve custom environment
      variables when running the printed resume command.
  """

  def __init__(
      self,
      message: str,
      *,
      already_reported: bool = False,
      env_note: str = "",
  ):
    super().__init__(message)
    self.already_reported = already_reported
    self.env_note = env_note


class LightflowSubagentDispatchedError(Exception):
  """Raised when subagent_action stage(s) are dispatched externally (exit 6).

  Attributes:
    already_reported: True when the raiser already printed the handoff banner.
    bundle: Optional `SubagentDispatchBundle` written to disk for this batch.
  """

  def __init__(
      self,
      message: str,
      *,
      already_reported: bool = False,
      bundle: Any = None,
  ):
    super().__init__(message)
    self.already_reported = already_reported
    self.bundle = bundle


class LightflowStoppedBeforePythonError(Exception):
  """Raised when `--stop_before_python` halts before a Python/polling stage.

  Not a failure (exit 7): an offline or sandboxed runner reached a stage (or
  deferred rollback) that needs user Python execution in the host shell.

  Attributes:
    already_reported: True when the raiser already printed a full footer.
    next_python_stages: Tuple of stage names awaiting host-shell execution.
    env_note: Optional trailing reminder to preserve custom environment vars.
  """

  def __init__(
      self,
      message: str,
      *,
      already_reported: bool = False,
      next_python_stages: Sequence[str] = (),
      env_note: str = "",
  ):
    super().__init__(message)
    self.already_reported = already_reported
    self.next_python_stages = tuple(next_python_stages)
    self.env_note = env_note


# Process exit code for a failed run, compile error, or other error.
EXIT_FAILED = 1

# Process exit code for a run that stopped at an operator action.
EXIT_SUSPENDED = 2

# Process exit code for `status` on a log ID with no saved state.
EXIT_NO_STATE = 3

# Process exit code when another process holds the run's lock (`start`,
# `resume`, `cleanup`, or `status` while a run is executing).
EXIT_RUNNING = 4

# Process exit code when a polling stage yielded: the run is parked waiting for
# an external condition. Not a failure; `resume` once the condition is met.
EXIT_WAITING = 5

# Process exit code when one or more `subagent_action` stages were dispatched
# to an external subagent runner.
EXIT_DISPATCHED = 6

# Process exit code when `resume --stop_before_python` paused cleanly before a
# Python action, polling stage, or rollback action.
EXIT_STOPPED_BEFORE_PYTHON = 7

# Re-export JSON CLI output helpers from `json_output` for backwards compat.
JSON_SCHEMA_VERSION = json_output.JSON_SCHEMA_VERSION
LIGHTFLOW_VERSION = "0.9.12"
LAST_PROGRESS_RE = json_output.LAST_PROGRESS_RE
resume_cmd_with_state_dir = json_output.resume_cmd_with_state_dir
extract_json_flag = json_output.extract_json_flag
extract_cli_command = json_output.extract_cli_command
_sanitize_json_value = json_output.sanitize_json_value
build_run_json_result = json_output.build_run_json_result
finalize_json_envelope = json_output.finalize_json_envelope
dumps_json_envelope = json_output.dumps_json_envelope
redirect_stdout_to_stderr = json_output.redirect_stdout_to_stderr


STAMP_ICONS = {
    "PENDING": "🔄",
    "DISPATCHED": "🤖",
    "REPAIR": "🔁",
    "COMPLETED": "✅",
    "SKIPPED": "⏭️",
    "FAILED": "❌",
    "REJECTED": "🛑",
    "BLOCKED": "⛔",
    "PAUSED": "⏸️",
    "WAITING": "⏳",
}

# Prefix of the FAILED stamp message `resume --resolution=REJECT` writes.
REJECTED_PREFIX = engine.REJECTED_STAMP_PREFIX

# How long a contended lock is retried before giving up. Covers a `status`
# probe's momentary lock; a real run holds its lock far longer.
_LOCK_RETRY_SECONDS = 0.25
_LOCK_RETRY_INTERVAL_SECONDS = 0.025


def ensure_utf8_stdio(*, include_strict_utf8: bool = False) -> None:
  """Reconfigures stdout and stderr to UTF-8 with replacement error handling."""
  for stream in (sys.stdout, sys.stderr):
    enc = getattr(stream, "encoding", None)
    errs = getattr(stream, "errors", None)
    needs_utf8 = (
        isinstance(enc, str)
        and enc.lower().replace("-", "").replace("_", "") != "utf8"
    )
    needs_replace = (
        include_strict_utf8
        and isinstance(errs, str)
        and errs in ("strict", "surrogateescape")
    )
    if needs_utf8 or needs_replace:
      reconfigure = getattr(stream, "reconfigure", None)
      if callable(reconfigure):
        try:
          reconfigure(encoding="utf-8", errors="replace")
        except Exception:  # pylint: disable=broad-exception-caught
          pass


ensure_utf8_stdio()


def _try_lock(fd: Any, exclusive: bool) -> bool:
  """Takes a non-blocking lock; returns False if another process holds it."""
  try:
    if fcntl is not None:
      flags = fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH
      fcntl.flock(fd, flags | fcntl.LOCK_NB)
    elif msvcrt is not None:
      # msvcrt has no shared mode; every lock is exclusive.
      fd.seek(0)
      msvcrt.locking(fd.fileno(), msvcrt.LK_NBLCK, 1)
  except (BlockingIOError, PermissionError):
    # flock reports contention as EWOULDBLOCK, msvcrt as EACCES. Other
    # OSErrors (e.g. ENOLCK) are real failures and propagate.
    return False
  return True


def _lock_with_retry(fd: Any, exclusive: bool, retry_seconds: float) -> bool:
  """Calls `_try_lock`, retrying for `retry_seconds` on contention."""
  deadline = time.monotonic() + retry_seconds
  while not _try_lock(fd, exclusive):
    if time.monotonic() >= deadline:
      return False
    time.sleep(_LOCK_RETRY_INTERVAL_SECONDS)
  return True


def _unlock(fd: Any) -> None:
  """Releases a lock taken by `_try_lock`, ignoring errors."""
  try:
    if fcntl is not None:
      fcntl.flock(fd, fcntl.LOCK_UN)
    elif msvcrt is not None:
      fd.seek(0)
      msvcrt.locking(fd.fileno(), msvcrt.LK_UNLCK, 1)
  except OSError:
    pass


def _retry_on_windows_sharing(fn: Callable[[], Any]) -> Any:
  """Retries `fn` briefly on Windows file-sharing `PermissionError`s."""
  if os.name != "nt":
    return fn()
  deadline = time.monotonic() + _LOCK_RETRY_SECONDS
  while True:
    try:
      return fn()
    except PermissionError:
      if time.monotonic() >= deadline:
        raise
      time.sleep(_LOCK_RETRY_INTERVAL_SECONDS)


def current_operator() -> str:
  """Returns the invoking operator identity (with agent session provenance if set)."""
  explicit = os.environ.get("LIGHTFLOW_OPERATOR", "").strip()
  if explicit:
    return explicit
  try:
    user = getpass.getuser()
  except Exception:  # pylint: disable=broad-except
    user = "unknown"
  conv_id = os.environ.get("ANTIGRAVITY_CONVERSATION_ID", "").strip()
  if conv_id:
    return f"{user} (agent:{conv_id})"
  return user


_SAFE_WORKFLOW_ID_RE = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,127}$")


def _env_state_dir() -> Optional[str]:
  """Returns stripped `LIGHTFLOW_STATE_DIR` env value, or None if unset/blank."""
  raw = os.environ.get("LIGHTFLOW_STATE_DIR", "").strip()
  return raw or None


def validate_state_root_safety(path: str) -> None:
  """Rejects NUL bytes and filesystem roots for Lightflow state paths."""
  if "\x00" in path:
    raise ValueError("Invalid Lightflow state path: contains NUL byte.")
  raw = os.path.abspath(os.path.expanduser(path))
  real = os.path.realpath(raw)
  for candidate in (raw, real):
    if os.path.dirname(candidate) == candidate:
      raise ValueError(
          f"Unsafe filesystem root path blocked for Lightflow state: {path}"
      )


def normalize_state_dir(state_dir: Optional[str]) -> Optional[str]:
  """Validates and normalizes an explicit `--state_dir` CLI option."""
  if state_dir is None:
    return None
  if not isinstance(state_dir, str):
    raise ValueError(
        f"Invalid '--state_dir' value {state_dir!r}: expected a directory path."
    )
  cleaned = state_dir.strip()
  if not cleaned:
    return None
  if "\x00" in cleaned:
    raise ValueError("Invalid '--state_dir': path contains NUL byte.")
  return os.path.abspath(os.path.expanduser(cleaned))


def validate_log_id_with_state_dir(
    log_id: str, state_dir: Optional[str]
) -> Optional[str]:
  """Normalizes `--state_dir` and rejects combining it with path `--log_id`."""
  norm_state_dir = normalize_state_dir(state_dir)
  if norm_state_dir is not None and log_id:
    raw_id = str(log_id).strip()
    expanded_id = os.path.expanduser(raw_id)
    if (
        raw_id.startswith("/")
        or raw_id.startswith("~")
        or os.path.isabs(expanded_id)
    ):
      raise ValueError(
          "Cannot combine '--state_dir' with an absolute or '~'-prefixed"
          f" '--log_id' ({raw_id!r}); pass a logical log ID with"
          " '--state_dir', or omit '--state_dir'."
      )
  return norm_state_dir


class PassportManager:
  """Manages reading, writing, and locking workflow Passport state on disk."""

  def __init__(self, workflow_id: str, state_root: Optional[str] = None):
    self.workflow_id = str(workflow_id).strip()
    self.state_root = normalize_state_dir(state_root)
    expanded_id = os.path.expanduser(self.workflow_id)
    self._used_explicit_path = self.state_root is None and (
        self.workflow_id.startswith("/")
        or self.workflow_id.startswith("~")
        or os.path.isabs(expanded_id)
    )
    resolved_path = self._resolve_workflow_id(self.workflow_id)
    self._validate_path_safety(resolved_path)
    expanded_path = os.path.normpath(os.path.expanduser(resolved_path))
    if os.path.islink(expanded_path):
      raise ValueError(
          f"Refusing to use symlinked Lightflow state path: {expanded_path}"
      )
    self.resolved_path = os.path.realpath(expanded_path)

  @contextlib.contextmanager
  def lock(
      self, exclusive: bool = True, *, remove_if_uninitialized: bool = False
  ):
    """Context manager to acquire an advisory file lock on the state directory."""
    parent_dir = os.path.dirname(self.resolved_path)
    os.makedirs(parent_dir, mode=0o700, exist_ok=True)

    lock_path = self.resolved_path + ".lock"
    self._validate_path_safety(lock_path)

    open_flags = (
        os.O_CREAT
        | os.O_RDWR
        | getattr(os, "O_NOFOLLOW", 0)
        | getattr(os, "O_BINARY", 0)
    )
    deadline = time.monotonic() + _LOCK_RETRY_SECONDS
    stale_inode_retries = 0
    while True:
      raw_fd = _retry_on_windows_sharing(
          lambda: os.open(lock_path, open_flags, 0o600)
      )
      fd = os.fdopen(raw_fd, "r+b")
      try:
        remaining = max(0.0, deadline - time.monotonic())
        acquired = _lock_with_retry(fd, exclusive, remaining)
      except BaseException:
        fd.close()
        raise
      if not acquired:
        fd.close()
        raise LightflowRunningError(
            f"Could not acquire lock on workflow '{self.workflow_id}'."
            " Another process is running this workflow; wait for it to finish"
            " (check with 'status'), then retry."
        )
      if fcntl is not None:
        # On POSIX, another holder may have unlinked `lock_path` while holding
        # the lock right before releasing it. Verify our locked fd still names
        # the directory entry at `lock_path`; otherwise re-open and retry.
        try:
          fd_stat = os.fstat(fd.fileno())
          path_stat = os.lstat(lock_path)
          same_inode = (
              fd_stat.st_ino == path_stat.st_ino
              and fd_stat.st_dev == path_stat.st_dev
          )
        except FileNotFoundError:
          same_inode = False
        except BaseException:
          _unlock(fd)
          fd.close()
          raise
        if not same_inode:
          _unlock(fd)
          fd.close()
          stale_inode_retries += 1
          if stale_inode_retries >= 8 and time.monotonic() >= deadline:
            raise LightflowRunningError(
                f"Could not acquire lock on workflow '{self.workflow_id}'."
                " Another process is running this workflow; wait for it to"
                " finish (check with 'status'), then retry."
            )
          time.sleep(_LOCK_RETRY_INTERVAL_SECONDS)
          continue
      break

    try:
      yield
    finally:
      should_remove = (
          exclusive
          and remove_if_uninitialized
          and not os.path.exists(self.resolved_path)
          and not os.path.islink(lock_path)
      )
      if should_remove and fcntl is not None:
        # Unlink while still holding the exclusive lock so no concurrent waiter
        # can acquire this inode before its directory entry is removed.
        try:
          os.remove(lock_path)
        except OSError:
          pass
      _unlock(fd)
      fd.close()
      if should_remove and fcntl is None:
        # Windows cannot unlink an open file handle; removing after close is
        # safe there because Windows rejects unlinking a file held open by
        # another process.
        try:
          os.remove(lock_path)
        except OSError:
          pass

  def _open_shared_lock(self) -> tuple[Optional[Any], bool]:
    """Acquires a verified shared lock on `.lock` when the file exists.

    Returns:
      `(fd, False)` when holding `LOCK_SH` on the current `.lock` inode (caller
      must unlock and close `fd`), `(None, False)` when `.lock` does not exist,
      or `(None, True)` when another process holds the lock.
    """
    lock_path = self.resolved_path + ".lock"
    self._validate_path_safety(lock_path)
    open_flags = (
        os.O_RDWR | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_BINARY", 0)
    )
    retry_seconds = 0.0 if fcntl is not None else _LOCK_RETRY_SECONDS
    for _ in range(8):
      try:
        raw_fd = _retry_on_windows_sharing(
            lambda: os.open(lock_path, open_flags)
        )
      except FileNotFoundError:
        return None, False
      fd = os.fdopen(raw_fd, "r+b")
      try:
        acquired = _lock_with_retry(fd, False, retry_seconds)
      except BaseException:
        fd.close()
        raise
      if not acquired:
        fd.close()
        return None, True
      if fcntl is None:
        return fd, False
      try:
        fd_stat = os.fstat(fd.fileno())
        path_stat = os.lstat(lock_path)
        same_inode = (
            fd_stat.st_ino == path_stat.st_ino
            and fd_stat.st_dev == path_stat.st_dev
        )
      except FileNotFoundError:
        same_inode = False
      except BaseException:
        _unlock(fd)
        fd.close()
        raise
      if same_inode:
        return fd, False
      _unlock(fd)
      fd.close()
    return None, True

  def is_locked(self) -> bool:
    """Returns whether another process holds this run's lock.

    Read-only probe for `status`: never creates the lock file or its
    directory, and holds a lock only momentarily. Where locks are exclusive
    only (Windows), it retries briefly so two concurrent probes do not mistake
    each other for a running process.
    """
    fd, locked = self._open_shared_lock()
    if fd is not None:
      try:
        return False
      finally:
        _unlock(fd)
        fd.close()
    return locked

  def read_snapshot(self) -> tuple[Optional[schema.Passport], bool]:
    """Reads `(passport, is_running)` consistently against the run lock.

    Acquires a brief shared lock around `load_passport()` when a lock file
    exists, so an idle read (`is_running=False`) cannot observe a stale
    mid-flight snapshot from a writer releasing its exclusive lock.

    Returns:
      Tuple `(passport, is_running)`.
    """
    fd, locked = self._open_shared_lock()
    if fd is not None:
      try:
        return self.load_passport(), False
      finally:
        _unlock(fd)
        fd.close()
    if locked:
      return self.load_passport(), True
    # No lock file existed when probed; load passport, then re-probe `.lock`.
    # If a run started and already finished between probing and reading, reload
    # under `LOCK_SH` so we never pair a mid-flight snapshot with idle state.
    passport = self.load_passport()
    fd, locked = self._open_shared_lock()
    if fd is not None:
      try:
        return self.load_passport(), False
      finally:
        _unlock(fd)
        fd.close()
    return passport, locked

  def _resolve_workflow_id(self, workflow_id: str) -> str:
    """Resolves a logical workflow ID or explicit path to a state directory."""
    expanded = os.path.expanduser(workflow_id)
    if (
        workflow_id.startswith("/")
        or workflow_id.startswith("~")
        or os.path.isabs(expanded)
    ):
      return expanded
    if not _SAFE_WORKFLOW_ID_RE.match(workflow_id):
      raise ValueError(
          f"Invalid workflow_id '{workflow_id}'. Logical IDs must match"
          " ^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,127}$ without path separators."
      )
    cleaned_id = workflow_id.lower().strip()
    if cleaned_id != workflow_id.strip():
      # stderr, so stdout stays clean for callers that parse it.
      print(
          f"ℹ️ Log IDs are case-insensitive: '{workflow_id.strip()}' shares"
          f" state with '{cleaned_id}'.",
          file=sys.stderr,
      )
    state_root = (
        os.path.abspath(os.path.expanduser(self.state_root))
        if self.state_root
        else default_state_root()
    )
    return os.path.join(state_root, f"lightflow_state_{cleaned_id}")

  def _validate_platform_sandbox(
      self, path: str, normalized: str, env_state_dir: Optional[str]
  ) -> None:
    """Validates OSS sandbox and tempdir containment rules."""
    gemini_sandbox = os.path.realpath(os.path.expanduser("~/.gemini/"))
    lightflow_sandbox = os.path.realpath(os.path.expanduser("~/.lightflow/"))
    sys_tmp = os.path.realpath(tempfile.gettempdir())
    real_slash_tmp = os.path.realpath("/tmp")

    allowed_roots = [
        gemini_sandbox,
        lightflow_sandbox,
        sys_tmp,
        real_slash_tmp,
    ]
    if self.state_root:
      allowed_roots.append(
          os.path.realpath(os.path.expanduser(self.state_root))
      )
    elif env_state_dir:
      try:
        validate_state_root_safety(env_state_dir)
      except ValueError:
        pass
      else:
        allowed_roots.append(
            os.path.realpath(os.path.expanduser(env_state_dir))
        )

    norm_target = os.path.normcase(normalized)
    if any(
        norm_target == os.path.normcase(r) for r in (*allowed_roots, "/tmp")
    ):
      raise ValueError("Cannot operate on the sandbox root directory itself.")

    def _is_within(root: str, target: str) -> bool:
      try:
        nc_root = os.path.normcase(root)
        nc_target = os.path.normcase(target)
        return (
            nc_target != nc_root
            and os.path.commonpath([nc_root, nc_target]) == nc_root
        )
      except ValueError:
        return False

    is_in_sandbox = any(_is_within(root, normalized) for root in allowed_roots)
    is_in_tmp = normalized.startswith("/tmp/")

    if is_in_tmp and len(normalized.split("/")) < 3:
      raise ValueError(f"Unsafe tmp path blocked: {path}")

    if not (is_in_sandbox or is_in_tmp):
      raise ValueError(f"Unsafe directory path blocked: {path}")

    base_name = os.path.basename(normalized)
    if base_name.endswith(".lock"):
      base_name = base_name[: -len(".lock")]
    if not base_name.startswith("lightflow_state_"):
      raise ValueError(
          f"Unsafe state directory basename '{base_name}': must start with"
          " 'lightflow_state_'."
      )

  def _validate_path_safety(self, path: str) -> None:
    """Validates that the path resides within allowed safe directories."""
    validate_state_root_safety(path)
    raw_path = os.path.abspath(os.path.expanduser(path))
    normalized = os.path.realpath(raw_path)
    for candidate in (raw_path, normalized):
      parent = os.path.dirname(candidate)
      if os.path.dirname(parent) == parent:
        raise ValueError(
            f"Unsafe filesystem root path blocked for Lightflow state: {path}"
        )
    env_state_dir = _env_state_dir()
    if self.state_root:
      validate_state_root_safety(self.state_root)
    elif not self._used_explicit_path and env_state_dir:
      validate_state_root_safety(env_state_dir)
    self._validate_platform_sandbox(path, normalized, env_state_dir)

    if os.path.exists(normalized) and hasattr(os, "getuid"):
      try:
        st = os.stat(normalized)
        if st.st_uid != os.getuid():
          raise ValueError(
              f"Directory ownership conflict: '{path}' is owned by UID"
              f" {st.st_uid}, but the current process is running as UID"
              f" {os.getuid()}."
          )
      except FileNotFoundError:
        return
      except OSError as e:
        raise ValueError(
            f"Failed to verify directory ownership of '{path}': {e}"
        ) from e

  @property
  def passport_file(self) -> str:
    """Returns the absolute path to the passport.json file for this run."""
    return os.path.join(self.resolved_path, "passport.json")

  def load_passport(self) -> Optional[schema.Passport]:
    """Loads the passport state from disk.

    Safe to call without acquiring `lock(exclusive=False)` during active runs
    because `save_passport` writes to a temporary file and commits via atomic
    `os.replace`, preventing partial reads.

    Returns:
      The parsed `Passport` object, or `None` if no passport exists on disk.

    Raises:
      StateCorruptedError: If the passport file exists but cannot be parsed.
    """
    passport_file = self.passport_file
    if not os.path.exists(passport_file):
      return None
    try:

      def _read() -> str:
        with open(passport_file, "r", encoding="utf-8") as f:
          return f.read()

      return engine.passport_from_json(_retry_on_windows_sharing(_read))
    except FileNotFoundError:
      return None
    except Exception as e:
      raise StateCorruptedError(
          "Failed to load or parse workflow passport state from disk at"
          f" '{passport_file}': {e}"
      ) from e

  def save_passport(self, passport: schema.Passport) -> None:
    """Saves the passport state to disk atomically."""
    if os.path.islink(self.resolved_path):
      raise ValueError(
          f"Refusing to write to symlinked state path: '{self.resolved_path}'."
      )
    os.makedirs(self.resolved_path, mode=0o700, exist_ok=True)
    self._validate_path_safety(self.resolved_path)
    passport_file = self.passport_file
    json_str = engine.passport_to_json(passport)
    temp_file = None
    try:
      with tempfile.NamedTemporaryFile(
          mode="w",
          dir=self.resolved_path,
          prefix="passport.json.tmp-",
          delete=False,
          encoding="utf-8",
      ) as f:
        temp_file = f.name
        f.write(json_str)
        f.flush()
        os.fsync(f.fileno())
      tmp_path = temp_file
      _retry_on_windows_sharing(lambda: os.replace(tmp_path, passport_file))
      temp_file = None
    except BaseException as e:
      if temp_file and os.path.exists(temp_file):
        try:
          os.remove(temp_file)
        except OSError:
          pass
      if isinstance(e, Exception):
        raise StateCorruptedError(
            f"Failed to save passport state to disk: {e}"
        ) from e
      raise

  def delete_state(self, remove_lock: bool = True) -> None:
    """Deletes the workflow state directory and optionally the advisory lock file."""
    if os.path.islink(self.resolved_path):
      raise ValueError(
          f"Refusing to delete symlinked state path: '{self.resolved_path}'."
      )
    self._validate_path_safety(self.resolved_path)
    if os.path.exists(self.resolved_path):
      base_name = os.path.basename(self.resolved_path)
      if not base_name.startswith("lightflow_state_"):
        unexpected = [
            entry
            for entry in os.listdir(self.resolved_path)
            if entry not in ("passport.json", ".dispatch_root")
            and not entry.startswith("passport.json.tmp-")
            and not (
                entry.startswith(".tmp_lightflow_") and entry.endswith(".tmp")
            )
        ]
        if unexpected:
          raise ValueError(
              "Refusing to delete non-lightflow_state_ directory"
              f" '{self.resolved_path}' containing unexpected files:"
              f" {unexpected}"
          )
      _retry_on_windows_sharing(lambda: shutil.rmtree(self.resolved_path))
    if remove_lock:
      lock_path = self.resolved_path + ".lock"
      if os.path.exists(lock_path) and not os.path.islink(lock_path):
        try:
          os.remove(lock_path)
        except OSError:
          pass


# Kept for callers that imported it from here.
resolve_lightflow_path = engine.resolve_lightflow_path

_TRIGGER_RULE_NAMES = {0: "ALL_SUCCESS", 1: "ALL_DONE", 2: "NONE_FAILED"}


def trigger_rule_name(stage_proto: schema.Stage) -> str:
  """Returns the stage's trigger rule as a name (ALL_SUCCESS by default).

  Args:
    stage_proto: The stage definition.

  Returns:
    The rule name, e.g. "ALL_DONE".
  """
  rule = getattr(stage_proto, "trigger_rule", 0)
  if hasattr(rule, "name"):
    return str(rule.name)
  try:
    return _TRIGGER_RULE_NAMES.get(rule, "") or "ALL_SUCCESS"
  except TypeError:
    return "ALL_SUCCESS"


def parse_bounded_int_flag(
    flag_name: str,
    value: Optional[int | str],
    *,
    min_value: int,
    max_value: Optional[int] = None,
) -> Optional[int]:
  """Parses and validates an optional bounded integer CLI flag."""
  if value is None:
    return None
  bounds = (
      f"between {min_value} and {max_value}"
      if max_value is not None
      else f">= {min_value}"
  )
  if isinstance(value, bool):
    raise ValueError(
        f"Invalid '{flag_name}' value {value!r}: expected an integer {bounds}."
    )
  if isinstance(value, str):
    stripped = value.strip()
    try:
      parsed = int(stripped)
    except ValueError as e:
      raise ValueError(
          f"Invalid '{flag_name}' value {value!r}: expected an integer"
          f" {bounds}."
      ) from e
  elif isinstance(value, int):
    parsed = value
  else:
    raise ValueError(
        f"Invalid '{flag_name}' value {value!r}: expected an integer {bounds}."
    )
  if parsed < min_value or (max_value is not None and parsed > max_value):
    raise ValueError(f"Invalid '{flag_name}' value {parsed}: must be {bounds}.")
  return parsed


def latest_stamp_is_poll_yield(
    passport: schema.Passport, stage_name: str
) -> bool:
  """True when `stage_name`'s latest stamp is a polling yield (timeout/attempts)."""
  for stamp in reversed(list(passport.stamps)):
    if stamp.stage_name == stage_name:
      return effective_status_name(stamp) == "WAITING"
  return False


def rearm_yielded_polls(
    ordered_stages: list[str], passport: schema.Passport, operator: str
) -> list[str]:
  """Re-arms polling stages that yielded, so a `resume` polls them again.

  Answering a gate continues the run without the general re-arm pass; a poll
  that yielded in a parallel branch must still be retried rather than left
  looking failed.

  Args:
    ordered_stages: Topological stage order.
    passport: The run's Passport (mutated in place).
    operator: Who triggered the resume, for the stamp message.

  Returns:
    The re-armed stage names.
  """
  rearmed = [
      s for s in ordered_stages if latest_stamp_is_poll_yield(passport, s)
  ]
  for stage_name in rearmed:
    engine.add_stamp(
        passport,
        stage_name,
        schema.StampStatus.PENDING,
        f"Re-armed by {operator}: polling again.",
        reason=schema.Stamp.POLL_RESUME,
    )
    print(f"↻ {stage_name} re-armed: polling again.")
  return rearmed


ROLLBACK_FAILED_RE = engine.payload_lib.ROLLBACK_FAILED_RE
_ROLLBACK_SKIPPED_RE = engine.payload_lib.ROLLBACK_SKIPPED_RE
rollback_outcome = engine.rollback_outcome


_MISSING_KEY_RE = re.compile(
    r"no such key(?:/index)? '([^']+)'.*?\(in expression '(.*?)'\)", re.S
)

effective_status_name = engine.effective_status_name


class StageStatusPartition(NamedTuple):
  """Effective per-stage statuses and ordered action buckets."""

  effective: dict[str, str]
  dispatched: list[str]
  repairing: list[str]
  paused: list[str]
  failed: list[str]
  rejected: list[str]
  waiting: list[str]
  unfinished: list[str]


def partition_stages_by_status(
    ordered_stages: Sequence[str], latest: Mapping[str, Any]
) -> StageStatusPartition:
  """Computes effective stage statuses and groups stages into action buckets."""
  effective = {
      s: effective_status_name(latest[s]) if s in latest else ""
      for s in ordered_stages
  }
  return StageStatusPartition(
      effective=effective,
      dispatched=[s for s in ordered_stages if effective[s] == "DISPATCHED"],
      repairing=[s for s in ordered_stages if effective[s] == "REPAIR"],
      paused=[s for s in ordered_stages if effective[s] == "PAUSED"],
      failed=[s for s in ordered_stages if effective[s] == "FAILED"],
      rejected=[s for s in ordered_stages if effective[s] == "REJECTED"],
      waiting=[s for s in ordered_stages if effective[s] == "WAITING"],
      unfinished=[
          s
          for s in ordered_stages
          if effective[s] not in ("COMPLETED", "SKIPPED")
      ],
  )


def validate_string_flag(flag_name: str, value: Any) -> str:
  """Validates a string CLI flag, rejecting bare booleans and containers."""
  if value is None:
    return ""
  if isinstance(value, (bool, list, dict, set, tuple)):
    raise ValueError(
        f"Invalid '--{flag_name}' value {value!r}: expected a string."
    )
  return str(value).strip()


def build_not_found_error(
    pm: PassportManager,
    log_id: str,
    norm_state_dir: Optional[str],
    *,
    context: Literal["status", "resume", "visualize", "rewind", "replay"],
) -> tuple[dict[str, Any], LightflowStateNotFoundError]:
  """Builds the structured `NOT_FOUND` JSON envelope and user-facing error."""
  json_result = {
      "lightflow": None,
      "log_id": pm.workflow_id,
      "state_dir": norm_state_dir,
      "state": "NOT_FOUND",
  }
  state_root = os.path.dirname(pm.resolved_path)
  if context == "visualize":
    return json_result, LightflowStateNotFoundError(
        f"No workflow state found for log ID '{log_id}' in {state_root}"
        " (cannot infer --lightflow)."
    )
  where = (
      f"under {state_root}"
      if os.path.isdir(state_root)
      else f"under {state_root} (that directory does not exist)"
  )
  sd_flag = (
      engine.payload_lib.format_cli_flag("--state_dir", norm_state_dir)
      if norm_state_dir
      else ""
  )
  if context == "resume":
    if sd_flag:
      msg = (
          f"No execution state found for log ID '{log_id}' {where}. Nothing"
          " to resume; check --state_dir, use 'start' to begin a new run, or"
          f" run 'list {sd_flag}'."
      )
    else:
      msg = (
          f"No execution state found for log ID '{log_id}' {where}. Nothing"
          " to resume; use 'start' to begin a new run, or 'list' to find the"
          " right log ID."
      )
  elif context == "rewind":
    if sd_flag:
      msg = (
          f"No execution state found for log ID '{log_id}' {where}. Nothing"
          f" to rewind; check --state_dir, or run 'list {sd_flag}'."
      )
    else:
      msg = (
          f"No execution state found for log ID '{log_id}' {where}. Nothing"
          " to rewind; check LIGHTFLOW_STATE_DIR, or run 'list'."
      )
  elif context == "replay":
    if sd_flag:
      msg = (
          f"No execution state found for log ID '{log_id}' {where}. Nothing"
          f" to replay; check --state_dir, or run 'list {sd_flag}'."
      )
    else:
      msg = (
          f"No execution state found for log ID '{log_id}' {where}. Nothing"
          " to replay; check LIGHTFLOW_STATE_DIR, or run 'list'."
      )
  elif context == "status":
    if sd_flag:
      msg = (
          f"No execution state found for log ID '{log_id}' {where}. Check"
          f" --state_dir, or run 'list {sd_flag}'."
      )
    else:
      msg = (
          f"No execution state found for log ID '{log_id}' {where}. Check"
          " LIGHTFLOW_STATE_DIR, or run 'list'."
      )
  else:
    raise ValueError(f"Unknown NOT_FOUND context: {context!r}")
  return json_result, LightflowStateNotFoundError(msg)


def compute_blocked_by_waiters(
    runner: engine.LightflowEngine,
    latest_stamp_by_stage: Mapping[str, Any],
) -> set[str]:
  """Returns stages downstream of paused/waiting/dispatched/failed/rejected."""
  blocked: set[str] = set()
  for name, st in latest_stamp_by_stage.items():
    if effective_status_name(st) in (
        "PAUSED",
        "WAITING",
        "DISPATCHED",
        "FAILED",
        "REJECTED",
    ):
      blocked.update(runner.get_downstream_dependents(name))
  return blocked


def merge_payload_with_secret_scrub(
    runner: engine.LightflowEngine,
    passport: schema.Passport,
    extra_payload: Mapping[str, Any],
    *,
    operator: Optional[str] = None,
) -> None:
  """Merges `extra_payload` into `passport.payload` and scrubs lost secrets.

  Args:
    runner: Compiled engine whose secret keys and scrubbers govern redaction.
    passport: Run Passport mutated in place.
    extra_payload: Mapping of top-level keys to merge into `passport.payload`.
    operator: Optional operator identity; `None` leaves `payload["operator"]`
      unchanged.
  """
  payload_dict = engine.payload_to_dict(passport.payload)
  if extra_payload:
    pre_payload = (
        copy.deepcopy(payload_dict) if runner.lightflow.secret_keys else None
    )
    runner.scrub_passport_stamps(passport, payload_dict)
    payload_dict.update(extra_payload)
    if pre_payload is not None:
      runner.scrub_lost_secrets(passport, pre_payload, payload_dict)
  if operator is not None:
    payload_dict["operator"] = operator
  engine.set_payload(passport.payload, payload_dict)


def _precedence_run_state(
    statuses: Collection[str], *, running: bool
) -> Optional[str]:
  """Returns the highest-precedence active/terminal state, or None."""
  if running:
    return "RUNNING"
  for candidate in (
      "FAILED",
      "REJECTED",
      "REPAIR",
      "DISPATCHED",
      "PAUSED",
      "WAITING",
  ):
    if candidate in statuses:
      return candidate
  return None


def run_state(
    stage_names: list[str],
    stamps: Any,
    *,
    running: bool = False,
) -> str:
  """Computes the overall run state (`status` and the visualizer header)."""
  latest = engine.latest_stamps_by_stage(stamps)
  names = stage_names or list(latest.keys())
  status_set = {
      effective_status_name(latest[s]) if s in latest else "" for s in names
  }
  active = _precedence_run_state(status_set, running=running)
  if active is not None:
    return active
  if any(s not in ("COMPLETED", "SKIPPED") for s in status_set):
    return "INCOMPLETE"
  return "COMPLETED"


def is_execution_pending_stamp(stamp: Any) -> bool:
  """True when `stamp` is a stage-execution entry PENDING stamp.

  Excludes queued `REARMED` and `POLL_RESUME` control-flow stamps (falling back
  to Lightflow's legacy `"Re-armed by "` / `"Re-armed for retry by "` prefixes
  for passports written before `Reason` existed).

  Args:
    stamp: Passport Stamp dataclass or serialized stamp dictionary.

  Returns:
    Whether the stamp marks an in-flight stage execution entry.
  """
  if effective_status_name(stamp) != "PENDING":
    return False
  if (
      engine.is_rearmed_stamp(stamp)
      or engine.is_poll_resume_stamp(stamp)
      or engine.is_subagent_repair_stamp(stamp)
  ):
    return False
  message = (
      stamp.get("message") or ""
      if isinstance(stamp, dict)
      else stamp.message or ""
  )
  return not message.startswith(("Re-armed by ", "Re-armed for retry by "))


def interrupted_stages(ordered_stages: list[str], stamps: Any) -> list[str]:
  """Lists stages whose latest stamp is an in-flight PENDING stamp."""
  latest = engine.latest_stamps_by_stage(stamps)
  return [
      stage_name
      for stage_name in ordered_stages
      if (stamp := latest.get(stage_name)) is not None
      and is_execution_pending_stamp(stamp)
  ]


def runnable_pending_stages(
    ordered_stages: list[str],
    stamps: Any,
    *,
    blocked_stages: Collection[str] = (),
    include_unstarted: bool = False,
) -> list[str]:
  """Lists unblocked runnable PENDING (and optionally unstarted) stages."""
  blocked = set(blocked_stages)
  latest = engine.latest_stamps_by_stage(stamps)
  return [
      stage_name
      for stage_name in ordered_stages
      if stage_name not in blocked
      and (
          (include_unstarted and stage_name not in latest)
          or (
              (stamp := latest.get(stage_name)) is not None
              and effective_status_name(stamp) == "PENDING"
              and not engine.is_subagent_dispatch_stamp(stamp)
          )
      )
  ]


def missing_top_level_keys_from_failures(
    messages_by_stage: dict[str, str], failed_stages: list[str]
) -> list[str]:
  """Extracts top-level payload keys named by strict-mode failures.

  Only keys referenced as `payload.<key>` / `payload['<key>']` in the failing
  expression qualify; `payload.outputs.<stage>.<key>` misses are code bugs,
  not missing seeds.

  Args:
    messages_by_stage: Stage name -> latest stamp message (str).
    failed_stages: Stage names that failed in this run.

  Returns:
    Distinct missing top-level keys, in failure order.
  """
  keys: list[str] = []
  for stage_name in failed_stages:
    message = messages_by_stage.get(stage_name) or ""
    if "; found in payload.outputs." in message:
      continue
    m = _MISSING_KEY_RE.search(message)
    if not m:
      continue
    key, expr = m.group(1), m.group(2)
    if (
        f"payload.{key}" in expr
        or f"payload['{key}']" in expr
        or f'payload["{key}"]' in expr
    ) and key not in keys:
      keys.append(key)
  return keys


def continue_command(
    runner: Any, log_id: str, *, include_lightflow: bool
) -> str:
  """Renders the plain `resume` command that continues a failed run."""
  try:
    prefix = runner.resume_prefix()
  except Exception:  # pylint: disable=broad-exception-caught
    prefix = ""
  if not isinstance(prefix, str) or not prefix:
    prefix = "lightflow"
  args = [prefix, "resume"]
  manifest = getattr(runner, "lightflow_path", "")
  if include_lightflow and isinstance(manifest, str) and manifest:
    args.append(engine.payload_lib.format_cli_flag("--lightflow", manifest))
  args.append(engine.payload_lib.format_cli_flag("--log_id", log_id))
  cli_state_dir = getattr(runner, "cli_state_dir", None)
  if isinstance(cli_state_dir, str) and cli_state_dir:
    args.append(
        engine.payload_lib.format_cli_flag("--state_dir", cli_state_dir)
    )
  return " ".join(args)


def _abs_cli_path(raw: Any) -> Optional[str]:
  """Returns normalized absolute path for non-empty NUL-free `raw`, or None."""
  if not isinstance(raw, str) or not raw or "\x00" in raw:
    return None
  return os.path.abspath(os.path.expanduser(raw))


def continue_exec_argv(
    runner: Any,
    log_id: str,
    *,
    include_lightflow: bool,
    max_concurrency: Optional[int] = None,
    max_poll_wait_seconds: Optional[int] = None,
) -> list[str]:
  """Builds direct executable argv for headless `resume` chaining, or `[]`."""
  if not isinstance(log_id, str) or not log_id:
    return []
  try:
    raw_prefix = runner.resume_exec_argv()
  except Exception:  # pylint: disable=broad-exception-caught
    return []
  if (
      not isinstance(raw_prefix, (list, tuple))
      or not raw_prefix
      or not all(isinstance(tok, str) and tok for tok in raw_prefix)
      or not os.path.isabs(raw_prefix[0])
  ):
    return []
  args = list(raw_prefix) + ["resume"]
  if include_lightflow:
    manifest_abs = _abs_cli_path(getattr(runner, "lightflow_path", ""))
    if manifest_abs is None:
      return []
    args.append(f"--lightflow={manifest_abs}")
  args.append(f"--log_id={log_id}")
  cli_state_dir = getattr(runner, "cli_state_dir", None)
  if isinstance(cli_state_dir, str) and cli_state_dir:
    state_abs = _abs_cli_path(cli_state_dir)
    if state_abs is None:
      return []
    args.append(f"--state_dir={state_abs}")
  for flag, val, lo, hi in (
      ("--max_concurrency", max_concurrency, 1, engine.MAX_CONCURRENCY_LIMIT),
      ("--max_poll_wait_seconds", max_poll_wait_seconds, 0, None),
  ):
    if val is None:
      continue
    if (
        not isinstance(val, int)
        or isinstance(val, bool)
        or val < lo
        or (hi is not None and val > hi)
    ):
      return []
    args.append(f"{flag}={val}")
  return [] if any("\x00" in tok for tok in args) else args


def format_declared_effects_lines(
    runner: engine.LightflowEngine,
    ordered_stages: list[str],
    *,
    include_kind: bool = True,
) -> list[str]:
  """Builds compact summary lines for stages declaring `effects`."""
  lines: list[str] = []
  raw_loop_meta = getattr(runner, "loop_metadata", None)
  if isinstance(raw_loop_meta, engine.LoopMetadata) and raw_loop_meta.has_loops:
    loop_meta = raw_loop_meta
  else:
    loop_meta = None
  seen_loop_inner: set[tuple[str, str]] = set()
  for stage_name in ordered_stages:
    st = runner.get_stage(stage_name)
    if not st or not st.effects:
      continue
    if include_kind:
      if st.HasField("subagent_action") and st.subagent_action:
        kind = " (subagent_action)"
      elif st.HasField("operator_action") and st.operator_action:
        kind = " (operator_action)"
      elif st.HasField("polling_policy") and st.polling_policy:
        kind = " (polling_policy)"
      else:
        kind = " (python_action)"
    else:
      kind = ""
    if loop_meta is not None and stage_name in loop_meta.stage_to_loop:
      loop_name, _, inner_name = loop_meta.stage_to_loop[stage_name]
      if (loop_name, inner_name) in seen_loop_inner:
        continue
      seen_loop_inner.add((loop_name, inner_name))
      spec = loop_meta.get_collector(loop_name)
      max_iters = spec.reachable_iterations(inner_name) if spec else 1
      if max_iters <= 0:
        continue
      lines.append(
          f"  - {loop_name} → {inner_name}{kind} (×{max_iters} max):"
          f" {', '.join(st.effects)}"
      )
      continue
    lines.append(f"  - {stage_name}{kind}: {', '.join(st.effects)}")
  return lines


def raise_for_run_state(
    state: str,
    paused: list[str],
    failed: list[str],
    rejected: list[str],
    unfinished: list[str],
    *,
    resume_hint: str = "",
    waiting: Optional[list[str]] = None,
    dispatched: Optional[list[str]] = None,
    repairing: Optional[list[str]] = None,
    payload_hint: str = "",
    already_reported_dispatched: bool = False,
    env_note: str = "",
) -> None:
  """Raises the exception the runner maps to `state`'s exit code."""
  waiting = waiting or []
  dispatched = dispatched or []
  repairing = repairing or []
  if state == "RUNNING":
    raise LightflowRunningError(
        "Lightflow is running in another process. Wait for it to finish and"
        " check 'status' again; do not run 'resume' or 'start' meanwhile."
    )
  if state == "DISPATCHED":
    cmd = resume_hint or "lightflow resume --log_id=<id>"
    raise LightflowSubagentDispatchedError(
        "Lightflow has dispatched subagent stage(s)"
        f" {', '.join(dispatched)}. Run the dispatched subagent stage(s), then"
        f" continue with: {cmd}",
        already_reported=already_reported_dispatched,
    )
  if state == "REPAIR":
    cmd = resume_hint or "lightflow resume --log_id=<id>"
    stages_label = ", ".join(repairing or unfinished)
    raise LightflowRunFailedError(
        f"Lightflow has subagent stage(s) queued for repair: {stages_label}."
        f" Run '{cmd}' to materialize the repair dispatch.",
        env_note=env_note,
    )
  if state == "PAUSED":
    raise LightflowAlreadyPausedError(
        f"Lightflow is paused at operator action(s) {', '.join(paused)}."
        " Follow the gate's instructions, then run 'resume'."
    )
  if state == "FAILED":
    suffix = f" Rejected gates: {', '.join(rejected)}." if rejected else ""
    how = f" then run: {resume_hint}" if resume_hint else " and run 'resume'"
    raise LightflowRunFailedError(
        f"Lightflow failed. Root failure(s): {', '.join(failed)}.{suffix} Fix"
        " the root"
        f" cause{how}",
        env_note=env_note,
    )
  if state == "REJECTED":
    gate = rejected[0]
    cmd = resume_hint or "lightflow resume --log_id=<id>"
    payload_suffix = f" {payload_hint}" if payload_hint else ""
    raise LightflowRunFailedError(
        f"Lightflow stopped: operator gate(s) {', '.join(rejected)} were"
        " rejected."
        " Nothing to fix. To re-open the gate and decide again in one call:"
        f" {cmd} --stage={gate} --resolution=APPROVE|REJECT{payload_suffix}"
        f" (or just {cmd} --stage={gate} to re-open it and pause there).",
        env_note=env_note,
    )
  if state == "WAITING":
    cmd = resume_hint or "lightflow resume --log_id=<id>"
    raise LightflowWaitingError(
        f"Lightflow is waiting: polling stage(s) {', '.join(waiting)} yielded"
        " before their external condition was met. Nothing to fix; once it is"
        " met,"
        f" continue with: {cmd}",
        env_note=env_note,
    )
  if state == "INCOMPLETE":
    cmd = resume_hint or "lightflow resume --log_id=<id>"
    raise LightflowRunFailedError(
        f"Lightflow has unfinished stages: {', '.join(unfinished)}. Continue"
        f" with: {cmd}",
        env_note=env_note,
    )


def parse_payload_arg(
    payload: str | dict[str, Any],
    *,
    context_label: str = "--payload",
    allow_outputs: bool = False,
) -> dict[str, Any]:
  """Parses a payload dict, JSON string, or `@<file>` / `@-` file reference."""
  if isinstance(payload, dict):
    parsed: Any = dict(payload)
  elif isinstance(payload, str):
    stripped = payload.strip()
    if stripped.startswith("@") and len(stripped) > 1:
      file_ref = stripped[1:]
      if file_ref == "-":
        raw_json = sys.stdin.read().lstrip("\ufeff")
      else:
        file_path = os.path.expanduser(file_ref)
        if not os.path.isabs(file_path):
          try:
            in_runfiles = any(
                part.endswith(".runfiles") for part in os.getcwd().split(os.sep)
            )
          except OSError:
            in_runfiles = False
          if in_runfiles or not os.path.isfile(file_path):
            for env_var in (
                "BUILD_WORKING_DIRECTORY",
                "BUILD_WORKSPACE_DIRECTORY",
            ):
              base = os.environ.get(env_var, "").strip()
              if base:
                candidate = os.path.join(base, file_path)
                if os.path.isfile(candidate):
                  file_path = candidate
                  break
        try:
          with open(file_path, "r", encoding="utf-8-sig") as f:
            raw_json = f.read()
        except OSError as e:
          raise ValueError(
              f"{context_label} / --payload_file: cannot read payload file"
              f" '{file_ref}': {e.strerror or e}"
          ) from e
      try:
        parsed = json.loads(raw_json)
      except json.JSONDecodeError as e:
        raise ValueError(
            f"Failed to parse {context_label} JSON from '{stripped}': {e}"
        ) from e
    else:
      try:
        parsed = json.loads(payload.removeprefix("\ufeff"))
      except json.JSONDecodeError as e:
        raise ValueError(
            f"Failed to parse {context_label} JSON: {e}. Tip: you can pass a"
            " JSON file via --payload=@payload.json (or --payload=@- for"
            " stdin)."
        ) from e
  else:
    parsed = payload

  if not isinstance(parsed, dict):
    raise ValueError(
        f"{context_label} must be a JSON object (dictionary), got:"
        f" {type(parsed).__name__}"
    )

  if not allow_outputs and engine.STAGE_OUTPUTS_KEY in parsed:
    raise ValueError(
        f"{context_label} cannot contain reserved key"
        f" '{engine.STAGE_OUTPUTS_KEY}'; stage outputs are managed by the"
        " engine."
    )
  return dict(parsed)


def resolve_payload_input(payload: Any, payload_file: Any = None) -> Any:
  """Normalizes `--payload` and `--payload_file` into one payload argument."""
  if payload_file is None:
    return payload
  if not isinstance(payload_file, str) or not payload_file.strip():
    raise ValueError("--payload_file requires a file path.")
  cleaned = payload_file.strip()
  if isinstance(payload, dict):
    has_explicit_payload = bool(payload)
  elif isinstance(payload, str):
    has_explicit_payload = bool(payload.strip() not in ("{}", ""))
  else:
    has_explicit_payload = payload is not None
  if has_explicit_payload:
    raise ValueError("Cannot specify both --payload and --payload_file.")
  return cleaned if cleaned.startswith("@") else f"@{cleaned}"


class RunSummary(NamedTuple):
  """One saved run as reported by `collect_runs` / `lightflow list`."""

  log_id: str
  lightflow_name: str
  state: str
  last_activity: float
  lightflow_path: str
  error: str


def default_state_root() -> str:
  """Returns the directory that logical log IDs resolve under."""
  env_state_dir = _env_state_dir()
  if env_state_dir:
    return os.path.expanduser(env_state_dir)
  return _platform_state_root()


def _platform_state_root() -> str:
  """Returns this edition's state root when `LIGHTFLOW_STATE_DIR` is unset."""
  return os.path.expanduser("~/.lightflow")


def collect_runs(
    state_dir: str = "",
) -> tuple[list[RunSummary], list[str], str]:
  """Scans the state directory for saved runs and orphan lock files.

  Args:
    state_dir: Directory to scan; defaults to `default_state_root()`.

  Returns:
    `(runs, orphan_lock_log_ids, root)` with `runs` sorted newest first.
  """
  norm_state_dir = normalize_state_dir(state_dir)
  root = norm_state_dir or os.path.abspath(default_state_root())
  validate_state_root_safety(root)
  prefix = "lightflow_state_"
  runs: list[RunSummary] = []
  orphan_locks: list[str] = []
  if not os.path.isdir(root):
    return runs, orphan_locks, root
  for entry in sorted(os.listdir(root)):
    if not entry.startswith(prefix):
      continue
    full = os.path.join(root, entry)
    if entry.endswith(".lock"):
      if not os.path.isdir(full[: -len(".lock")]):
        orphan_locks.append(entry[len(prefix) : -len(".lock")])
      continue
    if not os.path.isdir(full):
      continue
    log_id = entry[len(prefix) :]
    try:
      pm = PassportManager(full, state_root=root)
      passport, is_running = pm.read_snapshot()
    except Exception as e:  # pylint: disable=broad-exception-caught
      runs.append(RunSummary(log_id, "", "UNREADABLE", 0.0, "", str(e)[:120]))
      continue
    if passport is None:
      runs.append(
          RunSummary(
              log_id,
              "",
              "RUNNING" if is_running else "EMPTY",
              0.0,
              "",
              "",
          )
      )
      continue
    state, last_ts = _summarise_run(passport, is_running)
    runs.append(
        RunSummary(
            log_id,
            passport.lightflow_name or "",
            state,
            last_ts,
            passport.lightflow_path or "",
            "",
        )
    )
  runs.sort(key=lambda r: r.last_activity, reverse=True)
  return runs, orphan_locks, root


STATE_ICONS = {
    "RUNNING": "🔄",
    "DISPATCHED": "🤖",
    "REPAIR": "🔁",
    "PAUSED": "⏸️",
    "FAILED": "❌",
    "REJECTED": "🛑",
    "WAITING": "⏳",
    "COMPLETED": "✅",
    "STARTED": "⬜",
}


def require_manifest(given: str, resolver: Callable[[str], str]) -> str:
  """Resolves a user-supplied manifest path, failing clearly if it is absent.

  Args:
    given: The `--lightflow` value as typed.
    resolver: Turns it into a file path (expands `~`, default filenames).

  Returns:
    The resolved path, which exists.

  Raises:
    ValueError: The file does not exist (instead of a bare `[Errno 2]`).
  """
  resolved = resolver(given)
  if not os.path.exists(resolved):
    raise ValueError(
        f"No such manifest: {given!r} (resolved to {resolved}). Check the"
        " path, or run 'list' to see recorded manifests."
    )
  return resolved


def manifest_for_run(
    explicit: Optional[str],
    passport: schema.Passport,
    log_id: str,
    resolver: Callable[[str], str],
) -> str:
  """Resolves the manifest for an existing run: `--lightflow`, else Passport.

  Args:
    explicit: The `--lightflow` (or deprecated `--workflow`) flag value.
    passport: The run's loaded Passport (may predate manifest tracking).
    log_id: Run identifier, for error messages.
    resolver: Callable turning a user path into a manifest file path.

  Returns:
    The manifest path to load.

  Raises:
    ValueError: No path was given and none is recorded, or the recorded path
      no longer exists.
  """
  recorded = getattr(passport, "lightflow_path", "") or ""
  if explicit:
    resolved = resolver(explicit)
    if not os.path.exists(resolved):
      hint = ""
      if recorded and os.path.exists(recorded):
        hint = (
            f" The run's recorded manifest is at {recorded}; drop --lightflow"
            " to use it."
        )
      raise ValueError(
          f"No such manifest: {explicit!r} (resolved to {resolved}).{hint}"
      )
    return resolved
  if not recorded:
    raise ValueError(
        "Missing required '--lightflow' manifest path (this run predates"
        " manifest tracking, so it cannot be inferred from the Passport)."
    )
  if not os.path.exists(recorded):
    raise ValueError(
        f"The manifest recorded for log ID '{log_id}' no longer exists at"
        f" {recorded}; pass --lightflow=<new path> explicitly."
    )
  return resolver(recorded)


def check_same_lightflow(
    passport: schema.Passport, workflow_name: str, log_id: str
) -> None:
  """Refuses to drive a run's Passport with a differently named lightflow.

  Args:
    passport: The run's Passport (its `lightflow_name` is set on `start`).
    workflow_name: `name:` of the manifest about to be used.
    log_id: Run identifier, for the message.

  Raises:
    ValueError: The names differ.
  """
  recorded = getattr(passport, "lightflow_name", "") or ""
  if recorded and recorded != workflow_name:
    raise ValueError(
        f"Log ID '{log_id}' already holds state for lightflow '{recorded}',"
        f" but this manifest is '{workflow_name}'. Use a different --log_id,"
        f" or run 'cleanup --log_id={log_id}' first."
    )


def record_manifest_path(
    pm: "PassportManager",
    passport: schema.Passport,
    workflow_path: str,
    workflow_name: str,
    *,
    explicit: bool,
    save: bool = True,
) -> str:
  """Re-records the manifest path when the caller passed a different one.

  A run remembers where its manifest was on `start`. When the file moves and
  the operator passes `--lightflow=<new path>` once, keep that: every later
  `status`/`resume` can then omit the flag again, and printed hints stay
  correct. Only an explicit flag can re-record, and only for a manifest of
  the same lightflow name.

  Args:
    pm: The run's PassportManager (used to save when `save=True`).
    passport: Its loaded Passport (mutated and saved when re-recording).
    workflow_path: The manifest path the caller passed.
    workflow_name: That manifest's `name:`.
    explicit: Whether the caller passed `--lightflow` at all.
    save: When True (default), saves `passport` and prints the update note
      immediately. When False, mutates `passport` in memory and returns the note
      so the caller can save atomically and print afterward.

  Returns:
    The human-readable update note if the path changed, else `""`.
  """
  if not explicit:
    return ""
  recorded = getattr(passport, "lightflow_path", "") or ""
  new_path = os.path.abspath(workflow_path)
  if new_path == recorded:
    return ""
  recorded_name = getattr(passport, "lightflow_name", "") or ""
  if recorded_name and recorded_name != workflow_name:
    return ""  # `start` reports this mismatch; do not silently adopt it here.
  passport.lightflow_path = new_path
  if not recorded_name:
    passport.lightflow_name = workflow_name
  shown_old = recorded or "<none recorded>"
  note = (
      f"ℹ️ Manifest path updated for '{pm.workflow_id}': {shown_old} →"
      f" {new_path} (later commands can omit --lightflow)."
  )
  if save:
    pm.save_passport(passport)
    print(note)
  return note


def describe_discarded_state(log_id: str, passport: schema.Passport) -> str:
  """One loud line saying what `start --force` is about to throw away.

  Args:
    log_id: Run identifier.
    passport: The Passport that is about to be deleted.

  Returns:
    The warning line to print.
  """
  latest = engine.latest_stamps_by_stage(passport.stamps)
  completed = [
      n for n, st in latest.items() if st.status == schema.StampStatus.COMPLETED
  ]
  paused = [
      n for n, st in latest.items() if st.status == schema.StampStatus.PAUSED
  ]
  failed = [
      n for n, st in latest.items() if st.status == schema.StampStatus.FAILED
  ]
  bits = [f"{len(completed)} completed stage(s)"]
  if completed:
    shown = ", ".join(completed[:4]) + (", …" if len(completed) > 4 else "")
    bits[-1] += f" ({shown})"
  if paused:
    bits.append(f"paused gate '{paused[0]}'")
  if failed:
    bits.append(f"{len(failed)} failed/blocked")
  bits.append(f"{len(list(passport.stamps))} stamp(s) of history")
  return (
      f"⚠️ --force discarded the previous state of '{log_id}': "
      + ", ".join(bits)
      + ". (`resume` would have kept the completed stages.)"
  )


def _ran_because_of(
    runner: engine.LightflowEngine,
    dep: str,
    latest_status: dict[str, int],
) -> bool:
  """True when `dep` is an ALL_DONE stage that completed on a failure path.

  An ALL_DONE stage downstream of a failed or rejected stage runs on the
  failure path (that is its job). When the cause is re-armed, the "end" of the
  run moves, so such a stage has to run again or the success path never gets
  its cleanup. Because `dep` depends on the cause, it can only have completed
  after the cause ended, so no timestamp comparison is needed.

  Args:
    runner: Compiled engine for the manifest.
    dep: A downstream dependent of the stage being re-armed.
    latest_status: Latest stamp status per stage.

  Returns:
    Whether `dep` must be re-armed along with its cause.
  """
  if latest_status.get(dep) != schema.StampStatus.COMPLETED:
    return False
  stage_proto = runner.get_stage(dep)
  return (
      stage_proto is not None and trigger_rule_name(stage_proto) == "ALL_DONE"
  )


def collect_cascaded_dependents(
    runner: engine.LightflowEngine,
    roots: list[str],
    latest_stamp: dict[str, schema.Stamp],
    *,
    include_pending_roots: set[str],
) -> tuple[set[str], set[str]]:
  """Collects downstream stages to re-arm when retrying or re-opening `roots`."""
  latest_status: dict[str, int] = {
      name: int(st.status) for name, st in latest_stamp.items()
  }
  rearm_deps: set[str] = set()
  reran: set[str] = set()

  def _add_failure_path_descendants(stage_name: str) -> None:
    rearm_deps.update(
        s
        for s in runner.get_downstream_dependents(stage_name)
        if latest_status.get(s)
        in (
            schema.StampStatus.COMPLETED,
            schema.StampStatus.PENDING,
        )
        and not engine.is_rearmed_stamp(latest_stamp[s])
    )

  for root in roots:
    for dep in runner.get_downstream_dependents(root):
      dep_status = latest_status.get(dep)
      if dep_status in (
          schema.StampStatus.FAILED,
          schema.StampStatus.SKIPPED,
          schema.StampStatus.PAUSED,
      ):
        rearm_deps.add(dep)
        if dep_status == schema.StampStatus.SKIPPED:
          dep_stage = runner.get_stage(dep)
          if (
              dep_stage is not None
              and trigger_rule_name(dep_stage) == "ALL_DONE"
          ):
            _add_failure_path_descendants(dep)
      elif (
          root in include_pending_roots
          and dep_status == schema.StampStatus.PENDING
          and not engine.is_rearmed_stamp(latest_stamp[dep])
      ):
        rearm_deps.add(dep)
      elif _ran_because_of(runner, dep, latest_status):
        rearm_deps.add(dep)
        reran.add(dep)
        _add_failure_path_descendants(dep)
  return rearm_deps, reran


def stamp_epoch(stamp: Any) -> float:
  """Returns a stamp's timestamp as a POSIX epoch, or 0.0 if unset/unparsable.

  Goes through the JSON (RFC 3339) form, which both the protobuf Timestamp and
  the OSS TimestampValue shim expose, rather than `ToDatetime`, which differs
  between them.

  Args:
    stamp: Any Passport stamp.
  """
  try:
    iso = stamp.timestamp.ToJsonString()
  except Exception:  # pylint: disable=broad-exception-caught
    return 0.0
  if not iso:
    return 0.0
  try:
    parsed = datetime.datetime.fromisoformat(iso.replace("Z", "+00:00"))
  except ValueError:
    return 0.0
  if parsed.tzinfo is None:
    parsed = parsed.replace(tzinfo=datetime.timezone.utc)
  return parsed.timestamp()


def resolve_dry_run_state_dir(
    log_id: str, norm_state_dir: Optional[str]
) -> str:
  """Computes the effective state dir for `dry_run` without creating it."""
  raw_id = str(log_id).strip() if log_id else ""
  if norm_state_dir is not None:
    return PassportManager(
        raw_id or "dry_run_probe", state_root=norm_state_dir
    ).resolved_path
  expanded_id = os.path.expanduser(raw_id) if raw_id else ""
  is_explicit_path = bool(raw_id) and (
      raw_id.startswith("/")
      or raw_id.startswith("~")
      or os.path.isabs(expanded_id)
  )
  if is_explicit_path:
    return PassportManager(raw_id).resolved_path
  default_root = default_state_root()
  validate_state_root_safety(default_root)
  if raw_id:
    try:
      return PassportManager(raw_id).resolved_path
    except ValueError as ve:
      if not str(ve).startswith("Invalid workflow_id"):
        raise
  return os.path.join(default_root, "lightflow_state___dry_run__")


def _summarise_run(
    passport: schema.Passport, running: bool
) -> tuple[str, float]:
  """Derives a coarse `(state, last_activity_epoch)` from a Passport alone.

  `status` needs the manifest to tell COMPLETED from INCOMPLETE; `list` has
  only the Passport, so it reports what the stamps alone support, using the
  same FAILED/REJECTED/WAITING distinction as `status`.

  Args:
    passport: The run's Passport.
    running: Whether another process currently holds the run's lock.

  Returns:
    The coarse state name and the epoch of the most recent stamp.
  """
  latest = engine.latest_stamps_by_stage(passport.stamps)
  last_ts = max(
      0.0, max((stamp_epoch(stamp) for stamp in passport.stamps), default=0.0)
  )
  states = {effective_status_name(st) for st in latest.values()}
  state = _precedence_run_state(states, running=running)
  if state is None:
    if "BLOCKED" in states or (
        "PENDING" in states
        and any(engine.is_rearmed_stamp(st) for st in latest.values())
    ):
      state = "INCOMPLETE"
    elif "PENDING" in states or not states:
      state = "STARTED"
    else:
      state = "COMPLETED"
  return state, last_ts


def manifest_cell(path: str) -> str:
  """Renders the `list` MANIFEST column, flagging a recorded path that is gone.

  Args:
    path: The manifest path recorded in the Passport (may be empty).

  Returns:
    The path, suffixed with a `(missing …)` note when the file is gone.
  """
  if not path or os.path.exists(path):
    return path
  return f"{path} (missing — pass --lightflow=<new path> once to re-record)"


def format_duration(seconds: float) -> str:
  seconds = max(0.0, seconds)
  if seconds < 60:
    return f"{seconds:.1f}s"
  if seconds < 3600:
    return f"{int(seconds // 60)}m{int(seconds % 60):02d}s"
  return f"{int(seconds // 3600)}h{int((seconds % 3600) // 60):02d}m"


def format_age(epoch: float) -> str:
  if not epoch:
    return "-"
  delta = max(0.0, time.time() - epoch)
  if delta < 90:
    return f"{int(delta)}s ago"
  if delta < 5400:
    return f"{int(delta // 60)}m ago"
  if delta < 172800:
    return f"{int(delta // 3600)}h ago"
  return f"{int(delta // 86400)}d ago"


def is_bool_param(param: Optional[inspect.Parameter]) -> bool:
  """Returns True when `param` is a boolean flag parameter."""
  if param is None:
    return False
  if isinstance(param.default, bool):
    return True
  ann = getattr(param, "annotation", inspect.Parameter.empty)
  if ann is bool:
    return True
  if isinstance(ann, str):
    return ann.strip() == "bool"
  return False


def _cli_last_json_result(cli: Any) -> Optional[dict[str, Any]]:
  """Reads a CLI instance's last JSON payload, supporting legacy doubles."""
  if hasattr(cli, "last_json_result"):
    return cli.last_json_result
  return getattr(cli, "_last_json_result", None)


def run_cli_harness(
    cli: Any,
    invoke_fn: Callable[[], None],
    *,
    command: str,
    json_mode: bool,
    cli_exit_types: tuple[type[BaseException], ...] = (),
    cli_exit_handler: Optional[
        Callable[[BaseException], Optional[tuple[int, str, Optional[str]]]]
    ] = None,
) -> None:
  """Runs `invoke_fn`, maps Lightflow exceptions to exit codes, and emits JSON."""
  interrupted = False
  exit_code = 0
  should_exit = False
  default_state = "OK"
  err_text: Optional[str] = None
  default_env_note = ""
  sigint_msg = (
      "Lightflow interrupted (SIGINT). Saved state is preserved; run 'status'"
      " or 'resume' to continue."
  )
  stdout_ctx = (
      redirect_stdout_to_stderr() if json_mode else contextlib.nullcontext()
  )
  with stdout_ctx:
    try:
      invoke_fn()
    except cli_exit_types as e:
      mapped = cli_exit_handler(e) if cli_exit_handler is not None else None
      if mapped is None:
        raise
      exit_code, default_state, err_text = mapped
      should_exit = True
    except SystemExit as e:
      if not json_mode:
        raise
      raw_code = e.code
      if raw_code in (None, 0):
        exit_code = 0
        should_exit = True
        default_state = "OK"
      else:
        exit_code = (
            raw_code
            if isinstance(raw_code, int) and not isinstance(raw_code, bool)
            else EXIT_FAILED
        )
        should_exit = True
        default_state = "ERROR"
        if isinstance(raw_code, str) and raw_code.strip():
          err_text = str(raw_code)
        else:
          err_text = f"CLI exited with code {exit_code}."
    except (
        engine.OperatorActionSuspended,
        LightflowAlreadyPausedError,
    ) as e:
      if not json_mode or str(e).strip():
        print(f"\n{e}")
      exit_code = EXIT_SUSPENDED
      should_exit = True
      default_state = "PAUSED"
    except (
        engine.SubagentDispatchSuspended,
        LightflowSubagentDispatchedError,
    ) as e:
      if not json_mode and not getattr(e, "already_reported", False):
        print(f"\n{e}")
      exit_code = EXIT_DISPATCHED
      should_exit = True
      default_state = "DISPATCHED"
    except LightflowStoppedBeforePythonError as e:
      if not json_mode and not e.already_reported:
        print(f"\n{e}")
        if getattr(e, "env_note", ""):
          print(e.env_note)
      exit_code = EXIT_STOPPED_BEFORE_PYTHON
      should_exit = True
      default_state = "STOPPED_BEFORE_PYTHON"
      default_env_note = getattr(e, "env_note", "") or ""
    except LightflowAlreadyCompletedError as e:
      if not json_mode:
        print(f"\n{e}")
      exit_code = 0
      should_exit = True
      default_state = "COMPLETED"
    except LightflowWaitingError as e:
      if not json_mode and not e.already_reported:
        print(f"\n{e}")
        if getattr(e, "env_note", ""):
          print(e.env_note)
      exit_code = EXIT_WAITING
      should_exit = True
      default_state = "WAITING"
      default_env_note = getattr(e, "env_note", "") or ""
    except LightflowRunFailedError as e:
      if not json_mode and not e.already_reported:
        print(f"\n{e}")
        if getattr(e, "env_note", ""):
          print(e.env_note)
      exit_code = EXIT_FAILED
      should_exit = True
      default_state = "FAILED"
      err_text = str(e)
      default_env_note = getattr(e, "env_note", "") or ""
    except LightflowStateNotFoundError as e:
      if not json_mode:
        print(f"\n{e}")
      exit_code = EXIT_NO_STATE
      should_exit = True
      default_state = "NOT_FOUND"
      err_text = str(e)
    except LightflowRunningError as e:
      if not json_mode:
        print(f"\n{e}")
      exit_code = EXIT_RUNNING
      should_exit = True
      default_state = "RUNNING"
      if not _cli_last_json_result(cli):
        err_text = str(e)
    except KeyboardInterrupt:
      interrupted = True
      exit_code = 130
      should_exit = True
      default_state = "INTERRUPTED"
      err_text = sigint_msg
      if not json_mode:
        print(f"\n⚠️ {sigint_msg}", file=sys.stderr)
    except Exception as e:  # pylint: disable=broad-exception-caught
      if not json_mode:
        print(f"Error: {e}", file=sys.stderr)
      exit_code = EXIT_FAILED
      should_exit = True
      default_state = "ERROR"
      err_text = str(e)
    finally:
      if not interrupted:
        try:
          engine.wait_for_notifications(timeout=3.0)
        except KeyboardInterrupt:
          if not json_mode:
            raise
          interrupted = True
          exit_code = 130
          should_exit = True
          default_state = "INTERRUPTED"
          err_text = sigint_msg

  if json_mode:
    envelope = finalize_json_envelope(
        _cli_last_json_result(cli),
        command=command,
        exit_code=exit_code,
        default_state=default_state,
        error=err_text,
        default_env_note=default_env_note,
    )
    sys.stdout.write(dumps_json_envelope(envelope) + "\n")
    sys.stdout.flush()
  if should_exit:
    sys.exit(exit_code)


# Backwards-compatibility aliases for external callers and tests.
_current_operator = current_operator
_ensure_utf8_stdio = ensure_utf8_stdio
_missing_top_level_keys_from_failures = missing_top_level_keys_from_failures
_parse_payload_arg = parse_payload_arg
_resolve_payload_input = resolve_payload_input


class CLIRunnerHost:
  """Typing base shared by CLI runner mixins (`LightflowRunnerCLI`)."""

  if TYPE_CHECKING:
    _last_json_result: Optional[dict[str, Any]]

    # pylint: disable=unused-argument,missing-function-docstring
    def _make_engine(
        self,
        workflow_proto: schema.Lightflow,
        workflow_path: str,
        log_id: str,
        *,
        state_dir: Optional[str] = None,
        cli_state_dir: Optional[str] = None,
    ) -> engine.LightflowEngine:
      ...

    def _make_passport_manager(
        self, log_id: str, state_dir: Optional[str] = None
    ) -> PassportManager:
      ...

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
      ...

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
      ...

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
      ...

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
      ...

    # pylint: enable=unused-argument,missing-function-docstring
