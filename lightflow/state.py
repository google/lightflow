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
import json
import math
import os
import re
import shlex
import shutil
import sys
import tempfile
import time
from typing import Any, Callable, Literal, NamedTuple, Optional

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
  from . import schema
except ImportError:
  from lightflow import engine  # pyrefly: ignore[missing-import]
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

# Schema version for machine-readable `--json` CLI output envelopes.
JSON_SCHEMA_VERSION = 1
LIGHTFLOW_VERSION = "0.9.7"

_VALUE_TAKING_CLI_FLAGS = frozenset({
    "--lightflow",
    "--workflow",
    "--log_id",
    "--log-id",
    "--stage",
    "--payload",
    "--payload_file",
    "--payload-file",
    "--resolution",
    "--comment",
    "--operator",
    "--status",
    "--error",
    "--state_dir",
    "--state-dir",
    "--output",
    "--out",
    "--title",
    "--max_concurrency",
    "--max-concurrency",
    "--max_poll_wait_seconds",
    "--max-poll-wait-seconds",
})


def extract_json_flag(argv: Sequence[str]) -> tuple[list[str], bool]:
  """Strips `--json` / `--json=true|false` / `--no-json` from CLI argv.

  Skips value tokens immediately following known value-taking flags so inputs
  such as `--comment --json` or `--payload --json` are never mistaken for the
  global JSON mode switch.

  Args:
    argv: Raw CLI arguments (excluding program name).

  Returns:
    `(cleaned_argv, json_mode)` where `json_mode` is True when JSON output was
    requested (automatically disabled if `-h`/`--help` is also present).

  Raises:
    ValueError: If `--json=<value>` carries an unrecognized boolean literal.
  """
  cleaned: list[str] = []
  json_mode = False
  saw_help = False
  seen_command = False
  i = 0
  n = len(argv)
  while i < n:
    arg = argv[i]
    if arg == "--":
      tail = argv[i:]
      if any(tok in ("-h", "--help") for tok in tail[1:]):
        saw_help = True
      cleaned.extend(tail)
      break
    if (
        seen_command
        and arg in _VALUE_TAKING_CLI_FLAGS
        and i + 1 < n
        and argv[i + 1] not in ("-h", "--help")
    ):
      cleaned.append(arg)
      cleaned.append(argv[i + 1])
      i += 2
      continue
    if arg in ("-h", "--help"):
      saw_help = True
      cleaned.append(arg)
      i += 1
      continue
    if arg == "--json":
      if i + 1 < n and argv[i + 1].lower() in ("true", "false"):
        json_mode = argv[i + 1].lower() == "true"
        i += 2
      else:
        json_mode = True
        i += 1
      continue
    if arg.startswith("--json="):
      raw_val = arg[len("--json=") :]
      norm_val = raw_val.strip().lower()
      if norm_val in ("true", "1"):
        json_mode = True
      elif norm_val in ("false", "0"):
        json_mode = False
      else:
        raise ValueError(
            f"Invalid '--json' value {raw_val!r}: expected true or false."
        )
      i += 1
      continue
    if arg in ("--nojson", "--no-json", "--no_json"):
      json_mode = False
      i += 1
      continue
    if not seen_command and not arg.startswith("-"):
      seen_command = True
    cleaned.append(arg)
    i += 1

  if saw_help or (cleaned and cleaned[0] == "help"):
    json_mode = False
  return cleaned, json_mode


def extract_cli_command(argv: Sequence[str]) -> str:
  """Extracts the normalized Lightflow subcommand name from cleaned argv."""
  if not argv:
    return ""
  first = argv[0]
  if first in ("-V", "--version"):
    return "version"
  if first == "--" or first.startswith("-"):
    return ""
  return first.replace("-", "_")


def _sanitize_json_value(value: Any) -> Any:
  """Recursively converts non-finite floats and non-JSON types safely."""
  if isinstance(value, bool) or value is None or isinstance(value, (int, str)):
    return value
  if isinstance(value, float):
    return value if math.isfinite(value) else None
  if isinstance(value, dict):
    return {str(k): _sanitize_json_value(v) for k, v in value.items()}
  if isinstance(value, (list, tuple)):
    return [_sanitize_json_value(item) for item in value]
  if isinstance(value, (set, frozenset)):
    return [_sanitize_json_value(item) for item in sorted(value, key=str)]
  return str(value)


def build_run_json_result(
    *,
    lightflow_name: str,
    log_id: str,
    passport_path: str,
    state: str,
    ordered_stages: Sequence[str],
    effective: Mapping[str, str],
    latest: Mapping[str, Any],
    stages_by_name: Mapping[str, Any],
    payload_dict: dict[str, Any],
    secret_keys: Sequence[str],
    static_secret_values: Optional[Sequence[str]] = None,
    resume_command: str = "",
    env_note: str = "",
    cli_state_dir: Optional[str] = None,
    dispatched: Sequence[str] = (),
    dispatched_id: str = "",
    dispatch_dir: str = "",
    dispatch_mismatch_info: Optional[tuple[str, str, bool]] = None,
    bundle: Any = None,
    receipt_statuses: Optional[Mapping[str, tuple[str, str]]] = None,
    paused: Sequence[str] = (),
    failed: Sequence[str] = (),
    rejected: Sequence[str] = (),
    waiting: Sequence[str] = (),
    repairing: Sequence[str] = (),
    verbose: bool = False,
    passport: Optional[Any] = None,
    error: str = "",
) -> dict[str, Any]:
  """Builds a secret-redacted structured run payload for `--json` mode."""
  resolved_static_secrets = (
      engine.collect_static_secret_values(stages_by_name.values(), secret_keys)
      if static_secret_values is None
      else static_secret_values
  )

  def _redact_str(text: str) -> str:
    return engine.redact_text_multi(
        text,
        (payload_dict,),
        secret_keys,
        extra_secret_values=resolved_static_secrets,
    )

  redacted_payload = engine.redact_payload(
      payload_dict, secret_keys, extra_secret_values=resolved_static_secrets
  )
  raw_outputs = redacted_payload.get(engine.STAGE_OUTPUTS_KEY)
  outputs = raw_outputs if isinstance(raw_outputs, dict) else {}

  stages_map = {
      s_name: effective.get(s_name) or "NOT_STARTED"
      for s_name in ordered_stages
  }

  paused_gates: list[dict[str, Any]] = []
  for s_name in paused:
    st = latest.get(s_name)
    st_proto = stages_by_name.get(s_name)
    op_act = None
    if (
        st_proto is not None
        and st_proto.HasField("operator_action")
        and st_proto.operator_action
    ):
      op_act = st_proto.operator_action
    parsed_schema: Any = None
    if op_act and op_act.json_schema and op_act.json_schema.strip():
      try:
        parsed_schema = json.loads(op_act.json_schema)
      except (TypeError, ValueError):
        parsed_schema = op_act.json_schema
    raw_instr = getattr(st, "instructions", "") if st is not None else ""
    raw_rcmd = getattr(st, "resume_command", "") if st is not None else ""
    resolved_rcmd = _resume_cmd_with_state_dir(raw_rcmd, cli_state_dir)
    paused_gates.append({
        "stage": s_name,
        "instructions": _redact_str(raw_instr) if raw_instr else "",
        "json_schema": parsed_schema,
        "post_condition": (
            _redact_str(st_proto.post_condition)
            if st_proto is not None and st_proto.post_condition
            else None
        ),
        "resume_command": _redact_str(resolved_rcmd) if resolved_rcmd else None,
    })

  waiting_stages: list[dict[str, Any]] = []
  for s_name in waiting:
    st = latest.get(s_name)
    raw_msg = getattr(st, "message", "") if st is not None else ""
    redacted_msg = _redact_str(raw_msg)
    m_prog = _LAST_PROGRESS_RE.search(redacted_msg)
    raw_instr = getattr(st, "instructions", "") if st is not None else ""
    waiting_stages.append({
        "stage": s_name,
        "instructions": _redact_str(raw_instr) if raw_instr else "",
        "last_progress": m_prog.group(1) if m_prog else "",
    })

  dispatched_obj: Optional[dict[str, Any]] = None
  if dispatched:
    did = (
        getattr(bundle, "dispatch_id", "")
        if bundle is not None
        else dispatched_id
    )
    batch_dir = getattr(bundle, "batch_dir", "") if bundle is not None else ""
    manifest_path = (
        getattr(bundle, "manifest_path", "") if bundle is not None else ""
    )
    runner_script_path = (
        getattr(bundle, "runner_script_path", "") if bundle is not None else ""
    )
    if (
        bundle is None
        and did
        and dispatch_dir
        and dispatch_mismatch_info is None
    ):
      try:
        batch_dir = engine.subagent_dispatch.batch_dir_for_dispatch(
            dispatch_dir, did
        )
        manifest_path = os.path.join(batch_dir, f"dispatch_{did}.json")
        runner_script_path = os.path.join(batch_dir, f"run_{did}.py")
      except engine.EngineError:
        batch_dir = ""
        manifest_path = ""
        runner_script_path = ""
    receipts_map = {
        s_name: {
            "status": tag,
            "detail": _redact_str(detail) if detail else "",
        }
        for s_name, (tag, detail) in (receipt_statuses or {}).items()
    }
    by_did: dict[str, list[str]] = {}
    for s_name in dispatched:
      s_st = latest.get(s_name)
      s_did = getattr(s_st, "dispatch_id", "") if s_st is not None else ""
      if s_did:
        by_did.setdefault(s_did, []).append(s_name)
    dispatched_obj = {
        "dispatch_id": did or None,
        "stages": list(dispatched),
        "batch_dir": batch_dir or None,
        "manifest_path": manifest_path or None,
        "runner_script_path": runner_script_path or None,
        "resume_command": resume_command or None,
        "receipts": receipts_map,
    }
    if dispatch_mismatch_info is not None:
      env_root, prev_root, prev_is_default = dispatch_mismatch_info
      _, restore_hint = (
          engine.subagent_dispatch.format_dispatch_mismatch_labels(
              prev_root, prev_is_default
          )
      )
      dispatched_obj["dispatch_root_mismatch"] = {
          "active_root": env_root,
          "expected_root": prev_root,
          "expected_is_default": prev_is_default,
          "hint": f"{restore_hint[0].upper()}{restore_hint[1:]}.",
      }
    if len(by_did) > 1:
      batches_list: list[dict[str, Any]] = []
      for b_did, b_stages in by_did.items():
        b_dir = ""
        b_man = ""
        b_run = ""
        if dispatch_dir and dispatch_mismatch_info is None:
          try:
            b_dir = engine.subagent_dispatch.batch_dir_for_dispatch(
                dispatch_dir, b_did
            )
            b_man = os.path.join(b_dir, f"dispatch_{b_did}.json")
            b_run = os.path.join(b_dir, f"run_{b_did}.py")
          except engine.EngineError:
            pass
        batches_list.append({
            "dispatch_id": b_did,
            "stages": b_stages,
            "batch_dir": b_dir or None,
            "manifest_path": b_man or None,
            "runner_script_path": b_run or None,
        })
      dispatched_obj["batches"] = batches_list

  top_resume_cmd: Optional[str] = resume_command or None
  if state == "PAUSED":
    if len(paused_gates) == 1 and paused_gates[0].get("resume_command"):
      top_resume_cmd = paused_gates[0]["resume_command"]
    elif len(paused_gates) > 1:
      top_resume_cmd = None
  elif state == "REJECTED":
    if len(rejected) == 1 and resume_command:
      rej_gate = rejected[0]
      rej_proto = stages_by_name.get(rej_gate)
      rej_placeholder = ""
      if (
          rej_proto is not None
          and rej_proto.HasField("operator_action")
          and rej_proto.operator_action
      ):
        rej_placeholder = engine.payload_placeholder(
            rej_proto.operator_action.json_schema
        )
      suffix = f" {rej_placeholder}" if rej_placeholder else ""
      top_resume_cmd = (
          f"{resume_command} --stage={rej_gate} --resolution=APPROVE{suffix}"
      )
    elif len(rejected) > 1:
      top_resume_cmd = None

  failed_reasons: dict[str, str] = {}
  for s_name in failed:
    st = latest.get(s_name)
    raw_msg = getattr(st, "message", "") if st is not None else ""
    if raw_msg:
      failed_reasons[s_name] = " ".join(_redact_str(raw_msg).split())

  result: dict[str, Any] = {
      "lightflow": lightflow_name or None,
      "log_id": log_id or None,
      "passport_path": passport_path or None,
      "state_dir": cli_state_dir,
      "state": state,
      "stages": stages_map,
      "failed_stages": list(failed),
      "failed_reasons": failed_reasons,
      "rejected_stages": list(rejected),
      "paused_gates": paused_gates,
      "waiting_stages": waiting_stages,
      "dispatched": dispatched_obj,
      "repairing_stages": list(repairing),
      "resume_command": top_resume_cmd,
      "env_note": env_note or None,
      "outputs": outputs,
      "error": _redact_str(error) if error else None,
  }
  if verbose and passport is not None:
    stamps_out: list[dict[str, Any]] = []
    for st in passport.stamps:
      stamps_out.append({
          "stage_name": st.stage_name,
          "status": effective_status_name(st),
          "timestamp": st.timestamp.ToJsonString(),
          "message": _redact_str(st.message) if st.message else "",
          "dispatch_id": getattr(st, "dispatch_id", "") or None,
      })
    result["payload"] = redacted_payload
    result["stamps"] = stamps_out
  return result


def finalize_json_envelope(
    base: Optional[dict[str, Any]],
    *,
    command: str,
    exit_code: int,
    default_state: str,
    error: Optional[str] = None,
    default_env_note: str = "",
) -> dict[str, Any]:
  """Merges command data into the versioned top-level `--json` envelope."""
  envelope: dict[str, Any] = {
      "schema_version": JSON_SCHEMA_VERSION,
      "command": command or "unknown",
      "exit_code": int(exit_code),
      "state": default_state,
  }
  if base:
    envelope.update(base)
  envelope["schema_version"] = JSON_SCHEMA_VERSION
  envelope["command"] = command or envelope.get("command") or "unknown"
  envelope["exit_code"] = int(exit_code)
  cur_state = envelope.get("state")
  if (
      not cur_state
      or default_state == "INTERRUPTED"
      or (int(exit_code) != 0 and cur_state in ("OK", "COMPLETED"))
  ):
    envelope["state"] = default_state
  if not envelope.get("error"):
    envelope["error"] = error if error else None
  if not envelope.get("env_note") and default_env_note:
    envelope["env_note"] = default_env_note
  return _sanitize_json_value(envelope)


def dumps_json_envelope(envelope: dict[str, Any]) -> str:
  """Serializes a finalized `--json` envelope as strict RFC 8259 JSON."""
  return json.dumps(
      _sanitize_json_value(envelope),
      indent=2,
      allow_nan=False,
  )


@contextlib.contextmanager
def redirect_stdout_to_stderr():
  """Routes both Python `sys.stdout` and OS fd 1 to stderr for `--json` mode.

  All human banners, stage progress, and child-process stdout inside the block
  are sent to stderr. On exit, all Python stdout/stderr buffers are flushed
  while fd 1 still points to stderr, then OS fd 1 and `sys.stdout` are restored
  so the caller can emit a single machine-parseable JSON envelope on stdout.
  """
  orig_stdout = sys.stdout
  saved_fd: Optional[int] = None
  out_fd: Optional[int] = None
  try:
    cand_out = orig_stdout.fileno()
    cand_err = sys.stderr.fileno()
    if cand_out >= 0 and cand_err >= 0 and cand_out != cand_err:
      for stream in (orig_stdout, sys.__stdout__, sys.stderr):
        if stream is not None:
          try:
            stream.flush()
          except (AttributeError, OSError, ValueError):
            pass
      saved_fd = os.dup(cand_out)
      out_fd = cand_out
      os.dup2(cand_err, out_fd)
  except (AttributeError, OSError, ValueError):
    if saved_fd is not None:
      try:
        os.close(saved_fd)
      except OSError:
        pass
    saved_fd = None
    out_fd = None
  sys.stdout = sys.stderr
  try:
    yield
  finally:
    for stream in (sys.stderr, sys.stdout, orig_stdout, sys.__stdout__):
      if stream is not None:
        try:
          stream.flush()
        except (AttributeError, OSError, ValueError):
          pass
    sys.stdout = orig_stdout
    if saved_fd is not None and out_fd is not None:
      try:
        os.dup2(saved_fd, out_fd)
      finally:
        try:
          os.close(saved_fd)
        except OSError:
          pass


_STAMP_ICONS = {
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
_REJECTED_PREFIX = "Rejected by "

# How long a contended lock is retried before giving up. Covers a `status`
# probe's momentary lock; a real run holds its lock far longer.
_LOCK_RETRY_SECONDS = 0.25
_LOCK_RETRY_INTERVAL_SECONDS = 0.025


def _ensure_utf8_stdio(*, include_strict_utf8: bool = False) -> None:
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


_ensure_utf8_stdio()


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


def _current_operator() -> str:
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


def _validate_state_root_safety(path: str) -> None:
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
        _validate_state_root_safety(env_state_dir)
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
    _validate_state_root_safety(path)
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
      _validate_state_root_safety(self.state_root)
    elif not self._used_explicit_path and env_state_dir:
      _validate_state_root_safety(env_state_dir)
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


def _trigger_rule_name(stage_proto: schema.Stage) -> str:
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


def _parse_bounded_int_flag(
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


def _latest_stamp_is_poll_yield(
    passport: schema.Passport, stage_name: str
) -> bool:
  """True when `stage_name`'s latest stamp is a polling yield (timeout/attempts)."""
  for stamp in reversed(list(passport.stamps)):
    if stamp.stage_name == stage_name:
      return effective_status_name(stamp) == "WAITING"
  return False


def _rearm_yielded_polls(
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
      s for s in ordered_stages if _latest_stamp_is_poll_yield(passport, s)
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


_ROLLBACK_FAILED_RE = re.compile(r"Rollback action '([^']+)' failed: (.+)")
_ROLLBACK_SKIPPED_RE = re.compile(r"(?:^|\n)Rollback '[^']+' skipped:")


def rollback_outcome(message: str) -> str:
  """Classifies the engine-appended rollback outcome in a stage stamp message."""
  if not message:
    return ""
  if _ROLLBACK_FAILED_RE.search(message):
    return "failed"
  if _ROLLBACK_SKIPPED_RE.search(message):
    return "skipped"
  if "\nRollback executed successfully" in message or message.startswith(
      "Rollback executed successfully"
  ):
    return "rolled_back"
  return ""


# Pulls the last poll-tick message out of a polling yield stamp. Anchored on
# the fixed text that follows it because the tick message itself may contain
# ")." (e.g. "status=RUNNING (75%).").
_LAST_PROGRESS_RE = re.compile(
    r"\(last progress: (.*)\)\. Yielding control", re.S
)

_MISSING_KEY_RE = re.compile(
    r"no such key(?:/index)? '([^']+)'.*?\(in expression '(.*?)'\)", re.S
)


def effective_status_name(stamp: Any) -> str:
  """Returns the user-facing status of a stamp.

  The engine stamps three different situations as FAILED; tell them apart so
  `status`, `list`, the visualizer and the failure footer agree: REJECTED (an
  operator said no), BLOCKED (never ran because an upstream failed) and
  WAITING (a polling stage yielded). Everything else is the stamp's own
  status name. Accepts either a `Stamp` message or a serialized stamp dict.

  Args:
    stamp: Any Passport stamp (message or dict).

  Returns:
    One of COMPLETED, SKIPPED, PENDING, DISPATCHED, REPAIR, PAUSED, FAILED,
    REJECTED, BLOCKED, WAITING, PROGRAM_CHANGED.
  """
  if isinstance(stamp, dict):
    name = str(stamp.get("status") or "STATUS_UNSPECIFIED")
    reason = stamp.get("reason")
    message = stamp.get("message") or ""
  else:
    name = schema.StampStatus.Name(stamp.status)
    reason = stamp.reason
    message = stamp.message or ""
  if engine.is_program_changed_stamp(stamp):
    return "PROGRAM_CHANGED"
  if name == "PENDING" and engine.is_subagent_dispatch_stamp(stamp):
    return "DISPATCHED"
  if name == "PENDING" and engine.is_subagent_repair_stamp(stamp):
    return "REPAIR"
  if name != "FAILED":
    return name
  by_reason = {
      schema.Stamp.REJECTED: "REJECTED",
      schema.Stamp.UPSTREAM_FAILED: "BLOCKED",
      schema.Stamp.POLL_YIELD: "WAITING",
      "REJECTED": "REJECTED",
      "UPSTREAM_FAILED": "BLOCKED",
      "POLL_YIELD": "WAITING",
  }
  if reason in by_reason:
    return by_reason[reason]
  # Passports written before `reason` existed: fall back to the message text.
  # The yield check is anchored on the engine's own message prefix so an
  # action's exception text that merely contains the marker is not mistaken
  # for a yield (github.com/google/lightflow/issues/14).
  if message.startswith(_REJECTED_PREFIX):
    return "REJECTED"
  if message == engine.UPSTREAM_FAILED_MESSAGE:
    return "BLOCKED"
  if engine.is_poll_yield_stamp(stamp):
    return "WAITING"
  return "FAILED"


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


def build_not_found_error(
    pm: PassportManager,
    log_id: str,
    norm_state_dir: Optional[str],
    *,
    context: Literal["status", "resume", "visualize"],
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
  if context == "resume":
    if norm_state_dir:
      msg = (
          f"No execution state found for log ID '{log_id}' {where}. Nothing"
          " to resume; check --state_dir, use 'start' to begin a new run, or"
          f" run 'list --state_dir={shlex.quote(norm_state_dir)}'."
      )
    else:
      msg = (
          f"No execution state found for log ID '{log_id}' {where}. Nothing"
          " to resume; use 'start' to begin a new run, or 'list' to find the"
          " right log ID."
      )
  elif context == "status":
    if norm_state_dir:
      msg = (
          f"No execution state found for log ID '{log_id}' {where}. Check"
          " --state_dir, or run"
          f" 'list --state_dir={shlex.quote(norm_state_dir)}'."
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
        copy.deepcopy(payload_dict) if runner.workflow.secret_keys else None
    )
    runner.scrub_passport_stamps(passport, payload_dict)
    payload_dict.update(extra_payload)
    if pre_payload is not None:
      runner.scrub_lost_secrets(passport, pre_payload, payload_dict)
  if operator is not None:
    payload_dict["operator"] = operator
  engine.set_payload(passport.payload, payload_dict)


def run_state(
    stage_names: list[str],
    stamps: Any,
    *,
    running: bool = False,
) -> str:
  """Computes the overall run state (`status` and the visualizer header)."""
  latest = engine.latest_stamps_by_stage(stamps)
  names = stage_names or list(latest.keys())
  effective = {
      s: effective_status_name(latest[s]) if s in latest else "" for s in names
  }
  if running:
    return "RUNNING"
  if any(effective[s] == "FAILED" for s in names):
    return "FAILED"
  if any(effective[s] == "REJECTED" for s in names):
    return "REJECTED"
  if any(effective[s] == "REPAIR" for s in names):
    return "REPAIR"
  if any(effective[s] == "DISPATCHED" for s in names):
    return "DISPATCHED"
  if any(effective[s] == "PAUSED" for s in names):
    return "PAUSED"
  if any(effective[s] == "WAITING" for s in names):
    return "WAITING"
  if any(effective[s] not in ("COMPLETED", "SKIPPED") for s in names):
    return "INCOMPLETE"
  return "COMPLETED"


def _is_execution_pending_stamp(stamp: Any) -> bool:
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


def _interrupted_stages(ordered_stages: list[str], stamps: Any) -> list[str]:
  """Lists stages whose latest stamp is an in-flight PENDING stamp."""
  latest = engine.latest_stamps_by_stage(stamps)
  return [
      stage_name
      for stage_name in ordered_stages
      if (stamp := latest.get(stage_name)) is not None
      and _is_execution_pending_stamp(stamp)
  ]


def _runnable_pending_stages(
    ordered_stages: list[str],
    stamps: Any,
    *,
    blocked_stages: Collection[str] = (),
) -> list[str]:
  """Lists unblocked stages with a runnable PENDING stamp (in-flight, REARMED, POLL_RESUME)."""
  blocked = set(blocked_stages)
  latest = engine.latest_stamps_by_stage(stamps)
  return [
      stage_name
      for stage_name in ordered_stages
      if stage_name not in blocked
      and (stamp := latest.get(stage_name)) is not None
      and effective_status_name(stamp) == "PENDING"
      and not engine.is_subagent_dispatch_stamp(stamp)
  ]


def _missing_top_level_keys_from_failures(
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


def _continue_command(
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
    args.append(f"--lightflow={shlex.quote(manifest)}")
  args.append(f"--log_id={shlex.quote(log_id)}")
  cli_state_dir = getattr(runner, "cli_state_dir", None)
  if isinstance(cli_state_dir, str) and cli_state_dir:
    args.append(f"--state_dir={shlex.quote(cli_state_dir)}")
  return " ".join(args)


def _resume_cmd_with_state_dir(cmd: str, cli_state_dir: Optional[str]) -> str:
  """Appends `--state_dir=<quoted>` when `cli_state_dir` is set and absent."""
  if (
      not cmd
      or not cli_state_dir
      or engine.subagent_dispatch._has_state_dir_flag(cmd)  # pylint: disable=protected-access
  ):
    return cmd
  return f"{cmd} --state_dir={shlex.quote(cli_state_dir)}"


def _raise_for_run_state(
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


def _parse_payload_arg(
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
        parsed = json.loads(payload)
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


def _resolve_payload_input(payload: Any, payload_file: Any = None) -> Any:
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
  _validate_state_root_safety(root)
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


_STATE_ICONS = {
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


def _require_manifest(given: str, resolver: Callable[[str], str]) -> str:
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


def _manifest_for_run(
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


def _check_same_lightflow(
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


def _record_manifest_path(
    pm: "PassportManager",
    passport: schema.Passport,
    workflow_path: str,
    workflow_name: str,
    *,
    explicit: bool,
) -> None:
  """Re-records the manifest path when the caller passed a different one.

  A run remembers where its manifest was on `start`. When the file moves and
  the operator passes `--lightflow=<new path>` once, keep that: every later
  `status`/`resume` can then omit the flag again, and printed hints stay
  correct. Only an explicit flag can re-record, and only for a manifest of
  the same lightflow name.

  Args:
    pm: The run's PassportManager (used to save).
    passport: Its loaded Passport (mutated and saved when re-recording).
    workflow_path: The manifest path the caller passed.
    workflow_name: That manifest's `name:`.
    explicit: Whether the caller passed `--lightflow` at all.
  """
  if not explicit:
    return
  recorded = getattr(passport, "lightflow_path", "") or ""
  new_path = os.path.abspath(workflow_path)
  if new_path == recorded:
    return
  recorded_name = getattr(passport, "lightflow_name", "") or ""
  if recorded_name and recorded_name != workflow_name:
    return  # `start` reports this mismatch; do not silently adopt it here.
  passport.lightflow_path = new_path
  if not recorded_name:
    passport.lightflow_name = workflow_name
  pm.save_passport(passport)
  shown_old = recorded or "<none recorded>"
  print(
      f"ℹ️ Manifest path updated for '{pm.workflow_id}': {shown_old} →"
      f" {new_path} (later commands can omit --lightflow)."
  )


def _describe_discarded_state(log_id: str, passport: schema.Passport) -> str:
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
      stage_proto is not None and _trigger_rule_name(stage_proto) == "ALL_DONE"
  )


def _collect_cascaded_dependents(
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
              and _trigger_rule_name(dep_stage) == "ALL_DONE"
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


def _stamp_epoch(stamp: Any) -> float:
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
      0.0, max((_stamp_epoch(stamp) for stamp in passport.stamps), default=0.0)
  )
  states = {effective_status_name(st) for st in latest.values()}
  if running:
    state = "RUNNING"
  elif "FAILED" in states:
    state = "FAILED"
  elif "REJECTED" in states:
    state = "REJECTED"
  elif "REPAIR" in states:
    state = "REPAIR"
  elif "DISPATCHED" in states:
    state = "DISPATCHED"
  elif "PAUSED" in states:
    state = "PAUSED"
  elif "WAITING" in states:
    state = "WAITING"
  elif "BLOCKED" in states:
    state = "INCOMPLETE"
  elif "PENDING" in states or not states:
    state = "STARTED"
  else:
    state = "COMPLETED"
  return state, last_ts


def _manifest_cell(path: str) -> str:
  """Renders the `list` MANIFEST column, flagging a recorded path that is gone.

  Args:
    path: The manifest path recorded in the Passport (may be empty).

  Returns:
    The path, suffixed with a `(missing …)` note when the file is gone.
  """
  if not path or os.path.exists(path):
    return path
  return f"{path} (missing — pass --lightflow=<new path> once to re-record)"


def _format_duration(seconds: float) -> str:
  seconds = max(0.0, seconds)
  if seconds < 60:
    return f"{seconds:.1f}s"
  if seconds < 3600:
    return f"{int(seconds // 60)}m{int(seconds % 60):02d}s"
  return f"{int(seconds // 3600)}h{int((seconds % 3600) // 60):02d}m"


def _format_age(epoch: float) -> str:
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
