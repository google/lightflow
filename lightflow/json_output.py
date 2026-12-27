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

"""Machine-readable `--json` CLI output, envelope formatting, and stdout routing."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
import contextlib
import json
import math
import os
import re
import sys
from typing import Any, Optional

# pylint: disable=g-import-not-at-top,g-bad-import-order
try:
  from . import engine
  from . import schema
except ImportError:
  from lightflow import engine  # pyrefly: ignore[missing-import]
  from lightflow import schema  # pyrefly: ignore[missing-import]
# pylint: enable=g-import-not-at-top,g-bad-import-order

# Schema version for machine-readable `--json` CLI output envelopes.
JSON_SCHEMA_VERSION = 1

# Pulls the last poll-tick message out of a polling yield stamp. Anchored on
# the fixed text that follows it because the tick message itself may contain
# ")." (e.g. "status=RUNNING (75%).").
LAST_PROGRESS_RE = re.compile(
    r"\(last progress: (.*)\)\. Yielding control", re.S
)

_VALUE_TAKING_CLI_FLAGS = frozenset({
    "--lightflow",
    "--workflow",
    "--log_id",
    "--log-id",
    "--stage",
    "--from_stage",
    "--from-stage",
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


def resume_cmd_with_state_dir(cmd: str, cli_state_dir: Optional[str]) -> str:
  """Appends `--state_dir=<quoted>` when `cli_state_dir` is set and absent."""
  if (
      not cmd
      or not cli_state_dir
      or engine.subagent_dispatch.has_state_dir_flag(cmd)
  ):
    return cmd
  return (
      f"{cmd}"
      f" {engine.payload_lib.format_cli_flag('--state_dir', cli_state_dir)}"
  )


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


def sanitize_json_value(value: Any) -> Any:
  """Recursively converts non-finite floats and non-JSON types safely."""
  if isinstance(value, bool) or value is None or isinstance(value, (int, str)):
    return value
  if isinstance(value, float):
    return value if math.isfinite(value) else None
  if isinstance(value, dict):
    return {str(k): sanitize_json_value(v) for k, v in value.items()}
  if isinstance(value, (list, tuple)):
    return [sanitize_json_value(item) for item in value]
  if isinstance(value, (set, frozenset)):
    return [sanitize_json_value(item) for item in sorted(value, key=str)]
  return str(value)


def _build_dispatched_json(
    *,
    dispatched: Sequence[str],
    latest: Mapping[str, Any],
    dispatched_id: str,
    dispatch_dir: str,
    dispatch_mismatch_info: Optional[tuple[str, str, bool]],
    bundle: Any,
    receipt_statuses: Optional[Mapping[str, tuple[str, str]]],
    resume_command: str,
    redact_str: Callable[[str], str],
) -> dict[str, Any]:
  """Builds the `dispatched` section of a `--json` run payload."""
  did = (
      getattr(bundle, "dispatch_id", "")
      if bundle is not None
      else dispatched_id
  )
  batch_dir = getattr(bundle, "batch_dir", "") if bundle is not None else ""
  manifest_path = (
      getattr(bundle, "manifest_path", "") if bundle is not None else ""
  )
  manifest_sha256 = (
      getattr(bundle, "manifest_sha256", "") if bundle is not None else ""
  )
  runner_script_path = (
      getattr(bundle, "runner_script_path", "") if bundle is not None else ""
  )
  by_did: dict[str, list[str]] = {}
  for s_name in dispatched:
    s_st = latest.get(s_name)
    s_did = getattr(s_st, "dispatch_id", "") if s_st is not None else ""
    if s_did:
      by_did.setdefault(s_did, []).append(s_name)
  stale_bundle_stages: list[str] = []
  if bundle is None and did and dispatch_dir and dispatch_mismatch_info is None:
    try:
      batch_dir = engine.subagent_dispatch.batch_dir_for_dispatch(
          dispatch_dir, did
      )
      expected_for_did = by_did.get(did, list(dispatched))
      stale_bundle_stages, manifest_sha256 = (
          engine.subagent_dispatch.inspect_bundle_for_json(
              dispatch_dir, did, expected_for_did
          )
      )
      if not stale_bundle_stages:
        manifest_path = os.path.join(batch_dir, f"dispatch_{did}.json")
        runner_script_path = os.path.join(batch_dir, f"run_{did}.py")
    except engine.EngineError:
      batch_dir = ""
      manifest_path = ""
      manifest_sha256 = ""
      runner_script_path = ""
  receipts_map = {
      s_name: {
          "status": tag,
          "detail": redact_str(detail) if detail else "",
      }
      for s_name, (tag, detail) in (receipt_statuses or {}).items()
  }
  dispatched_obj: dict[str, Any] = {
      "dispatch_id": did or None,
      "stages": list(dispatched),
      "batch_dir": batch_dir or None,
      "manifest_path": manifest_path or None,
      "manifest_sha256": manifest_sha256 or None,
      "runner_script_path": runner_script_path or None,
      "resume_command": resume_command or None,
      "receipts": receipts_map,
  }
  if stale_bundle_stages:
    dispatched_obj["stale_bundle_stages"] = stale_bundle_stages
  if dispatch_mismatch_info is not None:
    env_root, prev_root, prev_is_default = dispatch_mismatch_info
    _, restore_hint = engine.subagent_dispatch.format_dispatch_mismatch_labels(
        prev_root, prev_is_default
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
      b_sha = ""
      b_run = ""
      b_stale: list[str] = []
      if dispatch_dir and dispatch_mismatch_info is None:
        try:
          b_dir = engine.subagent_dispatch.batch_dir_for_dispatch(
              dispatch_dir, b_did
          )
          b_stale, b_sha = engine.subagent_dispatch.inspect_bundle_for_json(
              dispatch_dir, b_did, b_stages
          )
          if not b_stale:
            b_man = os.path.join(b_dir, f"dispatch_{b_did}.json")
            b_run = os.path.join(b_dir, f"run_{b_did}.py")
        except engine.EngineError:
          pass
      batch_entry: dict[str, Any] = {
          "dispatch_id": b_did,
          "stages": b_stages,
          "batch_dir": b_dir or None,
          "manifest_path": b_man or None,
          "manifest_sha256": b_sha or None,
          "runner_script_path": b_run or None,
      }
      if b_stale:
        batch_entry["stale_bundle_stages"] = b_stale
      batches_list.append(batch_entry)
    dispatched_obj["batches"] = batches_list
  return dispatched_obj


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
    next_python_stages: Sequence[str] = (),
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
    resolved_rcmd = resume_cmd_with_state_dir(raw_rcmd, cli_state_dir)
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
    m_prog = LAST_PROGRESS_RE.search(redacted_msg)
    raw_instr = getattr(st, "instructions", "") if st is not None else ""
    waiting_stages.append({
        "stage": s_name,
        "instructions": _redact_str(raw_instr) if raw_instr else "",
        "last_progress": m_prog.group(1) if m_prog else "",
    })

  if dispatched:
    dispatched_obj = _build_dispatched_json(
        dispatched=dispatched,
        latest=latest,
        dispatched_id=dispatched_id,
        dispatch_dir=dispatch_dir,
        dispatch_mismatch_info=dispatch_mismatch_info,
        bundle=bundle,
        receipt_statuses=receipt_statuses,
        resume_command=resume_command,
        redact_str=_redact_str,
    )
  else:
    dispatched_obj = None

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
  if next_python_stages or state == "STOPPED_BEFORE_PYTHON":
    result["next_python_stages"] = list(next_python_stages)
  if verbose and passport is not None:
    stamps_out: list[dict[str, Any]] = []
    for st in passport.stamps:
      reason_val = getattr(st, "reason", 0) or 0
      reason_name = schema.Stamp.Reason.Name(reason_val) if reason_val else None
      stamps_out.append({
          "stage_name": st.stage_name,
          "status": engine.effective_status_name(st),
          "reason": reason_name,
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
  return sanitize_json_value(envelope)


def dumps_json_envelope(envelope: dict[str, Any]) -> str:
  """Serializes a finalized `--json` envelope as strict RFC 8259 JSON."""
  return json.dumps(
      sanitize_json_value(envelope),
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
