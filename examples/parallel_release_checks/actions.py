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

"""Thread-safe actions for the parallel fan-out / fan-in release checks demo."""

from __future__ import annotations

import json
import os
import tempfile
import threading
import time
from typing import Any, Optional


def _safe_release_id(release_id: str) -> str:
  cleaned = "".join(
      c if c.isalnum() or c in "._-" else "_" for c in release_id
  ).lstrip(".")
  return cleaned or "release"


def _staging_dir(
    payload: dict[str, Any], release_id: str, *, allocate: bool = False
) -> str:
  """Returns the staging directory for this run, optionally allocating one."""
  prep = (payload.get("outputs") or {}).get("prepare_release") or {}
  if prep.get("staging_dir"):
    return os.path.abspath(str(prep["staging_dir"]))
  if payload.get("output_dir"):
    return os.path.abspath(os.path.expanduser(str(payload["output_dir"])))
  safe_id = _safe_release_id(release_id)
  base = os.path.join(
      tempfile.gettempdir(), "lightflow_parallel_release_checks"
  )
  if allocate:
    os.makedirs(base, exist_ok=True)
    return tempfile.mkdtemp(prefix=f"{safe_id}_", dir=base)
  return os.path.join(base, safe_id)


def _write_json(path: str, data: dict[str, Any]) -> None:
  os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
  with open(path, "w", encoding="utf-8") as f:
    json.dump(data, f, indent=2)


def _release_context(payload: dict[str, Any]) -> tuple[str, str]:
  prep = payload.get("outputs", {}).get("prepare_release", {})
  release_id = str(prep.get("release_id") or "v2026.12.1")
  return release_id, _staging_dir(payload, release_id)


def _check_delay(
    payload: dict[str, Any], static_kwargs: dict[str, Any]
) -> float:
  raw = payload.get("check_delay_seconds")
  if raw is None:
    raw = static_kwargs.get("delay_seconds", 0.6)
  return max(0.0, float(0.6 if raw is None else raw))


def _run_check(
    payload: dict[str, Any],
    static_kwargs: dict[str, Any],
    *,
    dry_run: bool,
    filename: str,
    dry_desc: str,
    ok_label: str,
    extra: dict[str, Any],
) -> tuple[dict[str, Any], str]:
  """Shared body for the three simulated parallel release checks."""
  _, staging_dir = _release_context(payload)
  delay = _check_delay(payload, static_kwargs)
  t0 = time.monotonic()
  wall_start = round(time.time(), 3)
  thread_name = threading.current_thread().name

  if dry_run or payload.get("dry_run"):
    return (
        {
            "status": "PASS",
            **extra,
            "started_at": wall_start,
            "finished_at": wall_start,
            "duration_s": 0.0,
            "thread_name": thread_name,
        },
        f"[DRY RUN] Would {dry_desc} (~{delay:.2f}s)",
    )

  time.sleep(delay)
  duration = round(time.monotonic() - t0, 3)
  result = {
      "status": "PASS",
      **extra,
      "started_at": wall_start,
      "finished_at": round(time.time(), 3),
      "duration_s": duration,
      "thread_name": thread_name,
  }
  _write_json(os.path.join(staging_dir, filename), result)
  return result, f"{ok_label} — {duration:.2f}s on {thread_name}"


def prepare_release(
    payload: dict[str, Any], dry_run: bool = False, **static_kwargs: Any
) -> tuple[dict[str, Any], str]:
  """Creates the staging directory and release manifest."""
  release_id = str(
      payload.get("release_id")
      or static_kwargs.get("default_release_id")
      or "v2026.12.1"
  )
  is_dry_run = bool(dry_run or payload.get("dry_run"))
  staging_dir = _staging_dir(payload, release_id, allocate=not is_dry_run)
  manifest_path = os.path.join(staging_dir, "release_manifest.json")
  now = round(time.time(), 3)
  out = {
      "release_id": release_id,
      "staging_dir": staging_dir,
      "manifest_path": manifest_path,
      "prepared_at": now,
  }
  if is_dry_run:
    return out, f"[DRY RUN] Would stage release {release_id} in {staging_dir}"
  _write_json(
      manifest_path,
      {
          "release_id": release_id,
          "prepared_at": now,
          "checks": ["unit_tests", "security_scan", "schema_compat"],
      },
  )
  return out, f"Staged release {release_id} in {staging_dir}"


def run_unit_tests(
    payload: dict[str, Any], dry_run: bool = False, **static_kwargs: Any
) -> tuple[dict[str, Any], str]:
  """Runs the simulated unit test suite branch."""
  return _run_check(
      payload,
      static_kwargs,
      dry_run=dry_run,
      filename="unit_tests.json",
      dry_desc="run 48 unit tests",
      ok_label="Unit tests PASS (48/48)",
      extra={"checks_passed": 48},
  )


def run_security_scan(
    payload: dict[str, Any], dry_run: bool = False, **static_kwargs: Any
) -> tuple[dict[str, Any], str]:
  """Runs the simulated security scan branch (supports fail_security demo)."""
  if not (dry_run or payload.get("dry_run")) and payload.get("fail_security"):
    _, staging_dir = _release_context(payload)
    time.sleep(_check_delay(payload, static_kwargs))
    _write_json(
        os.path.join(staging_dir, "security_scan.partial.json"),
        {"status": "FAIL", "finding": "CVE-2026-0001"},
    )
    raise RuntimeError(
        "Security scan failed: simulated finding CVE-2026-0001. Fix and"
        " resume with --payload='{\"fail_security\": false}' (sibling checks"
        " stay completed)."
    )
  return _run_check(
      payload,
      static_kwargs,
      dry_run=dry_run,
      filename="security_scan.json",
      dry_desc="run security scan",
      ok_label="Security scan PASS (0 findings)",
      extra={"findings": 0},
  )


def rollback_security_scan(
    payload: dict[str, Any], dry_run: bool = False, **static_kwargs: Any
) -> tuple[dict[str, Any], str]:
  """Cleans up any partial security scan artifact on failure."""
  del static_kwargs
  _, staging_dir = _release_context(payload)
  partial_path = os.path.join(staging_dir, "security_scan.partial.json")
  if dry_run or payload.get("dry_run"):
    return {"security_rolled_back": True}, "[DRY RUN] Would remove partial file"
  try:
    os.remove(partial_path)
    msg = f"Removed partial security artifact ({partial_path})"
  except FileNotFoundError:
    msg = f"No partial security artifact to remove ({partial_path})"
  return {"security_rolled_back": True}, msg


def run_schema_compat(
    payload: dict[str, Any], dry_run: bool = False, **static_kwargs: Any
) -> tuple[dict[str, Any], str]:
  """Runs the simulated schema compatibility check branch."""
  return _run_check(
      payload,
      static_kwargs,
      dry_run=dry_run,
      filename="schema_compat.json",
      dry_desc="run schema compatibility check",
      ok_label="Schema compat PASS (0 breaking)",
      extra={"breaking_changes": 0},
  )


def publish_release(
    payload: dict[str, Any], dry_run: bool = False, **static_kwargs: Any
) -> tuple[dict[str, Any], str]:
  """Combines all three parallel check outputs and writes the release receipt."""
  del static_kwargs
  outputs = payload.get("outputs", {})
  unit = outputs.get("check_unit_tests", {})
  sec = outputs.get("check_security_scan", {})
  sch = outputs.get("check_schema_compat", {})
  release_id, staging_dir = _release_context(payload)
  receipt_path = os.path.join(staging_dir, "release_receipt.json")

  branches = (unit, sec, sch)
  sum_branch_s = round(
      sum(float(b.get("duration_s", 0.0)) for b in branches), 3
  )
  starts = [float(b["started_at"]) for b in branches if b.get("started_at")]
  ends = [float(b["finished_at"]) for b in branches if b.get("finished_at")]
  fanout_wall_s = (
      round(max(0.0, max(ends) - min(starts)), 3) if starts and ends else 0.0
  )
  resumed_across_runs = sum_branch_s > 0.0 and fanout_wall_s > (
      sum_branch_s + max(0.5, sum_branch_s * 0.5)
  )
  speedup_x: Optional[float]
  if resumed_across_runs:
    speedup_x = None
  elif fanout_wall_s > 0.0:
    speedup_x = round(sum_branch_s / fanout_wall_s, 2)
  else:
    speedup_x = 1.0

  out = {
      "receipt_path": receipt_path,
      "sum_branch_s": sum_branch_s,
      "fanout_wall_s": fanout_wall_s,
      "speedup_x": speedup_x,
  }
  if dry_run or payload.get("dry_run"):
    return (
        out,
        f"[DRY RUN] Would publish release {release_id} to {receipt_path}",
    )

  _write_json(
      receipt_path,
      {
          "release_id": release_id,
          "unit_tests": unit.get("status", "UNKNOWN"),
          "security_scan": sec.get("status", "UNKNOWN"),
          "schema_compat": sch.get("status", "UNKNOWN"),
          "sum_branch_s": sum_branch_s,
          "fanout_wall_s": fanout_wall_s,
          "speedup_x": speedup_x,
      },
  )
  if resumed_across_runs:
    timing = f"3 checks: sum={sum_branch_s:.2f}s, resumed across runs"
  else:
    timing = (
        f"3 checks: sum={sum_branch_s:.2f}s, wall={fanout_wall_s:.2f}s,"
        f" {speedup_x:.2f}x speedup"
    )
  return out, f"Published release {release_id} to {receipt_path} ({timing})"


def cleanup_staging(
    payload: dict[str, Any], dry_run: bool = False, **static_kwargs: Any
) -> tuple[dict[str, Any], str]:
  """Removes intermediate check files while keeping release_receipt.json."""
  del static_kwargs
  _, staging_dir = _release_context(payload)
  if dry_run or payload.get("dry_run"):
    return (
        {"removed_files": 0},
        f"[DRY RUN] Would clean temporary check files in {staging_dir}",
    )
  removed = 0
  for fname in (
      "release_manifest.json",
      "unit_tests.json",
      "security_scan.json",
      "security_scan.partial.json",
      "schema_compat.json",
  ):
    try:
      os.remove(os.path.join(staging_dir, fname))
      removed += 1
    except FileNotFoundError:
      pass
  return (
      {"removed_files": removed},
      f"Cleaned {removed} temporary check file(s) in {staging_dir}",
  )
