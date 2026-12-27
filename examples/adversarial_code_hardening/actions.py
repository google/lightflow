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
"""Deterministic Python actions for the adversarial_code_hardening example."""

from __future__ import annotations

import os
import stat
import tempfile
from typing import Any

_INITIAL_CODE = """\
def parse_positive_int(raw: str) -> int:
  return int(raw)
"""

_PATCH_BY_PASS: dict[int, str] = {
    1: (
        """\
def parse_positive_int(raw: str) -> int:
  value = int(raw.strip())
  if value <= 0:
    raise ValueError("must be positive")
  return value
"""
    ),
    2: (
        """\
def parse_positive_int(raw: str) -> int:
  if not isinstance(raw, str):
    raise TypeError("raw must be a string")
  stripped = raw.strip()
  if not stripped.isascii() or not stripped.isdigit():
    raise ValueError(f"invalid positive integer: {raw!r}")
  value = int(stripped)
  if value <= 0:
    raise ValueError("must be positive")
  return value
"""
    ),
    3: (
        """\
def parse_positive_int(raw: str, *, max_digits: int = 18) -> int:
  if not isinstance(raw, str):
    raise TypeError("raw must be a string")
  if isinstance(max_digits, bool) or not isinstance(max_digits, int) or max_digits < 1:
    raise ValueError("max_digits must be a positive integer")
  stripped = raw.strip()
  if not stripped or len(stripped) > max_digits:
    raise ValueError(
        f"invalid positive integer length (expected 1..{max_digits} digits,"
        f" got {len(stripped)})"
    )
  if not stripped.isascii() or not stripped.isdigit():
    raise ValueError("invalid positive integer: expected ASCII digits")
  value = int(stripped)
  if value <= 0:
    raise ValueError("must be positive")
  return value
"""
    ),
}


_WORK_DIR_PREFIX = "lightflow_adversarial_hardening_"


def _dry_run_preview_dir() -> str:
  return os.path.join(tempfile.gettempdir(), f"{_WORK_DIR_PREFIX}dry_run")


def _validate_target_module(target_name: str) -> str:
  """Ensures target_module is a single safe filename without path traversal."""
  if (
      not target_name
      or target_name in (".", "..")
      or "/" in target_name
      or "\\" in target_name
      or os.path.basename(target_name) != target_name
  ):
    raise ValueError(
        f"Invalid target_module {target_name!r}: must be a plain filename"
        " with no path separators or traversal segments."
    )
  return target_name


def _ensure_safe_dir(path: str, *, create: bool = True) -> str:
  """Creates or validates a private, non-symlink directory owned by this user."""
  norm = os.path.abspath(os.path.expanduser(path))
  if not os.path.lexists(norm):
    if not create:
      return norm
    os.makedirs(norm, mode=0o700, exist_ok=True)
  st = os.lstat(norm)
  if stat.S_ISLNK(st.st_mode) or not stat.S_ISDIR(st.st_mode):
    raise ValueError(
        f"Unsafe work_dir {path!r}: must be a regular directory, not a symlink."
    )
  if hasattr(os, "getuid") and st.st_uid != os.getuid():
    raise ValueError(
        f"Unsafe work_dir {path!r}: directory is owned by another user."
    )
  if os.name == "posix" and (st.st_mode & 0o022):
    try:
      os.chmod(norm, 0o700)
    except OSError:
      pass
    st = os.lstat(norm)
    if st.st_mode & 0o022:
      raise ValueError(
          f"Unsafe work_dir {path!r}: directory must not be"
          " group/world-writable."
      )
  return os.path.realpath(norm)


def _safe_child_path(work_dir: str, filename: str) -> str:
  """Resolves a validated child file inside work_dir, rejecting symlinks/escapes."""
  safe_name = _validate_target_module(filename)
  real_dir = os.path.realpath(work_dir)
  raw_path = os.path.join(real_dir, safe_name)
  if os.path.lexists(raw_path) and os.path.islink(raw_path):
    raise ValueError(f"Refusing to follow symlink at {raw_path!r}.")
  real_path = os.path.realpath(raw_path)
  if os.path.commonpath([real_dir, real_path]) != real_dir:
    raise ValueError(f"Path {raw_path!r} escapes work_dir {real_dir!r}.")
  return real_path


def prepare_workspace(
    payload: dict[str, Any], dry_run: bool = False
) -> tuple[dict[str, Any], str]:
  """Stages the initial candidate Python module on disk."""
  target_name = _validate_target_module(
      str(payload.get("target_module", "parse_positive_int.py"))
  )
  raw_work_dir = payload.get("work_dir")
  if dry_run or payload.get("dry_run"):
    preview_dir = (
        os.path.abspath(os.path.expanduser(str(raw_work_dir)))
        if raw_work_dir
        else _dry_run_preview_dir()
    )
    candidate_path = os.path.join(preview_dir, target_name)
    return (
        {
            "work_dir": preview_dir,
            "target_module": target_name,
            "candidate_path": candidate_path,
        },
        f"[DRY RUN] Would stage {candidate_path}",
    )

  if raw_work_dir:
    out_dir = _ensure_safe_dir(str(raw_work_dir), create=True)
  else:
    out_dir = os.path.realpath(tempfile.mkdtemp(prefix=_WORK_DIR_PREFIX))
  candidate_path = _safe_child_path(out_dir, target_name)
  with open(candidate_path, "w", encoding="utf-8") as f:
    f.write(_INITIAL_CODE)
  return (
      {
          "work_dir": out_dir,
          "target_module": target_name,
          "candidate_path": candidate_path,
      },
      f"Staged initial candidate at {candidate_path}",
  )


def apply_and_test(
    payload: dict[str, Any],
    pass_idx: int = 1,
    focus: str = "correctness",
    dry_run: bool = False,
) -> tuple[dict[str, Any], str]:
  """Applies the iteration's hardening patch and runs deterministic checks."""
  prep = payload.get("outputs", {}).get("prepare", {})
  target_name = _validate_target_module(
      str(prep.get("target_module", "parse_positive_int.py"))
  )
  raw_work_dir = prep.get("work_dir")
  if dry_run or payload.get("dry_run"):
    preview_dir = str(raw_work_dir) if raw_work_dir else _dry_run_preview_dir()
    candidate_path = os.path.join(preview_dir, target_name)
    return (
        {
            "pass_idx": pass_idx,
            "focus": focus,
            "candidate_path": candidate_path,
            "tests_passed": True,
            "checks_run": 4,
        },
        f"[DRY RUN] Pass {pass_idx} ({focus}): 4/4 checks simulated",
    )

  if not raw_work_dir:
    raise ValueError("Missing prepare.work_dir in payload outputs.")
  work_dir = _ensure_safe_dir(str(raw_work_dir), create=False)
  candidate_path = _safe_child_path(work_dir, target_name)
  code = _PATCH_BY_PASS.get(pass_idx, _PATCH_BY_PASS[3])
  with open(candidate_path, "w", encoding="utf-8") as f:
    f.write(code)

  ns: dict[str, Any] = {}
  exec(compile(code, candidate_path, "exec"), ns)  # pylint: disable=exec-used
  fn = ns["parse_positive_int"]
  checks = [
      fn("42") == 42,
      fn(" 7 ") == 7,
  ]
  for bad in ("0", "-5"):
    try:
      fn(bad)
      checks.append(False)
    except ValueError:
      checks.append(True)
  tests_passed = all(checks)
  return (
      {
          "pass_idx": pass_idx,
          "focus": focus,
          "candidate_path": candidate_path,
          "tests_passed": tests_passed,
          "checks_run": len(checks),
      },
      f"Pass {pass_idx} ({focus}): {sum(checks)}/{len(checks)} checks passed",
  )


def publish_summary(
    payload: dict[str, Any], dry_run: bool = False
) -> tuple[dict[str, Any], str]:
  """Writes the final hardening report summarizing all loop iterations."""
  outputs = payload.get("outputs", {})
  prep = outputs.get("prepare", {})
  loop_out = outputs.get("harden", {})
  raw_work_dir = prep.get("work_dir")
  iters_run = int(loop_out.get("iterations_run", 0))
  max_iters = int(loop_out.get("max_iterations", 4))
  converged = bool(loop_out.get("converged", False))
  last_review = (loop_out.get("last") or {}).get("review") or {}
  final_score = last_review.get("score", 0.0)
  final_verdict = str(last_review.get("verdict", "UNKNOWN"))

  if dry_run or payload.get("dry_run"):
    preview_dir = str(raw_work_dir) if raw_work_dir else _dry_run_preview_dir()
    report_path = os.path.join(preview_dir, "hardening_report.md")
    return (
        {
            "report_path": report_path,
            "iterations_run": iters_run,
            "final_score": final_score,
            "final_verdict": final_verdict,
        },
        f"[DRY RUN] Would write hardening report to {report_path}",
    )

  if not raw_work_dir:
    raise ValueError("Missing prepare.work_dir in payload outputs.")
  work_dir = _ensure_safe_dir(str(raw_work_dir), create=False)
  report_path = _safe_child_path(work_dir, "hardening_report.md")
  lines = [
      f"# Adversarial Hardening Report: {prep.get('target_module', 'module')}",
      "",
      f"- **Converged:** `{converged}` ({iters_run}/{max_iters} iterations)",
      f"- **Final Verdict:** `{final_verdict}` (score `{final_score}`)",
      "",
      "## Iteration History",
      "",
  ]
  for idx, snap in enumerate(loop_out.get("history") or [], start=1):
    patch_snap = snap.get("patch_and_test") or {}
    rev_snap = snap.get("review") or {}
    lines.append(
        f"- Pass {idx} ({patch_snap.get('focus', 'n/a')}):"
        f" tests_passed={patch_snap.get('tests_passed')},"
        f" score={rev_snap.get('score')},"
        f" verdict={rev_snap.get('verdict')}"
    )
  with open(report_path, "w", encoding="utf-8") as f:
    f.write("\n".join(lines) + "\n")
  return (
      {
          "report_path": report_path,
          "iterations_run": iters_run,
          "final_score": final_score,
          "final_verdict": final_verdict,
      },
      (
          f"Wrote hardening report to {report_path} ({iters_run}/{max_iters}"
          f" iterations, score {final_score})"
      ),
  )


def rollback_summary(payload: dict[str, Any]) -> tuple[dict[str, Any], str]:
  """Removes any partially written hardening report on failure."""
  prep = payload.get("outputs", {}).get("prepare", {})
  raw_work_dir = prep.get("work_dir")
  if not raw_work_dir or not os.path.lexists(str(raw_work_dir)):
    return (
        {"removed_report": False},
        "Rollback: no hardening report to remove",
    )
  work_dir = _ensure_safe_dir(str(raw_work_dir), create=False)
  report_path = _safe_child_path(work_dir, "hardening_report.md")
  removed = False
  if os.path.exists(report_path):
    os.remove(report_path)
    removed = True
  return (
      {"removed_report": removed},
      f"Rollback removed {report_path}"
      if removed
      else "Rollback: no hardening report to remove",
  )
