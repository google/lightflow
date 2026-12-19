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

"""Deterministic Python actions for the subagent_review_pipeline example."""

from __future__ import annotations

import os
import tempfile
from typing import Any

_SAMPLE_DIFF = """\
diff --git a/billing/export_job.py b/billing/export_job.py
--- a/billing/export_job.py
+++ b/billing/export_job.py
@@ -42,8 +42,14 @@ def export_invoices(account_id: str, out_path: str) -> int:
-    query = f"SELECT id, amount_cents FROM invoices WHERE account_id = '{account_id}'"
-    rows = db.execute(query)
+    rows = db.execute(
+        "SELECT id, amount_cents FROM invoices WHERE account_id = %s",
+        (account_id,),
+    )
+    tmp_path = out_path + ".tmp"
+    with open(tmp_path, "w", encoding="utf-8") as handle:
+        for row in rows:
+            handle.write(f"{row[0]},{row[1]}\\n")
+    os.replace(tmp_path, out_path)
     return len(rows)
"""

_SAMPLE_DESIGN_NOTE = """\
# Design Note: Parameterize Invoice Export & Atomic File Swap

- Replaces string-interpolated SQL with parameterized query binding.
- Writes invoice CSV to `<out_path>.tmp` and swaps atomically via `os.replace`.
- Open question: does `<out_path>.tmp` need a unique suffix if two exports run
  for the same `out_path` concurrently?
"""


def _default_work_dir() -> str:
  suffix = f"_{os.getuid()}" if hasattr(os, "getuid") else ""
  return os.path.join(
      tempfile.gettempdir(), f"lightflow_subagent_review{suffix}"
  )


def prepare_review_brief(
    payload: dict[str, Any], dry_run: bool = False
) -> tuple[dict[str, Any], str]:
  """Writes the sample diff and design note to disk so subagents read files."""
  change_title = str(
      payload.get(
          "change_title", "Parameterize invoice export SQL + atomic file swap"
      )
  )
  target_service = str(payload.get("target_service", "billing-exporter"))
  out_dir = str(payload.get("work_dir", _default_work_dir()))
  diff_path = os.path.join(out_dir, "change_diff.patch")
  design_note_path = os.path.join(out_dir, "design_note.md")
  if dry_run or payload.get("dry_run"):
    return (
        {
            "change_title": change_title,
            "target_service": target_service,
            "work_dir": out_dir,
            "diff_path": diff_path,
            "design_note_path": design_note_path,
        },
        f"[DRY RUN] Would stage diff and design note in {out_dir}",
    )

  os.makedirs(out_dir, mode=0o700, exist_ok=True)
  with open(diff_path, "w", encoding="utf-8") as f:
    f.write(_SAMPLE_DIFF)
  with open(design_note_path, "w", encoding="utf-8") as f:
    f.write(_SAMPLE_DESIGN_NOTE)
  return (
      {
          "change_title": change_title,
          "target_service": target_service,
          "work_dir": out_dir,
          "diff_path": diff_path,
          "design_note_path": design_note_path,
      },
      f"Staged change diff and design note in {out_dir}",
  )


def publish_review_report(
    payload: dict[str, Any], dry_run: bool = False
) -> tuple[dict[str, Any], str]:
  """Writes the final Markdown review report from validated upstream outputs."""
  outputs = payload.get("outputs", {})
  brief = outputs.get("prepare_brief", {})
  security = outputs.get("security_review", {})
  design = outputs.get("design_review", {})
  verdict_out = outputs.get("synthesize_verdict", {})
  gate = outputs.get("release_approval", {})

  work_dir = str(brief.get("work_dir", _default_work_dir()))
  report_path = os.path.join(work_dir, "review_report.md")
  verdict = str(verdict_out.get("verdict", "CHANGES_REQUESTED"))
  blocking = list(verdict_out.get("blocking_issues") or [])
  if dry_run or payload.get("dry_run"):
    return (
        {
            "report_path": report_path,
            "verdict": verdict,
            "blocking_count": len(blocking),
            "published": False,
        },
        f"[DRY RUN] Would write review report ({verdict}) to {report_path}",
    )

  os.makedirs(work_dir, mode=0o700, exist_ok=True)
  gate_note = str(gate.get("note", "") or "").strip()
  lines = [
      f"# Release Review Report: {brief.get('change_title', 'Unnamed Change')}",
      "",
      f"- **Service**: `{brief.get('target_service', 'unknown')}`",
      f"- **Synthesized Verdict**: `{verdict}`",
      f"- **Gate Operator**: `{gate.get('operator', 'unknown')}`",
  ]
  if gate_note:
    lines.append(f"- **Approval Note**: {gate_note}")
  security_findings = list(security.get("findings") or [])
  design_findings = list(design.get("findings") or [])
  lines.extend([
      "",
      "## Security Review (`READ_ONLY` subagent)",
      f"- **Risk**: `{security.get('risk_level', 'unknown')}`",
      f"- **Summary**: {security.get('summary', '')}",
  ])
  for item in security_findings:
    lines.append(f"  - {item}")
  lines.extend([
      "",
      "## Architecture Review (`READ_ONLY` subagent)",
      f"- **Maintainability**: `{design.get('rating', 'unknown')}`",
      f"- **Summary**: {design.get('summary', '')}",
  ])
  for item in design_findings:
    lines.append(f"  - {item}")
  lines.extend([
      "",
      "## Synthesis (`NONE` toolset subagent)",
      verdict_out.get("summary", ""),
      "",
      "### Blocking Issues",
  ])
  if blocking:
    lines.extend(f"- {item}" for item in blocking)
  else:
    lines.append("- None")
  with open(report_path, "w", encoding="utf-8") as f:
    f.write("\n".join(lines) + "\n")
  return (
      {
          "report_path": report_path,
          "verdict": verdict,
          "blocking_count": len(blocking),
          "published": True,
      },
      f"Published review report ({verdict}) to {report_path}",
  )


def rollback_review_report(
    payload: dict[str, Any],
) -> tuple[dict[str, Any], str]:
  """Removes a partially written report if publish_report fails."""
  outputs = payload.get("outputs", {})
  brief = outputs.get("prepare_brief", {})
  work_dir = str(brief.get("work_dir", _default_work_dir()))
  report_path = os.path.join(work_dir, "review_report.md")
  removed = False
  if os.path.isfile(report_path):
    os.remove(report_path)
    removed = True
  return (
      {"rolled_back": True, "removed_report": removed},
      f"Rollback removed {report_path}" if removed else "Rollback: no report",
  )
