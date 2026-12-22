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
"""Stages canonical repo Markdown files into a static MkDocs build tree."""

from __future__ import annotations

import pathlib
import re
import shutil

REPO_URL = "https://github.com/google/lightflow"
ROOT = pathlib.Path(__file__).resolve().parents[2]
STAGE = ROOT / "_docs_stage"

EXAMPLES = [
    (
        "quarterly_revenue_brief",
        "Quarterly Revenue Brief Example",
        "6-stage SQLite, Python variance analysis, and dual human-in-the-loop gate workflow example for Lightflow.",
    ),
    (
        "hn_digest",
        "Hacker News Digest Example",
        "Live Hacker News API fetch, human editorial checkpoint, and idempotent Markdown publish example in Lightflow.",
    ),
    (
        "usgs_seismic_alert",
        "USGS Seismic Alert Example",
        "Live USGS GeoJSON telemetry polling and severity triage gate workflow example for Lightflow.",
    ),
    (
        "pypi_upgrade_guard",
        "PyPI Upgrade Guard Example",
        "Live PyPI dependency audit, approval gate, and automatic rollback_action recovery workflow in Lightflow.",
    ),
    (
        "async_job_watcher",
        "Async Job Watcher Example",
        "Background job polling with polling_policy, exit-5 yields, and ALL_DONE cleanup in Lightflow.",
    ),
    (
        "create_lightflow",
        "Create Lightflow Meta-Workflow Example",
        "3-phase meta-workflow that scaffolds, AST-checks, unit-tests, and dry-runs new Lightflow DAGs.",
    ),
    (
        "tenant_gitops_onboarding",
        "Tenant GitOps Onboarding Example",
        "22-stage multi-branch Kubernetes, Cloud IAM, and GitOps PR merge-loop workflow example in Lightflow.",
    ),
    (
        "parallel_release_checks",
        "Parallel Release Checks Example",
        "Fan-out / fan-in DAG demonstrating bounded local parallelism (max_concurrency: 3), outputs-only isolation, rollback, and selective resume in Lightflow.",
    ),
    (
        "subagent_review_pipeline",
        "Subagent Review Pipeline Example",
        "6-stage hybrid DAG combining Python staging, parallel READ_ONLY subagents, toolset NONE synthesis, an operator gate, and idempotent report publishing.",
    ),
    (
        "adversarial_code_hardening",
        "Adversarial Code Hardening Example",
        "Bounded repeat_until refinement loop combining deterministic Python patch-and-test passes with isolated READ_ONLY blind subagent reviews and early convergence.",
    ),
]


def _clean_markdown(text: str) -> str:
  text = re.sub(r"\A---\n.*?\n---\n+", "", text, flags=re.DOTALL)
  text = text.replace("<!-- mdformat global-off -->\n", "")
  text = text.replace("<!-- mdformat global-off -->", "")
  # Replace raw inline LaTeX with clean Unicode so MkDocs renders crisply.
  text = text.replace(r"$p \le 5 \times 10^{-5}$", "*p* ≤ 5×10⁻⁵")
  text = text.replace(r"$\rightarrow$", "→")
  return text


def _with_frontmatter(title: str, description: str, body: str) -> str:
  safe_title = title.replace('"', '\\"')
  safe_desc = description.replace('"', '\\"')
  return f'---\ntitle: "{safe_title}"\ndescription: "{safe_desc}"\n---\n\n{body}'


def _rewrite_readme(text: str) -> str:
  text = _clean_markdown(text)
  replacements = [
      ("](./docs/reference.md)", "](reference.md)"),
      ("](./benchmarks/README.md)", "](benchmarks.md)"),
      ("](./benchmarks/README.md#", "](benchmarks.md#"),
      ("](./skills/run_lightflows/SKILL.md)", "](skills/run_lightflows.md)"),
      ("](./skills/create_lightflows/SKILL.md)", "](skills/create_lightflows.md)"),
      ("](./skills/create_lightflows/SKILL.md#", "](skills/create_lightflows.md#"),
      ("](./plugin.json)", f"]({REPO_URL}/blob/main/plugin.json)"),
      ("](./.claude-plugin/plugin.json)", f"]({REPO_URL}/blob/main/.claude-plugin/plugin.json)"),
      ("](./AGENTS.md)", f"]({REPO_URL}/blob/main/AGENTS.md)"),
      ("](./CLAUDE.md)", f"]({REPO_URL}/blob/main/CLAUDE.md)"),
      ("](./LICENSE)", f"]({REPO_URL}/blob/main/LICENSE)"),
  ]
  for slug, _, _ in EXAMPLES:
    replacements.append((f"](./examples/{slug}/README.md)", f"](examples/{slug}.md)"))
  replacements.append(("](./examples/", f"]({REPO_URL}/tree/main/examples/"))
  for old, new in replacements:
    text = text.replace(old, new)
  return text


def _rewrite_reference(text: str) -> str:
  text = _clean_markdown(text)
  replacements = [("](../README.md)", "](index.md)")]
  for slug, _, _ in EXAMPLES:
    replacements.append((f"](../examples/{slug}/README.md)", f"](examples/{slug}.md)"))
    replacements.append((f"](../examples/{slug}/)", f"](examples/{slug}.md)"))
  replacements.append(("](../examples/", f"]({REPO_URL}/tree/main/examples/"))
  for old, new in replacements:
    text = text.replace(old, new)
  return text


def _rewrite_benchmarks(text: str) -> str:
  text = _clean_markdown(text)
  replacements = [
      ("](./prod_hotfix_rollout/", f"]({REPO_URL}/blob/main/benchmarks/prod_hotfix_rollout/"),
      ("](./reliability_benchmark.py)", f"]({REPO_URL}/blob/main/benchmarks/reliability_benchmark.py)"),
      ("](./results/", f"]({REPO_URL}/blob/main/benchmarks/results/"),
  ]
  for slug, _, _ in EXAMPLES:
    replacements.append((f"](../examples/{slug}/)", f"](examples/{slug}.md)"))
  replacements.append(("](../examples/", f"]({REPO_URL}/tree/main/examples/"))
  for old, new in replacements:
    text = text.replace(old, new)
  return text


def main() -> None:
  if STAGE.exists():
    shutil.rmtree(STAGE)
  (STAGE / "docs").mkdir(parents=True)
  (STAGE / "skills").mkdir(parents=True)
  (STAGE / "examples").mkdir(parents=True)

  shutil.copy2(ROOT / "docs" / "demo.svg", STAGE / "docs" / "demo.svg")

  (STAGE / "index.md").write_text(
      _with_frontmatter(
          "Lightflow — Deterministic DAG Workflow Engine for Python & AI Agents (lightflow-dag)",
          "Local-first pure-Python DAG workflow compiler and execution engine with human-in-the-loop checkpoints, append-only passport.json state, and CLI skills for AI agents.",
          _rewrite_readme((ROOT / "README.md").read_text(encoding="utf-8")),
      ),
      encoding="utf-8",
  )
  (STAGE / "reference.md").write_text(
      _with_frontmatter(
          "Technical Reference",
          "Complete Lightflow manifest schema (lightflow.yaml), CEL-lite expressions, polling_policy, subagent_action, repeat_until loops, TrackedPayload delta outputs, secret redaction, and CLI exit codes 0-6.",
          _rewrite_reference((ROOT / "docs" / "reference.md").read_text(encoding="utf-8")),
      ),
      encoding="utf-8",
  )
  (STAGE / "benchmarks.md").write_text(
      _with_frontmatter(
          "Benchmarks",
          "Controlled N=20 matched-pair benchmark comparing Lightflow DAG execution against prose SKILL.md runbooks (-18% turns, -23% context tokens, -21% wall-clock time).",
          _rewrite_benchmarks((ROOT / "benchmarks" / "README.md").read_text(encoding="utf-8")),
      ),
      encoding="utf-8",
  )
  (STAGE / "skills" / "run_lightflows.md").write_text(
      _with_frontmatter(
          "Run Workflows Skill (run_lightflows)",
          "Agent skill for executing, inspecting, probing (--max_poll_wait_seconds), and resuming Lightflow DAG workflows via CLI.",
          _clean_markdown(
              (ROOT / "skills" / "run_lightflows" / "SKILL.md").read_text(encoding="utf-8")
          ),
      ),
      encoding="utf-8",
  )
  (STAGE / "skills" / "create_lightflows.md").write_text(
      _with_frontmatter(
          "Create Workflows Skill (create_lightflows)",
          "Agent skill for designing, authoring, compiling, and dry-running deterministic Python DAG workflows in Lightflow.",
          _clean_markdown(
              (ROOT / "skills" / "create_lightflows" / "SKILL.md").read_text(encoding="utf-8")
          ),
      ),
      encoding="utf-8",
  )

  for slug, title, desc in EXAMPLES:
    src = ROOT / "examples" / slug / "README.md"
    body = _clean_markdown(src.read_text(encoding="utf-8"))
    source_footer = (
        f"\n\n---\n\nSource files on GitHub: "
        f"[`examples/{slug}/`]({REPO_URL}/tree/main/examples/{slug})\n"
    )
    (STAGE / "examples" / f"{slug}.md").write_text(
        _with_frontmatter(title, desc, body + source_footer),
        encoding="utf-8",
    )

  print(f"Staged {5 + len(EXAMPLES)} static doc pages into {STAGE}")


if __name__ == "__main__":
  main()
