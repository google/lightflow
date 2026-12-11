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


def _strip_frontmatter_and_directives(text: str) -> str:
  text = re.sub(r"\A---\n.*?\n---\n+", "", text, flags=re.DOTALL)
  text = text.replace("<!-- mdformat global-off -->\n", "")
  text = text.replace("<!-- mdformat global-off -->", "")
  return text


def _rewrite_readme(text: str) -> str:
  text = _strip_frontmatter_and_directives(text)
  replacements = [
      ("](./docs/reference.md)", "](reference.md)"),
      ("](./benchmarks/README.md)", "](benchmarks.md)"),
      ("](./benchmarks/README.md#", "](benchmarks.md#"),
      ("](./skills/run_lightflows/SKILL.md)", "](skills/run_lightflows.md)"),
      ("](./skills/create_lightflows/SKILL.md)", "](skills/create_lightflows.md)"),
      ("](./skills/create_lightflows/SKILL.md#", "](skills/create_lightflows.md#"),
      ("](./examples/", f"]({REPO_URL}/tree/main/examples/"),
      ("](./plugin.json)", f"]({REPO_URL}/blob/main/plugin.json)"),
      ("](./AGENTS.md)", f"]({REPO_URL}/blob/main/AGENTS.md)"),
      ("](./CLAUDE.md)", f"]({REPO_URL}/blob/main/CLAUDE.md)"),
      ("](./LICENSE)", f"]({REPO_URL}/blob/main/LICENSE)"),
  ]
  for old, new in replacements:
    text = text.replace(old, new)
  return text


def _rewrite_reference(text: str) -> str:
  text = _strip_frontmatter_and_directives(text)
  text = text.replace("](../README.md)", "](index.md)")
  return text


def _rewrite_benchmarks(text: str) -> str:
  text = _strip_frontmatter_and_directives(text)
  replacements = [
      ("](./prod_hotfix_rollout/", f"]({REPO_URL}/blob/main/benchmarks/prod_hotfix_rollout/"),
      ("](./reliability_benchmark.py)", f"]({REPO_URL}/blob/main/benchmarks/reliability_benchmark.py)"),
      ("](./results/", f"]({REPO_URL}/blob/main/benchmarks/results/"),
      ("](../examples/", f"]({REPO_URL}/tree/main/examples/"),
  ]
  for old, new in replacements:
    text = text.replace(old, new)
  return text


def main() -> None:
  if STAGE.exists():
    shutil.rmtree(STAGE)
  (STAGE / "docs").mkdir(parents=True)
  (STAGE / "skills").mkdir(parents=True)

  shutil.copy2(ROOT / "docs" / "demo.svg", STAGE / "docs" / "demo.svg")

  (STAGE / "index.md").write_text(
      _rewrite_readme((ROOT / "README.md").read_text(encoding="utf-8")),
      encoding="utf-8",
  )
  (STAGE / "reference.md").write_text(
      _rewrite_reference((ROOT / "docs" / "reference.md").read_text(encoding="utf-8")),
      encoding="utf-8",
  )
  (STAGE / "benchmarks.md").write_text(
      _rewrite_benchmarks((ROOT / "benchmarks" / "README.md").read_text(encoding="utf-8")),
      encoding="utf-8",
  )
  (STAGE / "skills" / "run_lightflows.md").write_text(
      _strip_frontmatter_and_directives(
          (ROOT / "skills" / "run_lightflows" / "SKILL.md").read_text(encoding="utf-8")
      ),
      encoding="utf-8",
  )
  (STAGE / "skills" / "create_lightflows.md").write_text(
      _strip_frontmatter_and_directives(
          (ROOT / "skills" / "create_lightflows" / "SKILL.md").read_text(encoding="utf-8")
      ),
      encoding="utf-8",
  )
  print(f"Staged static docs into {STAGE}")


if __name__ == "__main__":
  main()
