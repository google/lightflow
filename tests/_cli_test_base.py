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

"""Shared sandbox and parallel CLI test base classes for Lightflow OSS."""

from __future__ import annotations

# pylint: disable=g-import-not-at-top,g-bad-import-order,missing-function-docstring,protected-access,unused-argument

import os
import shutil
import sys
import tempfile
import types
import unittest
from typing import Any
from unittest import mock

_TESTS_DIR = os.path.dirname(os.path.abspath(__file__))
_OSS_ROOT = os.path.abspath(os.path.join(_TESTS_DIR, ".."))
if _OSS_ROOT not in sys.path:
  sys.path.insert(0, _OSS_ROOT)
if _TESTS_DIR not in sys.path:
  sys.path.insert(0, _TESTS_DIR)

try:
  from ..lightflow import engine
except (ImportError, ValueError):
  from lightflow import engine  # pyrefly: ignore[missing-import]


def act_noop(
    payload: dict[str, Any], **static_kwargs: Any
) -> tuple[dict[str, Any], str]:
  del payload, static_kwargs
  return {"noop": True}, "noop"


class SandboxTestCase(unittest.TestCase):
  """An isolated state directory and environment for CLI-level tests.

  `LIGHTFLOW_STATE_DIR` points at the sandbox (or `state_subdir` under it) and
  is restored afterwards together with any other env edits a test makes.
  Classes that drive whole runs set `silence_notifications` so agent pushes
  are not attempted.
  """

  state_subdir = ""
  silence_notifications = False

  def setUp(self) -> None:
    super().setUp()
    self.temp_dir = tempfile.mkdtemp(prefix="lightflow_test_")
    self.addCleanup(shutil.rmtree, self.temp_dir, True)
    self.state_dir = (
        os.path.join(self.temp_dir, self.state_subdir)
        if self.state_subdir
        else self.temp_dir
    )
    env = mock.patch.dict(os.environ, {"LIGHTFLOW_STATE_DIR": self.state_dir})
    env.start()
    self.addCleanup(env.stop)
    if self.silence_notifications:
      quiet = mock.patch.object(engine, "send_notification")
      quiet.start()
      self.addCleanup(quiet.stop)

  def _write(self, rel: str, text: str) -> str:
    """Writes `text` under the sandbox and returns the path."""
    full = os.path.join(self.temp_dir, rel)
    os.makedirs(os.path.dirname(full), exist_ok=True)
    with open(full, "w", encoding="utf-8") as f:
      f.write(text)
    return full


class ParallelCliTestBase(SandboxTestCase):
  """Shared OSS sandbox base with YAML DAG and action patching helpers."""

  state_subdir = "state"
  silence_notifications = True

  def _write_yaml_dag(
      self,
      rel_path: str,
      name: str,
      action_ids: tuple[str, ...],
      stages_yaml: str,
      *,
      max_concurrency: int = 2,
      strict: bool | None = None,
      secret_keys: tuple[str, ...] = (),
  ) -> str:
    if strict is None:
      strict = max_concurrency > 1
    actions = "\n".join(f"  {a}: m.{a}" for a in action_ids)
    secrets = (
        f"secret_keys: [{', '.join(secret_keys)}]\n" if secret_keys else ""
    )
    return self._write(
        rel_path,
        f"name: {name}\nmax_concurrency: {max_concurrency}\n"
        f"strict_expressions: {'true' if strict else 'false'}\n"
        f"{secrets}actions:\n{actions}\nstages:\n{stages_yaml}\n",
    )

  def _patch_actions(self, **funcs: Any) -> types.SimpleNamespace:
    mod = types.SimpleNamespace(**funcs)
    active = getattr(self, "_action_import_mock", None)
    if active is not None:
      active.return_value = mod
      return mod
    patcher = mock.patch.object(
        engine.LightflowEngine,
        "_import_action_module",
        autospec=True,
        return_value=mod,
    )
    self._action_import_mock = patcher.start()
    self.addCleanup(setattr, self, "_action_import_mock", None)
    self.addCleanup(patcher.stop)
    return mod


def try_symlink(src: str, dst: str) -> bool:
  """Creates a symlink, returning False if Windows lacks privilege."""
  try:
    os.symlink(src, dst)
    return True
  except OSError as exc:
    if getattr(exc, "winerror", None) == 1314:
      return False
    raise
