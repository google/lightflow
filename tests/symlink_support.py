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

"""Symlink fixtures for hosts with and without Windows link privileges."""

import os
import unittest


def symlink_or_skip(target: str, link: str) -> None:
  """Skip only when Windows denies the privilege to create a symlink."""
  try:
    os.symlink(target, link, target_is_directory=os.path.isdir(target))
  except OSError as exc:
    if getattr(exc, "winerror", None) != 1314:
      raise
    raise unittest.SkipTest("Creating symlinks requires Windows privileges") from exc
