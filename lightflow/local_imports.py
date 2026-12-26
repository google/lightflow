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

"""Manifest-local Python module import sandboxing and staleness eviction (OSS).

When `allowed_import_prefixes` is unset, Lightflow OSS resolves action modules
relative to the manifest's directory (and enclosing package root), rejects
symlinks escaping those roots, tracks SHA-256 fingerprints so edited local
action files reload cleanly across runs in one process, and freezes eviction
while a parallel wave is executing.
"""

from __future__ import annotations

import contextlib
import hashlib
import importlib
import importlib.util
import os
import sys
import threading
from typing import Any, Callable, Mapping, Optional

# pylint: disable=g-import-not-at-top,g-bad-import-order
try:
  from . import cel_lite
  from . import schema
except ImportError:
  from lightflow import cel_lite  # pyrefly: ignore[missing-import]
  from lightflow import schema  # pyrefly: ignore[missing-import]
# pylint: enable=g-import-not-at-top,g-bad-import-order

EngineError = cel_lite.EngineError

_LOADED_MODULE_HASHES: dict[str, bytes] = {}
_IMPORT_LOCK = threading.RLock()
_PARALLEL_IMPORT_DEPTH = 0

LOADED_MODULE_HASHES = _LOADED_MODULE_HASHES
IMPORT_LOCK = _IMPORT_LOCK


def parallel_import_depth() -> int:
  """Returns the current active parallel-run import-freeze nesting depth."""
  return _PARALLEL_IMPORT_DEPTH


def _file_fingerprint(path: str) -> Optional[bytes]:
  """Returns the SHA-256 digest of a source file, or None if unreadable."""
  try:
    with open(path, "rb") as f:
      return hashlib.sha256(f.read()).digest()
  except OSError:
    return None


def _path_is_within_root(root: str, path: str) -> bool:
  """Returns True when `path` lies inside `root` (after symlink resolution)."""
  try:
    real_root = os.path.normcase(os.path.realpath(root))
    real_path = os.path.normcase(os.path.realpath(path))
    return os.path.commonpath([real_root, real_path]) == real_root
  except ValueError:
    return False


def _is_lexically_within(base_dir: str, target_path: str) -> bool:
  """Returns True when normalized `target_path` lies inside `base_dir`."""
  try:
    base = os.path.normcase(os.path.abspath(base_dir))
    target = os.path.normcase(os.path.abspath(target_path))
    return os.path.commonpath([base, target]) == base
  except ValueError:
    return False


def _has_symlink_parent(base_dir: str, logical_path: str) -> bool:
  """Returns True if a directory between `base_dir` and `logical_path` is a symlink."""
  base = os.path.normcase(os.path.abspath(base_dir))
  cur = os.path.normcase(os.path.dirname(os.path.abspath(logical_path)))
  while cur and cur != base:
    if os.path.islink(cur):
      return True
    nxt = os.path.dirname(cur)
    if nxt == cur:
      break
    cur = nxt
  return False


def _is_inside_runfiles(path: str) -> bool:
  """Returns True when `path` sits inside a build runfiles tree."""
  abs_path = os.path.abspath(path)
  for env_var in ("RUNFILES_DIR", "TEST_SRCDIR", "PYTHON_RUNFILES"):
    root = os.environ.get(env_var, "").strip()
    if root and _is_lexically_within(root, abs_path):
      return True
  return any(p.endswith(".runfiles") for p in abs_path.split(os.sep))


def _is_within_any_root(
    path: str,
    local_roots: list[str],
    manifest_abs: Optional[str] = None,
) -> bool:
  """Returns True when `path` lies inside at least one root in `local_roots`."""
  if any(_path_is_within_root(r, path) for r in local_roots):
    return True
  if not manifest_abs or not os.path.islink(manifest_abs):
    return False
  real_manifest_dir = os.path.dirname(os.path.realpath(manifest_abs))
  if _path_is_within_root(real_manifest_dir, path):
    return True
  if not os.path.islink(path):
    return False
  # Build runfiles symlink each file independently into a content-addressed
  # store; lexical containment with no symlinked intermediate directory keeps
  # resolution pinned to this workflow's runfiles tree.
  return any(
      _is_inside_runfiles(r)
      and _is_lexically_within(r, path)
      and not _has_symlink_parent(r, path)
      for r in local_roots
  )


def _has_local_module_file(parts: list[str], local_roots: list[str]) -> bool:
  """Returns True when `parts` resolves to a `.py` or package file in roots."""
  return any(
      os.path.isfile(os.path.join(r, *parts) + ".py")
      or os.path.isfile(os.path.join(r, *parts, "__init__.py"))
      for r in local_roots
  )


def _verify_local_module_candidates(
    module_path: str,
    parts: list[str],
    local_roots: list[str],
    manifest_abs: Optional[str] = None,
) -> None:
  """Rejects local leaf or parent `__init__.py` symlinks escaping roots."""
  for i in range(1, len(parts)):
    pkg_name = ".".join(parts[:i])
    for root in local_roots:
      pkg_init = os.path.join(root, *parts[:i], "__init__.py")
      if os.path.isfile(pkg_init) and not _is_within_any_root(
          pkg_init, local_roots, manifest_abs
      ):
        raise EngineError(
            f"Action package '{pkg_name}' for '{module_path}' resolves to"
            f" {os.path.realpath(pkg_init)!r} outside manifest-local root(s)"
            f" {local_roots}; symlinks pointing outside the manifest root are"
            " not allowed (or set LIGHTFLOW_ALLOWED_IMPORT_PREFIXES)."
        )
  for root in local_roots:
    for candidate in (
        os.path.join(root, *parts) + ".py",
        os.path.join(root, *parts, "__init__.py"),
    ):
      if os.path.isfile(candidate) and not _is_within_any_root(
          candidate, local_roots, manifest_abs
      ):
        raise EngineError(
            f"Action module '{module_path}' resolves to"
            f" {os.path.realpath(candidate)!r} outside manifest-local root(s)"
            f" {local_roots}; symlinks pointing outside the manifest root are"
            " not allowed (or set LIGHTFLOW_ALLOWED_IMPORT_PREFIXES)."
        )


def _verify_loaded_local_modules(
    module_path: str,
    parts: list[str],
    module: Any,
    local_roots: list[str],
    manifest_abs: Optional[str] = None,
) -> None:
  """Verifies loaded leaf and parent packages stay within `local_roots`."""
  has_local_leaf = _has_local_module_file(parts, local_roots)
  for i in range(1, len(parts)):
    pkg_parts = parts[:i]
    pkg_name = ".".join(pkg_parts)
    parent = sys.modules.get(pkg_name)
    parent_file = (
        getattr(parent, "__file__", None) if parent is not None else None
    )
    has_local_pkg = any(
        os.path.isfile(os.path.join(r, *pkg_parts, "__init__.py"))
        for r in local_roots
    )
    if (has_local_pkg and not parent_file) or (
        (has_local_pkg or has_local_leaf)
        and parent_file
        and not _is_within_any_root(parent_file, local_roots, manifest_abs)
    ):
      raise EngineError(
          f"Action package '{pkg_name}' for '{module_path}' resolved to"
          f" {parent_file!r} outside manifest-local root(s) {local_roots};"
          " avoid concurrent unpinned local workflows with colliding module"
          " names in one process or set LIGHTFLOW_ALLOWED_IMPORT_PREFIXES."
      )
  mod_file = getattr(module, "__file__", None)
  if has_local_leaf and (
      not mod_file
      or not _is_within_any_root(mod_file, local_roots, manifest_abs)
  ):
    raise EngineError(
        f"Action module '{module_path}' resolved to {mod_file!r} outside"
        f" manifest-local root(s) {local_roots}; avoid concurrent unpinned"
        " local workflows with colliding module names in one process or set"
        " LIGHTFLOW_ALLOWED_IMPORT_PREFIXES."
    )


def ensure_local_sys_path_locked(
    lightflow_path: Optional[str], *, prepend: bool = True
) -> list[str]:
  """Ensures manifest-local import roots are on `sys.path` under `_IMPORT_LOCK`."""
  candidate_dirs = [os.getcwd()]
  local_roots: list[str] = []
  if lightflow_path:
    resolved_wf = schema.resolve_lightflow_path(lightflow_path)
    wf_dir = os.path.dirname(os.path.abspath(resolved_wf))
    pkg_root = wf_dir
    while os.path.isfile(os.path.join(pkg_root, "__init__.py")):
      parent = os.path.dirname(pkg_root)
      if parent == pkg_root:
        break
      pkg_root = parent
    if pkg_root != wf_dir:
      candidate_dirs.insert(0, pkg_root)
      local_roots.append(pkg_root)
    candidate_dirs.insert(0, wf_dir)
    local_roots.insert(0, wf_dir)
  desired: list[str] = []
  for candidate_dir in candidate_dirs:
    if (
        candidate_dir
        and os.path.isdir(candidate_dir)
        and candidate_dir not in desired
    ):
      desired.append(candidate_dir)
  if desired:
    if prepend:
      if sys.path[: len(desired)] != desired:
        desired_set = set(desired)
        sys.path[:] = desired + [p for p in sys.path if p not in desired_set]
    else:
      existing = set(sys.path)
      for candidate_dir in desired:
        if candidate_dir not in existing:
          sys.path.append(candidate_dir)
          existing.add(candidate_dir)
  return local_roots


def evict_stale_local_module_locked(
    module_path: str, parts: list[str], local_roots: list[str]
) -> None:
  """Evicts shadowed or modified manifest-local modules under `_IMPORT_LOCK`."""
  for root in local_roots:
    local_py = os.path.join(root, *parts) + ".py"
    local_pkg = os.path.join(root, *parts, "__init__.py")
    top_pkg = parts[0]
    top_pkg_init = os.path.join(root, top_pkg, "__init__.py")
    if (
        os.path.isfile(local_py)
        or os.path.isfile(local_pkg)
        or os.path.isfile(top_pkg_init)
    ):
      target_mod = sys.modules.get(module_path)
      existing = target_mod or sys.modules.get(top_pkg)
      existing_file = getattr(existing, "__file__", None) if existing else None
      target_file = (
          getattr(target_mod, "__file__", None)
          if target_mod is not None
          else existing_file
      )
      if existing is not None:
        if existing_file:
          in_same_root = _path_is_within_root(root, existing_file)
        else:
          # PEP 420 namespace packages have `__file__ = None`; check their
          # search locations so concurrent sibling imports never evict an
          # active local namespace package.
          raw_paths = getattr(existing, "__path__", None)
          if not raw_paths:
            spec = getattr(existing, "__spec__", None)
            raw_paths = getattr(spec, "submodule_search_locations", None)
          search_paths = [p for p in raw_paths or () if isinstance(p, str)]
          in_same_root = bool(search_paths) and _path_is_within_root(
              root, search_paths[0]
          )
        stale_on_disk = False
        if in_same_root and target_file and os.path.isfile(target_file):
          real_target = os.path.realpath(target_file)
          current_fp = _file_fingerprint(real_target)
          prev_fp = _LOADED_MODULE_HASHES.get(real_target)
          if (
              prev_fp is not None
              and current_fp is not None
              and current_fp != prev_fp
          ):
            stale_on_disk = True
        if not in_same_root or stale_on_disk:
          for mod_name in list(sys.modules):
            if mod_name == top_pkg or mod_name.startswith(top_pkg + "."):
              evicted = sys.modules.pop(mod_name, None)
              evicted_file = getattr(evicted, "__file__", None)
              if evicted_file:
                _LOADED_MODULE_HASHES.pop(os.path.realpath(evicted_file), None)
                if stale_on_disk and _path_is_within_root(root, evicted_file):
                  try:
                    pyc_path = importlib.util.cache_from_source(evicted_file)
                    if os.path.isfile(pyc_path):
                      os.remove(pyc_path)
                  except (OSError, ValueError, NotImplementedError):
                    # Best-effort bytecode cache invalidation on read-only FS.
                    pass
          if stale_on_disk and target_file:
            _LOADED_MODULE_HASHES.pop(os.path.realpath(target_file), None)
          importlib.invalidate_caches()
      break


def import_action_module(
    module_path: str,
    *,
    lightflow_path: Optional[str],
    allowed_import_prefixes: Optional[tuple[str, ...]],
) -> Any:
  """Imports `module_path`, preferring a sibling of the manifest when unpinned."""
  parts = module_path.split(".")
  local_roots: list[str] = []
  with _IMPORT_LOCK:
    if allowed_import_prefixes is None:
      local_roots = ensure_local_sys_path_locked(
          lightflow_path, prepend=(_PARALLEL_IMPORT_DEPTH <= 0)
      )
      if _PARALLEL_IMPORT_DEPTH <= 0:
        evict_stale_local_module_locked(module_path, parts, local_roots)
  manifest_abs = (
      os.path.abspath(schema.resolve_lightflow_path(lightflow_path))
      if lightflow_path
      else None
  )
  if allowed_import_prefixes is None and local_roots:
    _verify_local_module_candidates(
        module_path, parts, local_roots, manifest_abs
    )
  # Run `importlib.import_module` outside `_IMPORT_LOCK` (Python has its own
  # per-module import lock) so a hung timed-out import cannot deadlock
  # independent parallel branches.
  module = importlib.import_module(module_path)
  if allowed_import_prefixes is None and local_roots:
    _verify_loaded_local_modules(
        module_path, parts, module, local_roots, manifest_abs
    )
  mod_file = getattr(module, "__file__", None)
  if mod_file and os.path.isfile(mod_file):
    real_mod_file = os.path.realpath(mod_file)
    fp = _file_fingerprint(real_mod_file)
    if fp is not None:
      with _IMPORT_LOCK:
        # Only record the hash on first load (or after eviction clears the
        # prior entry); never overwrite a loaded module's fingerprint with a
        # mid-run disk edit that was not actually reloaded.
        _LOADED_MODULE_HASHES.setdefault(real_mod_file, fp)
  return module


def prepare_parallel_imports(
    *,
    lightflow_path: Optional[str],
    allowed_import_prefixes: Optional[tuple[str, ...]],
    action_imports: Mapping[str, str],
    validate_import_path: Callable[[str, str], tuple[str, str]],
) -> None:
  """Prepares `sys.path` and evicts stale local packages before parallel runs."""
  if allowed_import_prefixes is not None:
    return
  seen: set[str] = set()
  with _IMPORT_LOCK:
    local_roots = ensure_local_sys_path_locked(
        lightflow_path, prepend=(_PARALLEL_IMPORT_DEPTH <= 0)
    )
    if _PARALLEL_IMPORT_DEPTH > 0:
      return
    for action_id, python_import in action_imports.items():
      try:
        module_path, _ = validate_import_path(action_id, python_import)
      except EngineError:
        continue
      if module_path in seen:
        continue
      seen.add(module_path)
      parts = module_path.split(".")
      if module_path in sys.modules or parts[0] in sys.modules:
        evict_stale_local_module_locked(module_path, parts, local_roots)


@contextlib.contextmanager
def parallel_import_scope(
    *,
    lightflow_path: Optional[str],
    allowed_import_prefixes: Optional[tuple[str, ...]],
    action_imports: Mapping[str, str],
    validate_import_path: Callable[[str, str], tuple[str, str]],
):
  """Prepares local imports and freezes eviction for a parallel run."""
  if allowed_import_prefixes is not None:
    yield
    return
  global _PARALLEL_IMPORT_DEPTH
  with _IMPORT_LOCK:
    prepare_parallel_imports(
        lightflow_path=lightflow_path,
        allowed_import_prefixes=allowed_import_prefixes,
        action_imports=action_imports,
        validate_import_path=validate_import_path,
    )
    _PARALLEL_IMPORT_DEPTH += 1
  try:
    yield
  finally:
    with _IMPORT_LOCK:
      _PARALLEL_IMPORT_DEPTH = max(0, _PARALLEL_IMPORT_DEPTH - 1)
