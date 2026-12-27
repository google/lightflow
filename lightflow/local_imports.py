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
from typing import Any, Callable, Mapping, Optional, Sequence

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
_MANAGED_SYS_PATHS: set[str] = set()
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


def _expected_local_module_file(
    parts: list[str], local_roots: list[str]
) -> Optional[str]:
  """Returns the nearest manifest-local file matching `parts`, if any."""
  for r in local_roots:
    pkg = os.path.join(r, *parts, "__init__.py")
    if os.path.isfile(pkg):
      return pkg
    py = os.path.join(r, *parts) + ".py"
    if os.path.isfile(py):
      return py
  return None


def _has_local_module_file(parts: list[str], local_roots: list[str]) -> bool:
  """Returns True when `parts` resolves to a `.py` or package file in roots."""
  return _expected_local_module_file(parts, local_roots) is not None


def _verify_local_module_candidates(
    module_path: str,
    parts: list[str],
    local_roots: list[str],
    manifest_abs: Optional[str] = None,
    trust_roots: Optional[list[str]] = None,
) -> None:
  """Rejects local leaf or parent `__init__.py` symlinks escaping roots."""
  allowed_roots = trust_roots if trust_roots is not None else local_roots
  for i in range(1, len(parts)):
    pkg_name = ".".join(parts[:i])
    for root in local_roots:
      pkg_init = os.path.join(root, *parts[:i], "__init__.py")
      if os.path.isfile(pkg_init) and not _is_within_any_root(
          pkg_init, allowed_roots, manifest_abs
      ):
        raise EngineError(
            f"Action package '{pkg_name}' for '{module_path}' resolves to"
            f" {os.path.realpath(pkg_init)!r} outside manifest-local root(s)"
            f" {allowed_roots}; symlinks pointing outside the manifest root are"
            " not allowed (or set LIGHTFLOW_ALLOWED_IMPORT_PREFIXES)."
        )
  for root in local_roots:
    for candidate in (
        os.path.join(root, *parts) + ".py",
        os.path.join(root, *parts, "__init__.py"),
    ):
      if os.path.isfile(candidate) and not _is_within_any_root(
          candidate, allowed_roots, manifest_abs
      ):
        raise EngineError(
            f"Action module '{module_path}' resolves to"
            f" {os.path.realpath(candidate)!r} outside manifest-local root(s)"
            f" {allowed_roots}; symlinks pointing outside the manifest root are"
            " not allowed (or set LIGHTFLOW_ALLOWED_IMPORT_PREFIXES)."
        )


def _verify_loaded_local_modules(
    module_path: str,
    parts: list[str],
    module: Any,
    local_roots: list[str],
    manifest_abs: Optional[str] = None,
    trust_roots: Optional[list[str]] = None,
) -> None:
  """Verifies loaded leaf and parent packages stay within `trust_roots`."""
  allowed_roots = trust_roots if trust_roots is not None else local_roots
  expected_leaf = _expected_local_module_file(parts, local_roots)
  has_local_leaf = expected_leaf is not None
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
        and not _is_within_any_root(parent_file, allowed_roots, manifest_abs)
    ):
      raise EngineError(
          f"Action package '{pkg_name}' for '{module_path}' resolved to"
          f" {parent_file!r} outside manifest-local root(s) {allowed_roots};"
          " avoid concurrent unpinned local workflows with colliding module"
          " names in one process or set LIGHTFLOW_ALLOWED_IMPORT_PREFIXES."
      )
  mod_file = getattr(module, "__file__", None)
  if has_local_leaf and (
      not mod_file
      or not _is_within_any_root(mod_file, allowed_roots, manifest_abs)
      or (
          expected_leaf is not None
          and os.path.normcase(os.path.realpath(mod_file))
          != os.path.normcase(os.path.realpath(expected_leaf))
      )
  ):
    raise EngineError(
        f"Action module '{module_path}' resolved to {mod_file!r} outside"
        f" manifest-local root(s) {allowed_roots}; avoid concurrent unpinned"
        " local workflows with colliding module names in one process or set"
        " LIGHTFLOW_ALLOWED_IMPORT_PREFIXES."
    )


def _manifest_local_roots(
    lightflow_path: Optional[str],
    module_parts: Sequence[str] = (),
) -> tuple[list[str], list[str]]:
  """Returns `(local_roots, trust_roots)` in nearest-first priority order."""
  if not lightflow_path:
    return [], []
  resolved_wf = schema.resolve_lightflow_path(lightflow_path)
  wf_dir = os.path.dirname(os.path.abspath(resolved_wf))
  local_roots: list[str] = [wf_dir]
  trust_roots: list[str] = [wf_dir]
  pkg_root = wf_dir
  while os.path.isfile(os.path.join(pkg_root, "__init__.py")):
    parent = os.path.dirname(pkg_root)
    if parent == pkg_root:
      break
    pkg_root = parent
  if pkg_root != wf_dir:
    local_roots.append(pkg_root)
    trust_roots.append(pkg_root)
  # Mirror `integrity.resolve_action_module_file` for PEP 420 namespace
  # packages lacking `__init__.py`, but never trust a filesystem root and scope
  # symlink containment to the namespace package dir (`<ns_root>/<top_pkg>`).
  if len(module_parts) > 1 and not _has_local_module_file(
      list(module_parts), local_roots
  ):
    top_pkg = next(iter(module_parts))
    if top_pkg:
      cur = wf_dir
      while True:
        base = os.path.basename(cur)
        parent = os.path.dirname(cur)
        if (
            not base
            or not parent
            or parent == cur
            or os.path.dirname(parent) == parent
        ):
          break
        if (
            base == top_pkg
            and parent not in local_roots
            and (
                os.path.isfile(os.path.join(parent, *module_parts) + ".py")
                or os.path.isfile(
                    os.path.join(parent, *module_parts, "__init__.py")
                )
            )
        ):
          local_roots.append(parent)
          ns_pkg_dir = os.path.join(parent, top_pkg)
          if ns_pkg_dir not in trust_roots:
            trust_roots.append(ns_pkg_dir)
          break
        cur = parent
  return local_roots, trust_roots


def _apply_sys_path_locked(
    candidate_dirs: Sequence[str], *, prepend: bool = True
) -> None:
  """Updates `sys.path` in place from `candidate_dirs` under `_IMPORT_LOCK`."""
  desired: list[str] = []
  for candidate_dir in candidate_dirs:
    if (
        candidate_dir
        and os.path.isdir(candidate_dir)
        and candidate_dir not in desired
    ):
      desired.append(candidate_dir)
  if desired:
    prior = set(sys.path)
    cwd = os.getcwd()
    for candidate_dir in desired:
      if candidate_dir not in prior and candidate_dir != cwd:
        _MANAGED_SYS_PATHS.add(candidate_dir)
    if prepend:
      if sys.path[: len(desired)] != desired:
        desired_set = set(desired)
        sys.path[:] = desired + [p for p in sys.path if p not in desired_set]
    else:
      for candidate_dir in desired:
        if candidate_dir not in prior:
          sys.path.append(candidate_dir)
          prior.add(candidate_dir)


def evict_stale_local_module_locked(
    module_path: str, parts: list[str], local_roots: list[str]
) -> None:
  """Evicts shadowed or modified manifest-local modules under `_IMPORT_LOCK`."""
  for root in local_roots:
    local_py = os.path.join(root, *parts) + ".py"
    local_pkg = os.path.join(root, *parts, "__init__.py")
    top_pkg = parts[0]
    top_pkg_init = os.path.join(root, top_pkg, "__init__.py")
    has_local_py = os.path.isfile(local_py)
    has_local_pkg = os.path.isfile(local_pkg)
    has_top_init = os.path.isfile(top_pkg_init)
    if has_local_py or has_local_pkg or has_top_init:
      # Python's PathFinder lets any regular package (`__init__.py`) later on
      # `sys.path` shadow an earlier PEP 420 namespace portion at any ancestor
      # depth; prune stale Lightflow-managed roots holding such `__init__.py`.
      missing_inits = [
          parts[:i]
          for i in range(1, len(parts))
          if not os.path.isfile(os.path.join(root, *parts[:i], "__init__.py"))
      ]
      if missing_inits:
        local_root_set = set(local_roots)
        pruned = [
            p
            for p in sys.path
            if not (
                p in _MANAGED_SYS_PATHS
                and p not in local_root_set
                and any(
                    os.path.isfile(os.path.join(p, *prefix, "__init__.py"))
                    for prefix in missing_inits
                )
            )
        ]
        if len(pruned) != len(sys.path):
          sys.path[:] = pruned
          importlib.invalidate_caches()
      target_mod = sys.modules.get(module_path)
      has_cached = target_mod is not None or any(
          m == top_pkg or m.startswith(top_pkg + ".") for m in sys.modules
      )
      target_file = (
          getattr(target_mod, "__file__", None)
          if target_mod is not None
          else getattr(sys.modules.get(top_pkg), "__file__", None)
      )
      if has_cached:
        in_same_root = True
        expected_file = (
            local_pkg if has_local_pkg else (local_py if has_local_py else None)
        )
        if target_mod is not None and expected_file is not None:
          t_file = getattr(target_mod, "__file__", None)
          in_same_root = bool(t_file) and os.path.normcase(
              os.path.realpath(t_file)
          ) == os.path.normcase(os.path.realpath(expected_file))
        # Verify every cached ancestor package matches this root's regular vs
        # PEP 420 layout (checked before `sys.path` mutation so live
        # `_NamespacePath` still reflects the prior checkout).
        if in_same_root:
          for i in range(1, len(parts)):
            pkg_mod = sys.modules.get(".".join(parts[:i]))
            if pkg_mod is None:
              continue
            pkg_init = os.path.join(root, *parts[:i], "__init__.py")
            has_pkg_init = os.path.isfile(pkg_init)
            pkg_file = getattr(pkg_mod, "__file__", None)
            if bool(pkg_file) != has_pkg_init:
              in_same_root = False
              break
            if has_pkg_init:
              if not isinstance(pkg_file, str) or os.path.normcase(
                  os.path.realpath(pkg_file)
              ) != os.path.normcase(os.path.realpath(pkg_init)):
                in_same_root = False
                break
            else:
              raw_paths = getattr(pkg_mod, "__path__", None)
              if not raw_paths:
                spec = getattr(pkg_mod, "__spec__", None)
                raw_paths = getattr(spec, "submodule_search_locations", None)
              search_paths = [p for p in raw_paths or () if isinstance(p, str)]
              expected_ns = os.path.normcase(
                  os.path.realpath(os.path.join(root, *parts[:i]))
              )
              if (
                  not search_paths
                  or os.path.normcase(os.path.realpath(search_paths[0]))
                  != expected_ns
              ):
                in_same_root = False
                break
        # Verify every cached descendant under `top_pkg` lies inside this root.
        if in_same_root:
          expected_scope = (
              os.path.join(root, top_pkg) if len(parts) > 1 else root
          )
          for mod_name, mod_obj in sys.modules.items():
            if mod_name == top_pkg or mod_name.startswith(top_pkg + "."):
              m_file = getattr(mod_obj, "__file__", None)
              if m_file and not _path_is_within_root(expected_scope, m_file):
                in_same_root = False
                break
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
  trust_roots: list[str] = []
  with _IMPORT_LOCK:
    if allowed_import_prefixes is None:
      local_roots, trust_roots = _manifest_local_roots(lightflow_path, parts)
      if _PARALLEL_IMPORT_DEPTH <= 0:
        evict_stale_local_module_locked(module_path, parts, local_roots)
      _apply_sys_path_locked(
          [*local_roots, os.getcwd()], prepend=(_PARALLEL_IMPORT_DEPTH <= 0)
      )
  manifest_abs = (
      os.path.abspath(schema.resolve_lightflow_path(lightflow_path))
      if lightflow_path
      else None
  )
  if allowed_import_prefixes is None and local_roots:
    _verify_local_module_candidates(
        module_path, parts, local_roots, manifest_abs, trust_roots=trust_roots
    )
  # Run `importlib.import_module` outside `_IMPORT_LOCK` (Python has its own
  # per-module import lock) so a hung timed-out import cannot deadlock
  # independent parallel branches.
  module = importlib.import_module(module_path)
  if allowed_import_prefixes is None and local_roots:
    _verify_loaded_local_modules(
        module_path,
        parts,
        module,
        local_roots,
        manifest_abs,
        trust_roots=trust_roots,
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
    base_roots, _ = _manifest_local_roots(lightflow_path)
    all_roots: list[str] = list(base_roots)
    mod_entries: list[tuple[str, list[str], list[str]]] = []
    for action_id, python_import in action_imports.items():
      try:
        module_path, _ = validate_import_path(action_id, python_import)
      except EngineError:
        continue
      if module_path in seen:
        continue
      seen.add(module_path)
      parts = module_path.split(".")
      mod_roots, _ = _manifest_local_roots(lightflow_path, parts)
      for r in mod_roots:
        if r not in all_roots:
          all_roots.append(r)
      mod_entries.append((module_path, parts, mod_roots))
    if _PARALLEL_IMPORT_DEPTH <= 0:
      for module_path, parts, mod_roots in mod_entries:
        evict_stale_local_module_locked(
            module_path, parts, mod_roots or base_roots
        )
    _apply_sys_path_locked(
        [*all_roots, os.getcwd()], prepend=(_PARALLEL_IMPORT_DEPTH <= 0)
    )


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
