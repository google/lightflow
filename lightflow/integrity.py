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

"""Program source digesting and protected-path tamper detection."""

from __future__ import annotations

from collections.abc import Collection
import errno
import hashlib
import inspect
import json
import os
import stat
import sys
from typing import Any, Callable, Optional, Sequence

# pylint: disable=g-import-not-at-top,g-bad-import-order
try:
  from . import cel_lite
except ImportError:
  from lightflow import cel_lite  # pyrefly: ignore[missing-import]
# pylint: enable=g-import-not-at-top,g-bad-import-order

EngineError = cel_lite.EngineError

# Synthetic stage name recorded on PROGRAM_CHANGED audit stamps in Passport.
PROGRAM_AUDIT_STAGE = "__program__"

_HASH_CHUNK_BYTES = 65536
_MAX_PROTECTED_FILES = 5000
_MAX_PROTECTED_TOTAL_BYTES = 100 * 1024 * 1024  # 100 MiB
_MAX_PROGRAM_FILE_BYTES = 16 * 1024 * 1024  # 16 MiB per manifest/action file
_STRIPPABLE_SYS_PATH_ROOT_PREFIXES: tuple[str, ...] = ()


def _safe_err_text(value: Any) -> str:
  """Escapes lone surrogates so error messages remain valid UTF-8 strings."""
  text = str(value)
  try:
    text.encode("utf-8")
    return text
  except UnicodeEncodeError:
    out: list[str] = []
    for ch in text:
      cp = ord(ch)
      if 0xDC80 <= cp <= 0xDCFF:
        out.append(f"\\x{cp - 0xDC00:02x}")
      elif 0xD800 <= cp <= 0xDFFF:
        out.append(f"\\u{cp:04x}")
      else:
        out.append(ch)
    return "".join(out)


def hash_file_sha256(
    path: str,
    *,
    max_bytes: Optional[int] = None,
    limit_label: Optional[str] = None,
) -> tuple[str, int]:
  """Streams `path` and returns `(sha256_hex, bytes_read)`."""
  digest = hashlib.sha256()
  total = 0
  with open(path, "rb") as f:
    while True:
      chunk = f.read(_HASH_CHUNK_BYTES)
      if not chunk:
        break
      total += len(chunk)
      if max_bytes is not None and total > max_bytes:
        if limit_label is not None:
          limit_desc = limit_label
        elif max_bytes >= 1024 * 1024 and max_bytes % (1024 * 1024) == 0:
          limit_desc = f"{max_bytes // (1024 * 1024)} MiB"
        else:
          limit_desc = f"{max_bytes} bytes"
        raise EngineError(
            f"File '{_safe_err_text(path)}' exceeded the {limit_desc} hashing"
            " limit."
        )
      digest.update(chunk)
  return digest.hexdigest(), total


def _normalize_roots(roots: Sequence[str]) -> tuple[str, ...]:
  """Pre-normalizes non-empty root paths once for repeated containment checks."""
  return tuple(os.path.normcase(os.path.realpath(r)) for r in roots if r)


def _is_within_real_root(real_path_norm: str, real_root_norm: str) -> bool:
  """Returns True when already-normalized `real_path_norm` is inside root."""
  try:
    return (
        os.path.commonpath([real_path_norm, real_root_norm]) == real_root_norm
    )
  except ValueError:
    return False


def _has_lightflow_state_component(path: str) -> bool:
  """Returns True when any component of `path` is a `lightflow_state_*` dir."""
  cur = os.path.normcase(os.path.normpath(path))
  while True:
    parent, base = os.path.split(cur)
    if base.lower().startswith("lightflow_state_"):
      return True
    if not parent or parent == cur:
      return False
    cur = parent


def resolve_protected_path(
    raw_path: str,
    *,
    base_dir: str,
    forbidden_roots: Sequence[str] = (),
    _normalized_forbidden_roots: Optional[Sequence[str]] = None,
) -> str:
  """Resolves a declared `protected_paths` entry and validates safety."""
  if not isinstance(raw_path, str) or not raw_path.strip():
    raise EngineError("protected_paths entries must be non-empty strings.")
  if "\x00" in raw_path:
    raise EngineError(
        f"protected_paths entry {raw_path!r} contains an invalid NUL byte."
    )
  expanded = os.path.expanduser(raw_path.strip())
  abs_path = (
      os.path.abspath(expanded)
      if os.path.isabs(expanded)
      else os.path.abspath(os.path.join(base_dir, expanded))
  )
  if os.path.dirname(abs_path) == abs_path:
    raise EngineError(
        f"Refusing to hash filesystem root '{raw_path}' in protected_paths."
    )
  real_path = os.path.realpath(abs_path)
  if os.path.dirname(real_path) == real_path:
    raise EngineError(
        f"Refusing to hash filesystem root '{raw_path}' in protected_paths."
    )
  if _has_lightflow_state_component(abs_path) or _has_lightflow_state_component(
      real_path
  ):
    raise EngineError(
        f"Protected path '{_safe_err_text(raw_path)}' overlaps Lightflow's own"
        " state directory or dispatch directory, which changes during"
        " execution."
    )
  norm_roots = (
      _normalized_forbidden_roots
      if _normalized_forbidden_roots is not None
      else _normalize_roots(forbidden_roots)
  )
  if norm_roots:
    parent_dir = os.path.dirname(abs_path)
    real_path_norm = os.path.normcase(real_path)
    real_parent_norm = (
        os.path.normcase(os.path.realpath(parent_dir))
        if parent_dir != abs_path
        else real_path_norm
    )
    for norm_root in norm_roots:
      if (
          _is_within_real_root(real_path_norm, norm_root)
          or _is_within_real_root(norm_root, real_path_norm)
          or (
              parent_dir != abs_path
              and _is_within_real_root(real_parent_norm, norm_root)
          )
      ):
        raise EngineError(
            f"Protected path '{_safe_err_text(raw_path)}' overlaps Lightflow's"
            " own state directory or dispatch directory, which changes during"
            " execution."
        )
  return abs_path


def _encode_path_record(text: str) -> bytes:
  """Encodes a filesystem path record without failing on non-UTF-8 bytes."""
  return text.encode("utf-8", errors="surrogateescape")


def _consume_entry_budget(budget: list[int], raw_path: str) -> None:
  """Decrements the protected-entry counter and fails if the cap is exceeded."""
  budget[0] -= 1
  if budget[0] < 0:
    raise EngineError(
        f"protected_paths '{_safe_err_text(raw_path)}' exceeded maximum of"
        f" {_MAX_PROTECTED_FILES} total protected_paths entries."
    )


def _hash_dir_tree(
    abs_path: str,
    raw_path: str,
    *,
    budget: list[int],
) -> str:
  """Computes a deterministic SHA-256 hex digest of a directory tree."""
  tree_hash = hashlib.sha256()
  limit_label = (
      f"{_MAX_PROTECTED_TOTAL_BYTES // (1024 * 1024)} MiB total protected_paths"
  )

  def _walk_dir(cur_dir: str, rel_root: str) -> None:
    tree_hash.update(_encode_path_record(f"D:{rel_root}\0"))
    try:
      with os.scandir(cur_dir) as it:
        entries = sorted(it, key=lambda e: e.name)
    except OSError as err:
      raise EngineError(
          f"Cannot traverse protected directory '{_safe_err_text(raw_path)}':"
          f" {_safe_err_text(err)}"
      ) from err
    subdirs: list[tuple[str, str]] = []
    for entry in entries:
      name = entry.name
      epath = entry.path
      rel_entry = name if rel_root == "." else f"{rel_root}/{name}"
      try:
        st = os.lstat(epath)
      except OSError as e:
        raise EngineError(
            f"Cannot stat protected entry '{_safe_err_text(epath)}':"
            f" {_safe_err_text(e)}"
        ) from e
      mode = st.st_mode
      if stat.S_ISLNK(mode):
        _consume_entry_budget(budget, raw_path)
        try:
          target = os.readlink(epath)
        except OSError as e:
          raise EngineError(
              f"Cannot read protected symlink '{_safe_err_text(epath)}':"
              f" {_safe_err_text(e)}"
          ) from e
        tree_hash.update(_encode_path_record(f"L:{rel_entry}\0{target}\0"))
      elif stat.S_ISDIR(mode):
        if name == "__pycache__":
          continue
        _consume_entry_budget(budget, raw_path)
        subdirs.append((epath, rel_entry))
      elif stat.S_ISREG(mode):
        if name.endswith(".pyc"):
          continue
        _consume_entry_budget(budget, raw_path)
        try:
          fhex, nbytes = hash_file_sha256(
              epath, max_bytes=budget[1], limit_label=limit_label
          )
        except OSError as e:
          raise EngineError(
              f"Cannot read protected file '{_safe_err_text(epath)}':"
              f" {_safe_err_text(e)}"
          ) from e
        budget[1] -= nbytes
        tree_hash.update(_encode_path_record(f"F:{rel_entry}:{fhex}\0"))
      else:
        _consume_entry_budget(budget, raw_path)
        tree_hash.update(
            _encode_path_record(f"S:{rel_entry}:{stat.S_IFMT(mode)}\0")
        )
    for sub_path, sub_rel in subdirs:
      _walk_dir(sub_path, sub_rel)

  _walk_dir(abs_path, ".")
  return tree_hash.hexdigest()


def _snapshot_single_path(
    raw_path: str,
    abs_path: str,
    *,
    budget: list[int],
) -> str:
  """Computes a deterministic fingerprint string for `abs_path`.

  Args:
    raw_path: Original declared path string (for error messages).
    abs_path: Resolved absolute path to inspect.
    budget: Mutable two-element `[remaining_files, remaining_bytes]` counter.

  Returns:
    Deterministic digest string encoding kind and content.
  """
  try:
    st = os.lstat(abs_path)
  except (FileNotFoundError, NotADirectoryError):
    return "missing"
  except OSError as e:
    raise EngineError(
        f"Cannot stat protected path '{_safe_err_text(raw_path)}':"
        f" {_safe_err_text(e)}"
    ) from e

  mode = st.st_mode
  if stat.S_ISLNK(mode):
    try:
      link_target = os.readlink(abs_path)
    except OSError as e:
      raise EngineError(
          f"Cannot read protected symlink '{_safe_err_text(raw_path)}':"
          f" {_safe_err_text(e)}"
      ) from e
    try:
      target_st = os.stat(abs_path)
    except (FileNotFoundError, NotADirectoryError):
      target_digest = "broken"
    except OSError as e:
      if e.errno == errno.ELOOP:
        target_digest = "broken"
      else:
        raise EngineError(
            "Cannot stat protected symlink target"
            f" '{_safe_err_text(raw_path)}': {_safe_err_text(e)}"
        ) from e
    else:
      if stat.S_ISREG(target_st.st_mode):
        _consume_entry_budget(budget, raw_path)
        try:
          hex_digest, nbytes = hash_file_sha256(
              abs_path,
              max_bytes=budget[1],
              limit_label=(
                  f"{_MAX_PROTECTED_TOTAL_BYTES // (1024 * 1024)} MiB total"
                  " protected_paths"
              ),
          )
        except OSError as e:
          raise EngineError(
              "Cannot read protected symlink target"
              f" '{_safe_err_text(raw_path)}': {_safe_err_text(e)}"
          ) from e
        budget[1] -= nbytes
        target_digest = f"file:{hex_digest}"
      elif stat.S_ISDIR(target_st.st_mode):
        target_digest = "dir:" + _hash_dir_tree(
            os.path.realpath(abs_path), raw_path, budget=budget
        )
      else:
        target_digest = f"special:{stat.S_IFMT(target_st.st_mode)}"
    return f"symlink:{_safe_err_text(link_target)}|{target_digest}"

  if stat.S_ISREG(mode):
    _consume_entry_budget(budget, raw_path)
    try:
      hex_digest, nbytes = hash_file_sha256(
          abs_path,
          max_bytes=budget[1],
          limit_label=(
              f"{_MAX_PROTECTED_TOTAL_BYTES // (1024 * 1024)} MiB total"
              " protected_paths"
          ),
      )
    except OSError as e:
      raise EngineError(
          f"Cannot read protected file '{_safe_err_text(raw_path)}':"
          f" {_safe_err_text(e)}"
      ) from e
    budget[1] -= nbytes
    return f"file:{hex_digest}"

  if stat.S_ISDIR(mode):
    return f"dir:{_hash_dir_tree(abs_path, raw_path, budget=budget)}"

  return f"special:{stat.S_IFMT(mode)}"


def snapshot_protected_paths(
    paths: Sequence[str],
    *,
    base_dir: str,
    forbidden_roots: Sequence[str] = (),
) -> dict[str, str]:
  """Computes a fingerprint map `{declared_path: digest}` for `paths`."""
  budget = [_MAX_PROTECTED_FILES, _MAX_PROTECTED_TOTAL_BYTES]
  norm_roots = _normalize_roots(forbidden_roots)
  seen: set[str] = set()
  snapshot: dict[str, str] = {}
  for raw_path in paths:
    key = raw_path.strip() if isinstance(raw_path, str) else str(raw_path)
    if key in seen:
      continue
    seen.add(key)
    abs_path = resolve_protected_path(
        raw_path,
        base_dir=base_dir,
        _normalized_forbidden_roots=norm_roots,
    )
    snapshot[key] = _snapshot_single_path(key, abs_path, budget=budget)
  return snapshot


def diff_protected_snapshots(
    before: dict[str, str], after: dict[str, str]
) -> list[str]:
  """Returns human-readable descriptions of every changed protected path."""
  changes: list[str] = []
  for key in sorted(set(before.keys()) | set(after.keys())):
    old = before.get(key, "missing")
    new = after.get(key, "missing")
    if old == new:
      continue
    if old == "missing":
      changes.append(f"'{key}' was created")
    elif new == "missing":
      changes.append(f"'{key}' was deleted")
    else:
      changes.append(f"'{key}' was modified")
  return changes


def serialize_protected_snapshot(snapshot: dict[str, str]) -> str:
  """Serializes a protected-path digest map as canonical JSON."""
  return json.dumps(snapshot, sort_keys=True, separators=(",", ":"))


def deserialize_protected_snapshot(raw: str) -> dict[str, str]:
  """Deserializes a persisted protected-path digest map."""
  if not isinstance(raw, str) or not raw.strip():
    raise EngineError(
        "Corrupt protected_path_snapshots entry: baseline is empty."
    )
  try:
    parsed = json.loads(raw)
  except (json.JSONDecodeError, TypeError, ValueError) as e:
    raise EngineError(f"Corrupt protected_path_snapshots entry: {e}") from e
  if not isinstance(parsed, dict) or not parsed:
    raise EngineError(
        "Corrupt protected_path_snapshots entry: expected a non-empty JSON"
        " object."
    )
  out: dict[str, str] = {}
  for k, v in parsed.items():
    if not isinstance(k, str) or not isinstance(v, str) or not k or not v:
      raise EngineError(
          "Corrupt protected_path_snapshots entry: keys and digests must be"
          " non-empty strings."
      )
    out[k] = v
  return out


def _prefer_py_source(path: Optional[str]) -> Optional[str]:
  """Prefers the `.py` source sibling when `path` points to a `.pyc` file."""
  if not path:
    return None
  if path.endswith(".pyc") and os.path.isfile(path[:-1]):
    return path[:-1]
  return path if os.path.isfile(path) else None


def _lookup_module_in_root(root: str, parts: Sequence[str]) -> Optional[str]:
  """Checks `root` for `<parts>/__init__.py` or `<parts>.py` without importing."""
  if not root or not parts:
    return None
  for candidate in (
      os.path.join(root, *parts, "__init__.py"),
      os.path.join(root, *parts) + ".py",
  ):
    if os.path.isfile(candidate):
      return candidate
  return None


def resolve_action_module_file(
    module_path: str,
    *,
    manifest_path: Optional[str] = None,
    allow_manifest_roots: bool = True,
    allow_sys_modules: bool = True,
) -> Optional[str]:
  """Locates the on-disk file for `module_path` without executing any imports."""
  if not module_path:
    return None
  parts = module_path.split(".")
  if any(not p.isidentifier() for p in parts):
    return None
  search_roots: list[str] = []
  seen_roots: set[str] = set()

  def _add_root(root_dir: str) -> None:
    if not root_dir:
      return
    try:
      norm = os.path.abspath(root_dir)
    except OSError:
      return
    if norm not in seen_roots and os.path.isdir(norm):
      seen_roots.add(norm)
      search_roots.append(norm)

  if manifest_path and allow_manifest_roots:
    try:
      abs_manifest = os.path.abspath(manifest_path)
    except OSError:
      abs_manifest = ""
    if abs_manifest:
      manifest_dir = (
          abs_manifest
          if os.path.isdir(abs_manifest)
          else os.path.dirname(abs_manifest)
      )
      _add_root(manifest_dir)
      pkg_root = manifest_dir
      while os.path.isfile(os.path.join(pkg_root, "__init__.py")):
        parent = os.path.dirname(pkg_root)
        if not parent or parent == pkg_root:
          break
        pkg_root = parent
      if pkg_root != manifest_dir:
        _add_root(pkg_root)
      # PEP 420 namespace packages lack `__init__.py`: if any enclosing
      # directory along `manifest_dir` matches `parts[0]`, include its parent
      # deterministically regardless of CWD.
      if len(parts) > 1:
        cur = manifest_dir
        while True:
          base = os.path.basename(cur)
          parent = os.path.dirname(cur)
          if not base or not parent or parent == cur:
            break
          if base == parts[0]:
            _add_root(parent)
          cur = parent

  for root in search_roots:
    found_local = _lookup_module_in_root(root, parts)
    if found_local:
      return found_local

  if allow_sys_modules:
    mod = sys.modules.get(module_path)
    if mod is not None:
      try:
        src = inspect.getsourcefile(mod)
      except (TypeError, OSError, ValueError):
        src = None
      found = _prefer_py_source(src) or _prefer_py_source(
          getattr(mod, "__file__", None)
      )
      if found:
        return found

  if allow_manifest_roots:
    try:
      cwd_norm = os.path.abspath(os.getcwd())
    except OSError:
      cwd_norm = ""
    if cwd_norm and cwd_norm not in seen_roots and os.path.isdir(cwd_norm):
      seen_roots.add(cwd_norm)
      found_cwd = _lookup_module_in_root(cwd_norm, parts)
      if found_cwd:
        return found_cwd

  for entry in sys.path:
    try:
      norm = os.path.abspath(entry) if entry else os.getcwd()
    except OSError:
      continue
    if norm in seen_roots or not os.path.isdir(norm):
      continue
    seen_roots.add(norm)
    found_sys = _lookup_module_in_root(norm, parts)
    if found_sys:
      return found_sys
    if (
        len(parts) > 1
        and parts[0] in _STRIPPABLE_SYS_PATH_ROOT_PREFIXES
        and os.path.basename(norm) == parts[0]
    ):
      found_stripped = _lookup_module_in_root(norm, parts[1:])
      if found_stripped:
        return found_stripped
  return None


def compute_program_digests(
    manifest_path: Optional[str],
    action_imports: dict[str, str],
    *,
    import_validator: Optional[Callable[[str, str], Any]] = None,
    allow_manifest_roots: bool = True,
    skip_keys: Collection[str] = (),
    allow_sys_modules: bool = True,
) -> dict[str, str]:
  """Computes SHA-256 digests of the workflow manifest and action modules."""
  skip_set = set(skip_keys) if skip_keys else None
  digests: dict[str, str] = {}
  if (
      (skip_set is None or "manifest" not in skip_set)
      and manifest_path
      and os.path.isfile(manifest_path)
  ):
    try:
      hex_digest, _ = hash_file_sha256(
          manifest_path, max_bytes=_MAX_PROGRAM_FILE_BYTES
      )
      digests["manifest"] = f"sha256:{hex_digest}"
    except (OSError, EngineError):
      pass
  valid_modules: set[str] = set()
  for action_id, imp in sorted(action_imports.items()):
    if not isinstance(imp, str) or "." not in imp:
      continue
    if import_validator is not None:
      try:
        import_validator(action_id, imp)
      except Exception:  # pylint: disable=broad-exception-caught
        continue
    valid_modules.add(imp.rsplit(".", 1)[0])
  for mod_path in sorted(valid_modules):
    mod_key = f"module:{mod_path}"
    if skip_set is not None and mod_key in skip_set:
      continue
    mod_file = resolve_action_module_file(
        mod_path,
        manifest_path=manifest_path,
        allow_manifest_roots=allow_manifest_roots,
        allow_sys_modules=allow_sys_modules,
    )
    if mod_file:
      try:
        hex_digest, _ = hash_file_sha256(
            mod_file, max_bytes=_MAX_PROGRAM_FILE_BYTES
        )
        digests[mod_key] = f"sha256:{hex_digest}"
      except (OSError, EngineError):
        pass
  return digests


def diff_program_digests(
    recorded: dict[str, str], current: dict[str, str]
) -> list[tuple[str, str, str]]:
  """Returns `(key, recorded_digest, current_digest)` for changed entries."""
  changes: list[tuple[str, str, str]] = []
  for key in sorted(set(recorded.keys()) | set(current.keys())):
    old = recorded.get(key, "")
    new = current.get(key, "")
    if old != new:
      changes.append((key, old, new))
  return changes


def _short_digest(digest: str) -> str:
  """Formats `sha256:<hex>` as an 8-character prefix for log readability."""
  if not digest:
    return "absent"
  if digest.startswith("sha256:"):
    return digest[len("sha256:") : len("sha256:") + 8]
  return digest[:8]


def format_program_drift_summary(
    changes: Sequence[tuple[str, str, str]],
) -> str:
  """Formats compact drift details for console warnings and audit stamps."""
  parts = [
      f"{key} ({_short_digest(old)} -> {_short_digest(new)})"
      for key, old, new in changes
  ]
  return ", ".join(parts)
