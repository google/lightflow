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

"""Payload, redaction, provenance, and Passport serialization helpers."""

from __future__ import annotations

# pylint: disable=g-long-ternary

import copy
import json
import re
import shlex
from typing import Any, Collection, Optional, Sequence, Union

# pylint: disable=g-import-not-at-top,g-bad-import-order
try:
  from . import cel_lite
  from . import schema
except ImportError:
  from lightflow import cel_lite  # pyrefly: ignore[missing-import]
  from lightflow import schema  # pyrefly: ignore[missing-import]
# pylint: enable=g-import-not-at-top,g-bad-import-order


def _quote_cli_arg(value: str) -> str:
  """Shell-quotes a CLI flag value while preserving dry-run placeholders."""
  if value == "<log_id>":
    return value
  return shlex.quote(value)


def get_timestamp() -> schema.TimestampValue:
  """Returns the current UTC timestamp as a TimestampValue."""
  ts = schema.TimestampValue()
  ts.GetCurrentTime()
  return ts


# ------------------- STAGE OUTPUT ATTRIBUTION -------------------

STAGE_OUTPUTS_KEY = cel_lite.STAGE_OUTPUTS_KEY

# Message of the FAILED stamp a trigger rule assigns, without running the
# stage, when an upstream dependency failed. `status` matches it to report the
# stage as blocked rather than as a failure needing a fix.
UPSTREAM_FAILED_MESSAGE = "Failed: Upstream dependency failed."

# Substring of the FAILED stamp a polling stage writes when it gives up
# waiting (timeout or max_attempts). Nothing is broken in that case: the run
# is parked until an external condition is met, and `status`/`resume` treat
# it as WAITING rather than as a failure to fix.
POLL_YIELD_MARKER = "Yielding control back to operator/agent"

REDACTED = "<redacted>"


def extract_secret_values(
    payload_dict: dict[str, Any],
    secret_keys: Collection[str],
    *,
    exempt_outputs_stage_names: bool = True,
) -> list[str]:
  """Returns non-empty string values held under `secret_keys`, longest first."""
  secrets = set(secret_keys)
  if not secrets or not isinstance(payload_dict, dict):
    return []
  found: set[str] = set()
  seen: set[tuple[int, bool]] = set()

  def _add_if_nonempty(text: Any) -> None:
    if isinstance(text, str) and text:
      found.add(text)

  def collect(
      value: Any, under_secret: bool = False, is_root: bool = False
  ) -> None:
    if isinstance(value, (dict, list, tuple, set, frozenset)):
      state_key = (id(value), under_secret)
      if state_key in seen:
        return
      seen.add(state_key)
    if isinstance(value, dict):
      for k, v in value.items():
        if is_root and k == STAGE_OUTPUTS_KEY and isinstance(v, dict):
          for stage_val in v.values():
            collect(stage_val, under_secret)
        else:
          collect(v, under_secret or (k in secrets))
    elif isinstance(value, (list, tuple, set, frozenset)):
      for item in value:
        collect(item, under_secret)
    elif under_secret:
      if isinstance(value, str):
        _add_if_nonempty(value)
        _add_if_nonempty(repr(value)[1:-1])
        _add_if_nonempty(json.dumps(value)[1:-1])
        _add_if_nonempty(json.dumps(value, ensure_ascii=False)[1:-1])
      elif isinstance(value, (bytes, bytearray)):
        _add_if_nonempty(value.decode("utf-8", errors="ignore"))
        _add_if_nonempty(str(value))
        _add_if_nonempty(repr(value))
      elif not isinstance(value, (type(None), bool, int, float)):
        for fn in (str, repr):
          try:
            _add_if_nonempty(fn(value))
          except Exception:  # pylint: disable=broad-exception-caught
            pass

  collect(payload_dict, is_root=exempt_outputs_stage_names)
  return sorted(found, key=len, reverse=True)


def _compile_secret_pattern(
    secret_vals: list[str],
) -> Optional[re.Pattern[str]]:
  """Compiles a single-pass regex matching any value in `secret_vals`."""
  if not secret_vals:
    return None
  return re.compile("|".join(re.escape(s) for s in secret_vals))


def _scrub_secrets(text: str, secret_vals: list[str]) -> str:
  """Single-pass replacement of `secret_vals` in `text`."""
  pattern = _compile_secret_pattern(secret_vals) if text else None
  if pattern is None:
    return text
  return pattern.sub(lambda _: REDACTED, text)


def redact_text(
    text: str,
    payload_dict: dict[str, Any],
    secret_keys: Collection[str],
) -> str:
  """Replaces any secret value from `payload_dict` in `text`."""
  vals = extract_secret_values(payload_dict, secret_keys)
  return _scrub_secrets(text, vals)


def redact_text_multi(
    text: str,
    payload_dicts: Sequence[dict[str, Any]],
    secret_keys: Collection[str],
    *,
    stage_outputs: Sequence[dict[str, Any]] = (),
    extra_secret_values: Collection[str] = (),
) -> str:
  """Replaces secret values across root payloads and raw stage outputs."""
  if not text or (not secret_keys and not extra_secret_values):
    return text
  merged: set[str] = {
      v for v in extra_secret_values if isinstance(v, str) and v
  }
  if secret_keys:
    for payload_dict in payload_dicts:
      if isinstance(payload_dict, dict):
        merged.update(
            extract_secret_values(
                payload_dict, secret_keys, exempt_outputs_stage_names=True
            )
        )
    for stage_out in stage_outputs:
      if isinstance(stage_out, dict):
        merged.update(
            extract_secret_values(
                stage_out, secret_keys, exempt_outputs_stage_names=False
            )
        )
  if not merged:
    return text
  return _scrub_secrets(text, sorted(merged, key=len, reverse=True))


def redact_payload(
    payload_dict: dict[str, Any],
    secret_keys: Collection[str],
    *,
    exempt_outputs_stage_names: bool = True,
    extra_payloads: Sequence[dict[str, Any]] = (),
    extra_secret_values: Collection[str] = (),
) -> dict[str, Any]:
  """Returns a copy with every value under a secret key replaced.

  Keys match at any depth, so the `outputs.<stage>.<key>` mirror of a stage
  result is covered as well as the top level. String values held under those
  keys are also scrubbed from any other string in the payload.

  Args:
    payload_dict: The payload as a plain dict.
    secret_keys: Key names whose values must not be shown.
    exempt_outputs_stage_names: When True (root Passport payload), keys directly
      under top-level `outputs` are treated as stage names rather than secrets.
      Pass False when redacting raw stage output dicts.
    extra_payloads: Additional root payload dicts whose secret values should
      also be scrubbed from string fields in `payload_dict`.
    extra_secret_values: Pre-extracted secret strings to scrub in addition to
      values found in `payload_dict` and `extra_payloads`.

  Returns:
    `payload_dict` itself when there are no secret keys, else a redacted copy.
  """
  secrets = set(secret_keys)
  if not secrets and not extra_secret_values:
    return payload_dict
  merged_vals: set[str] = {
      v for v in extra_secret_values if isinstance(v, str) and v
  }
  if secrets:
    merged_vals.update(
        extract_secret_values(
            payload_dict,
            secrets,
            exempt_outputs_stage_names=exempt_outputs_stage_names,
        )
    )
    for extra in extra_payloads:
      if isinstance(extra, dict):
        merged_vals.update(
            extract_secret_values(
                extra, secrets, exempt_outputs_stage_names=True
            )
        )
  secret_vals = sorted(merged_vals, key=len, reverse=True)
  pattern = _compile_secret_pattern(secret_vals) if secret_vals else None

  def walk(value: Any, is_root: bool = False) -> Any:
    if isinstance(value, dict):
      out = {}
      for k, v in value.items():
        if is_root and k == STAGE_OUTPUTS_KEY and isinstance(v, dict):
          out[k] = {
              stage_name: walk(stage_val) for stage_name, stage_val in v.items()
          }
        elif k in secrets:
          out[k] = REDACTED
        else:
          new_k = (
              pattern.sub(lambda _: REDACTED, k)
              if pattern is not None and isinstance(k, str)
              else k
          )
          out[new_k] = walk(v)
      return out
    if isinstance(value, list):
      return [walk(v) for v in value]
    if isinstance(value, tuple):
      return tuple(walk(v) for v in value)
    if isinstance(value, str) and pattern is not None:
      return pattern.sub(lambda _: REDACTED, value)
    return value

  return walk(payload_dict, is_root=exempt_outputs_stage_names)


def scrub_non_secret_payload_strings(
    payload_dict: dict[str, Any],
    secret_keys: Collection[str],
    secret_values: Collection[str],
) -> None:
  """Scrubs `secret_values` from non-secret string fields in `payload_dict` in place.

  Used when a secret key is rotated, overwritten, or cleared so the displaced
  secret value cannot remain in plaintext inside unrelated payload strings or
  `payload.outputs.<stage>` entries while active `secret_keys` values remain
  untouched for downstream stages.

  Args:
    payload_dict: Mutable payload dictionary to scrub in place.
    secret_keys: Declared secret key names whose live values are kept intact.
    secret_values: Displaced secret strings to replace with `<redacted>`.
  """
  vals = sorted(
      {v for v in secret_values if isinstance(v, str) and v},
      key=len,
      reverse=True,
  )
  if not vals:
    return
  pattern = _compile_secret_pattern(vals)
  if pattern is None:
    return
  secrets = set(secret_keys)

  def _scrub_val(value: Any, *, is_root: bool = False) -> Any:
    if isinstance(value, dict):
      for k, v in list(value.items()):
        if is_root and k == STAGE_OUTPUTS_KEY and isinstance(v, dict):
          for stage_val in v.values():
            _scrub_val(stage_val, is_root=False)
        elif k in secrets:
          continue
        else:
          new_v = _scrub_val(v, is_root=False)
          new_k = (
              pattern.sub(lambda _: REDACTED, k) if isinstance(k, str) else k
          )
          if new_k != k:
            del value[k]
            value[new_k] = new_v
          elif new_v is not v:
            value[k] = new_v
      return value
    if isinstance(value, list):
      for idx, item in enumerate(value):
        new_item = _scrub_val(item, is_root=False)
        if new_item is not item:
          value[idx] = new_item
      return value
    if isinstance(value, str):
      return pattern.sub(lambda _: REDACTED, value)
    return value

  _scrub_val(payload_dict, is_root=True)


def add_stamp(
    passport: schema.Passport,
    stage_name: str,
    status: schema.StampStatus,
    message: str = "",
    *,
    reason: Optional[schema.Stamp.Reason] = None,
) -> schema.Stamp:
  """Appends a timestamped stamp to the passport and returns it."""
  stamp = passport.stamps.add()
  stamp.stage_name = stage_name
  stamp.status = status
  stamp.timestamp.CopyFrom(get_timestamp())
  stamp.message = message
  if reason is not None:
    stamp.reason = reason
  return stamp


# Short names for the stamp statuses, so a stamp site reads on one line.
_PENDING = schema.StampStatus.PENDING
_COMPLETED = schema.StampStatus.COMPLETED
_SKIPPED = schema.StampStatus.SKIPPED
_FAILED = schema.StampStatus.FAILED
_PAUSED = schema.StampStatus.PAUSED


class TrackedPayload(dict):
  """A dict passed to Python actions that tracks explicitly written keys.

  Actions commonly mutate and return the input payload whole
  (`payload["x"] = 1; return payload, msg`). Tracking top-level assignments
  lets `merge_stage_payload` record only the keys a stage actually wrote or
  mutated under `payload.outputs.<stage>`, preventing large untouched blobs
  from being duplicated into every stage's output mirror while still recording
  keys explicitly written with the same value they already held.
  """

  def __init__(self, *args: Any, **kwargs: Any):
    super().__init__(*args, **kwargs)
    self._touched_keys: set[str] = set()

  @property
  def touched_keys(self) -> frozenset[str]:
    """Top-level keys explicitly assigned on this payload since creation."""
    return frozenset(self._touched_keys)

  def __setitem__(self, key: Any, value: Any) -> None:
    self._touched_keys.add(key)
    super().__setitem__(key, value)

  def setdefault(self, key: Any, default: Any = None) -> Any:
    if key not in self:
      self._touched_keys.add(key)
    return super().setdefault(key, default)

  def update(self, *args: Any, **kwargs: Any) -> None:
    other = dict(*args, **kwargs)
    self._touched_keys.update(other.keys())
    super().update(other)

  def __ior__(self, other: Any) -> "TrackedPayload":
    other_dict = dict(other)
    self._touched_keys.update(other_dict.keys())
    return super().__ior__(other_dict)

  def __or__(self, other: Any) -> "TrackedPayload":
    if not isinstance(other, dict):
      return NotImplemented
    merged = self.copy()
    merged.update(other)
    return merged

  def __ror__(self, other: Any) -> "TrackedPayload":
    if not isinstance(other, dict):
      return NotImplemented
    merged = TrackedPayload(other)
    super(TrackedPayload, merged).update(self)
    merged._touched_keys = set(self._touched_keys) | (  # pylint: disable=protected-access
        set(other.keys()) - set(self.keys())
    )
    return merged

  def copy(self) -> "TrackedPayload":
    copied = TrackedPayload(super().copy())
    copied._touched_keys = set(self._touched_keys)  # pylint: disable=protected-access
    return copied

  def __copy__(self) -> "TrackedPayload":
    return self.copy()

  def __deepcopy__(self, memo: dict[int, Any]) -> "TrackedPayload":
    copied = TrackedPayload()
    memo[id(self)] = copied
    for k, v in self.items():
      super(TrackedPayload, copied).__setitem__(
          copy.deepcopy(k, memo), copy.deepcopy(v, memo)
      )
    copied._touched_keys = set(self._touched_keys)  # pylint: disable=protected-access
    return copied


def record_stage_outputs(
    payload_dict: dict[str, Any],
    stage_name: str,
    stage_output: dict[str, Any],
    *,
    replace: bool = False,
) -> None:
  """Records a stage's action result under `payload.outputs.<stage_name>`."""
  outputs = payload_dict.get(STAGE_OUTPUTS_KEY)
  if not isinstance(outputs, dict):
    outputs = {}

  snapshot = {
      key: copy.deepcopy(value)
      for key, value in stage_output.items()
      if key != STAGE_OUTPUTS_KEY
  }

  if replace:
    outputs[stage_name] = snapshot
  else:
    existing = outputs.get(stage_name)
    merged = dict(existing) if isinstance(existing, dict) else {}
    merged.update(snapshot)
    outputs[stage_name] = merged
  payload_dict[STAGE_OUTPUTS_KEY] = outputs


def filter_outputs_for_stage(
    payload_dict: dict[str, Any],
    allowed_stages: Collection[str],
) -> dict[str, Any]:
  """Returns a shallow copy of `payload_dict` with `outputs` scoped to `allowed_stages`."""
  outputs = payload_dict.get(STAGE_OUTPUTS_KEY)
  if not isinstance(outputs, dict):
    return dict(payload_dict)
  allowed = set(allowed_stages)
  filtered = dict(payload_dict)
  filtered[STAGE_OUTPUTS_KEY] = {
      stage: recorded for stage, recorded in outputs.items() if stage in allowed
  }
  return filtered


def json_values_equal(a: Any, b: Any) -> bool:
  """JSON-aware equality distinguishing `bool` from `int`/`float` recursively."""
  if isinstance(a, bool) or isinstance(b, bool):
    return isinstance(a, bool) and isinstance(b, bool) and a == b
  if isinstance(a, dict) and isinstance(b, dict):
    return a.keys() == b.keys() and all(
        json_values_equal(a[k], b[k]) for k in a
    )
  if isinstance(a, (list, tuple)) and isinstance(b, (list, tuple)):
    return len(a) == len(b) and all(
        json_values_equal(x, y) for x, y in zip(a, b)
    )
  try:
    return bool(a == b)
  except Exception:  # pylint: disable=broad-exception-caught
    return False


def extract_effective_output(
    stage_output: dict[str, Any],
    reference: dict[str, Any],
) -> dict[str, Any]:
  """Returns keys written or modified by a stage (excluding `outputs`).

  Diffs `TrackedPayload` against `reference` (typically the pre-stage snapshot)
  so concurrent sibling writes are never treated as local edits.

  Args:
    stage_output: Dict (or `TrackedPayload`) returned by a stage action.
    reference: Baseline payload snapshot used to detect local mutations.

  Returns:
    Dict of top-level keys written or modified by the stage.
  """
  if isinstance(stage_output, TrackedPayload):
    touched = stage_output.touched_keys
    return {
        key: value
        for key, value in stage_output.items()
        if key != STAGE_OUTPUTS_KEY
        and (
            key in touched
            or key not in reference
            or not json_values_equal(reference[key], value)
        )
    }
  return {
      key: value
      for key, value in stage_output.items()
      if key != STAGE_OUTPUTS_KEY
  }


def merge_stage_payload(
    payload_dict: dict[str, Any],
    stage_name: str,
    stage_output: dict[str, Any],
    *,
    exclude_stages: Collection[str] = (),
) -> list[tuple[str, str]]:
  """Merges stage output into the payload and records it under `outputs`.

  Every key written or changed by `stage_output` (except the reserved
  `outputs`) is written to the top level of the payload *and* mirrored under
  `payload.outputs.<stage_name>`. When `stage_output` is a `TrackedPayload`
  (an action mutated and returned the full input payload), untouched
  pass-through keys are omitted from `payload.outputs.<stage_name>` to avoid
  duplicating upstream blobs across every stage. The top level is
  last-writer-wins, so a later stage returning the same key as an earlier one
  silently changes what `payload.<key>` means for everything downstream. Such
  overwrites are detected here and returned so callers can surface them.

  Args:
    payload_dict: The live payload, mutated in place.
    stage_name: The stage whose output is being merged.
    stage_output: The dict returned by the stage's action.
    exclude_stages: Outputs-only stages (such as `subagent_action`) that never
      mirror into top-level `payload` and must be ignored for ownership.

  Returns:
    A list of `(key, previous_owner)` pairs for every top-level key whose
    value this merge changed, where `previous_owner` is the stage that last
    produced the prior value or `"initial payload"` if no stage did.
  """
  effective_output = extract_effective_output(stage_output, payload_dict)
  collisions: list[tuple[str, str]] = []
  for key, value in effective_output.items():
    if key in payload_dict and not json_values_equal(payload_dict[key], value):
      previous_owner = _top_level_key_owner(
          payload_dict,
          key,
          prefer=stage_name,
          exclude_stages=exclude_stages,
      )
      # A stage replacing a value it wrote itself (poll ticks, retries,
      # rollbacks) is progress, not a collision.
      if previous_owner != stage_name:
        collisions.append((key, previous_owner))
    payload_dict[key] = value
  record_stage_outputs(payload_dict, stage_name, effective_output)
  return collisions


def _top_level_key_owner(
    payload_dict: dict[str, Any],
    key: str,
    *,
    prefer: str = "",
    stage_order: Optional[Sequence[str]] = None,
    exclude_stages: Collection[str] = (),
) -> str:
  """Names the last stage whose recorded output matches top-level `key` value.

  Args:
    payload_dict: The payload to inspect.
    key: The top-level key whose current value should be attributed.
    prefer: A stage to check first, so that a stage re-writing its own value is
      attributed to itself even if another stage happened to emit the same value
      earlier.
    stage_order: Optional stage execution order; when given, breaks ties by
      latest stage in `stage_order`.
    exclude_stages: Outputs-only stages that never write top-level keys.

  Returns:
    The owning stage name, or `"initial payload"` if `key` is absent or no
    recorded stage output matches the current value (i.e. it came from
    `--payload` or a legacy run).
  """
  if key not in payload_dict:
    return "initial payload"
  outputs = payload_dict.get(STAGE_OUTPUTS_KEY)
  if not isinstance(outputs, dict):
    return "initial payload"
  excluded = set(exclude_stages)
  current = payload_dict[key]
  if stage_order is not None:
    rank = {name: idx for idx, name in enumerate(stage_order)}
    candidates = sorted(
        outputs.items(),
        key=lambda item: rank.get(str(item[0]), -1),
        reverse=True,
    )
  else:
    candidates = list(reversed(list(outputs.items())))
  if prefer and prefer in outputs and prefer not in excluded:
    candidates.sort(key=lambda item: item[0] != prefer)
  for owner, recorded in candidates:
    if owner in excluded:
      continue
    if (
        isinstance(recorded, dict)
        and key in recorded
        and json_values_equal(recorded[key], current)
    ):
      return str(owner)
  return "initial payload"


def top_level_key_provenance(
    payload_dict: dict[str, Any],
    *,
    stage_order: Optional[Sequence[str]] = None,
    exclude_stages: Collection[str] = (),
) -> dict[str, tuple[str, list[str]]]:
  """Maps each top-level payload key to `(owner, other_stages_that_set_it)`.

  Used by `status --verbose` so a reader can tell which stage a top-level
  value came from, and which other stages also emitted that key (and were
  therefore overwritten, or will overwrite it if re-run).

  Args:
    payload_dict: The payload to inspect.
    stage_order: Optional stage execution order for deterministic attribution.
    exclude_stages: Outputs-only stages that never write top-level keys.

  Returns:
    A dict keyed by top-level payload key (excluding `outputs`).
  """
  outputs = payload_dict.get(STAGE_OUTPUTS_KEY)
  excluded = set(exclude_stages)
  provenance: dict[str, tuple[str, list[str]]] = {}
  for key in payload_dict:
    if key == STAGE_OUTPUTS_KEY:
      continue
    owner = _top_level_key_owner(
        payload_dict,
        key,
        stage_order=stage_order,
        exclude_stages=excluded,
    )
    others: list[str] = []
    if isinstance(outputs, dict):
      others = [
          str(stage)
          for stage, recorded in outputs.items()
          if stage != owner
          and stage not in excluded
          and isinstance(recorded, dict)
          and key in recorded
      ]
    provenance[key] = (owner, others)
  return provenance


def replace_sequential_stage_outputs(
    payload_dict: dict[str, Any],
    stage_name: str,
    stage_output: dict[str, Any],
    *,
    stage_order: Optional[Sequence[str]] = None,
    exclude_stages: Collection[str] = (),
) -> None:
  """Replaces `payload.outputs.<stage>` and prunes stale top-level mirrors.

  Sequential (`max_concurrency == 1`) helper: drops top-level keys that
  `stage_name`'s previous output owned (and that no later stage overwrote),
  so a re-opened gate's earlier `ticket`/`comment` or a failed stage's rollback
  keys cannot leak into the new run. Deep-copies values and strips the reserved
  `outputs` key.

  Args:
    payload_dict: Mutable payload dictionary to update in place.
    stage_name: Stage whose recorded outputs are being replaced.
    stage_output: Replacement output dictionary (empty dict clears outputs).
    stage_order: Optional stage execution order for deterministic ownership
      tie-breaking.
    exclude_stages: Outputs-only stages that never write top-level keys.
  """
  outputs = payload_dict.get(STAGE_OUTPUTS_KEY)
  if not isinstance(outputs, dict):
    outputs = {}
  sanitized = {
      key: copy.deepcopy(value)
      for key, value in stage_output.items()
      if key != STAGE_OUTPUTS_KEY
  }
  previous = outputs.get(stage_name)
  if isinstance(previous, dict) and previous:
    provenance = top_level_key_provenance(
        payload_dict, stage_order=stage_order, exclude_stages=exclude_stages
    )
    for key in previous:
      owner = provenance.get(key, ("", []))[0]
      if (
          owner == stage_name
          and key != "operator"
          and key in payload_dict
          and key not in sanitized
      ):
        payload_dict.pop(key)
  if sanitized:
    outputs[stage_name] = sanitized
  else:
    outputs.pop(stage_name, None)
  payload_dict[STAGE_OUTPUTS_KEY] = outputs


def is_poll_yield_stamp(
    stamp: Union[schema.Stamp, dict[str, Any]],
) -> bool:
  """Returns True when `stamp` (message or dict) represents a POLL_YIELD.

  Matches explicit `Reason.POLL_YIELD` and falls back to legacy message prose
  for passports written before `Reason` existed.

  Args:
    stamp: Passport Stamp dataclass or serialized stamp dictionary.

  Returns:
    Whether the stamp records a polling yield.
  """
  if isinstance(stamp, dict):
    if stamp.get("status") not in (_FAILED, "FAILED"):
      return False
    reason = stamp.get("reason")
    message = stamp.get("message") or ""
    stage_name = stamp.get("stage_name") or ""
  else:
    if stamp.status != _FAILED:
      return False
    reason = stamp.reason
    message = stamp.message or ""
    stage_name = stamp.stage_name
  if reason in (schema.Stamp.POLL_YIELD, "POLL_YIELD"):
    return True
  return (
      (not reason or reason == "REASON_UNSPECIFIED")
      and message.startswith(f"Stage '{stage_name}' polling")
      and POLL_YIELD_MARKER in message
  )


def _pending_stamp_has_reason(
    stamp: Union[schema.Stamp, dict[str, Any]],
    reason_enum: int,
    reason_name: str,
) -> bool:
  """Returns True when `stamp` is a PENDING stamp matching `reason_enum`."""
  if isinstance(stamp, dict):
    if stamp.get("status") not in (_PENDING, "PENDING"):
      return False
    reason = stamp.get("reason")
  else:
    if getattr(stamp, "status", None) != _PENDING:
      return False
    reason = getattr(stamp, "reason", None)
  return reason in (reason_enum, reason_name)


def is_rearmed_stamp(stamp: Union[schema.Stamp, dict[str, Any]]) -> bool:
  """Returns True when `stamp` carries explicit `PENDING` + `Reason.REARMED`.

  Checks the `Reason` enum only (no legacy message-prose fallback).

  Args:
    stamp: Passport Stamp dataclass or serialized stamp dictionary.

  Returns:
    Whether the stamp is a `PENDING` stamp with `Reason.REARMED`.
  """
  return _pending_stamp_has_reason(stamp, schema.Stamp.REARMED, "REARMED")


def is_poll_resume_stamp(stamp: Union[schema.Stamp, dict[str, Any]]) -> bool:
  """Returns True when `stamp` carries explicit `PENDING` + `Reason.POLL_RESUME`.

  Checks the `Reason` enum only (no legacy message-prose fallback).

  Args:
    stamp: Passport Stamp dataclass or serialized stamp dictionary.

  Returns:
    Whether the stamp is a `PENDING` stamp with `Reason.POLL_RESUME`.
  """
  return _pending_stamp_has_reason(
      stamp, schema.Stamp.POLL_RESUME, "POLL_RESUME"
  )


def is_subagent_dispatch_stamp(
    stamp: Union[schema.Stamp, dict[str, Any]],
) -> bool:
  """Returns True when `stamp` carries `PENDING` + `Reason.SUBAGENT_DISPATCH`."""
  return _pending_stamp_has_reason(
      stamp, schema.Stamp.SUBAGENT_DISPATCH, "SUBAGENT_DISPATCH"
  )


def is_subagent_repair_stamp(
    stamp: Union[schema.Stamp, dict[str, Any]],
) -> bool:
  """Returns True when `stamp` carries `PENDING` + `Reason.SUBAGENT_REPAIR`."""
  return _pending_stamp_has_reason(
      stamp, schema.Stamp.SUBAGENT_REPAIR, "SUBAGENT_REPAIR"
  )


def cel_stage_status_from_stamp(
    stamp: Union[schema.Stamp, dict[str, Any], None],
) -> str:
  """Maps a Passport stamp to canonical CEL status (`COMPLETED`/`SKIPPED`/`FAILED`/`PENDING`)."""
  if stamp is None:
    return "PENDING"
  if isinstance(stamp, dict):
    raw_status = stamp.get("status")
    if raw_status in (_COMPLETED, "COMPLETED"):
      return "COMPLETED"
    if raw_status in (_SKIPPED, "SKIPPED"):
      return "SKIPPED"
    if raw_status in (_FAILED, "FAILED"):
      return "PENDING" if is_poll_yield_stamp(stamp) else "FAILED"
    return "PENDING"
  if stamp.status == _COMPLETED:
    return "COMPLETED"
  if stamp.status == _SKIPPED:
    return "SKIPPED"
  if stamp.status == _FAILED:
    return "PENDING" if is_poll_yield_stamp(stamp) else "FAILED"
  return "PENDING"


def is_protected_path_failure_stamp(
    stamp: Union[schema.Stamp, dict[str, Any], None],
) -> bool:
  """Returns True when `stamp` is a FAILED stamp citing a protected_paths issue."""
  if stamp is None:
    return False
  if isinstance(stamp, dict):
    if stamp.get("status") not in (_FAILED, "FAILED"):
      return False
    msg = stamp.get("message") or ""
  else:
    if getattr(stamp, "status", None) != _FAILED:
      return False
    msg = getattr(stamp, "message", "") or ""
  return (
      msg.startswith("Protected path")
      or "protected path change(s):" in msg
      or "failed protected path verification:" in msg
  )


def is_program_changed_stamp(
    stamp: Union[schema.Stamp, dict[str, Any]],
) -> bool:
  """Returns True when `stamp` is a `PROGRAM_CHANGED` audit entry."""
  reason = (
      stamp.get("reason")
      if isinstance(stamp, dict)
      else getattr(stamp, "reason", None)
  )
  return reason in (schema.Stamp.PROGRAM_CHANGED, "PROGRAM_CHANGED")


def latest_stamps_by_stage(stamps: Sequence[Any]) -> dict[str, Any]:
  """Returns the latest non-audit stamp per stage name."""
  latest: dict[str, Any] = {}
  for stamp in stamps:
    if is_program_changed_stamp(stamp):
      continue
    name = (
        stamp.get("stage_name", "")
        if isinstance(stamp, dict)
        else stamp.stage_name
    )
    latest[name] = stamp
  return latest


def trailing_dispatch_ids(stamps: Sequence[Any], stage_name: str) -> list[str]:
  """Returns newest-first trailing `SUBAGENT_DISPATCH` IDs for `stage_name`."""
  seen_dids: list[str] = []
  for hist in reversed(list(stamps)):
    if hist.stage_name != stage_name:
      continue
    if not is_subagent_dispatch_stamp(hist):
      break
    did = getattr(hist, "dispatch_id", "") or ""
    if did and did not in seen_dids:
      seen_dids.append(did)
  return seen_dids


_REDISPATCH_STAMP_PREFIX = "Re-dispatched "
_REPAIR_EXHAUSTED_RE = re.compile(r"\(exhausted \d+/\d+ repair attempt\(s\)\)")


def is_subagent_redispatch_stamp(
    stamp: Union[schema.Stamp, dict[str, Any]],
) -> bool:
  """Returns True when `stamp` is a REARMED stamp written by `--redispatch`."""
  if not is_rearmed_stamp(stamp):
    return False
  msg = (
      stamp.get("message")
      if isinstance(stamp, dict)
      else getattr(stamp, "message", "")
  ) or ""
  return msg.startswith(_REDISPATCH_STAMP_PREFIX)


def is_subagent_repair_exhausted_stamp(
    stamp: Union[schema.Stamp, dict[str, Any], None],
) -> bool:
  """Returns True when `stamp` is a FAILED stamp after exhausting max_repairs."""
  if stamp is None:
    return False
  if isinstance(stamp, dict):
    if stamp.get("status") not in (_FAILED, "FAILED"):
      return False
    msg = stamp.get("message") or ""
  else:
    if getattr(stamp, "status", None) != _FAILED:
      return False
    msg = getattr(stamp, "message", "") or ""
  return bool(_REPAIR_EXHAUSTED_RE.search(msg))


def subagent_repair_attempts_used(
    passport: schema.Passport, stage_name: str
) -> int:
  """Counts `SUBAGENT_REPAIR` stamps in `stage_name`'s current dispatch cycle."""
  count = 0
  bridge_failed = False
  bridge_pending = False
  for stamp in reversed(list(passport.stamps)):
    if stamp.stage_name != stage_name:
      continue
    if is_subagent_repair_stamp(stamp):
      count += 1
      bridge_failed = False
      continue
    if is_subagent_dispatch_stamp(stamp):
      bridge_failed = False
      bridge_pending = False
      continue
    if is_subagent_redispatch_stamp(stamp):
      bridge_failed = True
      bridge_pending = False
      continue
    if bridge_failed and stamp.status == _FAILED:
      bridge_failed = False
      bridge_pending = True
      continue
    if (
        bridge_pending
        and stamp.status == _PENDING
        and not is_rearmed_stamp(stamp)
        and not is_poll_resume_stamp(stamp)
    ):
      bridge_pending = False
      continue
    break
  return count


def latest_subagent_repair_feedback(
    passport: schema.Passport,
    stage_name: str,
    *,
    across_dispatches: bool = False,
) -> tuple[int, str]:
  """Returns `(repair_attempt_number, feedback)` for `stage_name`'s active repair."""
  for stamp in reversed(list(passport.stamps)):
    if stamp.stage_name != stage_name:
      continue
    if is_subagent_repair_stamp(stamp):
      return (
          subagent_repair_attempts_used(passport, stage_name),
          stamp.instructions or stamp.message or "",
      )
    if across_dispatches and is_subagent_dispatch_stamp(stamp):
      continue
    break
  return 0, ""


def normalize_struct_numbers(value: Any) -> Any:
  """Normalizes struct numbers: converts whole floats to int."""
  if isinstance(value, float) and value.is_integer():
    return int(value)
  if isinstance(value, dict):
    return {k: normalize_struct_numbers(v) for k, v in value.items()}
  if isinstance(value, (list, tuple)):
    return [normalize_struct_numbers(item) for item in value]
  return value


def payload_to_dict(payload: schema.StructDict) -> dict[str, Any]:
  """Returns a Passport payload as a plain dict (whole floats as ints)."""
  return normalize_struct_numbers(dict(payload))


def set_payload(
    payload: schema.StructDict, payload_dict: dict[str, Any]
) -> None:
  """Replaces a Passport payload's contents with `payload_dict`."""
  payload.CopyFrom(payload_dict)


def validate_payload_serializable(payload_dict: dict[str, Any]) -> None:
  """Raises if `payload_dict` cannot serialize as strict RFC-8259 JSON."""
  # Validate JSON first so circular references raise ValueError cleanly before
  # descending recursively to reject non-string dict keys (matching Struct).
  json.dumps(payload_dict, allow_nan=False)

  def _check_dict_keys(obj: Any) -> None:
    if isinstance(obj, dict):
      for k, v in obj.items():
        if not isinstance(k, str):
          raise TypeError(
              f"Payload dict keys must be strings, got {type(k).__name__}."
          )
        _check_dict_keys(v)
    elif isinstance(obj, (list, tuple)):
      for item in obj:
        _check_dict_keys(item)

  _check_dict_keys(payload_dict)


PASSPORT_FORMAT_VERSION = 1


def _check_passport_version(raw: Any) -> int:
  """Validates `passport_version` in a parsed passport JSON object."""
  if not isinstance(raw, dict):
    raise ValueError("Passport JSON must be a JSON object.")
  ver = raw.get("passport_version")
  if ver is None:
    ver = raw.get("passportVersion")
  if ver is None or ver == 0:
    return PASSPORT_FORMAT_VERSION
  if isinstance(ver, bool) or not isinstance(ver, int) or ver < 1:
    raise ValueError(
        f"Invalid passport_version={ver!r} (expected positive integer)."
    )
  if ver > PASSPORT_FORMAT_VERSION:
    raise ValueError(
        f"Passport format version {ver} is newer than this Lightflow version"
        f" supports (max: {PASSPORT_FORMAT_VERSION}); upgrade Lightflow to"
        " read this passport."
    )
  return ver


def passport_to_json(passport: schema.Passport) -> str:
  """Serialises a Passport for `passport.json`."""
  if not passport.passport_version:
    passport.passport_version = PASSPORT_FORMAT_VERSION
  return json.dumps(passport.to_dict(), indent=2, allow_nan=False)


def passport_from_json(text: str) -> schema.Passport:
  """Parses `passport.json` text, tolerating unknown fields."""

  def _no_duplicate_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for k, v in pairs:
      if k in out:
        raise ValueError(f"Duplicate key {k!r} in passport JSON.")
      out[k] = v
    return out

  raw = json.loads(text, object_pairs_hook=_no_duplicate_keys)
  ver = _check_passport_version(raw)
  passport = schema.Passport.from_dict(raw)
  passport.passport_version = ver
  return passport


def static_kwargs_dict(action: schema.PythonAction) -> dict[str, Any]:
  """Returns an action's `static_kwargs` as a plain dict."""
  return normalize_struct_numbers(dict(action.static_kwargs))


def dry_run_output_dict(
    action: schema.PythonAction,
) -> Optional[dict[str, Any]]:
  """Returns an action's declarative `dry_run_output` as a dict, or None."""
  if not action.HasField("dry_run_output") or action.dry_run_output is None:
    return None
  return normalize_struct_numbers(dict(action.dry_run_output))


def iteration_vars_dict(
    block: schema.RepeatUntilBlock,
) -> dict[str, list[Any]]:
  """Returns a RepeatUntilBlock's `iteration_vars` as `{name: list}`."""
  return {
      str(key): normalize_struct_numbers(copy.deepcopy(val))
      for key, val in block.iteration_vars.items()
  }


def clone_lightflow_shell(lightflow: schema.Lightflow) -> schema.Lightflow:
  """Returns a deep copy of `lightflow` with an empty `stages` list."""
  cloned = copy.deepcopy(lightflow)
  cloned.stages = []
  return cloned


def clone_stage(stage: schema.Stage) -> schema.Stage:
  """Returns a deep copy of `stage`."""
  return copy.deepcopy(stage)


def append_stage(lightflow: schema.Lightflow, stage: schema.Stage) -> None:
  """Appends a copy of `stage` to `lightflow.stages`."""
  lightflow.stages.append(copy.deepcopy(stage))


def set_action_static_kwargs(
    action: schema.PythonAction, data: dict[str, Any]
) -> None:
  """Replaces `action.static_kwargs` with `data`."""
  action.static_kwargs.CopyFrom(data)


def set_action_dry_run_output(
    action: schema.PythonAction, data: dict[str, Any]
) -> None:
  """Replaces `action.dry_run_output` with `data`."""
  action.dry_run_output = schema.StructDict(data)


def effective_retry_policy(
    policy: Optional[schema.RetryPolicy],
) -> tuple[int, int, float]:
  """Returns `(max_attempts, initial_backoff_seconds, backoff_multiplier)`.

  Single source of the defaults (1 attempt, 5s, x2.0) so `execute_stage` and
  the dry-run policy printout cannot disagree.

  Args:
    policy: The stage's `RetryPolicy`, or None when it has none.
  """
  if policy is None:
    return 1, 5, 2.0
  attempts = (
      policy.max_attempts
      if policy.HasField("max_attempts") and policy.max_attempts is not None
      else 1
  )
  backoff = (
      policy.initial_backoff_seconds
      if policy.HasField("initial_backoff_seconds")
      and policy.initial_backoff_seconds is not None
      else 5
  )
  multiplier = (
      policy.backoff_multiplier
      if policy.HasField("backoff_multiplier")
      and policy.backoff_multiplier is not None
      else 2.0
  )
  return attempts, backoff, multiplier
