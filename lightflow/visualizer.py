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

"""Interactive Generative UI visualizer for Lightflow OSS workflows and passports.

Generates self-contained HTML applications compliant with Antigravity
Generative UI standards and standalone browser rendering, with zero external
CDN dependencies.
"""

from __future__ import annotations

from collections.abc import Sequence
import copy
import html
import importlib.resources
import json
import os
import re
from typing import Any, Optional

# pylint: disable=g-import-not-at-top,g-bad-import-order
try:
  from . import engine
  from . import schema
  from . import state
except ImportError:
  from lightflow import engine  # pyrefly: ignore[missing-import]
  from lightflow import schema  # pyrefly: ignore[missing-import]
  from lightflow import state  # pyrefly: ignore[missing-import]
# pylint: enable=g-import-not-at-top,g-bad-import-order


_TEMPLATE_PLACEHOLDER_RE = re.compile(
    r"__(?:TITLE|BG_CLASS|WORKFLOW_DATA|PASSPORT_DATA)__"
)


def _load_template() -> str:
  """Loads the visualizer.html template."""
  template_path = os.path.join(os.path.dirname(__file__), "visualizer.html")
  if os.path.exists(template_path):
    with open(template_path, "r", encoding="utf-8") as f:
      return f.read()
  for pkg in dict.fromkeys((__package__ or "lightflow", "lightflow")):
    try:
      return importlib.resources.read_text(pkg, "visualizer.html")
    except (
        FileNotFoundError,
        ModuleNotFoundError,
        TypeError,
        ValueError,
        AttributeError,
        OSError,
    ):
      pass
  raise FileNotFoundError("Could not locate visualizer.html template.")


def lightflow_to_dict(
    lightflow: schema.Lightflow | dict[str, Any],
) -> dict[str, Any]:
  """Converts a Lightflow object or proto to a JSON-serializable dictionary."""
  if isinstance(lightflow, dict):
    return lightflow
  if hasattr(lightflow, "to_dict"):
    return lightflow.to_dict()
  raise TypeError(f"Unsupported Lightflow type: {type(lightflow).__name__}")


workflow_to_dict = lightflow_to_dict


def passport_to_dict(
    passport: Optional[schema.Passport | dict[str, Any]],
) -> Optional[dict[str, Any]]:
  """Converts a Passport object or proto to a JSON-serializable dictionary."""
  if not passport:
    return None
  if isinstance(passport, dict):
    return passport
  if hasattr(passport, "to_dict"):
    return passport.to_dict()
  raise TypeError(f"Unsupported Passport type: {type(passport).__name__}")


def _collect_workflow_static_kwargs(
    wf_data: dict[str, Any],
) -> list[dict[str, Any]]:
  """Collects stage `static_kwargs` dicts from a serialized workflow dict."""
  result: list[dict[str, Any]] = []
  for st in wf_data.get("stages") or []:
    if not isinstance(st, dict):
      continue
    for field in ("python_action", "rollback_action"):
      act = st.get(field)
      if isinstance(act, dict) and isinstance(act.get("static_kwargs"), dict):
        result.append(act["static_kwargs"])
    poll = st.get("polling_policy")
    if isinstance(poll, dict):
      tick = poll.get("poll_tick_action")
      if isinstance(tick, dict) and isinstance(tick.get("static_kwargs"), dict):
        result.append(tick["static_kwargs"])
  return result


def _redact_workflow_static_kwargs(
    wf_data: dict[str, Any],
    secrets: Sequence[str],
    raw_payload: dict[str, Any],
    *,
    extra_secret_values: Sequence[str] = (),
) -> dict[str, Any]:
  """Returns a copy of `wf_data` with stage `static_kwargs` redacted."""
  if not secrets:
    return wf_data
  copied = copy.deepcopy(wf_data)
  extra = (raw_payload,) if raw_payload else ()
  for st in copied.get("stages") or []:
    if not isinstance(st, dict):
      continue
    for field in ("python_action", "rollback_action"):
      act = st.get(field)
      if isinstance(act, dict) and isinstance(act.get("static_kwargs"), dict):
        act["static_kwargs"] = engine.redact_payload(
            act["static_kwargs"],
            secrets,
            exempt_outputs_stage_names=False,
            extra_payloads=extra,
            extra_secret_values=extra_secret_values,
        )
    poll = st.get("polling_policy")
    if isinstance(poll, dict):
      tick = poll.get("poll_tick_action")
      if isinstance(tick, dict) and isinstance(tick.get("static_kwargs"), dict):
        tick["static_kwargs"] = engine.redact_payload(
            tick["static_kwargs"],
            secrets,
            exempt_outputs_stage_names=False,
            extra_payloads=extra,
            extra_secret_values=extra_secret_values,
        )
  return copied


def generate_visualizer_html(
    lightflow: Optional[schema.Lightflow | dict[str, Any]] = None,
    passport: Optional[schema.Passport | dict[str, Any]] = None,
    title: Optional[str] = None,
    standalone: bool = True,
    workflow: Optional[schema.Lightflow | dict[str, Any]] = None,
) -> str:
  """Renders a self-contained HTML visualizer for a Lightflow."""
  target_lf = lightflow or workflow
  if not target_lf:
    raise ValueError("A Lightflow manifest must be provided.")
  wf_data = lightflow_to_dict(target_lf)
  pp_data = passport_to_dict(passport)
  # The standalone HTML is made to be shared: hide secret payload values.
  secrets = wf_data.get("secret_keys") or []
  raw_payload = (
      pp_data.get("payload")
      if pp_data is not None and isinstance(pp_data.get("payload"), dict)
      else {}
  )
  static_secret_values: list[str] = []
  if secrets:
    seen_vals: set[str] = set()
    for sk in _collect_workflow_static_kwargs(wf_data):
      for val in engine.payload_lib.extract_secret_values(
          sk, secrets, exempt_outputs_stage_names=False
      ):
        if val not in seen_vals:
          seen_vals.add(val)
          static_secret_values.append(val)
  wf_data = _redact_workflow_static_kwargs(
      wf_data, secrets, raw_payload, extra_secret_values=static_secret_values
  )
  if pp_data is not None:
    pp_data = dict(pp_data)  # never mutate a caller-supplied dict
    pp_data.pop("protected_path_snapshots", None)
    pp_data.pop("protectedPathSnapshots", None)
    stage_names = [s.get("name", "") for s in wf_data.get("stages") or []]
    pp_data["run_state"] = state.run_state(
        stage_names, pp_data.get("stamps") or []
    )
    if secrets and isinstance(pp_data.get("payload"), dict):
      pp_data["payload"] = engine.redact_payload(
          raw_payload, secrets, extra_secret_values=static_secret_values
      )
    if pp_data.get("stamps"):
      normalized_stamps = []
      for st in pp_data["stamps"]:
        st_copy = dict(st)
        st_copy["status"] = state.effective_status_name(st_copy)
        if secrets:
          if st_copy.get("message"):
            st_copy["message"] = engine.redact_text_multi(
                st_copy["message"],
                (raw_payload,),
                secrets,
                extra_secret_values=static_secret_values,
            )
          if st_copy.get("instructions"):
            st_copy["instructions"] = engine.redact_text_multi(
                st_copy["instructions"],
                (raw_payload,),
                secrets,
                extra_secret_values=static_secret_values,
            )
          if st_copy.get("resume_command"):
            st_copy["resume_command"] = engine.redact_text_multi(
                st_copy["resume_command"],
                (raw_payload,),
                secrets,
                extra_secret_values=static_secret_values,
            )
          if st_copy.get("resumeCommand"):
            st_copy["resumeCommand"] = engine.redact_text_multi(
                st_copy["resumeCommand"],
                (raw_payload,),
                secrets,
                extra_secret_values=static_secret_values,
            )
        normalized_stamps.append(st_copy)
      pp_data["stamps"] = normalized_stamps

  wf_json = json.dumps(wf_data).replace("<", "\\u003c")
  pp_json = json.dumps(pp_data).replace("<", "\\u003c")
  wf_name = (
      wf_data.get("name", "Lightflow")
      if isinstance(wf_data, dict)
      else getattr(target_lf, "name", "Lightflow")
  )
  display_title = html.escape(title or wf_name or "Lightflow")

  bg_class = (
      "bg-[var(--app-background,#0f172a)]" if standalone else "bg-transparent"
  )

  template = _load_template()
  replacements = {
      "__TITLE__": display_title,
      "__BG_CLASS__": bg_class,
      "__WORKFLOW_DATA__": wf_json,
      "__PASSPORT_DATA__": pp_json,
  }
  # Single-pass substitution so literal placeholder tokens inside workflow
  # metadata or passport payloads cannot be expanded by a subsequent pass.
  return _TEMPLATE_PLACEHOLDER_RE.sub(
      lambda match: replacements[match.group(0)], template
  )
