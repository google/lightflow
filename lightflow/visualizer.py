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
  """Collects stage `static_kwargs` and `dry_run_output` dicts for redaction."""
  result: list[dict[str, Any]] = []

  def _scan_stages(stages_list: Any) -> None:
    for st in stages_list or []:
      if not isinstance(st, dict):
        continue
      for field in (
          "python_action",
          "pythonAction",
          "rollback_action",
          "rollbackAction",
      ):
        act = st.get(field)
        if isinstance(act, dict):
          for key in (
              "static_kwargs",
              "staticKwargs",
              "dry_run_output",
              "dryRunOutput",
          ):
            if isinstance(act.get(key), dict):
              result.append(act[key])
      for poll_key in ("polling_policy", "pollingPolicy"):
        poll = st.get(poll_key)
        if isinstance(poll, dict):
          for tick_key in ("poll_tick_action", "pollTickAction"):
            tick = poll.get(tick_key)
            if isinstance(tick, dict):
              for key in (
                  "static_kwargs",
                  "staticKwargs",
                  "dry_run_output",
                  "dryRunOutput",
              ):
                if isinstance(tick.get(key), dict):
                  result.append(tick[key])
      for ru_key in ("repeat_until", "repeatUntil"):
        ru = st.get(ru_key)
        if isinstance(ru, dict):
          for iv_key in ("iteration_vars", "iterationVars"):
            if isinstance(ru.get(iv_key), dict):
              result.append(ru[iv_key])
          _scan_stages(ru.get("stages"))

  _scan_stages(wf_data.get("stages"))
  return result


def _redact_workflow_static_kwargs(
    wf_data: dict[str, Any],
    secrets: Sequence[str],
    raw_payload: dict[str, Any],
    *,
    extra_secret_values: Sequence[str] = (),
) -> dict[str, Any]:
  """Returns a copy of `wf_data` with `static_kwargs` and `dry_run_output` redacted."""
  if not secrets:
    return wf_data
  copied = copy.deepcopy(wf_data)
  extra = (raw_payload,) if raw_payload else ()

  def _redact_stages(stages_list: Any) -> None:
    for st in stages_list or []:
      if not isinstance(st, dict):
        continue
      for field in (
          "python_action",
          "pythonAction",
          "rollback_action",
          "rollbackAction",
      ):
        act = st.get(field)
        if isinstance(act, dict):
          for key in (
              "static_kwargs",
              "staticKwargs",
              "dry_run_output",
              "dryRunOutput",
          ):
            if isinstance(act.get(key), dict):
              act[key] = engine.redact_payload(
                  act[key],
                  secrets,
                  exempt_outputs_stage_names=False,
                  extra_payloads=extra,
                  extra_secret_values=extra_secret_values,
              )
      for poll_key in ("polling_policy", "pollingPolicy"):
        poll = st.get(poll_key)
        if isinstance(poll, dict):
          for tick_key in ("poll_tick_action", "pollTickAction"):
            tick = poll.get(tick_key)
            if isinstance(tick, dict):
              for key in (
                  "static_kwargs",
                  "staticKwargs",
                  "dry_run_output",
                  "dryRunOutput",
              ):
                if isinstance(tick.get(key), dict):
                  tick[key] = engine.redact_payload(
                      tick[key],
                      secrets,
                      exempt_outputs_stage_names=False,
                      extra_payloads=extra,
                      extra_secret_values=extra_secret_values,
                  )
      for ru_key in ("repeat_until", "repeatUntil"):
        ru = st.get(ru_key)
        if isinstance(ru, dict):
          for iv_key in ("iteration_vars", "iterationVars"):
            if isinstance(ru.get(iv_key), dict):
              ru[iv_key] = engine.redact_payload(
                  ru[iv_key],
                  secrets,
                  exempt_outputs_stage_names=False,
                  extra_payloads=extra,
                  extra_secret_values=extra_secret_values,
              )
          _redact_stages(ru.get("stages"))

  _redact_stages(copied.get("stages"))
  # Scrub occurrences of any known secret values across non-structural workflow
  # metadata strings (e.g. description, instructions_template, prompt_template)
  # so static_kwargs/runtime secrets cannot leak via __WORKFLOW_DATA__.
  structural_keys = frozenset({
      "secret_keys",
      "secretKeys",
      "name",
      "id",
      "run_after",
      "runAfter",
      "action_id",
      "actionId",
      "python_import",
      "pythonImport",
      "trigger_rule",
      "triggerRule",
      "toolset",
      "workspace",
      "loop_name",
      "body_stage_names",
      "on_max_iterations",
      "loop",
      "inner",
  })

  def _scrub_wf_strings(node: Any) -> Any:
    if isinstance(node, dict):
      return {
          k: v if k in structural_keys else _scrub_wf_strings(v)
          for k, v in node.items()
      }
    if isinstance(node, list):
      return [_scrub_wf_strings(item) for item in node]
    if isinstance(node, str):
      return engine.redact_text_multi(
          node,
          extra,
          secrets,
          extra_secret_values=extra_secret_values,
      )
    return node

  return _scrub_wf_strings(copied)


def generate_visualizer_html(
    lightflow: Optional[schema.Lightflow | dict[str, Any]] = None,
    passport: Optional[schema.Passport | dict[str, Any]] = None,
    title: Optional[str] = None,
    standalone: bool = True,
    workflow: Optional[schema.Lightflow | dict[str, Any]] = None,
    *,
    loop_metadata: Optional[engine.LoopMetadata] = None,
) -> str:
  """Renders a self-contained HTML visualizer for a Lightflow."""
  target_lf = lightflow or workflow
  if not target_lf:
    raise ValueError("A Lightflow manifest must be provided.")
  if not isinstance(target_lf, dict) and any(
      st.HasField("repeat_until") and st.repeat_until for st in target_lf.stages
  ):
    target_lf, loop_metadata = engine.expand_loops(target_lf)
  wf_data = lightflow_to_dict(target_lf)
  if loop_metadata is not None and loop_metadata.has_loops:
    wf_data = dict(wf_data)
    wf_data["loop_metadata"] = {
        "collectors": {
            l_name: {
                "loop_name": spec.loop_name,
                "max_iterations": spec.max_iterations,
                "body_stage_names": list(spec.body_stage_names),
                "on_max_iterations": spec.on_max_iterations,
                "include_history": spec.include_history,
                "until": spec.raw_until,
            }
            for l_name, spec in loop_metadata.collectors.items()
        },
        "stage_to_loop": {
            s_name: {
                "loop": l_name,
                "iteration": it_idx,
                "inner": inner_name,
            }
            for s_name, (
                l_name,
                it_idx,
                inner_name,
            ) in loop_metadata.stage_to_loop.items()
        },
    }
  pp_data = passport_to_dict(passport)
  # The standalone HTML is made to be shared: hide secret payload values.
  secrets = wf_data.get("secret_keys") or wf_data.get("secretKeys") or []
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
