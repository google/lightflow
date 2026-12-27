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

"""Non-mutating single-stage sandbox (`replay`) for saved Passports."""

from __future__ import annotations

from collections.abc import Callable
import copy
import difflib
import json
from typing import Any, NoReturn, Optional

# pylint: disable=g-import-not-at-top,g-bad-import-order
try:
  from . import engine
  from . import schema
  from . import state as state_lib
  from . import status_view as status_view_lib
except ImportError:
  from lightflow import engine  # pyrefly: ignore[missing-import]
  from lightflow import schema  # pyrefly: ignore[missing-import]
  from lightflow import state as state_lib  # pyrefly: ignore[missing-import]
  from lightflow import status_view as status_view_lib  # pyrefly: ignore[missing-import]
# pylint: enable=g-import-not-at-top,g-bad-import-order

PassportManager = state_lib.PassportManager
LightflowRunningError = state_lib.LightflowRunningError
LightflowRunFailedError = state_lib.LightflowRunFailedError


def _resolve_replay_stage(
    runner: engine.LightflowEngine,
    ordered_stages: list[str],
    stage_name: str,
) -> schema.Stage:
  """Resolves `stage_name` to a concrete replayable Stage."""
  loop_meta = runner.loop_metadata
  if loop_meta.is_collector(stage_name):
    spec = loop_meta.get_collector(stage_name)
    assert spec is not None
    first_inner = (
        spec.expanded_stage_name(1, spec.body_stage_names[0])
        if spec.body_stage_names
        else f"{stage_name}__1__<inner>"
    )
    raise ValueError(
        f"Cannot replay repeat_until loop collector '{stage_name}' directly;"
        f" replay a concrete expanded inner stage such as '{first_inner}' (or"
        f" use 'rewind --from_stage={stage_name}' + 'resume' to re-run the"
        " loop)."
    )

  stage_proto = runner.get_stage(stage_name)
  if stage_proto is not None:
    return stage_proto

  matching_loops = [
      loop_name
      for loop_name, spec in loop_meta.collectors.items()
      if stage_name in spec.body_stage_names
  ]
  if matching_loops:
    examples = ", ".join(f"'{ln}__1__{stage_name}'" for ln in matching_loops)
    raise ValueError(
        f"Stage '{stage_name}' is an inner stage of repeat_until loop(s)"
        f" {matching_loops}; pass --stage={examples}."
    )

  replayable = [s for s in ordered_stages if not loop_meta.is_collector(s)]
  close = difflib.get_close_matches(stage_name, replayable, n=1, cutoff=0.6)
  hint = f" Did you mean '{close[0]}'?" if close else ""
  raise ValueError(
      f"Unknown stage '{stage_name}'.{hint} Replayable stages in this"
      f" lightflow: {replayable}."
  )


def _replay_stage_kind(stage_proto: schema.Stage) -> str:
  """Returns the canonical stage kind label for replay output and JSON."""
  if engine.is_subagent_stage(stage_proto):
    return "subagent_action"
  if engine.is_gate_stage(stage_proto):
    return "operator_action"
  if engine.is_polling_stage(stage_proto):
    return "polling_policy"
  return "python_action"


def _apply_payload_overrides(
    payload_copy: dict[str, Any],
    override_dict: dict[str, Any],
    runner: engine.LightflowEngine,
    stage_name: str,
    *,
    is_polling: bool,
) -> bool:
  """Merges optional `--payload` overrides into `payload_copy` in memory."""
  self_seeded_poll = False
  if engine.STAGE_OUTPUTS_KEY in override_dict:
    raw_out = override_dict[engine.STAGE_OUTPUTS_KEY]
    if not isinstance(raw_out, dict):
      raise ValueError(
          "--payload 'outputs' must be a JSON object mapping stage names to"
          " dictionaries."
      )
    allowed = set(runner.get_ancestors(stage_name))
    if is_polling:
      allowed.add(stage_name)
    outputs_ns = payload_copy.get(engine.STAGE_OUTPUTS_KEY)
    if not isinstance(outputs_ns, dict):
      outputs_ns = {}
      payload_copy[engine.STAGE_OUTPUTS_KEY] = outputs_ns
    for ostage, oval in raw_out.items():
      if not isinstance(oval, dict):
        raise ValueError(
            f"--payload outputs.{ostage} must be a JSON object (dict), got:"
            f" {type(oval).__name__}."
        )
      if ostage not in allowed:
        raise ValueError(
            f"--payload outputs.{ostage} cannot be overridden when replaying"
            f" '{stage_name}'; allowed stage(s): {sorted(allowed)}."
        )
      existing = outputs_ns.get(ostage)
      merged = copy.deepcopy(existing) if isinstance(existing, dict) else {}
      merged.update(copy.deepcopy(oval))
      outputs_ns[ostage] = merged
      if is_polling and ostage == stage_name:
        self_seeded_poll = True

  for key, val in override_dict.items():
    if key != engine.STAGE_OUTPUTS_KEY:
      payload_copy[key] = copy.deepcopy(val)
  return self_seeded_poll


def _check_replay_readiness(
    runner: engine.LightflowEngine,
    stage_proto: schema.Stage,
    norm_stage: str,
    passport: schema.Passport,
) -> Optional[str]:
  """Verifies upstream readiness; returns a `WOULD_SKIP` reason or None."""
  latest_stamp = engine.latest_stamps_by_stage(passport.stamps)
  waiting_deps = [
      dep
      for dep in stage_proto.run_after
      if dep in latest_stamp and engine.is_poll_yield_stamp(latest_stamp[dep])
  ]
  if waiting_deps:
    dep_desc = ", ".join(f"{dep}: WAITING" for dep in waiting_deps)
    raise ValueError(
        f"Cannot replay stage '{norm_stage}': upstream dependency still"
        f" waiting ({dep_desc}). Complete upstream stages first."
    )

  should_run, target_status, trig_reason = runner.evaluate_trigger_rule(
      stage_proto, passport
  )
  if should_run:
    return None
  if target_status == schema.StampStatus.SKIPPED:
    return trig_reason
  rule = stage_proto.trigger_rule
  if rule == schema.TriggerRule.ALL_DONE:
    ready_statuses = {
        "COMPLETED",
        "SKIPPED",
        "FAILED",
        "REJECTED",
        "BLOCKED",
    }
  elif rule == schema.TriggerRule.NONE_FAILED:
    ready_statuses = {"COMPLETED", "SKIPPED"}
  else:
    ready_statuses = {"COMPLETED"}
  blocking: list[str] = []
  for dep in stage_proto.run_after:
    st = latest_stamp.get(dep)
    eff = state_lib.effective_status_name(st) if st is not None else "UNSTARTED"
    if eff not in ready_statuses:
      blocking.append(f"{dep}: {eff}")
  detail = ", ".join(blocking) if blocking else trig_reason
  raise ValueError(
      f"Cannot replay stage '{norm_stage}': upstream dependency not ready"
      f" ({detail}). Complete upstream stages first (or rewind and resume"
      " them)."
  )


def _hydrate_replay_payload(
    runner: engine.LightflowEngine,
    ordered_stages: list[str],
    norm_stage: str,
    passport: schema.Passport,
) -> tuple[dict[str, Any], dict[str, Any]]:
  """Hydrates replay payload without self or downstream outputs."""
  pre_payload = engine.payload_to_dict(passport.payload)
  payload_copy = copy.deepcopy(pre_payload)
  if not runner.is_outputs_only_mode():
    idx = ordered_stages.index(norm_stage)
    ordered_set = set(ordered_stages)
    ancestors = set(runner.get_ancestors(norm_stage))
    last_non_prog: dict[str, tuple[int, Any]] = {}
    for s_idx, st in enumerate(passport.stamps):
      if (
          engine.is_program_changed_stamp(st)
          or st.stage_name == engine.PROGRAM_AUDIT_STAGE
      ):
        continue
      last_non_prog[st.stage_name] = (s_idx, st)
    strip_set: set[str] = set(ordered_stages[idx:])
    outputs_ns = payload_copy.get(engine.STAGE_OUTPUTS_KEY)
    if isinstance(outputs_ns, dict):
      for out_name in outputs_ns:
        if out_name not in ordered_set:
          strip_set.add(out_name)
    norm_entry = last_non_prog.get(norm_stage)
    if norm_entry is not None and not engine.is_rearmed_stamp(norm_entry[1]):
      norm_idx = norm_entry[0]
      for s_name, (s_idx, _) in last_non_prog.items():
        if s_idx > norm_idx and s_name not in ancestors:
          strip_set.add(s_name)
    strip_stages = [s for s in ordered_stages if s in strip_set] + sorted(
        strip_set - ordered_set
    )
    if isinstance(outputs_ns, dict):
      exec_order = runner.sequential_execution_order(
          passport,
          outputs_ns,
          stage_order=ordered_stages,
          cleared_stages=strip_stages,
      )
      engine.payload_lib.strip_stages_from_payload(
          payload_copy,
          strip_stages,
          outputs_only_mode=False,
          stage_order=ordered_stages,
          execution_order=exec_order,
          exclude_stages=runner.outputs_only_stage_names(),
      )
  else:
    outputs_ns = payload_copy.get(engine.STAGE_OUTPUTS_KEY)
    if isinstance(outputs_ns, dict):
      outputs_ns.pop(norm_stage, None)
  return pre_payload, payload_copy


def _check_replay_run_if(
    runner: engine.LightflowEngine,
    stage_proto: schema.Stage,
    norm_stage: str,
    run_if_view: dict[str, Any],
    ancestor_statuses: dict[str, str],
    redact_fn: Callable[[str], str],
) -> Optional[str]:
  """Evaluates loop `until` guard and `run_if`; returns skip message or None."""
  # Mirror engine._check_loop_until_guard: enforce strict-boolean `until`
  # evaluation first, then let `stage_proto.run_if` decide whether to skip
  # (so non-entry NONE_FAILED / ALL_DONE stages whose same-iteration
  # ancestor already completed still execute).
  converged_msg = ""
  until_guard = runner.loop_metadata.until_guard_for_stage(norm_stage)
  if until_guard is not None:
    guard_loop_name, prev_iter = until_guard
    guard_spec = runner.loop_metadata.get_collector(guard_loop_name)
    if guard_spec is not None:
      prev_barriers = [
          guard_spec.expanded_stage_name(prev_iter, b)
          for b in guard_spec.barrier_stage_names
      ]
      prev_stages = guard_spec.stages_for_iteration(prev_iter)
      if not any(
          ancestor_statuses.get(b) == "FAILED" for b in prev_barriers
      ) and any(ancestor_statuses.get(s) == "COMPLETED" for s in prev_stages):
        until_expr = guard_spec.until_for_iteration(prev_iter)
        try:
          until_val = engine.evaluate_cel(
              until_expr,
              run_if_view,
              strict=runner.strict_expressions,
              stage_statuses=ancestor_statuses,
          )
        except Exception as e:
          raise ValueError(
              redact_fn(
                  f"Loop '{guard_loop_name}' until expression"
                  f" '{guard_spec.raw_until}' failed on iteration"
                  f" {prev_iter}: {e}"
              )
          ) from None
        if not isinstance(until_val, bool):
          raise ValueError(
              redact_fn(
                  f"Loop '{guard_loop_name}' until expression"
                  f" '{guard_spec.raw_until}' must evaluate to a boolean,"
                  f" got {type(until_val).__name__} ({until_val!r})."
              )
          )
        if until_val:
          same_iter_stages = set(guard_spec.stages_for_iteration(prev_iter + 1))
          if not any(
              ancestor_statuses.get(s) == "COMPLETED"
              for s in same_iter_stages
              if s != norm_stage
          ):
            converged_msg = redact_fn(
                f"Loop '{guard_loop_name}' already converged on iteration"
                f" {prev_iter} ({guard_spec.raw_until})."
            )

  if not stage_proto.run_if:
    return None
  try:
    run_if_val = engine.evaluate_cel(
        stage_proto.run_if,
        run_if_view,
        strict=runner.strict_expressions,
        stage_statuses=ancestor_statuses,
    )
  except Exception as e:
    raise ValueError(
        redact_fn(f"Stage '{norm_stage}' run_if evaluation failed: {e}")
    ) from None
  if run_if_val:
    return None
  if converged_msg:
    return converged_msg
  display_run_if, _, _ = runner.loop_metadata.compact_run_if(
      norm_stage, stage_proto.run_if
  )
  shown_expr = (
      redact_fn(display_run_if)
      if display_run_if
      else "upstream loop dependency skipped"
  )
  return f"run_if is false ({shown_expr})"


class ReplayMixin(state_lib.CLIRunnerHost):
  """Mixin providing read-only single-stage `replay` on the CLI runner."""

  def replay(
      self,
      lightflow: str = "",
      log_id: str = "",
      stage: str = "",
      payload: Any = None,
      *,
      payload_file: Optional[str] = None,
      state_dir: Optional[str] = None,
      workflow: Optional[str] = None,
  ) -> None:
    """Replays one stage against saved Passport outputs without modifying passport.json.

    Probes the run's lock via a read-only snapshot (never acquires an exclusive
    lock, writes `passport.json`, or creates dispatch files; exits 4 if another
    process is actively running the workflow), hydrates inputs without leaking
    the stage's own prior or downstream outputs, applies optional `--payload` /
    `--payload_file` overrides (deep-merging `outputs.<ancestor>`, plus pre-tick
    `outputs.<self>` on `polling_policy`), and either executes a `python_action`
    (note: `python_action` still runs any external side effects in your action
    code) or single `polling_policy` probe tick, or renders a `subagent_action`
    / `operator_action` preview.

    Args:
      lightflow: Path to the manifest; inferred from the Passport if omitted.
      log_id: Run identifier whose saved Passport supplies upstream outputs.
      stage: Concrete stage name (or expanded `<loop>__<i>__<inner>`) to replay.
      payload: Optional JSON string, dict, or `@file.json` overrides (may
        include `outputs.<ancestor>`, plus pre-tick `outputs.<self>` on
        `polling_policy`).
      payload_file: Optional path to a JSON file with overrides.
      state_dir: Explicit state root directory (overrides
        `$LIGHTFLOW_STATE_DIR`).
      workflow: Deprecated alias for `lightflow`.

    Raises:
      ValueError: Missing/invalid arguments, collector stage, unready upstreams,
        or expression evaluation error.
      LightflowStateNotFoundError: No saved state exists for `log_id` (exit 3).
      LightflowRunningError: Another process holds the run's lock (exit 4).
      LightflowRunFailedError: Action failure, `protected_paths` tamper, or
        `post_condition` failure (exit 1).
      engine.EngineError: Manifest compilation or loop compatibility failure.
    """
    norm_log_id = state_lib.validate_string_flag("log_id", log_id)
    if not norm_log_id:
      raise ValueError(
          "Missing required '--log_id'. Usage: lightflow replay --log_id=<id>"
          " --stage=<stage> (see 'list' for saved runs)."
      )
    norm_stage = state_lib.validate_string_flag("stage", stage)
    if not norm_stage:
      raise ValueError(
          "Missing required '--stage'. Usage: lightflow replay --log_id=<id>"
          " --stage=<stage>"
      )
    norm_lightflow = state_lib.validate_string_flag("lightflow", lightflow)
    norm_workflow = state_lib.validate_string_flag("workflow", workflow)
    norm_state_dir = state_lib.validate_log_id_with_state_dir(
        norm_log_id, state_dir
    )

    override_dict: Optional[dict[str, Any]] = None
    if payload is not None or payload_file is not None:
      effective_payload = state_lib.resolve_payload_input(payload, payload_file)
      override_dict = state_lib.parse_payload_arg(
          effective_payload, context_label="--payload", allow_outputs=True
      )

    pm = self._make_passport_manager(norm_log_id, state_dir=norm_state_dir)
    passport, running = pm.read_snapshot()
    if running:
      raise LightflowRunningError(
          f"Cannot replay log ID '{norm_log_id}' because the lightflow is"
          " currently running (exit 4). Wait for it, then retry."
      )
    if passport is None:
      self._last_json_result, err = state_lib.build_not_found_error(
          pm, norm_log_id, norm_state_dir, context="replay"
      )
      raise err

    workflow_path = state_lib.manifest_for_run(
        norm_lightflow or norm_workflow,
        passport,
        norm_log_id,
        engine.resolve_lightflow_path,
    )
    workflow_proto = engine.load_lightflow(workflow_path)
    state_lib.check_same_lightflow(
        passport, workflow_proto.name, pm.workflow_id
    )
    runner = self._make_engine(
        workflow_proto,
        workflow_path,
        pm.workflow_id,
        state_dir=pm.resolved_path,
        cli_state_dir=norm_state_dir,
    )
    try:
      ordered_stages = runner.compile()
    except engine.EngineError as e:
      raise engine.EngineError(f"Compilation Error: {e}") from e

    engine.check_shrunk_loop_orphans(runner.loop_metadata, passport)
    stage_proto = _resolve_replay_stage(runner, ordered_stages, norm_stage)
    stage_kind = _replay_stage_kind(stage_proto)
    is_polling = stage_kind == "polling_policy"

    def _base_json(state_val: str, **extra: Any) -> dict[str, Any]:
      doc: dict[str, Any] = {
          "lightflow": workflow_proto.name,
          "log_id": pm.workflow_id,
          "state_dir": norm_state_dir,
          "passport_path": pm.passport_file,
          "state": state_val,
          "stage": norm_stage,
          "stage_kind": stage_kind,
          "passport_mutated": False,
          "env_note": None,
      }
      doc.update(extra)
      return doc

    # 1. Check upstream readiness against recorded stamps.
    trig_skip = _check_replay_readiness(
        runner, stage_proto, norm_stage, passport
    )
    if trig_skip is not None:
      print(
          f"Replay of '{norm_stage}' ({stage_kind}) on log ID"
          f" '{pm.workflow_id}': WOULD_SKIP ({trig_skip})"
      )
      print("Passport untouched (read-only replay).")
      self._last_json_result = _base_json("WOULD_SKIP", reason=trig_skip)
      return

    # 2. Hydrate payload without self-leakage or downstream outputs.
    pre_payload, payload_copy = _hydrate_replay_payload(
        runner, ordered_stages, norm_stage, passport
    )

    self_seeded_poll = False
    if override_dict is not None:
      self_seeded_poll = _apply_payload_overrides(
          payload_copy,
          override_dict,
          runner,
          norm_stage,
          is_polling=is_polling,
      )

    def _redact(
        text: str,
        *extra_payloads: dict[str, Any],
        stage_outputs: tuple[dict[str, Any], ...] = (),
    ) -> str:
      return engine.redact_text_multi(
          text,
          (pre_payload, payload_copy, *extra_payloads),
          runner.lightflow.secret_keys,
          stage_outputs=stage_outputs,
          extra_secret_values=runner.static_secret_values,
      )

    def _redact_obj(obj: Any, *extra_payloads: dict[str, Any]) -> Any:
      return engine.redact_payload(
          obj,
          runner.lightflow.secret_keys,
          exempt_outputs_stage_names=False,
          extra_payloads=(pre_payload, payload_copy, *extra_payloads),
          extra_secret_values=runner.static_secret_values,
      )

    ancestor_statuses = runner.ancestor_stage_statuses(passport, norm_stage)
    run_if_view = runner.stage_payload_view(
        payload_copy, norm_stage, include_self=False
    )

    # 3. Check repeat_until continuation guard C_i and stage run_if.
    skip_msg = _check_replay_run_if(
        runner, stage_proto, norm_stage, run_if_view, ancestor_statuses, _redact
    )
    if skip_msg is not None:
      print(
          f"Replay of '{norm_stage}' ({stage_kind}) on log ID"
          f" '{pm.workflow_id}': WOULD_SKIP ({skip_msg})"
      )
      payload_tip = (
          "--payload=@payload.json"
          if engine.cel_lite.is_windows_shell()
          else "--payload='{...}'"
      )
      print(f"Tip: pass {payload_tip} to test overridden inputs.")
      print("Passport untouched (read-only replay).")
      self._last_json_result = _base_json("WOULD_SKIP", reason=skip_msg)
      return

    # 4. Dispatch by stage kind (zero Passport / dispatch-dir mutations).
    if stage_kind == "subagent_action":
      self._replay_subagent_stage(
          runner,
          stage_proto,
          norm_stage,
          pre_payload,
          payload_copy,
          ancestor_statuses,
          _redact,
          _base_json,
      )
      return

    if stage_kind == "operator_action":
      self._replay_operator_stage(
          runner,
          stage_proto,
          norm_stage,
          pre_payload,
          payload_copy,
          ancestor_statuses,
          _redact,
          _base_json,
      )
      return

    if stage_kind == "polling_policy":
      self._replay_polling_stage(
          runner,
          stage_proto,
          norm_stage,
          pre_payload,
          payload_copy,
          ancestor_statuses,
          self_seeded_poll=self_seeded_poll,
          redact_fn=_redact,
          redact_obj_fn=_redact_obj,
          base_json_fn=_base_json,
      )
      return

    self._replay_python_stage(
        runner,
        stage_proto,
        norm_stage,
        payload_copy,
        ancestor_statuses,
        redact_fn=_redact,
        redact_obj_fn=_redact_obj,
        base_json_fn=_base_json,
    )

  def _replay_subagent_stage(
      self,
      runner: engine.LightflowEngine,
      stage_proto: schema.Stage,
      stage_name: str,
      pre_payload: dict[str, Any],
      payload_copy: dict[str, Any],
      ancestor_statuses: dict[str, str],
      redact_fn: Any,
      base_json_fn: Any,
  ) -> None:
    """Renders a `subagent_action` prompt/context bundle without dispatching."""
    runner.validate_stage_protected_paths(stage_name)
    try:
      req = runner.build_subagent_dispatch_request(
          stage_name,
          payload_copy,
          extra_redaction_payloads=(pre_payload,),
          stage_statuses=ancestor_statuses,
      )
    except (ValueError, engine.EngineError) as e:
      raise type(e)(redact_fn(str(e))) from None
    action = stage_proto.subagent_action
    assert action is not None
    prot_paths = list(
        engine.effective_stage_protected_paths(runner.lightflow, stage_proto)
    )
    effects = [redact_fn(e) for e in stage_proto.effects]
    max_repairs = int(action.max_repairs or 0)
    role = redact_fn(req.role) if req.role else ""
    post_cond = (
        redact_fn(stage_proto.post_condition)
        if stage_proto.post_condition
        else ""
    )

    print(
        f"Replaying subagent_action stage '{stage_name}' (render-only; no"
        " subagent invoked, no dispatch files or passport.json written)."
    )
    if role:
      print(f"  Role: {role}")
    print(f"  Toolset: {req.toolset}")
    if req.model:
      print(f"  Model: {req.model}")
    print(f"  Workspace: {req.workspace}")
    print(f"  Inherit context: {req.inherit_context}")
    if req.timeout_seconds:
      print(f"  Timeout: {req.timeout_seconds}s")
    if max_repairs:
      print(f"  Max repairs: {max_repairs}")
    if req.context_files:
      print(f"  Context files ({len(req.context_files)}):")
      for cf in req.context_files:
        print(f"    - {cf}")
    if effects:
      print(f"  Declared effects: {', '.join(effects)}")
    if prot_paths:
      print(f"  Protected paths: {', '.join(prot_paths)}")
    if post_cond:
      print(f"  Post-condition: {post_cond}")
    print(
        "  JSON Schema:\n"
        + json.dumps(req.json_schema, indent=2, sort_keys=True)
    )
    print(f"\nPrompt:\n{req.prompt}")

    self._last_json_result = base_json_fn(
        "REPLAYED",
        rendered={
            "role": role,
            "toolset": req.toolset,
            "model": req.model,
            "subagent_type": req.subagent_type,
            "workspace": req.workspace,
            "inherit_context": req.inherit_context,
            "timeout_seconds": req.timeout_seconds,
            "max_repairs": max_repairs,
            "context_files": list(req.context_files),
            "json_schema": req.json_schema,
            "prompt": req.prompt,
            "post_condition": post_cond,
            "effects": effects,
            "protected_paths": prot_paths,
        },
    )

  def _replay_operator_stage(
      self,
      runner: engine.LightflowEngine,
      stage_proto: schema.Stage,
      stage_name: str,
      pre_payload: dict[str, Any],
      payload_copy: dict[str, Any],
      ancestor_statuses: dict[str, str],
      redact_fn: Any,
      base_json_fn: Any,
  ) -> None:
    """Renders an `operator_action` gate briefing without mutating state."""
    op = stage_proto.operator_action
    assert op is not None
    redacted_full = engine.redact_payload(
        payload_copy,
        runner.lightflow.secret_keys,
        extra_payloads=(pre_payload,),
        extra_secret_values=runner.static_secret_values,
    )
    safe_view = runner.stage_payload_view(
        redacted_full, stage_name, include_self=False
    )
    instr_expr = engine.effective_operator_instructions_expr(op)
    try:
      raw_instr = str(
          engine.evaluate_cel(
              instr_expr,
              safe_view,
              strict=runner.strict_expressions,
              stage_statuses=ancestor_statuses,
          )
      )
    except Exception as e:
      raise ValueError(
          redact_fn(f"Operator action instructions evaluation failed: {e}")
      ) from None
    if not raw_instr.strip():
      raise ValueError(
          "Operator action instructions evaluated to an empty or"
          " whitespace-only string."
      )
    instructions = redact_fn(raw_instr)
    schema_obj: Optional[dict[str, Any]] = (
        json.loads(op.json_schema)
        if op.json_schema and op.json_schema.strip()
        else None
    )
    effects = [redact_fn(e) for e in stage_proto.effects]
    post_cond = (
        redact_fn(stage_proto.post_condition)
        if stage_proto.post_condition
        else ""
    )
    resume_cmd = redact_fn(runner.build_resume_command(stage_name, op))
    op_env_note = status_view_lib.env_preservation_note(
        explicit_state_dir=bool(runner.cli_state_dir),
        include_dispatch_dir=False,
    )
    print(
        f"Replaying operator_action stage '{stage_name}' (render-only;"
        " passport.json untouched)."
    )
    if effects:
      print(f"  Declared effects: {', '.join(effects)}")
    print(f"\nInstructions:\n  {instructions}")
    if schema_obj is not None:
      print(
          "\nPayload Schema:\n"
          + json.dumps(schema_obj, indent=2, sort_keys=True)
      )
    if post_cond:
      print(f"\nPost-condition:\n  {post_cond}")
    print(f"\nPreview resume command:\n  {resume_cmd}")
    if op_env_note:
      print(f"  {op_env_note}")

    self._last_json_result = base_json_fn(
        "REPLAYED",
        env_note=op_env_note or None,
        rendered={
            "instructions": instructions,
            "json_schema": schema_obj,
            "post_condition": post_cond,
            "effects": effects,
            "resume_command": resume_cmd,
        },
    )

  def _execute_replay_action_checked(
      self,
      runner: engine.LightflowEngine,
      stage_name: str,
      action: schema.PythonAction,
      stage_input: dict[str, Any],
      *,
      timeout: Optional[int],
      include_self_output: bool,
      effects: list[str],
      fail_label: str,
      redact_fn: Any,
      redact_obj_fn: Any,
      base_json_fn: Any,
  ) -> tuple[dict[str, Any], Any, str, Optional[bool]]:
    """Executes one replay action with `protected_paths` verification."""
    protected_baseline = runner.snapshot_stage_protected_paths(stage_name)
    try:
      effective_output, message = runner.execute_action_once(
          stage_name,
          action,
          stage_input,
          timeout=timeout,
          include_self_output=include_self_output,
      )
    except Exception as e:  # pylint: disable=broad-exception-caught
      err_msg = str(e)
      worker = getattr(e, "worker", None)
      live_timeout = isinstance(e, engine.StageTimeoutError) and (
          worker is not None and worker.is_alive()
      )
      prot_note = ""
      if live_timeout:
        if protected_baseline:
          err_msg += (
              " (Protected path verification skipped while timed-out worker"
              " thread is still running.)"
          )
      else:
        prot_note, _ = runner.verify_protected_baseline_error(
            stage_name, protected_baseline, parenthesized=True
        )
        if prot_note:
          err_msg += prot_note
      shown_err = redact_fn(err_msg)
      print(f"  ❌ {fail_label}: {shown_err}")
      prot_verified: Optional[bool] = None
      if protected_baseline:
        prot_verified = not live_timeout and not prot_note
      self._last_json_result = base_json_fn(
          "FAILED",
          error=shown_err,
          effects=effects,
          protected_paths_verified=prot_verified,
      )
      raise LightflowRunFailedError(shown_err, already_reported=True) from None

    prot_msg, _ = runner.verify_protected_baseline_error(
        stage_name, protected_baseline
    )
    redacted_output = redact_obj_fn(effective_output)
    redacted_msg = redact_fn(message, stage_outputs=(effective_output,))
    if prot_msg:
      shown_err = redact_fn(prot_msg, stage_outputs=(effective_output,))
      print(f"  ❌ {shown_err}")
      self._last_json_result = base_json_fn(
          "FAILED",
          error=shown_err,
          output=redacted_output,
          message=redacted_msg,
          effects=effects,
          protected_paths_verified=False,
      )
      raise LightflowRunFailedError(shown_err, already_reported=True)
    prot_ok: Optional[bool] = True if protected_baseline else None
    return effective_output, redacted_output, redacted_msg, prot_ok

  def _fail_replay_post_condition(
      self,
      shown_err: str,
      redacted_output: Any,
      redacted_msg: str,
      effects: list[str],
      prot_ok: Optional[bool],
      base_json_fn: Any,
      *,
      condition_met: Optional[bool] = None,
  ) -> NoReturn:
    """Prints, records JSON, and raises for a failed replay post-condition."""
    print(f"  Message: {redacted_msg}")
    if condition_met is not None:
      print("  Condition: MET" if condition_met else "  Condition: NOT MET")
    print("  Output:\n" + json.dumps(redacted_output, indent=2, sort_keys=True))
    print(f"  ❌ {shown_err}")
    extra: dict[str, Any] = {
        "error": shown_err,
        "output": redacted_output,
        "message": redacted_msg,
        "post_condition_passed": False,
        "effects": effects,
        "protected_paths_verified": prot_ok,
    }
    if condition_met is not None:
      extra["condition_met"] = condition_met
    self._last_json_result = base_json_fn("FAILED", **extra)
    raise LightflowRunFailedError(shown_err, already_reported=True) from None

  def _replay_polling_stage(
      self,
      runner: engine.LightflowEngine,
      stage_proto: schema.Stage,
      stage_name: str,
      pre_payload: dict[str, Any],
      payload_copy: dict[str, Any],
      ancestor_statuses: dict[str, str],
      *,
      self_seeded_poll: bool,
      redact_fn: Any,
      redact_obj_fn: Any,
      base_json_fn: Any,
  ) -> None:
    """Executes one `polling_policy` probe tick without mutating Passport."""
    policy = stage_proto.polling_policy
    assert policy is not None
    if (
        policy.HasField("poll_tick_action")
        and policy.poll_tick_action is not None
    ):
      tick_action = policy.poll_tick_action
    elif (
        stage_proto.HasField("python_action")
        and stage_proto.python_action is not None
    ):
      tick_action = stage_proto.python_action
    else:
      raise engine.EngineError(
          f"Stage '{stage_name}' has a polling policy but defines no"
          " execution actions."
      )

    print(
        f"Replaying polling_policy stage '{stage_name}' (single probe tick;"
        " passport.json is untouched, but poll_tick_action side effects still"
        " execute)."
    )
    effects = [redact_fn(e) for e in stage_proto.effects]
    if effects:
      print(f"  Declared effects: {', '.join(effects)}")

    stage_timeout: Optional[int] = None
    if stage_proto.HasField("timeout_seconds") and stage_proto.timeout_seconds:
      stage_timeout = int(stage_proto.timeout_seconds)
    poll_timeout: Optional[int] = None
    if policy.timeout_seconds and policy.timeout_seconds > 0:
      poll_timeout = int(policy.timeout_seconds)
    if stage_timeout and poll_timeout:
      tick_budget: Optional[int] = min(stage_timeout, poll_timeout)
    else:
      tick_budget = stage_timeout or poll_timeout

    poll_input = runner.stage_payload_view(
        payload_copy, stage_name, include_self=self_seeded_poll
    )
    effective_output, redacted_output, redacted_msg, prot_ok = (
        self._execute_replay_action_checked(
            runner,
            stage_name,
            tick_action,
            poll_input,
            timeout=tick_budget,
            include_self_output=True,
            effects=effects,
            fail_label="Replay probe failed",
            redact_fn=redact_fn,
            redact_obj_fn=redact_obj_fn,
            base_json_fn=base_json_fn,
        )
    )

    tentative_payload = copy.deepcopy(payload_copy)
    runner.apply_stage_result(
        tentative_payload, stage_name, effective_output, replace=False
    )
    cond_view = runner.stage_payload_view(
        tentative_payload, stage_name, include_self=True
    )
    try:
      condition_met = bool(
          engine.evaluate_cel(
              policy.condition,
              cond_view,
              strict=runner.strict_expressions,
              stage_statuses=ancestor_statuses,
          )
      )
    except Exception as e:
      shown_err = redact_fn(
          f"Polling condition evaluation failed: {e}",
          tentative_payload,
          stage_outputs=(effective_output,),
      )
      print(f"  ❌ {shown_err}")
      self._last_json_result = base_json_fn(
          "FAILED",
          error=shown_err,
          output=redacted_output,
          message=redacted_msg,
          effects=effects,
          protected_paths_verified=prot_ok,
      )
      raise LightflowRunFailedError(shown_err, already_reported=True) from None

    post_passed: Optional[bool] = None
    waiting_instr = ""
    if condition_met:
      if stage_proto.post_condition:
        try:
          runner.evaluate_stage_post_condition(
              stage_name,
              cond_view,
              extra_redaction_payloads=(
                  pre_payload,
                  payload_copy,
                  tentative_payload,
              ),
              stage_statuses=ancestor_statuses,
          )
          post_passed = True
        except (ValueError, engine.EngineError) as e:
          shown_err = redact_fn(
              str(e), tentative_payload, stage_outputs=(effective_output,)
          )
          self._fail_replay_post_condition(
              shown_err,
              redacted_output,
              redacted_msg,
              effects,
              prot_ok,
              base_json_fn,
              condition_met=True,
          )
      print(f"  Message: {redacted_msg}")
      print("  Condition: MET")
      if post_passed:
        print("  Post-condition: PASSED")
    else:
      wait_expr = engine.effective_waiting_instructions_expr(policy)
      if wait_expr:
        try:
          raw_wait = engine.evaluate_cel(
              wait_expr,
              cond_view,
              strict=runner.strict_expressions,
              stage_statuses=ancestor_statuses,
          )
          if raw_wait is not None:
            waiting_instr = redact_fn(
                str(raw_wait).strip(), stage_outputs=(effective_output,)
            )
          else:
            waiting_instr = ""
        except Exception as e:
          shown_err = redact_fn(
              f"Waiting instructions evaluation failed: {e}",
              tentative_payload,
              stage_outputs=(effective_output,),
          )
          print(f"  ❌ {shown_err}")
          self._last_json_result = base_json_fn(
              "FAILED",
              error=shown_err,
              output=redacted_output,
              message=redacted_msg,
              condition_met=False,
              effects=effects,
              protected_paths_verified=prot_ok,
          )
          raise LightflowRunFailedError(
              shown_err, already_reported=True
          ) from None
      print(f"  Message: {redacted_msg}")
      print("  Condition: NOT MET (would yield exit 5 on live run)")
      if waiting_instr:
        print(f"  Waiting instructions: {waiting_instr}")

    print("  Output:\n" + json.dumps(redacted_output, indent=2, sort_keys=True))
    self._last_json_result = base_json_fn(
        "REPLAYED",
        output=redacted_output,
        message=redacted_msg,
        condition_met=condition_met,
        post_condition_passed=post_passed,
        waiting_instructions=waiting_instr,
        effects=effects,
        protected_paths_verified=prot_ok,
    )

  def _replay_python_stage(
      self,
      runner: engine.LightflowEngine,
      stage_proto: schema.Stage,
      stage_name: str,
      payload_copy: dict[str, Any],
      ancestor_statuses: dict[str, str],
      *,
      redact_fn: Any,
      redact_obj_fn: Any,
      base_json_fn: Any,
  ) -> None:
    """Executes one `python_action` stage without mutating Passport."""
    if (
        not stage_proto.HasField("python_action")
        or not stage_proto.python_action
    ):
      raise engine.EngineError(
          f"Stage '{stage_name}' has no python_action to replay."
      )
    print(
        f"Replaying python_action stage '{stage_name}' (passport.json is"
        " untouched; Python action side effects still execute)."
    )
    effects = [redact_fn(e) for e in stage_proto.effects]
    if effects:
      print(f"  Declared effects: {', '.join(effects)}")

    timeout_val: Optional[int] = None
    if stage_proto.HasField("timeout_seconds") and stage_proto.timeout_seconds:
      timeout_val = int(stage_proto.timeout_seconds)
    stage_input = runner.stage_payload_view(
        payload_copy, stage_name, include_self=False
    )
    effective_output, redacted_output, redacted_msg, prot_ok = (
        self._execute_replay_action_checked(
            runner,
            stage_name,
            stage_proto.python_action,
            stage_input,
            timeout=timeout_val,
            include_self_output=False,
            effects=effects,
            fail_label="Replay failed",
            redact_fn=redact_fn,
            redact_obj_fn=redact_obj_fn,
            base_json_fn=base_json_fn,
        )
    )

    post_passed: Optional[bool] = None
    if stage_proto.post_condition:
      try:
        runner.check_stage_post_condition(
            stage_name,
            payload_copy,
            effective_output,
            stage_statuses=ancestor_statuses,
        )
        post_passed = True
      except (ValueError, engine.EngineError) as e:
        shown_err = redact_fn(str(e), stage_outputs=(effective_output,))
        self._fail_replay_post_condition(
            shown_err,
            redacted_output,
            redacted_msg,
            effects,
            prot_ok,
            base_json_fn,
        )

    print(f"  Message: {redacted_msg}")
    if post_passed:
      print("  Post-condition: PASSED")
    print("  Output:\n" + json.dumps(redacted_output, indent=2, sort_keys=True))
    self._last_json_result = base_json_fn(
        "REPLAYED",
        output=redacted_output,
        message=redacted_msg,
        post_condition_passed=post_passed,
        effects=effects,
        protected_paths_verified=prot_ok,
    )
