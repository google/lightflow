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

"""Partial cache invalidation (`rewind`) for saved Lightflow Passports."""

from __future__ import annotations

from collections.abc import Callable
import difflib
from typing import Optional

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


def _resolve_rewind_roots(
    runner: engine.LightflowEngine,
    ordered_stages: list[str],
    from_stage: str,
) -> list[str]:
  """Resolves `from_stage` to concrete expanded stage root(s)."""
  loop_meta = runner.loop_metadata
  if loop_meta.is_collector(from_stage):
    spec = loop_meta.get_collector(from_stage)
    assert spec is not None
    expanded: list[str] = []
    for _, names in spec.iteration_stage_names:
      expanded.extend(names)
    expanded.append(from_stage)
    return expanded

  if runner.get_stage(from_stage) is not None:
    return [from_stage]

  matching_loops = [
      loop_name
      for loop_name, spec in loop_meta.collectors.items()
      if from_stage in spec.body_stage_names
  ]
  if matching_loops:
    examples = ", ".join(
        f"'{ln}' (whole loop) or '{ln}__1__{from_stage}'"
        for ln in matching_loops
    )
    raise ValueError(
        f"Stage '{from_stage}' is an inner stage of repeat_until loop(s)"
        f" {matching_loops}; pass --from_stage={examples}."
    )

  close = difflib.get_close_matches(from_stage, ordered_stages, n=1, cutoff=0.6)
  hint = f" Did you mean '{close[0]}'?" if close else ""
  raise ValueError(
      f"Unknown stage '{from_stage}'.{hint} Stages in this lightflow:"
      f" {ordered_stages}."
  )


def _apply_rewind_mutations(
    runner: engine.LightflowEngine,
    pm: PassportManager,
    passport: schema.Passport,
    ordered_stages: list[str],
    latest_stamp: dict[str, schema.Stamp],
    *,
    norm_from: str,
    norm_comment: str,
    norm_operator: str,
    workflow_path: str,
    workflow_name: str,
    explicit_manifest: bool,
    rewind_roots_set: set[str],
    rewind_all_ordered: list[str],
    stamped_to_rewind: list[str],
    redact_fn: Callable[[str], str],
) -> tuple[list[str], list[str], list[str], list[str], str]:
  """Appends rewind stamps, clears outputs/snapshots, and saves Passport."""
  warnings: list[str] = []
  active_dispatched = [
      (s, getattr(latest_stamp[s], "dispatch_id", "") or "unknown")
      for s in stamped_to_rewind
      if state_lib.effective_status_name(latest_stamp[s]) == "DISPATCHED"
  ]
  if active_dispatched:
    stage_desc = ", ".join(f"{s} (batch {did})" for s, did in active_dispatched)
    warnings.append(
        redact_fn(
            "Rewound active dispatched subagent stage(s):"
            f" {stage_desc}; any in-flight receipts for those old batch"
            " ID(s) will be ignored on resume."
        )
    )

  session = state_lib.current_operator()
  actor = (
      f"{norm_operator} (via {session})"
      if norm_operator and norm_operator != session
      else session
  )
  comment_suffix = f" ({norm_comment})" if norm_comment else ""

  pre_rewind_stamp_count = len(passport.stamps)
  for stage_name in stamped_to_rewind:
    previous = state_lib.effective_status_name(latest_stamp[stage_name]).title()
    stamp = engine.add_stamp(
        passport,
        stage_name,
        schema.StampStatus.PENDING,
        reason=schema.Stamp.REARMED,
    )
    if stage_name in rewind_roots_set:
      raw_msg = (
          f"Rewound by {actor} (previous status: {previous}){comment_suffix}."
      )
    else:
      raw_msg = (
          f"Rewound by {actor} (cascaded from '{norm_from}';"
          f" previous status: {previous}){comment_suffix}."
      )
    stamp.message = redact_fn(raw_msg)

  for stage_name in rewind_all_ordered:
    if stage_name in passport.protected_path_snapshots:
      del passport.protected_path_snapshots[stage_name]

  cleared_outputs, restored_keys, removed_keys = runner.clear_stages_for_rewind(
      passport,
      rewind_all_ordered,
      stage_order=ordered_stages,
      pre_rewind_stamp_count=pre_rewind_stamp_count,
  )
  if removed_keys and not runner.is_outputs_only_mode():
    warnings.append(
        redact_fn(
            "⚠️ Sequential mode: removed top-level key(s)"
            f" {', '.join(removed_keys)} written by rewound stage(s);"
            " if any were originally passed via initial --payload,"
            " re-supply them via 'resume --payload=...' (or use"
            " max_concurrency > 1 for lossless outputs-only mode)."
        )
    )

  # Validate loop compatibility on the post-rewind passport before writing so
  # max_iterations bumps + rewind succeed atomically while invalid edits to
  # unrewound closed loops fail without disk mutation.
  engine.check_loop_manifest_compatibility(runner.loop_metadata, passport)

  manifest_updated_note = state_lib.record_manifest_path(
      pm,
      passport,
      workflow_path,
      workflow_name,
      explicit=explicit_manifest,
      save=False,
  )
  pm.save_passport(passport)
  if manifest_updated_note:
    print(manifest_updated_note)
  return (
      warnings,
      cleared_outputs,
      restored_keys,
      removed_keys,
      manifest_updated_note,
  )


def _print_rewind_summary(
    *,
    workflow_name: str,
    log_id: str,
    norm_from: str,
    already_rewound: bool,
    manifest_updated_note: str,
    stamped_to_rewind: list[str],
    preserved_stages: list[str],
    restored_keys: list[str],
    warnings: list[str],
    resume_cmd: str,
    env_note: str,
    redact_fn: Callable[[str], str],
) -> None:
  """Prints the human-readable `rewind` summary and next-step command."""
  if already_rewound:
    suffix = (
        "(manifest path updated)"
        if manifest_updated_note
        else "(no changes written)"
    )
    print(
        f"Lightflow '{workflow_name}' (log ID: {log_id}) is"
        f" already rewound from '{norm_from}' {suffix}."
    )
  else:
    print(
        f"Rewound lightflow '{workflow_name}' (log ID:"
        f" {log_id}) from '{norm_from}':"
    )
    print(
        f"  Rewound ({len(stamped_to_rewind)}): {', '.join(stamped_to_rewind)}"
    )
    if preserved_stages:
      print(
          f"  Preserved ({len(preserved_stages)}):"
          f" {', '.join(preserved_stages)}"
      )
    if restored_keys:
      print(
          f"  Restored top-level key(s): {redact_fn(', '.join(restored_keys))}"
      )
    for warn in warnings:
      print(f"  {warn}")
  print(f"\nContinue with:\n  {resume_cmd}")
  if env_note:
    print(env_note)


class RewindMixin(state_lib.CLIRunnerHost):
  """Mixin providing `rewind` partial cache invalidation on the CLI runner."""

  def rewind(
      self,
      lightflow: str = "",
      log_id: str = "",
      from_stage: str = "",
      comment: Optional[str] = None,
      operator: Optional[str] = None,
      *,
      state_dir: Optional[str] = None,
      workflow: Optional[str] = None,
  ) -> None:
    """Rewinds a saved run from `--from_stage` and its downstream dependents.

    Preserves completed upstream stages while appending `PENDING` (`REARMED`)
    audit stamps, clearing outputs (and restoring earlier top-level keys in
    sequential mode), and dropping stale `protected_path_snapshots` for
    `--from_stage` and all of its transitive dependents. Does not execute
    stages; run `resume --log_id=<id>` afterward to continue from
    `--from_stage`.

    Args:
      lightflow: Path to the manifest; inferred from the Passport if omitted.
      log_id: Run identifier to rewind.
      from_stage: Stage (or outer `repeat_until` loop name, or expanded inner
        stage `<loop>__<i>__<inner>`) to invalidate along with all downstream
        dependents.
      comment: Optional audit comment recorded on the rewind stamps.
      operator: Optional operator identity; defaults to the current user.
      state_dir: Explicit state root directory (overrides
        `$LIGHTFLOW_STATE_DIR`).
      workflow: Deprecated alias for `lightflow`.

    Raises:
      ValueError: Missing/unknown arguments or unstarted `--from_stage`.
      LightflowStateNotFoundError: No saved state exists for `log_id` (exit 3).
      LightflowRunningError: Another process holds the run's lock (exit 4).
      engine.EngineError: Manifest compilation or loop compatibility failure.
    """
    norm_log_id = state_lib.validate_string_flag("log_id", log_id)
    if not norm_log_id:
      raise ValueError(
          "Missing required '--log_id'. Usage: lightflow rewind --log_id=<id>"
          " --from_stage=<stage> (see 'list' for saved runs)."
      )
    norm_from = state_lib.validate_string_flag("from_stage", from_stage)
    if not norm_from:
      raise ValueError(
          "Missing required '--from_stage'. Usage: lightflow rewind"
          " --log_id=<id> --from_stage=<stage>"
      )
    norm_comment = state_lib.validate_string_flag("comment", comment)
    norm_operator = state_lib.validate_string_flag("operator", operator)
    norm_lightflow = state_lib.validate_string_flag("lightflow", lightflow)
    norm_workflow = state_lib.validate_string_flag("workflow", workflow)
    norm_state_dir = state_lib.validate_log_id_with_state_dir(
        norm_log_id, state_dir
    )
    pm = self._make_passport_manager(norm_log_id, state_dir=norm_state_dir)

    try:
      with pm.lock(exclusive=True, remove_if_uninitialized=True):
        passport = pm.load_passport()
        if not passport:
          self._last_json_result, err = state_lib.build_not_found_error(
              pm, norm_log_id, norm_state_dir, context="rewind"
          )
          raise err

        explicit_manifest = bool(norm_lightflow or norm_workflow)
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

        rewind_roots = _resolve_rewind_roots(runner, ordered_stages, norm_from)
        rewind_roots_set = set(rewind_roots)
        rewind_all_set = set(rewind_roots)
        for root in rewind_roots:
          rewind_all_set.update(runner.get_downstream_dependents(root))
        engine.check_shrunk_loop_orphans(
            runner.loop_metadata,
            passport,
            disallowed_completed_loops=rewind_all_set,
        )
        rewind_all_ordered = [s for s in ordered_stages if s in rewind_all_set]

        latest_stamp = engine.latest_stamps_by_stage(passport.stamps)
        if not any(r in latest_stamp for r in rewind_roots):
          raise ValueError(
              f"Stage '{norm_from}' has not started yet (no recorded stamp to"
              " rewind). Run 'resume' to continue."
          )

        stamped_to_rewind = [s for s in rewind_all_ordered if s in latest_stamp]
        preserved_stages = [
            s
            for s in ordered_stages
            if s in latest_stamp and s not in rewind_all_set
        ]

        pre_payload = engine.payload_to_dict(passport.payload)
        pre_outputs = pre_payload.get(engine.STAGE_OUTPUTS_KEY)
        has_residual_outputs = isinstance(pre_outputs, dict) and any(
            s in pre_outputs for s in rewind_all_ordered
        )
        has_residual_snapshots = any(
            s in passport.protected_path_snapshots for s in rewind_all_ordered
        )
        already_rewound = (
            all(
                engine.is_rearmed_stamp(latest_stamp[s])
                and not engine.is_subagent_redispatch_stamp(latest_stamp[s])
                for s in stamped_to_rewind
            )
            and not has_residual_outputs
            and not has_residual_snapshots
        )

        warnings: list[str] = []
        cleared_outputs: list[str] = []
        restored_keys: list[str] = []
        removed_keys: list[str] = []
        manifest_updated_note = ""

        def _redact(text: str) -> str:
          return engine.redact_text_multi(
              text,
              (pre_payload,),
              runner.lightflow.secret_keys,
              extra_secret_values=runner.static_secret_values,
          )

        if already_rewound:
          engine.check_loop_manifest_compatibility(
              runner.loop_metadata, passport
          )
          manifest_updated_note = state_lib.record_manifest_path(
              pm,
              passport,
              workflow_path,
              workflow_proto.name,
              explicit=explicit_manifest,
              save=True,
          )
        else:
          (
              warnings,
              cleared_outputs,
              restored_keys,
              removed_keys,
              manifest_updated_note,
          ) = _apply_rewind_mutations(
              runner,
              pm,
              passport,
              ordered_stages,
              latest_stamp,
              norm_from=norm_from,
              norm_comment=norm_comment,
              norm_operator=norm_operator,
              workflow_path=workflow_path,
              workflow_name=workflow_proto.name,
              explicit_manifest=explicit_manifest,
              rewind_roots_set=rewind_roots_set,
              rewind_all_ordered=rewind_all_ordered,
              stamped_to_rewind=stamped_to_rewind,
              redact_fn=_redact,
          )

        post_latest = engine.latest_stamps_by_stage(passport.stamps)
        post_part = state_lib.partition_stages_by_status(
            ordered_stages, post_latest
        )
        post_run_state = state_lib.run_state(ordered_stages, passport.stamps)
        resume_cmd = state_lib.continue_command(
            runner,
            pm.workflow_id,
            include_lightflow=not passport.lightflow_path,
        )
        env_note = status_view_lib.env_preservation_note(
            explicit_state_dir=bool(norm_state_dir),
            include_dispatch_dir=status_view_lib.workflow_has_subagent_stages(
                runner.lightflow
            ),
            state_dir=pm.resolved_path,
        )
        _print_rewind_summary(
            workflow_name=workflow_proto.name,
            log_id=pm.workflow_id,
            norm_from=norm_from,
            already_rewound=already_rewound,
            manifest_updated_note=manifest_updated_note,
            stamped_to_rewind=stamped_to_rewind,
            preserved_stages=preserved_stages,
            restored_keys=restored_keys,
            warnings=warnings,
            resume_cmd=resume_cmd,
            env_note=env_note,
            redact_fn=_redact,
        )

        self._record_passport_json_result(
            runner,
            ordered_stages,
            passport,
            pm,
            state="REWOUND",
            resume_command=resume_cmd,
            env_note=env_note,
        )
        assert self._last_json_result is not None
        self._last_json_result.update({
            "run_state": post_run_state,
            "from_stage": norm_from,
            "already_rewound": already_rewound,
            "rewound_stages": [] if already_rewound else stamped_to_rewind,
            "preserved_stages": preserved_stages,
            "cleared_outputs": cleared_outputs,
            "restored_top_level_keys": [_redact(k) for k in restored_keys],
            "removed_top_level_keys": [_redact(k) for k in removed_keys],
            "warnings": warnings,
            "dispatched_remaining": list(post_part.dispatched),
        })
    except LightflowRunningError as e:
      raise LightflowRunningError(
          f"Cannot rewind log ID '{norm_log_id}' because the lightflow is"
          " currently running (exit 4). Wait for it, then retry."
      ) from e
