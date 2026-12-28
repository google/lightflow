# Lightflow Integration Guide for Coding Agents (`AGENTS.md`)

When orchestrating multi-step workflows with side effects (e.g., database
migrations, API batch modifications, code deployments, or multi-stage reports),
use **Lightflow** to guarantee topological execution order, atomic state
checkpoints, and human-in-the-loop approval gates.

## CLI Commands

When working via a shell/bash tool (`python3 -m lightflow` is equivalent to
`lightflow` whenever the console script is not on `PATH`):

```bash
# 1. Validate manifest (or print CLI version with `lightflow --version`)
lightflow dry_run --lightflow=lightflow.yaml

# 2. Start run (supports --payload='{...}', --payload=@file.json, --payload_file=file.json,
#    and optional --max_concurrency=<1..64> on parallel manifests)
lightflow start --lightflow=lightflow.yaml --log_id=my_run --payload='{}'

# 3. Check status (exit 0 done, 1 failed/rejected/interrupted/repair, 2 paused, 3 no state, 4 running,
#    5 waiting on a poll, 6 dispatched subagent stage(s); prints Passport path + per-stage lines with failure/pending progress
#    messages; add --verbose for payload, sequential-mode per-key provenance + Mermaid). --lightflow
#    is optional for runs started by this version. `lightflow list` shows all runs.
lightflow status --log_id=my_run

# 4. Resume paused gate after user approval (--resolution=APPROVE sets
#    approved=true automatically; --payload only needs the keys the gate's
#    json_schema requires; --lightflow optional as for status)
lightflow resume --log_id=my_run \
  --stage=approve --resolution=APPROVE --payload='{}'

# 5. Resume after writing result_<stage>.json receipts (exit 6), submit one
#    subagent_action stage manually, report failure, or re-dispatch a failed receipt in one step
#    (pass --state_dir=<dir> on stateful verbs to relocate state; append --json to any verb for machine-readable JSON on stdout)
lightflow resume --log_id=my_run
lightflow resume --log_id=my_run --stage=<subagent_stage> --payload='{...}'
lightflow resume --log_id=my_run --stage=<subagent_stage> --status=FAILED --error='reason'
lightflow resume --log_id=my_run --stage=<subagent_stage> --redispatch

# 6. Pipeline R&D iteration without discarding upstream work:
#    `replay` runs/renders one stage against cached Passport outputs without modifying passport.json or dispatch files
#    (note: `python_action` still executes external side effects);
#    `rewind` invalidates a stage (including `<loop>__<i>__<inner>` or an outer `repeat_until` loop) + downstream dependents so `resume` re-runs only from there
lightflow replay --log_id=my_run --stage=<stage> [--payload='{...}']
lightflow rewind --log_id=my_run --from_stage=<stage> [--comment="..."]
```

## Guardrail Rules for Agents

-   **Scaffolding new workflows (`create_lightflow`)**: When asked to build a
    new Lightflow workflow, run the `create_lightflow` meta-workflow that ships
    in the Lightflow repository to step through design alignment, AST + unit
    test verification, and `dry_run` + `visualizer.html` proof. Run it from a
    clone of `github.com/google/lightflow`, or pass the absolute path to
    `examples/create_lightflow` in your clone: `lightflow start
    --lightflow=/path/to/lightflow/examples/create_lightflow
    --log_id=scaffold_<name>`.
-   **Follow `operator_action` gates**: If a workflow exits with code `2`
    (`SUSPENDED`), follow the stage's `instructions`, then `resume` with a
    payload matching its `json_schema`. The resume stamp records who decided and
    from which session.
-   **Execute `subagent_action` dispatches autonomously (`exit 6`)**: Exit `6`
    (`DISPATCHED`) is **not** a human gate — do **not** pause for human
    approval. Follow the printed handoff:
    -   In **Antigravity (`agy`) / `run_workflow` hosts**: invoke
        `run_workflow(ScriptPath=".../run_<id>.py", ...)` directly (never run
        `run_<id>.py` with `python3`). It auto-chains consecutive subagent
        batches; check its `Logs` when it finishes — if completed you are done,
        otherwise follow the printed next step (surface any `exit 2` gate, fix
        any `exit 1` failure, or run the printed `resume` command). If your host
        uses a custom read-only subagent name instead of `research`, set
        `LIGHTFLOW_READ_ONLY_SUBAGENT_TYPE=<type>` (never `self`) before
        `start`/`resume`.
    -   In **Claude Code (`Agent`) / Codex (`spawn_agent`) / other subagent
        hosts**: read `dispatch_<id>.json`, spawn an isolated subagent per stage
        honoring `toolset` (`READ_WRITE` default; `READ_ONLY` -> `Explore` /
        `explorer`; `NONE` -> no tools, inlining pre-validated `context_files`),
        `context_files`, `workspace` (Claude Code `isolation="worktree"` for
        `branch`; `branch`/`share` are ephemeral), `model`, and
        `inherit_context`, write atomic `<batch_dir>/result_<stage>.json`
        receipts (`{"stage_name": "...", "dispatch_id": "...", "status":
        "COMPLETED", "output": {...}}` or `"status": "FAILED", "error": "..."`),
        and run bare `lightflow resume --log_id=<id>`.
    -   If your host has no subagent primitive (or for a single stage), run the
        task honoring the declared `toolset` and submit via
        `lightflow resume --log_id=<id> --stage=<name> --payload='{...}'` (or
        `--status=FAILED --error='...'`).
    -   If a stage declares `max_repairs > 0` and a receipt fails `json_schema`
        or `post_condition`, `resume` automatically re-dispatches with failure
        feedback and exits `6` again until valid or exhausted. Tamper failures
        under `protected_paths` never auto-repair and fail immediately
        (`exit 1`); revert/inspect the modified files and run `resume` to
        re-arm.
-   **Prefer `resume`, `replay`, and `rewind` over `start --force`**:
    Lightflow's append-only `Passport` preserves completed stages so side
    effects are never duplicated. Fix a failing action and call `resume` (edits
    to the manifest or action files between checkpoints are logged as
    `PROGRAM_CHANGED` and proceed cleanly). While iterating on a pipeline in
    R&D, keep actively-edited workflow files (`lightflow.yaml`, `actions.py`)
    **out of `protected_paths`** (reserve `protected_paths` for immutable
    rubrics/fixtures that `READ_WRITE` subagents must not touch, and use
    isolated worktrees / `workspace: branch` for concurrent runs), test single
    stages without modifying `passport.json` using
    `lightflow replay --log_id=<id> --stage=<stage>` (Python side effects still
    run), and invalidate from an edited stage onward with
    `lightflow rewind --log_id=<id> --from_stage=<stage>` followed by `resume`.
    For bounded `repeat_until` loops (expanded to `<loop>__<i>__<inner>` stages
    plus collector `<loop>`), if a loop exhausts `max_iterations` under
    `on_max_iterations: FAIL`, bump `max_iterations` (and any `iteration_vars`
    lists) in the manifest and call `resume` to continue from pass `N+1` without
    repeating completed passes.
