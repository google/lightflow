# Lightflow Integration Guide for Claude Code & Claude Desktop

When orchestrating multi-step workflows with side effects (e.g., database
migrations, API batch modifications, code deployments, or multi-stage reports),
use **Lightflow** to guarantee topological execution order, atomic state
checkpoints, and human-in-the-loop approval gates.

## CLI Commands

When working via the bash tool in Claude Code (`python3 -m lightflow` is
equivalent to `lightflow` whenever the console script is not on `PATH`):

```bash
# 1. Validate manifest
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
    approval, and do **not** answer `subagent_action` stages inline in the main
    conversation. Read the printed `dispatch_<id>.json` manifest and spawn one
    isolated Claude Code `Agent` subagent per stage (in parallel when a batch
    lists multiple stages):
    -   `toolset`: `READ_WRITE` (default) uses full edit/shell tools;
        `READ_ONLY` maps to `Explore` / read-only tools only; `NONE` uses pure
        reasoning with no tool calls (inline any listed `context_files` into the
        subagent prompt, capped at 128 KiB).
    -   `context_files`: pass the resolved paths for `READ_WRITE` / `READ_ONLY`
        subagents to read directly.
    -   `workspace`: `branch` maps to `isolation="worktree"`; `share` / `branch`
        workspaces are ephemeral — commit/push or return patches in the JSON
        output before exiting.
    -   `subagent_type` / `model`: forward if specified in the manifest.
    -   `inherit_context`: clean slate by default (`false`); when `true`, attach
        a concise summary of relevant parent conversation context.
    -   Write each stage's result atomically to
        `<batch_dir>/result_<stage>.json` (`{"stage_name": "...", "dispatch_id":
        "...", "status": "COMPLETED", "output": {...}}`, or
        `"status": "FAILED", "error": "..."`), then run bare
        `lightflow resume --log_id=<id>`. For a single stage you may
        alternatively call
        `lightflow resume --log_id=<id> --stage=<name> --payload='{...}'` (or
        `--status=FAILED --error='...'`). If a stage declares `max_repairs > 0`
        and a receipt fails `json_schema` or `post_condition`, `resume`
        automatically re-dispatches with failure feedback and exits `6` again
        until valid or exhausted. Tamper failures under `protected_paths` never
        auto-repair and fail immediately (`exit 1`); revert/inspect the modified
        files and run `resume` to re-arm.
-   **Prefer `resume` over `start --force` after failures**: Lightflow's
    append-only `Passport` preserves completed stages so side effects are never
    duplicated. Fix the failing action and call `resume` (edits to the manifest
    or action files between checkpoints are logged as `PROGRAM_CHANGED` and
    proceed cleanly). For bounded `repeat_until` loops (expanded to
    `<loop>__<i>__<inner>` stages plus collector `<loop>`), if a loop exhausts
    `max_iterations` under `on_max_iterations: FAIL`, bump `max_iterations` (and
    any `iteration_vars` lists) in the manifest and call `resume` to continue
    from pass `N+1` without repeating completed passes.
