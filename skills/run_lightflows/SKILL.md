---
name: run_lightflows
description: Executes, inspects, and resumes existing Lightflow DAG workflows via CLI (`lightflow`, or the equivalent `python3 -m lightflow`). Use when asked to run, dry-run, check status, visualize, resolve an `operator_action` human-in-the-loop checkpoint (`EXIT_CODE=2`), handle a `subagent_action` dispatch (`EXIT_CODE=6`), or recover a failed Lightflow run without authoring a new workflow. Run `start` directly without pre-reading the manifest or `actions.py`.
---

# Running & Resuming Lightflow Workflows (`run_lightflows`)

> **Authoring new workflows?** Read `create_lightflows` instead.

## Fast-Path Rules

1.  **Read only `SKILL.md`, then run `start` directly**: do **not** read
    `lightflow.yaml`, `actions.py`, or `README.md` first. The CLI compiles the
    manifest and prints any gate's `Instructions`, `Payload Schema`, and the
    exact `Resume with:` command. `--lightflow=<path>` accepts a manifest file
    or its directory.
2.  **Skip redundant `status` calls & chain cleanup**: when `start` or `resume`
    exits `0` (`Lightflow completed successfully!`), do **not** run `status`
    (each `subagent_action` prints a redacted `Output:` preview on `stdout`;
    call `status --verbose` only if a preview is truncated and you need the full
    JSON). If asked to clean up afterwards, chain `start ... && cleanup ...`
    (`&&` stops naturally at an `EXIT_CODE=2` gate).

## 1. Commands

`python3 -m lightflow` is equivalent to `lightflow` when the console script is
not on `PATH`. Runs remember their manifest, so `status`, `resume`, `visualize`,
and `cleanup` need only `--log_id`; if the manifest file moved, pass
`--lightflow=<new path>` once to `status` or `resume` and it is re-recorded.

```bash
lightflow start --lightflow=<dir_or_manifest> --log_id=<run_id> [--state_dir=<dir>] [--payload='{...}' | --payload=@file.json] [--max_concurrency=<1..64>] [--max_poll_wait_seconds=<N>]
lightflow dry_run --lightflow=<dir_or_manifest> [--state_dir=<dir>] [--payload='{...}'] [--max_concurrency=<1..64>]  # preview DAG, expressions, schemas, and outputs-only isolation (or `start ... --dry_run`)

# Resolve a paused gate once its Instructions are satisfied (APPROVE sets approved=true itself;
# pass --max_concurrency=<1..N> on parallel manifests to throttle down, 1 to serialize; cannot exceed manifest ceiling)
lightflow resume --log_id=<id> --stage=<gate_stage> --resolution=APPROVE [--payload='{...}' | --payload=@file.json] [--max_concurrency=<1..64>]
lightflow resume --log_id=<id> --stage=<gate_stage> --resolution=REJECT --comment="..."   # runs rollback_action; dependents are blocked

# Submit a dispatched (or failed) subagent_action stage manually (advances automatically), ingest its on-disk receipt (`--stage=<name>` without `--payload`), report failure, re-dispatch a failed receipt in one step, or run bare `resume` after receipts are written
lightflow resume --log_id=<id> --stage=<subagent_stage> --payload=@result.json   # preferred when JSON contains quotes; --payload='{...}' also works
lightflow resume --log_id=<id> --stage=<subagent_stage>                         # ingests ready on-disk receipt(s) and continues
lightflow resume --log_id=<id> --stage=<subagent_stage> --status=FAILED --error='reason'
lightflow resume --log_id=<id> --stage=<subagent_stage> --redispatch             # ingests ready receipts (preserving siblings) and re-dispatches in one call

# After fixing a failed stage or re-probing a waiting poll (pass --state_dir=<dir> on stateful verbs to relocate state without env vars)
lightflow resume --log_id=<id> [--state_dir=<dir>] [--payload='{...}'] [--max_concurrency=<1..64>] [--max_poll_wait_seconds=<N>]

lightflow status --log_id=<id> [--state_dir=<dir>] [--json]  # one line per stage + receipt status ([COMPLETED]/[FAILED]/[CORRUPT]) + paused gate Instructions/Schema; --verbose adds payload + stamp log
lightflow list [--state_dir=<dir>] [--json]            # every saved run: log ID, lightflow, state, last activity, manifest
lightflow visualize --log_id=<id> [--state_dir=<dir>] --output=viz.html
lightflow cleanup --log_id=<id> [--state_dir=<dir>]    # deletes saved state and local subagent dispatch bundles; workflow artifacts on disk are untouched
```

> Append `--json` to any subcommand to emit a single secret-redacted JSON
> envelope (`schema_version: 1`) on `stdout` while routing human banners and
> action stdout to `stderr` (exit codes `0`–`6` and `130` unchanged).

## 2. Exit Codes & Governance

-   **`0` COMPLETED**: done; report the stage outputs printed to `stdout`.
-   **`6` DISPATCHED (`subagent_action`)**: **not** a human gate — proceed
    autonomously and follow the printed handoff instead of answering inline.
    Never run `run_<id>.py` with `python3` (use `run_workflow` on Antigravity;
    on Claude Code / Codex / other hosts read `dispatch_<id>.json`, spawn
    isolated subagent(s) honoring `toolset`, `context_files`, `workspace`, and
    `inherit_context`, and write atomic `<batch_dir>/result_<stage>.json`
    receipts (`{"dispatch_id": "...", "stage_name": "...", "status":
    "COMPLETED"|"FAILED", "output": {...}|"error": "..."}`) or submit via
    `--stage=<name> --payload=@result.json` / `--payload='{...}'`), then run
    bare `lightflow resume --log_id=<id>` (bare `resume` is only needed after
    receipts or `run_workflow`; `--stage=... --payload=...` advances
    automatically). If a stage declares `max_repairs > 0` and a receipt fails
    `json_schema` or `post_condition`, `resume` automatically re-dispatches with
    feedback and exits `6` again until valid or exhausted (`protected_paths`
    tamper failures fail immediately with exit `1` and are never auto-repaired).
    If a receipt failed externally (`status` marks it `[FAILED: ...]`),
    re-dispatch in one step with
    `lightflow resume --log_id=<id> --stage=<name> --redispatch` (preserves
    sibling `COMPLETED` receipts; aborts on missing receipts, `protected_paths`
    tamper, failed/skipped rollback, or exhausted `max_repairs`). Pass
    `--state_dir=<dir>` on stateful verbs (`start`, `resume`, `status`, `list`,
    `cleanup`, `dry_run`, `visualize`) instead of `LIGHTFLOW_STATE_DIR` to embed
    the state path directly in printed resume commands. Custom
    `LIGHTFLOW_DISPATCH_DIR` roots are remembered per run in
    `<state_dir>/.dispatch_root`, so subsequent `status`, `resume`, and
    `cleanup` calls find receipts even when `LIGHTFLOW_DISPATCH_DIR` is unset.
    See
    [docs/reference.md](https://github.com/google/lightflow/blob/main/docs/reference.md)
    for details.
-   **`2` SUSPENDED at an `operator_action`**: follow the printed
    `Instructions`, then `resume` with a payload matching the `Payload Schema`.
    `--resolution=APPROVE` validates `--payload` against `json_schema` and any
    stage `post_condition`; on failure the gate stays paused, so fix the payload
    and re-run (`status` reprints the schema in a new conversation).
-   **`1` FAILED or REJECTED**: the footer names the root cause and the exact
    `resume` command. Fix the cause, then `resume` (edits to the manifest or
    action files since the last checkpoint are logged as `PROGRAM_CHANGED` and
    proceed cleanly) — **never `start --force`**, which discards completed
    stages and is only for rerunning a *completed* run from scratch. A rejected
    gate (`🛑`) is terminal unless deliberately re-opened:
    `resume --stage=<gate> --resolution=APPROVE --payload='{...}'` decides again
    in one call; a bare `resume --stage=<gate>` only re-opens it.
-   **`status` exits like the run**: `0` completed · `1` failed, rejected,
    interrupted, or queued for repair · `6` dispatched (`subagent_action`) · `2`
    paused · `3` no saved state · `4` running in another process (wait; don't
    `resume`) · `5` waiting: a `polling_policy` stage yielded before its
    condition was met, nothing is broken — surface any printed `Instructions:`
    and `resume` once it holds (use `--max_poll_wait_seconds=0` to probe once
    without blocking). Use `--verbose` only when you need the payload, stamp
    log, or Mermaid diagram.
-   **Bounded loops (`repeat_until`)**: Loops expand into stages named
    `<loop>__<i>__<inner>` plus a collector `<loop>` (default `status` collapses
    trailing skipped passes; use `--verbose` or `--json` for every expanded
    stage). If a loop exits `1` because `on_max_iterations: FAIL` was reached,
    increase `max_iterations` (and add matching `iteration_vars` entries if
    used) in the manifest and run `lightflow resume --log_id=<id>` to continue
    from pass `N+1` without re-running completed passes.
