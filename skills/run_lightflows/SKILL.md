---
name: run_lightflows
description: Executes, inspects, and resumes existing Lightflow DAG workflows via CLI (`lightflow`, or the equivalent `python3 -m lightflow`). Use when asked to run, dry-run, check status, visualize, resolve an `operator_action` human-in-the-loop checkpoint (`EXIT_CODE=2`), handle a `subagent_action` dispatch (`EXIT_CODE=6`), or recover a failed Lightflow run without authoring a new workflow. Run `start` directly without pre-reading the manifest or `actions.py`.
---

# Running & Resuming Lightflow Workflows (`run_lightflows`)

> **Authoring new workflows?** Read `create_lightflows` instead.

## Fast-Path Rules

1.  **Read only `SKILL.md`, then run `start` directly**: do **not** read
    `lightflow.yaml`, `actions.py`, or `README.md` first. The CLI compiles the
    manifest and prints any gate's `Instructions`, `Payload Schema`, and exact
    `Resume with:` command. `--lightflow=<path>` accepts a manifest file or its
    directory.
2.  **Skip redundant `status` calls & chain cleanup**: when `start` or `resume`
    exits `0` (`Lightflow completed successfully!`), do **not** run `status`
    (each `subagent_action` prints a redacted `Output:` preview; call
    `status --verbose` only if a preview is truncated). If asked to clean up
    afterwards, chain `start ... && cleanup ...` (`&&` stops naturally at
    `EXIT_CODE=2`).

## 1. Commands

`python3 -m lightflow` is equivalent to `lightflow` when the console script is
not on `PATH`. Runs remember their manifest, so `status`, `resume`, `rewind`,
`replay`, `visualize`, and `cleanup` need only `--log_id` (if the manifest
moved, pass `--lightflow=<new_path>` once to `status` or `resume` to update it).
Pass `--state_dir=<dir>` on any stateful verb instead of `LIGHTFLOW_STATE_DIR`
so printed resume commands embed the state path directly.

```bash
# Start or dry-run (add --max_concurrency=<1..N> to throttle parallel manifests, 1 to serialize, cannot exceed ceiling; --max_poll_wait_seconds=<N> to bound polling)
lightflow start --lightflow=<dir_or_manifest> --log_id=<id> [--state_dir=<dir>] [--payload='{...}' | --payload=@file.json] [--max_concurrency=<N>] [--max_poll_wait_seconds=<N>]
lightflow dry_run --lightflow=<dir_or_manifest> [--state_dir=<dir>] [--payload='{...}'] [--max_concurrency=<N>]  # or `start ... --dry_run`

# Resolve a paused operator_action gate (APPROVE auto-sets approved=true; REJECT runs rollback_action & blocks dependents)
lightflow resume --log_id=<id> --stage=<gate> --resolution=APPROVE [--payload='{...}' | --payload=@file.json] [--max_concurrency=<N>]
lightflow resume --log_id=<id> --stage=<gate> --resolution=REJECT --comment="..."

# Subagent dispatch handoff (manual submit advances automatically; bare `resume` ingests on-disk receipts)
lightflow resume --log_id=<id>                                                    # ingest receipts, retry failed stages, or re-probe waiting polls
lightflow resume --log_id=<id> --stage=<subagent> --payload=@result.json          # manual submit (--payload='{...}' also works)
lightflow resume --log_id=<id> --stage=<subagent>                                 # ingest ready on-disk receipt(s) and continue
lightflow resume --log_id=<id> --stage=<subagent> --status=FAILED --error='...'
lightflow resume --log_id=<id> --stage=<subagent> --redispatch                    # ingest sibling receipts & re-dispatch failed stage in one step

# Pipeline R&D iteration without discarding upstream work
lightflow replay --log_id=<id> --stage=<stage> [--payload='{...}'] [--state_dir=<dir>]    # passport.json untouched; Python action side effects still run
lightflow rewind --log_id=<id> --from_stage=<stage> [--comment="..."] [--state_dir=<dir>]  # follow with `resume`

# Inspect, visualize, and clean up
lightflow status --log_id=<id> [--state_dir=<dir>] [--verbose]
lightflow list [--state_dir=<dir>]
lightflow visualize --log_id=<id> [--state_dir=<dir>] --output=viz.html
lightflow cleanup --log_id=<id> [--state_dir=<dir>]                               # removes state & dispatch bundles; workflow artifacts stay intact
```

> Append `--json` to any subcommand for a single secret-redacted JSON envelope
> (`schema_version: 1`) on `stdout` while routing human banners and action
> stdout to `stderr` (exit codes `0`–`7` and `130` unchanged).

## 2. Exit Codes & Governance

-   **`0` COMPLETED**: Done; report the stage outputs printed to `stdout`.
-   **`6` DISPATCHED (`subagent_action`)**: **Not** a human gate — proceed
    autonomously and do **not** run the subagent task inline.
    -   **Execute the handoff**: Never run `run_<id>.py` with `python3`. On
        Antigravity, invoke `run_workflow` on `run_<id>.py` (auto-chains
        consecutive subagent batches; set
        `LIGHTFLOW_READ_ONLY_SUBAGENT_TYPE=<type>` (never `self`) before
        `start`/`resume` if your host names its read-only subagent differently
        from `research`); check its `Logs` when done — if completed you are
        done, otherwise follow the printed next step. On Claude Code, Codex, or
        other subagent hosts, read `dispatch_<id>.json` and spawn isolated
        subagent(s) honoring `toolset`, `context_files`, `workspace`, `model`,
        and `inherit_context`.
    -   **Return results**: Write atomic `<batch_dir>/result_<stage>.json`
        receipts (`{"dispatch_id": "...", "stage_name": "...", "status":
        "COMPLETED"|"FAILED", "output": {...}|"error": "..."}`) and run bare
        `lightflow resume --log_id=<id>`, or submit directly via
        `--stage=<name> --payload=@result.json` / `--payload='{...}'` (which
        advances automatically without a second `resume`).
    -   **Repairs & failed receipts**: If `max_repairs > 0` and a receipt fails
        `json_schema` or `post_condition`, `resume` automatically re-dispatches
        with feedback (`exit 6`). If a receipt failed externally (`status` marks
        it `[FAILED: ...]`), re-dispatch in one step with
        `resume --log_id=<id> --stage=<name> --redispatch` (preserves sibling
        `COMPLETED` receipts; aborts on missing receipts, `protected_paths`
        tamper, failed/skipped rollback, or exhausted `max_repairs`). Tamper
        failures under `protected_paths` exit `1` immediately and never
        auto-repair.
    -   **Dispatch roots**: Custom `LIGHTFLOW_DISPATCH_DIR` roots are remembered
        in `<state_dir>/.dispatch_root`, so later `status`/`resume`/`cleanup`
        calls find receipts even when the env var is unset. See
        [docs/reference.md](https://github.com/google/lightflow/blob/main/docs/reference.md)
        for full details.
-   **`7` STOPPED_BEFORE_PYTHON**: Paused before a `python_action`,
    `polling_policy`, or `rollback_action` stage; run the printed `resume`
    command in your host shell to continue.
-   **`2` SUSPENDED (`operator_action`)**: Follow the printed `Instructions`
    (wait for human sign-off whenever a human decision is requested — never
    self-approve), then `resume --stage=<gate> --resolution=APPROVE` matching
    the `Payload Schema`. Invalid payloads or failing `post_condition` leave the
    gate paused so you can fix and re-run (`status` reprints the schema in a new
    conversation).
-   **`1` FAILED or REJECTED**: Fix the root cause named in the footer, then run
    `resume` (manifest/action edits since the last checkpoint are logged as
    `PROGRAM_CHANGED` and proceed cleanly) — **never `start --force`**, which
    discards completed stages and is only for re-running a *completed* run from
    scratch. A rejected gate (`🛑`) is terminal unless re-opened:
    `resume --stage=<gate> --resolution=APPROVE --payload='{...}'` decides again
    in one call; bare `resume --stage=<gate>` only re-opens it.
-   **`status` exits like the run**: `0` completed · `1` failed, rejected,
    interrupted, rewound/unfinished (`INCOMPLETE`), or queued for repair · `6`
    dispatched · `2` paused · `3` no saved state · `4` running in another
    process (wait; don't `resume`) · `5` waiting (`polling_policy` yielded
    before its condition held — surface any printed `Instructions:` and `resume`
    once ready; pass `--max_poll_wait_seconds=0` to probe once). Use `--verbose`
    only for the full payload, stamp log, or Mermaid diagram.
-   **Bounded loops (`repeat_until`)**: Loops expand into `<loop>__<i>__<inner>`
    plus collector `<loop>` (default `status` collapses trailing skipped passes;
    use `--verbose` or `--json` for every stage). If a loop exits `1` under
    `on_max_iterations: FAIL`, bump `max_iterations` (and extend any
    `iteration_vars` lists) in the manifest and run
    `lightflow resume --log_id=<id>` to continue from pass `N+1` without
    repeating completed passes.
