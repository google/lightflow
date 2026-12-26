# Lightflow Integration Guide for Claude Code & Claude Desktop

See [`AGENTS.md`](./AGENTS.md) for the shared Lightflow CLI commands,
`operator_action` (`exit 2`), `resume`/`replay`/`rewind`, `protected_paths` R&D
hygiene, and `repeat_until` rules (read `./AGENTS.md` before running or
authoring Lightflow commands if not loading the plugin via `--plugin-dir`, since
Claude Code auto-loads `CLAUDE.md` only), and
[`docs/reference.md`](./docs/reference.md) for the complete manifest and
exit-code specification. This file covers Claude-specific setup and
`subagent_action` mapping.

## Plugin & Scaffolding Setup

-   Load the bundled skills (`run_lightflows` and `create_lightflows`) natively
    in Claude Code via `.claude-plugin/plugin.json` by passing
    `--plugin-dir /path/to/lightflow`.
-   When asked to build a new workflow, scaffold it with the built-in
    meta-workflow: `lightflow start
    --lightflow=/path/to/lightflow/examples/create_lightflow
    --log_id=scaffold_<name>` (`python3 -m lightflow` is equivalent whenever
    `lightflow` is not on `PATH`).

## Mapping `subagent_action` (`exit 6`) to Claude Code `Agent`

Exit `6` (`DISPATCHED`) is **not** a human gate — proceed autonomously and do
**not** run the subagent task inline in the main conversation. Read the printed
`dispatch_<id>.json` manifest and spawn one isolated Claude Code `Agent`
subagent per stage (in parallel when a batch lists multiple stages):

-   **`toolset`**: `READ_WRITE` (default) uses full edit/shell tools;
    `READ_ONLY` maps to `Explore` / read-only tools only; `NONE` uses pure
    reasoning with no tool calls (inline any listed `context_files` into the
    subagent prompt, capped at 128 KiB total).
-   **`context_files`**: Pass resolved paths for `READ_WRITE` / `READ_ONLY`
    subagents to read directly.
-   **`workspace`**: `branch` maps to `isolation="worktree"`; `branch` and
    `share` workspaces are ephemeral — commit/push or return patches in the JSON
    output before exiting.
-   **`subagent_type` / `model` / `inherit_context`**: Forward `subagent_type`
    and `model` when set; start from a clean slate by default
    (`inherit_context: false`) and attach only a concise parent summary when
    `true`.
-   **Receipts & Resume**: Write each stage's result atomically to
    `<batch_dir>/result_<stage>.json` (`{"stage_name": "...", "dispatch_id":
    "...", "status": "COMPLETED", "output": {...}}`, or
    `"status": "FAILED", "error": "..."`), then run bare
    `lightflow resume --log_id=<id>` (or submit a single stage directly via
    `lightflow resume --log_id=<id> --stage=<name> --payload='{...}'` /
    `--status=FAILED --error='...'`). Stages with `max_repairs > 0`
    automatically re-dispatch (`exit 6`) on `json_schema` or `post_condition`
    failure; `protected_paths` tamper failures exit `1` immediately and never
    auto-repair.
