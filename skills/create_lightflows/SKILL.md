---
name: create_lightflows
description: Guides the design, authoring, compilation, and verification of new Python DAG workflows using Lightflow (YAML or JSON), including `python_action`, `operator_action`, `polling_policy`, `subagent_action`, `repeat_until`, and `max_concurrency`. Use when building a new multi-stage pipeline, authoring `actions.py` and `lightflow.yaml`, or scaffolding a workflow with the `create_lightflow` meta-workflow. For merely running or resuming an existing workflow, use `run_lightflows` instead.
---

# Creating Lightflow Workflows (`create_lightflows`)

Lightflow compiles local multi-step agent/human workflows into a static DAG
(`lightflow.yaml` / `.json`) backed by an append-only `passport.json` ledger,
AST-checked CEL-lite expressions, and selective subgraph recovery.

> **Only running or resuming an existing workflow?** Read `run_lightflows`
> instead. For exhaustive field bounds and runtime edge cases, see
> [docs/reference.md](https://github.com/google/lightflow/blob/main/docs/reference.md).

## 1. Scaffolding via `create_lightflow` (3-Phase Meta-Workflow)

When building a new workflow from scratch, run the bundled 3-phase meta-workflow
from your clone of `github.com/google/lightflow` (`python3 -m lightflow` is
equivalent whenever `lightflow` is not on `PATH`):

```bash
lightflow start \
  --lightflow=/path/to/lightflow/examples/create_lightflow \
  --log_id=scaffold_<workflow_name>
```

1.  **`align_on_design`** (`operator_action`): Align on stage boundaries (one
    side effect per stage), gates, subagent stages, and
    `payload.outputs.<stage>` keys.
2.  **`implement_and_test_actions` → `verify_actions`**: Write `actions.py` +
    unit tests; Lightflow verifies AST signatures, JSON-serializable
    `(dict, str)` return contracts, and `unittest`.
3.  **`draft_and_explain_manifest` → `prove_manifest_dry_run`**: Write
    `lightflow.yaml`; Lightflow compiles the DAG, cross-checks every
    `payload.outputs.<stage>` reference against `run_after`, runs `dry_run`, and
    generates `visualizer.html`.

## 1b. Starting From an Existing `SKILL.md`

Translate a prose checklist mechanically by classifying each step:

A step that…                                           | becomes           | why
------------------------------------------------------ | ----------------- | ---
runs a command, API call, transform, or file write     | `python_action`   | deterministic, testable, retryable
needs isolated LLM reasoning with scoped files & tools | `subagent_action` | fresh subagent (`exit 6`), `toolset`, schema & redaction
iteratively builds, tests, reviews, and fixes to a bar | `repeat_until`    | statically unrolled passes with early exit & collector
needs a human or main-thread operator decision         | `operator_action` | halts (`exit 2`), records operator & session

Keep the `SKILL.md`, replacing its prose step list with
`lightflow start --lightflow=<dir>` and the exit-code rules from
`skills/run_lightflows/SKILL.md`.

## 2. Manifest Blueprint (`lightflow.yaml`)

`python_import` resolves both manifest-relative paths (`actions.fetch_metrics`
for sibling `actions.py`) and installed packages:

```yaml
name: release_verification_pipeline
description: Fetch metrics, pause for operator review, and publish report.
strict_expressions: true
# max_concurrency: 4          # optional 2..64; requires strict_expressions: true
secret_keys: [api_token]      # redacted across CLI, status, dry_run, visualizer & subagents

actions:
  - id: fetch_metrics
    python_import: actions.fetch_metrics
  - id: publish_report
    python_import: actions.publish_report
  - id: cleanup_temp
    python_import: actions.cleanup_temp

stages:
  - name: fetch
    timeout_seconds: 60
    python_action:
      action_id: fetch_metrics
      static_kwargs: {limit: 500}
    retry_policy: {max_attempts: 3, initial_backoff_seconds: 5, backoff_multiplier: 2.0}
    rollback_action: {action_id: cleanup_temp}

  - name: approve
    run_after: [fetch]
    operator_action:
      instructions_template: "Ready to publish: ${payload.outputs.fetch.summary}"
      json_schema:
        type: object
        required: [approved]
        properties: {approved: {type: boolean}}

  - name: publish
    run_after: [approve]
    run_if: "payload.outputs.approve.approved == true"
    effects: ["write:report.md"]
    python_action: {action_id: publish_report}

  - name: always_cleanup
    run_after: [publish]
    trigger_rule: ALL_DONE
    python_action: {action_id: cleanup_temp}
```

## 3. Core Authoring Rules

### Python Actions (`actions.py`)

```python
from typing import Any


def fetch_metrics(
    payload: dict[str, Any],
    dry_run: bool = False,
    **static_kwargs: Any,
) -> tuple[dict[str, Any], str]:
  limit = static_kwargs.get("limit", 100)
  if dry_run or payload.get("dry_run"):
    return {"row_count": 0, "summary": "0 rows (dry run)"}, "[DRY RUN] Skipped"
  return {"row_count": limit, "summary": f"{limit} rows"}, "Fetched metrics"
```

-   **One side effect per stage**: Separate reads/compute from writes so
    `resume` never duplicates completed work; make write stages idempotent or
    attach `rollback_action`. Keep `ALL_DONE` cleanup stages idempotent (they
    re-run if a failed path is later resumed).
-   **Consistent JSON-serializable deltas**: Every code path (including offline
    tests) must return the same dict keys so downstream expressions never crash.
    Return only new/changed keys (or mutate `payload` in place — it is a
    `TrackedPayload`); avoid shallow copies like `{**payload, "k": v}`.
-   **Dry-run simulation**: Accept `dry_run: bool = False` in actions or set
    declarative `dry_run_output` on `python_action` / `poll_tick_action`
    (precedence: `dry_run --payload` `outputs.<stage>` seed > `dry_run_output` >
    `dry_run=True`; disallowed on `rollback_action`, no reserved `"outputs"`
    key).

### Expressions, Namespaces & Branching

-   **Always set `strict_expressions: true`** so misspelled/missing keys fail
    loudly instead of silently evaluating to `null`. Guard optional keys with
    `has(payload.outputs.gate.note)`.
-   **Read `payload.outputs.<stage>.<key>`**: Every stage reading
    `payload.outputs.<upstream>` must depend on `<upstream>` in `run_after`
    (`post_condition` may also read `payload.outputs.<self>`). `"outputs"` is a
    reserved top-level key (`start --payload` cannot set it); `"__program__"` is
    a reserved stage name.
-   **Prefer `*_template` fields for prose**: Use `instructions_template`,
    `prompt_template`, `role_template`, and `waiting_instructions_template` with
    `${...}` CEL interpolation (bare `$14.2M` is literal; escape `${` as `$${`).
-   **Joining branches**: After complementary `run_if` branches, set
    `trigger_rule: NONE_FAILED` on the join stage (`ALL_SUCCESS` skips it;
    `ALL_DONE` runs even after failure). Inspect ancestor outcomes with
    `succeeded('s')`, `skipped('s')`, `failed('s')`, or `stage_status('s')`
    (literal transitive `run_after` ancestors only).

### Stage Patterns & Guardrails

-   **Polling (`polling_policy`)**: Put the tick action under `poll_tick_action`
    (not stage-level `python_action`), set `condition` reading
    `payload.outputs.<self>`, `interval_seconds`, `timeout_seconds` and/or
    `max_attempts`, and optional `waiting_instructions_template`:

    ```yaml
    - name: await_job
      run_after: [submit_job]
      polling_policy:
        condition: "payload.outputs.await_job.status == 'READY'"
        waiting_instructions_template: "Inspect job at ${payload.outputs.await_job.url}"
        interval_seconds: 5
        timeout_seconds: 600
        poll_tick_action: {action_id: check_job}
    ```

-   **Parallel fan-out (`max_concurrency: 2..64`)**: Requires
    `strict_expressions: true` and runs in **outputs-only mode** (stages write
    only to `payload.outputs.<stage>` and see only `run_after` ancestors;
    actions must be thread-safe). Throttle down per run with
    `--max_concurrency=<1..N>` (`1` debugs sequentially). See
    `examples/parallel_release_checks/`.

-   **Isolated subagents (`subagent_action`, `exit 6`)**: Use for fresh isolated
    LLM steps (use `operator_action` / `exit 2` for human or main-thread
    decisions). Always writes outputs-only under `payload.outputs.<stage>`. Set
    `prompt_template` (or CEL `prompt`), `toolset` (`READ_WRITE` default,
    `READ_ONLY`, or `NONE` — inlines up to 128 KiB UTF-8 `context_files` with no
    tools), optional `context_files` (list of CEL expressions resolving to `str`
    or `list[str]` file paths keeping large files out of `passport.json`),
    `role` / `role_template`, `subagent_type`, `workspace` (`inherit` default,
    `branch`, `share`; `branch`/`share` are ephemeral), `model`,
    `inherit_context` (`false` default), `json_schema`, and `max_repairs`
    (`0`–`10`: auto re-dispatch on schema/`post_condition` failure). Supports
    `timeout_seconds`, `post_condition`, `protected_paths`, `effects`, and
    `rollback_action` (not `retry_policy`); `secret_keys` are rejected in
    subagent expressions at compile time. See
    `examples/subagent_review_pipeline/`:

    ```yaml
    - name: breaking_check
      run_after: [prepare_inputs]
      timeout_seconds: 180
      post_condition: "payload.outputs.breaking_check.has_breaking == false || size(payload.outputs.breaking_check.items) > 0"
      subagent_action:
        toolset: READ_ONLY
        role: Breaking Change Auditor
        max_repairs: 2
        context_files: ["payload.outputs.prepare_inputs.changelog_path"]
        prompt_template: "Audit ${payload.outputs.prepare_inputs.version} for breaking changes. Return strict JSON."
        json_schema:
          type: object
          additionalProperties: false
          required: [has_breaking, items]
          properties:
            has_breaking: {type: boolean}
            items: {type: array, items: {type: string}}
    ```

-   **`post_condition`, `protected_paths`, `effects` & R&D Hygiene**:

    -   `post_condition`: Strict-boolean CEL check over `payload.outputs.<self>`
        and upstream outputs (retries `python_action`, repairs `subagent_action`
        when `max_repairs > 0`, keeps `operator_action` paused on `APPROVE`).
    -   `effects`: Short strings (`effects: ["write:report.md", "notify: team"]`
        — quote YAML strings containing `": "`) summarized in `dry_run`, fresh
        `start`, and `visualizer.html`.
    -   `protected_paths` (top-level for all subagents, or stage-level on
        non-operator stages; list of literal file/dir paths resolved relative to
        the manifest directory, e.g. `protected_paths: ["rubric.md"]`): SHA-256
        tamper detection that fails immediately (never retried/repaired).
        **During R&D, keep actively-edited `lightflow.yaml` and `actions.py` OUT
        of `protected_paths`** — mid-run code edits are already audited
        non-blockingly via `program_digests` (`PROGRAM_CHANGED`). Reserve
        `protected_paths` for immutable rubrics, fixtures, or tests, isolate
        concurrent R&D runs (`git worktree` / `workspace: branch`), and iterate
        fast with `lightflow replay` and `lightflow rewind` + `resume`.

-   **Bounded refinement loops (`repeat_until`)**: Statically unrolls
    `max_iterations` (`1`–`25`, <= 250 expanded stages, no nested loops) into
    `<loop>__<i>__<inner>` plus collector `<loop>` (outputs-only; names cannot
    start with `_` or contain `__`; put `effects`/`protected_paths`/`timeout`/
    `retry`/`polling_policy`/`rollback` on inner stages, optional
    `post_condition` on the outer collector). Set `on_max_iterations`
    (`COMPLETE` default, or `FAIL`).

    -   **Loop bindings**: `loop.index` (`1..N`), `loop.max_iterations`,
        `loop.is_first`, `loop.is_last`, `loop.vars.<k>` (each `iteration_vars`
        list must have length `max_iterations`, no `secret_keys`), and
        `loop.prev.<inner>` (guard on pass 1 with `loop.is_first ? ... : ...`,
        `!loop.is_first`, or `has(loop.prev.<inner>.<k>)`, unless the stage's
        `run_if` folds false on pass 1). `subagent_action.model` also expands
        compile-time `${loop.*}` / `${loop.vars.*}` (quote YAML floats like
        `"3.0"`).
    -   **Python `loop=None` context**: Declare
        `loop: dict[str, Any] | None = None` (or `fn.supports_loop = True`;
        never injected into `**kwargs`; `"loop"` is reserved in `static_kwargs`)
        on inner actions to read unmangled `loop["name"]`, `loop["stage"]`,
        `loop["index"]`, `loop["max_iterations"]`, `loop["is_first"]`,
        `loop["is_last"]`, `loop["vars"]`, `loop["outputs"]`, and `loop["prev"]`
        (`{}` on pass 1) in both runtime and `dry_run`.
    -   **Collector & bump-and-resume**: Downstream stages read
        `payload.outputs.<loop>` (`converged`, `iterations_run`,
        `max_iterations`, `last.<inner>`, and optional `history` when
        `include_history: true`). For an `operator_action` inside a loop, use
        `--resolution=APPROVE` with a verdict field checked by `until` (`REJECT`
        stops the loop). After `on_max_iterations: FAIL`, bump `max_iterations`
        (and `iteration_vars`) and run `resume` to continue from pass `N+1`. See
        `examples/adversarial_code_hardening/`:

    ```yaml
    - name: harden_loop
      run_after: [seed_code]
      repeat_until:
        max_iterations: 3
        until: "payload.outputs.audit.rating >= 9 && size(payload.outputs.audit.blockers) == 0"
        on_max_iterations: FAIL
        include_history: true
        iteration_vars:
          focus: [correctness, edge_cases, polish]
        stages:
          - name: patch
            python_action:
              action_id: apply_patch
              static_kwargs: {pass_idx: "${loop.index}", focus: "${loop.vars.focus}"}
          - name: audit
            run_after: [patch]
            subagent_action:
              toolset: READ_ONLY
              role_template: "Reviewer (Pass ${loop.index}/${loop.max_iterations}: ${loop.vars.focus})"
              prompt_template: "Audit ${payload.outputs.patch.artifact_path}. Prior blockers: ${loop.is_first ? 'none' : string(loop.prev.audit.blockers)}."
              json_schema:
                type: object
                additionalProperties: false
                required: [rating, blockers]
                properties:
                  rating: {type: integer}
                  blockers: {type: array, items: {type: string}}
    ```

## 4. Validate Before Running

```bash
lightflow dry_run --lightflow=lightflow.yaml
lightflow render --lightflow=lightflow.yaml                            # prints Mermaid DAG
lightflow visualize --lightflow=lightflow.yaml --output=visualizer.html
```
