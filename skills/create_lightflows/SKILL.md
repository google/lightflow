---
name: create_lightflows
description: Guides the design, authoring, compilation, and verification of new Python DAG workflows using Lightflow (YAML or JSON), including `python_action`, `operator_action`, `polling_policy`, `subagent_action`, `repeat_until`, and `max_concurrency`. Use when building a new multi-stage pipeline, authoring `actions.py` and `lightflow.yaml`, or scaffolding a workflow with the `create_lightflow` meta-workflow. For merely running or resuming an existing workflow, use `run_lightflows` instead.
---

# Creating Lightflow Workflows (`create_lightflows`)

Lightflow coordinates multi-step operations between AI agents and human
operators using an append-only state ledger (`passport.json`), safe AST-based
CEL-like expressions, and selective subgraph re-arming.

> **Note**: If you only need to execute, inspect, or resume an *existing*
> Lightflow workflow, read the `run_lightflows` skill instead.

## 1. Scaffolding a New Workflow via `create_lightflow` (3-Phase Meta-Workflow)

Instead of authoring a workflow from scratch in one shot, run the built-in
3-phase meta-workflow, which gates progress on deterministic AST signature
checks, `sample_payload` return-contract smoke tests, unit test execution, and
`payload.outputs.<stage>` DAG cross-checks. The meta-workflow ships in the
Lightflow repository under `examples/create_lightflow/`: run it from a clone of
`github.com/google/lightflow`, or pass the absolute path to
`examples/create_lightflow` in your clone:

```bash
lightflow start \
  --lightflow=/path/to/lightflow/examples/create_lightflow \
  --log_id=scaffold_<workflow_name>
```

(`python3 -m lightflow` is equivalent to `lightflow` whenever the console script
is not on `PATH`.)

1.  **`align_on_design`** (`operator_action`): Align with the user on stage
    boundaries (separate read/compute stages from external write/mutate stages),
    `subagent_action` stages, `operator_action` gates, and the output keys each
    stage produces under `payload.outputs.<stage>`.
2.  **`implement_and_test_actions` $\rightarrow$ `verify_actions`**: Write
    `actions.py` + unit tests (or pass `sample_payload`); `verify_actions`
    parses the AST, smoke-tests that every action returns a JSON-serializable
    `(dict, str)` tuple, and runs `unittest`.
3.  **`draft_and_explain_manifest` $\rightarrow$ `prove_manifest_dry_run`**:
    Write `lightflow.yaml` and explain the DAG to the user;
    `prove_manifest_dry_run` compiles the DAG, verifies that every
    `payload.outputs.<stage>` reference points to an upstream dependency in
    `run_after`, runs `dry_run`, and emits `visualizer.html`.

## 1b. Starting From an Existing `SKILL.md`

Most procedures worth moving into Lightflow already exist as a skill: a numbered
list of steps an agent follows by hand. The translation is mechanical once each
step is classified:

A step that…                                                                         | becomes                                                                          | because
------------------------------------------------------------------------------------ | -------------------------------------------------------------------------------- | -------
runs a command, calls an API, transforms data, writes a file                         | `python_action`                                                                  | deterministic, testable, retryable; the agent never re-derives it
needs isolated subagent reasoning (review, draft, fan-out) with scoped files & tools | `subagent_action` (`prompt`, optional `context_files`, `toolset`, `json_schema`) | runs in a fresh isolated subagent (`exit 6`) with controlled toolset, schema validation, and secret redaction
iteratively builds, tests, reviews, and fixes until a check passes                   | `repeat_until` (`max_iterations`, `until`, `stages`)                             | unrolls bounded passes statically with resumable checkpoints, early exit, and a typed collector summary
needs a human decision or main-thread operator sign-off                              | `operator_action` whose `instructions` say who/what must be confirmed            | pauses with `exit 2` and records who decided and from which session

Worked example. A skill that reads:

```
1. Query last week's incidents from the tracker.
2. Group them by service and draft a summary.
3. Get the on-call lead to confirm the summary.
4. Post it to the channel.
```

maps to:

```yaml
name: weekly_incident_digest
strict_expressions: true
actions:
  - id: fetch
    python_import: digest.actions.fetch_incidents
  - id: group
    python_import: digest.actions.group_by_service
  - id: post
    python_import: digest.actions.post_to_channel
stages:
  - name: fetch_incidents                       # step 1: mechanical
    python_action:
      action_id: fetch
    retry_policy:
      max_attempts: 3
      initial_backoff_seconds: 5
  - name: group_by_service                      # step 2a: mechanical
    run_after: [fetch_incidents]
    python_action:
      action_id: group
  - name: draft_summary                         # step 2b: isolated subagent
    run_after: [group_by_service]
    subagent_action:
      toolset: NONE
      context_files:
        - "payload.outputs.group_by_service.grouped_path"
      prompt_template: "Draft a 5-line summary of the ${payload.outputs.group_by_service.count} attached incidents grouped by service."
      json_schema:
        type: object
        required: [summary_md]
        properties:
          summary_md:
            type: string
  - name: lead_confirms                         # step 3: a person decides
    run_after: [draft_summary]
    operator_action:
      instructions_template: "Ask the on-call lead to confirm this summary before it is posted: ${payload.outputs.draft_summary.summary_md}"
  - name: post_to_channel                       # step 4: mechanical
    run_after: [lead_confirms]
    python_action:
      action_id: post
```

Keep the skill: replace its step list with `lightflow start --lightflow=<dir>`
and the gate/dispatch rules from `skills/run_lightflows/SKILL.md`. Human and
main-agent decisions stay in `operator_action` (`exit 2`), isolated subagent
reasoning moves to `subagent_action` (`exit 6`), and mechanical steps move into
`python_action`. Run the `create_lightflow` meta-workflow above to scaffold and
prove the result.

## 2. Workflow Manifest Reference (`lightflow.yaml`)

Define actions and stages in `lightflow.yaml` (or `.json`). `python_import`
resolves relative to the workflow's directory (e.g. `actions.fetch_metrics` for
`actions.py` in the same folder) as well as package paths:

```yaml
name: release_verification_pipeline
description: Fetch metrics, pause for operator review, and publish report.
strict_expressions: true
# Optional: run independent branches concurrently (2..64; requires strict_expressions: true).
# max_concurrency: 4
# Optional: payload keys (any depth) shown as <redacted> in the visualizer,
# status --verbose, dry-run output, and subagent_action dispatches (and rejected
# at compile time in subagent_action.prompt/_template, role_template,
# context_files, and repair-enabled post_condition). passport.json keeps the
# active values.
secret_keys: [api_token]

actions:
  - id: fetch_metrics
    python_import: actions.fetch_metrics
  - id: publish_report
    python_import: actions.publish_report
  - id: cleanup_temp
    python_import: actions.cleanup_temp

stages:
  - name: fetch
    description: Fetch latest metrics
    timeout_seconds: 60
    python_action:
      action_id: fetch_metrics
      static_kwargs:
        limit: 500
    retry_policy:
      max_attempts: 3
      initial_backoff_seconds: 5
      backoff_multiplier: 2.0
    rollback_action:
      action_id: cleanup_temp

  - name: approve
    description: Operator approval gate
    run_after: [fetch]
    operator_action:
      instructions_template: "Ready to publish: ${payload.outputs.fetch.summary}"
      json_schema:
        type: object
        required: [approved]
        properties:
          approved:
            type: boolean

  - name: publish
    description: Publish verified report
    run_after: [approve]
    run_if: "payload.outputs.approve.approved == true"
    python_action:
      action_id: publish_report

  - name: always_cleanup
    run_after: [publish]
    trigger_rule: ALL_DONE
    python_action:
      action_id: cleanup_temp
```

## 3. Rules for Crash-Free Python Actions

```python
from typing import Any

def fetch_metrics(
    payload: dict[str, Any], dry_run: bool = False, **static_kwargs: Any
) -> tuple[dict[str, Any], str]:
  limit = static_kwargs.get("limit", 100)
  if dry_run or payload.get("dry_run"):
    return {"row_count": 0, "summary": "0 rows (dry run)"}, "[DRY RUN] Skipped"
  return {"row_count": limit, "summary": f"{limit} rows"}, "Fetched metrics"
```

1.  **One Side Effect per Stage**: Separate read/compute stages from external
    write/mutate stages. Lightflow's `Passport` never re-runs `COMPLETED` stages
    on `resume`; make write stages safe to retry if they fail mid-execution
    (overwrite files instead of appending, or attach a `rollback_action`).
2.  **Consistent Delta Output Keys (`payload.outputs.<stage_name>`)**: Every
    return path of an action (including any `offline` test mode for external
    APIs) must return a JSON-serializable `(dict, str)` with the **exact same
    dictionary keys** so downstream `run_if` and `instructions` expressions
    never crash. Prefer returning a delta dict of only this stage's keys (or
    mutating the input `payload` in place, which is tracked by `TrackedPayload`
    so untouched pass-through keys are omitted from `payload.outputs.<stage>`);
    avoid shallow copies like `{**payload, "k": v}`. Inside a `repeat_until`
    loop, declare `loop: dict[str, Any] | None = None` on inner actions to read
    unmangled `loop["outputs"]`, `loop["prev"]`, `loop["index"]`, and
    `loop["vars"]` directly (in both runtime and `dry_run`; never injected into
    `**kwargs`).
3.  **Cross-Check `payload.outputs.<stage>` Against `run_after`**: Any stage
    whose `run_if`, `post_condition`, `instructions[_template]`,
    `waiting_instructions[_template]`, `subagent_action.prompt[_template]`,
    `subagent_action.role_template`, or `subagent_action.context_files` reads
    `payload.outputs.<upstream>.<key>` must list `<upstream>` (directly or
    transitively) in `run_after` (`post_condition` may also read
    `payload.outputs.<self>`). `compile()` also rejects undefined bare
    identifiers and invalid built-in arity before the run starts.
4.  **Timeouts, Polling & Resilience**: Set stage-level `timeout_seconds`
    (`0`–`86400`; `0` disables the bound) on a stage to bound a `python_action`
    (or individual poll tick); for long-running external jobs, prefer
    `polling_policy` (`condition`, `interval_seconds`, `timeout_seconds`,
    `max_attempts`, optional `poll_tick_action`), which persists each tick's
    progress message to `passport.json` so `lightflow status` shows live
    progress. Use `retry_policy` for transient errors and `rollback_action` /
    `trigger_rule: ALL_DONE` for cleanup; keep cleanup stages idempotent, since
    an `ALL_DONE` stage that ran on a failure path runs again after `resume`.
    When you want `dry_run` to trace downstream branches without adding a
    `dry_run=True` branch inside `actions.py`, set declarative `dry_run_output`
    on `python_action` or `poll_tick_action` (precedence: `--payload`
    `outputs.<stage>` seed > `dry_run_output` > `dry_run=True` callable;
    disallowed on `rollback_action`, cannot contain reserved key `"outputs"`).

    A polling stage in YAML (prefer `poll_tick_action`; setting both
    `poll_tick_action` and stage-level `python_action` is rejected, while
    stage-level `python_action` alone remains a legacy fallback):

    ```yaml
    - name: await_job
      run_after: [submit_job]
      polling_policy:
        condition: "payload.outputs.await_job.status == 'READY'"
        waiting_instructions_template: "Check job status at ${payload.outputs.await_job.url}"
        interval_seconds: 5
        timeout_seconds: 600        # or max_attempts: 120
        poll_tick_action:
          action_id: check_job      # (dict, message) per tick
    ```

    Each tick's returned dict is merged into `payload.outputs.await_job` before
    `condition` and optional `waiting_instructions` are evaluated, so both can
    read the stage's own tick output. Consecutive identical tick messages are
    deduplicated with a 10-minute heartbeat, `waiting_instructions` is rendered
    (redacted) on `status` and exit-`5` yield, and callers can bound foreground
    polling with `--max_poll_wait_seconds=<N>`.
5.  **Converging After a Conditional Branch**: Two stages with complementary
    `run_if` conditions leave one of them `SKIPPED`. A stage that `run_after`s
    both must set `trigger_rule: NONE_FAILED` to run (the default `ALL_SUCCESS`
    skips it because an upstream was skipped; `ALL_DONE` would also run it after
    an upstream *failure*, which is only right for cleanup stages). `dry_run`
    points this out when it sees it. Use `stage_status('s')`, `succeeded('s')`,
    `skipped('s')`, or `failed('s')` (literal transitive `run_after` ancestors
    only, never self) to inspect upstream outcomes in join or cleanup
    expressions (e.g. `succeeded('opt') && payload.outputs.opt.score > 0`).
6.  **Optional Keys with `has(...)`**: Under `strict_expressions`, read a key
    that may be absent (e.g. an optional gate field) as
    `!has(payload.outputs.gate.note) || payload.outputs.gate.note != 'skip'`.
    `has()` never raises.
7.  **Strict Expressions \& Explicit Namespaces**: Set top-level
    `strict_expressions: true` on new lightflows so a misspelled or
    not-yet-populated key in `run_if` / `post_condition` / `repeat_until.until`
    / `condition` / `waiting_instructions[_template]` /
    `instructions[_template]` / `subagent_action.prompt[_template]` /
    `subagent_action.role_template` / `subagent_action.context_files` fails the
    stage instead of silently evaluating to `null` (guard optional keys with
    `has(...)`). Read upstream values as `payload.outputs.<stage>.<key>`: in
    sequential (`max_concurrency: 1`) workflows the top-level mirror is
    last-writer-wins across stages (and the engine warns when a stage overwrites
    a top-level key that an expression reads); in parallel
    (`max_concurrency > 1`) workflows stages write strictly to
    `payload.outputs.<stage>`. `outputs` is a reserved top-level key
    (`start --payload` may not set it; `dry_run --payload` may seed
    `outputs.<stage>` to simulate downstream branches).
8.  **Parallel Fan-Out (`max_concurrency`)**: Set `max_concurrency` (`2`–`64`,
    default `1`) with `strict_expressions: true` to run independent branches on
    bounded worker threads with serialized `Passport` commits. Parallel
    manifests are **outputs-only**: stages write only to
    `payload.outputs.<stage>`, read only `run_after` ancestors under
    `payload.outputs`, and must reference `payload.outputs.<self>` in
    `polling_policy.condition`. Keep actions thread-safe and return small
    deltas; pass `--max_concurrency=<1..N>` to throttle down (e.g. `1` to debug
    sequentially; values above the manifest ceiling are rejected). See
    `examples/parallel_release_checks/`.
9.  **Isolated Subagents (`subagent_action`) & `${...}` Templates**: Delegate
    judgment-heavy stages to isolated subagents with a required
    `prompt_template` (plain text / Markdown `|` block with `${...}` CEL
    interpolation — bare `$14.2M` is literal, `$$` escapes `${`, no inner quotes
    needed; mutually exclusive with raw CEL `prompt`; `instructions_template`,
    `waiting_instructions_template`, and `role_template` work the same way),
    optional `json_schema` (defaults to `{"type": "object"}`), optional
    `context_files` (list of CEL expressions resolving to file path `str` or
    `list[str]` so large artifacts stay out of `passport.json`), and `toolset`
    (`READ_WRITE` default, `READ_ONLY`, or `NONE`, which pre-validates UTF-8 &
    128 KiB total before exit 6, inlines `context_files`, and instructs the
    subagent not to invoke tools). Optional fields: `role` or `role_template`
    (single-line dynamic title), `subagent_type` (explicit host override, e.g.
    `research`, `self`, `Explore`), `workspace` (`INHERIT`/`inherit`,
    `BRANCH`/`branch`, `SHARE`/`share`; `branch`/`share` are ephemeral —
    commit/push or return patches in JSON output), `model` (static model name;
    inside `repeat_until`, supports compile-time `${loop.*}` / `${loop.vars.*}`
    templates — quote YAML version strings like `"3.0"` so YAML does not parse
    floats), `inherit_context` (`false` default; set `true` to forward bounded
    parent context), and `max_repairs` (`0`–`10`, default `0`: automatic exit-6
    re-dispatch with redacted failure feedback when `json_schema`,
    serialization, or `post_condition` fails). Subagent outputs are always
    written strictly to `payload.outputs.<stage>` (even when
    `max_concurrency: 1`). Supports stage-level `timeout_seconds`,
    `post_condition`, `protected_paths`, `effects`, and `rollback_action` (not
    `retry_policy`); `secret_keys` are rejected in `prompt`/`prompt_template`,
    `role_template`, `context_files`, and repair-enabled `post_condition` at
    compile time and redacted at runtime. Exits with code `6` (`DISPATCHED`).
    Use `operator_action` (`exit 2`) when you need the main agent or a human
    with full conversation context; use `subagent_action` (`exit 6`) when you
    want isolated subagent(s) with controlled files and tools. See
    `examples/subagent_review_pipeline/`:

    ```yaml
    - name: breaking_check
      run_after: [prepare_inputs]
      timeout_seconds: 180
      subagent_action:
        toolset: READ_ONLY          # READ_WRITE (default), READ_ONLY, or NONE
        role: Breaking Change Auditor
        context_files:
          - "payload.outputs.prepare_inputs.changelog_path"
        prompt_template: >-
          Inspect the attached changelog for ${payload.outputs.prepare_inputs.version}
          and list any breaking API changes. Return strict JSON.
        json_schema:
          type: object
          additionalProperties: false
          required:
            - has_breaking
            - breaking_items
            - summary
          properties:
            has_breaking:
              type: boolean
            breaking_items:
              type: array
              items:
                type: string
            summary:
              type: string
    ```
10. **Verification & Integrity Guardrails (`post_condition`, `protected_paths`,
    `effects`)**: Add stage-level `post_condition` (strict-boolean CEL
    expression reading `payload.outputs.<self>` and upstream outputs) to enforce
    content invariants beyond JSON Schema (retried on `python_action`,
    auto-repaired on `subagent_action` with `max_repairs`, keeps
    `operator_action` paused on `APPROVE`, fails `polling_policy` when unmet).
    Declare workflow-level `protected_paths` (checked across all
    `subagent_action` stages) or stage-level `protected_paths` (on
    `python_action`, `polling_policy`, or `subagent_action`; disallowed on
    `operator_action`; relative paths resolve from the manifest directory) to
    fail immediately on unauthorized file edits (SHA-256 detection, not OS
    sandboxing; never retried or auto-repaired). List short human-readable
    `effects` per stage so `dry_run`, fresh `start`, and `visualizer.html`
    surface one upfront summary (quote YAML strings containing `": "`). Note:
    `"__program__"` is a reserved stage name (used for `PROGRAM_CHANGED` audit
    stamps) and rejected by `compile()`.

    ```yaml
    protected_paths:
      - lightflow.yaml
      - actions.py
    stages:
      - name: synthesize_verdict
        run_after: [security_review]
        post_condition: "payload.outputs.synthesize_verdict.verdict != 'APPROVE' || size(payload.outputs.synthesize_verdict.blocking_issues) == 0"
        subagent_action:
          toolset: NONE
          max_repairs: 2
          prompt_template: "Synthesize verdict from reviews. Return strict JSON."
      - name: publish_report
        run_after: [synthesize_verdict]
        effects:
          - write:review_report.md
          - "notify: release channel"   # quote strings containing ": "
        python_action:
          action_id: publish_review_report
    ```
11. **Bounded Refinement Loops (`repeat_until`)**: Declare a stage with
    `repeat_until:` to unroll a bounded refinement loop (`max_iterations`
    `1`–`25`) statically at compile time into ordinary stages
    `<loop>__<i>__<inner>` plus a synthetic collector stage `<loop>`. Loop and
    inner stage names cannot start with `_` or contain `__` (outer stages cannot
    start with `<loop>__` or depend on/read internal `<loop>__<i>__<inner>`
    stages, inner names cannot collide with outer stages, and nested
    `repeat_until` is disallowed). Place `effects`, `protected_paths` (or
    top-level `protected_paths`), `timeout_seconds`, `retry_policy`,
    `polling_policy`, and `rollback_action` on inner stages, not on the outer
    `repeat_until` stage (optional `post_condition` is allowed on the outer
    collector). Set a strict-boolean `until` CEL expression over the iteration's
    outputs, `on_max_iterations` (`COMPLETE` default or `FAIL`), optional
    `include_history: true`, and optional `iteration_vars` (mapping of variable
    names to lists of exact length `max_iterations`; no keys may match
    `secret_keys` at any depth). Inside the loop body and `until`, reference
    `loop.index` (`1..N`), `loop.is_first`, `loop.is_last`,
    `loop.max_iterations`, `loop.vars.<k>`, `loop.prev.<inner>.<field>` (guard
    on pass 1 with `!loop.is_first`, `loop.is_first ? ... : ...`, or
    `has(loop.prev.<inner>.<field>)`; inner stages whose `run_if` statically
    folds to `false` on pass 1—such as `run_if: "!loop.is_first"`—and their
    `ALL_SUCCESS` dependents can reference `loop.prev.<inner>` directly without
    pass-1 ternary guards), and `payload.outputs.<inner>` (never `loop.*`
    outside the loop). Inside `repeat_until`, `subagent_action.model` also
    expands compile-time `${loop.*}` / `${loop.vars.*}` templates (quote numeric
    version suffixes like `"3.0"` in YAML). Inner stages and collector `<loop>`
    always write outputs-only (`payload.outputs.<stage>`). Inside Python
    `actions.py`, inner `python_action`, `poll_tick_action`, and
    `rollback_action` callables can opt into loop context by declaring
    `loop: dict[str, Any] | None = None` (or setting `fn.supports_loop = True`;
    never injected into `**kwargs`, stays `None` outside a loop, and
    `static_kwargs` cannot declare reserved key `"loop"` inside `repeat_until`).
    The injected `loop` dict provides `name`, `stage`, `index`,
    `max_iterations`, `is_first`, `is_last`, `vars`, `outputs` (unmangled
    current-pass ancestor outputs, plus self on rollback/polling), and `prev`
    (unmangled prior-pass outputs, `{}` on pass 1; skipped stages omitted;
    deep-copied; also injected during `dry_run`) — no manual
    `f"{loop}__{pass_idx}__{inner}"` key-mangling needed. For an
    `operator_action` inside `repeat_until`, resolve with `--resolution=APPROVE`
    plus a verdict/score field checked by `until` (`--resolution=REJECT` fails
    the stage and stops the loop). Downstream stages depend on `<loop>` and read
    `payload.outputs.<loop>.converged`, `iterations_run`, `max_iterations`,
    `last.<inner>`, and `history`. After `on_max_iterations: FAIL`, bumping
    `max_iterations` (and extending `iteration_vars`) and running `resume`
    continues from pass `N+1` without repeating completed passes. See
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
          focus:
            - correctness
            - edge_cases
            - polish
        stages:
          - name: patch
            python_action:
              action_id: apply_patch
              static_kwargs:
                pass_idx: "${loop.index}"
                focus: "${loop.vars.focus}"
          - name: audit
            run_after: [patch]
            subagent_action:
              toolset: READ_ONLY
              role_template: "Adversarial Reviewer (Pass ${loop.index}/${loop.max_iterations}: ${loop.vars.focus})"
              prompt_template: "Audit ${payload.outputs.patch.artifact_path} (${loop.vars.focus}). Prior blockers: ${loop.is_first ? 'none' : string(loop.prev.audit.blockers)}. Return strict JSON."
              json_schema:
                type: object
                additionalProperties: false
                required:
                  - rating
                  - blockers
                properties:
                  rating:
                    type: integer
                  blockers:
                    type: array
                    items:
                      type: string
    ```

## 4. Validating Your New Workflow

Before handing off or running in production, always verify compilation, CEL-like
expression evaluation, and gate schemas:

```bash
lightflow dry_run --lightflow=lightflow.yaml
lightflow render --lightflow=lightflow.yaml
lightflow visualize --lightflow=lightflow.yaml --output=visualizer.html
```
