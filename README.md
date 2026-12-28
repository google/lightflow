<!-- mdformat global-off -->

# Lightflow: Deterministic DAG Workflow Engine for Python and AI Agents

> 📖 **Documentation:** [google.github.io/lightflow](https://google.github.io/lightflow/) · **Package:** `lightflow-dag` · **License:** Apache 2.0

Agent skills (`SKILL.md`) are typically written as prose checklists: run a query, analyze the output, ask the user to review, render an artifact, ask before sending. When an agent executes a multi-step procedure from prose alone, every intermediate output has to round-trip through the model's context window to parameterize the next command, failed runs risk repeating earlier side effects, and nothing in the runtime enforces stage order or parameter schemas.

**Lightflow** replaces the prose checklist with an executable DAG (`lightflow.yaml`). Mechanical steps become Python functions (`python_action`), human or main-agent sign-off becomes explicit checkpoints (`operator_action`), long external waits use `polling_policy`, isolated subagent work with controlled context and tools uses `subagent_action`, and bounded refinement cycles use `repeat_until`. You interact with your agent in chat as usual while the agent drives Lightflow through its CLI:

![Lightflow Demo](./docs/demo.svg)

### Before & After: Prose Checklist vs. `lightflow.yaml`

<table>
<tr>
<th width="45%">Before: Prose <code>SKILL.md</code> Checklist</th>
<th width="55%">After: Executable <code>lightflow.yaml</code></th>
</tr>
<tr>
<td>

```markdown
1. Run `fetch_rows --limit=500` and save the
   summary.
2. Ask the user to approve publishing the
   summary. Do not continue until approved.
3. If approved, run `publish_report` with the
   summary from step 1.
```

*What goes wrong at runtime:*
- Step 1's raw output is pulled into the LLM context window just to copy arguments into Step 3.
- If Step 3 fails mid-run, a naive retry re-runs Step 1 and duplicates its side effects.
- No schema check guards the parameters passed into Step 3.

</td>
<td>

```yaml
name: daily_revenue_report
strict_expressions: true
actions:
  - id: fetch_rows
    python_import: my_pkg.actions.fetch_rows
  - id: publish_report
    python_import: my_pkg.actions.publish_report
stages:
  - name: fetch
    python_action:
      action_id: fetch_rows
      static_kwargs:
        limit: 500
    retry_policy:
      max_attempts: 3
  - name: approve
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
    run_after: [approve]
    run_if: "payload.outputs.approve.approved == true"
    python_action:
      action_id: publish_report
```

</td>
</tr>
</table>

> **Design premise — AI-authored, human-reviewable:** `lightflow.yaml` is meant to be authored and iterated on by your coding agent (using the bundled [`create_lightflows`](./skills/create_lightflows/SKILL.md) skill or [`examples/create_lightflow`](./examples/create_lightflow/README.md)), not hand-typed from scratch (though nothing stops a human from writing one). Declarative YAML + `lightflow dry_run` (with its upfront `Declared Effects Summary`) + `visualizer.html` let a human audit approval gates, side effects, and loop bounds in seconds instead of deciphering hundreds of lines of imperative glue code.

### Why Not Just a Python Script — or Just a Prose `SKILL.md`?

- **Why not a plain Python script?** A regular script cannot pause halfway through, return control to an agent's conversational turn so the user can review intermediate findings in chat, and resume in a new OS process minutes or hours later. Lightflow halts the process at each `operator_action` with **`exit 2`**, prints the checkpoint's instructions, JSON Schema, and exact `lightflow resume` command, and continues from disk once resolved.
- **Why not a prose `SKILL.md` over individual CLI commands?**
  1. **Data stays on disk, not in model context (−18% turns, −23% tokens, −21% time):** In a controlled [`N = 20` matched-pair benchmark](./benchmarks/README.md), driving a 12-stage hotfix procedure through Lightflow reduced model API turns by **18%** (`23.6` vs. `28.9`), cumulative context tokens by **23%** (`1.89M` vs. `2.46M`), and wall-clock time by **21%** (`135s` vs. `170s`; $p \le 5 \times 10^{-5}$ — equivalently, prose runbooks used 23% more turns, 30% more tokens, and 26% more time). Multi-stage Python spans execute in a single CLI call and pass intermediate outputs on disk (`passport.json`), leaving only compact status lines and checkpoint prompts ([~250–1,800 tokens](./benchmarks/README.md)) in `stdout`.
  2. **Mechanical ordering, schema validation & safe retries:** Downstream stages cannot execute until their `run_after` dependencies succeed and gate payloads pass JSON Schema validation. If a stage fails or a session compacts, `lightflow resume` re-runs only the failed subgraph—completed upstream stages are never re-executed. *(In interactive sessions where a user pre-shares a sign-off token early, `exit 2` pairs with the checkpoint rule in [`skills/run_lightflows/SKILL.md`](./skills/run_lightflows/SKILL.md) so the agent pauses for fresh confirmation rather than auto-resuming in the same turn; see [`benchmarks/README.md` §1.5–1.6](./benchmarks/README.md#15-the-v1-pilot-and-its-confounds-v1_pilot_reliability_trialsjson)).*

Lightflow is a pure-Python package (`PyYAML` and `jsonschema`, with zero-dependency stdlib fallbacks from a checkout so skills work even inside no-`pip` / locked-down sandboxes) with a lightweight runtime: zero server, zero database, atomic JSON state on disk, and a compact agent CLI surface. Existing `SKILL.md` procedures can be converted into manifests using the bundled [`create_lightflows`](./skills/create_lightflows/SKILL.md) skill.

---

## Core Concepts

| Term | Meaning |
| :--- | :--- |
| **Manifest (`lightflow.yaml`)** | Declarative YAML or JSON file defining `actions` (Python import paths) and `stages` (`python_action`, `operator_action`, `polling_policy`, `subagent_action`, or bounded `repeat_until` loops) linked by `run_after` dependencies and CEL-like `run_if` expressions. |
| **Gate (`operator_action`)** | A checkpoint that yields back to the **main agent / human operator** (who holds the full conversation context). Reaching a gate suspends the CLI process with **`exit 2`** and prints the gate's `Instructions`, `Payload Schema`, and copy-pasteable `lightflow resume` command. |
| **Subagent Stage (`subagent_action`)** | Delegates a stage to an **isolated subagent** with a `prompt_template` (plain text with `${...}` interpolation) or CEL `prompt`, optional `context_files`, portable `toolset` (`READ_WRITE` default, `READ_ONLY`, or `NONE`), optional `role` / `role_template`, optional `inherit_context`, and JSON Schema validation. Exits with **`exit 6`** (`DISPATCHED`), hands off a dispatch bundle, and resumes deterministically once results are written. |
| **Bounded Loop (`repeat_until`)** | Repeats a multi-stage body up to `max_iterations` (`1`–`25`) until a strict-boolean `until` expression holds—statically unrolled at `compile()` time into a cycle-free DAG (`{loop}__{i}__{stage}` + collector `{loop}`) with `loop.index`, `loop.is_first`, `loop.is_last`, `loop.prev.<stage>`, and `iteration_vars`. |
| **Passport (`passport.json`)** | Append-only JSON state file on disk (`~/.lightflow/lightflow_state_<log_id>/passport.json`) storing the shared `payload`, per-stage outputs (`payload.outputs.<stage>`), and the chronological audit log of **stamps** (top-level statuses `PENDING`, `COMPLETED`, `PAUSED`, `SKIPPED`, `FAILED`, plus `reason`-tagged `DISPATCHED`, `REPAIR`, and `PROGRAM_CHANGED` entries) with operator and session attribution. |
| **Re-arming (`resume`, `rewind`, `replay`)** | Selective recovery & R&D iteration without repeating completed upstream work: `resume` re-arms failed subgraphs, `replay --stage=<stage>` runs or renders one stage read-only against cached `passport.json` outputs, and `rewind --from_stage=<stage>` invalidates a stage (or loop) and its downstream dependents with an audit stamp so `resume` continues from there. |

---

## When to Use Lightflow (and When Not To)

Reach for Lightflow when **any** of these matter:

- The task has several ordered steps with real side effects (modifying files, calling external APIs, publishing artifacts) that must not be repeated on a retry.
- You want a human or an agent to inspect intermediate output and approve a checkpoint partway through (`operator_action`), or delegate isolated steps (`subagent_action`).
- The workflow runs inside a **long-lived, many-turn, multi-compaction conversation** (even if the workflow itself only takes a few minutes — keeping the DAG, schemas, and progress on disk means turn 150 after context compaction behaves identically to turn 1), or you need consistent convergence across repeated $N$-run loops (`repeat_until`).

Look elsewhere when:

- **It is a short, ad-hoc, or exploratory task.** A plain prose `SKILL.md` is simpler when there are only 2–3 low-stakes steps and re-running has no real cost.
- **You need distributed multi-machine execution.** Local in-process DAG parallelism is supported via `max_concurrency` (`1`–`64`), not distributed workers across machines.
- **You need shared multi-user state.** State is a local file guarded by an advisory lock (`flock` / `msvcrt`), not a networked service.
- **It is a single step.** Just call the function directly.

| Category | Representative Tools | Infrastructure | Execution Model | Where Lightflow Differs |
| :--- | :--- | :--- | :--- | :--- |
| **Distributed Orchestrators** | Temporal, Prefect, Airflow | Server daemon + database | Distributed workers | Zero daemon or DB; state is a single atomic local JSON ledger (`passport.json`). |
| **Cyclic Agent Graphs** | LangGraph, Burr | In-process Python library | Cyclic state machines | Process-boundary suspension (`exit 2`) with auto-generated CLI `resume` commands and AST-validated CEL-like conditions. |
| **Function / Task DAGs** | Hamilton, doit, Kedro | Local Python library | Single-run in-memory DAG | Built-in `operator_action` JSON Schema gates, `rollback_action` hooks, and append-only `Stamp` history. |

---

## Installation

Install the `lightflow` CLI and `lightflow-dag` Python package directly from GitHub:

```bash
# Into your current Python environment (pinned to a release tag)
pip install "git+https://github.com/google/lightflow.git@v0.9.11"

# Or install globally as a standalone CLI tool via uv or pipx
uv tool install "git+https://github.com/google/lightflow.git@v0.9.11"
pipx install "git+https://github.com/google/lightflow.git@v0.9.11"
```

Or clone the repository to run the bundled `examples/`, `benchmarks/`, and `create_lightflow` scaffolding workflow locally:

```bash
git clone https://github.com/google/lightflow.git
cd lightflow
pip install -e .
```

*(You can also run directly from a checkout without installing dependencies using `PYTHONPATH=. python3 -m lightflow ...`)*

> **Note (Pre-1.0):** Lightflow is pre-1.0 (`0.x`): the CLI, manifest fields, and `passport.json` format (`passport_version: 1`) may still change between minor versions. Pin a release tag (`@v0.9.11`) if you depend on it.

- **Where state lives & `--json` output:** `~/.lightflow/lightflow_state_<log_id>/passport.json` by default (mode `0700`); pass `--state_dir=/some/dir` on stateful CLI commands (`start`, `resume`, `rewind`, `replay`, `status`, `list`, `cleanup`, `dry_run`, `visualize`; embedded automatically in printed resume commands) or set `LIGHTFLOW_STATE_DIR=/some/dir` to relocate it. Runs remember their manifest path, so `status`, `resume`, `rewind`, `replay`, `visualize`, and `cleanup` need only `--log_id`. Append `--json` to any CLI subcommand to route human banners and action output to `stderr` and emit a single secret-redacted, versioned JSON envelope (`schema_version: 1`) on `stdout` while preserving the exact exit code (`0`–`7`).
- **Security & trust model:** `python_import` executes arbitrary Python by design — **treat manifests as code**. For agent-authored manifests, set `LIGHTFLOW_ALLOWED_IMPORT_PREFIXES=my_pkg.actions,examples` to restrict imports to allowlisted prefixes and disable manifest-local `sys.path` shadowing. Use top-level `secret_keys: [...]` to redact sensitive values as `<redacted>` across console output, `status`, `dry_run`, and `visualizer.html`. For `subagent_action`, "isolated" means a **fresh LLM conversation context rather than an OS sandbox**: `toolset` is a contract enforced by the host agent, and receipts written inside the per-batch dispatch directory are trusted from the same OS user. Lightflow also provides **detection and verification guardrails**: stage `post_condition` checks, bounded subagent auto-repair (`max_repairs`), SHA-256 `protected_paths` tamper detection, declared `effects` summaries (`dry_run`, `start`, and `visualizer.html`), and automatic `program_digests` drift auditing on `resume`. See the **[Technical Reference (`docs/reference.md`)](./docs/reference.md)** for full details.

---

## 60-Second Runnable Quickstart

Run the workflow shown in the demo above from a repository clone (the wheel installed via `pip`/`uv tool install` ships the standalone `lightflow` CLI; cloning adds `examples/`, `skills/`, and `create_lightflow`). It uses only the standard library (`sqlite3`) and writes to `/tmp`:

```bash
# 1. Dry-run simulation (validates DAG topology, CEL-like expressions & JSON Schemas)
lightflow dry_run --lightflow=examples/quarterly_revenue_brief/lightflow.yaml

# 2. Start execution (runs SQLite query + Python variance analysis, then pauses at 'draft_commentary' with exit code 2)
lightflow start --lightflow=examples/quarterly_revenue_brief/lightflow.yaml --log_id=q3

# 3. Supply the reviewed commentary (renders /tmp/q3_revenue_brief.md, then pauses at 'approve_send' with exit code 2)
lightflow resume --log_id=q3 \
  --stage=draft_commentary --resolution=APPROVE \
  --payload='{"approved": true, "commentary": "Q3 revenue grew +12.4% QoQ led by NA and APAC; EMEA trailed plan by 6.2% on Q4 renewal timing (closed Oct 4)."}'

# 4. Approve final delivery (dispatches report, writes receipt, and exits 0)
lightflow resume --log_id=q3 \
  --stage=approve_send --resolution=APPROVE

# 5. Generate a standalone interactive HTML5 DAG & timeline visualizer
lightflow visualize --log_id=q3 --output=viz.html
```

`python3 -m lightflow ...` is equivalent to `lightflow ...` whenever the console script is not on your `PATH`. For larger JSON objects or shells that strip inner double quotes (such as Windows PowerShell 5.1), pass payloads from a file or stdin via `--payload=@payload.json`, `--payload=@-`, or `--payload_file=payload.json`.

---

## Included Runnable Examples (`examples/`)

| # | Example | Pattern Demonstrated | External API / Mechanism |
| :-- | :-- | :-- | :-- |
| 1 | **[`examples/quarterly_revenue_brief/`](./examples/quarterly_revenue_brief/README.md)** | **SQL Query → Python Analysis → Commentary Checkpoint → Render → Send Checkpoint → Send**: 6-stage reporting workflow with two `operator_action` checkpoints. | Python `sqlite3` (standard library) |
| 2 | **[`examples/hn_digest/`](./examples/hn_digest/README.md)** | **Live API → Human Editorial Gate → Idempotent Publish**: Fetches top stories, previews the #1 story in the gate prompt, and writes a Markdown digest. | Hacker News Firebase API (zero auth) |
| 3 | **[`examples/usgs_seismic_alert/`](./examples/usgs_seismic_alert/README.md)** | **Live Telemetry Triage**: Polls 24h M4.5+ global seismic events, pauses for severity classification (`INFO` / `ADVISORY` / `WATCH`), and emits a bulletin. | USGS GeoJSON Feed (zero auth) |
| 4 | **[`examples/pypi_upgrade_guard/`](./examples/pypi_upgrade_guard/README.md)** | **Live Audit → Approval Gate → Automatic `rollback_action`**: Compares pinned packages against live PyPI, applies upgrades, and automatically restores `.bak` if smoke tests fail. | PyPI JSON API (zero auth) |
| 5 | **[`examples/async_job_watcher/`](./examples/async_job_watcher/README.md)** | **Async Background Polling & `ALL_DONE` Cleanup**: Spawns a 10–20s background process, polls its status file via `polling_policy` until `READY`, and cleans up temp files. | Detached Worker + Local JSON Status File |
| 6 | **[`examples/create_lightflow/`](./examples/create_lightflow/README.md)** | **Staggered Agent Skill Delivery ("A Lightflow to Create Lightflows")**: 3 human/agent design & coding gates interleaved with deterministic AST, `unittest`, and `dry_run` verification stages. | Python `ast` + `unittest` + `LightflowEngine` |
| 7 | **[`examples/tenant_gitops_onboarding/`](./examples/tenant_gitops_onboarding/README.md)** | **22-Stage Multi-Branch Kubernetes, Cloud IAM & GitOps Onboarding**: 4-phase orchestration with 3 branching patterns, 2 human gates, 2 GitOps PR merge loops, and ArgoCD sync polling. | Local Mocked GitOps / Cloud IAM / SCIM / KMS / ArgoCD Sandbox |
| 8 | **[`examples/parallel_release_checks/`](./examples/parallel_release_checks/README.md)** | **Parallel Fan-Out / Fan-In (`max_concurrency: 3`)**: Runs 3 independent release checks concurrently, pauses at an approval gate, reports wall-clock speedup, and demos partial-branch rollback + selective `resume`. | Pure Python stdlib (`threading` + local JSON) |
| 9 | **[`examples/subagent_review_pipeline/`](./examples/subagent_review_pipeline/README.md)** | **Parallel `subagent_action` (`READ_ONLY` + `NONE` + `context_files`), Guardrails & `operator_action` Gate**: Fans out two isolated read-only subagent reviewers over staged files with workflow-level `protected_paths`, synthesizes a verdict with zero tools (`toolset: NONE`), `post_condition`, and `max_repairs: 2`, declares stage `effects`, pauses for human approval (`exit 2`), and publishes a report in Python. | Exit-`6` Dispatch (Antigravity `run_workflow` / Claude Code `Agent` / Codex / `subagent_executor`) |
| 10 | **[`examples/adversarial_code_hardening/`](./examples/adversarial_code_hardening/README.md)** | **Bounded `repeat_until` Patch → Test → Blind Review Convergence Loop**: Iterates up to `max_iterations: 4` with per-pass `iteration_vars`, `loop.prev.*` findings handoff, `protected_paths`, `post_condition` + `max_repairs`, `include_history: true`, and `on_max_iterations: FAIL` (bump-and-resume ready). | Exit-`6` Subagent Loop + Local Python Checks (`subagent_executor` / CLI) |

---

## Authoring Your Own Workflow

Most manifests are authored and iterated on by your coding agent (using [`skills/create_lightflows/SKILL.md`](./skills/create_lightflows/SKILL.md) or `examples/create_lightflow`) and reviewed by a human via `lightflow dry_run` and `visualizer.html`. Start small — most workflows only need `python_action`, `operator_action`, and `run_after`; parallelism, subagents, loops, and integrity guardrails are strictly opt-in. Already have the procedure as a `SKILL.md`? See [Starting From an Existing `SKILL.md`](./skills/create_lightflows/SKILL.md#1b-starting-from-an-existing-skillmd) for the step-by-step mapping (mechanical steps become `python_action`s, isolated subagent tasks become `subagent_action`s, and main-agent/human decisions become `operator_action` gates).

1. **Write Python Actions (`my_pkg/actions.py`)**: Each action receives a copy of `payload` (plus any `static_kwargs` from the manifest) and returns `(payload_delta_dict, message_str)` or `payload_delta_dict`. Lightflow records each stage's delta under `payload.outputs.<stage_name>` (and mirrors it into top-level `payload` in sequential `max_concurrency: 1` mode):

   ```python
   from typing import Any

   def fetch_rows(
       payload: dict[str, Any], limit: int = 500, dry_run: bool = False
   ) -> tuple[dict[str, Any], str]:
       if dry_run or payload.get("dry_run"):
           return {"count": 0, "summary": "0 rows (dry run)"}, "[DRY RUN] Skipped fetch"
       return {"count": limit, "summary": f"{limit} rows"}, f"Fetched {limit} rows"

   def publish_report(payload: dict[str, Any]) -> tuple[dict[str, Any], str]:
       summary = payload["outputs"]["fetch"]["summary"]
       return {"published": True}, f"Published report ({summary})"
   ```

2. **Define the Manifest (`lightflow.yaml`)**: Wire the actions into stages using `run_after`, `run_if`, `operator_action`, `subagent_action`, `retry_policy`, `polling_policy`, and `rollback_action` (as shown in the [Before & After example](#before--after-prose-checklist-vs-lightflowyaml) above).
3. **Validate & Preview**: Run `lightflow dry_run --lightflow=lightflow.yaml` to compile the DAG, verify that every `payload.outputs.<stage>` reference matches an upstream `run_after` dependency, check JSON Schemas, and simulate `dry_run`-capable actions.

### Parallel Execution (`max_concurrency`)

By default (`max_concurrency: 1`), Lightflow runs stages sequentially and mirrors stage deltas into both `payload.outputs.<stage>` and top-level `payload`. Set top-level `max_concurrency: <2..64>` with `strict_expressions: true` to run independent DAG branches concurrently on bounded worker threads while keeping all `passport.json` commits serialized and atomic:

```yaml
name: parallel_release_checks
strict_expressions: true
max_concurrency: 3
actions:
  - id: prepare_release
    python_import: actions.prepare_release
  - id: run_unit_tests
    python_import: actions.run_unit_tests
  - id: run_security_scan
    python_import: actions.run_security_scan
  - id: run_schema_compat
    python_import: actions.run_schema_compat
stages:
  - name: prepare_release
    python_action:
      action_id: prepare_release
  - name: check_unit_tests
    run_after: [prepare_release]
    python_action:
      action_id: run_unit_tests
  - name: check_security_scan
    run_after: [prepare_release]
    python_action:
      action_id: run_security_scan
  - name: check_schema_compat
    run_after: [prepare_release]
    python_action:
      action_id: run_schema_compat
  - name: release_gate
    run_after: [check_unit_tests, check_security_scan, check_schema_compat]
    operator_action:
      # Read payload.outputs.<stage> so shared key names (e.g. `status`) never collide:
      instructions_template: >-
        Checks: unit=${payload.outputs.check_unit_tests.status},
        security=${payload.outputs.check_security_scan.status},
        schema=${payload.outputs.check_schema_compat.status}
```

- **Outputs-only isolation**: When `max_concurrency > 1`, stages write **only** to `payload.outputs.<stage>` (top-level `payload` holds only initial `--payload` inputs, `resume --payload` overrides, and `operator`) and each stage only sees its upstream ancestors under `payload.outputs`. Shared key names like `status` or `duration_s` never collide, and accidental flat reads (`payload.approved`) fail fast in `dry_run` and runtime with exact `payload.outputs.<stage>.<key>` suggestions.
- **Thread safety, debugging & selective recovery**: Parallel actions share one Python process via threads, so keep actions thread-safe and return small delta dicts. Pass `--max_concurrency=1` on `start`, `resume`, or `dry_run` to debug a parallel manifest sequentially with identical outputs-only isolation. If one branch fails, healthy siblings still finish and `lightflow resume` re-runs only the failed branch. Try the full runnable walkthrough in **[`examples/parallel_release_checks/`](./examples/parallel_release_checks/README.md)**.

### Isolated Subagent Delegation (`subagent_action`)

Use `operator_action` (`exit 2`) when a step should yield back to the **main agent or human operator** who holds the full conversation context. Use **`subagent_action`** (`exit 6`) when a step needs LLM reasoning in a **fresh, isolated subagent** with controlled files, tools, and a JSON Schema output contract:

```yaml
protected_paths:                # SHA-256 checked before/after every subagent_action (keep actively-edited workflow code out during R&D)
  - eval_rubric.md
  - tests
stages:
  - name: security_review
    run_after: [prepare_brief]
    timeout_seconds: 180
    post_condition: "payload.outputs.security_review.risk_level != 'LOW' || size(payload.outputs.security_review.findings) == 0"
    subagent_action:
      toolset: READ_ONLY          # READ_WRITE (default), READ_ONLY, or NONE
      role: Security Reviewer
      max_repairs: 2              # bounded auto-repair on schema / post_condition failure
      context_files:
        - "payload.outputs.prepare_brief.diff_path"
      prompt_template: >-
        Review the attached diff for ${payload.outputs.prepare_brief.target_service}
        for SQL injection and race conditions. Return strict JSON.
      json_schema:
        type: object
        required: [risk_level, summary, findings]
        properties:
          risk_level:
            type: string
            enum: [LOW, MEDIUM, HIGH]
          summary:
            type: string
          findings:
            type: array
            items:
              type: string
  - name: publish_report
    run_after: [security_review]
    effects:
      - write:review_report.md    # quote strings containing ": " in YAML
    python_action:
      action_id: publish_review_report
```

- **Controlled context, outputs & files**: Subagents start with a clean slate by default (`inherit_context: false`; set `true` to pass bounded parent context), and their JSON outputs are always recorded strictly under `payload.outputs.<stage>` (never mirrored into top-level `payload`, even when `max_concurrency: 1`). Large inputs stay on disk via `context_files` (never bloated into `passport.json`), and `secret_keys` are rejected in `prompt`, `prompt_template`, `role_template`, `context_files`, and repair-enabled `post_condition` expressions at compile time and redacted at runtime. Add a stage `post_condition` and `subagent_action.max_repairs` (`0`–`10`) to automatically re-dispatch with redacted failure feedback if a subagent violates its schema or content check, and declare `protected_paths` to fail immediately if a subagent modifies files it shouldn't touch.
- **Portable across hosts**: When Lightflow reaches ready `subagent_action` stage(s), it writes a SHA-256-pinned dispatch bundle (`dispatch_<id>.json`, plus an Antigravity `run_workflow` helper `run_<id>.py` that Claude Code / Codex / standalone hosts can safely ignore) under `$LIGHTFLOW_DISPATCH_DIR` and exits with code **`6`** (`DISPATCHED`). Execute `run_<id>.py` via `run_workflow` in Antigravity (Google's agent IDE/CLI, `agy`) — which automatically chains consecutive subagent batches and stops at the next `operator_action` gate (`exit 2`), failure (`exit 1`), or completion (`exit 0`) — spawn isolated `Agent` subagents in Claude Code from `dispatch_<id>.json` and write atomic `result_<stage>.json` receipts + call bare `lightflow resume`, submit manually via `lightflow resume --stage=<name> --payload='{...}'` (or `--status=FAILED --error='...'`), or pass `subagent_executor=...` to `LightflowRunnerCLI` / `LightflowEngine` in Python. See **[`examples/subagent_review_pipeline/`](./examples/subagent_review_pipeline/README.md)** for a full runnable example.

### Bounded Refinement Loops (`repeat_until`)

Use **`repeat_until`** when a workflow needs a bounded iterative loop (such as patch → run tests → blind subagent review until score `>= 9.0`) without giving up static DAG compilation, `dry_run` validation, or resumability:

```yaml
stages:
  - name: harden
    run_after: [prepare]
    repeat_until:
      max_iterations: 4
      until: "payload.outputs.patch_and_test.tests_passed == true && payload.outputs.review.score >= 9.0 && payload.outputs.review.verdict == 'SHIP'"
      on_max_iterations: FAIL      # COMPLETE (default) or FAIL
      include_history: true        # include per-pass snapshots under payload.outputs.harden.history
      iteration_vars:
        focus: [correctness, edge_cases, security, final_polish]
      stages:
        - name: patch_and_test
          effects: [write:candidate.py]
          python_action:
            action_id: apply_and_test
            static_kwargs:
              pass_idx: "${loop.index}"
              focus: "${loop.vars.focus}"
        - name: review
          run_after: [patch_and_test]
          subagent_action:
            toolset: READ_ONLY
            role_template: "Blind Reviewer Pass ${loop.index}/${loop.max_iterations} (${loop.vars.focus})"
            prompt_template: >-
              Review pass ${loop.index} (${loop.vars.focus}).
              Prior findings: ${loop.is_first ? 'none' : string(loop.prev.review.findings)}.
```

- **Compile-time static expansion & opt-in `loop=None` actions**: At `compile()` time, Lightflow statically unrolls `harden` (`max_iterations: 1..25`) into `harden__1__patch_and_test` → `harden__1__review` → … → synthetic collector `harden`. Every `loop.prev.*`, `loop.vars.*`, and `until` reference is validated before running, outputs stay isolated under `payload.outputs.<stage>`, and downstream stages read `payload.outputs.harden` (`iterations_run`, `max_iterations`, `converged`, `last`, and optional `history`). Inner Python actions can declare `def action(payload, dry_run=False, loop=None):` to read `loop["index"]`, `loop["vars"]`, unmangled `loop["outputs"]`, and prior-pass `loop["prev"]` directly (in both runtime and `dry_run`) without touching mangled stage names.
- **Clean UX & bump-and-resume**: Once `until` holds, remaining passes are `SKIPPED` and collapsed into one summary line in `lightflow status`; `dry_run` defers mock-driven short-circuits to validate passes `2..N`, collapses middle iterations `3..N-1`, and deduplicates repeated loop `effects` as `(×N max)`; `visualizer.html` renders collapsible loop containers with per-iteration status pills. If `on_max_iterations: FAIL` triggers, increase `max_iterations` in `lightflow.yaml` and run `lightflow resume` to continue from pass `N+1` without repeating completed passes. Try the full runnable walkthrough in **[`examples/adversarial_code_hardening/`](./examples/adversarial_code_hardening/README.md)**.

📖 **See [`docs/reference.md`](./docs/reference.md)** for the complete manifest field table, CEL-lite expression builtins, `repeat_until` bounded loops, `post_condition`, `max_repairs`, `protected_paths`, declared `effects`, program-digest auditing, timeout/retry/rollback semantics, `secret_keys` redaction, stage lifecycle state diagram, and CLI exit codes (`0`–`7`).

---

## Agent Ecosystem Setup

### For Antigravity (`agy`) & Skill-Based Agents

This repository ships with [`plugin.json`](./plugin.json) and two progressive-disclosure skills ([`skills/run_lightflows/SKILL.md`](./skills/run_lightflows/SKILL.md) and [`skills/create_lightflows/SKILL.md`](./skills/create_lightflows/SKILL.md)):

```bash
# Option A: Mount the entire repository as a single plugin
ln -s "$(pwd)" ~/.gemini/config/plugins/lightflow

# Option B: Mount only the on-demand skills
ln -s "$(pwd)/skills/run_lightflows" ~/.gemini/config/skills/run_lightflows
ln -s "$(pwd)/skills/create_lightflows" ~/.gemini/config/skills/create_lightflows
```

### For Claude Code, Gemini CLI, Codex & Cursor

This repository ships with [`.claude-plugin/plugin.json`](./.claude-plugin/plugin.json) for native Claude Code plugin discovery (auto-discovering `skills/` — pass `--plugin-dir /path/to/lightflow` to load a local clone directly as a plugin), plus [`CLAUDE.md`](./CLAUDE.md) and [`AGENTS.md`](./AGENTS.md). You can also install [`skills/run_lightflows/SKILL.md`](./skills/run_lightflows/SKILL.md) and [`skills/create_lightflows/SKILL.md`](./skills/create_lightflows/SKILL.md) directly. To scaffold a new workflow through the built-in 3-phase verification meta-workflow, run `lightflow start --lightflow=/path/to/lightflow/examples/create_lightflow --log_id=scaffold_<name>`.

---

## License & Disclaimer

Licensed under the [Apache 2.0 License](./LICENSE).

This is not an officially supported Google product. Eligibility for the [Google Open Source Software Vulnerability Rewards Program](https://bughunters.google.com/open-source-security) is determined by the [Google Open Source Software Vulnerability Reward Program Rules](https://bughunters.google.com/about/rules/open-source/google-open-source-software-vulnerability-reward-program-rules).
