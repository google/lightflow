<!-- mdformat global-off -->

# Lightflow Technical Reference

This document covers the manifest schema, CEL-lite expression language, `passport.json` state lifecycle, CLI exit codes, and security controls for [Lightflow](../README.md).

---

## 1. Manifest Schema (`lightflow.yaml` / `lightflow.json`)

### Top-Level Fields

| Field | Type | Required | Description |
| :--- | :--- | :---: | :--- |
| `name` | `string` | Yes | Workflow identifier recorded in `passport.json`. |
| `description` | `string` | No | Human-readable summary of the workflow. |
| `actions` | `list[ActionDefinition]` | No | Registry mapping `id` to `python_import` (`pkg.module.func` or manifest-relative `actions.func`). |
| `stages` | `list[Stage]` | Yes | Ordered or DAG-linked stages to execute. |
| `secret_keys` | `list[string]` | No | Payload keys (matched at any depth under payload and `outputs.<stage>.<key>`; stage names may not collide with `secret_keys`) whose values and string occurrences are scrubbed as `<redacted>` in console output, `status`, `dry_run`, `visualizer.html`, and `subagent_action` dispatches (and rejected at compile time in `subagent_action.prompt`, `context_files`, and repair-enabled `post_condition`). |
| `strict_expressions` | `bool` | No | When `true`, selecting a missing key in a `run_if`, `post_condition`, `condition`, `instructions`, `waiting_instructions`, `subagent_action.prompt`, or `subagent_action.context_files` expression fails the stage (naming the closest key match or pointing to `payload.outputs.<stage>.<key>`) instead of returning `null`. Guard optional fields with `has()`. Required when `max_concurrency > 1`. |
| `max_concurrency` | `int` | No | Maximum independent DAG stages executed concurrently (`1`–`64`, default `1` for sequential execution). Values `> 1` require `strict_expressions: true`, schedule ready branches concurrently in one Python process (actions must be thread-safe) with serialized `Passport` commits, and enable **outputs-only isolation** (stages write only to `payload.outputs.<stage>` and read only ancestor entries under `payload.outputs`). Acts as a ceiling: throttle down for a single CLI invocation with `--max_concurrency=<1..N>` (including `--max_concurrency=1` for sequential debugging; raising above the manifest ceiling via CLI is rejected). |
| `protected_paths` | `list[string]` | No | Workflow-level files or directories (resolved relative to the manifest directory, or absolute / `~` paths) hashed with SHA-256 before and after every `subagent_action` stage so unauthorized edits fail immediately without blocking authorized downstream `python_action` stages. Detection only (not an OS sandbox). |
| `runner_target` | `string` | No | Optional custom CLI command prefix echoed in printed `Resume with:` hints. |

### Stage Fields

Each stage defines **exactly one** execution mechanism (`python_action`, `operator_action`, `polling_policy`, or `subagent_action`):

| Stage Field | Purpose |
| :--- | :--- |
| `name` | Unique stage identifier (must be a valid Python identifier; `"__program__"` is reserved for program-drift audit stamps; `subagent_action` stage names must additionally be ASCII `[A-Za-z_][A-Za-z0-9_]*` because receipt filenames embed the stage name). |
| `description` | Short human-readable label displayed in `status`, `dry_run`, and `visualizer.html`. |
| `run_after` | List of upstream stage names that must finish before this stage evaluates. |
| `run_if` | CEL-like boolean expression evaluated against `payload`; stage is stamped `SKIPPED` if `false`. |
| `post_condition` | Optional CEL-like boolean expression evaluated right after a stage produces its output (may read `payload.outputs.<self>` and upstream `payload.outputs.<ancestor>`). Must evaluate strictly to boolean `true`; `false`, a non-boolean, or an evaluation error (such as `MissingFieldError`) fails the stage (`python_action` participates in `retry_policy` and passes tentative output to `rollback_action`; `polling_policy` checks once `condition` holds, leaving already-persisted tick outputs unless `rollback_action` updates them; `operator_action` rejects `--resolution=APPROVE` while keeping the gate `PAUSED` and is not evaluated on `--resolution=REJECT`; `subagent_action` triggers bounded repair when `max_repairs > 0` — evaluating against a redacted base payload when `secret_keys` is set while preserving `payload.outputs.<self>` — and otherwise fails and runs `rollback_action` if configured). |
| `protected_paths` | Optional list of files or directories (resolved relative to the manifest directory, or absolute / `~` paths; skips `__pycache__`/`.pyc`, caps at 5,000 entries / 100 MiB, refuses filesystem root and Lightflow's state or dispatch dir) hashed before and after the stage (`python_action`, `polling_policy`, or `subagent_action`, unioned with workflow-level `protected_paths` on `subagent_action`; disallowed on `operator_action`). Any create, modify, or delete fails the stage immediately (never retried or auto-repaired; runs `rollback_action` if configured). Runtime contracts: paths absent at baseline record a `"missing"` sentinel so creation is detected; top-level symlinks hash both link target and target content while directory walks never follow symlinks (hashing link target strings only); pre-stage snapshot errors fail without running `rollback_action`; external `subagent_action` baselines commit atomically with `SUBAGENT_DISPATCH`, persist across `max_repairs`, and fail closed if stripped; in any multi-branch DAG (including `max_concurrency: 1`), do not protect a path that an independent branch writes to. |
| `effects` | Optional list of short human-readable strings declaring what the stage writes or calls (e.g. `"write:staging_db"`, `"POST /v1/deploys"`). Summarized up front (`Declared Effects Summary:` in `dry_run`, `Declared effects:` on fresh `start`, and a summary bar in `visualizer.html`). |
| `trigger_rule` | `ALL_SUCCESS` (default: runs when all upstreams succeeded), `NONE_FAILED` (runs once upstreams finished and none failed — used for join stages after complementary `run_if` branches), or `ALL_DONE` (runs even after an upstream failure or rejection — used for cleanup stages). |
| `python_action` | Calls a registered Python function (`action_id`, optional `static_kwargs` dict). |
| `operator_action` | Suspends the process with `exit 2` (`instructions` CEL-like string expression, optional `json_schema` object) and yields back to the main agent / human operator. |
| `polling_policy` | Repeatedly runs `poll_tick_action` until `condition` evaluates to `true` (`interval_seconds`: integer `1`–`3600`, default `30`; `timeout_seconds`: integer `0`–`86400`, default `3600`; optional `max_attempts`: integer `0`–`1000`, where `0` disables the attempt cap; optional `waiting_instructions`: CEL string expression rendered redacted on `status` and exit-`5` yield to surface unblock links or next actions; setting `timeout_seconds: 0` requires a positive `max_attempts`; setting *both* `poll_tick_action` and stage-level `python_action` is rejected, while stage-level `python_action` alone remains a backwards-compatible fallback for `poll_tick_action`). Each tick's output dict is merged into `payload.outputs.<stage>` (and top-level `payload` in sequential `max_concurrency: 1` mode) before `condition` and `waiting_instructions` are checked; consecutive identical tick messages are deduplicated in console logs with a 10-minute heartbeat, and tick progress is saved to `passport.json`. |
| `subagent_action` | Delegates the stage to an isolated subagent with a required CEL `prompt` (must evaluate to a non-empty string), optional object `json_schema` (defaults to `{"type": "object"}`), optional `context_files` (list of CEL expressions resolving to file path `str` or `list[str]`), and `toolset` (`READ_WRITE` default, `READ_ONLY`, or `NONE` — pre-validates UTF-8 & 128 KiB cap before exit 6). Optional fields: `role`, `subagent_type`, `workspace` (`INHERIT`/`inherit` default, `BRANCH`/`branch`, or `SHARE`/`share`; `branch`/`share` are ephemeral — commit/push or return patches in the JSON output), `model`, `inherit_context` (`false` default; when `true`, forwards bounded parent context), and `max_repairs` (integer `0`–`10`, default `0`: bounded automatic re-dispatch with redacted failure feedback when `json_schema`, serialization, or `post_condition` fails; does not trigger on explicit `status: FAILED` or `protected_paths` tamper failures). Exits with `exit 6` (`DISPATCHED`), writes a SHA-256-pinned dispatch bundle under `$LIGHTFLOW_DISPATCH_DIR`, and ingests atomic `result_<stage>.json` receipts or manual `resume --stage=<name> --payload='{...}'` / `--status=FAILED --error='...'` submissions. Supports stage-level `timeout_seconds`, `post_condition`, `protected_paths`, `effects`, and `rollback_action`; cannot be combined with `retry_policy`. |
| `retry_policy` | Opt-in retry for `python_action` exceptions and timeouts (`max_attempts`: integer `1`–`20`, default `1`; `initial_backoff_seconds`: integer `1`–`3600` whole seconds, default `5`; `backoff_multiplier`: float `1.0`–`10.0`, default `2.0`, capped at `300`s) with ±10% random jitter. Syntax, import, and signature errors fail immediately without retry. |
| `rollback_action` | Compensating `python_action` invoked automatically after a stage exhausts its retries, when an `operator_action` gate is rejected (`--resolution=REJECT`), or when a `subagent_action` fails. Its returned dict delta is recorded under `payload.outputs.<stage>` (and merged into top-level `payload` in sequential `max_concurrency: 1` mode, except on `subagent_action` stages which always stay outputs-only). |
| `timeout_seconds` | Bounds how long the engine waits per attempt (`0`–`86400`s; `0` disables the bound). See [Timeouts, Retries & Rollbacks](#timeouts-retries--rollbacks) below. |

### Stage Output Namespacing & Parallel Isolation

- **Sequential workflows (`max_concurrency: 1`, default):** When a `python_action`, `polling_policy`, `operator_action`, or `rollback_action` stage returns a delta (e.g. `fetch` returning `({"count": 500}, "Fetched 500 rows")`), Lightflow writes it to two places:
  1. **Per-stage namespace (`payload.outputs.fetch.count`)** — immutable snapshot of that stage's output, immune to later stages returning the same key name.
  2. **Top-level `payload.count`** — flat convenience view (last writer wins; `outputs` is a reserved top-level key that `start --payload` may not set, while `dry_run --payload` may seed `outputs.<stage>` to simulate downstream branches). If a later stage overwrites a top-level key set by an earlier stage *and* any expression reads `payload.<key>`, the engine prints `⚠️ [stage] overwrote top-level payload.<key>`. Run `lightflow status --log_id=<id> --verbose` to inspect per-key provenance.
  - **`subagent_action` outputs are always isolated**: Even in sequential (`max_concurrency: 1`) workflows, `subagent_action` results (and any `rollback_action` delta on a `subagent_action` stage) are written strictly to `payload.outputs.<stage>` and never mirrored into top-level `payload`, preventing model-generated keys from overwriting trusted top-level workflow inputs.
- **Parallel workflows (`max_concurrency > 1`):** Require `strict_expressions: true` and run in **outputs-only mode**:
  1. Every stage (`python_action`, `polling_policy` ticks, `operator_action` decisions, `subagent_action` results, and `rollback_action`) writes **only** to `payload.outputs.<stage>`. Top-level `payload` holds only initial `--payload` inputs, `resume --payload` overrides, and `operator`.
  2. Each stage receives an isolated snapshot whose `payload.outputs` is filtered to its transitive `run_after` ancestors (plus itself while polling), guaranteeing 100% thread-order-independent determinism across both expressions and Python actions.
  3. Accidental top-level reads (`payload.approved`) of keys produced by an ancestor fail loudly in both `dry_run` and runtime with an exact `payload.outputs.<stage>.<key>` suggestion, and `polling_policy.condition` must reference `payload.outputs.<self>` rather than top-level keys.

Action input payloads are wrapped in `TrackedPayload`: actions that mutate and return the input `payload` dict only record keys they wrote or mutated in place under `payload.outputs.<stage>` (preventing repeated copies of large untouched blobs in `passport.json`). Prefer returning a small delta dict or mutating `payload` in place rather than returning a shallow copy (`{**payload, "k": v}`). See [`examples/parallel_release_checks/`](../examples/parallel_release_checks/README.md) for a complete runnable fan-out / fan-in walkthrough.

### Timeouts, Retries & Rollbacks

Python threads cannot be forcibly killed from user space. When `timeout_seconds` expires on a `python_action` or polling tick:
- The engine stops waiting and raises `StageTimeoutError`, while the timed-out worker thread continues in the background until its underlying I/O call returns (always pass explicit timeouts to HTTP/DB clients inside actions).
- If `retry_policy` has remaining attempts, the engine waits for the backoff interval and checks whether the timed-out thread finished during the backoff. If it is still running when the backoff ends, the engine **does not start a concurrent retry** (preventing overlapping side effects) and fails with an explicit `"not retried"` note.
- Before invoking `rollback_action`, the engine waits up to one additional `timeout_seconds` window for any in-flight worker thread to exit; if the worker is still alive, rollback is skipped with an explicit warning in the stamp message.
- A polling tick is additionally bounded by what is left of `polling_policy.timeout_seconds`, so a hung tick cannot outlive the polling budget even when the stage sets no `timeout_seconds`. Running out of polling budget *during* a tick is treated like running out *between* ticks: the stage yields (exit `5`, no rollback) and `resume` polls again. Only a `stage.timeout_seconds` expiry is a hard failure with rollback.
- On a `subagent_action`, stage-level `timeout_seconds` bounds the subagent via `with_budget(..., max_seconds=...)` (falling back to `asyncio.wait_for`) inside `run_<id>.py`, or via a bounded daemon worker thread when running in-process through `subagent_executor`.

### Secret Redaction (`secret_keys`)

Listing key names in top-level `secret_keys` (e.g., `secret_keys: [api_token, db_password]`) protects sensitive values across all human- and agent-facing surfaces:
- **Key matching at any depth**: Both `payload.api_token` and `payload.outputs.<stage>.api_token` are replaced with `<redacted>`.
- **Substring scrubbing**: Non-empty string values stored under a secret key are also scrubbed if interpolated into other payload strings, stamp messages, console progress lines, gate `Instructions`, `status` (including `--verbose`), `dry_run`, or `visualizer.html`.
- **Opaque derived values**: If an action derives a new opaque secret (such as a hash or a server-minted session token) and returns it under a different key name, include that key name in `secret_keys` as well.
- **Subagent isolation (`subagent_action`)**: `compile()` rejects any `subagent_action.prompt` or `context_files` expression (and `post_condition` when `max_repairs > 0`) that references a `secret_keys` field name (or performs opaque dynamic `payload[...]` / `string(payload)` access when `secret_keys` is set), and at runtime rendered prompts, repair feedback, and error messages are redacted before leaving Lightflow.
- **On-disk persistence**: `passport.json` retains the unredacted values so downstream stages can read them on `resume`. On POSIX, the state directory is created with mode `0700` (on Windows, rely on a user-private directory and avoid pointing `LIGHTFLOW_STATE_DIR` at a shared folder when using `secret_keys`).

### Subagent Dispatch Protocol, Receipts & `subagent_executor`

| `toolset` | Meaning | `context_files` Delivery | Antigravity (`run_workflow`) | Claude Code (`Agent`) | Codex (`spawn_agent`) |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `READ_WRITE` *(default)* | Full edit/shell tools | Resolved absolute file paths | `type_name="self"` | Full tools | Default agent |
| `READ_ONLY` | Read-only tools (no edits/shell) | Resolved absolute file paths | `type_name="research"` (never downgrades to `"self"`) | `Explore` / read-only tools | `explorer` / read-only |
| `NONE` | Pure reasoning (prompt-enforced no tools) | UTF-8 text pre-validated & inlined in prompt (<= 128 KiB total) | Read-only subagent (`"research"`) with explicit prompt constraint forbidding tool calls | No tool calls (inline `context_files`) | No tool calls (inline `context_files`) |

- **Trust model**: "Isolated" means a **fresh LLM conversation context, not an OS security sandbox**. Lightflow runs as the invoking local user; `toolset` is a contract requested of the host agent, `context_files` accepts any readable path referenced by the workflow (outside the Lightflow state directory), and receipts inside the verified `0700` batch directory are trusted from the same OS user once their `dispatch_id`, `stage_name`, and `json_schema` validate.
- **JSON Schema validation (`json_schema`)**: Both `operator_action` and `subagent_action` validate against full JSON Schema Draft 7 when `jsonschema` is installed. In zero-dependency stdlib-fallback mode, Lightflow enforces `type` (string or union list), `const`, `enum`, `minimum`, `maximum`, `minLength`, `maxLength`, `required`, `properties` (including nested objects), `additionalProperties` (bool or schema), `items`, `minItems`, and `maxItems`. On `subagent_action` completion, `resume` prints a compact secret-redacted `Output:` preview (capped at 600 chars) to `stdout`.

- **Dispatch bundle location (`$LIGHTFLOW_DISPATCH_DIR`)**: Bundles are written to `<LIGHTFLOW_DISPATCH_DIR>/<state_dir_hash>/<dispatch_id>/` (defaulting to `<tempdir>/lightflow_dispatch_<uid>` via Python's `tempfile.gettempdir()`, which respects `$TMPDIR` on POSIX and `%TEMP%` on Windows). Run and batch directories are created with mode `0700` (existing custom `LIGHTFLOW_DISPATCH_DIR` roots are left with their original mode). Each batch uses a fresh monotonic ID with a random nonce (`dNNNN_<12hex>`), refuses to adopt pre-existing batch directories, and writes `dispatch_<id>.json` + `run_<id>.py` (SHA-256-pinned to the manifest).
- **Receipt JSON schema (`result_<stage>.json`)**: External runners write one atomic JSON file per completed or failed stage into `<batch_dir>/result_<stage>.json` (both `dispatch_id` and `stage_name` are required and must match the dispatched batch and stage):

  ```json
  {
    "stage_name": "security_review",
    "dispatch_id": "d0001_a1b2c3d4e5f6",
    "status": "COMPLETED",
    "output": {"risk_level": "LOW", "summary": "SQL parameterized."},
    "error": "",
    "conversation_ids": [],
    "elapsed_seconds": 12.4
  }
  ```

  Set `"status": "FAILED"` and a non-empty `"error"` string to report a failure (which triggers `rollback_action` if configured).
- **In-process Python `subagent_executor`**: Pass a synchronous callable `(SubagentDispatchRequest) -> dict[str, Any]` to `LightflowRunnerCLI(subagent_executor=fn)` or `LightflowEngine(..., subagent_executor=fn)` to execute `subagent_action` stages in-process (ideal for unit tests and embedded Python applications). Note that `subagent_executor` receives the raw evaluated `SubagentDispatchRequest` (`prompt`, resolved `context_files` paths, `toolset`, `json_schema`, `model`, `workspace`, `inherit_context`); unlike the generated `run_<id>.py` runner, custom Python executors are responsible for reading/inlining `req.context_files` and enforcing `req.toolset` / `req.model` / `req.inherit_context` (Lightflow still validates the returned dict against `req.json_schema` and enforces stage `timeout_seconds`). See [`examples/subagent_review_pipeline/`](../examples/subagent_review_pipeline/README.md).

---

## 2. CEL-Lite Expression Reference

`run_if`, `post_condition`, `polling_policy.condition`, `polling_policy.waiting_instructions`, `operator_action.instructions`, `subagent_action.prompt`, and `subagent_action.context_files` use a safe, pure-Python AST evaluator supporting a subset of [Common Expression Language (CEL)](https://cel.dev) syntax (no `eval()` or native C/Go dependencies).

- **Logical & Comparison Operators**: `&&` (or `and`), `||` (or `or`), `!` (or `not`), `==`, `!=`, `<`, `<=`, `>`, `>=`, `in`, `not in`, ternary `cond ? a : b`
- **Arithmetic & String Concatenation**: `+` (auto-coerces primitives when concatenated onto a string), `-`, `*`, `/`, `%` (numeric modulo only)
- **Null-Safe Built-ins**:
  - `has(payload.a.b)` — `true` if the field path exists and its value is non-null
  - `size(x)` / `len(x)` — length of a string, list, or dict (`0` for `null`)
  - `string(x)` — converts to string (`""` for `null`, `"true"` / `"false"` for booleans)
  - `int(x)`, `double(x)`, `bool(x)` — type conversions (`0` / `0.0` / `false` for `null`)
- **String & Collection Methods**: `contains()`, `startsWith()`, `endsWith()`, `replace(old, new)`, `split(sep)`, `strip()`, `lower()`, `upper()`, `get(key, default)`
- **Compile-Time Validation & Complexity Caps**: `compile()` parses every expression in the manifest, enforces a nesting depth cap of `128` (flat associative `+` chains do not count toward nesting depth) and a total AST node cap of `2048` (compute complex strings in a `python_action` if an expression exceeds the cap), and verifies that any `payload.outputs.<stage>` reference names an existing stage that is an upstream dependency in `run_after`.
- **Memory Caps**: Sequence repetition (`*`) is capped at `10,000` elements and string/list evaluation results are capped at `100,000` characters/items to prevent accidental OOM DoS.

---

## 3. Execution Lifecycle & Failure Semantics

### Where State Lives

- Default path: `~/.lightflow/lightflow_state_<log_id>/passport.json` (override the root directory with `LIGHTFLOW_STATE_DIR=/path/to/dir`).
- Each run directory is guarded by an OS advisory lock (`fcntl.flock` on POSIX, `msvcrt.locking` on Windows) and updated via atomic temp-file-and-rename writes.
- Every gate decision and subgraph re-arm records operator attribution (`--operator`, `LIGHTFLOW_OPERATOR`, or `<user> (agent:<ANTIGRAVITY_CONVERSATION_ID>)`).

### Stage Stamp State Machine

Each stage carries an append-only list of **stamps** in `passport.json`. A stage's effective state is its *most recent* stamp; earlier stamps remain as an audit trail.

```mermaid
stateDiagram-v2
    [*] --> Unstamped: never reached
    Unstamped --> PENDING: engine starts stage
    PENDING --> COMPLETED: action returned
    PENDING --> FAILED: action raised (retries exhausted)
    PENDING --> PAUSED: operator_action reached (exit 2)
    Unstamped --> DISPATCHED: subagent_action handed off (exit 6)
    PENDING --> DISPATCHED: re-armed subagent_action re-dispatched (exit 6)
    DISPATCHED --> COMPLETED: receipt or --stage --payload ingested
    DISPATCHED --> REPAIR: bad receipt schema/post_condition (max_repairs remaining)
    REPAIR --> DISPATCHED: resume re-dispatches with redacted feedback (exit 6)
    DISPATCHED --> FAILED: failed receipt, --status=FAILED, or bad receipt after max_repairs exhausted
    FAILED --> COMPLETED: subagent manual recovery (--stage --payload; clears rollback keys)
    Unstamped --> SKIPPED: run_if false / upstream skipped
    Unstamped --> FAILED: upstream failed (ALL_SUCCESS)
    PAUSED --> COMPLETED: resume --resolution=APPROVE (auto-sets approved=true)
    PAUSED --> FAILED: resume --resolution=REJECT
    FAILED --> PENDING: start/resume re-arms subgraph
    COMPLETED --> [*]
```

### Failure, Collateral & Re-Arming Rules

1. **Failure & Rollback**: When a stage exhausts its retries, it is stamped `FAILED` with its traceback, and its `rollback_action` executes if configured.
2. **Collateral vs. Independent Branches**: Downstream dependents under `ALL_SUCCESS` are stamped `FAILED` with `reason = UPSTREAM_FAILED` (reported as `⛔ blocked` by `status`), while independent parallel branches in a diamond DAG continue to completion and `ALL_DONE` cleanup stages still run.
3. **Selective Subgraph Re-Arming**: Running `lightflow resume --log_id=<id>` appends a fresh `PENDING` stamp to failed stages and their collateral dependents—re-running only the broken subgraph while preserving completed upstream stages. Pass `--stage=<name> --cascade=false` to re-arm a single failed stage without re-arming its downstream dependents.
4. **Automatic `ALL_DONE` Cleanup Re-Arming**: If an `ALL_DONE` cleanup stage already ran because an upstream stage failed or a gate was rejected, re-arming that failure or re-opening the rejected gate automatically re-arms the `ALL_DONE` stage (`↻ cleanup re-armed …`) and any completed stages downstream of it so cleanup and post-cleanup stages run again at the true end of the workflow.
5. **Interrupted In-Flight Stages (At-Least-Once Semantics)**: If a process is killed while a stage is actively executing (`PENDING`), `status` reports it as `interrupted` (`INCOMPLETE`) and `resume` prints a warning (`⚠️ Stage '<name>' was interrupted mid-run and will be executed again; make sure it is idempotent.`) before re-executing it.
6. **Manual `--stage` Validation vs. Receipt Ingestion**: Supplying invalid JSON or a `--payload` that fails `json_schema` or `post_condition` manually via `resume --stage=<subagent> --payload=...` rejects the CLI call (`exit 1`) and leaves the stage `DISPATCHED` so you can fix and retry. On-disk `result_<stage>.json` receipts with corrupt JSON or missing or mismatched `dispatch_id`/`stage_name` likewise abort `resume` cleanly (`exit 1`) without firing `rollback_action` so the file can be fixed or deleted. A structurally valid receipt whose `output` fails `json_schema`, serialization, or `post_condition` automatically re-dispatches with redacted feedback (`SUBAGENT_REPAIR`, `exit 6`) while `max_repairs` attempts remain, and otherwise stamps the stage `FAILED` and runs `rollback_action` if configured. Explicit `"status": "FAILED"` receipts and `protected_paths` tamper failures never trigger auto-repair and fail immediately.
7. **Program-Digest Audit Trail (`program_digests` & `PROGRAM_CHANGED`)**: At `start` (and backfilling any newly resolved on-disk modules at pause/dispatch/wait checkpoints without overwriting existing baselines or recording ephemeral `sys.modules`-only modules), Lightflow locates the manifest file and declared `python_import` action modules on disk without executing imports (checking the manifest directory, enclosing package/namespace roots, CWD, and `sys.path`, or strictly `sys.path` when `LIGHTFLOW_ALLOWED_IMPORT_PREFIXES` is set, capped at 16 MiB per file; modules placed only in an unrelated CWD outside the manifest tree or `sys.path` require running from the same CWD or setting `PYTHONPATH`) and records their SHA-256 digests in `passport.json` (`program_digests`). On `resume` (or calling `start` on an existing run), if any recorded file changed on disk, Lightflow prints a warning (`⚠️ Program changed since last checkpoint: ...`), appends a `PROGRAM_CHANGED` audit stamp (reserved `stage_name: "__program__"`) to `passport.stamps`, refreshes the stored digests, and continues—preserving the fix-and-resume workflow while making mid-run edits visible in `status` (quiet when `COMPLETED` or `RUNNING`), `status --verbose`, and `visualizer.html`. Legacy Passports without `program_digests` backfill silently on first resume without emitting a spurious `PROGRAM_CHANGED` stamp.
8. **Relative Path Resolution**: Relative `--payload=@file` and `--payload_file` paths resolve against the current working directory first, falling back to `BUILD_WORKING_DIRECTORY` and `BUILD_WORKSPACE_DIRECTORY` when set; relative `--lightflow` paths resolve against the current working directory.

---

## 4. CLI Commands, Exit Codes & Notifications

### CLI Commands

```bash
# Preview DAG topology, expressions, schemas, output-isolation rules, and dry_run-capable actions
lightflow dry_run --lightflow=<dir_or_manifest> [--payload='{...}'] [--max_concurrency=<1..64>]

# Start a run (accepts inline JSON, --payload=@file.json, --payload=@-, or --payload_file=file.json;
# --max_poll_wait_seconds=N bounds foreground polling wait per stage, 0 probes 1 tick and yields exit 5 if unmet;
# --max_concurrency=N throttles worker count down (1..manifest max_concurrency) for this CLI invocation only (raising above the manifest ceiling is rejected)
lightflow start --lightflow=<dir_or_manifest> --log_id=<id> [--payload='{...}'] [--max_poll_wait_seconds=<N>] [--max_concurrency=<1..64>] [--force]

# Resolve a paused operator_action gate (--lightflow is remembered from start;
# --resolution=APPROVE automatically records approved=true in payload.outputs.<gate>,
# so gates whose json_schema only requires approved need no --payload;
# --resolution and --comment require --stage and are refused without it)
lightflow resume --log_id=<id> --stage=<gate> --resolution=APPROVE [--payload='{...}'] [--max_concurrency=<1..64>]
lightflow resume --log_id=<id> --stage=<gate> --resolution=REJECT [--comment="..."] [--max_concurrency=<1..64>]

# Submit a dispatched (or failed) subagent_action stage manually, report failure,
# or call bare `lightflow resume --log_id=<id>` to auto-ingest result_<stage>.json receipts
lightflow resume --log_id=<id> --stage=<subagent_stage> --payload='{...}'
lightflow resume --log_id=<id> --stage=<subagent_stage> --status=FAILED --error='reason'

# Retry failed stages, ingest subagent receipts, or re-probe waiting polling stages without repeating completed upstream stages
lightflow resume --log_id=<id> [--payload='{...}'] [--max_poll_wait_seconds=<N>] [--max_concurrency=<1..64>]

# Inspect run status (exits with the run's own status code; --verbose adds payload, sequential provenance, stamps, Mermaid)
lightflow status --log_id=<id> [--verbose]

# List all saved runs under $LIGHTFLOW_STATE_DIR
lightflow list [--state_dir=<dir>]

# Generate a zero-CDN standalone HTML5 DAG & timeline inspector (--out is an alias for --output)
lightflow visualize --log_id=<id> [--output=viz.html]

# Print a static Mermaid flowchart of the workflow DAG
lightflow render --lightflow=<dir_or_manifest>

# Delete saved state and local subagent dispatch bundles for a run (leaves external workflow artifacts untouched)
lightflow cleanup --log_id=<id>
```

### Process Exit Codes

Both `start`/`resume` and `status` exit with the code corresponding to the run's state:

| Exit Code | Meaning | Next Step |
| :---: | :--- | :--- |
| `0` | Workflow completed (or was already completed). | Done. |
| `1` | Stage failure, rejected gate (`🛑`), interrupted stage, stranded repair (`REPAIR`), compile error, or invalid gate/subagent payload. | Inspect `lightflow status`, fix the cause (or run bare `lightflow resume` for a stranded `REPAIR` stage), and run `lightflow resume`. |
| `2` | Suspended at one or more `operator_action` gates awaiting human/main-agent input. | Follow the printed `Instructions` and run the printed `lightflow resume --stage=<name> --resolution=APPROVE ...` command. |
| `3` | No saved state found for `--log_id` (`status`, `resume`). | Check `lightflow list` or start a new run with `lightflow start`. |
| `4` | Another process currently holds the run's advisory lock. | Wait for the active process to finish, then check `lightflow status`. |
| `5` | Waiting: a `polling_policy` stage yielded (timeout, `--max_poll_wait_seconds`, or `max_attempts`) before its condition was met. | Follow any printed `Instructions:`, then run `lightflow resume --log_id=<id>` once the condition holds (add `--max_poll_wait_seconds=0` to probe once). |
| `6` | Dispatched: one or more `subagent_action` stages were handed off (`dispatch_<id>.json` + `run_<id>.py`). Precedence: `1 > 6 > 2 > 5`. | Execute the printed `run_workflow(ScriptPath=...)` script (or spawn isolated subagents and write `result_<stage>.json` / pass `--stage=<subagent> --payload='{...}'` or `--status=FAILED --error='...'`), then run `lightflow resume --log_id=<id>`. |

### Actionable `dry_run` Diagnostics

If a Python action function accepts `dry_run: bool = False` in its signature, `lightflow dry_run` invokes it with `dry_run=True` so downstream expressions, `post_condition`, `operator_action.instructions`, `subagent_action.prompt`, and `subagent_action.context_files` can be previewed with simulated data (`dry_run --payload` may also seed `outputs.<stage>` directly to test specific branches, whereas `start --payload` forbids top-level `outputs`; both `operator_action` and `subagent_action` synthesize mock outputs from their `json_schema` — a `False` `post_condition` on a synthesized mock is noted as checked at runtime while non-boolean results or upstream key typos fail `[WOULD FAIL]` — and `subagent_action` warns on ephemeral `workspace: branch|share` or `inherit_context: true` with `secret_keys`). When stages declare `effects`, `dry_run` prints a consolidated `Declared Effects Summary:` card (and fresh `start` prints `Declared effects:`). At the end of a preview, `dry_run` prints:
- A `Summary:` line (`N simulated, M not simulated`, plus gates, subagent stages, skipped, deferred, and would-fail counts).
- A copy-pasteable `💡 --payload='{...}'` seed hint when `run_if` branches read top-level keys that were not supplied.
- Any `stage→action` pairs whose Python functions do not yet accept `dry_run: bool = False`.

### Milestone Push Notifications (`LIGHTFLOW_NOTIFY`)

When running inside an `agentapi`-compatible host (`ANTIGRAVITY_CONVERSATION_ID` set and `agentapi` on `PATH`):
- `LIGHTFLOW_NOTIFY=off` *(default)*: Disables background push notifications so synchronous CLI calls do not double-notify an agent that already reads `stdout`.
- `LIGHTFLOW_NOTIFY=milestones`: Pushes notifications only on gate suspensions, stage failures, gate rejections, rollbacks, and final workflow completion (ideal for detached/background runs).
- `LIGHTFLOW_NOTIFY=all`: Pushes a notification on every stage entry and completion.

### Import Allowlisting (`LIGHTFLOW_ALLOWED_IMPORT_PREFIXES`)

`python_import` executes arbitrary Python by design — treat manifests as code. When running manifests authored by an untrusted source or agent, set `LIGHTFLOW_ALLOWED_IMPORT_PREFIXES=my_pkg.actions,examples` (or pass `allowed_import_prefixes` to `LightflowEngine`). The executor will reject any `python_import` outside those module prefixes and disable manifest-local `sys.path` injection and module cache eviction so files in the manifest directory cannot shadow allowlisted packages.
