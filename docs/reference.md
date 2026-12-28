<!-- mdformat global-off -->

# Lightflow Technical Reference

This document covers the manifest schema, CEL-lite expression language, `passport.json` state lifecycle, CLI exit codes, and integrity controls for [Lightflow](../README.md).

---

## 1. Manifest Schema (`lightflow.yaml` / `lightflow.json`)

### Top-Level Fields

| Field | Type | Required | Description |
| :--- | :--- | :---: | :--- |
| `name` | `string` | Yes | Workflow identifier recorded in `passport.json`. |
| `description` | `string` | No | Human-readable summary of the workflow. |
| `actions` | `list[ActionDefinition]` | No | Registry mapping `id` to `python_import` (`pkg.module.func` or manifest-relative `actions.func`). |
| `stages` | `list[Stage]` | Yes | Ordered or DAG-linked stages to execute. |
| `secret_keys` | `list[string]` | No | Payload key names (matched at any depth; stage names may not collide) scrubbed as `<redacted>` across CLI output, `status`, `dry_run`, `visualizer.html`, and `subagent_action` dispatches. See [Secret Redaction](#secret-redaction-secret_keys). |
| `strict_expressions` | `bool` | No | When `true`, selecting a missing key in any CEL or `*_template` expression fails the stage (naming the closest match or `payload.outputs.<stage>.<key>`) instead of returning `null`. Guard optional fields with `has()`. Required when `max_concurrency > 1`. |
| `max_concurrency` | `int` | No | Max concurrent independent DAG stages (`1`–`64`, default `1`). Values `> 1` require `strict_expressions: true`, enable outputs-only isolation, and act as a ceiling (CLI `--max_concurrency=<1..N>` may throttle down, never raise). See [Stage Output Namespacing & Parallel Isolation](#stage-output-namespacing--parallel-isolation). |
| `protected_paths` | `list[string]` | No | Workflow-level files/dirs hashed with SHA-256 before and after every `subagent_action` stage (detection only, not an OS sandbox). During R&D, keep actively-edited workflow code out of `protected_paths`. See [Verification & Integrity Guardrails](#verification--integrity-guardrails). |
| `runner_target` | `string` | No | Optional custom CLI command prefix echoed in printed `Resume with:` hints. |

### Stage Fields

Each stage defines **exactly one** execution mechanism (`python_action`, `operator_action`, `polling_policy`, `subagent_action`, or `repeat_until`):

| Stage Field | Purpose |
| :--- | :--- |
| `name` | Unique valid Python identifier (`"__program__"` reserved for drift stamps; `repeat_until` loop/inner names cannot start with `_` or contain `__`, inner names cannot collide with outer stages, and outer names cannot start with `{loop}__`; `subagent_action` names must be ASCII `[A-Za-z_][A-Za-z0-9_]*`). |
| `description` | Short human-readable label displayed in `status`, `dry_run`, and `visualizer.html`. |
| `run_after` | List of upstream stage names that must finish before this stage evaluates. |
| `run_if` | CEL-lite boolean expression evaluated against `payload`; stage is stamped `SKIPPED` if `false`. |
| `post_condition` | Optional strict-boolean CEL expression checked right after stage output is produced (may read `payload.outputs.<self>` and ancestors). See [Verification & Integrity Guardrails](#verification--integrity-guardrails). |
| `protected_paths` | Optional list of files/dirs hashed before and after `python_action`, `polling_policy`, or `subagent_action` (unioned with workflow-level `protected_paths` on subagents; disallowed on `operator_action`). See [Verification & Integrity Guardrails](#verification--integrity-guardrails). |
| `effects` | Optional list of short strings declaring side effects (e.g. `"write:staging_db"`, `"POST /v1/deploys"`), summarized up front in `dry_run`, fresh `start`, and `visualizer.html`. |
| `trigger_rule` | `ALL_SUCCESS` (default), `NONE_FAILED` (join after complementary `run_if` branches), or `ALL_DONE` (runs even after upstream failure/rejection, for cleanup stages). |
| `python_action` | Calls a registered Python function (`action_id`, optional `static_kwargs`, optional declarative `dry_run_output` — allowed on `python_action` and `poll_tick_action`, disallowed on `rollback_action`, no reserved `"outputs"` key). Inside `repeat_until`, callables declaring an explicit `loop` param receive loop context. |
| `operator_action` | Suspends with `exit 2` (`instructions_template` plain text with `${...}` or CEL `instructions`, mutually exclusive; optional `json_schema` object) and yields to the main agent / human operator. |
| `polling_policy` | Repeatedly runs `poll_tick_action` until `condition` holds (`interval_seconds`: int `1`–`3600`, default `30`; `timeout_seconds`: int `0`–`86400`, default `3600`; `max_attempts`: int `0`–`1000`, `0` disables cap; optional `waiting_instructions[_template]` rendered redacted on `status` and exit-`5` yield). `timeout_seconds: 0` requires `max_attempts > 0`; setting both `poll_tick_action` and stage-level `python_action` is rejected (stage-level `python_action` alone remains a legacy fallback). Each tick merges into `payload.outputs.<stage>` (and top-level `payload` when `max_concurrency: 1`), saves progress to `passport.json`, and deduplicates identical log lines with a 10-minute heartbeat. |
| `subagent_action` | Delegates to an isolated subagent (`exit 6`) with required `prompt_template` or CEL `prompt` (mutually exclusive, non-empty string), optional object `json_schema` (default `{"type": "object"}`), optional `context_files` (list of CEL expressions resolving to file path `str` or `list[str]`), `toolset` (`READ_WRITE` default, `READ_ONLY`, `NONE`), `role` / `role_template` (mutually exclusive; non-empty single-line string), `subagent_type`, `workspace` (`inherit` default, `branch`, `share`; `branch`/`share` ephemeral — commit/push or return patches in JSON), `model` (supports `${loop.*}`/`${loop.vars.*}` inside `repeat_until`), `inherit_context` (`false` default), and `max_repairs` (`0`–`10`, default `0`). Supports `timeout_seconds`, `post_condition`, `protected_paths`, `effects`, `rollback_action`; disallows `retry_policy`. See [Subagent Dispatch Protocol](#subagent-dispatch-protocol-receipts--subagent_executor). |
| `repeat_until` | Statically unrolled bounded loop (`stages`, `max_iterations` `1`–`25`, <= 250 expanded stages, strict-boolean `until`, optional `on_max_iterations` `COMPLETE`/`FAIL`, `include_history`, `iteration_vars`). Supports outer `run_after`, `run_if`, `trigger_rule`, `post_condition`; no nested loops. See [Bounded Loops (`repeat_until`)](#bounded-loops-repeat_until). |
| `retry_policy` | Opt-in retry for `python_action` exceptions/timeouts (`max_attempts` int `1`–`20`, default `1`; `initial_backoff_seconds` int `1`–`3600`, default `5`; `backoff_multiplier` float `1.0`–`10.0`, default `2.0`, capped at `300`s) with ±10% jitter. Syntax, import, and signature errors fail without retry. |
| `rollback_action` | Compensating `python_action` (`action_id` + optional `static_kwargs`) invoked after retries exhaust, gate `--resolution=REJECT`, or `subagent_action` failure. Delta records under `payload.outputs.<stage>` (and top-level `payload` in sequential mode, except on `subagent_action` which stays outputs-only). |
| `timeout_seconds` | Bounds wait per attempt (`0`–`86400`s; `0` disables). See [Timeouts, Retries & Rollbacks](#timeouts-retries--rollbacks). |

### Stage Output Namespacing & Parallel Isolation

- **Sequential workflows (`max_concurrency: 1`, default):** Deltas from `python_action`, `polling_policy`, `operator_action`, and `rollback_action` write to both:
  1. **`payload.outputs.<stage>`** — collision-free per-stage snapshot.
  2. **Top-level `payload.<key>`** — flat last-writer-wins mirror retained for legacy compatibility (`outputs` is reserved: forbidden in `start --payload`, allowed in `dry_run --payload` to seed `outputs.<stage>`). Prefer `strict_expressions: true` and `payload.outputs.<stage>.<key>` in all new manifests. Overwriting a top-level key that an expression reads prints `⚠️ [stage] overwrote top-level payload.<key>`; inspect provenance via `status --verbose`.
  - **`subagent_action` and `repeat_until` always stay outputs-only**: Even when `max_concurrency: 1`, subagent outputs (and their `rollback_action` deltas) plus all `repeat_until` inner stages and collectors write strictly to `payload.outputs.<stage>`, never top-level `payload`.
- **Parallel workflows (`max_concurrency > 1`):** Require `strict_expressions: true` and run in **outputs-only mode**:
  1. Every stage writes strictly to `payload.outputs.<stage>` (top-level `payload` holds only initial `--payload`, `resume --payload` overrides, and `operator`).
  2. Each stage sees only its transitive `run_after` ancestors under `payload.outputs` (plus itself while polling), guaranteeing thread-order-independent determinism.
  3. Accidental flat reads (`payload.approved`) of ancestor keys fail loudly in `dry_run` and runtime with an exact `payload.outputs.<stage>.<key>` suggestion, and `polling_policy.condition` must read `payload.outputs.<self>`.

Action inputs are wrapped in `TrackedPayload`: mutating and returning `payload` records only written/mutated keys under `payload.outputs.<stage>`. Prefer returning a small delta dict or mutating `payload` in place over shallow copies (`{**payload, "k": v}`). See [`examples/parallel_release_checks/`](../examples/parallel_release_checks/README.md).

### Timeouts, Retries & Rollbacks

Python threads cannot be forcibly killed from user space. When `timeout_seconds` expires on a `python_action` or polling tick:
- The engine raises `StageTimeoutError` while the worker thread continues until its underlying I/O finishes (pass explicit timeouts to HTTP/DB clients inside actions).
- Under `retry_policy`, the engine waits out the backoff and starts a retry only if the timed-out worker has exited; otherwise it fails with `"not retried"` so attempts never overlap.
- Before `rollback_action`, the engine waits up to one additional `timeout_seconds` for any live worker thread; if it is still running, rollback is skipped with a warning in the stamp message.
- A polling tick is also capped by the remaining `polling_policy.timeout_seconds`; exhausting the polling budget *during* a tick yields `exit 5` (no rollback) just like between ticks, whereas a `stage.timeout_seconds` expiry is a hard failure with rollback.
- On `subagent_action`, `timeout_seconds` enforces `with_budget(..., max_seconds=...)` (falling back to `asyncio.wait_for`) in `run_<id>.py`, or a bounded daemon worker thread under `subagent_executor`.

### Verification & Integrity Guardrails

- **`post_condition`**: Strict-boolean CEL expression evaluated right after a stage produces output (may read `payload.outputs.<self>` and ancestors). Returning `false`, a non-boolean, or raising an evaluation error (e.g. `MissingFieldError`) fails the stage:
  - `python_action`: participates in `retry_policy` and passes tentative output to `rollback_action` if retries exhaust.
  - `polling_policy`: evaluated once `condition` holds; already-persisted tick outputs stay in `passport.json` unless `rollback_action` updates them.
  - `operator_action`: rejects `--resolution=APPROVE` while keeping the gate `PAUSED` (not evaluated on `--resolution=REJECT`).
  - `subagent_action`: triggers automatic repair (`exit 6`) when `max_repairs > 0` (evaluating against a redacted base payload when `secret_keys` is set while preserving `payload.outputs.<self>`); otherwise fails and runs `rollback_action` if configured.
- **`protected_paths`**: Files or directories (resolved relative to the manifest directory, or absolute / `~` paths; skips `__pycache__`/`.pyc`, caps at 5,000 entries / 100 MiB, refuses filesystem roots and Lightflow's state or dispatch dir) hashed with SHA-256 before and after execution. Workflow-level `protected_paths` applies to every `subagent_action` stage; stage-level `protected_paths` applies to `python_action`, `polling_policy`, or `subagent_action` (unioned on subagents; disallowed on `operator_action`).
  - Any create, modify, or delete fails immediately (never retried or auto-repaired; runs `rollback_action` if configured).
  - Paths absent at baseline record a `"missing"` sentinel so creation is caught; top-level symlinks hash both link target and target content while directory walks never follow symlinks (hashing link target strings only).
  - Pre-stage snapshot errors fail without running `rollback_action`. External `subagent_action` baselines commit atomically with `SUBAGENT_DISPATCH`, persist across `max_repairs`, and fail closed if stripped from `passport.json`.
  - Detection only, not an OS sandbox. In any multi-branch DAG (even `max_concurrency: 1`), do not protect a path that an independent branch writes to.

### Secret Redaction (`secret_keys`)

Listing key names in top-level `secret_keys` (e.g., `secret_keys: [api_token, db_password]`; stage names cannot collide with `secret_keys`) scrubs values across all human- and agent-facing surfaces:
- **Any-depth matching & substring scrubbing**: Values under `secret_keys` (including `outputs.<stage>.<key>`, `static_kwargs`, and `dry_run_output`) render as `<redacted>` across `stdout`, `stderr`, `--json` envelopes, dict keys, stamp messages, gate `Instructions`, `status` (including `--verbose`), `dry_run`, and `visualizer.html`. Overwriting or clearing a secret key retroactively scrubs displaced secret strings from existing non-secret payload strings, dict keys, and stamps (without retaining an unbounded history of rotated literals). Raw `print()` calls inside user actions are not intercepted on `stderr`; list separate key names for derived opaque secrets (hashes, minted tokens).
- **Subagent compile-time & runtime isolation**: `compile()` rejects any `subagent_action.prompt`, `prompt_template`, `role_template`, `context_files`, or repair-enabled `post_condition` referencing a `secret_keys` name (or dynamic `payload[...]` / `string(payload)` access when `secret_keys` is set); rendered prompts, roles, repair feedback, and errors are redacted at runtime.
- **On-disk persistence**: `passport.json` keeps active values so later stages can read them on `resume`. State dirs are created `0700` on POSIX (use a user-private directory on Windows).

### Subagent Dispatch Protocol, Receipts & `subagent_executor`

| `toolset` | Meaning | `context_files` Delivery | Antigravity (`run_workflow`) | Claude Code (`Agent`) | Codex (`spawn_agent`) |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `READ_WRITE` *(default)* | Full edit/shell tools | Resolved absolute file paths | `type_name="self"` | Full tools | Default agent |
| `READ_ONLY` | Read-only tools (no edits/shell) | Resolved absolute file paths | `type_name="research"` (override via `LIGHTFLOW_READ_ONLY_SUBAGENT_TYPE`; never downgrades to `"self"`) | `Explore` / read-only tools | `explorer` / read-only |
| `NONE` | Pure reasoning (prompt-enforced no tools) | UTF-8 pre-validated & inlined (<= 128 KiB total) | Read-only subagent (`"research"` or `LIGHTFLOW_READ_ONLY_SUBAGENT_TYPE`) with explicit no-tool prompt constraint | No tool calls (inline `context_files`) | No tool calls (inline `context_files`) |

- **Trust model**: "Isolated" means a **fresh LLM conversation context, not an OS sandbox**. `toolset` is a contract requested of the host agent, `context_files` accepts readable paths outside the Lightflow state directory, and receipts inside the `0700` batch directory are trusted from the same OS user once `dispatch_id`, `stage_name`, and `json_schema` validate.
- **JSON Schema validation (`json_schema`)**: Enforces full Draft 7 when `jsonschema` is installed; in stdlib-fallback mode, enforces `type` (string or union list), `const`, `enum`, `minimum`, `maximum`, `minLength`, `maxLength`, `required`, `properties` (nested), `additionalProperties` (bool or schema), `items`, `minItems`, and `maxItems`. Multiple violations aggregate into one deterministic bulleted error (up to 10 + overflow count) so `max_repairs` fixes all defects in one turn. On completion, `resume` prints a compact redacted `Output:` preview (capped at 600 chars) to `stdout`.
- **Dispatch bundle location (`$LIGHTFLOW_DISPATCH_DIR`)**: Written to `<LIGHTFLOW_DISPATCH_DIR>/<state_dir_hash>/<dispatch_id>/` (default `<tempdir>/lightflow_dispatch_<uid>`). Custom roots are recorded in `<state_dir>/.dispatch_root` (`0600`) so subsequent `status`/`resume`/`cleanup` find bundles even when the env var is unset. Changing `LIGHTFLOW_DISPATCH_DIR` mid-run (custom or default) warns on `stderr`, sets `dispatched.batch_dir`/`manifest_path`/`runner_script_path` to `null` with `dispatch_root_mismatch` in `status --json`, and refuses to overwrite `.dispatch_root` while `DISPATCHED` stages remain in flight; `start --force` cleans both custom and default roots. Each batch mints a monotonic nonce ID (`dNNNN_<12hex>`), refuses existing batch dirs, creates `0700` dirs, and writes SHA-256-pinned `dispatch_<id>.json` + `run_<id>.py`.
- **Receipt JSON schema (`result_<stage>.json`)**: Write one atomic file per stage (both `dispatch_id` and `stage_name` required and must match):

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

  Set `"status": "FAILED"` with non-empty `"error"` to report failure (runs `rollback_action` if configured). `status` reports per-stage receipt status (`[COMPLETED]`, `[FAILED: ...]`, `[CORRUPT: ...]`) without letting one corrupt receipt hide siblings. Re-dispatch a failed receipt in one call via `resume --log_id=<id> --stage=<name> --redispatch` (ingests sibling `COMPLETED` receipts; does not reset `max_repairs`; aborts on missing/corrupt receipts, `protected_paths` tamper, failed rollback, or exhausted repairs), or override via `--stage=<name> --payload=...` (logs an audit note while still enforcing `protected_paths`).
- **Auto-chaining in `run_<id>.py` (`--stop_before_python`, `exit 7`)**: `run_<id>.py` is an Antigravity `run_workflow` helper (Claude Code, Codex, and standalone hosts ignore it and use `dispatch_<id>.json` + `result_<stage>.json` directly). When `run_<id>.py` runs inside `run_workflow` with writable state/dispatch dirs and a pinned CLI executable, it automatically invokes `resume --json` after each batch to chain consecutive `subagent_action` batches (including `max_repairs` retries and multi-pass `repeat_until` loops, capped at 64 hops, cryptographically verifying `manifest_sha256` and `0700` dirs on every hop while preserving `LIGHTFLOW_ALLOWED_IMPORT_PREFIXES`). In offline or unknown sandboxes it passes `--stop_before_python` (`exit 7`) so Python/polling stages and Python rollbacks stay on the host shell. Set `LIGHTFLOW_NO_CHAIN=1` or `LIGHTFLOW_CHAIN_PYTHON=1|0` either at `start`/`resume` time (baked into the bundle) or in the `run_workflow` environment to override.
- **In-process Python `subagent_executor`**: Pass `(SubagentDispatchRequest) -> dict[str, Any]` to `LightflowRunnerCLI(subagent_executor=fn)` or `LightflowEngine(..., subagent_executor=fn)`. Custom executors receive raw `SubagentDispatchRequest` and handle reading/inlining `context_files` and honoring `toolset`/`model`/`inherit_context`; Lightflow validates `json_schema` and enforces `timeout_seconds`. See [`examples/subagent_review_pipeline/`](../examples/subagent_review_pipeline/README.md).

### Bounded Loops (`repeat_until`)

A `repeat_until` stage `L` is statically expanded at `compile()` time into `L__1__<inner>`, …, `L__N__<inner>` plus synthetic collector `L` (all outputs-only; inner names cannot collide with outer stages, and outer stages cannot depend on or read internal `L__<i>__<inner>` stages; `retry_policy`, `polling_policy`, `rollback_action`, `timeout_seconds`, `effects`, and `protected_paths` belong on inner stages or top-level `protected_paths`; optional `post_condition` is allowed on outer collector `L`):

- **Loop bindings (`loop.*`)**: Available in inner CEL expressions, `*_template` fields, `until`, `subagent_action.model` (compile-time `${loop.*}` / `${loop.vars.*}` expanding to a non-empty single-line string; runtime `payload.*`/`loop.prev.*` and unresolved `${...}` fail at compile time; quote YAML floats like `"3.0"`), and `static_kwargs`/`dry_run_output` (single-hole `"${loop.index}"`/`"${loop.vars.<k>}"` preserves native types with whole-number floats normalized to `int`; runtime `payload.*`/`loop.prev.*` rejected):
  - `loop.index` (`1..N`), `loop.max_iterations` (`N`), `loop.is_first`, `loop.is_last`, `loop.vars.<key>` (exact length `max_iterations`, no `secret_keys` at any depth).
  - `loop.prev.<inner>`: Rewrites to `payload.outputs.{L}__{i-1}__{inner}` on passes `2..N`. On pass `1`, `has(loop.prev.<inner>...)` folds to `false` and `loop.is_first` ternaries/short-circuits fold away; stages whose `run_if` folds `false` on pass `1` (and their `ALL_SUCCESS` dependents) may reference `loop.prev.<inner>` directly, while unguarded pass-1 references fail at `compile()` time.
  - Intra-loop `payload.outputs.<inner>` and `stage_status`/`succeeded`/`skipped`/`failed` rewrite to `L__<i>__<inner>`. Inside a loop, resolve `operator_action` with `--resolution=APPROVE` + a verdict field checked by `until` (`REJECT` stops the loop).
- **Opt-in `loop=None` context for Python actions**: Inner `python_action`, `poll_tick_action`, and `rollback_action` callables opt in by declaring an explicit `loop` keyword parameter (`def act(payload, dry_run=False, loop=None):`, or setting `act.supports_loop = True`; `False` opts out):
  - Deep-copied dict keys: `name`, `stage` (unmangled inner name), `index` (`1..N`), `max_iterations`, `is_first`, `is_last`, `vars`, `outputs` (unmangled current-pass ancestor outputs; plus self on `rollback_action`/`polling_policy`, never on normal `python_action` retries; skipped stages omitted; `{}` when a stage ran and returned `{}`), and `prev` (unmangled prior-pass outputs, `{}` on pass `1`).
  - Never injected into catch-all `**kwargs`, never inserted into `TrackedPayload`/`passport.json`, stays `None` outside a loop, rejects reserved `static_kwargs` key `"loop"` inside `repeat_until`, and injects identically into `dry_run=True` callables.
- **Strict-boolean `until` & collector output**: `until` must evaluate strictly to `bool` (non-booleans fail before starting pass `i+1` or at collector `L`). Once `true`, remaining passes are stamped `SKIPPED`, and collector `L` writes `payload.outputs.<L> = {"iterations_run": k, "max_iterations": N, "converged": bool, "last": {<inner>: dict_or_null}}` (plus `"history": [...]` when `include_history: true`).
- **Exhaustion, bumping `max_iterations` & compatibility**: Under `on_max_iterations: COMPLETE` (default), exhausting `N` passes completes `L` with `converged: false`; `FAIL` fails `L` (`exit 1`). After `FAIL`, increase `max_iterations` (and extend `iteration_vars`) and call `resume` to continue from pass `N+1`. Shrinking `max_iterations` below executed passes, removing/renaming stamped inner stages, retroactively adding inner stages to finished passes, or extending a `COMPLETED`/`SKIPPED` collector fails cleanly (and surfaces without a contradictory `resume` hint on `status`).
- **CLI & Visualizer UX**: `dry_run` defers mock-driven `until` short-circuits so passes `2..N` are validated (honoring deterministic/`--payload`-seeded convergence), collapses passes `3..N-1`, deduplicates repeated inner `effects` as `(×N max)`, and emits `"loops"` under `--json` (`converged: null` when mock-dependent). Default `status` collapses trailing all-`SKIPPED` passes and prints `(k/N iterations, converged)` on `L` (`--verbose`/`--json` keep all stages); live skip logs/stamps compact continuation guards as `!(<until>)`. Mermaid wraps loops in collision-safe `subgraph`s; `visualizer.html` renders SVG frames, Loop Collector badges, and per-iteration pill filters (`All`, `Active`, `Iter 1..N`, `Collapsed`). See [`examples/adversarial_code_hardening/`](../examples/adversarial_code_hardening/README.md).

---

## 2. CEL-Lite Expression Reference

All CEL fields use a pure-Python AST evaluator (no `eval()` or native CEL dependency):

- **Plain-Text `${...}` Templates (`*_template`)**: `instructions_template`, `prompt_template`, `role_template`, and `waiting_instructions_template` accept plain text / multi-line YAML blocks with `${...}` CEL interpolation (bare `$14.2M` is literal; escape `${`/`$$` with `$$`). Desugars at compile time to `string((...))` with full ancestor, `secret_keys`, bare-identifier, and `strict_expressions` validation.
- **Operators**: `&&`/`and`, `||`/`or`, `!`/`not`, `==`, `!=`, `<`, `<=`, `>`, `>=`, `in`, `not in`, ternary `cond ? a : b`, arithmetic `+` (auto-coerces primitives onto strings), `-`, `*`, `/`, `%` (numeric only).
- **Null-Safe Built-ins**: `has(payload.a.b)` (exists and non-null; never raises on missing parents), `size(x)`/`len(x)`, `string(x)` (`""` for `null`, compact JSON for dicts/lists), `int(x)`, `double(x)`, `bool(x)`, and `stage_status('s')`/`succeeded('s')`/`skipped('s')`/`failed('s')` (literal transitive `run_after` ancestors only; returns `'COMPLETED'`, `'SKIPPED'`, `'FAILED'` incl. rejected/upstream-failed, or `'PENDING'` incl. yielded polls).
- **Methods**: `contains()`, `startsWith()`, `endsWith()`, `replace(old, new)`, `split(sep)`, `strip()`, `lower()`, `upper()`, `get(key, default)`.
- **Compile-Time & Memory Caps**: Rejects undefined bare identifiers, bad built-in arity, and non-upstream `payload.outputs.<stage>` references. Bounds AST depth at `128` (flat `+` chains excluded), total AST nodes at `2048`, sequence repetition `*` at `10,000` elements, and string/list results at `100,000` items.

---

## 3. Execution Lifecycle & Failure Semantics

### Where State Lives

- Default: `~/.lightflow/lightflow_state_<log_id>/passport.json`. Relocate via `--state_dir=<dir>` (overrides `LIGHTFLOW_STATE_DIR` on stateful verbs, embeds `--state_dir=...` in printed resume commands, rejects `/` and combining with absolute/`~` `--log_id`) or `LIGHTFLOW_STATE_DIR`.
- Guarded by an OS advisory lock (`fcntl.flock` on POSIX, `msvcrt.locking` on Windows) and updated via atomic temp-file-and-rename writes. Operator attribution records `--operator`, `LIGHTFLOW_OPERATOR`, or `<user> (agent:<ANTIGRAVITY_CONVERSATION_ID>)`.

### Stage Stamp State Machine

Each stage carries an append-only list of **stamps** in `passport.json`; its effective state is its most recent stamp.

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

1. **Failure & Rollback**: After retries exhaust, the stage stamps `FAILED` with its traceback and runs `rollback_action` if configured.
2. **Collateral vs. Independent Branches**: `ALL_SUCCESS` dependents stamp `FAILED` (`reason = UPSTREAM_FAILED`, shown as `⛔ blocked`); independent branches and `ALL_DONE` cleanup stages still run.
3. **Selective Subgraph Re-Arming**: `lightflow resume` appends `PENDING` stamps to failed stages and collateral dependents, preserving completed upstream stages (`--stage=<name> --cascade=false` re-arms one stage only).
4. **Automatic `ALL_DONE` Cleanup Re-Arming**: Re-arming a failed upstream or re-opening a rejected gate automatically re-arms any `ALL_DONE` cleanup stage (and completed stages downstream of it) that ran on the failure path.
5. **Interrupted In-Flight Stages**: A stage killed mid-execution (`PENDING`) reports `INCOMPLETE` on `status` and warns on `resume` before re-executing (at-least-once semantics).
6. **Manual `--stage` Validation vs. Receipt Ingestion**: Invalid manual `--stage=<subagent> --payload=...` or corrupt/mismatched `result_<stage>.json` aborts cleanly (`exit 1`) without running `rollback_action` so callers can fix and retry. Structurally valid receipts failing `json_schema`, serialization, or `post_condition` auto-repair (`SUBAGENT_REPAIR`, `exit 6`) while `max_repairs` remain, else fail and run `rollback_action`. Explicit `FAILED` receipts and `protected_paths` tamper failures fail immediately with no auto-repair.
7. **Program-Digest Audit Trail (`program_digests` & `PROGRAM_CHANGED`)**: At `start` (backfilling newly resolved on-disk modules at checkpoints without overwriting baselines or recording ephemeral `sys.modules`-only entries), Lightflow hashes the manifest and declared `python_import` files on disk without executing imports (manifest dir, enclosing package roots, CWD, and `sys.path`, or strictly `sys.path` under `LIGHTFLOW_ALLOWED_IMPORT_PREFIXES`; 16 MiB cap). Mid-run edits print a warning on `resume`/`start`, append a `PROGRAM_CHANGED` stamp (`stage_name: "__program__"`), refresh digests, and continue. Legacy Passports backfill silently; `status` prints read-only drift warnings only when neither `COMPLETED` nor `RUNNING`.
8. **Pipeline Discovery (R&D) vs. Sealed Production**: During R&D, keep actively-edited workflow files (`lightflow.yaml`, `actions.py`) **out of `protected_paths`** so edits flow through `PROGRAM_CHANGED`, isolate concurrent runs (`git worktree` or `workspace: branch`), iterate read-only with `replay --stage=<stage>`, and invalidate selectively with `rewind --from_stage=<stage>` + `resume` (clearing downstream outputs, resetting `max_repairs`, dropping stale `protected_path_snapshots`, and appending `REARMED` stamps). Sealed-run verifiers can assert zero `PROGRAM_CHANGED` and zero rewind `REARMED` stamps (`protected_paths` stays 100% fail-closed with no rehash bypass).
9. **Relative Path Resolution**: Relative `--payload=@file` / `--payload_file` resolve against CWD first, then `BUILD_WORKING_DIRECTORY` / `BUILD_WORKSPACE_DIRECTORY`; relative `--lightflow` resolves against CWD.

---

## 4. CLI Commands, Exit Codes & Notifications

### CLI Commands

```bash
# Preview DAG, expressions, schemas, effects, and dry_run-capable actions
lightflow dry_run --lightflow=<dir_or_manifest> [--state_dir=<dir>] [--payload='{...}'] [--max_concurrency=<1..64>]

# Start a run (--payload accepts inline JSON, @file.json, @-, or --payload_file; --max_poll_wait_seconds=<N> bounds foreground wait, 0 probes 1 tick)
lightflow start --lightflow=<dir_or_manifest> --log_id=<id> [--state_dir=<dir>] [--payload='{...}'] [--max_poll_wait_seconds=<N>] [--max_concurrency=<1..64>] [--force]

# Resolve a paused operator_action gate (--lightflow remembered from start; APPROVE auto-sets approved=true; --resolution/--comment require --stage)
lightflow resume --log_id=<id> --stage=<gate> --resolution=APPROVE [--payload='{...}'] [--max_concurrency=<1..64>]
lightflow resume --log_id=<id> --stage=<gate> --resolution=REJECT [--comment="..."] [--max_concurrency=<1..64>]

# Subagent handoff (manual submit, fail, one-step --redispatch, or bare resume to auto-ingest receipts / retry / re-probe)
lightflow resume --log_id=<id> [--state_dir=<dir>] [--payload='{...}'] [--max_poll_wait_seconds=<N>] [--max_concurrency=<1..64>] [--stop_before_python]
lightflow resume --log_id=<id> --stage=<subagent_stage> --payload='{...}'
lightflow resume --log_id=<id> --stage=<subagent_stage> --status=FAILED --error='reason'
lightflow resume --log_id=<id> --stage=<subagent_stage> --redispatch

# Partial cache invalidation: rewind a stage (or outer repeat_until loop / <loop>__<i>__<inner>) + downstream, then resume
# (in sequential mode, re-supply any overwritten initial --payload key on resume, or use max_concurrency > 1)
lightflow rewind --log_id=<id> --from_stage=<stage> [--comment="..."] [--operator=<user>] [--state_dir=<dir>]

# Single-stage replay against cached upstream outputs (never writes passport.json or dispatch files;
# runs python_action once — external side effects still execute, no retries/rollback — or 1 polling tick, renders subagent_action/operator_action;
# merges --payload outputs.<ancestor> overrides plus pre-tick outputs.<self> on polling_policy; refuses repeat_until collectors)
lightflow replay --log_id=<id> --stage=<stage> [--payload='{...}'] [--state_dir=<dir>]

# Inspect, list, render, visualize, clean up, or print version
lightflow status --log_id=<id> [--state_dir=<dir>] [--verbose]
lightflow list [--state_dir=<dir>]
lightflow render --lightflow=<dir_or_manifest>
lightflow visualize --log_id=<id> [--state_dir=<dir>] [--output=viz.html]   # --out alias; or --lightflow=<path>
lightflow cleanup --log_id=<id> [--state_dir=<dir>]
lightflow --version                                                         # also -V, version, --version --json

# Append --json to any subcommand for strict machine-readable JSON on stdout (banners & action stdout route to stderr)
lightflow status --log_id=<id> [--state_dir=<dir>] [--verbose] --json
```

### Machine-Readable Output (`--json`)

Append `--json` (or `--json=true`; disable with `--json=false`/`--no-json`) to any CLI command:
- **Stream isolation**: Both `sys.stdout` and OS fd `1` redirect to `stderr`, so banners and action `print()` calls never corrupt `stdout`.
- **Single strict JSON envelope**: Every exit (`0`–`7` and `130`; malformed `--json=<invalid>` prints to `stderr` and exits `1`) emits one RFC 8259 JSON object (`allow_nan=False`, non-finite floats -> `null`) with `schema_version` (`1`), `command`, `exit_code`, `state`, and `error` (`null` on exits `0`, `2`, `5`, `6`, `7`, and `status --json` on a live `RUNNING` run with exit `4`), plus redacted command fields (`stages`, `failed_reasons`, `outputs`, `paused_gates`, `dispatched` with `manifest_sha256`, `receipts`, and optional `dispatch_root_mismatch`/`stale_bundle_stages`, `next_python_stages` on exit `7`, `waiting_stages`, `resume_command`, `env_note`, `payload`/`stamps` incl. `reason` under `status --verbose`, `rewound_stages`/`cleared_outputs`/`restored_top_level_keys`/`removed_top_level_keys`/`already_rewound` under `rewind`, `stage`/`stage_kind`/`passport_mutated`/`output`/`rendered`/`condition_met`/`post_condition_passed`/`protected_paths_verified`/`reason` (`WOULD_SKIP`) under `replay`, `summary` (incl. `blocked`)/`would_fail_stages`/`effects`/`loops` (list of per-loop objects with full redacted collector `output`; human `dry_run` caps at 600 chars) under `dry_run`, `runs`/`orphan_locks` under `list`, `mermaid` under `render`, `output_path`/`html` under `visualize`, and `cleaned_state`/`cleaned_dispatch` under `cleanup`).
- **Exit code preservation**: Process exit codes (`0`–`7`, `130`) are unchanged; `--help`/`-h`/`help` disables `--json`.

### Process Exit Codes

Both `start`/`resume` and `status` exit with the code corresponding to the run's state:

| Exit Code | Meaning | Next Step |
| :---: | :--- | :--- |
| `0` | Workflow completed (or already completed). | Done. |
| `1` | Stage failure, rejected gate (`🛑`), interrupted/rewound/unfinished (`INCOMPLETE`), stranded repair (`REPAIR`), compile error, or invalid gate/subagent payload. | Inspect `lightflow status`, fix the cause (or run bare `resume` for rewound/repair stages), and run `lightflow resume`. |
| `2` | Suspended at one or more `operator_action` gates. | Follow printed `Instructions` and run the printed `resume --stage=<name> --resolution=APPROVE ...` command. |
| `3` | No saved state found for `--log_id` (`status`, `resume`, `rewind`, `replay`). | Check `lightflow list` or run `lightflow start`. |
| `4` | Another process holds the run's advisory lock. | Wait for it to finish, then check `lightflow status`. |
| `5` | Waiting: a `polling_policy` stage yielded (timeout, `--max_poll_wait_seconds`, or `max_attempts`) before its condition held. | Surface printed `Instructions:` and run `resume` once ready (`--max_poll_wait_seconds=0` probes once). |
| `6` | Dispatched: `subagent_action` stage(s) handed off (`dispatch_<id>.json` + `run_<id>.py`). Precedence: `1 > 6 > 7 > 2 > 5`. | Execute `run_workflow` (auto-chains consecutive subagent batches) or spawn subagents + write `result_<stage>.json` (or `--stage=<name> --payload=...` / `--status=FAILED`), then run `lightflow resume` if not yet completed. |
| `7` | Stopped before Python/polling stage or Python rollback (`resume --stop_before_python`). | Run the printed `lightflow resume` command in the host shell. |

### Actionable `dry_run` Diagnostics

During `lightflow dry_run`, `python_action` and `poll_tick_action` resolve simulated outputs in precedence order: (1) `--payload='{"outputs": {"<stage>": ...}}'` seeds, (2) declarative `dry_run_output`, or (3) calling the function with `dry_run=True` when supported. `operator_action` and `subagent_action` synthesize mock outputs from `json_schema` (a `False` `post_condition` on a synthesized mock is noted as checked at runtime while non-booleans or upstream key typos fail `[WOULD FAIL]`), and `subagent_action` warns on ephemeral `workspace: branch|share`, missing concrete `context_files`, or `inherit_context: true` with `secret_keys`. At the end, `dry_run` prints a consolidated `Declared Effects Summary:` (if declared), a `Summary:` line (`N simulated, M not simulated`, plus gates, subagents, skipped, blocked, deferred, would-fail counts), a copy-pasteable `💡 --payload='{...}'` seed hint for unseeded top-level keys, and actions lacking `dry_run: bool = False` or `dry_run_output`.

### Milestone Push Notifications (`LIGHTFLOW_NOTIFY`)

Inside an `agentapi`-compatible host (`ANTIGRAVITY_CONVERSATION_ID` set and `agentapi` on `PATH`):
- `LIGHTFLOW_NOTIFY=off` *(default)*: Disables background push notifications so synchronous CLI calls do not double-notify an agent reading `stdout`.
- `LIGHTFLOW_NOTIFY=milestones`: Pushes only on gate suspensions, failures, rejections, rollbacks, and workflow completion (ideal for detached runs).
- `LIGHTFLOW_NOTIFY=all`: Pushes on every stage entry and completion.

### Import Allowlisting (`LIGHTFLOW_ALLOWED_IMPORT_PREFIXES`)

`python_import` executes arbitrary Python by design — treat manifests as code. For untrusted/agent-authored manifests, set `LIGHTFLOW_ALLOWED_IMPORT_PREFIXES=my_pkg.actions,examples` (or pass `allowed_import_prefixes` to `LightflowEngine`) to reject other module prefixes and disable manifest-local `sys.path` injection and module cache eviction.
