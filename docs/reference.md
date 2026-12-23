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
| `secret_keys` | `list[string]` | No | Payload keys (matched at any depth under payload and `outputs.<stage>.<key>`; stage names may not collide with `secret_keys`) whose values and string occurrences are scrubbed as `<redacted>` in console output, `status`, `dry_run`, `visualizer.html`, and `subagent_action` dispatches (and rejected at compile time in `subagent_action.prompt`/`prompt_template`, `role_template`, `context_files`, and repair-enabled `post_condition`). |
| `strict_expressions` | `bool` | No | When `true`, selecting a missing key in a `run_if`, `post_condition`, `repeat_until.until`, `condition`, `instructions`/`instructions_template`, `waiting_instructions`/`waiting_instructions_template`, `subagent_action.prompt`/`prompt_template`, `subagent_action.role_template`, or `subagent_action.context_files` expression fails the stage (naming the closest key match or pointing to `payload.outputs.<stage>.<key>`) instead of returning `null`. Guard optional fields with `has()`. Required when `max_concurrency > 1`. |
| `max_concurrency` | `int` | No | Maximum independent DAG stages executed concurrently (`1`–`64`, default `1` for sequential execution). Values `> 1` require `strict_expressions: true`, schedule ready branches concurrently in one Python process (actions must be thread-safe) with serialized `Passport` commits, and enable **outputs-only isolation** (stages write only to `payload.outputs.<stage>` and read only ancestor entries under `payload.outputs`). Acts as a ceiling: throttle down for a single CLI invocation with `--max_concurrency=<1..N>` (including `--max_concurrency=1` for sequential debugging; raising above the manifest ceiling via CLI is rejected). |
| `protected_paths` | `list[string]` | No | Workflow-level files or directories (resolved relative to the manifest directory, or absolute / `~` paths) hashed with SHA-256 before and after every `subagent_action` stage so unauthorized edits fail immediately without blocking authorized downstream `python_action` stages. Detection only (not an OS sandbox). |
| `runner_target` | `string` | No | Optional custom CLI command prefix echoed in printed `Resume with:` hints. |

### Stage Fields

Each stage defines **exactly one** execution mechanism (`python_action`, `operator_action`, `polling_policy`, `subagent_action`, or `repeat_until`):

| Stage Field | Purpose |
| :--- | :--- |
| `name` | Unique stage identifier (must be a valid Python identifier; `"__program__"` is reserved for program-drift audit stamps; `repeat_until` loop names and inner stage names cannot start with `_` or contain `"__"` — reserved for `{loop}__{i}__{stage}` — and outer stage names cannot start with `{loop}__`; `subagent_action` stage names must additionally be ASCII `[A-Za-z_][A-Za-z0-9_]*` because receipt filenames embed the stage name). |
| `description` | Short human-readable label displayed in `status`, `dry_run`, and `visualizer.html`. |
| `run_after` | List of upstream stage names that must finish before this stage evaluates. |
| `run_if` | CEL-like boolean expression evaluated against `payload`; stage is stamped `SKIPPED` if `false`. |
| `post_condition` | Optional CEL-like boolean expression evaluated right after a stage produces its output (may read `payload.outputs.<self>` and upstream `payload.outputs.<ancestor>`). Must evaluate strictly to boolean `true`; `false`, a non-boolean, or an evaluation error (such as `MissingFieldError`) fails the stage (`python_action` participates in `retry_policy` and passes tentative output to `rollback_action`; `polling_policy` checks once `condition` holds, leaving already-persisted tick outputs unless `rollback_action` updates them; `operator_action` rejects `--resolution=APPROVE` while keeping the gate `PAUSED` and is not evaluated on `--resolution=REJECT`; `subagent_action` triggers bounded repair when `max_repairs > 0` — evaluating against a redacted base payload when `secret_keys` is set while preserving `payload.outputs.<self>` — and otherwise fails and runs `rollback_action` if configured). |
| `protected_paths` | Optional list of files or directories (resolved relative to the manifest directory, or absolute / `~` paths; skips `__pycache__`/`.pyc`, caps at 5,000 entries / 100 MiB, refuses filesystem root and Lightflow's state or dispatch dir) hashed before and after the stage (`python_action`, `polling_policy`, or `subagent_action`, unioned with workflow-level `protected_paths` on `subagent_action`; disallowed on `operator_action`). Any create, modify, or delete fails the stage immediately (never retried or auto-repaired; runs `rollback_action` if configured). Runtime contracts: paths absent at baseline record a `"missing"` sentinel so creation is detected; top-level symlinks hash both link target and target content while directory walks never follow symlinks (hashing link target strings only); pre-stage snapshot errors fail without running `rollback_action`; external `subagent_action` baselines commit atomically with `SUBAGENT_DISPATCH`, persist across `max_repairs`, and fail closed if stripped; in any multi-branch DAG (including `max_concurrency: 1`), do not protect a path that an independent branch writes to. |
| `effects` | Optional list of short human-readable strings declaring what the stage writes or calls (e.g. `"write:staging_db"`, `"POST /v1/deploys"`). Summarized up front (`Declared Effects Summary:` in `dry_run`, `Declared effects:` on fresh `start`, and a summary bar in `visualizer.html`). |
| `trigger_rule` | `ALL_SUCCESS` (default: runs when all upstreams succeeded), `NONE_FAILED` (runs once upstreams finished and none failed — used for join stages after complementary `run_if` branches), or `ALL_DONE` (runs even after an upstream failure or rejection — used for cleanup stages). |
| `python_action` | Calls a registered Python function (`action_id`, optional `static_kwargs` dict, optional declarative `dry_run_output` dict for `dry_run` simulation — cannot contain reserved key `"outputs"`; precedence in `dry_run` is `--payload` `outputs.<stage>` seed > `dry_run_output` > `dry_run=True` callable; allowed on `python_action` and `poll_tick_action`, rejected on `rollback_action`). Inside `repeat_until`, callables declaring an explicit `loop` parameter (e.g. `loop=None`) automatically receive loop context (`name`, `stage`, `index`, `max_iterations`, `is_first`, `is_last`, `vars`, `outputs`, `prev`). |
| `operator_action` | Suspends the process with `exit 2` (`instructions` CEL-like string expression or `instructions_template` plain text with `${...}` interpolation — mutually exclusive; optional `json_schema` object) and yields back to the main agent / human operator. |
| `polling_policy` | Repeatedly runs `poll_tick_action` until `condition` evaluates to `true` (`interval_seconds`: integer `1`–`3600`, default `30`; `timeout_seconds`: integer `0`–`86400`, default `3600`; optional `max_attempts`: integer `0`–`1000`, where `0` disables the attempt cap; optional `waiting_instructions` CEL expression or `waiting_instructions_template` plain text with `${...}` interpolation rendered redacted on `status` and exit-`5` yield to surface unblock links or next actions; setting `timeout_seconds: 0` requires a positive `max_attempts`; setting *both* `poll_tick_action` and stage-level `python_action` is rejected, while stage-level `python_action` alone remains a backwards-compatible fallback for `poll_tick_action`). Each tick's output dict is merged into `payload.outputs.<stage>` (and top-level `payload` in sequential `max_concurrency: 1` mode) before `condition` and `waiting_instructions` are checked; consecutive identical tick messages are deduplicated in console logs with a 10-minute heartbeat, and tick progress is saved to `passport.json`. |
| `subagent_action` | Delegates the stage to an isolated subagent with a required `prompt_template` (plain text with `${...}` interpolation) or CEL `prompt` (mutually exclusive; must evaluate to a non-empty string), optional object `json_schema` (defaults to `{"type": "object"}`), optional `context_files` (list of CEL expressions resolving to file path `str` or `list[str]`), and `toolset` (`READ_WRITE` default, `READ_ONLY`, or `NONE` — pre-validates UTF-8 & 128 KiB cap before exit 6). Optional fields: `role` or `role_template` (mutually exclusive; `role_template` evaluates `${...}` to a non-empty single-line string), `subagent_type`, `workspace` (`INHERIT`/`inherit` default, `BRANCH`/`branch`, or `SHARE`/`share`; `branch`/`share` are ephemeral — commit/push or return patches in the JSON output), `model` (static model name; inside `repeat_until`, supports compile-time `${loop.*}` / `${loop.vars.*}` templates expanding to a non-empty single-line string, rejecting runtime `${payload.*}` and unresolved `${...}`), `inherit_context` (`false` default; when `true`, forwards bounded parent context), and `max_repairs` (integer `0`–`10`, default `0`: bounded automatic re-dispatch with redacted failure feedback when `json_schema`, serialization, or `post_condition` fails; does not trigger on explicit `status: FAILED` or `protected_paths` tamper failures). Exits with `exit 6` (`DISPATCHED`), writes a SHA-256-pinned dispatch bundle under `$LIGHTFLOW_DISPATCH_DIR`, and ingests atomic `result_<stage>.json` receipts or manual `resume --stage=<name> --payload='{...}'` / `--status=FAILED --error='...'` submissions. Supports stage-level `timeout_seconds`, `post_condition`, `protected_paths`, `effects`, and `rollback_action`; cannot be combined with `retry_policy`. |
| `repeat_until` | Statically unrolled bounded loop repeating a multi-stage body (`stages`, 1+ inner stages of any non-loop kind) up to `max_iterations` (`1`–`25`; total expanded stages capped at `250`) until a strict-boolean CEL `until` expression holds. Optional: `on_max_iterations` (`COMPLETE` default, or `FAIL`), `include_history` (`false` default), and `iteration_vars` (map of `var_name -> list` of exact length `max_iterations`; no keys may match `secret_keys` at any depth). Supports outer `run_after`, `run_if`, `trigger_rule`, and `post_condition` (evaluated on `payload.outputs.<loop>`); `retry_policy`, `polling_policy`, `rollback_action`, `timeout_seconds`, `effects`, and `protected_paths` belong on inner stages (or top-level `protected_paths`), outer stages cannot depend on or read internal `{loop}__{i}__{stage}` stages, and nested `repeat_until` blocks are rejected. See [Bounded Loops (`repeat_until`)](#bounded-loops-repeat_until) below. |
| `retry_policy` | Opt-in retry for `python_action` exceptions and timeouts (`max_attempts`: integer `1`–`20`, default `1`; `initial_backoff_seconds`: integer `1`–`3600` whole seconds, default `5`; `backoff_multiplier`: float `1.0`–`10.0`, default `2.0`, capped at `300`s) with ±10% random jitter. Syntax, import, and signature errors fail immediately without retry. |
| `rollback_action` | Compensating `python_action` (same `action_id` + optional `static_kwargs` shape, e.g. `rollback_action: {action_id: cleanup, static_kwargs: {mode: revert}}`) invoked automatically after a stage exhausts its retries, when an `operator_action` gate is rejected (`--resolution=REJECT`), or when a `subagent_action` fails. Its returned dict delta is recorded under `payload.outputs.<stage>` (and merged into top-level `payload` in sequential `max_concurrency: 1` mode, except on `subagent_action` stages which always stay outputs-only). |
| `timeout_seconds` | Bounds how long the engine waits per attempt (`0`–`86400`s; `0` disables the bound). See [Timeouts, Retries & Rollbacks](#timeouts-retries--rollbacks) below. |

### Stage Output Namespacing & Parallel Isolation

- **Sequential workflows (`max_concurrency: 1`, default):** When a `python_action`, `polling_policy`, `operator_action`, or `rollback_action` stage returns a delta (e.g. `fetch` returning `({"count": 500}, "Fetched 500 rows")`), Lightflow writes it to two places:
  1. **Per-stage namespace (`payload.outputs.fetch.count`)** — immutable snapshot of that stage's output, immune to later stages returning the same key name.
  2. **Top-level `payload.count`** — flat convenience view (last writer wins; `outputs` is a reserved top-level key that `start --payload` may not set, while `dry_run --payload` may seed `outputs.<stage>` to simulate downstream branches). If a later stage overwrites a top-level key set by an earlier stage *and* any expression reads `payload.<key>`, the engine prints `⚠️ [stage] overwrote top-level payload.<key>`. Run `lightflow status --log_id=<id> --verbose` to inspect per-key provenance.
  - **`subagent_action` and `repeat_until` outputs are always isolated**: Even in sequential (`max_concurrency: 1`) workflows, `subagent_action` results (and any `rollback_action` delta on a `subagent_action` stage) as well as all expanded `repeat_until` inner stages and loop collectors are written strictly to `payload.outputs.<stage>` and never mirrored into top-level `payload`, preventing model-generated or per-iteration keys from overwriting trusted top-level workflow inputs.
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
- **Substring scrubbing & rotation**: Non-empty string values stored under a secret key (including `static_kwargs` and `dry_run_output` secret values) are also scrubbed across human console output, `stderr`, `--json` envelopes, dict keys, stamp messages, gate `Instructions`, `status` (including `--verbose`), `dry_run`, and `visualizer.html`. Whenever a `secret_keys` value is overwritten or cleared (via a subsequent stage, `start`/`resume --payload`, gate decision, `commit_subagent_result`, or `clear_stage_outputs`), displaced secret strings are scrubbed retroactively from existing non-secret payload strings, dict keys, and stamps so rotated secrets do not linger in prior state (Lightflow does not retain an unbounded history of displaced values for forward-looking scrubbing if a later stage re-emits an old literal). Note that raw `print()` calls inside user Python actions are not intercepted on `stderr`.
- **Opaque derived values**: If an action derives a new opaque secret (such as a hash or a server-minted session token) and returns it under a different key name, include that key name in `secret_keys` as well.
- **Subagent isolation (`subagent_action`)**: `compile()` rejects any `subagent_action.prompt`, `prompt_template`, `role_template`, or `context_files` expression (and `post_condition` when `max_repairs > 0`) that references a `secret_keys` field name (or performs opaque dynamic `payload[...]` / `string(payload)` access when `secret_keys` is set), and at runtime rendered prompts, dynamic roles, repair feedback, and error messages are redacted before leaving Lightflow.
- **On-disk persistence**: `passport.json` retains the unredacted values so downstream stages can read them on `resume`. On POSIX, the state directory is created with mode `0700` (on Windows, rely on a user-private directory and avoid pointing `LIGHTFLOW_STATE_DIR` at a shared folder when using `secret_keys`).

### Subagent Dispatch Protocol, Receipts & `subagent_executor`

| `toolset` | Meaning | `context_files` Delivery | Antigravity (`run_workflow`) | Claude Code (`Agent`) | Codex (`spawn_agent`) |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `READ_WRITE` *(default)* | Full edit/shell tools | Resolved absolute file paths | `type_name="self"` | Full tools | Default agent |
| `READ_ONLY` | Read-only tools (no edits/shell) | Resolved absolute file paths | `type_name="research"` (never downgrades to `"self"`) | `Explore` / read-only tools | `explorer` / read-only |
| `NONE` | Pure reasoning (prompt-enforced no tools) | UTF-8 text pre-validated & inlined in prompt (<= 128 KiB total) | Read-only subagent (`"research"`) with explicit prompt constraint forbidding tool calls | No tool calls (inline `context_files`) | No tool calls (inline `context_files`) |

- **Trust model**: "Isolated" means a **fresh LLM conversation context, not an OS security sandbox**. Lightflow runs as the invoking local user; `toolset` is a contract requested of the host agent, `context_files` accepts any readable path referenced by the workflow (outside the Lightflow state directory), and receipts inside the verified `0700` batch directory are trusted from the same OS user once their `dispatch_id`, `stage_name`, and `json_schema` validate.
- **JSON Schema validation (`json_schema`)**: Both `operator_action` and `subagent_action` validate against full JSON Schema Draft 7 when `jsonschema` is installed. In zero-dependency stdlib-fallback mode, Lightflow enforces `type` (string or union list), `const`, `enum`, `minimum`, `maximum`, `minLength`, `maxLength`, `required`, `properties` (including nested objects), `additionalProperties` (bool or schema), `items`, `minItems`, and `maxItems`. When multiple schema violations occur, Lightflow aggregates them into one deterministic bulleted error (capped at 10 displayed errors + overflow count) so `max_repairs` delivers all schema defects in a single repair turn rather than failing one field at a time. On `subagent_action` completion, `resume` prints a compact secret-redacted `Output:` preview (capped at 600 chars) to `stdout`.

- **Dispatch bundle location (`$LIGHTFLOW_DISPATCH_DIR`)**: Bundles are written to `<LIGHTFLOW_DISPATCH_DIR>/<state_dir_hash>/<dispatch_id>/` (defaulting to `<tempdir>/lightflow_dispatch_<uid>` via Python's `tempfile.gettempdir()`, which respects `$TMPDIR` on POSIX and `%TEMP%` on Windows). When `LIGHTFLOW_DISPATCH_DIR` is set during `start`/`resume`, Lightflow records it in `<state_dir>/.dispatch_root` (`0600`) so subsequent `status`, `resume`, and `cleanup` invocations automatically locate the run's dispatch bundles even if `LIGHTFLOW_DISPATCH_DIR` is unset. Changing `LIGHTFLOW_DISPATCH_DIR` mid-run to a different directory (on both custom-root and default-root runs) warns on `stderr`, replaces misleading bundle paths on `status` (setting `dispatched.batch_dir`/`manifest_path`/`runner_script_path` to `null` and populating `dispatched.dispatch_root_mismatch` in `status --json`), and refuses to overwrite `.dispatch_root` while prior `DISPATCHED` stages remain in flight (preventing orphaned receipts); `start --force` cleans up stale dispatch directories across both custom and default roots. Run and batch directories are created with mode `0700` (existing custom `LIGHTFLOW_DISPATCH_DIR` roots are left with their original mode). Each batch uses a fresh monotonic ID with a random nonce (`dNNNN_<12hex>`), refuses to adopt pre-existing batch directories, and writes `dispatch_<id>.json` + `run_<id>.py` (SHA-256-pinned to the manifest).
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

  Set `"status": "FAILED"` and a non-empty `"error"` string to report a failure (which triggers `rollback_action` if configured). `lightflow status` inspects on-disk receipts per stage (`[COMPLETED]`, `[FAILED: ...]`, `[CORRUPT: ...]`) without letting one corrupt receipt hide sibling receipts. When a receipt failed externally, `lightflow resume --log_id=<id> --stage=<name> --redispatch` ingests all ready receipts (preserving sibling `COMPLETED` receipts) and re-dispatches that stage in one command (without resetting `max_repairs`, and aborting on missing receipts, `protected_paths` tamper, failed `rollback_action`, or exhausted repairs); passing `--stage=<name> --payload=...` overrides a `FAILED` or `CORRUPT` receipt with an audit note while still enforcing `protected_paths`.
- **In-process Python `subagent_executor`**: Pass a synchronous callable `(SubagentDispatchRequest) -> dict[str, Any]` to `LightflowRunnerCLI(subagent_executor=fn)` or `LightflowEngine(..., subagent_executor=fn)` to execute `subagent_action` stages in-process (ideal for unit tests and embedded Python applications). Note that `subagent_executor` receives the raw evaluated `SubagentDispatchRequest` (`prompt`, resolved `context_files` paths, `toolset`, `json_schema`, `model`, `workspace`, `inherit_context`); unlike the generated `run_<id>.py` runner, custom Python executors are responsible for reading/inlining `req.context_files` and enforcing `req.toolset` / `req.model` / `req.inherit_context` (Lightflow still validates the returned dict against `req.json_schema` and enforces stage `timeout_seconds`). See [`examples/subagent_review_pipeline/`](../examples/subagent_review_pipeline/README.md).

### Bounded Loops (`repeat_until`)

A `repeat_until` stage `L` is statically expanded at `compile()` time into deterministic, cycle-free stages `L__1__<inner>`, …, `L__N__<inner>` plus a synthetic collector stage `L`:

- **Loop bindings (`loop.*`)**: Available inside inner stage CEL expressions, `*_template` fields, `until`, `subagent_action.model` (compile-time `${loop.*}` / `${loop.vars.*}` expanding to a non-empty single-line string; runtime `payload.*` / `loop.prev.*` and unresolved `${...}` fail at compile time; quote YAML numeric version suffixes such as `"3.0"` so YAML does not parse floats), and `static_kwargs` / `dry_run_output` (single-hole `"${loop.index}"` or `"${loop.vars.<k>}"` preserves native `int`/`float`/`bool`/`list`/`dict` types, with whole-number floats such as `50.0` normalized to `int`; mixed strings format via CEL string coercion; runtime `payload.*` / `loop.prev.*` are rejected in `static_kwargs` / `dry_run_output`):
  - `loop.index` (`1..max_iterations`), `loop.max_iterations` (`N`), `loop.is_first` (`index == 1`), `loop.is_last` (`index == N`).
  - `loop.vars.<key>`: Per-iteration value from `iteration_vars.<key>[index - 1]` (each list must have exact length `max_iterations` and cannot contain any key listed in `secret_keys`).
  - `loop.prev.<inner_stage>`: Rewrites to `payload.outputs.{L}__{i-1}__{inner_stage}` on iterations `2..N`. On iteration `1`, `has(loop.prev.<inner>...)` folds to `false` and constant `loop.is_first ? a : b` / `loop.is_first || ...` / `!loop.is_first && ...` branches fold away; inner stages whose `run_if` statically folds to `false` on iteration `1` (such as `run_if: "!loop.is_first"`) and their `ALL_SUCCESS` dependents may reference `loop.prev.<inner>` directly in their body without pass-1 ternary guards, while any unguarded `loop.prev.<inner>` remaining on a reachable iteration-`1` stage fails at `compile()` time.
  - Intra-loop `payload.outputs.<inner>` and `stage_status('<inner>')` / `succeeded('<inner>')` / `skipped('<inner>')` / `failed('<inner>')` automatically rewrite to the current iteration's `L__<i>__<inner>`. For an `operator_action` inside `repeat_until`, resolve with `--resolution=APPROVE` plus a verdict/score field checked by `until` (`--resolution=REJECT` fails the stage and stops the loop).
- **Opt-in `loop=None` context for Python actions**: Inner `python_action`, `poll_tick_action`, and `rollback_action` callables can opt into loop context by declaring an explicit `loop` keyword parameter (`def act(payload, dry_run=False, loop=None):`, or setting `act.supports_loop = True` on a `*args/**kwargs` wrapper; set `act.supports_loop = False` to opt out):
  ```python
  def apply_patch(
      payload: dict[str, Any],
      dry_run: bool = False,
      loop: dict[str, Any] | None = None,
  ) -> tuple[dict[str, Any], str]:
      prev_score = loop["prev"].get("review", {}).get("score") if loop else None
      focus = loop["vars"]["focus"] if loop else "default"
      ...
  ```
  - **Injected dict keys**: `name` (outer loop stage name), `stage` (unmangled inner stage name), `index` (`1..N`), `max_iterations` (`N`), `is_first`, `is_last`, `vars` (deep-copied typed `iteration_vars` dict for this pass, `{}` if none), `outputs` (unmangled current-pass ancestor outputs), and `prev` (unmangled prior-pass outputs, `{}` on pass `1`).
  - **Scoping & isolation**: Absent or skipped inner stages are omitted from `loop["outputs"]` and `loop["prev"]` (stages that ran and returned `{}` appear as `{}`). `loop["outputs"]` is unconditionally ancestor-scoped even under `max_concurrency: 1` (parallel siblings never see each other). `rollback_action` and `polling_policy` (`poll_tick_action`) also receive their own tentative or accumulated output at `loop["outputs"][loop["stage"]]` when present, whereas normal `python_action` retries omit self. All dicts in `loop` are deep-copied, and `"loop"` is never inserted into `TrackedPayload` or `passport.json`.
  - **Opt-in & compatibility**: Lightflow never injects `loop` into catch-all `**kwargs` (existing `def act(payload, **kwargs)` actions stay untouched), leaves `loop` at its default (`None`) outside a loop, rejects reserved `static_kwargs` key `"loop"` inside `repeat_until`, and injects the exact same `loop` dict into `dry_run=True` callables during `lightflow dry_run`.
- **Strict-boolean `until` & collector output**: `until` must evaluate strictly to a Python `bool` (non-booleans fail before starting iteration `i+1` or at collector `L`). Once `until` is `true`, iterations `i+1..N` are stamped `SKIPPED`, and collector `L` writes `payload.outputs.<L>`:
  ```json
  {
    "iterations_run": 2,
    "max_iterations": 4,
    "converged": true,
    "last": {"patch_and_test": {"tests_passed": true}, "review": {"score": 9.5, "verdict": "SHIP"}},
    "history": [{"patch_and_test": {...}, "review": {...}}, {"patch_and_test": {...}, "review": {...}}]
  }
  ```
  (`history` is included only when `include_history: true`; inner stages that were skipped on a given pass appear as `null` in `last` / `history`.)
- **Exhaustion, bumping `max_iterations`, & compatibility**: When all `N` passes run without converging, `on_max_iterations: COMPLETE` (default) completes `L` with `converged: false`; `on_max_iterations: FAIL` fails `L` (`exit 1`). After `on_max_iterations: FAIL`, you may increase `max_iterations` (and extend `iteration_vars` lists) in the manifest and call `lightflow resume`—completed passes `1..N` are preserved and execution resumes at pass `N+1`. Shrinking `max_iterations` below already-executed passes, removing or renaming stamped inner stages, retroactively adding new inner stages to already-finished iterations, or adding stages/iterations after collector `L` already `COMPLETED` or `SKIPPED` is rejected with a clear error (and surfaces as an error without a contradictory `resume` hint on `status`).
- **CLI & Visualizer UX**:
  - `dry_run`: Prints a loop header, defers synthesized-mock `until` short-circuits so iterations `2..N` (including conjoined inner `run_if` and `loop.prev.*`) are still validated while honoring deterministic / `--payload`-seeded early convergence, collapses middle iterations `3..N-1` per loop (flushing failures and per-iteration diagnostics immediately), deduplicates repeated inner `effects` as `(×N max)`, and adds `"loops"` to `--json` output (omitted for non-loop manifests; `loops[].converged` is `null` when convergence depended on synthesized mocks).
  - `status`: Default human output collapses strictly trailing all-`SKIPPED` iterations per loop into one line and prints `(k/N iterations, converged)` on the collector; live `start`/`resume` skip logs and stamps also compact loop continuation guards as `!(<until>)`; `status --verbose` and `status --json` retain every expanded stage.
  - `render` & `visualizer.html`: Mermaid wraps each loop in a collision-safe `subgraph` and styles collectors distinctly; `visualizer.html` renders Loop Collector cards, SVG loop container frames, deduplicated effects, and interactive per-iteration pill controls (`All`, `Active`, `Iter 1..N`, `Collapsed`) backed by redacted `loop_metadata` (omitted when no loops exist). See [`examples/adversarial_code_hardening/`](../examples/adversarial_code_hardening/README.md).

---

## 2. CEL-Lite Expression Reference

`run_if`, `post_condition`, `repeat_until.until`, `polling_policy.condition`, `polling_policy.waiting_instructions`, `operator_action.instructions`, `subagent_action.prompt`, and `subagent_action.context_files` use a safe, pure-Python AST evaluator supporting a subset of [Common Expression Language (CEL)](https://cel.dev) syntax (no `eval()` or native C/Go dependencies).

- **Plain-Text `${...}` Templates (`*_template`)**: `operator_action.instructions_template`, `subagent_action.prompt_template`, `subagent_action.role_template`, and `polling_policy.waiting_instructions_template` accept plain text (including multi-line YAML `|` / `>` Markdown blocks) with `${...}` CEL-lite interpolation, eliminating nested quotes. Bare `$` (e.g. `$14.2M`) is literal; escape `${` or `$$` with `$$` (`$${x}` → `${x}`). Each `${...}` hole desugars at compile time to `string((...))` and enforces all ancestor, `secret_keys`, undefined-identifier, and `strict_expressions` checks.
- **Logical & Comparison Operators**: `&&` (or `and`), `||` (or `or`), `!` (or `not`), `==`, `!=`, `<`, `<=`, `>`, `>=`, `in`, `not in`, ternary `cond ? a : b`
- **Arithmetic & String Concatenation**: `+` (auto-coerces primitives when concatenated onto a string), `-`, `*`, `/`, `%` (numeric modulo only)
- **Null-Safe Built-ins**:
  - `has(payload.a.b)` — `true` if the field path exists and its value is non-null
  - `size(x)` / `len(x)` — length of a string, list, or dict (`0` for `null`)
  - `string(x)` — converts to string (`""` for `null`, `"true"` / `"false"` for booleans, compact deterministic JSON for dicts/lists)
  - `int(x)`, `double(x)`, `bool(x)` — type conversions (`0` / `0.0` / `false` for `null`)
  - `stage_status('s')`, `succeeded('s')`, `skipped('s')`, `failed('s')` — inspect the outcome of a literal transitive `run_after` ancestor (never self; validated at `compile()` time). Returns `'COMPLETED'`, `'SKIPPED'`, `'FAILED'` (including rejected gates and `UPSTREAM_FAILED`), or `'PENDING'` (including non-terminal / `POLL_YIELD` stages). Ideal for `NONE_FAILED` and `ALL_DONE` joins.
- **String & Collection Methods**: `contains()`, `startsWith()`, `endsWith()`, `replace(old, new)`, `split(sep)`, `strip()`, `lower()`, `upper()`, `get(key, default)`
- **Compile-Time Validation & Complexity Caps**: `compile()` parses every expression in the manifest, rejects undefined bare identifiers (e.g. unquoted `instructions: "Approve"` or missing `payload.`) and invalid built-in arity, enforces a nesting depth cap of `128` (flat associative `+` chains do not count toward nesting depth) and a total AST node cap of `2048` (compute complex strings in a `python_action` if an expression exceeds the cap), and verifies that any `payload.outputs.<stage>` reference names an existing stage that is an upstream dependency in `run_after`.
- **Memory Caps**: Sequence repetition (`*`) is capped at `10,000` elements and string/list evaluation results are capped at `100,000` characters/items to prevent accidental OOM DoS.

---

## 3. Execution Lifecycle & Failure Semantics

### Where State Lives

- Default path: `~/.lightflow/lightflow_state_<log_id>/passport.json`. Relocate state either with `--state_dir=/path/to/dir` on stateful CLI commands (`start`, `resume`, `status`, `list`, `cleanup`, `dry_run`, `visualize`; takes precedence over `LIGHTFLOW_STATE_DIR` and embeds `--state_dir=...` in printed resume commands, rejecting filesystem root `/` or combining with an absolute/`~` `--log_id`) or via `LIGHTFLOW_STATE_DIR=/path/to/dir`.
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
lightflow dry_run --lightflow=<dir_or_manifest> [--state_dir=<dir>] [--payload='{...}'] [--max_concurrency=<1..64>]

# Start a run (accepts inline JSON, --payload=@file.json, --payload=@-, or --payload_file=file.json;
# --max_poll_wait_seconds=N bounds foreground polling wait per stage, 0 probes 1 tick and yields exit 5 if unmet;
# --max_concurrency=N throttles worker count down (1..manifest max_concurrency) for this CLI invocation only (raising above the manifest ceiling is rejected)
lightflow start --lightflow=<dir_or_manifest> --log_id=<id> [--state_dir=<dir>] [--payload='{...}'] [--max_poll_wait_seconds=<N>] [--max_concurrency=<1..64>] [--force]

# Resolve a paused operator_action gate (--lightflow is remembered from start;
# --resolution=APPROVE automatically records approved=true in payload.outputs.<gate>,
# so gates whose json_schema only requires approved need no --payload;
# --resolution and --comment require --stage and are refused without it)
lightflow resume --log_id=<id> --stage=<gate> --resolution=APPROVE [--payload='{...}'] [--max_concurrency=<1..64>]
lightflow resume --log_id=<id> --stage=<gate> --resolution=REJECT [--comment="..."] [--max_concurrency=<1..64>]

# Submit a dispatched (or failed) subagent_action stage manually, report failure,
# re-dispatch a failed receipt in one step, or call bare `lightflow resume --log_id=<id>` to auto-ingest receipts
lightflow resume --log_id=<id> --stage=<subagent_stage> --payload='{...}'
lightflow resume --log_id=<id> --stage=<subagent_stage> --status=FAILED --error='reason'
lightflow resume --log_id=<id> --stage=<subagent_stage> --redispatch

# Retry failed stages, ingest subagent receipts, or re-probe waiting polling stages without repeating completed upstream stages
lightflow resume --log_id=<id> [--state_dir=<dir>] [--payload='{...}'] [--max_poll_wait_seconds=<N>] [--max_concurrency=<1..64>]

# Inspect run status (exits with the run's own status code; reports [COMPLETED]/[FAILED]/[CORRUPT] receipts; --verbose adds payload, provenance, stamps, Mermaid)
lightflow status --log_id=<id> [--state_dir=<dir>] [--verbose]

# List all saved runs under --state_dir or $LIGHTFLOW_STATE_DIR
lightflow list [--state_dir=<dir>]

# Generate a zero-CDN standalone HTML5 DAG & timeline inspector (--out is an alias for --output)
lightflow visualize --log_id=<id> [--state_dir=<dir>] [--output=viz.html]
lightflow visualize --lightflow=<dir_or_manifest> [--output=viz.html]

# Print a static Mermaid flowchart of the workflow DAG
lightflow render --lightflow=<dir_or_manifest>

# Delete saved state and local subagent dispatch bundles for a run (leaves external workflow artifacts untouched)
lightflow cleanup --log_id=<id> [--state_dir=<dir>]

# Print Lightflow version (supports --version, -V, version, and --version --json)
lightflow --version

# Append --json to any subcommand for strict machine-readable JSON on stdout (human banners & action stdout route to stderr)
lightflow status --log_id=<id> [--state_dir=<dir>] [--verbose] --json
```

### Machine-Readable Output (`--json`)

Append `--json` (or `--json=true`; disable with `--json=false` / `--no-json`) to any CLI command (`start`, `resume`, `status`, `list`, `dry_run`, `render`, `visualize`, `cleanup`, `--version`) to consume Lightflow programmatically from scripts or agents:
- **Stream isolation**: Both Python `sys.stdout` and OS file descriptor `1` are redirected to `stderr` for the duration of the command, so human banners, stage progress, and noisy `python_action` / child-process stdout never corrupt `stdout`.
- **Single strict JSON envelope on `stdout`**: Every exit (`0`–`6` and `130`, including compile/CLI errors; malformed `--json=<invalid>` prints to `stderr` and exits `1`) writes exactly one RFC 8259 JSON object (`allow_nan=False`, non-finite floats sanitized to `null`) carrying `schema_version` (`1`), `command`, `exit_code`, `state`, and `error` (`null` on non-error exits `0`, `2`, `5`, `6`, and `status --json` on a live `RUNNING` run with exit `4`), plus command-specific secret-redacted fields (`stages`, `failed_reasons`, `outputs`, `paused_gates`, `dispatched` with per-stage `receipts` and optional `dispatch_root_mismatch`, `waiting_stages`, `resume_command`, `env_note`, `payload`/`stamps` under `status --verbose`, `summary` (including `blocked`)/`would_fail_stages`/`effects` and optional `loops` (including full redacted `output` when the collector runs, while human `dry_run` caps collector previews at 600 chars) under `dry_run`, `runs`/`orphan_locks` under `list`, `mermaid` under `render`, `output_path`/`html` under `visualize`, and `cleaned_state`/`cleaned_dispatch` under `cleanup`).
- **Exit code preservation**: Process exit codes (`0`–`6`, `130`) are unchanged in `--json` mode. Passing `--help`, `-h`, or the `help` subcommand automatically disables `--json` so help text remains readable.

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

During `lightflow dry_run`, `python_action` and `poll_tick_action` stages resolve simulated outputs in precedence order: (1) explicit `--payload='{"outputs": {"<stage>": ...}}'` seeds, (2) declarative `dry_run_output` on the action, or (3) calling the Python function with `dry_run=True` when its signature accepts `dry_run: bool = False`. Simulated outputs drive downstream `run_if`, `post_condition`, `operator_action.instructions[_template]`, `subagent_action.prompt[_template]`, `subagent_action.role_template`, and `subagent_action.context_files` (while `start --payload` forbids top-level `outputs`; both `operator_action` and `subagent_action` synthesize mock outputs from their `json_schema` — a `False` `post_condition` on a synthesized mock is noted as checked at runtime while non-boolean results or upstream key typos fail `[WOULD FAIL]` — and `subagent_action` warns on ephemeral `workspace: branch|share`, missing concrete `context_files`, or `inherit_context: true` with `secret_keys`). When stages declare `effects`, `dry_run` prints a consolidated `Declared Effects Summary:` card (and fresh `start` prints `Declared effects:`). At the end of a preview, `dry_run` prints:
- A `Summary:` line (`N simulated, M not simulated`, plus gates, subagent stages, skipped, blocked, deferred, and would-fail counts).
- A copy-pasteable `💡 --payload='{...}'` seed hint when `run_if` branches read top-level keys that were not supplied.
- Any `stage→action` pairs whose Python functions do not yet accept `dry_run: bool = False` (or set declarative `dry_run_output`).

### Milestone Push Notifications (`LIGHTFLOW_NOTIFY`)

When running inside an `agentapi`-compatible host (`ANTIGRAVITY_CONVERSATION_ID` set and `agentapi` on `PATH`):
- `LIGHTFLOW_NOTIFY=off` *(default)*: Disables background push notifications so synchronous CLI calls do not double-notify an agent that already reads `stdout`.
- `LIGHTFLOW_NOTIFY=milestones`: Pushes notifications only on gate suspensions, stage failures, gate rejections, rollbacks, and final workflow completion (ideal for detached/background runs).
- `LIGHTFLOW_NOTIFY=all`: Pushes a notification on every stage entry and completion.

### Import Allowlisting (`LIGHTFLOW_ALLOWED_IMPORT_PREFIXES`)

`python_import` executes arbitrary Python by design — treat manifests as code. When running manifests authored by an untrusted source or agent, set `LIGHTFLOW_ALLOWED_IMPORT_PREFIXES=my_pkg.actions,examples` (or pass `allowed_import_prefixes` to `LightflowEngine`). The executor will reject any `python_import` outside those module prefixes and disable manifest-local `sys.path` injection and module cache eviction so files in the manifest directory cannot shadow allowlisted packages.
