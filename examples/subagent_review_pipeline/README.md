<!-- mdformat global-off -->

# Example: Parallel `subagent_action` Review Pipeline

This runnable example shows how Lightflow combines deterministic Python stages, isolated **`subagent_action`** stages with controlled `toolset` and `context_files`, and a main-agent / human **`operator_action`** gate in one DAG:

```mermaid
graph TD
  prepare_brief["prepare_brief<br/>(python_action)"] --> security_review["security_review<br/>(subagent_action · READ_ONLY)"]
  prepare_brief --> design_review["design_review<br/>(subagent_action · READ_ONLY)"]
  security_review --> synthesize_verdict["synthesize_verdict<br/>(subagent_action · NONE)"]
  design_review --> synthesize_verdict
  synthesize_verdict --> release_approval{"release_approval<br/>(operator_action · exit 2)"}
  release_approval --> publish_report["publish_report<br/>(python_action)"]
```

### Why Each Stage Uses Its Mechanism

- **`prepare_brief` (`python_action`, `effects: [write:work_dir]`)**: Writes the change diff and design note to disk and returns only file paths in `passport.json` (large artifacts never bloat state).
- **`security_review` & `design_review` (`subagent_action`, `toolset: READ_ONLY`, `max_concurrency: 2`)**: Both dispatch together in a single `exit 6` batch (`d0001_<nonce>`) using plain-text `${...}` `prompt_template` and `role_template` fields. Each subagent starts with a clean isolated slate, sees only the `context_files` declared for it, and returns schema-validated JSON. Workflow-level `protected_paths: [rubric.md]` verifies neither subagent tampers with the review rubric.
- **`synthesize_verdict` (`subagent_action`, `toolset: NONE`, `post_condition` + `max_repairs: 2`)**: Runs in batch `d0002_<nonce>` after both reviews finish. With `toolset: NONE`, Lightflow inlines the small `design_note.md` context file directly into the prompt and instructs the subagent to synthesize the verdict purely from the attached text without invoking tools. A stage `post_condition` verifies that an `APPROVE` verdict carries zero `blocking_issues`, automatically re-dispatching with feedback up to `max_repairs: 2` if violated.
- **`release_approval` (`operator_action`, `exit 2`)**: Hands control back to the main agent and human operator (who hold the full conversation context) for explicit sign-off before publishing.
- **`publish_report` (`python_action` + `rollback_action`, `effects: [write:review_report.md]`)**: Deterministically writes the final Markdown report to disk once approved.

---

## 1. Preview Without Side Effects (`dry_run`)

```bash
lightflow dry_run --lightflow=examples/subagent_review_pipeline/lightflow.yaml
```

`dry_run` simulates `prepare_brief`, prints the upfront `Declared Effects Summary:`, verifies `protected_paths`, shows each `subagent_action`'s evaluated prompt, `toolset`, `max_repairs`, `post_condition`, and `context_files`, synthesizes mock schema outputs for downstream stages, and exits `0`.

## 2. Run the Pipeline

Start the workflow (optionally pass `--state_dir=/tmp/demo_state` to relocate state without `LIGHTFLOW_STATE_DIR`, or append `--json` to any verb for a single strict JSON envelope on `stdout`):

```bash
lightflow start --lightflow=examples/subagent_review_pipeline/lightflow.yaml --log_id=rev1
```

Lightflow runs `prepare_brief`, writes batch `d0001_<nonce>` (`dispatch_<dispatch_id>.json` + `run_<dispatch_id>.py`) to `$LIGHTFLOW_DISPATCH_DIR` (defaults to `<tempdir>/lightflow_dispatch_<uid>`), prints the handoff instructions, and exits with code **`6` (`DISPATCHED`)**.

### Option A: Antigravity (`run_workflow`)

Execute the printed `run_workflow(ScriptPath=".../run_<dispatch_id>.py", ...)` call. By default, the generated script runs `security_review` and `design_review` in parallel, enforces `timeout_seconds`, writes atomic `result_security_review.json` and `result_design_review.json` receipts, **automatically chains** into `d0002_<nonce>` (`synthesize_verdict`, `toolset: NONE`), and pauses at `release_approval` (`exit 2`), surfacing the synthesized verdict and exact resume command in the `run_workflow` logs. (If `LIGHTFLOW_NO_CHAIN=1` is set, or if an offline sandbox stops before a Python stage with `exit 7`, run bare `lightflow resume --log_id=rev1` on the host shell.)

### Option B: Claude Code (`Agent` Tool)

For each stage in `dispatch_<dispatch_id>.json`, spawn an isolated `Agent` subagent in parallel (mapping `toolset: READ_ONLY` to read-only tools / `Explore` and `toolset: NONE` to pure reasoning with no tools), then write one atomic receipt per stage to `<batch_dir>/result_<stage>.json` (copying the exact `dispatch_id` from `dispatch_<dispatch_id>.json`):

```json
{
  "stage_name": "security_review",
  "dispatch_id": "<dispatch_id>",
  "status": "COMPLETED",
  "output": {
    "risk_level": "LOW",
    "summary": "SQL query is parameterized; temp file name could collide under concurrent writers.",
    "findings": ["Use NamedTemporaryFile instead of fixed .tmp suffix"]
  }
}
```

Once both receipts are written, call a single bare resume:

```bash
lightflow resume --log_id=rev1
```

*(If you instead submit stages one by one with `lightflow resume --log_id=rev1 --stage=security_review --payload='...'`, Lightflow commits `security_review` and exits `6` again until `design_review` is also submitted.)*

### Option C: Manual CLI / Failure Reporting

Submit a stage's JSON output directly, or record a failure:

```bash
# Submit one stage manually
lightflow resume --log_id=rev1 --stage=security_review \
  --payload='{"risk_level": "LOW", "summary": "Parameterized SQL looks safe.", "findings": []}'

# Or report a subagent failure (triggers rollback_action if configured)
lightflow resume --log_id=rev1 --stage=design_review \
  --status=FAILED --error="Subagent timed out inspecting diff"

# Or re-dispatch a failed receipt in one step while preserving sibling COMPLETED receipts
lightflow resume --log_id=rev1 --stage=design_review --redispatch
```

### Option D: Standalone Python / Automated Tests (`subagent_executor`)

Pass a synchronous `subagent_executor` callback to `LightflowRunnerCLI` (or `LightflowEngine`) to execute `subagent_action` stages in-process without leaving Python:

```python
from lightflow import (
    LightflowRunnerCLI,
    OperatorActionSuspended,
    SubagentDispatchRequest,
)

def my_subagent(req: SubagentDispatchRequest) -> dict:
    if req.stage_name == "security_review":
        return {"risk_level": "LOW", "summary": "SQL parameterized.", "findings": []}
    if req.stage_name == "design_review":
        return {"rating": "NEEDS_FOLLOWUP", "summary": "Use unique temp file.", "findings": ["unique tmp"]}
    return {"verdict": "APPROVE", "summary": "Safe to merge with minor follow-up.", "blocking_issues": []}

cli = LightflowRunnerCLI(subagent_executor=my_subagent)
try:
    # Runs prepare_brief -> parallel [security_review, design_review] -> synthesize_verdict,
    # then pauses at the release_approval operator_action gate.
    cli.start(lightflow="examples/subagent_review_pipeline/lightflow.yaml", log_id="rev_py")
except OperatorActionSuspended as paused:
    print(paused)
    cli.resume(
        log_id="rev_py",
        stage="release_approval",
        resolution="APPROVE",
        payload={"note": "LGTM"},
    )
```

## 3. Approve the Gate & Clean Up

```bash
lightflow resume --log_id=rev1 --stage=release_approval --resolution=APPROVE --payload='{"note": "LGTM"}'
lightflow cleanup --log_id=rev1
```
