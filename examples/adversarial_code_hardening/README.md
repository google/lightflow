<!-- mdformat global-off -->

# Example: Bounded `repeat_until` Adversarial Code Hardening

This runnable example demonstrates Lightflow's **`repeat_until`** bounded refinement loop: a deterministic Python patch-and-test step paired with an isolated `READ_ONLY` blind reviewer (`subagent_action`), iterating up to `max_iterations: 4` until deterministic tests pass **and** the blind reviewer scores the code `>= 9.0` with verdict `SHIP`.

### Why `repeat_until` Fits Here

- **Static DAG compilation with zero cycles at runtime**: At `compile()` time, Lightflow statically expands `harden` (`max_iterations: 4`) into deterministic stages `harden__1__patch_and_test` → `harden__1__review` → … → `harden__4__review` → synthetic collector `harden`. Every `payload.outputs.*`, `loop.prev.*`, and `until` reference is checked up front before a single side effect runs.
- **Per-iteration focus via `iteration_vars` & `loop.*` bindings**: Each pass injects `${loop.index}` and `${loop.vars.focus}` (`correctness` → `edge_cases` → `security` → `final_polish`) into `static_kwargs`, `role_template`, and `prompt_template`, while passing `loop.prev.review.findings` cleanly into passes `2..4` (guarded with `loop.is_first ? ... : ...`).
- **Strict-boolean `until` & `on_max_iterations: FAIL`**: Convergence is checked mechanically after each pass. Once `until` evaluates to `true`, remaining iterations are stamped `SKIPPED`, `status` collapses the skipped tail into one line, and `payload.outputs.harden` exposes `{iterations_run, max_iterations, converged, last, history}` to `publish_report`. If all `max_iterations` finish without converging, `harden` fails—bump `max_iterations` in `lightflow.yaml` and run `lightflow resume` to continue from iteration `N+1` without repeating completed passes.
- **Guardrails inside loops**: Workflow-level `protected_paths: [rubric.md]` prevents any subagent pass from modifying the review rubric, `post_condition` + `max_repairs: 1` catches contradictory `SHIP` verdicts automatically, and repeated inner `effects` deduplicate to `harden → patch_and_test (×4 max): write:candidate.py`.

---

## 1. Preview Without Side Effects (`dry_run`)

```bash
lightflow dry_run --lightflow=examples/adversarial_code_hardening/lightflow.yaml
```

`dry_run` prints the deduplicated `Declared Effects Summary:`, renders the `=== Loop: harden (...) ===` header, validates iterations `2..4` (including `loop.prev.review.findings` and `iteration_vars`) while deferring `on_max_iterations=FAIL` on synthesized mocks, collapses clean middle-iteration stages into a per-iteration summary line (flushing any `⚠️` context-file diagnostic above it), and emits a `"loops"` summary under `--json`.

## 2. Run End-to-End

Start the workflow (pass `--state_dir=/tmp/demo_state` to relocate state, and optionally `--payload='{"work_dir": "/tmp/demo_work", "target_module": "parse_positive_int.py"}'` to control where artifacts are written):

```bash
lightflow start --lightflow=examples/adversarial_code_hardening/lightflow.yaml --log_id=harden1
```

Pass 1 stages `parse_positive_int.py`, applies pass 1's patch and tests, dispatches `harden__1__review` (`exit 6`), and pauses for the isolated subagent review. Execute the printed `run_workflow` script (which auto-chains consecutive subagent hops and only pauses on the host shell if `LIGHTFLOW_NO_CHAIN=1` is set or an offline sandbox stops with `exit 7` before Python `patch_and_test`), or write `result_harden__1__review.json` + run bare `lightflow resume --log_id=harden1`, or submit directly via `--stage=harden__1__review --payload='{...}'` (which advances automatically without a second bare `resume`):

```bash
# Pass 1: reviewer requests edge-case fixes -> Lightflow advances to pass 2 (exit 6)
lightflow resume --log_id=harden1 --stage=harden__1__review \
  --payload='{"verdict": "REVISE", "score": 7.5, "summary": "Reject non-ASCII digits and non-str inputs.", "findings": ["Validate isinstance(raw, str)", "Use stripped.isascii() and stripped.isdigit()"]}'

# Pass 2: reviewer approves -> until holds, passes 3..4 are SKIPPED, publish_report runs, exits 0
lightflow resume --log_id=harden1 --stage=harden__2__review \
  --payload='{"verdict": "SHIP", "score": 9.5, "summary": "Input validation and edge cases are solid.", "findings": []}'
```

## 3. Inspect Compact Status & Interactive Visualizer

```bash
# Compact status collapses trailing skipped passes 3..4 into one summary line
lightflow status --log_id=harden1

# Full expanded stages, payload.outputs.harden.history, and Mermaid subgraph
lightflow status --log_id=harden1 --verbose

# Standalone HTML visualizer with collapsible loop container & Iter 1..4 status pills
lightflow visualize --log_id=harden1 --output=/tmp/harden_viz.html
```

## 4. Extend `max_iterations` on Exhaustion

If all 4 passes end with `verdict: "REVISE"`, `harden` fails (`on_max_iterations: FAIL`, `exit 1`). Increase `max_iterations` (and add matching entries to `iteration_vars.focus`) in `lightflow.yaml`, then run:

```bash
lightflow resume --log_id=harden1
```

Lightflow audits the manifest edit (`PROGRAM_CHANGED`), keeps completed passes `1..4` untouched, and executes pass `5` onward.

## 5. Run In-Process From Python (`subagent_executor`)

```python
from lightflow import LightflowRunnerCLI

def mock_reviewer(req):
  if req.stage_name == "harden__1__review":
    return {
        "verdict": "REVISE",
        "score": 7.5,
        "summary": "Harden edge cases.",
        "findings": ["Reject non-ASCII digits"],
    }
  return {
      "verdict": "SHIP",
      "score": 9.5,
      "summary": "Clean and well-validated.",
      "findings": [],
  }

cli = LightflowRunnerCLI(subagent_executor=mock_reviewer)
cli.start(
    lightflow="examples/adversarial_code_hardening/lightflow.yaml",
    log_id="py_harden",
)
```
