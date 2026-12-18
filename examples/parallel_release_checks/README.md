# Example 8: Parallel Release Checks (`parallel_release_checks`)

Demonstrates **bounded local DAG parallelism (`max_concurrency: 3`)**,
collision-free output namespacing under `strict_expressions: true`,
partial-branch failure rollback, and selective `lightflow resume` using only the
Python standard library.

## DAG Topology

```mermaid
flowchart TD
    S1["1. prepare_release<br/>(python_action)"] --> B1["2a. check_unit_tests<br/>(~0.6s, parallel)"]
    S1 --> B2["2b. check_security_scan<br/>(~0.6s, + rollback_action)"]
    S1 --> B3["2c. check_schema_compat<br/>(~0.6s, parallel)"]
    B1 --> G["3. release_gate<br/>(operator_action: exit 2)"]
    B2 --> G
    B3 --> G
    G -->|approved == true| P["4. publish_release<br/>(writes receipt + speedup)"]
    P -->|trigger_rule: ALL_DONE| C["5. cleanup_staging"]
```

All three middle stages return a `"status"` key (`"PASS"`). Because
`max_concurrency: 3` runs in **outputs-only mode**, every stage writes strictly
to `payload.outputs.<stage>` (never top-level `payload`) and `release_gate`
reads `payload.outputs.<stage>.status` unambiguously with zero key collisions.

## Quick Run: Parallel (`max_concurrency=3`) vs. Sequential (`--max_concurrency=1`)

```bash
# 1. Dry-run preview (checks DAG, strict expressions, and outputs-only isolation)
lightflow dry_run --lightflow=examples/parallel_release_checks

# 2. Run in parallel (default max_concurrency: 3 -> ~0.6s fan-out instead of ~1.8s)
lightflow start --lightflow=examples/parallel_release_checks --log_id=rel_par

# 3. Approve the release gate (prints fan-out wall time and ~3x speedup)
lightflow resume --log_id=rel_par --stage=release_gate --resolution=APPROVE

# 4. Compare against sequential execution using the CLI override (~1.8s fan-out)
lightflow start --lightflow=examples/parallel_release_checks --log_id=rel_seq --max_concurrency=1
lightflow resume --log_id=rel_seq --stage=release_gate --resolution=APPROVE

# 5. Inspect the interactive DAG & timeline HTML visualizer
lightflow visualize --log_id=rel_par --output=/tmp/parallel_viz.html

# 6. Clean up saved state
lightflow cleanup --log_id=rel_par
lightflow cleanup --log_id=rel_seq
```

## Partial-Branch Failure & Selective `resume`

Trigger a simulated failure in `check_security_scan` while `check_unit_tests`
and `check_schema_compat` run alongside it. Notice that the two healthy sibling
branches **still finish and persist**, `rollback_security_scan` cleans up the
partial artifact, and `lightflow resume` re-runs **only** `check_security_scan`:

```bash
# 1. Fail only the security branch (exits 1; sibling branches stay COMPLETED)
lightflow start --lightflow=examples/parallel_release_checks --log_id=rel_fix \
  --payload='{"fail_security": true}'

# 2. Inspect which branches completed vs. failed
lightflow status --log_id=rel_fix

# 3. Fix the simulated finding and resume (only check_security_scan re-runs!)
lightflow resume --log_id=rel_fix --payload='{"fail_security": false}'

# 4. Approve the gate to finish
lightflow resume --log_id=rel_fix --stage=release_gate --resolution=APPROVE
lightflow cleanup --log_id=rel_fix
```
