# Review Rubric (Protected)

This file is pinned in `protected_paths` so subagents cannot alter the grading
criteria mid-run while `lightflow.yaml` and `actions.py` stay freely editable
during pipeline iteration.

-   Flag SQL injection, race conditions, and predictable temp-file paths.
-   Only return `verdict: "APPROVE"` when `blocking_issues` is empty.
