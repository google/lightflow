# Hardening Rubric (Protected)

This file is pinned in `protected_paths` so subagents cannot alter the grading
criteria mid-run while `lightflow.yaml` and `actions.py` stay freely editable
during pipeline iteration.

-   Enforce strict `str` input validation, ASCII-only digits, positive bounds,
    bounded digit length, and safe error messages without echoing raw input.
-   Only return `verdict: "SHIP"` when `score >= 9.0` and `findings` is empty.
