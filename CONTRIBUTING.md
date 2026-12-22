<!-- mdformat global-off -->

# How to Contribute

We would love to accept your patches and contributions to this project.

## Before you begin

### Sign our Contributor License Agreement

Contributions to this project must be accompanied by a
[Contributor License Agreement](https://cla.developers.google.com/about) (CLA).
You (or your employer) retain the copyright to your contribution; this simply
gives us permission to use and redistribute your contributions as part of the
project.

If you or your current employer have already signed the Google CLA (even if it
was for a different project), you probably don't need to do it again.

Visit <https://cla.developers.google.com/> to see your current agreements or to
sign a new one.

### Review our Community Guidelines

This project follows
[Google's Open Source Community Guidelines](https://opensource.google/conduct/)
and the [Code of Conduct](./CODE_OF_CONDUCT.md) in this repository.

## Architecture & Codebase Layout

| Module | Responsibility |
| :--- | :--- |
| `lightflow/schema.py` & `lightflow/parsers.py` | Pure-Python dataclass models (`Lightflow`, `Stage`, `Passport`, `Stamp`, `RepeatUntilBlock`, `SubagentAction`) and YAML/JSON/textproto loaders, including zero-dependency stdlib fallbacks when `PyYAML` or `jsonschema` are not installed. |
| `lightflow/cel_lite.py` | Safe AST-based CEL-like expression parser, `${...}` template compiler, and evaluator with memory/repetition bounds. |
| `lightflow/expander.py` | Compile-time DAG desugaring for bounded `repeat_until` loops (`LoopMetadata`, `LoopCollectorSpec`, `loop.*` bindings, and compatibility checks). |
| `lightflow/compiler.py` | DAG topological sorting, action/stage/schema validation, `secret_keys` isolation checks, and compile-time `payload.outputs.<stage>` dependency checks (`CompilerMixin`). |
| `lightflow/executor.py` | Action import resolution, `LIGHTFLOW_ALLOWED_IMPORT_PREFIXES` sandboxing, `dry_run` simulation, timeout worker threads, and `rollback_action` execution (`ActionExecutorMixin`). |
| `lightflow/payload.py` | `TrackedPayload` delta tracking, per-stage output attribution (`payload.outputs.<stage>`), `secret_keys` redaction, and `passport.json` serialization. |
| `lightflow/integrity.py` | Program file digest auditing (`PROGRAM_CHANGED`) and `protected_paths` SHA-256 baseline snapshotting and tamper checks. |
| `lightflow/engine.py`, `lightflow/polling.py`, `lightflow/parallel.py` & `lightflow/subagent_lifecycle.py` | `LightflowEngine`: trigger-rule evaluation, sequential/parallel execution (`max_concurrency`), `polling_policy` yields, and `subagent_action` dispatch, receipt commits, and `max_repairs`. |
| `lightflow/subagent_dispatch.py` & `lightflow/subagent_runner_template.py` | Private `0700` dispatch bundle materialization (`dispatch_<id>.json` + SHA-256-pinned `run_<id>.py`), atomic receipt I/O, and `.dispatch_root` persistence. |
| `lightflow/state.py`, `lightflow/dry_run.py` & `lightflow/notifications.py` | `PassportManager` (`flock`/`msvcrt` advisory locking, atomic writes), `--json` envelope builders, run state classification, subgraph re-arming, `dry_run`/Mermaid rendering, and notification hooks. |
| `lightflow/lib.py`, `lightflow/resume_handlers.py`, `lightflow/status_view.py`, `lightflow/dispatch_handoff.py` & `lightflow/runner.py` | `LightflowRunnerCLI` (`start`, `resume`, `status`, `list`, `dry_run`, `render`, `visualize`, `cleanup`) and CLI argument dispatching. |
| `lightflow/visualizer.py` & `visualizer.html` | Standalone zero-CDN HTML5 DAG, loop, and execution trace visualizer. |

## Contribution process

### Code Reviews

All submissions, including submissions by project members, require review. We
use [GitHub pull requests](https://docs.github.com/articles/about-pull-requests)
for this purpose.

1.  Fork the repository and create a topic branch from `main`.
2.  Make your change. Keep the standard-library fallbacks working: the test
    suite is expected to pass both with and without `PyYAML` / `jsonschema`
    installed.
3.  Add or update tests under `tests/` and run them locally:

    ```bash
    pip install -e .
    python -m unittest discover -s tests -v
    ```

4.  Open a pull request. GitHub Actions CI will run the test matrix across
    Linux, macOS, and Windows (including the zero-dependency standard-library
    fallback job).

### Reporting issues

Please use the
[GitHub issue tracker](https://github.com/google/lightflow/issues) for bug
reports and feature requests. Security issues should be reported through
[Google's Open Source Software Vulnerability Reward Program](https://bughunters.google.com/open-source-security)
rather than as public issues.
