# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Lightflow: Lightweight Deterministic DAG Engine for AI Agents."""

from __future__ import annotations

# pylint: disable=g-import-not-at-top,g-bad-import-order
try:
  from . import engine
  from . import lib
  from . import schema
  from . import subagent_dispatch
  from . import visualizer
except ImportError:
  from lightflow import engine  # pyrefly: ignore[missing-import]
  from lightflow import lib  # pyrefly: ignore[missing-import]
  from lightflow import schema  # pyrefly: ignore[missing-import]
  from lightflow import subagent_dispatch  # pyrefly: ignore[missing-import]
  from lightflow import visualizer  # pyrefly: ignore[missing-import]
# pylint: enable=g-import-not-at-top,g-bad-import-order

__version__ = lib.state_lib.LIGHTFLOW_VERSION

EngineError = engine.EngineError
MissingFieldError = engine.MissingFieldError
StageTimeoutError = engine.StageTimeoutError
OperatorActionSuspended = engine.OperatorActionSuspended
SubagentDispatchSuspended = engine.SubagentDispatchSuspended
RollbackDeferredError = engine.RollbackDeferredError
SubagentDispatchRequest = engine.SubagentDispatchRequest
SubagentDispatchReceipt = engine.SubagentDispatchReceipt
SubagentDispatchBundle = engine.SubagentDispatchBundle
batch_dir_for_dispatch = subagent_dispatch.batch_dir_for_dispatch
dispatch_dir_for_run = subagent_dispatch.dispatch_dir_for_run
read_dispatch_receipts = subagent_dispatch.read_dispatch_receipts
result_path_for_stage = subagent_dispatch.result_path_for_stage
write_stage_receipt = subagent_dispatch.write_stage_receipt
SafeCelEvaluator = engine.SafeCelEvaluator
LightflowEngine = engine.LightflowEngine
evaluate_cel = engine.evaluate_cel
expand_loops = engine.expand_loops
LoopCollectorSpec = engine.LoopCollectorSpec
LoopMetadata = engine.LoopMetadata
check_shrunk_loop_orphans = engine.check_shrunk_loop_orphans
check_loop_manifest_compatibility = engine.check_loop_manifest_compatibility

PassportManager = lib.PassportManager
LightflowRunnerCLI = lib.LightflowRunnerCLI
LightflowAlreadyPausedError = lib.LightflowAlreadyPausedError
LightflowAlreadyCompletedError = lib.LightflowAlreadyCompletedError
LightflowRunFailedError = lib.LightflowRunFailedError
LightflowStateNotFoundError = lib.LightflowStateNotFoundError
LightflowRunningError = lib.LightflowRunningError
LightflowWaitingError = lib.LightflowWaitingError
LightflowSubagentDispatchedError = lib.LightflowSubagentDispatchedError
LightflowStoppedBeforePythonError = lib.LightflowStoppedBeforePythonError
EXIT_FAILED = lib.EXIT_FAILED
EXIT_SUSPENDED = lib.EXIT_SUSPENDED
EXIT_NO_STATE = lib.EXIT_NO_STATE
EXIT_RUNNING = lib.EXIT_RUNNING
EXIT_WAITING = lib.EXIT_WAITING
EXIT_DISPATCHED = lib.EXIT_DISPATCHED
EXIT_STOPPED_BEFORE_PYTHON = lib.EXIT_STOPPED_BEFORE_PYTHON

Lightflow = schema.Lightflow
Stage = schema.Stage
PythonAction = schema.PythonAction
OperatorAction = schema.OperatorAction
SubagentAction = schema.SubagentAction
RepeatUntilBlock = schema.RepeatUntilBlock
MaxIterationsPolicy = schema.MaxIterationsPolicy
SubagentToolset = schema.SubagentToolset
SubagentWorkspace = schema.SubagentWorkspace
RetryPolicy = schema.RetryPolicy
PollingPolicy = schema.PollingPolicy
ActionDefinition = schema.ActionDefinition
Passport = schema.Passport
Stamp = schema.Stamp
TriggerRule = schema.TriggerRule
StampReason = schema.StampReason
StampStatus = schema.StampStatus
Resolution = schema.Resolution
load_lightflow = engine.load_lightflow
parse_lightflow_text = schema.parse_lightflow_text

generate_visualizer_html = visualizer.generate_visualizer_html

__all__ = [
    "__version__",
    "ActionDefinition",
    "EXIT_DISPATCHED",
    "EXIT_FAILED",
    "EXIT_NO_STATE",
    "EXIT_RUNNING",
    "EXIT_STOPPED_BEFORE_PYTHON",
    "EXIT_SUSPENDED",
    "EXIT_WAITING",
    "EngineError",
    "Lightflow",
    "LightflowAlreadyCompletedError",
    "LightflowAlreadyPausedError",
    "LightflowEngine",
    "LightflowRunFailedError",
    "LightflowRunnerCLI",
    "LightflowRunningError",
    "LightflowStateNotFoundError",
    "LightflowStoppedBeforePythonError",
    "LightflowSubagentDispatchedError",
    "LightflowWaitingError",
    "LoopCollectorSpec",
    "LoopMetadata",
    "MaxIterationsPolicy",
    "MissingFieldError",
    "OperatorAction",
    "OperatorActionSuspended",
    "Passport",
    "PassportManager",
    "PollingPolicy",
    "PythonAction",
    "RepeatUntilBlock",
    "Resolution",
    "RetryPolicy",
    "RollbackDeferredError",
    "SafeCelEvaluator",
    "Stage",
    "StageTimeoutError",
    "Stamp",
    "StampReason",
    "StampStatus",
    "SubagentAction",
    "SubagentDispatchBundle",
    "SubagentDispatchReceipt",
    "SubagentDispatchRequest",
    "SubagentDispatchSuspended",
    "SubagentToolset",
    "SubagentWorkspace",
    "TriggerRule",
    "batch_dir_for_dispatch",
    "check_loop_manifest_compatibility",
    "check_shrunk_loop_orphans",
    "dispatch_dir_for_run",
    "evaluate_cel",
    "expand_loops",
    "generate_visualizer_html",
    "load_lightflow",
    "parse_lightflow_text",
    "read_dispatch_receipts",
    "result_path_for_stage",
    "subagent_dispatch",
    "write_stage_receipt",
]
