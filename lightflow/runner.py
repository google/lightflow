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

"""Launcher script for the Lightflow OSS workflow engine."""

from __future__ import annotations

import ast
from collections.abc import Sequence
import dataclasses
import difflib
import functools
import inspect
import json
import os
import re
import sys
import types
from typing import Any, Optional, Union, get_args, get_origin

# pylint: disable=g-import-not-at-top,g-bad-import-order
try:
  from . import __version__ as _VERSION
  from . import engine
  from . import lib
except ImportError:
  # Fallback for running this file directly from a source checkout (e.g.
  # ``python lightflow/runner.py``) without installing the package: put the
  # repository root on sys.path so ``lightflow.*`` resolves as a top-level
  # package. No-op when installed via pip (the relative import above succeeds).
  _OSS_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
  if _OSS_ROOT not in sys.path:
    sys.path.insert(0, _OSS_ROOT)
  # Standalone fallback imports when running directly from a source checkout.
  from lightflow import __version__ as _VERSION  # pyrefly: ignore[missing-import]  # OSS standalone checkout import
  from lightflow import engine  # pyrefly: ignore[missing-import]  # OSS standalone checkout import
  from lightflow import lib  # pyrefly: ignore[missing-import]  # OSS standalone checkout import
# pylint: enable=g-import-not-at-top,g-bad-import-order


def _parse_arg(val: Any) -> Any:
  """Deserializes string arguments into JSON dicts/lists or native booleans."""
  if not isinstance(val, str):
    return val

  if val.lower() == "true":
    return True
  if val.lower() == "false":
    return False

  val_stripped = val.strip()
  if (val_stripped.startswith("{") and val_stripped.endswith("}")) or (
      val_stripped.startswith("[") and val_stripped.endswith("]")
  ):
    try:
      return json.loads(val_stripped)
    except json.JSONDecodeError:
      try:
        return ast.literal_eval(val_stripped)
      except (ValueError, SyntaxError):
        pass
  return val


def _json_default(obj: Any) -> Any:
  if dataclasses.is_dataclass(obj) and not isinstance(obj, type):
    return dataclasses.asdict(obj)
  if isinstance(obj, (set, frozenset)):
    return sorted(list(obj))
  return str(obj)


def _format_result(res: Any) -> str:
  if isinstance(res, (dict, list, set, frozenset)) or dataclasses.is_dataclass(
      res
  ):
    try:
      return json.dumps(res, indent=2, default=_json_default)
    except (TypeError, ValueError):
      return str(res)
  return str(res)


def _is_str_only_param(param: Optional[inspect.Parameter]) -> bool:
  """Returns True when `param` is annotated strictly as `str` or `Optional[str]`."""
  ann = getattr(param, "annotation", inspect.Parameter.empty)
  if ann is str:
    return True
  if isinstance(ann, str):
    return ann.replace(" ", "").removeprefix("typing.") in (
        "str",
        "Optional[str]",
        "str|None",
        "None|str",
    )
  if get_origin(ann) in (Union, types.UnionType):
    args = [
        a for a in get_args(ann) if getattr(a, "__name__", "") != "NoneType"
    ]
    return args == [str]
  return False


class CliWrapper:
  """Wraps a CLI object to parse JSON/boolean flags and print return values."""

  def __init__(self, client: Any, *, suppress_return_print: bool = False):
    self._client = client
    self._suppress_return_print = suppress_return_print
    if hasattr(client, "__doc__") and client.__doc__:
      self.__doc__ = client.__doc__

  def __dir__(self) -> list[str]:
    attrs = []
    for name in dir(self._client):
      if name.startswith("_"):
        continue
      try:
        val = getattr(self._client, name)
        if callable(val) or (
            hasattr(val, "__dict__")
            and not isinstance(
                val, (int, str, float, bool, list, dict, set, tuple)
            )
        ):
          attrs.append(name)
      except Exception:  # pylint: disable=broad-exception-caught
        pass
    return attrs

  def __getattr__(self, name: str) -> Any:
    attr = getattr(self._client, name)
    if callable(attr):
      sig = None
      pos_params: list[inspect.Parameter] = []
      param_map: dict[str, inspect.Parameter] = {}
      try:
        sig = inspect.signature(attr)
        param_map = dict(sig.parameters)
        pos_params = [
            p
            for p in sig.parameters.values()
            if p.kind
            in (
                inspect.Parameter.POSITIONAL_ONLY,
                inspect.Parameter.POSITIONAL_OR_KEYWORD,
            )
        ]
      except (ValueError, TypeError):
        pass

      def _is_raw_param(param: Optional[inspect.Parameter]) -> bool:
        return param is not None and (
            param.name == "payload" or _is_str_only_param(param)
        )

      @functools.wraps(attr)
      def wrapper(*args: Any, **kwargs: Any) -> Any:
        parsed_args = [
            arg
            if idx < len(pos_params) and _is_raw_param(pos_params[idx])
            else _parse_arg(arg)
            for idx, arg in enumerate(args)
        ]
        parsed_kwargs = {
            k: v if _is_raw_param(param_map.get(k)) else _parse_arg(v)
            for k, v in kwargs.items()
        }
        res = attr(*parsed_args, **parsed_kwargs)
        if res is not None and not self._suppress_return_print:
          print(_format_result(res))
        return None

      if sig is not None:
        try:
          setattr(wrapper, "__signature__", sig)
        except (ValueError, TypeError):
          pass
      return wrapper

    if hasattr(attr, "__dict__") and not isinstance(
        attr, (int, str, float, bool, list, dict, set, tuple)
    ):
      return CliWrapper(attr)

    return attr


def _is_balanced_json_like(text: str) -> bool:
  """Returns True once opening '{'/'[' delimiters are balanced outside quotes."""
  s = text.strip()
  if not s or s[0] not in ("{", "["):
    return True
  depth = 0
  in_str = False
  quote_char = ""
  escape = False
  for ch in s:
    if escape:
      escape = False
      continue
    if ch == "\\":
      escape = True
      continue
    if in_str:
      if ch == quote_char:
        in_str = False
      continue
    if ch in ('"', "'"):
      in_str = True
      quote_char = ch
    elif ch in ("{", "["):
      depth += 1
    elif ch in ("}", "]"):
      depth -= 1
  return depth <= 0 and s[-1] in ("}", "]")


def _render_command_help(cmd_name: str, target: Any) -> str:
  """Renders `lightflow <cmd> --help` as flags + docstring, not a signature."""
  doc = inspect.cleandoc(getattr(target, "__doc__", "") or "")
  sig = getattr(target, "__signature__", None)
  if sig is None:
    try:
      sig = inspect.signature(target)
    except (ValueError, TypeError):
      sig = None
  flags: list[str] = []
  if sig is not None:
    for name, param in sig.parameters.items():
      if param.kind not in (
          inspect.Parameter.POSITIONAL_OR_KEYWORD,
          inspect.Parameter.KEYWORD_ONLY,
      ):
        continue
      default = param.default
      if default is inspect.Parameter.empty:
        flags.append(f"--{name}=<value>")
      elif isinstance(default, bool) and not default:
        flags.append(f"[--{name}]")
      elif default in (None, "", "{}"):
        flags.append(f"[--{name}=<value>]")
      else:
        flags.append(f"[--{name}={default}]")
  flags.append("[--json]")
  usage = f"Usage: lightflow {cmd_name} " + " ".join(flags)
  return f"{usage}\n\n{doc}".strip()


def _is_bool_param(param: Optional[inspect.Parameter]) -> bool:
  """Returns True when `param` is a boolean flag parameter."""
  if param is None:
    return False
  if isinstance(param.default, bool):
    return True
  ann = getattr(param, "annotation", inspect.Parameter.empty)
  if ann is bool:
    return True
  if isinstance(ann, str):
    return ann.strip() == "bool"
  return False


def _is_known_flag_token(
    tok: str, param_map: dict[str, inspect.Parameter]
) -> bool:
  """Returns True if `tok` names `--help` or a known flag of the command."""
  if tok in ("-h", "--help"):
    return True
  if not tok.startswith("--"):
    return False
  body = tok[2:].split("=", 1)[0]
  norm = body.replace("-", "_")
  if norm in param_map:
    return True
  if norm.startswith("no_") and norm[3:] in param_map:
    return True
  return False


def _dispatch_argv(wrapper: CliWrapper, argv: list[str]) -> None:
  """Dispatches command-line arguments to a CLI command."""
  commands = sorted(dir(wrapper))
  if argv and argv[0] in ("-V", "--version", "version"):
    print(f"lightflow {_VERSION}")
    sys.exit(0)
  if not argv or argv[0] in ("-h", "--help", "help"):
    print(
        f"Usage: lightflow <{'|'.join(commands)}> [--key=value ...] [--json]"
        "  (also: --help, --version)"
    )
    client_doc = getattr(getattr(wrapper, "_client", None), "__doc__", "")
    if client_doc:
      print(f"\n{client_doc.strip()}")
    sys.exit(0)

  cmd_name = argv[0].replace("-", "_")
  if cmd_name not in commands:
    raise ValueError(
        f"Unknown command '{argv[0]}'. Available commands: {commands}"
    )

  target = getattr(wrapper, cmd_name)
  sig = getattr(target, "__signature__", None)
  if sig is None:
    try:
      sig = inspect.signature(target)
    except (ValueError, TypeError):
      sig = None
  param_map: dict[str, inspect.Parameter] = (
      dict(sig.parameters) if sig is not None else {}
  )

  pos_args: list[Any] = []
  kw_args: dict[str, Any] = {}
  i = 1
  while i < len(argv):
    tok = argv[i]
    if tok in ("-h", "--help"):
      print(_render_command_help(cmd_name, target))
      sys.exit(0)
    if tok == "--":
      pos_args.extend(argv[i + 1 :])
      break
    if tok.startswith("--"):
      body = tok[2:]
      if "=" in body:
        k, v = body.split("=", 1)
        norm_k = k.replace("-", "_")
        if (
            norm_k == "payload"
            and v.lstrip().startswith(("{", "["))
            and not _is_balanced_json_like(v)
        ):
          while (
              i + 1 < len(argv)
              and not argv[i + 1].startswith("--")
              and not _is_balanced_json_like(v)
          ):
            i += 1
            v = f"{v} {argv[i]}"
        kw_args[norm_k] = v
      elif body.startswith("no-") or body.startswith("no_"):
        kw_args[body[3:].replace("-", "_")] = False
      else:
        norm_k = body.replace("-", "_")
        param = param_map.get(norm_k)
        has_next = i + 1 < len(argv)
        next_tok = argv[i + 1] if has_next else ""
        if _is_bool_param(param):
          if has_next and next_tok.lower() in ("true", "false"):
            kw_args[norm_k] = next_tok
            i += 1
          else:
            kw_args[norm_k] = True
        elif has_next and (
            not next_tok.startswith("--")
            or (
                param is not None
                and not _is_known_flag_token(next_tok, param_map)
            )
        ):
          v = next_tok
          i += 1
          if (
              norm_k == "payload"
              and v.lstrip().startswith(("{", "["))
              and not _is_balanced_json_like(v)
          ):
            while (
                i + 1 < len(argv)
                and not argv[i + 1].startswith("--")
                and not _is_balanced_json_like(v)
            ):
              i += 1
              v = f"{v} {argv[i]}"
          kw_args[norm_k] = v
        else:
          kw_args[norm_k] = True
    else:
      pos_args.append(tok)
    i += 1

  if "payload_file" in kw_args:
    pf = kw_args.pop("payload_file")
    if not isinstance(pf, str) or not pf.strip():
      raise ValueError("--payload_file requires a file path.")
    if "payload" in kw_args:
      raise ValueError("Cannot specify both --payload and --payload_file.")
    cleaned_pf = pf.strip()
    kw_args["payload"] = (
        cleaned_pf if cleaned_pf.startswith("@") else f"@{cleaned_pf}"
    )

  if pos_args and ("lightflow" in kw_args or "workflow" in kw_args):
    raise ValueError(
        f"Unexpected positional argument(s): {pos_args}. If passing JSON via"
        " --payload on Windows PowerShell, quote stripping may have split your"
        " JSON across arguments; pass a file via --payload=@payload.json"
        " instead."
    )

  try:
    target(*pos_args, **kw_args)
  except TypeError as e:
    unknown = re.search(r"unexpected keyword argument '([^']+)'", str(e))
    if not unknown:
      raise
    flag = unknown.group(1)
    supported: list[str] = []
    if sig is not None:
      supported = [
          f"--{name}"
          for name, param in sig.parameters.items()
          if param.kind
          in (
              inspect.Parameter.POSITIONAL_OR_KEYWORD,
              inspect.Parameter.KEYWORD_ONLY,
          )
      ]
    close = difflib.get_close_matches(f"--{flag}", supported, n=1, cutoff=0.6)
    hint = f" Did you mean '{close[0]}'?" if close else ""
    listing = f" Supported: {', '.join(supported)}." if supported else ""
    raise ValueError(
        f"Unknown flag '--{flag}' for '{cmd_name}'.{hint}{listing} Run"
        f" 'lightflow {cmd_name} --help' for details."
    ) from None


def run_cli(argv: Optional[Sequence[str]] = None) -> None:
  """Runs the Lightflow CLI."""
  lib.state_lib._ensure_utf8_stdio(include_strict_utf8=True)  # pylint: disable=protected-access
  interrupted = False
  cli_argv = list(sys.argv[1:] if argv is None else argv)
  try:
    no_json_argv, json_mode = lib.state_lib.extract_json_flag(cli_argv)
  except ValueError as e:
    print(f"Error: {e}", file=sys.stderr)
    sys.exit(lib.EXIT_FAILED)

  command = lib.state_lib.extract_cli_command(no_json_argv)
  cli = lib.LightflowRunnerCLI()

  if json_mode:
    exit_code = 0
    should_exit = False
    default_state = "OK"
    err_text: Optional[str] = None
    default_env_note = ""
    with lib.state_lib.redirect_stdout_to_stderr():
      try:
        if no_json_argv and no_json_argv[0] in ("-V", "--version", "version"):
          cli._last_json_result = {"state": "OK", "version": _VERSION}  # pylint: disable=protected-access
        elif not command:
          raise ValueError("Missing subcommand.")
        else:
          _dispatch_argv(
              CliWrapper(cli, suppress_return_print=True), no_json_argv
          )
      except SystemExit as e:
        raw_code = e.code
        if raw_code in (None, 0):
          exit_code = 0
          should_exit = True
          default_state = "OK"
        else:
          exit_code = raw_code if isinstance(raw_code, int) else lib.EXIT_FAILED
          should_exit = True
          default_state = "ERROR"
          err_text = (
              str(raw_code)
              if isinstance(raw_code, str) and raw_code.strip()
              else f"CLI exited with code {exit_code}."
          )
      except (
          engine.OperatorActionSuspended,
          lib.LightflowAlreadyPausedError,
      ) as e:
        if str(e).strip():
          print(f"\n{e}")
        exit_code = lib.EXIT_SUSPENDED
        should_exit = True
        default_state = "PAUSED"
      except (
          engine.SubagentDispatchSuspended,
          lib.LightflowSubagentDispatchedError,
      ):
        exit_code = lib.EXIT_DISPATCHED
        should_exit = True
        default_state = "DISPATCHED"
      except lib.LightflowAlreadyCompletedError:
        exit_code = 0
        should_exit = True
        default_state = "COMPLETED"
      except lib.LightflowWaitingError as e:
        exit_code = lib.EXIT_WAITING
        should_exit = True
        default_state = "WAITING"
        default_env_note = getattr(e, "env_note", "") or ""
      except lib.LightflowRunFailedError as e:
        exit_code = lib.EXIT_FAILED
        should_exit = True
        default_state = "FAILED"
        err_text = str(e)
        default_env_note = getattr(e, "env_note", "") or ""
      except lib.LightflowStateNotFoundError as e:
        exit_code = lib.EXIT_NO_STATE
        should_exit = True
        default_state = "NOT_FOUND"
        err_text = str(e)
      except lib.LightflowRunningError as e:
        exit_code = lib.EXIT_RUNNING
        should_exit = True
        default_state = "RUNNING"
        if not cli._last_json_result:  # pylint: disable=protected-access
          err_text = str(e)
      except KeyboardInterrupt:
        interrupted = True
        exit_code = 130
        should_exit = True
        default_state = "INTERRUPTED"
        err_text = (
            "Lightflow interrupted (SIGINT). Saved state is preserved; run"
            " 'status' or 'resume' to continue."
        )
      except Exception as e:  # pylint: disable=broad-except
        exit_code = lib.EXIT_FAILED
        should_exit = True
        default_state = "ERROR"
        err_text = str(e)
      finally:
        if not interrupted:
          try:
            engine.wait_for_notifications(timeout=3.0)
          except KeyboardInterrupt:
            interrupted = True
            exit_code = 130
            should_exit = True
            default_state = "INTERRUPTED"
            err_text = (
                "Lightflow interrupted (SIGINT). Saved state is preserved; run"
                " 'status' or 'resume' to continue."
            )

    envelope = lib.state_lib.finalize_json_envelope(
        cli._last_json_result,  # pylint: disable=protected-access
        command=command,
        exit_code=exit_code,
        default_state=default_state,
        error=err_text,
        default_env_note=default_env_note,
    )
    sys.stdout.write(lib.state_lib.dumps_json_envelope(envelope) + "\n")
    sys.stdout.flush()
    if should_exit:
      sys.exit(exit_code)
    return

  try:
    _dispatch_argv(CliWrapper(cli), no_json_argv)
  except (
      engine.OperatorActionSuspended,
      lib.LightflowAlreadyPausedError,
  ) as e:
    print(f"\n{e}")
    sys.exit(lib.EXIT_SUSPENDED)
  except (
      engine.SubagentDispatchSuspended,
      lib.LightflowSubagentDispatchedError,
  ) as e:
    if not getattr(e, "already_reported", False):
      print(f"\n{e}")
    sys.exit(lib.EXIT_DISPATCHED)
  except lib.LightflowAlreadyCompletedError as e:
    print(f"\n{e}")
    sys.exit(0)
  except lib.LightflowWaitingError as e:
    if not e.already_reported:
      print(f"\n{e}")
      if getattr(e, "env_note", ""):
        print(e.env_note)
    sys.exit(lib.EXIT_WAITING)
  except lib.LightflowRunFailedError as e:
    if not e.already_reported:
      print(f"\n{e}")
      if getattr(e, "env_note", ""):
        print(e.env_note)
    sys.exit(lib.EXIT_FAILED)
  except lib.LightflowStateNotFoundError as e:
    print(f"\n{e}")
    sys.exit(lib.EXIT_NO_STATE)
  except lib.LightflowRunningError as e:
    print(f"\n{e}")
    sys.exit(lib.EXIT_RUNNING)
  except KeyboardInterrupt:
    interrupted = True
    print(
        "\n⚠️ Lightflow interrupted (SIGINT). Saved state is preserved; run"
        " 'status' or 'resume' to continue.",
        file=sys.stderr,
    )
    sys.exit(130)
  except Exception as e:  # pylint: disable=broad-except
    print(f"Error: {e}", file=sys.stderr)
    sys.exit(lib.EXIT_FAILED)
  finally:
    if not interrupted:
      engine.wait_for_notifications(timeout=3.0)


if __name__ == "__main__":
  run_cli()
