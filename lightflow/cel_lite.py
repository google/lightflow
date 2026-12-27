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

"""Safe CEL-lite expression parser and AST evaluator for Lightflow."""

from __future__ import annotations

import ast
from collections.abc import Callable
import difflib
import functools
import json
import math
import operator
import os
import re
import shlex
import threading
import types
from typing import Any, Collection, Mapping, Optional

# Top-level payload key under which each stage's action result is mirrored.
# Action results are also merged into the payload root for backwards
# compatibility, but that flat namespace is shared: two stages returning the
# same key silently overwrite one another, and the surviving value carries no
# record of which stage produced it. The mirror under this key is keyed by
# stage name, so a condition can name its producer explicitly -- e.g.
# `run_if: "payload.outputs.fetch_rows.row_count > 0"`.
STAGE_OUTPUTS_KEY = "outputs"


# pylint: disable=g-bad-exception-name
class EngineError(Exception):
  """Raised when workflow compilation or execution fails."""


class StageTimeoutError(EngineError):
  """Raised when a stage execution exceeds its configured timeout.

  `worker` is the abandoned thread (threads cannot be cancelled); the engine
  consults it so a retry or rollback never overlaps an attempt still running.
  """

  worker: Optional[threading.Thread] = None


class MissingFieldError(EngineError):
  """Raised in strict mode when an expression selects an absent payload key.

  Only raised when the lightflow sets `strict_expressions: true`. In the
  default lenient mode an absent key evaluates to null, which makes
  `payload.aproved != true` silently true on a typo; strict mode surfaces
  that as a stage failure instead. Guard genuinely optional keys with
  `has(...)`, which never raises.
  """


class OperatorActionSuspended(Exception):
  """Raised when the workflow suspends at an operator action."""


class SubagentDispatchSuspended(Exception):
  """Raised when the workflow dispatches subagent_action stage(s) (exit 6)."""


class RollbackDeferredError(Exception):
  """Raised when `stop_before_python` defers a stage's `rollback_action`."""

  def __init__(self, stage_name: str):
    super().__init__(
        f"Stage '{stage_name}' requires rollback_action execution (deferred by"
        " --stop_before_python)."
    )
    self.stage_name = stage_name


# pylint: enable=g-bad-exception-name


_CEL_OPERATOR_PATTERN = re.compile(
    r'("""(?:\\.|[\s\S])*?"""|\'\'\'(?:\\.|[\s\S])*?\'\'\''
    r'|"(?:\\.|[^"\\])*"|\'(?:\\.|[^\'\\])*\')|(&&|\|\||!(?!=)|~)'
)

_STRING_LITERAL_PATTERN = re.compile(
    r'"""(?:\\.|[\s\S])*?"""|\'\'\'(?:\\.|[\s\S])*?\'\'\''
    r'|"(?:\\.|[^"\\])*"|\'(?:\\.|[^\'\\])*\''
)
_STAGE_STATUS_FUNCTIONS = frozenset(
    {"stage_status", "succeeded", "skipped", "failed"}
)
_ALLOWED_DIRECT_FUNCTIONS = (
    frozenset({
        "size",
        "len",
        "has",
        "string",
        "str",
        "int",
        "double",
        "float",
        "bool",
    })
    | _STAGE_STATUS_FUNCTIONS
)
_DEFINED_IDENTIFIERS = frozenset({"payload", "true", "false", "null", "None"})
_ALLOWED_AST_NODES = (
    ast.Expression,
    ast.Constant,
    ast.Name,
    ast.Load,
    ast.Attribute,
    ast.Subscript,
    ast.IfExp,
    ast.BinOp,
    ast.UnaryOp,
    ast.BoolOp,
    ast.Compare,
    ast.Call,
    ast.List,
    ast.Tuple,
    ast.Set,
    ast.Dict,
    ast.And,
    ast.Or,
)


_MAX_AST_DEPTH = 128
_MAX_AST_NODES = 2048


def _rewrite_cel_ternary(expr: str) -> str:
  """Rewrites CEL ternary syntax into Python conditional expressions.

  Args:
    expr: Raw CEL expression string.

  Returns:
    Expression string with ternary operators rewritten for `ast.parse`.
  """
  if "?" not in expr:
    return expr
  literals: list[str] = []

  def _mask(m: re.Match[str]) -> str:
    literals.append(m.group(0))
    return f"\x00{len(literals) - 1}\x00"

  def _rewrite(s: str, rec_depth: int = 0) -> str:
    if rec_depth > _MAX_AST_DEPTH:
      raise SyntaxError(
          f"CEL expression exceeds maximum nesting depth ({_MAX_AST_DEPTH});"
          " simplify nested expressions or compute intermediate values in a"
          " python_action."
      )
    if "?" not in s:
      return s
    depth = t_depth = 0
    q_idx = c_idx = -1
    for i, ch in enumerate(s):
      depth += (ch in "([{") - (ch in ")]}")
      if depth == 0 and ch == "?":
        if q_idx == -1:
          q_idx = i
        t_depth += 1
      elif depth == 0 and ch == ":" and q_idx != -1:
        t_depth -= 1
        if t_depth == 0:
          c_idx = i
          break
    if q_idx != -1 and c_idx != -1:
      cond = s[:q_idx].strip()
      if_t = s[q_idx + 1 : c_idx].strip()
      if_f = s[c_idx + 1 :].strip()
      if cond and if_t and if_f:
        next_depth = rec_depth + 1
        return (
            f"(({_rewrite(if_t, next_depth)}) if ({_rewrite(cond, next_depth)})"
            f" else ({_rewrite(if_f, next_depth)}))"
        )
    out, start, depth = [], 0, 0
    for i, ch in enumerate(s):
      if ch in "([{" and depth == 0:
        out.append(s[start : i + 1])
        start = i + 1
      depth += (ch in "([{") - (ch in ")]}")
      if ch in ")]}" and depth == 0:
        inner = s[start:i]
        if "?" in inner:
          next_depth = rec_depth + 1
          parts, p_start, p_depth = [], 0, 0
          for j, c in enumerate(inner):
            p_depth += (c in "([{") - (c in ")]}")
            if c == "," and p_depth == 0:
              parts.append(inner[p_start:j])
              p_start = j + 1
          parts.append(inner[p_start:])
          if ch == "}":
            rewritten_parts = []
            for entry in parts:
              e_depth = e_tdepth = 0
              sep_idx = -1
              for j, c in enumerate(entry):
                e_depth += (c in "([{") - (c in ")]}")
                if e_depth == 0:
                  if c == "?":
                    e_tdepth += 1
                  elif c == ":":
                    if e_tdepth > 0:
                      e_tdepth -= 1
                    else:
                      sep_idx = j
                      break
              if sep_idx != -1:
                k_part = _rewrite(entry[:sep_idx], next_depth)
                v_part = _rewrite(entry[sep_idx + 1 :], next_depth)
                rewritten_parts.append(f"{k_part}:{v_part}")
              else:
                rewritten_parts.append(_rewrite(entry, next_depth))
            inner = ", ".join(rewritten_parts)
          else:
            inner = ", ".join(_rewrite(p, next_depth) for p in parts)
        out.append(inner + ch)
        start = i + 1
    out.append(s[start:])
    return "".join(out)

  res = _rewrite(_STRING_LITERAL_PATTERN.sub(_mask, expr))
  return re.sub(r"\x00(\d+)\x00", lambda m: literals[int(m.group(1))], res)


def _validate_ast(node: ast.AST) -> None:
  """Validates AST constructs, nesting depth, and node count for CEL-lite."""
  allowed = (
      *_ALLOWED_AST_NODES,
      *SafeCelEvaluator.OPERATOR_MAP,
      *SafeCelEvaluator.UNARY_OP_MAP,
  )
  stack: list[tuple[ast.AST, int]] = [(node, 1)]
  node_count = 0
  while stack:
    sub, depth = stack.pop()
    node_count += 1
    if depth > _MAX_AST_DEPTH:
      raise SyntaxError(
          f"CEL expression exceeds maximum nesting depth ({_MAX_AST_DEPTH});"
          " simplify nested expressions or compute intermediate values in a"
          " python_action."
      )
    if node_count > _MAX_AST_NODES:
      raise SyntaxError(
          f"CEL expression exceeds maximum AST node count ({_MAX_AST_NODES});"
          " shorten the expression or compute intermediate text in a"
          " python_action."
      )
    if isinstance(sub, ast.Call):
      if sub.keywords:
        raise SyntaxError(
            "Keyword arguments are not supported in CEL expressions"
        )
      if isinstance(sub.func, ast.Name):
        if sub.func.id not in _ALLOWED_DIRECT_FUNCTIONS:
          raise SyntaxError(
              f"Direct function call '{sub.func.id}()' is not supported."
          )
        if len(sub.args) != 1:
          raise SyntaxError(
              f"{sub.func.id}() takes exactly 1 argument"
              f" ({len(sub.args)} given)."
          )
        if sub.func.id in _STAGE_STATUS_FUNCTIONS and not (
            isinstance(sub.args[0], ast.Constant)
            and isinstance(sub.args[0].value, str)
            and sub.args[0].value.strip()
        ):
          raise SyntaxError(
              f"{sub.func.id}() requires a literal non-empty stage name string"
              f" (e.g. {sub.func.id}('stage_a'))."
          )
      elif not isinstance(sub.func, ast.Attribute):
        raise SyntaxError("Direct function calls are not supported.")
    if isinstance(sub, ast.Dict) and None in sub.keys:
      raise SyntaxError(
          "Dictionary unpacking is not supported in CEL expressions"
      )
    if not isinstance(sub, allowed):
      raise SyntaxError(f"Unsupported AST node type: {type(sub).__name__}")
    for child in ast.iter_child_nodes(sub):
      if (
          isinstance(sub, ast.BinOp)
          and child is sub.left
          and isinstance(child, ast.BinOp)
          and isinstance(sub.op, ast.Add)
          and isinstance(child.op, ast.Add)
      ):
        child_depth = depth
      else:
        child_depth = depth + 1
      stack.append((child, child_depth))


@functools.lru_cache(maxsize=512)
def _parse_expression_cached(expr: str) -> Optional[ast.Expression]:
  """Cached implementation of `parse_expression`."""
  if not expr.strip():
    return None

  def replace_ops(match: re.Match[str]) -> str:
    op = match.group(2)
    if op == "&&":
      return " and "
    if op == "||":
      return " or "
    if op == "!":
      return "~"
    if op == "~":
      raise SyntaxError("Unsupported operator '~' in CEL expression.")
    return match.group(1)

  try:
    rewritten = _rewrite_cel_ternary(expr)
    py_expr = _CEL_OPERATOR_PATTERN.sub(replace_ops, rewritten).strip()
    tree = ast.parse(
        f"(\n{py_expr}\n)" if "\n" in py_expr else py_expr, mode="eval"
    )
  except RecursionError as exc:
    raise SyntaxError(
        f"CEL expression exceeds maximum nesting depth ({_MAX_AST_DEPTH});"
        " simplify the expression or compute intermediate text in a"
        " python_action."
    ) from exc
  _validate_ast(tree.body)
  return tree


def parse_expression(expr: str) -> Optional[ast.Expression]:
  """Normalises CEL-style operators and parses an expression.

  Split out of evaluation so that `compile()` can reject a malformed
  expression without a payload to evaluate it against, using exactly the
  grammar the evaluator will later accept. Parsed trees are cached; callers
  must treat the returned AST as read-only.

  Args:
    expr: The expression source.

  Returns:
    The parsed tree, or None if the expression is blank.

  Raises:
    SyntaxError: If the source is not a parseable expression or exceeds AST
      depth/node caps.
    TypeError: If `expr` is not a string.
  """
  if not isinstance(expr, str):
    raise TypeError(f"Expected string, got {type(expr).__name__}")
  return _parse_expression_cached(expr)


def scan_template(template: str) -> list[tuple[str, str]]:
  """Splits a plain-text `${...}` template into `("text"|"expr", chunk)` pairs.

  Supports `$$` escaping for a literal `$` (e.g. `$${x}` -> literal `${x}`),
  preserves bare `$` not followed by `{` or `$` (e.g. `$14.2M`), and scans
  balanced `{...}` braces inside `${...}` while ignoring braces inside string
  literals (`'...'` and `"..."` with backslash escapes).

  Args:
    template: Raw template string.

  Returns:
    Ordered list of `("text", literal_str)` and `("expr", cel_expr_str)` pairs.

  Raises:
    TypeError: If `template` is not a string.
    SyntaxError: On an unclosed `${...}` or empty `${}` interpolation.
  """
  if not isinstance(template, str):
    raise TypeError(f"Expected string, got {type(template).__name__}")
  chunks: list[tuple[str, str]] = []
  buf: list[str] = []
  i = 0
  n = len(template)
  while i < n:
    if template[i] == "$" and i + 1 < n:
      nxt = template[i + 1]
      if nxt == "$":
        buf.append("$")
        i += 2
        continue
      if nxt == "{":
        if buf:
          chunks.append(("text", "".join(buf)))
          buf = []
        j = i + 2
        brace_depth = 1
        in_quote: Optional[str] = None
        while j < n and brace_depth > 0:
          ch = template[j]
          if in_quote is not None:
            if ch == "\\" and j + 1 < n:
              j += 2
              continue
            if len(in_quote) == 3 and template[j : j + 3] == in_quote:
              in_quote = None
              j += 3
              continue
            if len(in_quote) == 1 and ch == in_quote:
              in_quote = None
            j += 1
            continue
          if template[j : j + 3] in ("'''", '"""'):
            in_quote = template[j : j + 3]
            j += 3
            continue
          if ch in ("'", '"'):
            in_quote = ch
          elif ch == "#":
            raise SyntaxError(
                "Comments ('#') are not supported inside '${...}' template"
                " interpolations."
            )
          elif ch == "{":
            brace_depth += 1
          elif ch == "}":
            brace_depth -= 1
            if brace_depth == 0:
              break
          j += 1
        if brace_depth != 0:
          raise SyntaxError(
              "Unclosed '${...}' interpolation in template string (use '$$'"
              " for a literal '$')."
          )
        expr_text = template[i + 2 : j].strip()
        if not expr_text:
          raise SyntaxError(
              "Empty '${}' interpolation in template string (use '$${}' for a"
              " literal '${}')."
          )
        chunks.append(("expr", expr_text))
        i = j + 1
        continue
    buf.append(template[i])
    i += 1
  if buf:
    chunks.append(("text", "".join(buf)))
  return chunks


def template_to_cel(template: str) -> str:
  """Desugars a plain-text `${...}` template into a CEL-lite string expression.

  Literal segments are encoded with `repr()` (preserving Unicode such as emoji
  without UTF-16 surrogate pairs), and each `${expr}` hole is validated as a
  single CEL-lite expression and wrapped in `string((expr))`.

  Args:
    template: Raw template string.

  Returns:
    Equivalent CEL-lite string expression.

  Raises:
    TypeError: If `template` is not a string.
    SyntaxError: If interpolation delimiters are malformed or an embedded
      expression is invalid or a comma-separated tuple.
  """
  chunks = scan_template(template)
  if not chunks:
    return repr("")
  parts: list[str] = []
  for kind, content in chunks:
    if kind == "text":
      parts.append(repr(content))
    else:
      inner_tree = parse_expression(content)
      if inner_tree is not None and isinstance(inner_tree.body, ast.Tuple):
        raise SyntaxError(
            "Multiple comma-separated expressions are not allowed inside"
            " '${...}'; use a list '[...]' or separate '${...}' interpolations."
        )
      parts.append(f"string(({content}))")
  result = " + ".join(parts)
  parse_expression(result)
  return result


def extract_stage_status_refs(tree: Optional[ast.Expression]) -> list[str]:
  """Extracts stage names checked via `stage_status`/`succeeded`/`skipped`/`failed`."""
  if tree is None:
    return []
  refs: list[str] = []
  stack: list[ast.AST] = [tree]
  while stack:
    node = stack.pop()
    if (
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id in _STAGE_STATUS_FUNCTIONS
        and len(node.args) == 1
        and isinstance(node.args[0], ast.Constant)
        and isinstance(node.args[0].value, str)
    ):
      stage_ref = node.args[0].value
      if stage_ref not in refs:
        refs.append(stage_ref)
    children = list(ast.iter_child_nodes(node))
    stack.extend(reversed(children))
  return refs


def extract_undefined_identifiers(
    tree: Optional[ast.Expression],
    extra_defined: Collection[str] = (),
) -> list[str]:
  """Returns undefined bare identifier names in `tree` in first-seen order."""
  if tree is None:
    return []
  defined = _DEFINED_IDENTIFIERS | set(extra_defined)
  call_funcs = {
      node.func
      for node in ast.walk(tree)
      if isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
  }
  undefined: list[str] = []
  stack: list[ast.AST] = [tree]
  while stack:
    node = stack.pop()
    if isinstance(node, ast.Name) and node not in call_funcs:
      if node.id not in defined and node.id not in undefined:
        undefined.append(node.id)
    children = list(ast.iter_child_nodes(node))
    stack.extend(reversed(children))
  return undefined


def _is_payload_node(node: ast.AST) -> bool:
  """Returns True if `node` is the top-level `payload` identifier."""
  return isinstance(node, ast.Name) and node.id == "payload"


def is_payload_outputs_node(node: ast.AST) -> bool:
  """Returns True for `payload.outputs`, `payload['outputs']`, or `payload.get('outputs', ...)`."""
  if (
      isinstance(node, ast.Attribute)
      and node.attr == "outputs"
      and _is_payload_node(node.value)
  ):
    return True
  if (
      isinstance(node, ast.Subscript)
      and _is_payload_node(node.value)
      and isinstance(node.slice, ast.Constant)
      and node.slice.value == "outputs"
  ):
    return True
  if (
      isinstance(node, ast.Call)
      and isinstance(node.func, ast.Attribute)
      and node.func.attr == "get"
      and _is_payload_node(node.func.value)
      and 1 <= len(node.args) <= 2
      and isinstance(node.args[0], ast.Constant)
      and node.args[0].value == "outputs"
  ):
    return True
  return False


def _extract_dict_key_refs(
    tree: Optional[ast.AST],
    is_target: Any,
    *,
    include_optional: bool = True,
    skip_has_calls: bool = False,
    exclude_keys: tuple[str, ...] = (),
) -> list[str]:
  """Extracts distinct string keys accessed on AST nodes matching `is_target`."""
  refs: list[str] = []
  if tree is None:
    return refs

  call_funcs = {
      node.func for node in ast.walk(tree) if isinstance(node, ast.Call)
  }

  def _record(key: Optional[str]) -> None:
    if key is not None and key not in exclude_keys and key not in refs:
      refs.append(key)

  stack: list[ast.AST] = [tree]
  while stack:
    node = stack.pop()
    if (
        skip_has_calls
        and isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id == "has"
    ):
      continue
    if (
        isinstance(node, ast.Attribute)
        and node not in call_funcs
        and is_target(node.value)
    ):
      _record(node.attr)
    elif (
        isinstance(node, ast.Subscript)
        and is_target(node.value)
        and isinstance(node.slice, ast.Constant)
        and isinstance(node.slice.value, str)
    ):
      _record(node.slice.value)
    elif (
        include_optional
        and isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and is_target(node.func.value)
        and node.func.attr in ("get", "has", "contains")
        and 1 <= len(node.args) <= 2
        and isinstance(node.args[0], ast.Constant)
        and isinstance(node.args[0].value, str)
    ):
      _record(node.args[0].value)
    elif include_optional and isinstance(node, ast.Compare):
      left_node: ast.AST = node.left
      if isinstance(node.ops[0], (ast.In, ast.NotIn)):
        while isinstance(left_node, ast.UnaryOp) and isinstance(
            left_node.op, ast.Invert
        ):
          left_node = left_node.operand
      prev = left_node
      for op, comp in zip(node.ops, node.comparators):
        if (
            isinstance(op, (ast.In, ast.NotIn))
            and is_target(comp)
            and isinstance(prev, ast.Constant)
            and isinstance(prev.value, str)
        ):
          _record(prev.value)
        prev = comp
    children = list(ast.iter_child_nodes(node))
    stack.extend(reversed(children))
  return refs


def extract_payload_output_stage_refs(
    tree: Optional[ast.Expression],
) -> list[str]:
  """Extracts stage names referenced under `payload.outputs.<stage>` in AST."""
  return _extract_dict_key_refs(
      tree, is_payload_outputs_node, include_optional=True
  )


def _suggest_key(missing: str, available: dict[str, Any]) -> str:
  """Renders a `; did you mean 'x'?` / `; available: a, b` hint for errors."""
  keys = sorted(str(k) for k in available)
  if not keys:
    return ""
  close = difflib.get_close_matches(missing, keys, n=1, cutoff=0.6)
  if close:
    return f"; did you mean '{close[0]}'?"
  shown = ", ".join(keys[:6]) + (", ..." if len(keys) > 6 else "")
  return f"; available: {shown}"


def extract_top_level_payload_refs(
    tree: Optional[ast.Expression], *, include_optional: bool = False
) -> list[str]:
  """Lists top-level payload keys an expression reads (`payload.<key>`).

  Used by dry-run to tell an author which `--payload` keys a branch needs
  before it can be traced, and by the compiler (with `include_optional=True`)
  to validate parallel `polling_policy.condition` expressions and warn about
  overwritten top-level keys in sequential workflows. By default,
  references inside `has(...)` are excluded since their whole point is to
  tolerate absence; when `include_optional=True`, `has(...)`,
  `payload.get/has/contains("<key>")`, and `"<key>" in/not in payload` are
  included too. `payload.outputs.*` is always excluded; those are covered by
  `extract_payload_output_stage_refs`.

  Args:
    tree: A parsed expression, or None.
    include_optional: When True, include optional-existence/lookup reads such as
      `has(payload.k)`, `payload.get("k", ...)`, `payload.has("k")`,
      `payload.contains("k")`, and `"k" in payload`.

  Returns:
    Distinct key names in first-seen order.
  """
  return _extract_dict_key_refs(
      tree,
      _is_payload_node,
      include_optional=include_optional,
      skip_has_calls=not include_optional,
      exclude_keys=(STAGE_OUTPUTS_KEY,),
  )


def _is_rooted_on_payload(node: ast.AST) -> bool:
  """Returns True when `node` is `payload` or an expression derived from it."""
  stack: list[ast.AST] = [node]
  while stack:
    cur = stack.pop()
    if _is_payload_node(cur):
      return True
    if isinstance(cur, (ast.Attribute, ast.Subscript)):
      stack.append(cur.value)
    elif (
        isinstance(cur, ast.Call)
        and isinstance(cur.func, ast.Attribute)
        and cur.func.attr == "get"
    ):
      stack.append(cur.func.value)
      if len(cur.args) >= 2:
        stack.append(cur.args[1])
    elif isinstance(cur, ast.IfExp):
      stack.append(cur.body)
      stack.append(cur.orelse)
    elif isinstance(cur, (ast.List, ast.Tuple)):
      stack.extend(cur.elts)
    elif isinstance(cur, ast.Dict):
      stack.extend(val for val in cur.values if val is not None)
    elif isinstance(cur, ast.BoolOp):
      stack.extend(cur.values)
    elif isinstance(cur, ast.BinOp):
      stack.append(cur.left)
      stack.append(cur.right)
  return False


def _is_payload_container_node(node: ast.AST) -> bool:
  """True for `payload`, `payload.outputs`, or `payload.outputs.<stage>`."""
  # Deeper field paths (`payload.outputs.<stage>.<field>`) are intentionally
  # excluded so scalar conversions like `string(payload.outputs.prep.count)`
  # work when `secret_keys` is set; runtime recursive `redact_payload` handles
  # nested dicts inside stage outputs.
  if _is_payload_node(node) or is_payload_outputs_node(node):
    return True
  if isinstance(node, (ast.Attribute, ast.Subscript)):
    return is_payload_outputs_node(node.value)
  if (
      isinstance(node, ast.Call)
      and isinstance(node.func, ast.Attribute)
      and node.func.attr == "get"
      and is_payload_outputs_node(node.func.value)
  ):
    return True
  return False


def extract_payload_key_refs(tree: Optional[ast.Expression]) -> list[str]:
  """Extracts payload key names accessed at any depth (excluding stage names)."""
  root_refs = _extract_dict_key_refs(
      tree,
      _is_payload_node,
      include_optional=True,
      exclude_keys=(STAGE_OUTPUTS_KEY,),
  )
  nested_refs = _extract_dict_key_refs(
      tree,
      lambda node: (
          _is_rooted_on_payload(node)
          and not _is_payload_node(node)
          and not is_payload_outputs_node(node)
      ),
      include_optional=True,
  )
  refs = list(root_refs)
  for key in nested_refs:
    if key not in refs:
      refs.append(key)
  return refs


def _is_direct_payload_chain(node: ast.AST) -> bool:
  """True when `node` is a direct attribute/subscript/`.get()` chain on `payload`."""
  cur = node
  while True:
    if _is_payload_node(cur):
      return True
    if isinstance(cur, (ast.Attribute, ast.Subscript)):
      cur = cur.value
    elif (
        isinstance(cur, ast.Call)
        and isinstance(cur.func, ast.Attribute)
        and cur.func.attr == "get"
    ):
      if len(cur.args) >= 2 and _contains_payload_container(cur.args[1]):
        return False
      cur = cur.func.value
    else:
      return False


def _contains_payload_container(node: ast.AST) -> bool:
  """True when `node` evaluates to or wraps a payload container node."""
  stack: list[ast.AST] = [node]
  while stack:
    cur = stack.pop()
    if _is_payload_container_node(cur):
      return True
    if isinstance(cur, ast.IfExp):
      stack.append(cur.body)
      stack.append(cur.orelse)
    elif isinstance(cur, (ast.List, ast.Tuple)):
      stack.extend(cur.elts)
    elif isinstance(cur, ast.Dict):
      stack.extend(k for k in cur.keys if k is not None)
      stack.extend(v for v in cur.values if v is not None)
    elif isinstance(cur, ast.BoolOp):
      stack.extend(cur.values)
    elif isinstance(cur, ast.BinOp):
      stack.append(cur.left)
      stack.append(cur.right)
    elif isinstance(cur, (ast.Subscript, ast.Attribute)):
      if not _is_direct_payload_chain(cur.value):
        stack.append(cur.value)
    elif (
        isinstance(cur, ast.Call)
        and isinstance(cur.func, ast.Attribute)
        and cur.func.attr == "get"
    ):
      if len(cur.args) >= 2:
        stack.append(cur.args[1])
      if not _is_direct_payload_chain(cur.func.value):
        stack.append(cur.func.value)
  return False


def has_opaque_payload_access(tree: Optional[ast.Expression]) -> bool:
  """True when `tree` uses dynamic payload key access or container str()."""
  if tree is None:
    return False
  if _contains_payload_container(tree.body):
    return True
  for node in ast.walk(tree):
    if (
        isinstance(node, (ast.Attribute, ast.Subscript))
        and not _is_direct_payload_chain(node.value)
        and _contains_payload_container(node.value)
    ):
      return True
    if isinstance(node, ast.Subscript) and _is_rooted_on_payload(node.value):
      sl = node.slice
      if isinstance(sl, ast.Constant) and isinstance(sl.value, (str, int)):
        continue
      if (
          isinstance(sl, ast.UnaryOp)
          and isinstance(sl.op, ast.USub)
          and isinstance(sl.operand, ast.Constant)
          and isinstance(sl.operand.value, int)
          and not isinstance(sl.operand.value, bool)
      ):
        continue
      return True
    if (
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.args
        and not (
            isinstance(node.args[0], ast.Constant)
            and isinstance(node.args[0].value, str)
        )
        and (
            (
                node.func.attr in ("get", "has")
                and _is_rooted_on_payload(node.func.value)
            )
            or (
                node.func.attr == "contains"
                and _contains_payload_container(node.func.value)
            )
        )
    ):
      return True
    if isinstance(node, ast.Compare):
      prev: ast.AST = node.left
      for op, comp in zip(node.ops, node.comparators):
        if isinstance(op, (ast.In, ast.NotIn)) and _contains_payload_container(
            comp
        ):
          lhs = prev
          while isinstance(lhs, ast.UnaryOp) and isinstance(lhs.op, ast.Invert):
            lhs = lhs.operand
          if not (isinstance(lhs, ast.Constant) and isinstance(lhs.value, str)):
            return True
        prev = comp
    if (
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id in ("string", "str")
        and len(node.args) == 1
        and _contains_payload_container(node.args[0])
    ):
      return True
  return False


_MAX_SEQUENCE_REPEAT = 10_000
_MAX_RESULT_CHARS = 100_000


def _cap_result(value: Any) -> Any:
  """Rejects oversized str/bytes/list results to bound expression memory."""
  if isinstance(value, (str, bytes, list, tuple)):
    if len(value) > _MAX_RESULT_CHARS:
      raise ValueError(
          f"Expression result exceeds maximum length ({_MAX_RESULT_CHARS})."
      )
  return value


def _cel_str(value: Any) -> str:
  """Converts a primitive or container to its CEL string form."""
  if isinstance(value, bool):
    return "true" if value else "false"
  if isinstance(value, (dict, list, tuple)):
    try:
      return json.dumps(
          value,
          ensure_ascii=False,
          separators=(",", ":"),
          sort_keys=True,
          default=str,
      )
    except (TypeError, ValueError):
      return str(value)
  return str(value)


def format_cel_string(value: Any) -> str:
  """Formats `value` identically to the CEL `string(...)` built-in."""
  return "" if value is None else _cap_result(_cel_str(value))


_BINOP_SYMBOLS = (
    (ast.Add, "+"),
    (ast.Sub, "-"),
    (ast.Mult, "*"),
    (ast.Div, "/"),
    (ast.Mod, "%"),
)

_CMPOP_SYMBOLS = (
    (ast.Eq, "=="),
    (ast.NotEq, "!="),
    (ast.Lt, "<"),
    (ast.LtE, "<="),
    (ast.Gt, ">"),
    (ast.GtE, ">="),
    (ast.In, "in"),
    (ast.NotIn, "not in"),
)

_ATOMIC_AST_NODES = (
    ast.Constant,
    ast.Name,
    ast.Attribute,
    ast.Subscript,
    ast.Call,
    ast.List,
    ast.Tuple,
    ast.Set,
    ast.Dict,
)


def _lookup_op_symbol(
    op: ast.AST, table: tuple[tuple[type[ast.AST], str], ...]
) -> str:
  """Returns the CEL operator string for `op`, raising ValueError if unknown."""
  for op_cls, sym in table:
    if isinstance(op, op_cls):
      return sym
  raise ValueError(f"Unsupported CEL operator: {type(op).__name__}")


def _is_negative_number(val: Any) -> bool:
  """Returns True for negative ints/floats (including `-0.0`), False for bool."""
  if isinstance(val, bool) or not isinstance(val, (int, float)):
    return False
  return val < 0 or (isinstance(val, float) and math.copysign(1.0, val) < 0)


def _is_atomic_for_unparse(node: ast.AST) -> bool:
  """Returns True if `node` can appear unparenthesized in unary/attr context."""
  if isinstance(node, ast.Constant):
    return not _is_negative_number(node.value)
  return isinstance(node, _ATOMIC_AST_NODES)


def _emits_self_parenthesized(node: ast.AST) -> bool:
  """Returns True if `_emit(node, top_level=False)` already wraps in `(...)`."""
  if isinstance(node, ast.Constant):
    return _is_negative_number(node.value)
  return isinstance(node, (ast.BoolOp, ast.BinOp, ast.Compare, ast.IfExp))


def unparse_cel(node: ast.AST) -> str:
  """Serializes a validated CEL-lite AST back to canonical CEL-lite source.

  Unlike `ast.unparse`, emits CEL operators (`&&`, `||`, `!`, `a ? b : c`,
  `true`, `false`, `null`) rather than Python syntax (`and`, `or`, `~`,
  `True`, `False`, `None`), parenthesizes `IfExp` for `_rewrite_cel_ternary`,
  avoids double-parenthesization, and flattens associative `&&`/`||`/`+` chains
  to stay well within `_MAX_AST_DEPTH`.

  Args:
    node: An `ast.Expression` or expression body node parsed by
      `parse_expression`.

  Returns:
    Valid CEL-lite source string that round-trips through `parse_expression`.

  Raises:
    ValueError: If `node` contains an AST construct outside CEL-lite.
  """

  def _emit(sub: ast.AST, *, top_level: bool = False) -> str:
    if isinstance(sub, ast.Expression):
      return _emit(sub.body, top_level=True)
    if isinstance(sub, ast.Constant):
      val = sub.value
      if isinstance(val, bool):
        return "true" if val else "false"
      if val is None:
        return "null"
      if isinstance(val, float) and not math.isfinite(val):
        raise ValueError(
            f"Non-finite float constant is not supported in CEL: {val!r}"
        )
      if isinstance(val, (int, float)):
        return f"({val!r})" if _is_negative_number(val) else repr(val)
      if isinstance(val, str):
        return repr(val)
      raise ValueError(f"Unsupported CEL constant: {val!r}")
    if isinstance(sub, ast.Name):
      if sub.id == "True":
        return "true"
      if sub.id == "False":
        return "false"
      if sub.id == "None":
        return "null"
      return sub.id
    if isinstance(sub, ast.Attribute):
      base_str = _emit(sub.value)
      is_pos_num = (
          isinstance(sub.value, ast.Constant)
          and isinstance(sub.value.value, (int, float))
          and not isinstance(sub.value.value, bool)
          and not _is_negative_number(sub.value.value)
      )
      if is_pos_num or (
          not _is_atomic_for_unparse(sub.value)
          and not _emits_self_parenthesized(sub.value)
      ):
        base_str = f"({base_str})"
      return f"{base_str}.{sub.attr}"
    if isinstance(sub, ast.Subscript):
      base_str = _emit(sub.value)
      if not _is_atomic_for_unparse(
          sub.value
      ) and not _emits_self_parenthesized(sub.value):
        base_str = f"({base_str})"
      return f"{base_str}[{_emit(sub.slice)}]"
    if isinstance(sub, ast.IfExp):
      return f"({_emit(sub.test)} ? {_emit(sub.body)} : {_emit(sub.orelse)})"
    if isinstance(sub, ast.BoolOp):
      op_cls = type(sub.op)
      sym = " && " if op_cls is ast.And else " || "
      if op_cls not in (ast.And, ast.Or):
        raise ValueError(f"Unsupported CEL bool op: {op_cls.__name__}")
      flat: list[ast.AST] = []

      def _collect_bool(n: ast.AST) -> None:
        if isinstance(n, ast.BoolOp) and isinstance(n.op, op_cls):
          for child in n.values:
            _collect_bool(child)
        else:
          flat.append(n)

      _collect_bool(sub)
      parts = [_emit(child) for child in flat]
      joined = sym.join(parts)
      return joined if top_level else f"({joined})"
    if isinstance(sub, ast.UnaryOp):
      inner = _emit(sub.operand)
      needs_wrap = not _is_atomic_for_unparse(
          sub.operand
      ) and not _emits_self_parenthesized(sub.operand)
      wrapped = f"({inner})" if needs_wrap else inner
      if isinstance(sub.op, (ast.Invert, ast.Not)):
        return f"!{wrapped}"
      if isinstance(sub.op, ast.USub):
        return f"-{wrapped}"
      if isinstance(sub.op, ast.UAdd):
        return f"+{wrapped}"
      raise ValueError(f"Unsupported CEL unary op: {type(sub.op).__name__}")
    if isinstance(sub, ast.BinOp):
      if isinstance(sub.op, ast.Add):
        terms: list[ast.AST] = []
        cur: ast.AST = sub
        while isinstance(cur, ast.BinOp) and isinstance(cur.op, ast.Add):
          terms.append(cur.right)
          cur = cur.left
        terms.append(cur)
        terms.reverse()
        joined = " + ".join(_emit(term) for term in terms)
        return joined if top_level else f"({joined})"
      sym = _lookup_op_symbol(sub.op, _BINOP_SYMBOLS)
      joined = f"{_emit(sub.left)} {sym} {_emit(sub.right)}"
      return joined if top_level else f"({joined})"
    if isinstance(sub, ast.Compare):
      left_s = _emit(sub.left)
      # Preserve `(not x) in container` without triggering `SafeCelEvaluator`'s
      # leading-`ast.Invert` membership negation (`!x in container`).
      if (
          isinstance(sub.ops[0], (ast.In, ast.NotIn))
          and isinstance(sub.left, ast.UnaryOp)
          and isinstance(sub.left.op, ast.Not)
      ):
        left_s = f"bool({left_s})"
      chunks = [left_s]
      for op, comp in zip(sub.ops, sub.comparators):
        sym = _lookup_op_symbol(op, _CMPOP_SYMBOLS)
        chunks.append(f"{sym} {_emit(comp)}")
      joined = " ".join(chunks)
      return joined if top_level else f"({joined})"
    if isinstance(sub, ast.Call):
      if sub.keywords:
        raise ValueError("Keyword arguments are not supported in CEL.")
      fn_s = _emit(sub.func)
      if not _is_atomic_for_unparse(sub.func) and not _emits_self_parenthesized(
          sub.func
      ):
        fn_s = f"({fn_s})"
      args_s = ", ".join(_emit(arg) for arg in sub.args)
      return f"{fn_s}({args_s})"
    if isinstance(sub, ast.List):
      return "[" + ", ".join(_emit(el) for el in sub.elts) + "]"
    if isinstance(sub, ast.Tuple):
      if not sub.elts:
        return "()"
      if len(sub.elts) == 1:
        return f"({_emit(sub.elts[0])},)"
      return "(" + ", ".join(_emit(el) for el in sub.elts) + ")"
    if isinstance(sub, ast.Set):
      if not sub.elts:
        raise ValueError("Empty set literal is not supported in CEL.")
      return "{" + ", ".join(_emit(el) for el in sub.elts) + "}"
    if isinstance(sub, ast.Dict):
      pairs = []
      for k, v in zip(sub.keys, sub.values):
        if k is None:
          raise ValueError("Dictionary unpacking is not supported in CEL.")
        pairs.append(f"{_emit(k)}: {_emit(v)}")
      return "{" + ", ".join(pairs) + "}"
    raise ValueError(f"Unsupported CEL AST node: {type(sub).__name__}")

  return _emit(node, top_level=True)


def _safe_mul(left: Any, right: Any) -> Any:
  """Multiplies values while capping sequence repetition to prevent OOM DoS."""
  _reject_bool_numeric("*", left, right)
  if isinstance(left, (str, bytes, list, tuple)) and isinstance(right, int):
    if len(left) * max(right, 0) > _MAX_SEQUENCE_REPEAT:
      raise ValueError(
          "Sequence multiplication exceeds maximum length"
          f" ({_MAX_SEQUENCE_REPEAT})."
      )
  elif isinstance(right, (str, bytes, list, tuple)) and isinstance(left, int):
    if len(right) * max(left, 0) > _MAX_SEQUENCE_REPEAT:
      raise ValueError(
          "Sequence multiplication exceeds maximum length"
          f" ({_MAX_SEQUENCE_REPEAT})."
      )
  return _cap_result(operator.mul(left, right))


def _reject_bool_numeric(op_sym: str, left: Any, right: Any) -> None:
  """Rejects Python's `bool`-is-`int` coercion in arithmetic ops."""
  if isinstance(left, bool) or isinstance(right, bool):
    raise TypeError(
        f"Operator '{op_sym}' does not support bool operands, got"
        f" {type(left).__name__} and {type(right).__name__}."
    )


def _safe_unary_num(op_sym: str, op_fn: Any) -> Any:
  """Builds a unary numeric operator rejecting `bool`-as-`int` coercion."""

  def _apply(val: Any) -> Any:
    if isinstance(val, bool):
      raise TypeError(
          f"Unary operator '{op_sym}' does not support bool operand."
      )
    return op_fn(val)

  return _apply


def _safe_add(left: Any, right: Any) -> Any:
  """Adds two values, coercing numeric/boolean primitives onto a str."""
  if isinstance(left, str) and isinstance(right, (int, float, bool)):
    right = _cel_str(right)
  elif isinstance(right, str) and isinstance(left, (int, float, bool)):
    left = _cel_str(left)
  else:
    _reject_bool_numeric("+", left, right)
  if isinstance(left, (str, bytes, list, tuple)) and isinstance(
      right, (str, bytes, list, tuple)
  ):
    if len(left) + len(right) > _MAX_RESULT_CHARS:
      raise ValueError(
          f"Expression result exceeds maximum length ({_MAX_RESULT_CHARS})."
      )
  return _cap_result(operator.add(left, right))


def _safe_sub(left: Any, right: Any) -> Any:
  """Subtracts two numeric values without `bool`-as-`int` coercion."""
  _reject_bool_numeric("-", left, right)
  return operator.sub(left, right)


def _safe_div(left: Any, right: Any) -> Any:
  """Divides two numeric values without `bool`-as-`int` coercion."""
  _reject_bool_numeric("/", left, right)
  return operator.truediv(left, right)


def _safe_eq(left: Any, right: Any) -> bool:
  """Checks equality without treating Python `bool` as equal to `int`/`float`."""
  if isinstance(left, bool) != isinstance(right, bool):
    return False
  return bool(operator.eq(left, right))


def _safe_ne(left: Any, right: Any) -> bool:
  """Checks inequality without treating Python `bool` as equal to `int`/`float`."""
  return not _safe_eq(left, right)


def _safe_ord_cmp(op_sym: str, op_fn: Any) -> Any:
  """Builds an ordering comparator that rejects mixed `bool`/number pairs."""

  def _cmp(a: Any, b: Any) -> bool:
    if a is None or b is None:
      return False
    if isinstance(a, bool) != isinstance(b, bool):
      raise TypeError(
          f"Operator '{op_sym}' cannot compare {type(a).__name__} and"
          f" {type(b).__name__}."
      )
    return bool(op_fn(a, b))

  return _cmp


def _safe_replace(obj: str, args: list[Any]) -> str:
  """Calls `str.replace` after pre-checking the result length cap."""
  if (
      len(args) in (2, 3)
      and isinstance(args[0], str)
      and isinstance(args[1], str)
  ):
    old, new = args[0], args[1]
    if len(new) > len(old):
      occurrences = len(obj) + 1 if not old else obj.count(old)
      if (
          len(args) == 3
          and isinstance(args[2], int)
          and not isinstance(args[2], bool)
          and args[2] >= 0
      ):
        occurrences = min(occurrences, args[2])
      if len(obj) + occurrences * (len(new) - len(old)) > _MAX_RESULT_CHARS:
        raise ValueError(
            f"Expression result exceeds maximum length ({_MAX_RESULT_CHARS})."
        )
  return _cap_result(obj.replace(*args))


def _safe_mod(left: Any, right: Any) -> Any:
  """Numeric modulo only; printf-style `str % x` can allocate huge padding."""
  if (
      isinstance(left, bool)
      or isinstance(right, bool)
      or not isinstance(left, (int, float))
      or not isinstance(right, (int, float))
  ):
    raise TypeError(
        "Operator '%' is only supported between numbers, got"
        f" {type(left).__name__} and {type(right).__name__}."
    )
  return operator.mod(left, right)


def find_output_locations(payload_dict: dict[str, Any], key: str) -> list[str]:
  """Returns sorted stage names whose `payload.outputs.<stage>` contains `key`."""
  outputs = payload_dict.get(STAGE_OUTPUTS_KEY)
  if not isinstance(outputs, dict):
    return []
  return sorted(
      str(stage)
      for stage, recorded in outputs.items()
      if isinstance(recorded, dict) and key in recorded
  )


def _suggest_output_location(payload_dict: dict[str, Any], key: str) -> str:
  """Suggests `payload.outputs.<stage>.<key>` when `key` lives under `outputs`."""
  matches = find_output_locations(payload_dict, key)
  if not matches:
    return ""
  refs = ", ".join(f"payload.outputs.{stage}.{key}" for stage in matches)
  return (
      f"; found in {refs} (use payload.outputs.<stage>.{key} to read stage"
      " outputs)"
  )


def _template_string_node_ids(node: ast.AST) -> frozenset[int]:
  """Returns `id()`s of top-level `string(...)` calls in a template AST."""
  ids: list[int] = []
  stack: list[ast.AST] = [node]
  while stack:
    cur = stack.pop()
    if isinstance(cur, ast.BinOp) and isinstance(cur.op, ast.Add):
      stack.append(cur.left)
      stack.append(cur.right)
    elif isinstance(cur, ast.Constant) and isinstance(cur.value, str):
      continue
    elif (
        isinstance(cur, ast.Call)
        and isinstance(cur.func, ast.Name)
        and cur.func.id == "string"
        and len(cur.args) == 1
        and not cur.keywords
    ):
      ids.append(id(cur))
    else:
      return frozenset()
  return frozenset(ids)


class SafeCelEvaluator:
  """A safe, lightweight CEL-like expression evaluator using Python AST.

  Supports boolean logic (&&, ||, !), comparisons, arithmetic, field access,
  string methods, and built-in size(), has(), string()/str(), int(),
  double()/float(), and bool() functions.
  """

  # pylint: disable=g-long-ternary
  OPERATOR_MAP = {
      ast.Add: _safe_add,
      ast.Sub: _safe_sub,
      ast.Mult: _safe_mul,
      ast.Div: _safe_div,
      ast.Mod: _safe_mod,
      ast.Eq: _safe_eq,
      ast.NotEq: _safe_ne,
      ast.Lt: _safe_ord_cmp("<", operator.lt),
      ast.LtE: _safe_ord_cmp("<=", operator.le),
      ast.Gt: _safe_ord_cmp(">", operator.gt),
      ast.GtE: _safe_ord_cmp(">=", operator.ge),
      ast.In: lambda a, b: a in b if b is not None else False,
      ast.NotIn: lambda a, b: a not in b if b is not None else True,
  }
  # pylint: enable=g-long-ternary

  UNARY_OP_MAP = {
      ast.Not: operator.not_,
      ast.Invert: operator.not_,
      ast.USub: _safe_unary_num("-", operator.neg),
      ast.UAdd: _safe_unary_num("+", operator.pos),
  }

  def __init__(
      self,
      context: dict[str, Any],
      *,
      strict: bool = False,
      stage_statuses: Optional[Mapping[str, str]] = None,
  ):
    self.context = context
    self.strict = strict
    self._stage_statuses: dict[str, str] = (
        dict(stage_statuses) if stage_statuses else {}
    )
    self._template_string_ids: frozenset[int] = frozenset()
    self._failed_template_subexpr: Optional[str] = None

  def evaluate(self, expr: str) -> Any:
    """Evaluates a CEL-like string expression against context dictionary."""
    self._template_string_ids = frozenset()
    self._failed_template_subexpr = None
    try:
      if not isinstance(expr, str):
        # We need this check because Mock might mimic strip() but fail later
        raise TypeError(f"Expected string, got {type(expr).__name__}")
      tree = parse_expression(expr)
      if tree is None:
        return ""
      self._template_string_ids = _template_string_node_ids(tree.body)
      return self._eval(tree.body)
    except MissingFieldError as e:
      # Lead with the key so it survives `status`'s 140-char summary; for
      # desugared `*_template` chains, report only the failing `${...}` hole.
      display_expr = self._failed_template_subexpr or expr
      raise MissingFieldError(f"{e} (in expression '{display_expr}')") from e
    except Exception as e:
      display_expr = self._failed_template_subexpr or expr
      raise EngineError(
          f"Failed to evaluate expression '{display_expr}': {e}"
      ) from e

  def evaluate_node(self, node: ast.AST) -> Any:
    """Evaluates a pre-parsed AST node against this evaluator's context."""
    return self._eval(node)

  def _eval_has(self, node: ast.AST) -> bool:
    """Evaluates whether a field, attribute, or key exists and is non-null."""
    if isinstance(node, ast.Attribute):
      if node.attr.startswith("_"):
        return False
      try:
        base = self._eval(node.value)
        if base is None:
          return False
        if isinstance(base, dict):
          return node.attr in base and base[node.attr] is not None
        return hasattr(base, node.attr) and getattr(base, node.attr) is not None
      except (
          AttributeError,
          KeyError,
          IndexError,
          TypeError,
          NameError,
          ValueError,
          EngineError,
      ):
        return False
    elif isinstance(node, ast.Subscript):
      try:
        base = self._eval(node.value)
        if base is None:
          return False
        slice_val = self._eval(node.slice)
        if isinstance(slice_val, str) and slice_val.startswith("_"):
          return False
        if isinstance(base, dict):
          return slice_val in base and base[slice_val] is not None
        if isinstance(base, (list, tuple)):
          if isinstance(slice_val, int) and not isinstance(slice_val, bool):
            return 0 <= slice_val < len(base) and base[slice_val] is not None
          return False
        return False
      except (
          AttributeError,
          KeyError,
          IndexError,
          TypeError,
          NameError,
          ValueError,
          EngineError,
      ):
        return False
    elif isinstance(node, ast.Name):
      name = node.id
      if name in self.context and self.context[name] is not None:
        return True
      return False
    return False

  @staticmethod
  def _require_arity(
      name: str, count: int, expected: int, *, is_method: bool = False
  ) -> None:
    """Raises TypeError if a built-in/method call has the wrong arity."""
    if count == expected:
      return
    kind = " method" if is_method else ""
    if expected == 0:
      raise TypeError(f"{name}(){kind} takes 0 arguments ({count} given)")
    if expected == 1:
      raise TypeError(
          f"{name}(){kind} takes exactly 1 argument ({count} given)"
      )
    raise TypeError(
        f"{name}(){kind} takes exactly {expected} arguments ({count} given)"
    )

  def _eval_constant(self, node: ast.Constant) -> Any:
    return node.value

  def _eval_name(self, node: ast.Name) -> Any:
    """Resolves a CEL identifier (`true`, `false`, `null`, or context key)."""
    name = node.id
    if name == "true":
      return True
    if name == "false":
      return False
    if name in ("null", "None"):
      return None
    if name in self.context:
      return self.context[name]
    raise NameError(
        f"Name '{name}' is not defined in context. Did you forget inner"
        " quotes for a literal string (e.g. \"'...'\" or '\"...\"')?"
    )

  def _eval_attribute(self, node: ast.Attribute) -> Any:
    """Evaluates attribute/dict-key selection with strict-mode checks."""
    value = self._eval(node.value)
    attr = node.attr
    if attr.startswith("_"):
      raise TypeError(f"Access to private attribute '{attr}' is blocked.")

    # Prioritize dictionary key lookups to avoid shadowing built-in dict
    # attributes (e.g. keys, values, items)
    if isinstance(value, dict):
      if self.strict and attr not in value:
        out_hint = (
            _suggest_output_location(value, attr)
            if value is self.context.get("payload")
            else ""
        )
        hint = out_hint or _suggest_key(attr, value)
        raise MissingFieldError(
            f"no such key '{attr}'{hint}"
            " (strict_expressions is on; guard optional keys with has(...))"
        )
      return value.get(attr)

    if self.strict and value is None:
      raise MissingFieldError(
          f"cannot select '{attr}' from null (strict_expressions is on;"
          " guard optional keys with has(...))"
      )
    try:
      resolved = getattr(value, attr)
    except AttributeError:
      if self.strict:
        raise MissingFieldError(
            f"no such field '{attr}' on {type(value).__name__}"
            " (strict_expressions is on; guard optional keys with has(...))"
        ) from None
      return None
    if callable(resolved):
      raise TypeError(
          f"Access to callable attribute '{attr}' outside method call is"
          " blocked."
      )
    return resolved

  def _eval_subscript(self, node: ast.Subscript) -> Any:
    """Evaluates subscript indexing with private-key and strict-mode checks."""
    value = self._eval(node.value)
    slice_val = self._eval(node.slice)
    if isinstance(slice_val, str) and slice_val.startswith("_"):
      raise TypeError(
          f"Access to private subscript key '{slice_val}' is blocked."
      )
    if isinstance(value, (list, tuple)) and isinstance(slice_val, bool):
      raise TypeError("List index must be an integer, not bool.")
    try:
      return value[slice_val]
    except (KeyError, IndexError, TypeError) as e:
      if self.strict:
        hint = ""
        if isinstance(value, dict) and isinstance(slice_val, str):
          out_hint = (
              _suggest_output_location(value, slice_val)
              if value is self.context.get("payload")
              else ""
          )
          hint = out_hint or _suggest_key(slice_val, value)
        raise MissingFieldError(
            f"no such key/index {slice_val!r}{hint} (strict_expressions is"
            " on; guard optional keys with has(...))"
        ) from e
      return None

  def _eval_ifexp(self, node: ast.IfExp) -> Any:
    return (
        self._eval(node.body)
        if self._eval(node.test)
        else self._eval(node.orelse)
    )

  def _eval_binop(self, node: ast.BinOp) -> Any:
    """Evaluates a binary operator, unrolling `ast.Add` chains iteratively."""
    op_type = type(node.op)
    if op_type not in self.OPERATOR_MAP:
      raise TypeError(f"Unsupported binary operator: {op_type.__name__}")
    if op_type is ast.Add:
      terms: list[ast.AST] = []
      cur: ast.AST = node
      while isinstance(cur, ast.BinOp) and isinstance(cur.op, ast.Add):
        terms.append(cur.right)
        cur = cur.left
      acc = self._eval(cur)
      add_op = self.OPERATOR_MAP[ast.Add]
      for term in reversed(terms):
        acc = add_op(acc, self._eval(term))
      return acc
    left = self._eval(node.left)
    right = self._eval(node.right)
    return self.OPERATOR_MAP[op_type](left, right)

  def _eval_unaryop(self, node: ast.UnaryOp) -> Any:
    operand = self._eval(node.operand)
    op_type = type(node.op)
    if op_type in self.UNARY_OP_MAP:
      return self.UNARY_OP_MAP[op_type](operand)
    raise TypeError(f"Unsupported unary operator: {op_type.__name__}")

  def _eval_boolop(self, node: ast.BoolOp) -> Any:
    """Evaluates short-circuiting boolean `and` / `or` operators."""
    op_type = type(node.op)
    if op_type == ast.And:
      for val in node.values:
        if not self._eval(val):
          return False
      return True
    if op_type == ast.Or:
      for val in node.values:
        if self._eval(val):
          return True
      return False
    raise TypeError(f"Unsupported boolean operator: {op_type.__name__}")

  def _eval_compare(self, node: ast.Compare) -> Any:
    """Evaluates chained comparisons and negated `in`/`not in` checks."""
    negate_membership = False
    left_node = node.left
    if isinstance(node.ops[0], (ast.In, ast.NotIn)):
      while isinstance(left_node, ast.UnaryOp) and isinstance(
          left_node.op, ast.Invert
      ):
        negate_membership = not negate_membership
        left_node = left_node.operand
    left = self._eval(left_node)
    res = True
    current_left = left
    for op, comparator in zip(node.ops, node.comparators):
      right = self._eval(comparator)
      op_type = type(op)
      if op_type not in self.OPERATOR_MAP:
        raise TypeError(f"Unsupported comparison operator: {op_type.__name__}")
      comparison_result = self.OPERATOR_MAP[op_type](current_left, right)
      res = res and comparison_result
      if not res:
        break
      current_left = right
    return (not res) if negate_membership else res

  def _eval_call_builtin(self, node: ast.Call, func_name: str) -> Any:
    """Evaluates an allowlisted direct built-in function call."""
    if func_name in ("size", "len"):
      self._require_arity(func_name, len(node.args), 1)
      obj = self._eval(node.args[0])
      if obj is None:
        return 0
      if hasattr(obj, "__len__"):
        return len(obj)
      raise TypeError(f"Object of type '{type(obj).__name__}' has no len()")

    if func_name == "has":
      self._require_arity(func_name, len(node.args), 1)
      return self._eval_has(node.args[0])

    if func_name in ("string", "str"):
      self._require_arity(func_name, len(node.args), 1)
      try:
        val = self._eval(node.args[0])
        return "" if val is None else _cap_result(_cel_str(val))
      except Exception:
        if (
            id(node) in self._template_string_ids
            and self._failed_template_subexpr is None
        ):
          try:
            self._failed_template_subexpr = unparse_cel(node.args[0])
          except ValueError:
            self._failed_template_subexpr = ast.unparse(node.args[0])
        raise

    if func_name == "int":
      self._require_arity(func_name, len(node.args), 1)
      val = self._eval(node.args[0])
      return 0 if val is None else int(val)

    if func_name in ("double", "float"):
      self._require_arity(func_name, len(node.args), 1)
      val = self._eval(node.args[0])
      return 0.0 if val is None else float(val)

    if func_name == "bool":
      self._require_arity(func_name, len(node.args), 1)
      return bool(self._eval(node.args[0]))

    if func_name in _STAGE_STATUS_FUNCTIONS:
      if len(node.args) != 1 or not (
          isinstance(node.args[0], ast.Constant)
          and isinstance(node.args[0].value, str)
      ):
        raise TypeError(f"{func_name}() requires a literal stage name string.")
      target_stage = node.args[0].value
      raw_status = str(
          self._stage_statuses.get(target_stage, "PENDING") or "PENDING"
      ).upper()
      if func_name == "stage_status":
        return raw_status
      if func_name == "succeeded":
        return raw_status == "COMPLETED"
      if func_name == "skipped":
        return raw_status == "SKIPPED"
      return raw_status == "FAILED"

    raise TypeError(f"Direct function call '{func_name}()' is not supported.")

  def _eval_call_method(self, node: ast.Call, func_attr: ast.Attribute) -> Any:
    """Evaluates an allowlisted method call on a CEL value."""
    method_name = func_attr.attr
    if method_name.startswith("_"):
      raise TypeError(f"Access to private method '{method_name}' is blocked.")
    obj = self._eval(func_attr.value)
    args = [self._eval(arg) for arg in node.args]

    if method_name == "size":
      self._require_arity(method_name, len(args), 0, is_method=True)
      if obj is None:
        return 0
      if hasattr(obj, "__len__"):
        return len(obj)
      raise TypeError(f"Object of type '{type(obj).__name__}' has no size()")

    if method_name == "has":
      self._require_arity(method_name, len(args), 1, is_method=True)
      if obj is None:
        return False
      attr_name = str(args[0])
      if attr_name.startswith("_"):
        return False
      if isinstance(obj, dict):
        return args[0] in obj and obj[args[0]] is not None
      return hasattr(obj, attr_name) and getattr(obj, attr_name) is not None

    if method_name == "get":
      if len(args) not in (1, 2):
        raise TypeError(
            f"get() method takes 1 or 2 arguments ({len(args)} given)"
        )
      default_val = args[1] if len(args) == 2 else None
      if obj is None:
        return default_val
      if isinstance(obj, dict):
        key_arg = args[0]
        if isinstance(key_arg, str) and key_arg.startswith("_"):
          raise TypeError(f"Access to private key '{key_arg}' is blocked.")
        return obj.get(key_arg, default_val)
      raise TypeError(
          "Method 'get' call not allowed or not supported on"
          f" {type(obj).__name__}"
      )

    unary_methods = (
        "contains",
        "startsWith",
        "endsWith",
        "startswith",
        "endswith",
    )
    if method_name in unary_methods:
      self._require_arity(method_name, len(args), 1, is_method=True)
      if obj is None:
        return False

    if obj is None:
      raise TypeError(
          f"Method '{method_name}' call not allowed or not supported on"
          " NoneType"
      )

    if method_name == "contains":
      if isinstance(obj, (str, list, tuple, dict, set)):
        return args[0] in obj
      raise TypeError(
          f"Method 'contains' not supported on {type(obj).__name__}"
      )

    if isinstance(obj, str):
      if method_name in ("startsWith", "startswith"):
        return obj.startswith(args[0])
      if method_name in ("endsWith", "endswith"):
        return obj.endswith(args[0])
      if hasattr(obj, method_name):
        method = getattr(obj, method_name)
        if method_name == "replace":
          return _safe_replace(obj, args)
        if method_name in ("split", "strip", "lower", "upper"):
          return _cap_result(method(*args))

    raise TypeError(
        f"Method '{method_name}' call not allowed or not supported on"
        f" {type(obj).__name__}"
    )

  def _eval_call(self, node: ast.Call) -> Any:
    """Dispatches a direct built-in or method call AST node."""
    if node.keywords:
      raise TypeError("Keyword arguments are not supported in CEL expressions")
    if isinstance(node.func, ast.Name):
      return self._eval_call_builtin(node, node.func.id)
    if isinstance(node.func, ast.Attribute):
      return self._eval_call_method(node, node.func)
    raise TypeError("Direct function calls are not supported.")

  def _eval_list(self, node: ast.List) -> list[Any]:
    return [self._eval(elt) for elt in node.elts]

  def _eval_tuple(self, node: ast.Tuple) -> tuple[Any, ...]:
    return tuple(self._eval(elt) for elt in node.elts)

  def _eval_dict(self, node: ast.Dict) -> dict[Any, Any]:
    res_dict = {}
    for k, v in zip(node.keys, node.values):
      if k is not None:
        res_dict[self._eval(k)] = self._eval(v)
    return res_dict

  def _eval_set(self, node: ast.Set) -> set[Any]:
    return {self._eval(elt) for elt in node.elts}

  _EVAL_HANDLERS: Mapping[type[ast.AST], Callable[..., Any]] = (
      types.MappingProxyType({
          ast.Constant: _eval_constant,
          ast.Name: _eval_name,
          ast.Attribute: _eval_attribute,
          ast.Subscript: _eval_subscript,
          ast.IfExp: _eval_ifexp,
          ast.BinOp: _eval_binop,
          ast.UnaryOp: _eval_unaryop,
          ast.BoolOp: _eval_boolop,
          ast.Compare: _eval_compare,
          ast.Call: _eval_call,
          ast.List: _eval_list,
          ast.Tuple: _eval_tuple,
          ast.Dict: _eval_dict,
          ast.Set: _eval_set,
      })
  )

  def _eval(self, node: ast.AST) -> Any:
    """Evaluates an AST node recursively."""
    handler = self._EVAL_HANDLERS.get(type(node))
    if handler is None:
      raise TypeError(f"Unsupported AST node type: {type(node).__name__}")
    return handler(self, node)


_WIN_SAFE_CLI_RE = re.compile(r"^[A-Za-z0-9_+=:./\\-]+$")
_WIN_UNSAFE_QUOTED_RE = re.compile('["\u201c\u201d\u201e\u201f$`%!\r\n\x00]+')


def is_windows_shell() -> bool:
  """Returns True when CLI hints should use Windows shell syntax."""
  return os.name == "nt"


def quote_cli_arg(value: str) -> str:
  """Shell-quotes a standalone CLI argument across POSIX and Windows shells."""
  if value == "<log_id>":
    return value
  if not is_windows_shell():
    return shlex.quote(value)
  clean = _WIN_UNSAFE_QUOTED_RE.sub(" ", value)
  if clean and _WIN_SAFE_CLI_RE.fullmatch(clean):
    return clean
  trailing = len(clean) - len(clean.rstrip("\\"))
  return '"' + clean + ("\\" * trailing) + '"'


def format_cli_flag(flag: str, value: str) -> str:
  """Formats `--flag=value` safely across POSIX and Windows shells."""
  if not is_windows_shell():
    return f"{flag}={quote_cli_arg(value)}"
  return (
      f"{flag}={value}"
      if value == "<log_id>"
      else quote_cli_arg(f"{flag}={value}")
  )


def evaluate_cel(
    cel_expr: str,
    payload_dict: dict[str, Any],
    *,
    strict: bool = False,
    stage_statuses: Optional[Mapping[str, str]] = None,
) -> Any:
  """Evaluates a CEL expression against the payload dict safely.

  Args:
    cel_expr: The expression to evaluate.
    payload_dict: The payload exposed as `payload`.
    strict: When true, selecting an absent key raises `MissingFieldError`
      instead of yielding null (see `Lightflow.strict_expressions`).
    stage_statuses: Optional mapping of transitive ancestor stage names to
      canonical status names (`COMPLETED`, `SKIPPED`, `FAILED`, `PENDING`),
      stored outside the variable context for `stage_status()` / `succeeded()` /
      `skipped()` / `failed()`.

  Returns:
    The evaluated value.
  """
  context = {
      "payload": payload_dict,
      "true": True,
      "false": False,
      "null": None,
  }
  evaluator = SafeCelEvaluator(
      context, strict=strict, stage_statuses=stage_statuses
  )
  return evaluator.evaluate(cel_expr)
