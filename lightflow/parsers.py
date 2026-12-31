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

"""Textproto, YAML fallback, and JSON Schema parsers for Lightflow OSS."""

from __future__ import annotations

import itertools
import json
import math
import re
from typing import Any, Iterator, Optional


_PROTO_VALUE_KEYS = frozenset({
    "number_value",
    "string_value",
    "bool_value",
    "null_value",
    "struct_value",
    "list_value",
})


def _is_proto_value_dict(val: Any) -> bool:
  """Returns True when `val` matches a protobuf `Value` wrapper dict."""
  return (
      isinstance(val, dict)
      and len(val) == 1
      and next(iter(val)) in _PROTO_VALUE_KEYS
  )


def _is_proto_field_entry(entry: Any) -> bool:
  """Returns True when `entry` matches a textproto `fields` entry dict."""
  return (
      isinstance(entry, dict)
      and set(entry.keys()) == {"key", "value"}
      and _is_proto_value_dict(entry["value"])
  )


def _unwrap_proto_struct_fields(raw: Any) -> Any:
  """Converts protobuf-style Struct `{fields: {key: ..., value: ...}}` to dict."""
  if not isinstance(raw, dict):
    return raw
  if "fields" in raw and len(raw) == 1:
    fields_val = raw["fields"]
    if (
        isinstance(fields_val, list)
        and fields_val
        and all(_is_proto_field_entry(entry) for entry in fields_val)
    ):
      return {
          str(entry["key"]): _unwrap_proto_value(entry["value"])
          for entry in fields_val
      }
    if isinstance(fields_val, dict):
      if _is_proto_field_entry(fields_val):
        return {
            str(fields_val["key"]): _unwrap_proto_value(fields_val["value"])
        }
      if fields_val and all(
          _is_proto_value_dict(v) for v in fields_val.values()
      ):
        return {str(k): _unwrap_proto_value(v) for k, v in fields_val.items()}
  return {k: _unwrap_proto_struct_fields(v) for k, v in raw.items()}


def _unwrap_proto_value(val: Any) -> Any:
  """Extracts scalar/list/struct values from Protobuf Value representations."""
  if not isinstance(val, dict):
    return val
  if "number_value" in val:
    num = val["number_value"]
    if isinstance(num, float) and num.is_integer():
      return int(num)
    return num
  if "string_value" in val:
    return str(val["string_value"])
  if "bool_value" in val:
    return bool(val["bool_value"])
  if "null_value" in val:
    return None
  if "struct_value" in val:
    return _unwrap_proto_struct_fields(val["struct_value"])
  if "list_value" in val:
    lv = val["list_value"]
    if isinstance(lv, dict) and "values" in lv:
      vals = lv["values"]
      if not isinstance(vals, list):
        vals = [vals]
      return [_unwrap_proto_value(x) for x in vals]
    if isinstance(lv, dict) and not lv:
      return []
  return _unwrap_proto_struct_fields(val)


def _is_proto_list_value_dict(val: Any) -> bool:
  """Returns True when `val` matches a textproto `ListValue` wrapper dict."""
  if not isinstance(val, dict):
    return False
  if not val:
    return True
  if set(val.keys()) != {"values"}:
    return False
  vals = val["values"]
  if isinstance(vals, list):
    return all(_is_proto_value_dict(item) for item in vals)
  return _is_proto_value_dict(vals)


def _is_proto_list_entry(entry: Any) -> bool:
  """Returns True when `entry` is a textproto `map<string, ListValue>` item."""
  return (
      isinstance(entry, dict)
      and set(entry.keys()) == {"key", "value"}
      and isinstance(entry["key"], str)
      and _is_proto_list_value_dict(entry["value"])
  )


def _unwrap_proto_list_value(val: dict[str, Any]) -> list[Any]:
  """Extracts a Python list from a textproto `ListValue` wrapper dict."""
  if not val:
    return []
  vals = val["values"]
  if not isinstance(vals, list):
    vals = [vals]
  return [_unwrap_proto_value(item) for item in vals]


def unwrap_proto_list_map(raw: Any) -> dict[str, Any]:
  """Normalizes `iteration_vars` from YAML/JSON dicts or textproto map entries.

  Disambiguates textproto `iteration_vars { key: "..." value { values { ... } }
  }` (single entry or repeated list) from YAML mappings that legitimately name
  variables `"key"` and `"value"` (`key: [...]`, where `raw["key"]` is a list).

  Args:
    raw: Parsed `iteration_vars` object (dict, list of textproto map entries, or
      None).

  Returns:
    Mapping from variable name to its raw value (list when valid).

  Raises:
    ValueError: If `raw` is neither a mapping nor valid textproto map entries.
  """
  if raw is None:
    return {}
  if isinstance(raw, dict):
    if _is_proto_list_entry(raw):
      return {raw["key"]: _unwrap_proto_list_value(raw["value"])}
    out: dict[str, Any] = {}
    for k, v in raw.items():
      if isinstance(v, dict) and v and _is_proto_list_value_dict(v):
        out[k] = _unwrap_proto_list_value(v)
      else:
        out[k] = v
    return out
  if isinstance(raw, list):
    if not raw:
      return {}
    if all(_is_proto_list_entry(entry) for entry in raw):
      out = {}
      for entry in raw:
        key = entry["key"]
        if key in out:
          raise ValueError(
              f"Duplicate iteration_vars key '{key}' in repeat_until."
          )
        out[key] = _unwrap_proto_list_value(entry["value"])
      return out
  raise ValueError(
      "repeat_until.iteration_vars must be a mapping of variable names to"
      f" lists, got {type(raw).__name__}."
  )


_TOKEN_RE = re.compile(
    r"""
    \s*(?:
      (\#[^\n]*)                        | # 1: Comment
      ("(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*') | # 2: Quoted string
      ([{}:\[\],])                      | # 3: Punctuation
      ([^\s{}:\[\],#"'`]+)                # 4: Identifier / Number
    )
    """,
    re.VERBOSE,
)


def _tokenize_textproto(text: str) -> Iterator[tuple[str, str]]:
  """Yields (kind, token) pairs from a textproto string."""
  pos = 0
  length = len(text)
  while pos < length:
    m = _TOKEN_RE.match(text, pos)
    if not m:
      if text[pos:].strip():
        raise ValueError(f"Unexpected textproto character at pos {pos}")
      break
    pos = m.end()
    comment, quoted, punct, ident = m.groups()
    if comment:
      continue
    if quoted is not None:
      yield ("STRING", _unescape_proto_string(quoted[1:-1]))
    elif punct is not None:
      yield ("PUNCT", punct)
    elif ident is not None:
      yield ("IDENT", ident)


_UNESCAPE_MAP = {
    '"': '"',
    "'": "'",
    "n": "\n",
    "t": "\t",
    "r": "\r",
    "\\": "\\",
}


def _unescape_proto_string(s: str) -> str:
  """Unescapes C/textproto escape sequences in a single pass."""
  return re.sub(
      r'\\(["\'ntr\\])',
      lambda m: _UNESCAPE_MAP.get(m.group(1), m.group(0)),
      s,
  )


_REPEATED_KEYS = frozenset({
    "actions",
    "stages",
    "run_after",
    "secret_keys",
    "context_files",
    "protected_paths",
    "effects",
    "fields",
    "values",
})


def parse_textproto_to_dict(text: str) -> dict[str, Any]:
  """Parses a Lightflow `.textproto` manifest into a nested Python dictionary."""
  tokens = list(_tokenize_textproto(text))
  idx = 0
  n = len(tokens)

  def parse_scalar(kind: str, val: str) -> Any:
    nonlocal idx
    if kind == "STRING":
      parts = [val]
      while idx < n and tokens[idx][0] == "STRING":
        parts.append(tokens[idx][1])
        idx += 1
      return "".join(parts)
    if val in ("true", "True"):
      return True
    if val in ("false", "False"):
      return False
    if val in ("null", "None"):
      return None
    try:
      if "." in val or "e" in val.lower():
        return float(val)
      return int(val)
    except ValueError:
      return val

  def parse_block(stop_punct: Optional[str] = None) -> dict[str, Any]:
    nonlocal idx
    result: dict[str, Any] = {}
    while idx < n:
      kind, tok = tokens[idx]
      if stop_punct and kind == "PUNCT" and tok == stop_punct:
        idx += 1
        break
      if kind == "PUNCT" and tok in (",", ";"):
        idx += 1
        continue
      if kind != "IDENT":
        raise ValueError(f"Expected field identifier in textproto, got {tok!r}")
      key = tok
      idx += 1
      if idx >= n:
        break

      has_colon = False
      if tokens[idx] == ("PUNCT", ":"):
        has_colon = True
        idx += 1

      if idx < n and tokens[idx] == ("PUNCT", "{"):
        idx += 1
        val = parse_block("}")
      elif idx < n and tokens[idx] == ("PUNCT", "["):
        idx += 1
        items = []
        while idx < n and tokens[idx] != ("PUNCT", "]"):
          if tokens[idx] == ("PUNCT", ","):
            idx += 1
            continue
          if tokens[idx] == ("PUNCT", "{"):
            idx += 1
            items.append(parse_block("}"))
          else:
            k_item, v_item = tokens[idx]
            idx += 1
            items.append(parse_scalar(k_item, v_item))
        if idx < n and tokens[idx] == ("PUNCT", "]"):
          idx += 1
        val = items
      elif has_colon and idx < n:
        k_val, v_val = tokens[idx]
        idx += 1
        val = parse_scalar(k_val, v_val)
      else:
        raise ValueError(f"Unexpected token after field {key!r} in textproto")

      if key in _REPEATED_KEYS:
        existing = result.setdefault(key, [])
        if isinstance(val, list):
          existing.extend(val)
        else:
          existing.append(val)
      elif key in result:
        if not isinstance(result[key], list):
          result[key] = [result[key]]
        result[key].append(val)
      else:
        result[key] = val

    return result

  return parse_block(None)


def _strip_yaml_comment_outside_quotes(line: str) -> str:
  """Strips `#` comments only when outside single or double quotes."""
  in_single = False
  in_double = False
  escaped = False
  flow_depth = 0
  can_start_quote = True
  n = len(line)
  i = 0
  while i < n:
    ch = line[i]
    if escaped:
      escaped = False
      i += 1
      continue
    if in_double:
      if ch == "\\":
        escaped = True
      elif ch == '"':
        in_double = False
      i += 1
      continue
    if in_single:
      if ch == "'":
        if i + 1 < n and line[i + 1] == "'":
          i += 2
          continue
        in_single = False
      i += 1
      continue
    if ch == "#" and (i == 0 or line[i - 1].isspace()):
      return line[:i].rstrip()
    if ch == "'" and can_start_quote:
      in_single = True
      can_start_quote = False
    elif ch == '"' and can_start_quote:
      in_double = True
      can_start_quote = False
    elif ch in "[{" and can_start_quote:
      flow_depth += 1
      can_start_quote = True
    elif ch in "]}" and flow_depth > 0:
      flow_depth -= 1
      can_start_quote = False
    elif ch == "," and flow_depth > 0:
      can_start_quote = True
    elif ch == ":" and (
        flow_depth > 0 or i + 1 == n or line[i + 1] in (" ", "\t")
    ):
      can_start_quote = True
    elif (
        ch == "-"
        and can_start_quote
        and (i + 1 == n or line[i + 1] in (" ", "\t"))
    ):
      can_start_quote = True
    elif ch in (" ", "\t"):
      pass
    else:
      can_start_quote = False
    i += 1
  return line


def _is_single_double_quoted(s: str) -> bool:
  """Returns True if `s` is one complete double-quoted scalar."""
  if len(s) < 2 or not (s.startswith('"') and s.endswith('"')):
    return False
  escaped = False
  for ch in s[1:-1]:
    if escaped:
      escaped = False
      continue
    if ch == "\\":
      escaped = True
      continue
    if ch == '"':
      return False
  return not escaped


def _is_single_single_quoted(s: str) -> bool:
  """Returns True if `s` is one complete YAML single-quoted scalar."""
  if len(s) < 2 or not (s.startswith("'") and s.endswith("'")):
    return False
  i = 1
  end = len(s) - 1
  while i < end:
    if s[i] == "'":
      if i + 1 < end and s[i + 1] == "'":
        i += 2
        continue
      return False
    i += 1
  return True


def _split_yaml_flow_items(inner: str) -> list[str]:
  """Splits a YAML flow sequence body on top-level commas."""
  items: list[str] = []
  start = 0
  depth = 0
  in_single = False
  in_double = False
  escaped = False
  i = 0
  length = len(inner)
  while i < length:
    ch = inner[i]
    if in_double:
      if escaped:
        escaped = False
      elif ch == "\\":
        escaped = True
      elif ch == '"':
        in_double = False
    elif in_single:
      if ch == "'":
        if i + 1 < length and inner[i + 1] == "'":
          i += 1
        else:
          in_single = False
    else:
      if ch == '"':
        in_double = True
      elif ch == "'":
        in_single = True
      elif ch in "[{":
        depth += 1
      elif ch in "]}":
        depth -= 1
      elif ch == "," and depth == 0:
        items.append(inner[start:i])
        start = i + 1
    i += 1
  if in_single or in_double or depth != 0:
    raise ValueError(f"unterminated flow collection: '[{inner}]'")
  tail = inner[start:]
  if tail.strip() or not items:
    items.append(tail)
  return items


def _parse_yaml_scalar(val_str: str) -> Any:
  """Parses a YAML scalar value using pure Python stdlib."""
  s = val_str.strip()
  if not s:
    return ""
  if s.startswith('"'):
    if not _is_single_double_quoted(s):
      raise ValueError(f"invalid or unterminated double-quoted scalar: {s!r}")
    try:
      parsed_str = json.loads(s)
      if isinstance(parsed_str, str):
        return parsed_str
    except ValueError:
      pass
    return _unescape_proto_string(s[1:-1])
  if s.startswith("'"):
    if not _is_single_single_quoted(s):
      raise ValueError(f"invalid or unterminated single-quoted scalar: {s!r}")
    return s[1:-1].replace("''", "'")
  if s[0] in "[{" and s[-1] != {"[": "]", "{": "}"}[s[0]]:
    raise ValueError(f"unterminated flow collection: {s!r}")
  if s.startswith("[") and s.endswith("]"):
    inner = s[1:-1].strip()
    if not inner:
      return []
    return [_parse_yaml_scalar(x) for x in _split_yaml_flow_items(inner)]
  if s.startswith("{") and s.endswith("}"):
    try:
      return json.loads(s)
    except ValueError as e:
      raise ValueError(
          f"flow mapping {s!r} is not valid JSON; the built-in parser only"
          " supports JSON-style flow mappings"
      ) from e
  if s[0] in "&*!":
    raise ValueError(
        f"{s!r}: YAML anchors, aliases and tags are not supported by the"
        " built-in parser"
    )
  if s in ("true", "True"):
    return True
  if s in ("false", "False"):
    return False
  if s in ("null", "Null", "NULL", "~"):
    return None
  try:
    if "." in s:
      return float(s)
    return int(s)
  except ValueError:
    return s


def _find_yaml_mapping_colon(s: str) -> int:
  """Returns the index of a YAML mapping `:` separator outside quotes."""
  n = len(s)
  i = 0
  if n > 0 and s[0] in ('"', "'"):
    quote = s[0]
    i = 1
    while i < n:
      ch = s[i]
      if quote == '"' and ch == "\\" and i + 1 < n:
        i += 2
        continue
      if quote == "'" and ch == "'" and i + 1 < n and s[i + 1] == "'":
        i += 2
        continue
      if ch == quote:
        i += 1
        break
      i += 1
  while i < n:
    if s[i] == ":" and (i + 1 == n or s[i + 1] in (" ", "\t")):
      return i
    i += 1
  return -1


def _parse_yaml_mapping_key(raw_key: str) -> str:
  """Decodes a YAML mapping key (unquoting `'...'` or `"..."` keys)."""
  k = raw_key.strip()
  if len(k) >= 2 and (
      (k[0] == '"' and k[-1] == '"') or (k[0] == "'" and k[-1] == "'")
  ):
    return str(_parse_yaml_scalar(k))
  return k


_BLOCK_SCALAR_INDICATORS = frozenset({"|", "|-", "|+", ">", ">-", ">+"})


def _finalize_block_scalar(
    raw_lines: list[tuple[int, str]],
    indicator: str,
    *,
    has_trailing_newline: bool = True,
) -> str:
  """Converts captured raw lines of a YAML block scalar to a string.

  Preserves leading/internal blank lines and relative indentation measured from
  the first non-blank content line. Literal blocks (`|`, `|-`, `|+`) preserve
  line breaks; folded blocks (`>`, `>-`, `>+`) fold adjacent unindented lines
  with a single space while keeping paragraph breaks and more-indented lines
  intact. `|+`/`>+` retain trailing blank lines; `|`/`|-`/`>`/`>-` strip
  trailing newlines for consistency with existing stdlib-fallback expectations.

  Args:
    raw_lines: List of `(lineno, raw_line)` tuples inside the block scalar.
    indicator: One of `|`, `|-`, `|+`, `>`, `>-`, `>+`.
    has_trailing_newline: Whether the last captured content line ended with a
      newline (False only at EOF with no trailing newline).

  Returns:
    The decoded block scalar string.

  Raises:
    ValueError: If a non-blank content line is indented less than the first
      non-blank content line.
  """
  keep_trailing = indicator.endswith("+")
  last_non_blank = -1
  first_non_blank = -1
  for i, (_, raw) in enumerate(raw_lines):
    if raw.strip(" "):
      if first_non_blank == -1:
        first_non_blank = i
      last_non_blank = i

  if first_non_blank == -1:
    return "\n" * len(raw_lines) if keep_trailing else ""

  trailing_blanks = len(raw_lines) - 1 - last_non_blank
  body_raw = raw_lines[first_non_blank : last_non_blank + 1]
  base_indent = len(body_raw[0][1]) - len(body_raw[0][1].lstrip(" "))

  dedented: list[str] = []
  for lineno, raw in body_raw:
    if not raw.strip(" "):
      dedented.append("")
      continue
    line_indent = len(raw) - len(raw.lstrip(" "))
    if line_indent < base_indent:
      raise ValueError(
          f"line {lineno}: inconsistent indentation inside block scalar"
          f" (got {line_indent} spaces, expected at least {base_indent})"
      )
    dedented.append(raw[base_indent:])

  if indicator.startswith(">"):
    out: list[str] = []
    prev_kind: Optional[str] = None
    blank_run = 0
    for line in dedented:
      if not line:
        blank_run += 1
        continue
      kind = "more" if line.startswith((" ", "\t")) else "normal"
      if prev_kind is not None:
        if blank_run > 0:
          if prev_kind == "normal" and kind == "normal":
            out.append("\n" * blank_run)
          else:
            out.append("\n" * (blank_run + 1))
        elif prev_kind == "normal" and kind == "normal":
          out.append(" ")
        else:
          out.append("\n")
      out.append(line)
      prev_kind = kind
      blank_run = 0
    text = ("\n" * first_non_blank) + "".join(out)
  else:
    text = ("\n" * first_non_blank) + "\n".join(dedented)

  if keep_trailing:
    extra = (1 if has_trailing_newline else 0) + trailing_blanks
    return text + ("\n" * extra)
  return text


def _validate_block_scalar_indicator(lineno: int, rhs: str) -> Optional[str]:
  """Returns `rhs` if it is a supported block indicator, or raises if invalid."""
  if rhs in _BLOCK_SCALAR_INDICATORS:
    return rhs
  if rhs.startswith(("|", ">")):
    raise ValueError(
        f"line {lineno}: unsupported YAML block scalar indicator {rhs!r};"
        " built-in parser supports only |, |-, |+, >, >-, >+"
    )
  return None


def _detect_block_scalar_header(
    lineno: int, indent: int, content: str
) -> Optional[tuple[int, str]]:
  """Returns `(parent_indent, indicator)` if `content` opens a block scalar."""
  if content.startswith("- "):
    item_raw = content[2:]
    item_stripped = item_raw.strip()
    ind = _validate_block_scalar_indicator(lineno, item_stripped)
    if ind is not None:
      return (indent, ind)
    if not item_stripped.startswith(("{", "[")):
      colon_idx = _find_yaml_mapping_colon(item_stripped)
      if colon_idx >= 0:
        rhs = item_stripped[colon_idx + 1 :].strip()
        ind = _validate_block_scalar_indicator(lineno, rhs)
        if ind is not None:
          key_indent = indent + 2 + (len(item_raw) - len(item_raw.lstrip(" ")))
          return (key_indent, ind)
    return None
  if not content.startswith(("{", "[")):
    colon_idx = _find_yaml_mapping_colon(content)
    if colon_idx >= 0:
      rhs = content[colon_idx + 1 :].strip()
      ind = _validate_block_scalar_indicator(lineno, rhs)
      if ind is not None:
        return (indent, ind)
  return None


def _parse_simple_yaml(text: str) -> dict[str, Any]:
  """Best-effort YAML subset parser used only when PyYAML is not installed.

  PyYAML (`yaml.safe_load`) is the supported parser. This fallback covers the
  subset used by Lightflow manifests: nested mappings, block lists, quoted and
  plain scalars, `#` comments, `|`/`|-`/`|+`/`>`/`>-`/`>+` block scalars (with
  blank lines and relative indentation preserved), and JSON-style flow
  collections. Anything else (anchors/aliases, tags, YAML-style flow mappings,
  multi-document streams, multi-line plain scalars) raises rather than being
  guessed at.

  Args:
    text: The YAML document.

  Returns:
    The top-level mapping as a dict.

  Raises:
    ValueError: If the document uses syntax outside the supported subset or
      is not a mapping at the top level.
  """
  lines: list[tuple[int, str]] = []
  block_scalars: dict[int, str] = {}
  doc_starts = 0
  doc_ended = False
  block_scalar_indent: Optional[int] = None
  block_base_indent: Optional[int] = None
  block_header_idx: int = -1
  block_indicator: str = ""
  block_buf: list[tuple[int, str]] = []

  def _flush_block(*, at_eof: bool = False) -> None:
    nonlocal block_scalar_indent, block_base_indent, block_header_idx
    nonlocal block_indicator, block_buf
    if block_scalar_indent is not None:
      has_nl = (not at_eof) or text.endswith(("\n", "\r"))
      block_scalars[block_header_idx] = _finalize_block_scalar(
          block_buf, block_indicator, has_trailing_newline=has_nl
      )
      block_scalar_indent = None
      block_base_indent = None
      block_header_idx = -1
      block_indicator = ""
      block_buf = []

  for lineno, raw in enumerate(text.splitlines(), start=1):
    if block_scalar_indent is not None:
      if not raw.strip(" "):
        block_buf.append((lineno, raw))
        continue
      raw_indent = len(raw) - len(raw.lstrip(" "))
      if raw_indent > block_scalar_indent:
        if (
            block_base_indent is not None
            and raw_indent < block_base_indent
            and raw[raw_indent] == "#"
        ):
          _flush_block()
        else:
          if block_base_indent is None:
            block_base_indent = raw_indent
          block_buf.append((lineno, raw))
          continue
      else:
        _flush_block()

    stripped_comment = _strip_yaml_comment_outside_quotes(raw)
    content = stripped_comment.strip()
    if not content:
      continue
    if doc_ended:
      raise ValueError(
          f"line {lineno}: multi-document YAML streams are not supported"
          " by the built-in parser"
      )
    if content == "---":
      doc_starts += 1
      if doc_starts > 1 or lines:
        raise ValueError(
            f"line {lineno}: multi-document YAML streams are not supported"
            " by the built-in parser"
        )
      continue
    if content == "...":
      doc_ended = True
      continue
    indent = len(stripped_comment) - len(stripped_comment.lstrip(" "))
    block_header = _detect_block_scalar_header(lineno, indent, content)
    if block_header is not None:
      block_scalar_indent, block_indicator = block_header
      block_base_indent = None
      block_header_idx = len(lines)
      block_buf = []
    lines.append((indent, content))
  _flush_block(at_eof=True)

  idx = 0
  n = len(lines)

  def parse_value(header_idx: int, parent_indent: int, raw_val: str) -> Any:
    if header_idx in block_scalars:
      return block_scalars[header_idx]
    vs = raw_val.strip()
    if vs:
      return _parse_yaml_scalar(vs)
    return parse_node(parent_indent + 1, allow_same_indent_list=True)

  def parse_node(min_indent: int, allow_same_indent_list: bool = False) -> Any:
    nonlocal idx
    if idx >= n:
      return None
    first_indent, first_content = lines[idx]
    if first_indent < min_indent and not (
        allow_same_indent_list
        and first_indent == min_indent - 1
        and (first_content == "-" or first_content.startswith("- "))
    ):
      return None

    if first_content == "-" or first_content.startswith("- "):
      arr = []
      while (
          idx < n
          and lines[idx][0] == first_indent
          and (lines[idx][1] == "-" or lines[idx][1].startswith("- "))
      ):
        line_idx = idx
        item_str = (
            lines[idx][1][2:].strip() if lines[idx][1].startswith("- ") else ""
        )
        idx += 1
        if line_idx in block_scalars and item_str in _BLOCK_SCALAR_INDICATORS:
          arr.append(block_scalars[line_idx])
        elif not item_str:
          arr.append(parse_node(first_indent + 1))
        elif (
            not item_str.startswith(("{", "["))
            and (colon_idx := _find_yaml_mapping_colon(item_str)) >= 0
        ):
          k = item_str[:colon_idx]
          v = item_str[colon_idx + 1 :]
          item_dict: dict[str, Any] = {}
          item_dict[_parse_yaml_mapping_key(k)] = parse_value(
              line_idx, first_indent, v
          )
          while (
              idx < n
              and lines[idx][0] > first_indent
              and not lines[idx][1].startswith("- ")
          ):
            sub_idx = idx
            sub_indent, sub_line = lines[idx]
            sub_colon = _find_yaml_mapping_colon(sub_line)
            if sub_colon < 0:
              raise ValueError(
                  f"expected 'key: value', got {sub_line!r} (multi-line"
                  " plain scalars are not supported by the built-in parser)"
              )
            sk = sub_line[:sub_colon]
            sv = sub_line[sub_colon + 1 :]
            idx += 1
            item_dict[_parse_yaml_mapping_key(sk)] = parse_value(
                sub_idx, sub_indent, sv
            )
          arr.append(item_dict)
        else:
          arr.append(_parse_yaml_scalar(item_str))
      return arr

    obj: dict[str, Any] = {}
    while (
        idx < n
        and lines[idx][0] == first_indent
        and not lines[idx][1].startswith("- ")
    ):
      line_idx = idx
      _, content = lines[idx]
      colon_idx = _find_yaml_mapping_colon(content)
      if colon_idx < 0:
        raise ValueError(
            f"expected 'key: value', got {content!r} (multi-line plain"
            " scalars are not supported by the built-in parser)"
        )
      k = content[:colon_idx]
      v = content[colon_idx + 1 :]
      idx += 1
      key = _parse_yaml_mapping_key(k)
      obj[key] = parse_value(line_idx, first_indent, v)
    return obj

  res = parse_node(0)
  if res is None:
    res = {}
  if idx < n:
    raise ValueError(
        f"could not parse line {lines[idx][1]!r} (unexpected indentation)"
    )
  if not isinstance(res, dict):
    raise ValueError("Lightflow YAML manifest must be a mapping at top level.")
  return res


_STDLIB_JSON_SCHEMA_TYPES = frozenset({
    "object",
    "array",
    "string",
    "number",
    "integer",
    "boolean",
    "null",
})

_STDLIB_JSON_SCHEMA_KEYWORDS = frozenset({
    "type",
    "enum",
    "const",
    "required",
    "properties",
    "additionalProperties",
    "items",
    "minimum",
    "maximum",
    "minLength",
    "maxLength",
    "minItems",
    "maxItems",
    "title",
    "description",
    "default",
    "examples",
    "$schema",
    "$id",
    "$comment",
})


def _check_json_schema_stdlib(
    schema_dict: dict[str, Any], path: str = ""
) -> None:
  """Validates a JSON Schema dict for the stdlib fallback validator."""
  loc = f" at '{path}'" if path else ""
  if not isinstance(schema_dict, dict):
    raise ValueError(f"JSON Schema{loc} must be a dictionary.")
  unsupported = set(schema_dict.keys()) - _STDLIB_JSON_SCHEMA_KEYWORDS
  if unsupported:
    raise ValueError(
        f"Unsupported JSON Schema keyword(s) in stdlib fallback{loc}:"
        f" {sorted(unsupported)}. Install 'jsonschema' for full Draft 7"
        " validation."
    )
  if "type" in schema_dict:
    t = schema_dict["type"]
    types = [t] if isinstance(t, str) else t if isinstance(t, list) else None
    if not types or any(
        not isinstance(x, str) or x not in _STDLIB_JSON_SCHEMA_TYPES
        for x in types
    ):
      raise ValueError(f"Invalid JSON Schema type{loc}: {t!r}")
  if "enum" in schema_dict and (
      not isinstance(schema_dict["enum"], list) or not schema_dict["enum"]
  ):
    raise ValueError(f"'enum'{loc} must be a non-empty list.")
  if "required" in schema_dict:
    req = schema_dict["required"]
    if not isinstance(req, list) or any(not isinstance(k, str) for k in req):
      raise ValueError(f"'required'{loc} must be a list of strings.")
  for num_kw in (
      "minimum",
      "maximum",
      "minLength",
      "maxLength",
      "minItems",
      "maxItems",
  ):
    if num_kw in schema_dict:
      bound = schema_dict[num_kw]
      if not isinstance(bound, (int, float)) or isinstance(bound, bool):
        raise ValueError(f"'{num_kw}'{loc} must be a number.")
  if "properties" in schema_dict:
    props = schema_dict["properties"]
    if not isinstance(props, dict):
      raise ValueError(f"'properties'{loc} must be a dictionary.")
    for prop_key, prop_schema in props.items():
      sub_path = f"{path}.{prop_key}" if path else str(prop_key)
      _check_json_schema_stdlib(prop_schema, sub_path)
  if "additionalProperties" in schema_dict:
    addl = schema_dict["additionalProperties"]
    if isinstance(addl, dict):
      sub_path = (
          f"{path}.additionalProperties" if path else "additionalProperties"
      )
      _check_json_schema_stdlib(addl, sub_path)
    elif not isinstance(addl, bool):
      raise ValueError(
          f"'additionalProperties'{loc} must be a boolean or dictionary."
      )
  if "items" in schema_dict:
    items_schema = schema_dict["items"]
    if not isinstance(items_schema, dict):
      raise ValueError(
          f"'items'{loc} must be a schema dictionary in stdlib fallback."
          " Install 'jsonschema' for tuple validation."
      )
    sub_path = f"{path}.items" if path else "items"
    _check_json_schema_stdlib(items_schema, sub_path)


def check_json_schema(schema_dict: dict[str, Any]) -> None:
  """Validates that a JSON schema dictionary is well-formed."""
  try:
    import jsonschema as _js  # pylint: disable=g-import-not-at-top

    _js.Draft7Validator.check_schema(schema_dict)
    return
  except ImportError:
    pass
  _check_json_schema_stdlib(schema_dict)


def _matches_json_type(val: Any, expected_type: str) -> bool:
  """Returns True if `val` matches the JSON Schema primitive/container type."""
  if expected_type == "object":
    return isinstance(val, dict)
  if expected_type == "array":
    return isinstance(val, list)
  if expected_type == "string":
    return isinstance(val, str)
  if expected_type == "boolean":
    return isinstance(val, bool)
  if expected_type == "integer":
    if isinstance(val, bool):
      return False
    if isinstance(val, int):
      return True
    return isinstance(val, float) and math.isfinite(val) and val.is_integer()
  if expected_type == "number":
    return isinstance(val, (int, float)) and not isinstance(val, bool)
  if expected_type == "null":
    return val is None
  return True


def _json_equal(a: Any, b: Any) -> bool:
  """JSON Schema equality where booleans never equal numbers (True != 1)."""
  if isinstance(a, bool) or isinstance(b, bool):
    return isinstance(a, bool) and isinstance(b, bool) and a == b
  if isinstance(a, list) and isinstance(b, list):
    return len(a) == len(b) and all(_json_equal(x, y) for x, y in zip(a, b))
  if isinstance(a, dict) and isinstance(b, dict):
    return a.keys() == b.keys() and all(_json_equal(a[k], b[k]) for k in a)
  return a == b


_MAX_COLLECTED_SCHEMA_ERRORS = 50
_MAX_DISPLAYED_SCHEMA_ERRORS = 10


def _collect_json_schema_stdlib_errors(
    instance: Any,
    schema_dict: dict[str, Any],
    path: str,
    errors: list[str],
) -> None:
  """Collects JSON Schema validation errors in stdlib fallback mode."""
  cap = _MAX_COLLECTED_SCHEMA_ERRORS + 1

  def _add_err(msg: str) -> bool:
    if len(errors) < cap:
      errors.append(msg)
    return len(errors) >= cap

  if len(errors) >= cap:
    return
  if not path:
    _check_json_schema_stdlib(schema_dict)
  loc = f" at '{path}'" if path else ""
  expected_type = schema_dict.get("type")
  if isinstance(expected_type, str):
    if not _matches_json_type(instance, expected_type):
      _add_err(f"Expected {expected_type}{loc}, got {type(instance).__name__}")
      return
  elif isinstance(expected_type, list):
    if not any(_matches_json_type(instance, t) for t in expected_type):
      _add_err(
          f"Expected one of {expected_type!r}{loc}, got"
          f" {type(instance).__name__}"
      )
      return
  if "const" in schema_dict and not _json_equal(instance, schema_dict["const"]):
    if _add_err(
        f"Expected const {schema_dict['const']!r}{loc}, got {instance!r}"
    ):
      return
  if "enum" in schema_dict and isinstance(schema_dict["enum"], list):
    if not any(_json_equal(instance, opt) for opt in schema_dict["enum"]):
      if _add_err(f"{instance!r} is not one of {schema_dict['enum']!r}{loc}"):
        return
  if isinstance(instance, (int, float)) and not isinstance(instance, bool):
    if "minimum" in schema_dict and instance < schema_dict["minimum"]:
      if _add_err(
          f"{instance!r} is less than minimum {schema_dict['minimum']!r}{loc}"
      ):
        return
    if "maximum" in schema_dict and instance > schema_dict["maximum"]:
      if _add_err(
          f"{instance!r} is greater than maximum"
          f" {schema_dict['maximum']!r}{loc}"
      ):
        return
  if isinstance(instance, str):
    if "minLength" in schema_dict and len(instance) < schema_dict["minLength"]:
      if _add_err(
          f"String length {len(instance)} is less than minLength"
          f" {schema_dict['minLength']}{loc}"
      ):
        return
    if "maxLength" in schema_dict and len(instance) > schema_dict["maxLength"]:
      if _add_err(
          f"String length {len(instance)} is greater than maxLength"
          f" {schema_dict['maxLength']}{loc}"
      ):
        return
  if isinstance(instance, dict):
    for req_key in schema_dict.get("required", []):
      if len(errors) >= cap:
        return
      if req_key not in instance:
        if _add_err(f"'{req_key}' is a required property{loc}"):
          return
    props = schema_dict.get("properties")
    prop_keys = set(props.keys()) if isinstance(props, dict) else set()
    if isinstance(props, dict):
      for prop_key, prop_schema in props.items():
        if len(errors) >= cap:
          return
        if prop_key in instance and isinstance(prop_schema, dict):
          sub_path = f"{path}.{prop_key}" if path else prop_key
          _collect_json_schema_stdlib_errors(
              instance[prop_key], prop_schema, sub_path, errors
          )
    addl = schema_dict.get("additionalProperties", True)
    if isinstance(addl, bool) and not addl:
      extra = sorted(set(instance.keys()) - prop_keys)
      if extra:
        if _add_err(
            f"Additional properties are not allowed ({extra!r} were"
            f" unexpected){loc}"
        ):
          return
    elif isinstance(addl, dict):
      for k in sorted(set(instance.keys()) - prop_keys):
        if len(errors) >= cap:
          return
        sub_path = f"{path}.{k}" if path else k
        _collect_json_schema_stdlib_errors(instance[k], addl, sub_path, errors)
  elif isinstance(instance, list):
    if "minItems" in schema_dict and len(instance) < schema_dict["minItems"]:
      if _add_err(
          f"Array length {len(instance)} is less than minItems"
          f" {schema_dict['minItems']}{loc}"
      ):
        return
    if "maxItems" in schema_dict and len(instance) > schema_dict["maxItems"]:
      if _add_err(
          f"Array length {len(instance)} is greater than maxItems"
          f" {schema_dict['maxItems']}{loc}"
      ):
        return
    items_schema = schema_dict.get("items")
    if isinstance(items_schema, dict):
      for idx, item in enumerate(instance):
        if len(errors) >= cap:
          return
        sub_path = f"{path}[{idx}]" if path else f"[{idx}]"
        _collect_json_schema_stdlib_errors(item, items_schema, sub_path, errors)


def _raise_formatted_schema_errors(
    formatted_items: list[str],
    *,
    total_count: int,
    truncated: bool,
    single_message: str,
    cause: Optional[BaseException] = None,
) -> None:
  """Raises a formatted `ValueError` for one or more schema validation errors."""
  if total_count == 1 and not truncated:
    if cause is not None:
      raise ValueError(single_message) from cause
    raise ValueError(single_message)
  formatted = [f"- {item}" for item in formatted_items]
  if total_count > _MAX_DISPLAYED_SCHEMA_ERRORS or truncated:
    extra = total_count - _MAX_DISPLAYED_SCHEMA_ERRORS
    suffix = "+" if truncated else ""
    formatted.append(f"- ... ({extra}{suffix} more error(s))")
  count_label = f"{total_count}+" if truncated else str(total_count)
  err_msg = f"{count_label} JSON schema validation errors:\n" + "\n".join(
      formatted
  )
  if cause is not None:
    raise ValueError(err_msg) from cause
  raise ValueError(err_msg)


def validate_json_schema_stdlib(
    instance: Any, schema_dict: dict[str, Any], path: str = ""
) -> None:
  """Stdlib fallback validator for JSON Schema when `jsonschema` is absent."""
  raw_errors: list[str] = []
  _collect_json_schema_stdlib_errors(instance, schema_dict, path, raw_errors)
  if not raw_errors:
    return
  truncated = len(raw_errors) > _MAX_COLLECTED_SCHEMA_ERRORS
  errors = raw_errors[:_MAX_COLLECTED_SCHEMA_ERRORS]
  _raise_formatted_schema_errors(
      errors[:_MAX_DISPLAYED_SCHEMA_ERRORS],
      total_count=len(errors),
      truncated=truncated,
      single_message=errors[0],
  )


_validate_json_schema_stdlib = validate_json_schema_stdlib


def _schema_error_sort_key(err: Any) -> tuple[Any, str]:
  """Deterministic sort key preserving numeric order for array indices."""
  path_key = tuple(
      (0, p) if isinstance(p, int) else (1, str(p)) for p in err.absolute_path
  )
  return (path_key, err.message)


def iter_json_schema_errors(
    instance: Any, schema_dict: dict[str, Any], max_errors: int
) -> Optional[list[Any]]:
  """Collects Draft7 errors or runs stdlib fallback when jsonschema is absent."""
  try:
    import jsonschema as _js  # pylint: disable=g-import-not-at-top
  except ImportError:
    validate_json_schema_stdlib(instance, schema_dict)
    return None
  _js.Draft7Validator.check_schema(schema_dict)
  validator = _js.Draft7Validator(schema_dict)
  return list(itertools.islice(validator.iter_errors(instance), max_errors))


def validate_json_schema(instance: Any, schema_dict: dict[str, Any]) -> None:
  """Validates an instance against a JSON schema dictionary."""
  raw_errors = iter_json_schema_errors(
      instance, schema_dict, _MAX_COLLECTED_SCHEMA_ERRORS + 1
  )
  if not raw_errors:
    return
  truncated = len(raw_errors) > _MAX_COLLECTED_SCHEMA_ERRORS
  errors = sorted(
      raw_errors[:_MAX_COLLECTED_SCHEMA_ERRORS], key=_schema_error_sort_key
  )
  items: list[str] = []
  for err in errors[:_MAX_DISPLAYED_SCHEMA_ERRORS]:
    path = ".".join(str(p) for p in err.absolute_path)
    loc = f" at '{path}'" if path else ""
    items.append(f"{err.message}{loc}")
  _raise_formatted_schema_errors(
      items,
      total_count=len(errors),
      truncated=truncated,
      single_message=str(errors[0]),
      cause=errors[0],
  )
