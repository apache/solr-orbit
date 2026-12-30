# SPDX-License-Identifier: Apache-2.0
#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements. See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License. You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""The files of a workload that are copied rather than converted, Python above all: what of them is copied, the licence they carry and the names they use."""

import ast
import io
import json
import logging
import os
import re
import shutil
import tokenize
from .schema import ASF_PY_LICENSE
from .state import source_variables
from .textfiles import read_text, write_text


logger = logging.getLogger(__name__)


def _imports_osbenchmark(path: str) -> bool:
    try:
        with open(path, encoding="utf-8") as f:
            return re.search(r"^\s*(?:from|import)\s+osbenchmark\b", f.read(), re.MULTILINE) is not None
    except (OSError, UnicodeDecodeError):
        return False


def copy_auxiliary_files(source_dir: str, output_dir: str, skip_files: set = None, issues: list | None = None):
    """
    Copy Python param sources and other non-JSON files from source to output.

    Files already handled elsewhere (workload.json, operations/, test_procedures/,
    configsets/) are skipped; everything else is copied verbatim.

    Args:
        source_dir: Source workload directory.
        output_dir: Destination workload directory.
        skip_files: Additional filenames to skip (e.g. index body files like ``index.json``).
        issues: Where to report a Python file that was not copied.

    A Python file that imports ``osbenchmark`` is not copied: Solr Orbit loads every Python file of a workload, so one such
    import stops the whole workload from loading ("Could not load component"), including the operations that do not use it.
    """
    _skip_files = {"workload.json"} | (skip_files or set())
    # These subdirectories are handled by _process_collected_files and _generate_configsets
    skip_dirs = {"__pycache__", ".git", "configsets", "operations", "test_procedures"}

    sources = None
    for root, dirs, files in os.walk(source_dir):
        dirs[:] = [d for d in dirs if d not in skip_dirs]

        rel_root = os.path.relpath(root, source_dir)
        out_root = os.path.join(output_dir, rel_root) if rel_root != "." else output_dir

        for filename in files:
            if filename in _skip_files or filename.endswith(".ppl"):   # a .ppl file is a query of a PPL operation, which is left out
                continue
            src_path = os.path.join(root, filename)
            if filename.endswith(".py") and _imports_osbenchmark(src_path):
                if issues is not None:
                    issues.append(f"{os.path.relpath(src_path, source_dir)}: imports osbenchmark, which Solr Orbit cannot load, so the file is not copied; "
                                  f"the operations that name its param sources or runners need a Solr Orbit version of it")
                continue
            if filename.endswith(".json") and _is_index_body(src_path):
                # an OpenSearch index body (settings and mappings): the config set generated from it is what Solr reads
                logger.info("Not copying '%s': an OpenSearch index body, replaced by a config set", src_path)
                continue
            if filename.endswith(".json") and _is_search_body(src_path):
                if sources is None:
                    sources = _source_texts(source_dir)
                if not any(src_path != other and filename in text for other, text in sources):
                    # an OpenSearch search body that nothing names: the converted operations carry their own translated bodies
                    logger.info("Not copying '%s': an OpenSearch search body that nothing in the workload refers to", src_path)
                    continue
            dst_path = os.path.join(out_root, filename)
            if not os.path.exists(dst_path):
                os.makedirs(out_root, exist_ok=True)
                try:
                    if filename.endswith(".py") and _copy_python_with_licence(src_path, dst_path):
                        continue
                    # a data list keeps one kind of line end: upstream's carry CRLF, which a checkout of the workloads does not
                    if filename.endswith(".csv"):
                        with open(src_path, "rb") as source, open(dst_path, "wb") as target:
                            target.write(source.read().replace(b"\r\n", b"\n"))
                        continue
                    shutil.copy2(src_path, dst_path)
                except OSError as exc:
                    logger.warning("Could not copy '%s': %s", src_path, exc)


_OSB_WORD = re.compile(r"\bOSB\b")


def _name_solr_orbit_in_python(text: str) -> str:
    """Write ``Solr Orbit`` where a comment or a docstring of a copied Python file says ``OSB``.

    Only comments and docstrings: a name in code (a variable, a constant, a string a run compares) is the file's own, and changing it
    would change what the file does. A file that cannot be parsed is returned as it was.
    """
    try:
        tree = ast.parse(text)
        comments = [(tok.start, tok.end) for tok in tokenize.generate_tokens(io.StringIO(text).readline) if tok.type == tokenize.COMMENT]
    except (SyntaxError, ValueError, tokenize.TokenError):
        return text
    spans = list(comments)
    for node in ast.walk(tree):
        if isinstance(node, (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)) and node.body:
            first = node.body[0]
            if isinstance(first, ast.Expr) and isinstance(first.value, ast.Constant) and isinstance(first.value.value, str):
                spans.append(((first.lineno, first.col_offset), (first.end_lineno, first.end_col_offset)))
    lines = text.splitlines(keepends=True)
    offsets = [0]
    for line in lines:
        offsets.append(offsets[-1] + len(line))
    pieces, position = [], 0
    for (srow, scol), (erow, ecol) in sorted(set(spans)):
        start, end = offsets[srow - 1] + scol, offsets[erow - 1] + ecol
        if start < position:
            continue
        pieces.append(text[position:start])
        pieces.append(_OSB_WORD.sub("Solr Orbit", text[start:end]))
        position = end
    pieces.append(text[position:])
    return "".join(pieces)


def _copy_python_with_licence(src_path: str, dst_path: str) -> bool:
    """Copy a Python file with ``OSB`` in its comments and docstrings written as ``Solr Orbit``, and, when it carries no licence header, with
    the Apache header in front of it, as the workloads repository requires of every source file. A file that has a header of its own (a
    ``Licensed to`` or ``SPDX-License-Identifier`` line near its top) and nothing to rename is left to the plain copy. Returns True when it
    wrote the file."""
    try:
        original = read_text(src_path)
    except (OSError, UnicodeDecodeError):
        return False
    text = _name_solr_orbit_in_python(original)
    head = "\n".join(text.splitlines()[:40])
    if "Licensed to" in head or "SPDX-License-Identifier" in head:
        if text == original:
            return False
        write_text(dst_path, text)
        shutil.copystat(src_path, dst_path)
        return True
    lines = text.splitlines(keepends=True)
    shebang = lines[0] if lines and lines[0].startswith("#!") else ""
    body = "".join(lines[1:]) if shebang else text
    write_text(dst_path, shebang + ASF_PY_LICENSE + ("\n" if body.strip() else "") + body)
    shutil.copystat(src_path, dst_path)
    return True


def _is_index_body(path: str) -> bool:
    """True for a JSON file that is an OpenSearch index body: an object with a top-level ``settings`` or ``mappings``.

    An index body is often a Jinja template (``{%- if number_of_shards is defined %}`` around its settings), which is not JSON until it
    is rendered, so a file that does not parse is rendered with the workload's parameters and read again."""
    try:
        text = read_text(path)
    except OSError:
        return False
    try:
        data = json.loads(text)
    except ValueError:
        if "{%" not in text and "{{" not in text:
            return False
        try:
            # sandboxed: the file is only being classified, so a template must not be able to run anything
            from jinja2.sandbox import ImmutableSandboxedEnvironment
            data = json.loads(ImmutableSandboxedEnvironment().from_string(text).render(**source_variables))
        except Exception:  # a template that needs more than the parameters give is not read as an index body
            return False
    return isinstance(data, dict) and any(key in data for key in ("settings", "mappings"))


def _is_search_body(path: str) -> bool:
    """True for a JSON file that holds an OpenSearch search body: an object with a top-level ``query``, ``aggs`` or ``aggregations``."""
    try:
        with open(path, encoding="utf-8") as f:
            data = json.load(f)
    except (OSError, ValueError):
        return False
    return isinstance(data, dict) and any(key in data for key in ("query", "aggs", "aggregations"))


def _source_texts(source_dir: str):
    """(path, text) of the JSON and Python files of the source workload, which can name a file by its name."""
    out = []
    for root, dirs, files in os.walk(source_dir):
        dirs[:] = [d for d in dirs if d not in {"__pycache__", ".git"}]
        for entry in files:
            if entry.endswith((".json", ".py")):
                path = os.path.join(root, entry)
                try:
                    if os.path.getsize(path) < 5_000_000:
                        with open(path, encoding="utf-8", errors="replace") as f:
                            out.append((path, f.read()))
                except OSError:
                    continue
    return out
