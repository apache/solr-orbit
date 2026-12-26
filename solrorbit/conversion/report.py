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

"""What a conversion reports: CONVERTED.md and what is left to port in workload.py."""

import ast
import os
import re
from datetime import datetime
from .state import renamed_operations, skip_reasons
from .textfiles import read_text, write_text


# Sentinel filename written to the output directory after successful conversion
CONVERTED_MARKER = "CONVERTED.md"


# What a source that workload.py registers has to become for Solr. The converter copies the file as it is and
# says where the port is needed; it does not translate anything while a benchmark runs.
_WORKLOAD_PY_SOURCES = {
    "register_param_source": "builds a request body when it is called; if the body is in OpenSearch's query DSL, "
                             "write the Solr JSON request it should build (a collection and a body)",
    "register_standard_value_source": "draws the values that --randomization-enabled puts into the operation's query; "
                                      "a date must be an ISO 8601 instant in UTC, as Solr reads it",
    "register_runner": "calls the engine's own API; write it for Solr or remove it",
}


_LEFT_OUT_HINT = "its operation is left out of this workload; remove this line"


def tool_scripts_naming_left_out_operations(output_dir: str, skipped: list, issues: list):
    """Say in the report which script of ``tools/`` names an operation that was left out.

    A script of the original (a validator of the workload's layout) is copied as it is. One that requires an operation the conversion
    left out reports a failure on the converted workload, and nothing else tells the reader why.
    """
    folder = os.path.join(output_dir, "tools")
    if not os.path.isdir(folder):
        return
    left_out = sorted({entry.split(" (")[0] for entry in skipped})
    for name in sorted(os.listdir(folder)):
        if not name.endswith(".py"):
            continue
        text = read_text(os.path.join(folder, name))
        named = [op for op in left_out if re.search(r"""["']%s["']""" % re.escape(op), text)]
        if named:
            issues.append("tools/%s is copied from the original unchanged and names %s, which %s left out of the converted workload, so it "
                          "reports failures on it" % (name, ", ".join(f"`{op}`" for op in named), "was" if len(named) == 1 else "were"))


def workload_py_todos(output_dir: str, skipped: list, issues: list = None):
    """Mark in the copied workload.py each source it registers and return them for CONVERTED.md.

    Each is a (line, call, hint) triple. A comment ``# TODO(solr-orbit): ...`` is put above the call, once.
    """
    path = os.path.join(output_dir, "workload.py")
    if not os.path.isfile(path):
        return []
    text = read_text(path)
    try:
        tree = ast.parse(text)
    except SyntaxError:
        return [(0, "workload.py", "could not be read as Python; port it by hand")]
    # the names in workload.py have been renamed with their operations, the left-out list keeps the upstream ones
    left_out = set()
    for entry in skipped:
        name = entry.split(" (")[0]
        left_out.update((name, renamed_operations.get(name, name)))
    todos = []
    for node in ast.walk(tree):
        if not (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
                and node.func.attr in _WORKLOAD_PY_SOURCES):
            continue
        arguments = [ast.unparse(a) for a in node.args[:2]]
        first = node.args[0].value if node.args and isinstance(node.args[0], ast.Constant) else None
        hint = _LEFT_OUT_HINT if first in left_out else _WORKLOAD_PY_SOURCES[node.func.attr]
        todos.append((node.lineno, f"{node.func.attr}({', '.join(arguments)})", hint))
    todos.sort()
    if todos and all(hint == _LEFT_OUT_HINT for _, _, hint in todos):
        # everything the file registers belongs to an operation that is left out: nothing runs it, and a runner that is not asynchronous,
        # as upstream registers it, makes the whole workload refuse to load
        os.remove(path)
        if issues is not None:
            issues.append("workload.py is not copied: every source it registers (%s) belongs to an operation that is left out"
                          % ", ".join(call for _, call, _ in todos))
        return []
    lines = text.split("\n")
    inserted = 0
    marked = []
    for line, call, hint in todos:
        # the line of the call in the file as it is written below, once the comments above it are in
        marker = lines[line - 2] if line >= 2 else ""
        if "TODO(solr-orbit)" not in marker:
            inserted += 1
        marked.append((line + inserted, call, hint))
    for line, _, hint in reversed(todos):
        marker = lines[line - 2] if line >= 2 else ""
        if "TODO(solr-orbit)" in marker:
            continue
        indent = lines[line - 1][:len(lines[line - 1]) - len(lines[line - 1].lstrip())]
        lines.insert(line - 1, f"{indent}# TODO(solr-orbit): {hint}")
    write_text(path, "\n".join(lines))
    return marked


def write_converted_marker(output_dir: str, source_dir: str, skipped: list, issues: list, todos: list = None):
    """Write a CONVERTED.md marker file documenting the conversion."""
    timestamp = datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%SZ")
    todo_section = ""
    if todos:
        todo_section = ("\n## workload.py: to port\n\n"
                        "`workload.py` is copied as it is. Each source it registers is marked with a `# TODO(solr-orbit)` "
                        "comment in the file and listed here with its line:\n\n"
                        + "\n".join(f"- line {line}, `{call}`: {hint}" for line, call, hint in todos) + "\n")
    skipped_section = ""
    # every procedure file reports what it leaves out, so the same operation comes more than once
    skipped = list(dict.fromkeys(skipped))
    if skipped:
        skipped_section = "\n## Skipped Operations\n\n" + "\n".join(f"- `{op}`" for op in skipped) + "\n"
        # list each reason once, with the operations it covers; a label that already says why (the text in its brackets) needs no more
        by_reason = {}
        for op in skipped:
            if op in skip_reasons and skip_reasons[op] not in op:
                by_reason.setdefault(skip_reasons[op], []).append(op)
        if by_reason:
            skipped_section += "\n### Why they were left out\n\n" + "\n".join(
                f"- {reason}: " + ", ".join(f"`{op}`" for op in ops[:3]) + (f" and {len(ops) - 3} more" if len(ops) > 3 else "")
                for reason, ops in by_reason.items()) + "\n"

    issues_section = ""
    if issues:
        issues_section = "\n## Conversion Issues\n\n" + "\n".join(f"- {i}" for i in issues) + "\n"

    content = f"""# Workload Conversion Record

This workload was automatically converted from OpenSearch Benchmark format to
Solr Orbit format by `solrorbit.conversion.workload_converter`.

## Metadata

- **Source workload**: `{os.path.basename(os.path.abspath(source_dir))}`
- **Converted at**: `{timestamp}`
- **Converter version**: solr.conversion.workload_converter v1.0
{skipped_section}{issues_section}{todo_section}
## Notes

- Search operation bodies have been translated to Solr JSON Query DSL format.
- Configsets were auto-generated from OpenSearch mappings (review for production use).
- Corpora (dataset files) are unchanged and shared with the source workload.
- Operations with no Solr equivalent were skipped (listed above if any).

Re-running `convert-workload` with `--force` will overwrite this directory.
"""
    marker_path = os.path.join(output_dir, CONVERTED_MARKER)
    write_text(marker_path, content)
