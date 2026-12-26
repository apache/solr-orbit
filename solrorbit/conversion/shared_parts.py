# SPDX-License-Identifier: Apache-2.0
#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements. See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License. You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""The setup steps every workload takes, written once beside the workloads as solr-orbit-workloads keeps them: in
``common_operations/`` next to the workload's folder.

The converter's parts of one kind differ only in what they act on. So each is read back into its values, the shared part is written
with those as parameters, and the workload calls it once for every entry it had, in a ``{% with %}`` block whose values a run
parameter or an outer block still overrides. A file with an entry that is not of the known form is left as it is."""

import fnmatch
import json
import os
import re

from .jinja_text import object_spans
from .state import removed_parts
from .textfiles import NOT_REWRITTEN, files_under, read_text, write_text

SHARED = {
    "check_cluster_health.json": """{
  "name": "check-cluster-health",
  "operation": {
    "operation-type": "raw-request",
    "method": "GET",
    "path": "/solr/admin/collections?action=CLUSTERSTATUS&wt=json"
  }
}
""",
    "delete_collection.json": """{
  {% if task_name %}"name": "{{ task_name }}",
  {% endif %}"operation": {
    "operation-type": "delete-collection",
    "collection": "{{ collection_name }}",
    {% if configset_name is not none %}"configset": "{{ configset_name }}",
    {% endif %}"delete-configset": true,
    "ignore-missing": true
  }
}
""",
    "create_collection.json": """{
  {% if task_name %}"name": "{{ task_name }}",
  {% endif %}"operation": {
    "operation-type": "create-collection",
    "collection": "{{ collection_name }}",
    {% if configset_name is not none %}"configset": "{{ configset_name }}",
    {% endif %}"configset-path": "{{ configset_path }}",
    "num-shards": {{ num_shards | default(1) }},
    "replication-factor": {{ replication_factor | default(1) }}
  }
}
""",
    "optimize.json": """{
  {% if task_name %}"name": "{{ task_name }}",
  {% endif %}"operation": {
    "operation-type": "optimize",{% if optimized_collection %}
    "collection": "{{ optimized_collection }}",{% endif %}
    "request-timeout": {{ optimize_timeout | default(request_timeout | default(600)) | tojson }}{% if max_segments is defined %},
    "max-segments": {{ max_segments }}{% endif %}
  }
}
""",
}

_TIMEOUT = '"request-timeout": {{ optimize_timeout | default(request_timeout | default(600)) | tojson }}'
_STRING = r'"((?:\{\{.*?\}\}|[^"\\{])*)"'  # a JSON string that may hold Jinja2 expressions
_CONDITIONAL_PATH = re.compile(r'\{% if ([^%]+?) %\}"configset-path": "([^"{]+)"\{% else %\}"configset-path": "([^"{]+)"\{% endif %\}')
_CONDITIONAL_SET = re.compile(r'\{% if (\w+) is defined %\}"configset": ' + _STRING + r',\{% endif %\}')


def _expression(template: str) -> str:
    """The Jinja2 expression that gives what the string *template* renders to."""
    pieces = []
    for i, part in enumerate(re.split(r"\{\{\s*(.*?)\s*\}\}", template)):
        if i % 2:
            pieces.append(part.replace("'", '"'))
        elif part:
            pieces.append(json.dumps(part))
    if len(pieces) == 1:
        return pieces[0]
    # every expression is one operand: ``a or b ~ c`` would read as ``a or (b ~ c)``
    return " ~ ".join(x if x.startswith('"') and x.endswith('"') and "{{" not in x and x.count('"') == 2 else "(%s)" % x
                      for x in pieces) or '""'


def _take(text: str, pattern: str):
    """(match or None, *text* without it)."""
    found = re.search(pattern, text)
    return (found, text[:found.start()] + text[found.end():]) if found else (None, text)


def _values(filename: str, entry: str):
    """The values the shared part takes for *entry*, or ``None`` when the entry holds anything the part does not say."""
    kind = {"delete_collection.json": "delete-collection", "create_collection.json": "create-collection",
            "optimize.json": "optimize"}[filename]
    values = {}
    task, rest = _take(entry, r'"name"\s*:\s*' + _STRING + r'\s*,')
    if task:
        values["task_name"] = _expression(task[1])
    operation, rest = _take(rest, r'"operation-type"\s*:\s*"%s"\s*,?' % kind)
    if not operation:
        return None
    if filename == "optimize.json":
        if _TIMEOUT not in rest:
            return None
        rest = rest.replace(_TIMEOUT, "")
        rest = rest.replace('{% if max_segments is defined %},', "").replace('"max-segments": {{ max_segments }}{% endif %}', "")
        collection, rest = _take(rest, r'"collection"\s*:\s*' + _STRING + r'\s*,?')
        if collection:
            values["optimized_collection"] = _expression(collection[1])
    else:
        conditional_set, rest = _take(rest, _CONDITIONAL_SET.pattern)
        if conditional_set:
            flag, named = conditional_set[1], _expression(conditional_set[2])
            values["configset_name"] = ('%s | default(none)' % flag if named == flag else
                                        '(%s) if %s is defined else none' % (named, flag))
        else:
            # the config set of a collection that has one of its own name, written as a plain string
            plain_set, rest = _take(rest, r'"configset"\s*:\s*' + _STRING + r'\s*,')
            if plain_set:
                values["configset_name"] = _expression(plain_set[1])
        collection, rest = _take(rest, r'"collection"\s*:\s*' + _STRING + r'\s*,?')
        if not collection:
            return None
        values["collection_name"] = _expression(collection[1])
        if filename == "delete_collection.json":
            for fixed in (r'"delete-configset"\s*:\s*true\s*,?', r'"ignore-missing"\s*:\s*true\s*,?'):
                found, rest = _take(rest, fixed)
                if not found:
                    return None
        else:
            branch, rest = _take(rest, _CONDITIONAL_PATH.pattern + r'\s*,?')
            if branch:
                values["configset_path"] = '"%s" if %s else "%s"' % (branch[2], branch[1], branch[3])
            else:
                path, rest = _take(rest, r'"configset-path"\s*:\s*' + _STRING + r'\s*,?')
                if not path:
                    return None
                values["configset_path"] = _expression(path[1])
            shards, rest = _take(rest, r'"num-shards"\s*:\s*\{\{\s*num_shards \| default\(1\)\s*\}\}\s*,?')
            replicas, rest = _take(rest, r'"replication-factor"\s*:\s*\{\{\s*replication_factor \| default\((\d+)\)\s*\}\}')
            if not (shards and replicas):
                return None
            if replicas[1] != "1":
                values["replication_factor"] = "replication_factor | default(%s)" % replicas[1]
    if re.sub(r'"operation"\s*:|[\s{},]', "", rest):
        return None
    return values


# the parameters of each shared part and what a part that does not mention one passes; a shared part reads nothing else by these names,
# so that a variable set further out reaches it only where the converter's own part read that variable
_PARAMETERS = {"check_cluster_health.json": {},
               "delete_collection.json": {"task_name": '""', "collection_name": None, "configset_name": "none"},
               "create_collection.json": {"task_name": '""', "collection_name": None, "configset_name": "none", "configset_path": None},
               "optimize.json": {"task_name": '""', "optimized_collection": '""'}}


def _call(filename: str, values: dict) -> str:
    """The collect of the shared part with *values*, the expressions of the part it stands for; ``PATH`` is where the part is from the
    file that collects it."""
    collect = '{{ benchmark.collect(parts="PATH/%s") }}' % filename
    passed = ["%s=%s" % (name, values.get(name, absent)) for name, absent in _PARAMETERS[filename].items()]
    passed += ["%s=%s" % (name, value) for name, value in values.items() if name not in _PARAMETERS[filename]]
    if not passed:
        return collect
    return "{%% with\n    %s\n  %%}\n  %s\n  {%% endwith %%}" % (",\n    ".join(passed), collect)


def _calls(filename: str, text: str):
    """The text that stands for the part *text* by calling the shared one, and how many entries it has; ``None`` for a part of its
    own."""
    if filename == "check_cluster_health.json":
        return (_call(filename, {}), 1) if json.loads(text) == json.loads(SHARED[filename]) else None
    spans = sorted((a, b) for a, b in object_spans(text).items())
    top = [(a, b) for a, b in spans if not any(x < a and b < y for x, y in spans)]
    between = "".join(text[b:a2] for (_, b), (a2, _) in zip(top, top[1:]))
    if not top or re.sub(r"[\s,]", "", text[:top[0][0]] + between + text[top[-1][1]:]):
        return None
    calls = []
    for a, b in top:
        values = _values(filename, text[a:b])
        if values is None:
            return None
        calls.append(_call(filename, values))
    return ",\n".join(calls), len(calls)


def _glob_references(output_dir: str) -> list:
    """The absolute patterns of the ``benchmark.collect`` references of the output that name more than one file."""
    patterns = []
    for path in files_under(output_dir, skip=NOT_REWRITTEN):
        for found in re.finditer(r'benchmark\.collect\(\s*parts="([^"]*[*?\[][^"]*)"', read_text(path)):
            patterns.append(os.path.abspath(os.path.join(os.path.dirname(path), found[1])))
    return patterns


def share_common_parts(output_dir: str, issues: list, beside: str = None):
    """Write the shared parts to ``../common_operations`` and let the workload call them. A part with one entry is called where it was
    collected; one with several keeps its file, which then lists the calls.

    A shared part that is there already with other text is left alone, and the workload keeps its own. ``beside`` is the folder of the
    shared parts to compare with, when the output is being put together somewhere else first."""
    own = os.path.join(output_dir, "common_operations")
    shared = os.path.join(os.path.dirname(os.path.abspath(output_dir)), "common_operations")
    folder = beside or shared
    # the folder beside the output may be a checkout of the workloads this was converted from: its own files are not touched
    others = sorted(name for name in os.listdir(folder) if name not in SHARED) if os.path.isdir(folder) else []
    if others:
        issues.append(f"common_operations: the folder beside the workload holds other files ({', '.join(others[:3])}), so the workload "
                      "keeps its own setup steps; give --output-path in a folder of its own to share them")
        return
    globs = _glob_references(output_dir)

    def placed(text: str, path: str) -> str:
        return text.replace('parts="PATH/', 'parts="%s/' % os.path.relpath(shared, os.path.dirname(os.path.abspath(path))).replace(os.sep, "/"))

    inline, removed, moved = {}, [], []
    for filename, text in SHARED.items():
        path = os.path.join(own, filename)
        if not os.path.isfile(path):
            continue
        try:
            made = _calls(filename, read_text(path))
        except ValueError:
            made = None
        if made is None:
            issues.append(f"common_operations/{filename}: not of the shared form, so the workload keeps its own")
            continue
        target = os.path.join(shared, filename)
        there = os.path.join(beside, filename) if beside else target
        if os.path.isfile(there) and read_text(there) != text:
            issues.append(f"common_operations/{filename}: the shared part beside the workload differs, so the workload keeps its own")
            continue
        os.makedirs(shared, exist_ok=True)
        write_text(target, text)
        calls, count = made
        # a part that a glob collects keeps its file, which then holds the calls, since nothing could rewrite the glob
        if count == 1 and not any(fnmatch.fnmatch(os.path.abspath(path), pattern) for pattern in globs):
            inline[os.path.abspath(path)] = calls
            os.remove(path)
            removed.append(os.path.relpath(path, output_dir))
        else:
            write_text(path, placed(calls, path) + "\n")
        moved.append(filename)
    if moved:
        issues.append("common_operations: the setup steps (" + ", ".join(moved) + ") are called from ../common_operations, which has to "
                      "be copied with the workload")
        removed_parts.extend(removed)
    if not inline:
        return
    reference = re.compile(r'\{\{\s*benchmark\.collect\(parts="([^"]+)"\)\s*\}\}')
    for path in files_under(output_dir, skip=NOT_REWRITTEN):
        text = read_text(path)

        def replace(found):
            # only a reference that leads to a part that was moved: paths are read from the file that holds them
            target = os.path.abspath(os.path.join(os.path.dirname(path), found[1]))
            return placed(inline[target], path) if target in inline else found[0]

        replaced = reference.sub(replace, text)
        if replaced != text:
            write_text(path, replaced)
