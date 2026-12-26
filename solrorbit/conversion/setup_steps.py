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

"""The setup steps of a procedure (delete, create, health, refresh, force-merge) rewritten for the collections of the workload."""

import json
import re
from .state import configset_name, declared_collections, conversion_setup
from .jinja_text import OPTIONAL, object_spans, jinja_raw, unquote_raw
from .textfiles import files_under, NOT_REWRITTEN, read_text, write_text


def index_default(text: str, setting: str):
    """The default an OpenSearch index body states for number_of_shards / number_of_replicas, or None."""
    m = re.search(rf'"(?:index\.)?{setting}"\s*:\s*(?:\{{\{{\s*{setting}\s*\|\s*default\((\d+)\)\s*\}}\}}|(\d+))', text)
    return int(m.group(1) or m.group(2)) if m else None


def setup_operation(op_type: str, collection: str = None, configset: str = None):
    """The setup step solr-orbit-workloads writes for delete-index, create-index or a bare refresh; None without one collection."""
    c = collection or conversion_setup["collection"]
    if not c:
        return None
    # Solr keeps the config it loaded under a config set's name, so a config set that is deleted and uploaded again with other
    # content under the same name is served from that cache; a sorted index therefore has a config set name of its own,
    # written only in the procedure that passes `configset_name`, so the other procedures keep the collection's own.
    # With several collections each one has its own config set, so a procedure names a suffix for all of them instead.
    several = not conversion_setup["collection"]
    name = ({OPTIONAL + "configset": jinja_raw(configset_name(c) + "{{ configset_suffix }}" if several else "{{ configset_name }}")}
            if conversion_setup["sorted"] else {})
    # a collection that another workload declares too has a config set named after this one, which the runner does not guess from the collection
    if configset_name(c) != c:
        # a sorted procedure names its config set, and the others (which do not define the parameter) keep the one named after the workload
        name = {"configset": "{{ configset_name | default('%s') }}" % configset_name(c)} if conversion_setup["sorted"] and not several \
            else {"configset": configset_name(c)} if not conversion_setup["sorted"] else name
    if op_type == "delete-index":
        return {"operation-type": "delete-collection", "collection": c, **name, "delete-configset": True, "ignore-missing": True}
    if op_type == "create-index":
        # a procedure that sorts the index names its own config set in `configset_path`
        path = ("configsets/%s{{ configset_suffix | default('') }}" if several else "{{ configset_path | default('configsets/%s') }}") % configset_name(c) \
            if conversion_setup["sorted"] else f"configsets/{configset_name(configset or c)}"
        return {"operation-type": "create-collection", "collection": c, **name, "configset-path": path,
                "num-shards": jinja_raw("{{ num_shards | default(%d) }}" % conversion_setup["shards"]),
                "replication-factor": jinja_raw("{{ replication_factor | default(%d) }}" % (conversion_setup["replicas"] + 1))}
    if op_type == "refresh":
        return {"operation-type": "commit", "collection": c}
    return None


def setup_per_collection(items: list) -> list:
    """Spell a bare delete or create step out once per declared collection.

    OpenSearch's ``create-index`` with no index creates every index the workload declares. Solr Orbit's bare
    ``delete-collection`` and ``create-collection`` act on the first collection only (their param sources say a workload
    with several runs one step each), so a workload that declares several gets one explicit step for each.
    """
    if len(declared_collections) < 2:
        return items
    result = []
    for item in items:
        op = item.get("operation") if isinstance(item, dict) else None
        op_type = op.get("operation-type") if isinstance(op, dict) else op
        bare = op_type in ("delete-collection", "create-collection") and (not isinstance(op, dict) or "collection" not in op)
        if not bare or set(item) != {"operation"}:
            result.append(item)
            continue
        upstream = "delete-index" if op_type == "delete-collection" else "create-index"
        # a procedure cannot hold two tasks of one name, so each is named after its collection
        result.extend({"name": f"{op_type}-{c}", "operation": setup_operation(upstream, c)} for c in declared_collections)
    return result


_BARE_STEP = re.compile(
    r'\{\s*(?:"name"\s*:\s*"([^"]*)"\s*,\s*)?"operation"\s*:\s*'
    r'(?:"(commit|optimize|wait-for-merges)"|\{\s*"operation-type"\s*:\s*"(commit|optimize|wait-for-merges)")')


def _per_collection_tasks(text: str) -> str:
    """Write each task of a bare ``commit``, ``optimize`` or ``wait-for-merges`` once per declared collection.

    OpenSearch's refresh, force merge and the wait for merges with no index act on every index; Solr Orbit's act on the one
    collection they name and refuse ``_all``, so a workload that declares several gets one task for each, named after it.
    """
    if len(declared_collections) < 2:
        return text
    spans = object_spans(text)
    for start in sorted(spans, reverse=True):
        end = spans[start]
        task = text[start:end]
        found = _BARE_STEP.match(task)
        if not found or '"collection"' in task:
            continue
        name, op_type = found.group(1), found.group(2) or found.group(3)
        copies = []
        for c in declared_collections:
            copy = task
            if name is not None:
                copy = copy.replace(f'"name": "{name}"', f'"name": "{name}-{c}"', 1) if f'"name": "{name}"' in copy \
                    else re.sub(r'"name"\s*:\s*"[^"]*"', f'"name": "{name}-{c}"', copy, count=1)
            else:
                copy = '{"name": "%s-%s", ' % (op_type, c) + copy[1:].lstrip()
            if found.group(2):
                copy = re.sub(r'"operation"(\s*):(\s*)"%s"' % op_type,
                              lambda m, c=c: '"operation"%s:%s{"operation-type": "%s", "collection": "%s"}' % (m.group(1), m.group(2), op_type, c),
                              copy, count=1)
            else:
                copy = re.sub(r'"operation-type"(\s*):(\s*)"%s"' % op_type,
                              lambda m, c=c: '"operation-type"%s:%s"%s", "collection": "%s"' % (m.group(1), m.group(2), op_type, c),
                              copy, count=1)
            copies.append(copy)
        text = text[:start] + ",\n".join(copies) + text[end:]
    return text


def write_tasks_per_collection(output_dir: str):
    """Apply _per_collection_tasks to the workload file, the shared parts and the test procedures."""
    if len(declared_collections) < 2:
        return
    for path in files_under(output_dir, skip=NOT_REWRITTEN):
        text = read_text(path)
        new_text = _per_collection_tasks(text)
        if new_text != text:
            write_text(path, new_text)


def commit_task_name(name):
    """Upstream names the task that follows a bulk load or a force merge refresh-after-*; the step is a Solr commit."""
    return "commit-" + name[len("refresh-"):] if isinstance(name, str) and name.startswith("refresh-after-") else name


def is_refresh(op) -> bool:
    """An upstream refresh step, written as a bare operation name or as an object with the operation type."""
    return op == "refresh" or (isinstance(op, dict) and op.get("operation-type") == "refresh")


def setup_text(text: str) -> str:
    """Text form of _setup_in_place, for a fragment Jinja2 keeps from being parsed: a bare refresh or delete-index."""
    for name in ("refresh", "delete-index"):
        setup = setup_operation(name)
        if setup:
            text = re.sub(rf'"operation"(\s*):(\s*)"{name}"',
                          lambda m, setup=setup: '"operation"' + m.group(1) + ":" + m.group(2) + unquote_raw(json.dumps(setup)), text)
    # the task named after a refresh, when the operation that follows its name is a refresh (or already a commit)
    text = re.sub(r'("name"\s*:\s*)"refresh-(after-[^"]*)"(\s*,\s*"operation"\s*:\s*(?:"(?:refresh|commit)"|\{[^{}]*?"operation-type"\s*:\s*"(?:refresh|commit)"))',
                  r'\1"commit-\2"\3', text)
    text = re.sub(r'("operation"\s*:\s*)"refresh"', r'\1"commit"', text)
    return re.sub(r'("operation-type"\s*:\s*)"refresh"', r'\1"commit"', text)


def setup_in_place(node):
    """Replace setup steps written as a bare operation name ("operation": "refresh") inside a parsed fragment."""
    if isinstance(node, list):
        for item in node:
            setup_in_place(item)
    elif isinstance(node, dict):
        op = node.get("operation")
        was_refresh = is_refresh(op)
        if isinstance(op, str):
            replacement = setup_operation(op)
            if replacement:
                node["operation"] = replacement
            elif op == "refresh":
                node["operation"] = "commit"
        elif isinstance(op, dict) and op.get("operation-type") == "create-index" and set(op) <= {"operation-type", "settings", "index"}:
            # a create-index written out in the procedure, with settings of its own (often a Jinja2 block, a placeholder once parsed):
            # Solr's create-collection reads no index settings, so the step is the same one a bare create-index becomes
            replacement = setup_operation("create-index", op.get("index"))
            if replacement:
                node["operation"] = replacement
        elif was_refresh:
            op["operation-type"] = "commit"
        if was_refresh:
            # the step names its target as a collection, whether the index sits on the task or on the operation
            for holder in (node, op if isinstance(op, dict) else {}):
                if "index" in holder and "collection" not in holder:
                    holder["collection"] = holder.pop("index")
        if was_refresh and "name" in node:
            node["name"] = commit_task_name(node["name"])
        for value in node.values():
            if isinstance(value, (list, dict)):
                setup_in_place(value)
