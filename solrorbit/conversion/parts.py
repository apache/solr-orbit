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

"""The setup fragments and tasks written the way solr-orbit-workloads writes them."""

import os
import re
from .state import configset_name, reindex_targets
from .jinja_text import object_spans
from .textfiles import NOT_REWRITTEN, files_under, read_text, write_text


# The two shared parts of a converted workload in Solr's terms: the cluster state read for a health check, and an optimize alone
_CHECK_CLUSTER_HEALTH_PART = """{
  "name": "check-cluster-health",
  "operation": {
    "operation-type": "raw-request",
    "method": "GET",
    "path": "/solr/admin/collections?action=CLUSTERSTATUS&wt=json"
  }
}
"""


_OPTIMIZE_PART = """{
  "operation": {
    "operation-type": "optimize",
    "request-timeout": {{ request_timeout | default(60) | tojson }}{% if max_segments is defined %},
    "max-segments": {{ max_segments }}{% endif %}
  }
}
"""


def write_workloads_parts(output_dir: str, issues: list):
    """
    Write the cluster-health and force-merge parts of a converted workload for Solr.

    Upstream waits for the cluster to be green, which a Solr collection creation already is when it returns, and after a
    force-merge refreshes and waits for merges, which Solr's synchronous optimize has finished. A part that is not the
    converted upstream one is left as it is.
    """
    parts = os.path.join(output_dir, "common_operations")
    for filename, marker, text, said in (
        ("check_cluster_health.json", '"operation-type": "cluster-health"', _CHECK_CLUSTER_HEALTH_PART,
         "check-cluster-health reads the cluster state and does not wait for a status: a Solr collection creation has returned when it is read"),
        ("force_merge.json", '"operation-type": "wait-for-merges"', _OPTIMIZE_PART,
         "the force-merge part is an optimize alone: Solr's optimize returns when the merge is done, "
         "so the refresh and the wait for merges that follow it upstream are left out"),
    ):
        path = os.path.join(parts, filename)
        if os.path.isfile(path):
            with open(path, encoding="utf-8") as f:
                if marker not in f.read():
                    continue
            write_text(path, text)
            issues.append(f"{filename}: {said}")


# The setup fragments of OpenSearch's common_operations under the names solr-orbit-workloads gives them
_SOLR_SETUP_PART_NAMES = {"create_index.json": "create_collection.json", "delete_index.json": "delete_collection.json",
                          "force_merge.json": "optimize.json"}


def rename_setup_parts(output_dir: str, issues: list):
    """Name the fragments of ``common_operations`` after what Solr calls them, and every place that names a fragment."""
    parts = os.path.join(output_dir, "common_operations")
    if not os.path.isdir(parts):
        return
    renamed = {old: new for old, new in _SOLR_SETUP_PART_NAMES.items()
               if os.path.isfile(os.path.join(parts, old)) and not os.path.exists(os.path.join(parts, new))}
    if not renamed:
        return
    for old, new in renamed.items():
        os.replace(os.path.join(parts, old), os.path.join(parts, new))
    pattern = re.compile(r"(?<![\w.-])(" + "|".join(re.escape(old) for old in renamed) + r")(?![\w-])")
    for path in files_under(output_dir, (".json", ".md")):
        text = read_text(path)
        replaced = pattern.sub(lambda m: renamed[m.group(1)], text)
        if replaced != text:
            write_text(path, replaced)
    issues[:] = [pattern.sub(lambda m: renamed[m.group(1)], issue) if isinstance(issue, str) else issue for issue in issues]


_CHECK_CLUSTER_HEALTH_TASK = ('{"name": "check-cluster-health", "operation": {"operation-type": "raw-request", "method": "GET", '
                              '"path": "/solr/admin/collections?action=CLUSTERSTATUS&wt=json"}}')


# the request timeout the shared force-merge part gives, for a force-merge that upstream names by its type and gives none
_RAW_REQUEST_TIMEOUT = "{{ request_timeout | default(60) | tojson }}"


# the request-timeout of an optimize, as upstream gives it: a number, or a parameter with a number as its default
_OPTIMIZE_TIMEOUT_VALUE = re.compile(
    r'("operation-type"\s*:\s*"optimize"(?:(?!"operation-type"|"request-timeout").){0,200}?'
    r'"request-timeout"\s*:\s*)(?:(?P<number>\d+)|\{\{\s*(?P<name>\w+) \| default\((?P<default>\d+)\)(?: \| tojson)?\s*\}\})(?![\w.])',
    re.DOTALL)


def _optimize_timeout(match):
    name, number = match.group("name"), match.group("number") or match.group("default")
    if name == "request_timeout" and number == "60":
        # the 60 seconds the shared part gives every raw request: a merge of a large index needs longer
        number = "600"
    if name in (None, "request_timeout"):
        return match.group(1) + "{{ optimize_timeout | default(request_timeout | default(%s)) | tojson }}" % number
    # a parameter of upstream's own keeps its place before request_timeout
    return match.group(1) + "{{ optimize_timeout | default(%s | default(request_timeout | default(%s))) | tojson }}" % (name, number)


def lengthen_optimize_timeout(output_dir: str):
    """Let one parameter chain set the request timeout of every optimize, and give one that upstream allows 60 seconds the time a merge needs.

    The answer of an optimize comes when the merge is done: 20 million documents merged to one segment took 216 seconds. Upstream names the
    wait differently from workload to workload (a number, ``request_timeout``, a parameter of its own), so a run that wants a longer wait
    would have to know which. ``optimize_timeout`` sets the optimize alone, ``request_timeout`` all requests, and a parameter of upstream's
    own still comes first; with none of them given, upstream's number stays, except that 60 seconds becomes 600."""
    for path in files_under(output_dir, skip=NOT_REWRITTEN):
        text = read_text(path)
        new_text = _OPTIMIZE_TIMEOUT_VALUE.sub(_optimize_timeout, text)
        if new_text != text:
            write_text(path, new_text)


def _optimize_operation(collection, timeout):
    """The force-merge a procedure spells out, as Solr runs it. ``timeout`` is the request timeout upstream gave it (a number or a
    Jinja2 expression), which an optimize that rewrites a large index needs: the answer comes when the merge is done."""
    named = f', "collection": {collection}' if collection else ""
    limit = f', "request-timeout": {timeout}' if timeout else ""
    return f'{{"operation-type": "optimize"{named}{limit}{{% if max_segments is defined %}}, "max-segments": {{{{ max_segments }}}}{{% endif %}}}}'


# the task after a force merge is named after a commit by the time this runs: the rename of refresh-after-* comes first
_AFTER_FORCE_MERGE_TASKS = ("commit-after-force-merge", "refresh-after-force-merge", "wait-until-merges-finish")


def _defined_operation_names(output_dir: str) -> set:
    """The names of the operations the converted workload defines (its operations files and workload.json), as opposed to a task named alike."""
    names = set()
    paths = [os.path.join(output_dir, "workload.json")]
    folder = os.path.join(output_dir, "operations")
    if os.path.isdir(folder):
        paths += [os.path.join(root, name) for root, _dirs, files in os.walk(folder) for name in files if name.endswith(".json")]
    for path in paths:
        if not os.path.isfile(path):
            continue
        text = read_text(path)
        for start, end in object_spans(text).items():
            head = text[start:end]
            head = head[:head.find("{", 1)] if "{" in head[1:] else head
            name = re.search(r'"name"\s*:\s*"([^"]+)"', head)
            if name and '"operation-type"' in head:
                names.add(name.group(1))
    return names


def write_workloads_tasks(output_dir: str, issues: list):
    """
    The same forms as ``write_workloads_parts`` for the tasks a test procedure writes inline.

    The cluster-health task, the force-merge operation (it keeps the request timeout upstream gives it, a parameter of its own
    is the segment count) and the refresh and the wait for merges after it. Textual, like the exclusions, because Jinja2 keeps the file from being parsed.
    """
    folder = os.path.join(output_dir, "test_procedures")
    if not os.path.isdir(folder):
        return
    defined = _defined_operation_names(output_dir)
    # a part can sit in a folder of its own (test_procedures/common/schedule.json), like the fragments the conversion reads
    for entry in sorted(os.path.relpath(os.path.join(root, name), folder) for root, _dirs, names in os.walk(folder) for name in names):
        if not entry.endswith(".json"):
            continue
        path = os.path.join(folder, entry)
        text = read_text(path)
        spans = object_spans(text)
        edits = []   # (start, end, replacement or None to remove the task)
        for start, end in spans.items():
            body = text[start:end]
            head = body[:body.find("{", 1)] if "{" in body[1:] else body
            name = re.search(r'"name"\s*:\s*"([^"]+)"', head)
            inner = any(start < s2 and e2 <= end for s2, e2 in spans.items())
            if name and (name.group(1) == "check-cluster-health" or name.group(1).startswith("check-cluster-health-")) \
                    and '"operation-type": "cluster-health"' in body:
                # a task named after the step it precedes (check-cluster-health-before-index-creation) keeps its name
                edits.append((start, end, _CHECK_CLUSTER_HEALTH_TASK.replace('"check-cluster-health"', '"%s"' % name.group(1), 1),
                              "the %s task" % name.group(1)))
            elif name and name.group(1) in _AFTER_FORCE_MERGE_TASKS and ('"operation-type": "wait-for-merges"' in body
                                                                         or '"operation-type": "commit"' in body):
                edits.append((start, end, None, f"the {name.group(1)} task"))
            elif re.match(r'\{\s*"operation-type"\s*:\s*"optimize"', body) and not inner and "request-timeout" in body:
                collection = re.search(r'"collection"\s*:\s*("(?:[^"\\]|\\.)*")', body)
                timeout = re.search(r'"request-timeout"\s*:\s*(\d+|\{\{.*?\}\})', body)
                edits.append((start, end, _optimize_operation(collection and collection.group(1), timeout and timeout.group(1)),
                              "the optimize operation"))
            elif not inner and "force-merge" not in defined and (bare := re.match(r'\{[^{}]*?("operation"\s*:\s*)"force-merge"', body)):
                # a task that names the operation by its type, which no workload defines: it has no request timeout of its own
                end_of_name = bare.end()
                edits.append((start + bare.start(1), start + end_of_name,
                              '"operation": ' + _optimize_operation(None, _RAW_REQUEST_TIMEOUT), "the force-merge task named by its type"))
        if not edits:
            continue
        for start, end, new, _what in sorted(edits, reverse=True):
            if new is None:
                after = re.match(r"\s*,", text[end:])
                if after:
                    end += after.end()
                else:
                    before = re.search(r",\s*$", text[:start])
                    start = before.start() if before else start
                text = text[:start] + text[end:]
            else:
                text = text[:start] + new + text[end:]
        write_text(path, text)
        issues.extend(f"{entry}: {what} written as in the shared parts" for *_rest, what in sorted(edits))


def add_reindex_target(output_dir: str, issues: list):
    """Put the deletion and the creation of the destination of a reindex in front of its task: no other procedure declares it, so nothing
    else makes it, and a second run starts from an empty one."""
    if not reindex_targets:
        return
    prefix = "{{ collection_prefix | default('') }}"
    # the procedures sit in files of test_procedures/, or in workload.json itself
    found = [("workload.json", os.path.join(output_dir, "workload.json"))]
    found += [(entry, os.path.join(root, entry)) for root, _dirs, names in os.walk(os.path.join(output_dir, "test_procedures"))
              for entry in names if entry.endswith(".json")]
    for entry, path in found:
        if not os.path.isfile(path):
            continue
        text = read_text(path)
        spans = object_spans(text)
        done = False
        for start in sorted(spans, reverse=True):
            body = text[start:spans[start]]
            task = re.match(r'\{\s*"name"\s*:\s*"([^"]+)"\s*,\s*"operation"\s*:\s*\{\s*"operation-type"\s*:\s*"streaming-expression"', body)
            if not task or task.group(1) not in reindex_targets:
                continue
            dest, first = reindex_targets[task.group(1)]
            steps = (
                '{"name": "delete-collection-%(d)s", "operation": {"operation-type": "delete-collection", "collection": "%(p)s%(d)s", '
                '"delete-configset": true, "ignore-missing": true}},\n        '
                '{"name": "create-collection-%(d)s", "operation": {"operation-type": "create-collection", "collection": "%(p)s%(d)s", '
                '"configset": "%(p)s%(d)s", "configset-path": "configsets/%(f)s", "num-shards": {{ num_shards | default(1) }}, '
                '"replication-factor": {{ replication_factor | default(1) }}}},\n        ') % {"d": dest, "p": prefix, "f": configset_name(first)}
            text = text[:start] + steps + text[start:]
            done = True
        if done:
            write_text(path, text)
            issues.append(f"{entry}: the destination of the reindex is deleted and created before it, from the config set of its first source")
