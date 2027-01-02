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

"""The sort order and the commit settings an index is created with, carried into variants of its config set."""

import json
import os
import re
import shutil
from .field import normalize_field_name
from .state import configset_name, declared_collections, excluded_procedures, conversion_setup
from .jinja_text import closing_brace, object_spans
from .textfiles import files_under, read_text, write_text


def declares_index_sort(source_dir: str) -> bool:
    """Whether a file of the workload asks for a sorted index (``index.sort.field``)."""
    for file_path in files_under(source_dir):
        root = os.path.dirname(file_path)
        entry = os.path.basename(file_path)
        try:
            with open(os.path.join(root, entry), encoding="utf-8") as f:
                if "index.sort.field" in f.read():
                    return True
        except (OSError, UnicodeDecodeError):
            continue
    return False


_INDEX_SETTINGS_WITH = re.compile(r"\{%\s*with\s+default_index_settings\s*=\s*(?=\{)")


# Index settings that change where documents go when the index is sorted; none of them has a counterpart in the merge policy
_UNCARRIED_SORT_SETTINGS = ("index.sort.missing", "index.sort.mode")


_DELETE_BEFORE_SORT = re.compile(
    r'(?P<delete>\{\{\s*benchmark\.collect\(parts="[^"]*delete_index\.json"\)\s*\}\},?)(?P<gap>\s*)'
    r'(?P<block>\{%\s*with\s+default_index_settings\s*=[^%]*configset_name="(?P<name>[^"]+)")')

# the delete step of a collection written out in the procedure, which takes `configset_name` when the procedure has one
_LITERAL_DELETE = re.compile(
    r'\{\s*"operation"\s*:\s*\{"operation-type": "delete-collection", "collection": "(?P<collection>[^"]+)", '
    r'\{% if configset_name is defined %\}[^\n]*\}\s*\}')


_VARIANT_BLOCK = re.compile(r'\{%\s*with\s+default_index_settings\s*=[^%]*configset_name="(?P<name>[^"]+)"')


def _name_config_set_in_delete_steps(text: str) -> str:
    """Give each delete step the config set the create step after it uploads, so that a second run finds none left.

    The delete step stands just before the block that names the config set, or further up in the same procedure with other
    steps between them.
    """
    text = _DELETE_BEFORE_SORT.sub(lambda m: '{% with configset_name="' + m.group("name") + '" %}' + m.group("delete")
                                   + "{% endwith %}" + m.group("gap") + m.group("block"), text)
    wraps = {}
    for block in _VARIANT_BLOCK.finditer(text):
        name = block.group("name")
        earlier = [d for d in _LITERAL_DELETE.finditer(text, 0, block.start())
                   if name.startswith(configset_name(d.group("collection")) + "_") and '"schedule"' not in text[d.end():block.start()]]
        if earlier and not text[:earlier[-1].start()].endswith('%}'):
            wraps[earlier[-1].span()] = name
    for (start, end), name in sorted(wraps.items(), reverse=True):
        text = text[:start] + '{% with configset_name="' + name + '" %}' + text[start:end] + "{% endwith %}" + text[end:]
    return text


_MERGE_POLICY = ('    <mergePolicyFactory class="org.apache.solr.index.SortingMergePolicyFactory">\n'
                 '      <str name="sort">%s</str>\n    </mergePolicyFactory>\n')


def _schema_sorts(schema: str, field: str) -> bool:
    """Whether the schema declares the field with doc values, which an index sort needs."""
    found = re.search(rf'<field\s+name="{re.escape(field)}"[^>]*?(?:type="(?P<type>[^"]+)")[^>]*>', schema)
    if not found:
        return False
    if re.search(r'docValues="true"', found.group(0)):
        return True
    kind = re.search(rf'<fieldType\s+name="{re.escape(found.group("type"))}"[^>]*docValues="true"', schema)
    return bool(kind)


def _literal_setting(body: str, key: str):
    """(found, value) of a setting written as a JSON string or list of strings; value is None when it holds a Jinja2 expression."""
    found = re.search(r'"%s"\s*:\s*(\[[^\]]*\]|"[^"]*")' % re.escape(key), body)
    if not found:
        return False, None
    raw = found.group(1)
    if "{{" in raw or "{%" in raw:
        return True, None
    value = json.loads(raw)
    return True, [value] if isinstance(value, str) else value


def _enclosing_procedure(text: str, spans: dict, position: int):
    """Name of the innermost object around *position* that holds a ``schedule``, i.e. the test procedure it is written in."""
    best = None
    for start, end in spans.items():
        if start < position < end and '"schedule"' in text[start:end] and (best is None or start > best[0]):
            best = (start, end)
    if best is None:
        return None
    head = text[best[0]:best[1]]
    head = head[:head.find("{", 1)] if "{" in head[1:] else head
    found = re.search(r'"name"\s*:\s*"([^"]+)"', head)
    return found.group(1) if found else None


def sort_indexes(output_dir: str, issues: list, source_dir: str = None):
    """
    Give each procedure that asks OpenSearch for a sorted index (``index.sort.field`` and ``index.sort.order`` in its index
    settings) a config set whose merge policy sorts the index the same way, and name it in the procedure's ``configset_path``.

    OpenSearch sets the sort on the index writer; Solr's SortingMergePolicyFactory does the same through
    IndexWriterConfig.setIndexSort. A procedure whose sort cannot be carried over (a sort field without doc values, settings
    that are not plain values, ``index.sort.missing`` or ``index.sort.mode``, a config set with a merge policy of its own)
    is left out and the reason is reported: run on an unsorted collection it would measure something else and still succeed.
    """
    collection = conversion_setup["collection"]
    # with several collections every one is sorted the same way, each through a config set of its own named by a suffix
    all_collections = [c for c in ([collection] if collection else declared_collections)
                       if os.path.isfile(os.path.join(output_dir, "configsets", configset_name(c), "schema.xml"))]
    schemas = {}
    for c in all_collections:
        schemas[c] = read_text(os.path.join(output_dir, "configsets", configset_name(c), "schema.xml"))
    made = {}
    candidates = [(root, entry) for root, _dirs, files in os.walk(os.path.join(output_dir, "test_procedures")) for entry in files]
    candidates.append((output_dir, "workload.json"))  # procedures written in the workload itself
    for root, entry in candidates:
        path = os.path.join(root, entry)
        if not os.path.isfile(path):
            continue
        text = read_text(path)
        spans = object_spans(text)
        edits = []

        def refuse(position, why):
            procedure = _enclosing_procedure(text, spans, position)
            if procedure:
                excluded_procedures[procedure] = f"its index sort was not applied: {why}"
                issues.append(f"procedure '{procedure}' is left out: its index sort was not applied: {why}")
            else:
                issues.append(f"{entry}: the index sort was not applied: {why}")

        for opening in _INDEX_SETTINGS_WITH.finditer(text):
            start = opening.end()
            end = closing_brace(text, start)
            if end is None:
                continue
            body = text[start:end]
            has_field, fields = _literal_setting(body, "index.sort.field")
            if not has_field:
                continue
            if not schemas:
                refuse(start, "the workload has no collection whose config set could be sorted")
                continue
            # a create step with no collection sets up every declared one, and each is sorted the same way
            collections = all_collections
            if fields is None:
                refuse(start, "the sort field is not a plain value")
                continue
            has_order, orders = _literal_setting(body, "index.sort.order")
            if has_order and orders is None:
                refuse(start, "the sort order is not a plain value")
                continue
            orders = (orders or [])
            orders = (orders + ["asc"] * len(fields))[:len(fields)]
            uncarried = [k for k in _UNCARRIED_SORT_SETTINGS if f'"{k}"' in body]
            names = [normalize_field_name(name) for name in fields]
            no_doc_values = sorted({n for n in names for c in collections if not _schema_sorts(schemas[c], n)})
            if uncarried:
                refuse(start, f"{uncarried} have no counterpart in the merge policy")
                continue
            if no_doc_values or any(o not in ("asc", "desc") for o in orders):
                refuse(start, f"{no_doc_values} are not fields with doc values" if no_doc_values else "the order is not asc or desc")
                continue
            sort = ",".join(f"{n} {o}" for n, o in zip(names, orders))
            key = (sort, tuple(collections))
            if key not in made:
                suffix = "_sorted" + (f"_{len(made) + 1}" if made else "")
                targets = []
                for c in collections:
                    config = os.path.join(output_dir, "configsets", configset_name(c), "solrconfig.xml")
                    solrconfig = read_text(config)
                    if "<indexConfig>" not in solrconfig or "mergePolicyFactory" in solrconfig:
                        refuse(start, f"the config set of {c} has a merge policy of its own" if not collection
                               else "the config set has a merge policy of its own")
                        break
                    targets.append((c, solrconfig))
                else:
                    for c, solrconfig in targets:
                        target = os.path.join(output_dir, "configsets", configset_name(c) + suffix)
                        shutil.copytree(os.path.join(output_dir, "configsets", configset_name(c)), target)
                        write_text(os.path.join(target, "solrconfig.xml"), solrconfig.replace("<indexConfig>", "<indexConfig>\n" + _MERGE_POLICY % sort, 1))
                        issues.append(f"config set {configset_name(c) + suffix}: the merge policy sorts the index by {sort}, as {entry} asks")
                    made[key] = suffix
                if key not in made:
                    continue
            closing = text.index("%}", end)
            if collection:
                name = configset_name(collection) + made[key]
                edits.append((closing, f', configset_path="configsets/{name}", configset_name="{name}" '))
            else:
                edits.append((closing, f', configset_suffix="{made[key]}" '))
        new_text = text
        for position, insertion in sorted(edits, reverse=True):
            before = new_text[:position].rstrip()
            new_text = before + insertion.rstrip() + " " + new_text[position:]
        new_text = _name_config_set_in_delete_steps(new_text)
        if new_text != text:
            write_text(path, new_text)
    if source_dir:
        for root, _dirs, files in os.walk(source_dir):
            if os.path.basename(root) == "test_procedures":
                continue
            for entry in files:
                if entry.endswith(".json") and entry != "workload.json":
                    with open(os.path.join(root, entry), encoding="utf-8", errors="replace") as f:
                        if "index.sort.field" in f.read():
                            issues.append(f"{entry}: the index sort it declares was not applied: only a sort named in a "
                                          "procedure's index settings is carried over, and every procedure here runs on an unsorted collection")


# Index settings of a procedure that OpenSearch uses to make indexing faster, and the form each takes in Solr: the refresh interval is
# the soft commit interval, the translog size that forces a flush is the size of the transaction log that forces a hard commit
# (`autoCommit/maxSize`, a solrconfig.xml setting: the Config API refuses it), the shard count is the collection's `num_shards`.
_FAST_SETTINGS = re.compile(
    r"default_index_settings\s*=\s*\{[^%]*?\"index\.(?:refresh_interval|translog\.flush_threshold_size)\"")


_FAST_KEYS = ("index.refresh_interval", "index.translog.flush_threshold_size", "index.number_of_shards")


_INTERVAL = re.compile(r"^(-?\d+)\s*(ms|s|m|h)?$")


_SHARDS = re.compile(r'"index\.number_of_shards"\s*:\s*(?:number_of_shards\s*\|\s*default\((\d+)\)|(\d+))')


_SOFT_COMMIT = "<maxTime>${solr.autoSoftCommit.maxTime:-1}</maxTime>"


_AUTO_COMMIT = re.compile(r"(<autoCommit>\s*<maxTime>[^<]*</maxTime>)")


def declares_fast_settings(source_dir: str) -> bool:
    """Whether a file of the workload gives a procedure a refresh interval or a translog size in its index settings."""
    for file_path in files_under(source_dir):
        root = os.path.dirname(file_path)
        entry = os.path.basename(file_path)
        try:
            with open(os.path.join(root, entry), encoding="utf-8") as f:
                if _FAST_SETTINGS.search(f.read()):
                    return True
        except (OSError, UnicodeDecodeError):
            continue
    return False


def _interval_millis(value: str):
    """The OpenSearch time value in milliseconds, or None when it is not a plain number with a unit."""
    found = _INTERVAL.match(value.strip())
    if not found:
        return None
    return int(found.group(1)) * {None: 1, "ms": 1, "s": 1000, "m": 60000, "h": 3600000}[found.group(2)]


def fast_indexes(output_dir: str, issues: list):
    """
    Give each procedure whose index settings carry a refresh interval or a translog flush size a config set with the same
    two intervals in Solr's terms, and the shard count it asks for as ``num_shards``, so that it measures fast indexing
    under the settings it names. A setting that cannot be carried (a value that is not plain, a config set whose update handler
    was changed, several collections) leaves the procedure out with the reason, as a procedure run under the defaults would
    measure something else and still succeed. Another index setting in the same block (a codec, say) is reported and not carried. A procedure that also sorts the index is left to
    the sort, which does not carry these settings, and the report says so.
    """
    collection = conversion_setup["collection"]
    base = os.path.join(output_dir, "configsets", configset_name(collection) if collection else "")
    made = {}
    candidates = [(root, entry) for root, _dirs, files in os.walk(os.path.join(output_dir, "test_procedures")) for entry in files]
    candidates.append((output_dir, "workload.json"))
    for root, entry in candidates:
        path = os.path.join(root, entry)
        if not os.path.isfile(path):
            continue
        text = read_text(path)
        spans = object_spans(text)
        edits = []

        def refuse(position, why):
            procedure = _enclosing_procedure(text, spans, position)
            if procedure:
                excluded_procedures[procedure] = f"its index settings were not applied: {why}"
                issues.append(f"procedure '{procedure}' is left out: its index settings were not applied: {why}")
            else:
                issues.append(f"{entry}: the index settings were not applied: {why}")

        for opening in _INDEX_SETTINGS_WITH.finditer(text):
            start = opening.end()
            end = closing_brace(text, start)
            if end is None:
                continue
            body = text[start:end]
            if '"index.refresh_interval"' not in body and '"index.translog.flush_threshold_size"' not in body:
                continue
            if '"index.sort.field"' in body:
                issues.append(f"{entry}: the refresh interval or translog size next to an index sort was not applied; "
                              "the sort is carried over and these two are not")
                continue
            if not collection or not os.path.isfile(os.path.join(base, "solrconfig.xml")):
                refuse(start, "the workload has no single collection whose config set could take them")
                continue
            keys = set(re.findall(r'"(index\.[\w.]+)"\s*:', body))
            other = sorted(keys - set(_FAST_KEYS))
            if other:
                issues.append(f"{entry}: the index setting(s) {', '.join(other)} next to the refresh interval or translog size "
                              "are not carried over")
            soft = hard = None
            has_refresh, refresh = _literal_setting(body, "index.refresh_interval")
            if has_refresh:
                millis = _interval_millis(refresh[0]) if refresh else None
                if millis is None:
                    refuse(start, "the refresh interval is not a plain time value")
                    continue
                soft = millis
            has_translog, translog = _literal_setting(body, "index.translog.flush_threshold_size")
            if has_translog:
                if not translog or not re.match(r"^\d+\s*(b|kb|mb|gb|k|m|g)$", translog[0].strip(), re.I):
                    refuse(start, "the translog flush size is not a plain size")
                    continue
                hard = translog[0].strip()
            shards = _SHARDS.search(body)
            if "index.number_of_shards" in keys and not shards:
                refuse(start, "the shard count is not a plain value")
                continue
            key = (soft, hard)
            if key not in made:
                new_config = read_text(os.path.join(base, "solrconfig.xml"))
                if soft is not None and soft > 0:
                    if _SOFT_COMMIT not in new_config:
                        refuse(start, "the config set has no soft commit interval to set")
                        continue
                    new_config = new_config.replace(_SOFT_COMMIT, f"<maxTime>{soft}</maxTime>", 1)
                if hard is not None:
                    if not _AUTO_COMMIT.search(new_config):
                        refuse(start, "the config set has no automatic hard commit to size")
                        continue
                    new_config = _AUTO_COMMIT.sub(lambda m: m.group(1) + f"\n      <maxSize>{hard}</maxSize>", new_config, count=1)
                suffix = "_fast" + (f"_{len(made) + 1}" if made else "")
                target = os.path.join(output_dir, "configsets", configset_name(collection) + suffix)
                shutil.copytree(base, target)
                write_text(os.path.join(target, "solrconfig.xml"), new_config)
                made[key] = suffix
                parts = ([f"a soft commit every {soft} ms"] if soft and soft > 0 else []) \
                    + ([f"a hard commit when the log passes {hard}"] if hard else [])
                issues.append(f"config set {configset_name(collection) + suffix}: {' and '.join(parts) or 'no change'}, as {entry} asks")
            name = configset_name(collection) + made[key]
            insertion = f', configset_path="configsets/{name}", configset_name="{name}"'
            if shards:
                insertion += f", num_shards=num_shards | default({shards.group(1) or shards.group(2)})"
            edits.append((text.index("%}", end), insertion + " "))
        new_text = text
        for position, insertion in sorted(edits, reverse=True):
            before = new_text[:position].rstrip()
            new_text = before + insertion.rstrip() + " " + new_text[position:]
        new_text = _name_config_set_in_delete_steps(new_text)
        if new_text != text:
            write_text(path, new_text)
