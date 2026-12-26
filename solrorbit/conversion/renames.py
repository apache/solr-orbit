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

"""Passes over the converted files that give them Solr's names: files and operations, the collection name parameter, descriptions and corpus targets."""

import os
import re
from .state import configset_name, declared_collections, source_workload
from .jinja_text import object_spans
from .textfiles import NOT_REWRITTEN, files_under, read_text, write_text


def rename_test_procedures(output_dir: str, renames: dict):
    """Rename the test procedures that carry the name of an OpenSearch feature, where a procedure's own name is written."""
    for path in files_under(output_dir, skip=NOT_REWRITTEN):
        text = read_text(path)
        spans = object_spans(text)
        edits = []
        for old, new in renames.items():
            for found in re.finditer(rf'("name"\s*:\s*)"{re.escape(old)}"', text):
                # only the object that holds the name directly, and only when it is a procedure (it has a schedule): an
                # operation or a corpus with the same name is not renamed, since nothing would rename what refers to it
                around = [(a, b) for a, b in spans.items() if a < found.start() < b]
                if around:
                    a, b = max(around)
                    if '"schedule"' in text[a:b]:
                        edits.append((found.start(), found.end(), found.group(1) + f'"{new}"'))
        new_text = text
        for a, b, replacement in sorted(edits, reverse=True):
            new_text = new_text[:a] + replacement + new_text[b:]
        if new_text != text:
            write_text(path, new_text)


# What the procedures of the PPL operations say about themselves in OpenSearch's words, and what Solr's are
_PPL_DESCRIPTION_WORDS = (
    ("runs PPL (Piped Processing Language) queries", "runs the PPL queries of the original, written as Solr requests (SQL handler, streaming expressions, select handler)"),
    ("runs OpenSearch PPL queries", "runs the PPL queries of the original, written as Solr requests (SQL handler, streaming expressions, select handler)"),
    (" Requires the SQL plugin to be installed.", ""),
    ("runs a single PPL query to test SQL plugin availability", "runs a single query to test that the module sql is available"),
)


def rename_ppl_parts(output_dir: str):
    """Name the files and the folder of the PPL operations after what Solr runs: ``operations/ppl.json`` and ``test_procedures/ppl/``
    become ``sql``, a file ``ppl-*`` becomes ``sql-*``, and every string that names them follows. A file or folder is left as it is when
    the new name is taken."""
    renamed = {}  # old path relative to the output -> new
    for section in ("operations", "test_procedures"):
        base = os.path.join(output_dir, section)
        if not os.path.isdir(base):
            continue
        for root, dirs, files in os.walk(base, topdown=False):
            for entry in files:
                new = re.sub(r"^ppl(?=[.-])", "sql", entry)
                if new != entry and not os.path.exists(os.path.join(root, new)):
                    os.replace(os.path.join(root, entry), os.path.join(root, new))
                    renamed[os.path.relpath(os.path.join(root, entry), base)] = os.path.relpath(os.path.join(root, new), base)
            for entry in dirs:
                if entry == "ppl" and not os.path.exists(os.path.join(root, "sql")):
                    os.replace(os.path.join(root, entry), os.path.join(root, "sql"))
                    old_dir = os.path.relpath(os.path.join(root, entry), base) + "/"
                    new_dir = os.path.relpath(os.path.join(root, "sql"), base) + "/"
                    for key, value in renamed.items():  # the files renamed inside it are in it under its new name now
                        if value.startswith(old_dir):
                            renamed[key] = new_dir + value[len(old_dir):]
                    renamed[old_dir] = new_dir
    for path in files_under(os.path.join(output_dir, "test_procedures")):
        text = read_text(path)
        replaced = text
        for old_words, new_words in _PPL_DESCRIPTION_WORDS:
            replaced = replaced.replace(old_words, new_words)
        if replaced != text:
            write_text(path, replaced)
    if not renamed:
        return
    # a path in a collect(), the longest first so that a folder does not rename the file inside it before the file is
    pattern = re.compile(r'(?<=["\'])(' + "|".join(re.escape(old) for old in sorted(renamed, key=len, reverse=True)) + ")")
    for path in files_under(output_dir, (".json", ".md")):
        text = read_text(path)
        replaced = pattern.sub(lambda m: renamed[m.group(1)], text)
        if replaced != text:
            write_text(path, replaced)


def rename_operation_references(output_dir: str, renames: dict):
    """Rewrite references to renamed operations: schedules, `<name>_*` parameters, `workload.py` keys.

    Only the places that name an operation are rewritten, never a field, a term or a corpus that happens to spell the same:
    the value of an ``"operation"``, ``"name"`` or ``"operation-type"`` key, a name or a ``<name>_*`` parameter inside a Jinja2 tag, and a string
    literal of ``workload.py`` that is the name or starts with ``<name>_``. A parameter spells a hyphenated name with
    underscores, so both spellings are rewritten. Textual, because a test procedure whose Jinja2 cannot be parsed is copied as
    text; longest name first.
    """
    spellings = dict(renames)
    # a name without a hyphen spells itself the same, and its underscore spelling must not replace the new name
    spellings.update({old.replace("-", "_"): new.replace("-", "_") for old, new in renames.items() if "-" in old})
    names = "|".join(re.escape(old) for old in sorted(spellings, key=len, reverse=True))
    value = re.compile(rf'("(?:operation|name|operation-type)"\s*:\s*")({names})(")')
    tag = re.compile(r"\{\{.*?\}\}|\{%.*?%\}", re.S)
    in_tag = re.compile(rf"(?<![A-Za-z0-9_'\".-])({names})(?=_[A-Za-z0-9_]*|(?![A-Za-z0-9_-]))")
    literal = re.compile(rf"""(["'])({names})((?:_[A-Za-z0-9_]*)?)\1""")
    for path in files_under(output_dir, (".json", ".py"), skip=NOT_REWRITTEN):
        entry = os.path.basename(path)
        text = read_text(path)
        if entry.endswith(".py"):
            new_text = literal.sub(lambda m: m.group(1) + spellings[m.group(2)] + m.group(3) + m.group(1), text)
        else:
            new_text = value.sub(lambda m: m.group(1) + spellings[m.group(2)] + m.group(3), text)
            new_text = tag.sub(lambda m: in_tag.sub(lambda n: spellings[n.group(1)], m.group(0)), new_text)
        if new_text != text:
            write_text(path, new_text)


_INDEX_NAME = re.compile(r"(?<![A-Za-z0-9_])index_name(?![A-Za-z0-9_])")


def rename_index_name_parameter(output_dir: str) -> list:
    """
    Rename the workload parameter ``index_name`` to ``collection_name``, the name solr-orbit-workloads uses for it.

    Textual, in the JSON and Markdown files (the Jinja2 variable, the ``{% with %}`` blocks that set it and the README that
    documents it). A ``.py`` file that mentions it is not rewritten: a variable of that name in code may not be the
    parameter, so the file is reported for the author to check.
    """
    unrenamed, renamed = [], False
    for root, dirs, files in os.walk(output_dir):
        dirs[:] = [d for d in dirs if d not in {"__pycache__", "configsets"}]
        for entry in files:
            path = os.path.join(root, entry)
            if entry.endswith((".json", ".md")):
                text = read_text(path)
                new_text = _INDEX_NAME.sub("collection_name", text)
                if new_text != text:
                    renamed = True
                    write_text(path, new_text)
            elif entry.endswith(".py"):
                with open(path, encoding="utf-8") as f:
                    if _INDEX_NAME.search(f.read()):
                        unrenamed.append(os.path.relpath(path, output_dir))
    notes = ["the workload parameter index_name is renamed collection_name in the JSON and Markdown files"] if renamed else []
    return notes + [f"{path} mentions index_name and was not rewritten: check whether it reads the workload parameter"
                    for path in unrenamed]


def _in_collections_block(text: str, pattern, replace) -> str:
    """Apply *pattern* only inside the ``"collections": [...]`` array of a workload.json: a corpus can carry the same name as its collection."""
    block = re.compile(r'("collections"\s*:\s*\[)(.*?)(\])', re.S)
    return block.sub(lambda m: m.group(1) + pattern.sub(replace, m.group(2)) + m.group(3), text, count=1)


_INDEX_BODY_PARAM_LINE = re.compile(r'^[ \t]*"target_index_body"[ \t]*:[ \t]*"[^"\n]*",?[ \t]*\n', re.MULTILINE)


_EMPTY_INDEX_BODY_IF = re.compile(r'[ \t]*\{%-?\s*if target_index_body is defined\s*-?%\}\s*\{%-?\s*endif\s*-?%\}[ \t]*\n')


def drop_index_body_parameter(output_dir: str):
    """Remove ``target_index_body``, the path of an OpenSearch index body, from the parameter files and the schedules.

    The index bodies are not copied (Solr reads the config set generated from them) and no Python file of a workload reads the
    parameter, so what it names is a file that is not there and the parameter changes nothing. Left in a schedule as
    ``"{{ target_index_body }}"`` it would also make the schedule need a parameter nothing else uses.
    """
    for path in files_under(output_dir, skip=NOT_REWRITTEN):
        text = read_text(path)
        if "target_index_body" not in text:
            continue
        new_text = _EMPTY_INDEX_BODY_IF.sub("", _INDEX_BODY_PARAM_LINE.sub("", text))
        if new_text != text:
            write_text(path, new_text)


def parameterise_collection_name(output_dir: str) -> list:
    """Let ``collection_name`` rename the one collection of a workload in its setup steps too.

    The search operations already read ``{{ collection_name | default('x') }}``, but the steps that delete, create and fill the
    collection, and the ``{% with collection_name="x" %}`` blocks of the procedures (which the original pins to the name and which
    hide the parameter from the setup), name it literally: a run with ``collection_name`` set then deletes ``x``, queries the other
    name and finds nothing. The default is the name the workload had, so a run without the parameter is unchanged. A workload that
    declares several collections is left as it is: one name cannot rename them (a prefix would have to).
    """
    if len(declared_collections) > 1:
        return _prefix_collection_names(output_dir)
    if len(declared_collections) != 1:
        return []
    name = declared_collections[0]
    quoted = re.escape(name)
    literal = re.compile(r'("(?:collection|target-collection)"\s*:\s*)"%s"' % quoted)
    # (a collection that another workload declares too has a config set named after this workload, so the variant is `<workload>-<name>_sorted`)
    variant = re.compile(r'configset_name\s*=\s*"(?:%s|%s)(_[A-Za-z0-9_]+)"' % (quoted, re.escape(configset_name(name))))
    pinned = re.compile(r'(\{%%-?\s*with\b[^%%]*?)\bcollection_name\s*=\s*"%s"' % quoted)
    model_path = re.compile(r'/solr/%s/schema/text-to-vector-model-store' % quoted)
    reload_name = re.compile(r'action=RELOAD&name=%s&wt=json' % quoted)
    stream_source = re.compile(r'\bsearch\(%s,' % quoted)
    changed = False
    for path in files_under(output_dir, skip=NOT_REWRITTEN):
        root = os.path.dirname(path)
        entry = os.path.basename(path)
        text = read_text(path)
        new_text = literal.sub(lambda m: m.group(1) + '"{{ collection_name | default(\'%s\') }}"' % name, text)
        new_text = pinned.sub(lambda m: m.group(1) + "collection_name=(collection_name | default('%s'))" % name, new_text)
        # a config set that belongs to a variant of the collection (``<name>_fast``, ``<name>_sorted``) follows the collection: with a
        # fixed name a renamed collection would upload a config set another collection still uses, and the upload is refused
        new_text = variant.sub(lambda m: "configset_name=((collection_name | default('%s')) ~ \"%s\")" % (configset_name(name), m.group(1)), new_text)
        # the upload of the embedding model goes to the collection's own model store, and the reload that follows names the collection
        new_text = model_path.sub(lambda m: "/solr/{{ collection_name | default('%s') }}/schema/text-to-vector-model-store" % name, new_text)
        new_text = reload_name.sub(lambda m: "action=RELOAD&name={{ collection_name | default('%s') }}&wt=json" % name, new_text)
        new_text = stream_source.sub(lambda m: "search({{ collection_name | default('%s') }}," % name, new_text)
        if entry == "workload.json" and root == output_dir:
            new_text = _in_collections_block(new_text, re.compile(r'("name"\s*:\s*)"%s"' % quoted),
                                             lambda m: m.group(1) + '"{{ collection_name | default(\'%s\') }}"' % name)
        if new_text != text:
            changed = True
            write_text(path, new_text)
    return ["the steps that delete, create and fill the collection take the workload parameter collection_name (default '%s')" % name] if changed else []


_PREFIX = "{{ collection_prefix | default('') }}"


def _prefix_collection_names(output_dir: str) -> list:
    """Let ``collection_prefix`` put a prefix before every collection of a workload that declares several.

    One name cannot rename several collections, a prefix can. The values of ``collection`` and ``target-collection`` (a comma
    separated list too) and the ``name`` of each entry of ``collections`` in ``workload.json`` take the prefix, and so does the
    config set, which the runner names after its collection. The default is empty, so a run without the parameter is unchanged.
    The path ``configsets/<name>`` stays: it is a directory of the workload.
    """
    names = set(declared_collections)
    value = re.compile(r'("(?:collection|target-collection)"\s*:\s*")([^"]*)(")')

    def prefixed(m):
        parts = m.group(2).split(",")
        if not all(part.strip() in names for part in parts):
            return m.group(0)
        return m.group(1) + ",".join(_PREFIX + part for part in parts) + m.group(3)

    declared = re.compile(r'("name"\s*:\s*")(%s)(")' % "|".join(re.escape(n) for n in sorted(names, key=len, reverse=True)))
    changed = False
    for path in files_under(output_dir, skip=NOT_REWRITTEN):
        root = os.path.dirname(path)
        entry = os.path.basename(path)
        text = read_text(path)
        new_text = value.sub(prefixed, text)
        if entry == "workload.json" and root == output_dir:
            new_text = _in_collections_block(new_text, declared, lambda m: m.group(1) + _PREFIX + m.group(2) + m.group(3))
        if new_text != text:
            changed = True
            write_text(path, new_text)
    return ["the collections take the workload parameter collection_prefix (default empty), config sets included"] if changed else []


_DESCRIPTION = re.compile(r'("description"\s*:\s*")((?:[^"\\]|\\.)*)(")')


# OpenSearch followed by the name of one of its own features: "PPL" is its query language and "analytics engine" what runs it.
# Solr has neither, so "Solr PPL" and "Solr analytics engine" would state something false.
_OPENSEARCH_NAME = re.compile(r"\bOpenSearch\b(?!\s+(?:PPL|analytics engine)\b)")


# Descriptions that stay wrong after OpenSearch is named Solr: they name an engine or a feature the converted workload does not run on.
_WORKLOAD_DESCRIPTIONS = {
    "tpch_sf_100": "TPC-H scale factor 100 (8 tables, 866,037,932 rows), the queries run as Solr streaming expressions",
    "vectorsearch": "Benchmark vector search performance of Solr's dense vector fields",
}


def describe_workload(output_dir: str):
    """Replace the workload's own description where upstream's does not hold for Solr."""
    description = _WORKLOAD_DESCRIPTIONS.get(source_workload[0])
    path = os.path.join(output_dir, "workload.json")
    if description is None or not os.path.isfile(path):
        return
    text = read_text(path)
    new_text = _DESCRIPTION.sub(lambda m: m.group(1) + description + m.group(3), text, count=1)
    if new_text != text:
        write_text(path, new_text)


def name_solr_in_descriptions(output_dir: str):
    """Say Solr where a workload's or a procedure's description says OpenSearch (the wording is otherwise upstream's), except
    where it names a feature only OpenSearch has."""
    for path in files_under(output_dir, skip=NOT_REWRITTEN):
        text = read_text(path)
        new_text = _DESCRIPTION.sub(lambda m: m.group(1) + _OPENSEARCH_NAME.sub("Solr", m.group(2)) + m.group(3), text)
        if new_text != text:
            write_text(path, new_text)


_INERT_KEY = re.compile(r'"(?:#COMMENT|data-url)"\s*:\s*"(?:[^"\\]|\\.)*"\s*,\s*|,\s*"(?:#COMMENT|data-url)"\s*:\s*"(?:[^"\\]|\\.)*"')


def drop_inert_keys(output_dir: str):
    """Remove the keys upstream writes that nothing in solr-orbit reads: ``"#COMMENT"`` in tasks and corpora, and ``"data-url"``
    at the top of a workload (the corpora carry their own ``base-url``)."""
    for path in files_under(output_dir, skip=NOT_REWRITTEN):
        text = read_text(path)
        new_text = _INERT_KEY.sub("", text)
        if new_text != text:
            write_text(path, new_text)


_CORPUS_TARGET_KEY = re.compile(r'"target-index"(\s*:)')


def rename_corpus_target(output_dir: str):
    """The key a corpus names its collection by is ``target-collection`` here. With one collection the loader falls back to it,
    with several it is mandatory."""
    path = os.path.join(output_dir, "workload.json")
    if not os.path.isfile(path):
        return
    text = read_text(path)
    new_text = _CORPUS_TARGET_KEY.sub(r'"target-collection"\1', text)
    if new_text != text:
        write_text(path, new_text)
