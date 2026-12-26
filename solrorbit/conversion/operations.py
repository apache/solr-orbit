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

"""One operation at a time: what an OpenSearch operation becomes in Solr, inline in a procedure or in a fragment file."""

import fnmatch
import collections
import json
import logging
import os
import re
from . import ppl, ppl_join
from .configset import JSON_DOCS_HANDLER
from .expressions import expression_query
from .ingest import handler_name, uses_geoip
from .jinja_text import cut_task_around, jinja_restore, object_spans, parse_jinja_fragment, without_trailing_commas
from .leave_out import HIT_FIELD_KEYS, resolve_collection_pattern
from .paging import convert_scroll, search_after_body, top_by_last_document
from .query import bound_param, set_search_pipelines, translate_to_solr_json_dsl
from . import renames
from .setup_steps import setup_operation
from .state import (
    coerced_integer_fields,
    collection_catalog,
    collections_with_objects,
    configset_name,
    declared_collections,
    epoch_date_fields,
    exclude,
    solr_field_types,
    geo_point_field_names,
    geoip_operations,
    ingest_chains,
    ingest_refused,
    jinja_tokens,
    output_folder,
    reindex_targets,
    renamed_operations,
    search_pipeline_bodies,
    conversion_setup,
    source_workload,
    sql_operations,
    string_fields,
    zoneless_date_fields)
from .tables import (
    AUTO_DATE_HISTOGRAM_REASON,
    COLLECTION_BACKUP_DROPPED,
    COLLECTION_BACKUP_OPS,
    FLUSH_ALL_REASON,
    LEFT_OUT_OPERATIONS,
    NO_RUNNER_OPS,
    OP_MAP,
    OP_REASONS,
    PPL_REASON,
    SNAPSHOT_OPS,
    SNAPSHOT_REASON,
    unsupported_ops)
from .transforms import TRANSFORM_OPS, convert_transform_operation, register_transform
from .textfiles import is_inside, read_text


logger = logging.getLogger(__name__)


# Solr calls an aggregation a facet: an operation named with the separate token `agg` is renamed
# Operations whose upstream names say index or node statistics: Solr has collections, and the Metrics API they read answers in
# Prometheus text, not the statistics JSON. Renamed with their ``<name>_*`` parameters, like the operations named after agg.
METRICS_OPERATIONS = {"index-stats": "collection-metrics", "node-stats": "node-metrics"}


_AGG_TOKEN = re.compile(r"(?<![A-Za-z0-9])agg(?![A-Za-z0-9])")


# Words of an upstream operation name that name an OpenSearch feature, and what Solr calls the same thing:
# a scroll is paging with a cursor, a date histogram is a range facet over dates, a function_score is a
# function query, and a search_after (with_after) is a cursor that starts at given sort values. Renamed like the operations named after agg, with their ``<name>_*`` parameters.
_SOLR_TERMS = (
    (re.compile(r"(?<![A-Za-z0-9])scroll(?![A-Za-z0-9])"), "cursor_pagination"),
    (re.compile(r"(?<![A-Za-z0-9])date_histogram(?![A-Za-z0-9])"), "date_range"),
    (re.compile(r"(?<![A-Za-z0-9])function_score(?![A-Za-z0-9])"), "function_query"),
    (re.compile(r"(?<![A-Za-z0-9])significant_text(?![A-Za-z0-9])"), "relatedness"),
    (re.compile(r"(?<![A-Za-z0-9])with_after(?![A-Za-z0-9])"), "with_cursor"),
)


# An index-stats operation polling this condition path is a wait-for-merges in Solr
_MERGE_WAIT_CONDITION_PATH = "merges.current"


_MERGE_WAIT_RETRY_WAIT_PERIOD = 2.0


_MERGE_WAIT_MAX_WAIT_SECONDS = 600


_MERGE_WAIT_OBJECT = re.compile(
    r'\{[^{}]*?"operation-type"\s*:\s*"index-stats"\s*,'
    r'[^{}]*?"condition"\s*:\s*\{[^{}]*?"path"\s*:\s*"[^"]*'
    + re.escape(_MERGE_WAIT_CONDITION_PATH)
    + r'"[^{}]*?\}[^{}]*?\}'
)


# Fields the documents of a corpus carry that the index body does not map. OpenSearch maps them from the first document that has them (strings
# as text), a Solr schema refuses a document with a field it does not name (HTTP 400, undefined field), so the config set names them, by
# (workload, collection). treccovid_semantic_search: each of its documents has an `_id` (OpenSearch 3.10.0 refuses such a document: *Field [_id] is a
# metadata field and cannot be added inside a document*), a `title` and a `metadata` object of two strings, the mapping names only `id`, `text` and
# `passage_embedding`. The keyword sub-field OpenSearch adds to a string is not written: nothing reads it.
# Set when an operation of the workload registers an embedding model: the Solr counterpart is an upload to the collection's model store
registers_embedding_model = []


# Fields whose documents carry a date with no zone (`2009-06-16T09:55:57.320`), by collection. OpenSearch reads one as UTC; Solr's
# date field refuses it, and an update processor chain does not reach the child documents of a nested field, so the bulk-index
# operation that loads the collection names the fields and the runner writes the zone (UTC) into them.
_ZONELESS_DATE_FIELDS = {"sonested": ("creationDate", "date")}


def _has_auto_date_histogram(aggs: dict) -> bool:
    """Return True if any aggregation (at any nesting level) uses auto_date_histogram."""
    for agg_def in aggs.values():
        if not isinstance(agg_def, dict):
            continue
        if "auto_date_histogram" in agg_def:
            return True
        nested = agg_def.get("aggs") or agg_def.get("aggregations") or {}
        if _has_auto_date_histogram(nested):
            return True
    return False


def _is_merge_wait(op: dict) -> bool:
    """
    Return True if *op* is OpenSearch Benchmark's "wait until merges finish" idiom:
    an index-stats operation retried until the active merge count reaches zero.
    """
    condition = op.get("condition")
    if not isinstance(condition, dict):
        return False
    path = condition.get("path")
    if not isinstance(path, str) or not path.endswith(_MERGE_WAIT_CONDITION_PATH):
        return False
    return condition.get("expected-value") == 0


def _convert_merge_wait(op: dict) -> None:
    """
    Rewrite *op* in-place as a Solr ``wait-for-merges`` operation.

    The polling OpenSearch expresses with ``condition`` and ``retry-until-success`` is
    the runner's own loop in Solr, so those keys are replaced by its wait parameters.
    """
    converted = {}
    if "name" in op:
        converted["name"] = op["name"]
    converted["operation-type"] = "wait-for-merges"
    converted["retry-wait-period"] = _MERGE_WAIT_RETRY_WAIT_PERIOD
    converted["max-wait-seconds"] = _MERGE_WAIT_MAX_WAIT_SECONDS
    if "include-in-reporting" in op:
        converted["include-in-reporting"] = op["include-in-reporting"]

    replaced = {"name", "operation-type", "type", "index", "indices", "condition",
                "retry-until-success", "include-in-reporting"}
    converted.update({key: value for key, value in op.items() if key not in replaced})

    op.clear()
    op.update(converted)


def _convert_merge_wait_text(text: str) -> str:
    """
    Rewrite every merge-wait operation object in *text* as ``wait-for-merges``.

    Used for fragments whose Jinja2 directives keep them from being parsed as JSON,
    where the operation object itself is still plain JSON.
    """
    def replace(match):
        matched = match.group(0)
        try:
            op = json.loads(matched)
        except json.JSONDecodeError:
            return matched
        if not isinstance(op, dict) or not _is_merge_wait(op):
            return matched

        _convert_merge_wait(op)
        line_start = text.rfind("\n", 0, match.start()) + 1
        indent = text[line_start:match.start()]
        indent = indent[:len(indent) - len(indent.lstrip())]

        first_key = re.match(r"\{\s*\n([ \t]*)", matched)
        step = len(first_key.group(1)) - len(indent) if first_key else 4
        rendered = json.dumps(op, indent=max(step, 1))
        return rendered.replace("\n", "\n" + indent)

    return _MERGE_WAIT_OBJECT.sub(replace, text)


# REST calls that a benchmark task repeats on a schedule, with the Solr request that takes their place: the cluster state of
# the collection for the statistics of every index (CLUSTERSTATUS), and a commit for a refresh. These are lighter or different
# work than the original, not the same: the state carries no index statistics, and a commit flushes to disk where a refresh
# only reopens the reader. The task's own clients and interval are replaced with a fixed rate (one client, every 10 s for the
# state and every 30 s for the commit), and the task takes the name of what it now does.
LOOP_NOTES = {
    "raw-request": "the cluster state, without the index statistics of the original call",
    "commit": "a commit, which flushes to disk, where the original only reopens the reader",
}


_REST_LOOPS = [
    (re.compile(r"GET /_stats"), lambda collection, _m: (
        {"operation-type": "raw-request", "method": "GET",
         "path": "/solr/admin/collections?action=CLUSTERSTATUS" + (f"&collection={collection}" if collection else "") + "&wt=json"},
        {"clients": 1, "target-interval": 10}, ("segment-stats-loop", "cluster-status-loop"))),
    (re.compile(r"POST /(?P<index>[^/_*,][^/*,]*)/_refresh"), lambda _c, m: (
        {"operation-type": "commit", "collection": m.group("index")}, {"clients": 1, "target-interval": 30},
        ("refresh-loop", "commit-loop"))),
]


def rest_loop(op):
    """(the operation, the task's clients and interval, the task's upstream and new name) that replace a raw request for
    one of ``_REST_LOOPS``, or None."""
    if not isinstance(op, dict) or op.get("operation-type") != "raw-request":
        return None
    call = "%s %s" % (str(op.get("method", "GET")).upper(), op.get("path", ""))
    for pattern, build in _REST_LOOPS:
        found = pattern.fullmatch(call)
        if found:
            return build(conversion_setup["collection"], found)
    return None


def _convert_rest_loops_text(text: str, issues: list) -> str:
    """Rewrite the tasks of a procedure Jinja2 cannot parse that repeat one of ``_REST_LOOPS``, with their rate."""
    spans = object_spans(text)
    starts = sorted(spans)
    for m in reversed(list(re.finditer(r'"operation"\s*:\s*(?=\{(?![{%#]))', text))):
        start = m.end()
        end = spans.get(start)
        if end is None:
            continue
        try:
            op, tokens = parse_jinja_fragment(text[start:end])
        except ValueError:
            continue
        loop = rest_loop(op)
        task = max((st for st in starts if st < m.start() and spans[st] > end), default=None)
        if not loop or task is None:
            continue
        new_op, rate, (old_name, new_name) = loop
        before = re.sub(rf'("name"\s*:\s*"){re.escape(old_name)}(")', rf"\g<1>{new_name}\g<2>", text[task:m.start()], count=1)
        after = text[end:spans[task]]
        for key, value in rate.items():
            after, count = re.subn(rf'("{key}"\s*:\s*)\d+(?:\.\d+)?', rf"\g<1>{value}", after, count=1)
            if not count:
                issues.append(f"{op.get('method')} {op.get('path')}: the task has no plain {key} to set to {value}")
        line_start = text.rfind("\n", 0, start) + 1
        indent = text[line_start:start]
        indent = indent[:len(indent) - len(indent.lstrip())]
        rendered = jinja_restore(json.dumps(new_op, indent=2), tokens).replace("\n", "\n" + indent)
        text = text[:task] + before + text[m.start():start] + rendered + after + text[spans[task]:]
        issues.append(f"{op.get('method')} {op.get('path')}: written as {LOOP_NOTES[new_op['operation-type']]}, "
                      f"{rate['clients']} client every {rate['target-interval']} s")
        spans = object_spans(text)
        starts = sorted(spans)
    return text


def convert_operations_text(text: str, issues: list, skipped: list) -> str:
    """
    Convert every ``"operation": {...}`` object of a fragment Jinja2 keeps from being parsed as JSON.

    Each object is parsed on its own with its Jinja2 expressions held as placeholders and converted
    like an operation in an operations file; a task whose operation the converter does not support is
    removed with its comma. An object that still cannot be parsed (a Jinja2 block inside it) gets its
    operation type and parameter renamed in place.
    """
    text = _convert_rest_loops_text(text, issues)
    spans = object_spans(text)
    starts = sorted(spans)
    cut_any = False
    # the tasks of one transform are converted last to first below, so what a create names is read first
    for m in re.finditer(r'"operation"\s*:\s*(?=\{(?![{%#]))', text):
        if m.end() in spans and re.search(r"create-transform|wait-for-transform", text[m.end():spans[m.end()]]):
            try:
                found, found_tokens = parse_jinja_fragment(text[m.end():spans[m.end()]])
            except ValueError:
                continue
            if isinstance(found, dict):
                register_transform(found, found_tokens)
    for m in reversed(list(re.finditer(r'"operation"\s*:\s*(?=\{(?![{%#]))', text))):
        start = m.end()
        end = spans.get(start)
        if end is None:
            continue
        obj = text[start:end]
        try:
            op, tokens = parse_jinja_fragment(obj)
        except ValueError:
            op = None
        if isinstance(op, dict) and ("operation-type" in op or "type" in op):
            if not convert_operation(op, issues, skipped, "", ""):
                text = cut_task_around(text, spans, starts, m.start(), end)
                cut_any = True
                continue
            line_start = text.rfind("\n", 0, start) + 1
            indent = text[line_start:start]
            indent = indent[:len(indent) - len(indent.lstrip())]
            first_key = re.match(r"\{\s*\n([ \t]*)", obj)
            step = len(first_key.group(1)) - len(indent) if first_key else 4
            rendered = jinja_restore(json.dumps(op, indent=max(step, 1)), tokens)
            text = text[:start] + rendered.replace("\n", "\n" + indent) + text[end:]
        elif op is None and re.search(r'"operation-type"\s*:\s*"(?:search|paginated-search|scroll-search)"', obj) \
                and re.search(r'"body"\s*:\s*\{', obj):
            # a search whose body holds Jinja2 control tags cannot be read, so it cannot be translated either
            issues.append("a search with Jinja2 control tags in its body is left out: the converter cannot translate it")
            skipped.append("a search with Jinja2 control tags in its body")
            text = cut_task_around(text, spans, starts, m.start(), end)
            cut_any = True
        elif op is None:
            converted = re.sub(r'"max-num-segments"(\s*:)', r'"max-segments"\1', obj)
            # the operation's own `index` parameter (a key at the depth of the object's first key) names a collection in Solr
            first_key = re.match(r"\{\s*\n([ \t]*)", converted)
            if first_key:
                converted = re.sub(rf'(?m)^({first_key.group(1)})"index"(\s*:)', r'\1"collection"\2', converted)
            for old_op, new_op in OP_MAP.items():
                if old_op != new_op:
                    converted = re.sub(rf'("operation-type"\s*:\s*"){re.escape(old_op)}(")', rf"\1{new_op}\2", converted)
            text = text[:start] + converted + text[end:]
    # a task taken out of the end of a schedule leaves the comma that followed the one before it
    return without_trailing_commas(text) if cut_any else text


# The keys of a body that a sampled search carries: the query that picks the sample, the size of the page, the aggregations over it
_SAMPLED_BODY_KEYS = {"query", "size", "aggs", "aggregations", "track_total_hits", "_source"}


def _sampled_search(body, search_pipeline=None):
    """(sample, facet body) for a search with a ``sampler`` around other aggregations, or None.

    Aggregations next to the sampler run over the whole result of the query, not over the sample. That is only
    translated for a hybrid query, whose result is the union of its sub-queries: each such facet takes that union as its
    domain, and the sub-queries travel as the request's parameters ``d0``, ``d1``, ...
    """
    aggs = body.get("aggs") or body.get("aggregations")
    if not isinstance(aggs, dict):
        return None
    samplers = {k: a for k, a in aggs.items() if isinstance(a, dict) and "sampler" in a}
    if len(samplers) != 1:
        return None
    (agg,) = samplers.values()
    inner = agg.get("aggs") or agg.get("aggregations")
    sampler = agg["sampler"]
    if not isinstance(inner, dict) or not isinstance(sampler, dict) or set(sampler) - {"shard_size"} or \
            set(agg) - {"sampler", "aggs", "aggregations"}:
        return None
    outside = {k: a for k, a in aggs.items() if k not in samplers}
    lost = set(body) - _SAMPLED_BODY_KEYS
    if lost:
        # the sample is built from the query and the size alone, so every other key (post_filter, min_score, collapse, sort, from) would be lost
        raise ValueError("the request body key(s) %s are not translated" % sorted(lost))
    pick = translate_to_solr_json_dsl({"query": body["query"]} if "query" in body else {}, strict=True,
                                      search_pipeline=search_pipeline)
    # OpenSearch takes shard_size documents (default 100) on every shard of the index the workload creates
    size = sampler.get("shard_size", 100) * conversion_setup.get("source_shards", 1)
    if "queries" in pick:
        if not isinstance(body.get("query"), dict) or "hybrid" not in body["query"]:
            raise ValueError("a request of several queries is a sample picker only for a hybrid query")
        request = {k: v for k, v in pick.items() if k not in ("limit", "fields")}
        request["params"] = {k: v for k, v in pick.get("params", {}).items() if k != "shards.rows"}  # the runner sets it
        sample = {"request": request, "size": size}
    else:
        if outside:
            raise ValueError("an aggregation next to a sampler is translated only for a hybrid query")
        sample = {"query": pick["query"], "size": size}
        if pick.get("filter"):
            sample["filter"] = pick["filter"]
    # The statistics are computed over the sampled documents, which replace the query and the foreground at run time
    # the page size of a hybrid request belongs to the request that picks the sample, not to the one that counts
    facets = translate_to_solr_json_dsl({"size": 0 if outside else body.get("size", 0), "query": {"match_all": {}}, "aggs": inner}, strict=True)
    if outside:
        domain, params = [], {}
        for i, name in enumerate(pick["queries"]):
            text = pick["queries"][name]
            params["d%d" % i] = "{!lucene}" + text["lucene"]["query"] if isinstance(text, dict) else text
            domain.append("should=$d%d" % i)
        wide = translate_to_solr_json_dsl({"size": 0, "query": {"match_all": {}}, "aggs": outside}, strict=True)
        for facet in wide["facet"].values():
            if facet.get("type") != "query":
                raise ValueError("an aggregation next to a sampler is translated only as a filter")
            facet["domain"] = {"query": "{!bool %s}" % " ".join(domain)}
        facets["facet"].update(wide["facet"])
        facets["params"] = dict(facets.get("params", {}), **params)
    return sample, facets


def _is_opensearch_body(body):
    """A search body written in OpenSearch DSL: a dict whose `query`, if it has one, is an object.

    A body with no `query` at all (only `aggs`, or only `size`) is still OpenSearch DSL and must be
    translated; a `query` that is already a string is Solr's and is left alone, and so is a body of `queries`
    (the combiner's request, which OpenSearch's DSL has no top-level key for).
    """
    return isinstance(body, dict) and "queries" not in body and (("query" not in body) or isinstance(body["query"], dict))


def _convert_backup_operation(op, op_type):
    """``create-snapshot`` -> ``backup-collection`` and ``restore-snapshot`` -> ``restore-collection``, on the collection the body names.

    The snapshot is the backup's name; the location is the ``location`` of the snapshot repository settings of the run, which has no
    default because the path a node allows is the node's."""
    body = op.pop("body", None) or {}
    op["operation-type"] = COLLECTION_BACKUP_OPS[op_type]
    op["collection"] = op.pop("index", None) or body.get("indices")
    op["backup-name"] = op.pop("snapshot")
    op["location"] = "{{ (snapshot_repository_settings | default({})).location }}"
    for key in ("repository", "wait-for-completion", "completion-recheck-wait-period", "include-in-reporting"):
        op.pop(key, None)


DEFAULT_TIMEOUT_SETTING = "search.default_search_timeout"


def _sets_only_default_timeout(op: dict) -> bool:
    body = op.get("body")
    settings = [key for scope in body.values() if isinstance(scope, dict) for key in scope] if isinstance(body, dict) else []
    return settings == [DEFAULT_TIMEOUT_SETTING]


def _is_raw_search(op):
    """A raw request that posts a query body to `/_search`: a search, whatever type it declares."""
    path = str(op.get("path") or "").split("?")[0].rstrip("/")
    return op.get("operation-type") == "raw-request" and path == "/_search" and isinstance(op.get("body"), dict)


# Values of a workload's operations that the original corpus answers with nothing: the query matches no document there, so a run
# against it times an empty answer and a comparison of the two engines compares nothing with nothing. The shape of the query is kept
# (the same clauses and the same width of range); only the values change, to ones that hit data. Keyed by the workload, then the
# name of the operation in the source; each pair is replaced in the operation as JSON text and must be found, or the conversion
# says so. big5/VALUES.md of the workloads repository lists the same nine and how they were measured (metrics.size runs from 1000
# to 9999; each aws.cloudwatch.log_stream holds 4,000 to 16,000 documents; meta.file is in no document).
_VALUE_CHANGES = {"big5": {
    "range-numeric": [('"gte": 20, "lte": 200', '"gte": 2000, "lte": 2200')],
    "range_field_conjunction_big_range_big_term_query": [('"gte": 1, "lte": 100', '"gte": 1000, "lte": 5000')],
    "range_field_disjunction_big_range_small_term_query": [('"gte": 1, "lte": 100', '"gte": 1000, "lte": 5000'),
                                                           ("indigodagger", "abaloneape")],
    "range_field_conjunction_small_range_small_term_query": [('"gte": 10, "lte": 20', '"gte": 2000, "lte": 2010'),
                                                             ("indigodagger", "abaloneape")],
    "range_field_conjunction_small_range_big_term_query": [('"gte": 20, "lte": 30', '"gte": 2000, "lte": 2010')],
    "sort_numeric_desc_with_match": [("solarshark", "quartzheron")],
    "sort_numeric_asc_with_match": [("solarshark", "quartzheron")],
    "sort_keyword_can_match_shortcut": [('"meta.file"', '"aws.cloudwatch.log_stream"')],
    "sort_keyword_no_can_match_shortcut": [('"meta.file"', '"aws.cloudwatch.log_stream"')],
    "ppl-range-numeric": [(">= 20 and `metrics.size` <= 200", ">= 2000 and `metrics.size` <= 2200")],
    "ppl-range-field-conjunction-big-range-big-term-query": [(">= 1 and `metrics.size` <= 100", ">= 1000 and `metrics.size` <= 5000")],
    "ppl-range-field-disjunction-big-range-small-term-query": [(">= 1 and `metrics.size` <= 100", ">= 1000 and `metrics.size` <= 5000"),
                                                               ("indigodagger", "abaloneape")],
    "ppl-range-field-conjunction-small-range-small-term-query": [(">= 10 and `metrics.size` <= 20", ">= 2000 and `metrics.size` <= 2010"),
                                                                 ("indigodagger", "abaloneape")],
    "ppl-range-field-conjunction-small-range-big-term-query": [(">= 20 and `metrics.size` <= 30", ">= 2000 and `metrics.size` <= 2010")],
    "ppl-sort-numeric-desc-with-match": [("solarshark", "quartzheron")],
    "ppl-sort-numeric-asc-with-match": [("solarshark", "quartzheron")],
    "ppl-sort-keyword-can-match-shortcut": [("`meta.file`", "`aws.cloudwatch.log_stream`")],
    "ppl-sort-keyword-no-can-match-shortcut": [("`meta.file`", "`aws.cloudwatch.log_stream`")]}}


def _with_value_changes(name, text, issues):
    """The text of the operation ``name`` with the workload's measured values put in; unchanged if the workload has none for it."""
    for old, new in _VALUE_CHANGES.get(source_workload[0], {}).get(name, ()):
        if new in text:
            continue  # an operation is read again where a task uses it
        if old not in text:
            issues.append(f"operation '{name}': the value '{old}', replaced by '{new}', is not in it")
            return text
        text = text.replace(old, new)
    return text


def _apply_value_changes(op, issues):
    """Put the measured values into a search operation whose original values match nothing; the operation is changed in place.

    A PPL operation holds its query as a template string, so its values are put in where its query is read."""
    if op.get("name") in _VALUE_CHANGES.get(source_workload[0], {}) and "path" not in op:
        changed = json.loads(_with_value_changes(op["name"], json.dumps(op), issues))
        op.clear()
        op.update(changed)


def _name_by_handler(op, upstream_name, path):
    """Name a PPL operation after the handler of Solr that runs it (sql-, stream- or select-); PPL is OpenSearch's language, not Solr's.

    The references to it are renamed with the rest of the renamed operations."""
    handler = "select" if "/select?" in path else "stream" if "/stream?" in path else "sql"
    base = op["name"][len("ppl-"):] if op["name"].startswith("ppl-") else op["name"]
    if not base.startswith(handler + "-"):
        base = f"{handler}-{base}"
    op["name"] = renamed_operations[upstream_name] = base


_REINDEX_FIELD = re.compile(r"[@\w.-]+")


def _reindex_fields(configset_dir: str):
    """The fields a copy of a collection must carry: every stored field that no copyField fills and that Solr does not keep for itself.
    A name that starts with @ goes last, because /export refuses it at the start of a list. None when the schema cannot be read."""
    import xml.etree.ElementTree as ET
    path = os.path.join(configset_dir, "schema.xml")
    if not os.path.isfile(path):
        return None
    root = ET.parse(path).getroot()
    filled = {c.get("dest") for c in root.iter("copyField")}
    fields = [f.get("name") for f in root.iter("field")
              if f.get("stored", "true") != "false" and f.get("name") not in filled and not f.get("name", "_").startswith("_")]
    if not fields or not all(_REINDEX_FIELD.fullmatch(f) for f in fields):
        return None
    return [f for f in fields if not f.startswith("@")] + [f for f in fields if f.startswith("@")]


def _convert_reindex(op, issues, skipped, output_dir):
    """Write OpenSearch's reindex of several indexes into one as a streaming expression: ``list`` of one ``update`` of the destination per
    source, each from the ``/export`` of that source, which REINDEXCOLLECTION cannot do (one source, and it creates and locks its own).

    One source at a time: a ``merge`` of two sources reads them side by side over one connection, and from a few hundred thousand
    documents one of the two starved until the idle timeout of 60 seconds ended the copy.

    The destination is created by the procedure (see ``add_reindex_target``), from the config set of the first source. A field the
    config set fills by copyField is not read; one with no doc values is read from its stored value (``includeStoredFields``)."""
    body = op.get("body") if isinstance(op.get("body"), dict) else {}
    source = (body.get("source") or {}).get("index")
    dest = (body.get("dest") or {}).get("index")
    sources = [c for c in declared_collections if isinstance(source, str) and any(fnmatch.fnmatchcase(c, p.strip()) for p in source.split(","))]
    if not sources or not isinstance(dest, str) or dest in declared_collections or set(body) - {"source", "dest"} \
            or set(body["source"]) - {"index"} or set(body["dest"]) - {"index"}:
        return exclude(op, "its source, destination or options are not a plain copy of declared collections into a new one", skipped)
    fields = _reindex_fields(os.path.join(output_dir or output_folder[0], "configsets", configset_name(sources[0])))
    if fields is None:
        return exclude(op, f"the config set of '{sources[0]}' does not give a field list a copy can be written from", skipped)
    prefix = "{{ collection_prefix | default('') }}"
    fl = ",".join(["id"] + [f for f in fields if f != "id"]) if "id" in fields else None
    if fl is None:
        return exclude(op, "the schema has no id field to sort the sources by", skipped)
    copies = []
    for c in sources:
        search = f'search({prefix}{c}, q="*:*", fl="{fl}", sort="id asc", qt="/export", includeStoredFields="true")'
        copies.append(f"commit({prefix}{dest}, batchSize=500, update({prefix}{dest}, batchSize=500, select({search}, {', '.join(fields)})))")
    expression = f"list({', '.join(copies)})"
    timeout = op.get("request_timeout")
    for key in list(op):
        if key not in ("name",):
            op.pop(key)
    op.update({"operation-type": "streaming-expression", "collection": f"{prefix}{dest}", "expression": expression})
    if timeout is not None:
        op["request-timeout"] = timeout
    reindex_targets[op.get("name", "reindex")] = (dest, sources[0])
    note = (f"reindex: written as a streaming expression that copies the export of {', '.join(sources)}, one after the other, into '{dest}', which the "
                  f"procedure creates from the config set of '{sources[0]}'; REINDEXCOLLECTION takes one source and creates and locks its own")
    if note not in issues:
        issues.append(note)
    return True


# a Solr field type as the planner of PPL reads it
_PLANNER_KINDS = {"string": "string", "pdate": "date", "plong": "long", "pint": "int", "pfloat": "double", "pdouble": "double"}


def catalog_of_collections(rendered_workload: dict, output_dir: str) -> dict:
    """The collections of the converted workload, by the name a PPL query gives them, with the documents their corpora hold."""
    rows = {}
    for corpus in rendered_workload.get("corpora", []):
        for documents in corpus.get("documents", []):
            target = documents.get("target-index") or documents.get("target-collection")
            rows[target] = rows.get(target, 0) + int(documents.get("document-count", 0))
    written = read_text(os.path.join(output_dir, "workload.json"))
    catalog = {}
    for index in rendered_workload.get("indices", []):
        name = index.get("name")
        declared = re.search(r'"name"\s*:\s*"((?:\{\{[^}]*\}\})*%s)"' % re.escape(name or ""), written) if name else None
        if declared:
            # the collections of a workload that declares several take a prefix after this is read, and a path is not rewritten then
            prefix = renames._PREFIX if len(declared_collections) > 1 and declared.group(1) == name else ""
            catalog[name] = {"collection": prefix + declared.group(1), "rows": rows.get(name, 0)}
    return catalog


def _planned_ppl_request(query: str):
    """(path, note) of a PPL query that the planner of joins and subqueries reads, or (None, None)."""
    catalog = {}
    for name, entry in collection_catalog.items():
        fields = {field: _PLANNER_KINDS.get(kind, "text" if kind.startswith("text") else None)
                  for (collection, field), kind in solr_field_types.items() if collection == name}
        catalog[name] = dict(entry, fields={field: kind for field, kind in fields.items() if kind})
    try:
        path = ppl_join.request(query, catalog)
    except ppl_join.PplJoinUntranslatable as exc:
        logger.debug("The planner of PPL over several collections refused a query: %s", exc)
        return None, None
    return path, ("Written as a streaming expression, since Solr's SQL has no form of this query here. The smaller sides of its joins are "
                  "held in memory, chosen by the document counts of the corpora, and each is sorted, so that it is read before the "
                  "other side is opened. The columns keep the PPL names.")


def _json_string(text: str) -> str:
    """The value of a JSON string that was held as it is written, or *text* itself if it does not read as one."""
    try:
        return json.loads('"%s"' % text)
    except ValueError:
        return text


_CACHED_AGGREGATION_REASON = ("`cache: true` asks OpenSearch to keep the result of the aggregation; Solr does not cache facet results, "
                              "so the request would be the same as the uncached one and do the same work")


def _is_cached_aggregation(op, op_type):
    """A search for aggregations alone whose result upstream asks OpenSearch to cache."""
    body = op.get("body")
    return op_type == "search" and str(op.get("cache", "")).lower() == "true" and isinstance(body, dict) \
        and body.get("size") == 0 and bool(body.get("aggs") or body.get("aggregations"))


_NO_PRE_FILTER_REASON = ("`pre_filter_shard_size` turns OpenSearch's shard pre-filter off; Solr has no such phase and ignores the "
                         "parameter, so the request would be the same as its `can_match_shortcut` twin")


_FLUSH_ONE_REASON = ("it flushes one index to disk after indexing; Solr's commit after indexing already writes the index and makes it "
                     "searchable in one step")


def index_search_field(index_body: str):
    """The one field `index.query.default_field` of the index body names, or None: none, several, or a pattern."""
    found = re.search(r'"(?:index\.query\.)?default_field"\s*:\s*(\[[^\]]*\]|"[^"]*")', index_body)
    if not found:
        return None
    fields = re.findall(r'"([^"]*)"', found.group(1))
    return fields[0] if len(fields) == 1 and re.fullmatch(r"\w+", fields[0]) else None


_Operation = collections.namedtuple("_Operation", "op op_type op_name issues skipped source_dir output_dir")


def _left_out_by_name(o):
    """Operations the converter leaves out by their name or by a setting only they carry."""
    op, op_type, op_name, skipped = o.op, o.op_type, o.op_name, o.skipped
    if (source_workload[0], op_name) in LEFT_OUT_OPERATIONS:
        return exclude(op, LEFT_OUT_OPERATIONS[(source_workload[0], op_name)], skipped)

    if _is_cached_aggregation(op, op_type):
        return exclude(op, _CACHED_AGGREGATION_REASON, skipped)

    if "no_can_match" in op_name and "pre_filter_shard_size" in op.get("request-params", {}):
        return exclude(op, _NO_PRE_FILTER_REASON, skipped)
    return None


def _reindex_and_transforms(o):
    """A reindex and the operations of a transform become streaming expressions."""
    op, op_type, issues, skipped, output_dir = o.op, o.op_type, o.issues, o.skipped, o.output_dir
    if op_type == "reindex":
        return _convert_reindex(op, issues, skipped, output_dir)

    if op_type in TRANSFORM_OPS:
        register_transform(op)
        return convert_transform_operation(op, issues, skipped)
    return None


def _bulk_through_a_pipeline(o):
    """A bulk through an ingest pipeline is indexed by the handler of the pipeline's update chain."""
    op, op_type, skipped = o.op, o.op_type, o.skipped
    # a bulk through an ingest pipeline is indexed by the handler of the chain that carries the pipeline; one with no chain would index plainly
    if op_type == "bulk" and op.get("pipeline") in ingest_chains:
        if uses_geoip(ingest_chains[op["pipeline"]]):
            geoip_operations.add(op["name"])
        op["update-handler"] = handler_name(op.pop("pipeline"))
    elif op_type == "bulk" and op.get("pipeline") in ingest_refused:
        return exclude(op, f"it indexes through the ingest pipeline '{op['pipeline']}': {ingest_refused[op['pipeline']]}", skipped)
    if op_type == "bulk" and op.get("pipeline"):
        return exclude(op, f"it indexes through the ingest pipeline '{op['pipeline']}', which Solr has no counterpart of", skipped)
    return None


def _merge_wait(o):
    """An index-stats that waits for merges becomes a wait-for-merges."""
    op, op_type = o.op, o.op_type
    if op_type == "index-stats" and _is_merge_wait(op):
        _convert_merge_wait(op)
        return True
    return None


def _ppl_query(o):
    """A PPL query becomes a statement of Solr's SQL handler, a streaming expression or a select request."""
    op, op_type, op_name, issues, skipped = o.op, o.op_type, o.op_name, o.issues, o.skipped
    if op_type == "raw-request" and str(op.get("path", "")).startswith("/_plugins/_ppl"):
        body = op.get("body")
        query = body.get("query") if isinstance(body, dict) else None
        held = re.fullmatch(r"__J_(\d+)__", query) if isinstance(query, str) else None
        if held and int(held.group(1)) < len(jinja_tokens):
            query = _json_string(jinja_tokens[int(held.group(1))][0])  # a string with a template expression in it is held whole
        if isinstance(query, str):
            query = _with_value_changes(op_name, query, issues)
        reason = PPL_REASON
        if isinstance(query, str):
            integers = {name for (_, name), kind in solr_field_types.items() if kind == "pint"}
            try:
                numeric = {name for (_, name), kind in solr_field_types.items() if kind in ("pint", "plong", "pfloat", "pdouble", "pdate")}
                dates = {name for (_, name), kind in solr_field_types.items() if kind == "pdate"}
                window = (bound_param("date_range_start", "REPLACE_WITH_START"), bound_param("date_range_end", "REPLACE_WITH_END"))
                sql_path, note = ppl.request(query, integers, numeric, dates, window)
            except ppl.PplUntranslatable as exc:
                reason = "%s; its statement in Solr's SQL was tried and refused: %s" % (PPL_REASON, exc)
                sql_path, note = _planned_ppl_request(query)
                if sql_path:
                    op["method"], op["path"], op["description"] = "GET", sql_path, note
                    for key in ("body", "body-params"):
                        op.pop(key, None)
                    _name_by_handler(op, op_name, sql_path)
                    issues.append("operation '%s' is a PPL query written as a streaming expression that joins and groups in the stream "
                                  "handler: the smaller sides are held in the memory of one node" % op_name)
                    return True
            else:
                op["method"], op["path"] = "GET", sql_path
                if note:
                    op["description"] = note
                for key in ("body", "body-params"):
                    op.pop(key, None)
                _name_by_handler(op, op_name, sql_path)
                if "/select?" in sql_path:
                    issues.append("operation '%s' is a PPL selection of every field written for Solr's select handler" % op_name)
                elif "/stream?expr=" in sql_path:
                    issues.append("operation '%s' is a PPL query written as a streaming expression over /export, which Solr runs without a module" % op_name)
                else:
                    # the statement goes to the SQL handler, a module of Solr that has to be enabled
                    sql_operations.update((op_name, op["name"]))  # the schedules name it by either until the references are renamed
                    issues.append("operation '%s' is a PPL query written as a statement of Solr's SQL handler (/sql): start Solr with the module sql" % op_name)
                return True
        logger.warning("Skipping operation '%s': %s", op_name, reason)
        return exclude(op, reason, skipped)
    return None


def _cluster_objects(o):
    """What an operation creates on the cluster is remembered; snapshots and flushes are converted or left out."""
    op, op_type, op_name, skipped = o.op, o.op_type, o.op_name, o.skipped
    if op_type == "create-search-pipeline" and op.get("id") and isinstance(op.get("body"), dict):
        search_pipeline_bodies[op["id"]] = op["body"]
        set_search_pipelines(search_pipeline_bodies)

    if op_type == "register-ml-model":
        registers_embedding_model.append(op_name)
    if source_workload[0] == "vectorsearch" and op_type in COLLECTION_BACKUP_OPS:
        _convert_backup_operation(op, op_type)
        return True
    if op_type == "raw-request" and str(op.get("path", "")).startswith("/_flush"):
        logger.warning("Skipping operation '%s': %s", op_name, FLUSH_ALL_REASON)
        return exclude(op, FLUSH_ALL_REASON, skipped)


    path = str(op.get("path", ""))
    held = re.fullmatch(r"__J_(\d+)__", path)
    if held and int(held.group(1)) < len(jinja_tokens):
        path = _json_string(jinja_tokens[int(held.group(1))][0])  # a string with a template expression in it is held whole
    if op_type == "raw-request" and re.fullmatch(r"/[^/]+/_flush", path):
        return exclude(op, _FLUSH_ONE_REASON, skipped)
    return None


def _left_out_by_type(o):
    """Operation types and searches that have no Solr form."""
    op, op_type, op_name, skipped = o.op, o.op_type, o.op_name, o.skipped
    if op_type == "put-settings" and _sets_only_default_timeout(op):
        return False  # not left out: _apply_default_search_timeout sets it where the procedure creates the collection

    if op_type in unsupported_ops() or op_type in NO_RUNNER_OPS:
        logger.warning("Skipping unsupported operation '%s' (type: %s)", op_name, op_type)
        why = OP_REASONS.get(op_type) or (SNAPSHOT_REASON if op_type in SNAPSHOT_OPS
                                           else f"operation type '{op_type}' has no Solr counterpart")
        if source_workload[0] == "vectorsearch" and op_type in COLLECTION_BACKUP_DROPPED:
            why = COLLECTION_BACKUP_DROPPED[op_type]
        return exclude(op, why, skipped)

    # auto_date_histogram chooses its bucket interval from the matched data while it runs. A range facet takes the interval in
    # the request, so a port would time a fixed-gap range facet, which the date_histogram operations already do: left out
    if op_type in ("search", "paginated-search", "scroll-search"):
        body = op.get("body")
        if isinstance(body, dict):
            aggs = body.get("aggs") or body.get("aggregations") or {}
            if _has_auto_date_histogram(aggs):
                logger.warning("Skipping operation '%s': %s", op_name, AUTO_DATE_HISTOGRAM_REASON)
                return exclude(op, AUTO_DATE_HISTOGRAM_REASON, skipped, label=f"{op_name} (auto_date_histogram)")
    return None


def _solr_names(o):
    """The Solr name of the type, the fields a bulk has to know about, and the collection in place of the index."""
    op, op_type, issues, skipped = o.op, o.op_type, o.issues, o.skipped
    new_type = OP_MAP.get(op_type)
    if new_type and new_type != op_type:
        op["operation-type"] = new_type
        if "type" in op and op.get("type") == op_type:
            op["type"] = new_type

    # documents with objects go through the handler that flattens them
    if op.get("operation-type") == "bulk-index" and conversion_setup["collection"] in collections_with_objects:
        op.setdefault("update-handler", JSON_DOCS_HANDLER)

    if op.get("operation-type") == "bulk-index" and (zoneless_date_fields or _ZONELESS_DATE_FIELDS.get(conversion_setup["collection"])):
        op.setdefault("zoneless-date-fields", sorted(zoneless_date_fields | set(_ZONELESS_DATE_FIELDS.get(conversion_setup["collection"], ()))))
    if op.get("operation-type") == "bulk-index" and coerced_integer_fields:
        op.setdefault("coerce-integer-fields", sorted(coerced_integer_fields))
    if op.get("operation-type") == "bulk-index" and string_fields:
        op.setdefault("empty-string-fields", sorted(string_fields))
    if op.get("operation-type") == "bulk-index" and epoch_date_fields:
        op.setdefault("epoch-date-fields", dict(epoch_date_fields))
    if op.get("operation-type") == "bulk-index" and geo_point_field_names:
        op.setdefault("geo-point-fields", sorted(geo_point_field_names))

    # Rename index → collection
    if "index" in op:
        op["collection"] = op.pop("index")
    if "indices" in op:
        op["collection"] = op.pop("indices")
        # the one collection of a list is named as a string: the schema of an operation takes no list
        if isinstance(op["collection"], list) and len(op["collection"]) == 1:
            op["collection"] = op["collection"][0]
    if not resolve_collection_pattern(op, issues, skipped):
        return False
    return None


def _setup_operation_of_an_index(o):
    """A create-index, delete-index or force-merge takes the shape solr-orbit gives these steps."""
    op, op_type, issues, output_dir = o.op, o.op_type, o.issues, o.output_dir
    # For create-index → create-collection: inject absolute configset-path when available
    if op_type == "create-index" and output_dir:
        collection = op.get("collection", op.get("name", ""))
        if collection:
            configset_dir = os.path.join(os.path.abspath(output_dir), "configsets", configset_name(collection))
            if os.path.isdir(configset_dir):
                op.setdefault("configset-path", configset_dir)
                op.setdefault("configset", configset_name(collection))

    # Translate force-merge params
    if op_type == "force-merge" and "max-num-segments" in op:
        op["max-segments"] = op.pop("max-num-segments")

    # OpenSearch index settings (codec, refresh_interval, translog) have no meaning for
    # create-collection, whose runner never reads them
    if op_type == "create-index" and "settings" in op:
        del op["settings"]
        issues.append("create-collection: OpenSearch index settings dropped, Solr does not read them")

    if op_type in ("delete-index", "create-index"):
        setup = setup_operation(op_type)
        named_by = op.get("index") if isinstance(op.get("index"), str) else op.get("collection")
        if not setup and isinstance(named_by, str):
            # a step that names its own index, by a template whose default is one of the declared collections:
            # "{{ target_index_name | default('target_index') }}" -> that collection, and the config set of its default name
            named = re.search(r"default\(\s*['\"]([^'\"]+)['\"]\s*\)", named_by)
            declared = named.group(1) if named else named_by
            if declared in declared_collections:
                setup = setup_operation(op_type, named_by, configset=declared)
                if setup:
                    for key in ("index", "only-if-exists"):
                        op.pop(key, None)
        if setup:
            op.update(setup)
    return None


def _paged_and_special_searches(o):
    """Scrolls and search_after become cursors; two other searches have a form of their own."""
    op, op_type, issues, skipped = o.op, o.op_type, o.issues, o.skipped
    # A search paged with pages / results-per-page is OpenSearch Benchmark's scroll: Solr pages with a cursor
    if op_type == "search" and "pages" in op and _is_opensearch_body(op.get("body")):
        try:
            convert_scroll(op)
        except ValueError as exc:  # UntranslatableError, or a terms list that no separator fits
            logger.warning("Skipping operation '%s': %s", op.get("name", "?"), exc)
            return exclude(op, f"not translated: {exc}", skipped, label=f"{op.get('name', '?')} (not translated: {exc})")
        return True

    # A search_after is a page that starts after given sort values: Solr starts a cursor there
    if op_type in ("search", "paginated-search", "scroll-search") and isinstance(op.get("body"), dict) and "search_after" in op["body"]:
        try:
            if op_type != "search":
                raise ValueError("a paged operation starts its own cursor, so a search_after has nowhere to go")
            pipeline = (op.get("request-params") or {}).get("search_pipeline")
            hybrid = isinstance(op["body"].get("query"), dict) and "hybrid" in op["body"]["query"]
            op["body"] = search_after_body(op["body"], op.get("collection") or op.get("index") or conversion_setup["collection"], pipeline)
            if hybrid and pipeline is not None:
                op["request-params"].pop("search_pipeline")
                if not op["request-params"]:
                    del op["request-params"]
        except ValueError as exc:
            logger.warning("Skipping operation '%s': %s", op.get("name", "?"), exc)
            return exclude(op, f"not translated: {exc}", skipped, label=f"{op.get('name', '?')} (not translated: {exc})")
        return True

    # The random-vector-search of vectorsearch sends a {!knn} query of its own, so a request body that only names the fields a hit
    # returns (upstream's params files carry one) has nothing to translate and nothing to refuse
    if (op_type == "search" and op.get("param-source") == "random-vector-search-param-source" and isinstance(op.get("body"), dict)
            and op["body"] and set(op["body"]) <= HIT_FIELD_KEYS):
        op["body"] = {}

    if op_type == "search" and isinstance(op.get("body"), dict):
        path = top_by_last_document(op["body"])
        if path:
            for key in ("body", "index", "collection"):
                op.pop(key, None)
            op.update({"operation-type": "raw-request", "method": "GET", "path": path})
            issues.append("operation '%s' orders the buckets of a terms aggregation by the last document of each: written as a "
                          "streaming expression over /export, which returns those documents and reads every match" % op.get("name"))
            return True
    return None


def _search_body(o):
    """The body of a search, inline or in a file, translated to Solr's JSON request."""
    op, op_type, issues, skipped, source_dir, output_dir = o.op, o.op_type, o.issues, o.skipped, o.source_dir, o.output_dir
    # Translate search body from OpenSearch DSL to Solr JSON DSL
    if op_type in ("search", "paginated-search", "scroll-search"):
        body = op.get("body")
        try:
            expression = expression_query(op.get("name", ""), body.get("query")) if isinstance(body, dict) else None
            # the rest of the body is translated as strictly as any other: an aggregation or a key it drops would be measured as absent
            rest = translate_to_solr_json_dsl({k: v for k, v in body.items() if k != "query"}, strict=True) if expression else None
        except ValueError as exc:  # UntranslatableError, or a terms list that no separator fits
            logger.warning("Skipping operation '%s': %s", op.get("name", "?"), exc)
            return exclude(op, f"not translated: {exc}", skipped, label=f"{op.get('name', '?')} (not translated: {exc})")
        if expression:
            translated = rest
            translated["query"] = expression["query"]
            if "filter" in expression:
                translated["filter"] = expression["filter"] + translated.get("filter", [])
            if "params" in expression:
                translated["params"] = dict(translated.get("params", {}), **expression["params"])
            op["body"] = translated
        elif _is_opensearch_body(body):
            try:
                # a hybrid query is combined by the search pipeline the request names; Solr's request carries the combination itself
                pipeline = (op.get("request-params") or {}).get("search_pipeline")
                sampled = _sampled_search(body, pipeline)
                if sampled:
                    op["operation-type"], op["sample"], op["body"] = "sampled-search", sampled[0], sampled[1]
                    if pipeline is not None:
                        op["request-params"].pop("search_pipeline")
                        if not op["request-params"]:
                            del op["request-params"]
                    return True
                op["body"] = translate_to_solr_json_dsl(body, strict=True, search_pipeline=pipeline)
                if pipeline is not None:
                    op["request-params"].pop("search_pipeline")
                    if not op["request-params"]:
                        del op["request-params"]
            except ValueError as exc:  # UntranslatableError, or a terms list that no separator fits
                logger.warning("Skipping operation '%s': %s", op.get("name", "?"), exc)
                return exclude(op, f"not translated: {exc}", skipped, label=f"{op.get('name', '?')} (not translated: {exc})")

        # Load body from file if referenced
        body_file = op.get("body-params", {}).get("body") if isinstance(op.get("body-params"), dict) else None
        if body_file and isinstance(body_file, str) and not body_file.startswith("{"):
            body_abs = os.path.join(source_dir, body_file)
            # the name comes from the workload being converted: nothing outside it is read, and nothing outside the output is written
            # nor where the caller has no folder to hold it in, as for an operation written inside a procedure
            if not (is_inside(source_dir, body_abs) and is_inside(output_dir, os.path.join(output_dir, body_file))):
                return exclude(op, f"its body file '{body_file}' lies outside the workload, or the operation is written where its "
                                    "file cannot be found", skipped, label=f"{op.get('name', '?')} (body file not read)")
            if os.path.isfile(body_abs):
                try:
                    with open(body_abs, encoding="utf-8") as f:
                        body_dict = json.load(f)
                    if _is_opensearch_body(body_dict):
                        converted = translate_to_solr_json_dsl(body_dict, strict=True)
                        out_body_dir = os.path.join(output_dir, os.path.dirname(body_file))
                        os.makedirs(out_body_dir, exist_ok=True)
                        out_body_path = os.path.join(output_dir, body_file)
                        with open(out_body_path, "w", encoding="utf-8") as f:
                            json.dump(converted, f, indent=2)
                except ValueError as exc:  # UntranslatableError, or a file that is not JSON
                    logger.warning("Skipping operation '%s': body file '%s': %s", op.get("name", "?"), body_file, exc)
                    return exclude(op, f"its body file '{body_file}' was not translated: {exc}", skipped,
                                    label=f"{op.get('name', '?')} (body file not translated: {exc})")
                except OSError as exc:
                    issues.append(f"Could not read body file '{body_file}': {exc}")
    return None


_STEPS = (_left_out_by_name,
          _reindex_and_transforms,
          _bulk_through_a_pipeline,
          _merge_wait,
          _ppl_query,
          _cluster_objects,
          _left_out_by_type,
          _solr_names,
          _setup_operation_of_an_index,
          _paged_and_special_searches,
          _search_body)


def convert_operation(op, issues, skipped, source_dir, output_dir):
    """Convert an operation definition dict in-place.

    Returns True if the operation should be kept, False if it should be removed.
    """
    # Such a request names an OpenSearch path, so left as it is it would be sent to a Solr path that does not exist.
    if _is_raw_search(op):
        op["operation-type"] = "search"
        op.pop("path")
        op.pop("method", None)
    _apply_value_changes(op, issues)
    op_type = op.get("operation-type") or op.get("type", "")
    op_name = op.get("name", op_type)
    if "name" in op:
        upstream_name = solr_name = op["name"]
        solr_name = _AGG_TOKEN.sub("facet", solr_name)
        for token, replacement in _SOLR_TERMS:
            solr_name = token.sub(replacement, solr_name)
        if solr_name != upstream_name:
            op["name"] = renamed_operations.setdefault(upstream_name, solr_name)
    o = _Operation(op, op.get("operation-type") or op.get("type", ""), op_name, issues, skipped, source_dir, output_dir)
    # the first step that decides ends the conversion: True keeps the operation, False removes it
    for step in _STEPS:
        verdict = step(o)
        if verdict is not None:
            return verdict
    return True
