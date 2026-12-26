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

"""Paging: OpenSearch's search_after and scroll as Solr's cursorMark and range filters."""

import base64
import struct
import re
from datetime import datetime, timezone
from urllib.parse import quote_plus
from .field import normalize_field_name
from . import ppl
from .query import translate_query_node, TRANSLATION_NOTES, translate_to_solr_json_dsl
from .state import solr_field_types, conversion_setup


def _javabin_vlong(i: int) -> bytes:
    out = bytearray()
    while i & ~0x7F:
        out.append((i & 0x7F) | 0x80)
        i >>= 7
    out.append(i)
    return bytes(out)


def _cursor_mark(values: list) -> str:
    """
    Solr's cursorMark for the given sort values: Base64 of the JavaBin of the list (CursorMark#getSerializedTotem).

    Written for what was measured against Solr 10.1.0 and 11.0.0: non-negative longs (JavaBin SLONG) and strings, and (10.1.0) floats
    (JavaBin FLOAT, 4 bytes: a pfloat field's comparator value is a Float).
    """
    body = bytes([0x80 | len(values)])
    for v in values:
        if isinstance(v, float):
            body += bytes([8]) + struct.pack(">f", v)
        elif isinstance(v, str):
            b = v.encode("utf-8")
            body += bytes([0x20 | len(b)]) + b if len(b) < 31 else bytes([0x20 | 31]) + _javabin_vlong(len(b)) + b
        else:
            body += bytes([0x60 | v]) if v < 0x0F else bytes([0x60 | (v & 0x0F) | 0x10]) + _javabin_vlong(v >> 4)
    return base64.b64encode(bytes([2]) + body).decode()


# An instant with a trailing Z, or a date alone, which OpenSearch reads as that day at 00:00 UTC
_ISO_INSTANT = re.compile(r"(\d{4})-(\d{2})-(\d{2})(?:T(\d{2}):(\d{2}):(\d{2})(?:\.(\d{1,3}))?Z)?")


def _cursor_value(kind: str, value):
    """
    The value Solr keeps in a cursorMark for a sort value of OpenSearch's search_after, or None when it cannot be built.

    A plong sort carries its non-negative number. A pdate sort carries the instant in milliseconds since the epoch (a
    point field's comparator value, measured on Solr 10.1.0): OpenSearch takes an ISO instant in UTC or the same number.
    """
    if isinstance(value, bool):
        return None
    if kind == "pfloat" and isinstance(value, (int, float)):
        # a float field is sorted by its Float value; only non-negative finite values were compared with OpenSearch
        return float(value) if 0 <= value < 3e38 else None
    if isinstance(value, int):
        return value if 0 <= value < 2 ** 56 else None
    if kind == "pdate" and isinstance(value, str):
        m = _ISO_INSTANT.fullmatch(value)
        if m:
            year, month, day, hour, minute, second = (int(g or 0) for g in m.groups()[:6])
            millis = int((m.group(7) or "0").ljust(3, "0"))
            try:
                moment = datetime(year, month, day, hour, minute, second, tzinfo=timezone.utc)
            except ValueError:
                return None
            ms = int(moment.timestamp()) * 1000 + millis
            return ms if ms >= 0 else None
    return None


def _after_filter(fields: list, after: list) -> str:
    """The documents that sort after *after* by *fields*, ``[(name, type, order)]``, as a filter query."""
    def literal(kind, value):
        if kind != "pdate":
            return str(value)
        moment = datetime.fromtimestamp(value // 1000, tz=timezone.utc)
        return '"%s.%03dZ"' % (moment.strftime("%Y-%m-%dT%H:%M:%S"), value % 1000)

    clauses, equal = [], []
    for (name, kind, order), value in zip(fields, after):
        text = literal(kind, value)
        beyond = "%s:{%s TO *]" % (name, text) if order == "asc" else "%s:[* TO %s}" % (name, text)
        clauses.append("(%s)" % " AND ".join(equal + [beyond]) if equal else beyond)
        equal.append("%s:%s" % (name, text))
    return "(%s)" % " OR ".join(clauses) if len(clauses) > 1 else clauses[0]


def search_after_body(body: dict, collection: str, search_pipeline=None):
    """
    The Solr body for an OpenSearch search_after, a cursorMark built from the values. Raises ``ValueError`` when it cannot be built.

    A cursor's sort must end with the uniqueKey: ``id`` in the direction of the last sort clause, with a tie-break
    value that sorts after every id (``~``) for asc and before every id (empty) for desc, so that documents equal to
    the search_after values are skipped as OpenSearch skips them. Only plong sort fields with non-negative values are
    carried (and pfloat, measured on 100,000 documents), the case measured against OpenSearch; for anything else the operation is left out, because a search that
    drops the values would fetch the first page again and report success.
    """
    after, sort = body.get("search_after"), body.get("sort")
    # Solr 10.1.0 answers a cursorMark next to the combiner with HTTP 400 ("Unsupported functionality for Combined Queries"), so next
    # to a hybrid query the position is a filter on the sort fields
    hybrid = isinstance(body.get("query"), dict) and "hybrid" in body["query"]
    known = {name for name, _ in solr_field_types}
    if collection not in known:
        # an operation names its collection with a template ({{ index_name | default('big5') }}), which is a placeholder while
        # it is converted, or with a list of collections (an index pattern spelt out); the field types are kept under each
        # declared collection, and the first one that has them speaks for the list
        listed = [name for name in str(collection).split(",") if name in known]
        collection = listed[0] if listed else conversion_setup["collection"]
    clauses = sort if isinstance(sort, list) else [sort] if sort else []
    fields = []
    for clause in clauses:
        if isinstance(clause, str):
            fields.append((clause, "asc"))
        elif isinstance(clause, dict) and len(clause) == 1:
            (field, spec), = clause.items()
            if isinstance(spec, dict) and set(spec) - {"order"}:
                # missing and mode (and the like) decide which document a value belongs to; a cursor sorts by the value alone
                raise ValueError("search_after over a sort that sets %s is not translated" % sorted(set(spec) - {"order"}))
            order = spec.get("order", "asc") if isinstance(spec, dict) else spec
            fields.append((field, str(order).lower()))
        else:
            fields = None
            break
    if (not isinstance(after, list) or not fields or len(after) != len(fields)
            or any(order not in ("asc", "desc") for _, order in fields)
            or any(solr_field_types.get((collection, normalize_field_name(f))) not in ("plong", "pdate", "pfloat") for f, _ in fields)):
        raise ValueError("search_after is carried for plong, pdate and pfloat sort fields with non-negative values only")
    after = [_cursor_value(solr_field_types[(collection, normalize_field_name(f))], v) for (f, _), v in zip(fields, after)]
    if any(v is None for v in after):
        raise ValueError("search_after is carried for plong, pdate and pfloat sort fields with non-negative values only")
    if hybrid:
        translated = translate_to_solr_json_dsl({k: v for k, v in body.items() if k != "search_after"}, strict=True,
                                                search_pipeline=search_pipeline)
        described = [(normalize_field_name(f), solr_field_types[(collection, normalize_field_name(f))], order) for f, order in fields]
        translated["filter"] = [_after_filter(described, after)]
        TRANSLATION_NOTES.add("a search_after next to a hybrid query is written as a filter on the sort fields, since Solr refuses a "
                               "cursorMark with the combiner: it selects the documents after the given values, cannot continue from a page "
                               "it returned, and leaves out documents that lack a sort field")
        return translated
    translated = translate_to_solr_json_dsl({k: v for k, v in body.items() if k not in ("search_after", "sort")}, strict=True)
    direction = fields[-1][1]
    translated["sort"] = ",".join(f"{normalize_field_name(f)} {order}" for f, order in fields) + f",id {direction}"
    translated["params"] = dict(translated.get("params", {}), cursorMark=_cursor_mark(after + ["~" if direction == "asc" else ""]))
    return translated


def _without_doc_order(body: dict) -> dict:
    """*body* without the ``_doc`` clauses of its sort: Solr refuses a cursor over its internal document order."""
    if "sort" not in body:
        return body
    clauses = body["sort"] if isinstance(body["sort"], list) else [body["sort"]]
    kept = []
    for clause in clauses:
        if isinstance(clause, dict):
            clause = {field: order for field, order in clause.items() if field != "_doc"}
        if clause != "_doc" and clause != {}:
            kept.append(clause)
    body = {key: value for key, value in body.items() if key != "sort"}
    return dict(body, sort=kept) if kept else body


def top_by_last_document(body):
    """
    The request path for ``terms`` ordered by a ``top_metrics`` of the last document of each key, or None.

    A JSON facet cannot order its buckets by a value taken from one document. A streaming expression can: sorted by key and then
    newest first, ``unique`` keeps the last document of every key, and ``top`` orders those by the metric. Only the descending
    order of one metric is written: where documents without the metric come in an ascending order was not checked.
    """
    collection = conversion_setup["collection"]
    aggs = body.get("aggs") or body.get("aggregations")
    if not collection or set(body) - {"size", "query", "aggs", "aggregations"} or body.get("size") != 0 \
            or not isinstance(aggs, dict) or len(aggs) != 1:
        return None
    (agg,), terms = aggs.values(), None
    if not isinstance(agg, dict) or set(agg) - {"terms", "aggs", "aggregations"}:
        return None
    terms, inner = agg.get("terms"), agg.get("aggs") or agg.get("aggregations")
    if not isinstance(terms, dict) or set(terms) != {"field", "size", "order"} or not isinstance(inner, dict) or len(inner) != 1:
        return None
    (name, sub), = inner.items()
    metrics = sub.get("top_metrics") if isinstance(sub, dict) and set(sub) == {"top_metrics"} else None
    if not isinstance(metrics, dict) or set(metrics) != {"sort", "metrics"} or not isinstance(metrics["sort"], dict) \
            or list(metrics["sort"].values()) != ["desc"] or not isinstance(metrics["metrics"], dict) \
            or set(metrics["metrics"]) != {"field"}:
        return None
    metric = metrics["metrics"]["field"]
    if terms["order"] != {"%s.%s" % (name, metric): "desc"} or not isinstance(terms["size"], int):
        return None
    key, newest = normalize_field_name(terms["field"]), normalize_field_name(next(iter(metrics["sort"])))
    metric = normalize_field_name(metric)
    query = translate_query_node(body["query"]) if "query" in body else "*:*"
    if not isinstance(query, str) or "{!" in query:
        return None
    # OpenSearch puts no document without the key in a bucket, and none without the sort field in top_metrics
    present = "%s:* AND %s:*" % (key, newest)
    query = present if query == "*:*" else "(%s) AND %s" % (query, present)
    expr = 'top(n=%d, unique(search(JJ_COLLECTION, q=%s, fl="%s,%s,%s", sort="%s asc,%s desc", qt="/export"), over="%s"), sort="%s desc")' \
        % (terms["size"], ppl._stream_quoted(query), key, newest, metric, key, newest, key, metric)
    named = "{{collection_name | default('%s')}}" % collection
    return "/solr/%s/stream?expr=%s" % (named, named.join(quote_plus(part) for part in expr.split("JJ_COLLECTION")))


def convert_scroll(op: dict) -> None:
    """
    Rewrite a search with ``pages`` as a ``paginated-search``, which pages with Solr's cursorMark.

    The query becomes ``q`` (and its filters ``fq``); no ``fl`` is set, so every stored field comes back as OpenSearch
    returns ``_source``. A cursor needs a sort ending with the uniqueKey: upstream's sort gets ``id asc`` appended, and a
    search without one is sorted by ``id asc``. OpenSearch's scroll orders by score and then index order, which a cursor
    cannot use (``_docid_`` is refused). The ``_doc`` sort, OpenSearch's cheapest way to scroll, is the same index
    order, so it is dropped and the scroll is ordered by the key.
    """
    translated = translate_to_solr_json_dsl(_without_doc_order(op["body"]), strict=True)
    op.pop("body")
    op["operation-type"] = "paginated-search"
    op["q"] = translated["query"]
    if translated.get("filter"):
        op["fq"] = translated["filter"]
    sort = translated.get("sort")
    op["sort"] = "id asc" if not sort else (sort if re.search(r"(^|,)\s*id\s+(asc|desc)\s*$", sort) else sort + ",id asc")
    if "index" in op:
        op["collection"] = op.pop("index")
