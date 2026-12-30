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

"""
OpenSearch Query DSL to Solr Query Syntax Translation

This module handles translation of OpenSearch Query DSL (JSON-based query language)
to Solr's Lucene query syntax.

IMPORTANT: This module should ONLY be used when converting OpenSearch workloads.
Native Solr workloads should not go through this translation layer.
"""

import contextvars
import json
import logging
import math
import re
import struct
import sys
from datetime import date, datetime, time, timedelta, timezone
from xml.sax.saxutils import escape
from zoneinfo import ZoneInfo

from solrorbit.utils.terms import terms_filter

from .field import normalize_field_name
from .units import TIME_UNIT_MS
from .state import conversion_setup

logger = logging.getLogger(__name__)

# Approximations the translation makes that CONVERTED.md must state; the workload converter takes them after it has translated
# every body. A set, so a body translated twice says each once.
TRANSLATION_NOTES: set = set()


def take_translation_notes() -> list:
    """The approximations noted since the last call, in a stable order; the list is emptied."""
    notes = sorted(TRANSLATION_NOTES)
    TRANSLATION_NOTES.clear()
    return notes


def translate_opensearch_query(body: dict) -> dict:
    """
    Translate an OpenSearch query DSL dict to Solr query parameters.

    Supported patterns:
      - ``match_all``             → ``*:*``
      - ``term``                  → ``field:value``
      - ``terms``                 → ``field:(v1 v2 v3)`` or ``{!terms f=field}v1,v2,...``
      - ``match`` / ``match_phrase`` → ``field:value``
      - ``range``                 → ``field:[lo TO hi]``
      - ``exists``                → ``field:[* TO *]``
      - ``bool`` (must/should/must_not) → recursive translation in ``q``
      - ``bool.filter``           → Solr ``fq`` parameters (supports large term lists)
      - ``ids``                   → ``id:(id1 id2 ...)``

    Falls back to ``*:*`` for unrecognised patterns (logs warning).

    Args:
        body: OpenSearch query body dict with "query" key

    Returns:
        Dict with keys:
          - ``"q"``: Solr query string for the ``q`` parameter
          - ``"fq"``: list of Solr filter query strings for the ``fq`` parameter

    Examples:
        >>> translate_opensearch_query({"query": {"match_all": {}}})
        {'q': '*:*', 'fq': []}
        >>> translate_opensearch_query({"query": {"term": {"country": "US"}}})
        {'q': 'country:US', 'fq': []}
    """
    if not body or not isinstance(body, dict):
        return {"q": "*:*", "fq": []}
    query = body.get("query", {})
    fq_list = []

    # Top-level terms queries can be very large (thousands of values).
    # Route them directly to fq using {!terms f=...} for efficiency.
    if "terms" in query and len(query) == 1:
        fq_str = _translate_node_for_fq(query)
        if fq_str:
            fq_list.append(fq_str)
            return {"q": "*:*", "fq": fq_list}

    q = translate_query_node(query, fq_list=fq_list)
    return {"q": q, "fq": fq_list}


def extract_sort_parameter(body: dict) -> str:
    """
    Extract a Solr sort string from an OpenSearch sort clause.

    Args:
        body: OpenSearch query body dict with optional "sort" key

    Returns:
        Solr sort parameter string (e.g., "name_raw desc, score asc")
        or None if no sort clause present

    Examples:
        >>> extract_sort_parameter({"sort": [{"name.raw": "desc"}]})
        'name_raw desc'
    """
    if not isinstance(body, dict) or "sort" not in body:
        return None
    sort_clauses = body["sort"]
    if isinstance(sort_clauses, (dict, str)):
        sort_clauses = [sort_clauses]
    solr_sorts = []
    for clause in sort_clauses:
        if isinstance(clause, str):
            parts = clause.split()
            pairs = [(parts[0], parts[1] if len(parts) > 1 else None)] if parts else []
        elif isinstance(clause, dict):
            pairs = []
            for field, order_info in clause.items():
                if field == "_geo_distance":
                    geo_sort = _geo_distance_sort(order_info)
                    if geo_sort:
                        solr_sorts.append(geo_sort)
                    continue
                if isinstance(order_info, dict) and isinstance(order_info.get("nested"), dict):
                    nested_sort = _nested_sort(field, order_info)
                    if nested_sort:
                        solr_sorts.append(nested_sort)
                    continue
                if isinstance(order_info, dict):
                    order = order_info.get("order")
                elif isinstance(order_info, str):
                    order = order_info
                else:
                    order = None
                pairs.append((field, order))
        else:
            continue
        for field, order in pairs:
            # Solr has no field "_doc" (OpenSearch's index order) and calls the score "score"; it refuses a sort without
            # a direction, which OpenSearch defaults to asc for a field and desc for the score
            if field == "_doc":
                continue
            field = "score" if field == "_score" else normalize_field_name(field)
            solr_sorts.append(f"{field} {order or ('desc' if field == 'score' else 'asc')}")
    return ", ".join(solr_sorts) if solr_sorts else None


# ---------------------------------------------------------------------------
# Internal helper functions
# ---------------------------------------------------------------------------

_GEO_SORT_SETTINGS = {"order", "unit", "distance_type"}


def _geo_distance_sort(order_info):
    """An OpenSearch ``_geo_distance`` sort as ``geodist(<field>_ll,lat,lon) <order>`` on the LatLonPointSpatialField companion, or None
    when it cannot be written.

    OpenSearch's sort and Solr's ``geodist`` both take Lucene's haversine over the quantized point, so the order is the same; the unit
    only scales the value, which does not change the order. A ``mode``, a distance type other than arc, ``ignore_unmapped`` and
    ``validation_method`` are not translated. Without this the clause would be written as a sort on a field named ``_geo_distance``,
    which Solr refuses with HTTP 400.
    """
    points = [name for name in order_info if name not in _GEO_SORT_SETTINGS] if isinstance(order_info, dict) else []
    order = order_info.get("order", "asc") if isinstance(order_info, dict) else None
    if (len(points) != 1 or order not in ("asc", "desc") or order_info.get("distance_type", "arc") != "arc"
            or set(order_info) - _GEO_SORT_SETTINGS - set(points)):
        message = ("a _geo_distance sort with %r is not translated: only one origin with an order, a unit and the arc distance type "
                   "are written as geodist()" % (order_info,))
        if _strict.get():
            raise UntranslatableError(message)
        logger.warning(message)
        return None
    try:
        lat, lon = _lat_lon(order_info[points[0]], "the origin of a _geo_distance sort")
    except (UntranslatableError, ValueError) as error:
        if _strict.get():
            raise UntranslatableError(str(error))
        logger.warning("%s", error)
        return None
    TRANSLATION_NOTES.add(
        "a _geo_distance sort is written as geodist(%s,lat,lon) on a LatLonPointSpatialField; Solr returns the value "
        "as a float32, so a field that lists the distance shows it less exactly than OpenSearch's double" % _latlon_field("<field>"))
    return "geodist(%s,%s,%s) %s" % (_latlon_field(normalize_field_name(points[0])), "%.12g" % lat, "%.12g" % lon, order)


# The score modes of a block join for each OpenSearch sort mode (``sum`` is the block join's ``total``).
_BLOCK_JOIN_SCORE = {"min": "min", "max": "max", "avg": "avg", "sum": "total"}
# What the date a child is scored by may be before and after: a reference far outside any data, so that a request with no stated range
# still sorts, to the precision of a 32-bit float over that distance. A workload states its own range with these parameters.
_SORT_RANGE_START = "{{ nested_sort_start | default('1970-01-01T00:00:00Z') }}"
_SORT_RANGE_END = "{{ nested_sort_end | default('2100-01-01T00:00:00Z') }}"


def _nested_sort(field: str, order_info: dict):
    """A sort over a leaf of a nested field in Solr, or None when it cannot be written.

    OpenSearch sorts a parent by the minimum of its children's values in an ascending sort and by the maximum in a descending
    one unless ``mode`` says otherwise. Solr's ``childfield`` does exactly those two. The other modes (``avg``, ``sum``, ``min``
    descending, ``max`` ascending) are written as a sort by the block join's own score of a child query that scores each child by
    its date; ``median`` is refused by OpenSearch itself."""
    path = order_info["nested"].get("path")
    order = order_info.get("order", "asc")
    mode = order_info.get("mode") or ("max" if order == "desc" else "min")
    leaf = field[len(path) + 1:] if isinstance(path, str) and field.startswith(path + ".") else None
    request = _nested_request.get()
    exact = (mode, order) in (("min", "asc"), ("max", "desc"))
    scored = mode in _BLOCK_JOIN_SCORE and not exact and _nested_leaf_types.get(normalize_field_name(leaf or "")) == "pdate"
    if (leaf is None or request is None or set(order_info["nested"]) - {"path"} or order not in ("asc", "desc")
            or not (exact or scored)):
        message = ("sort over nested path %r on %r with mode %r and order %r is not translated: Solr's childfield sorts a parent "
                   "by its smallest child value ascending and its largest descending, and the other modes of a date leaf are "
                   "written as a block join score (OpenSearch does not sort by median over a nested path)" % (path, field, mode, order))
        if _strict.get():
            raise UntranslatableError(message)
        logger.warning(message)
        return None
    child_path = path.replace(".", "/")
    request["params"]["pw"] = _NESTED_PARENTS
    # A parent with no child has no value: Solr scores it 0, which sorts it FIRST in an ascending sort, while OpenSearch puts a parent
    # with no value last. An ascending sort therefore leads with "has a child", which keeps every parent in the hit count.
    leading = ""
    if order == "asc" or (not exact and mode != "sum" and order == "desc"):
        request["params"]["hc"] = "{!parent which=$pw v='_nest_path_:\"/%s\"'}" % child_path
        leading = "exists(query($hc)) desc, "
    if exact:
        request["params"]["bjq"] = '{!parent which=$pw score=max v=\'_nest_path_:"/%s"\'}' % child_path
        return "%schildfield(%s,$bjq) %s" % (leading, normalize_field_name(leaf), order)
    date = normalize_field_name(leaf)
    # A child's score is a float and a function query scores a negative value as 0, so the scored value is a distance that is never
    # negative: from the start of the range for an ascending sort, to the end of it for a descending one (the opposite extreme
    # of the children is taken and the order is reversed); a sum of dates is scored as the dates are.
    if mode == "sum":
        function, score_mode, direction = "ms(%s)" % date, "total", order
    elif order == "asc":
        function, score_mode, direction = "ms(%s,%s)" % (date, _SORT_RANGE_START), _BLOCK_JOIN_SCORE[mode], "asc"
    else:
        function = "ms(%s,%s)" % (_SORT_RANGE_END, date)
        score_mode, direction = _BLOCK_JOIN_SCORE[{"min": "max", "max": "min", "avg": "avg"}[mode]], "asc"
    request["params"]["cq"] = "{!bool filter='_nest_path_:\"/%s\"' must='{!func}%s'}" % (child_path, function)
    request["params"]["bjq"] = "{!parent which=$pw score=%s v=$cq}" % score_mode
    # Solr keeps the result of a sort by a function under a key that does not name the score mode, so two requests that differ only
    # in it would share one result
    request["no_result_cache"] = True
    TRANSLATION_NOTES.add(
        "A sort over a nested field by `%s` %s is a sort by a block join score, and a score is a 32-bit float: dates that differ by "
        "less than the float's step at the score can tie (about 2 minutes at 2016 counted from 1970-01-01 when sorting ascending, "
        "about 4 minutes counted back from 2100-01-01 when descending, about 16 seconds when the reference date is set 8 years from "
        "the data). The workload parameters `nested_sort_start` and `nested_sort_end` set the reference dates; set them to the "
        "data's own range for the best order." % (mode, order))
    return "%squery($bjq) %s" % (leading, direction)


def translate_query_node(node: dict, fq_list: list = None) -> str:
    """Recursively translate a single OpenSearch query node to Solr syntax.

    Args:
        node: OpenSearch query node dict
        fq_list: Optional list to collect Solr fq filter strings. When provided,
                 bool.filter clauses are appended here instead of inlined in q.
    """
    if not node or not isinstance(node, dict):
        return "*:*"

    if "match_all" in node:
        return "*:*"

    if "match_none" in node:
        return "-*:*"

    if "geo_bounding_box" in node:
        return _geo_bounding_box_query(node["geo_bounding_box"])

    if "geo_shape" in node:
        return _geo_shape_query(node["geo_shape"])

    if "geo_distance" in node:
        return _geo_distance_query(node["geo_distance"])

    if "geo_polygon" in node:
        return _geo_polygon_query(node["geo_polygon"])

    if "term" in node:
        for field, value in node["term"].items():
            v = value.get("value", value) if isinstance(value, dict) else value
            field = normalize_field_name(field)
            # A value with a space is one term, so it is quoted as `terms` does: unquoted, the space ends the value
            if re.search(r"\s", str(v)):
                return f'{field}:"{_escape_solr_phrase(v)}"'
            return f"{field}:{_escape_solr_value(v)}"

    if "terms" in node:
        for field, values in node["terms"].items():
            if field.startswith("_"):
                continue
            field = normalize_field_name(field)
            return _translate_terms_clause(field, values)

    if "match" in node or "match_phrase" in node:
        sub = node.get("match") or node.get("match_phrase")
        if isinstance(sub, dict):
            for field, value in sub.items():
                # Skip empty field names or metadata fields
                if not field or field.startswith("_"):
                    continue
                v = value.get("query", value) if isinstance(value, dict) else value
                field = normalize_field_name(field)
                # For phrase queries, wrap in quotes if not already
                if "match_phrase" in node and not (isinstance(v, str) and v.startswith('"')):
                    return f'{field}:"{_escape_solr_phrase(v)}"'
                # a text of several words is the OR of its terms on the field, so the field takes them all: `text:a b` would give it `a`
                # alone and leave `b` to the default field, which a request may not have
                if "match" in node and isinstance(v, str) and len(v.split()) > 1:
                    return "%s:(%s)" % (field, " ".join(_escape_solr_value(term) for term in v.split()))
                return f"{field}:{_escape_solr_value(v)}"
        # If sub is not a dict or has no valid fields, fall back
        logger.warning(
            "match/match_phrase query has invalid structure: %s. Using *:*",
            sub
        )
        return "*:*"

    if "query_string" in node:
        text = _query_string_text(node["query_string"])
        if text is not None:
            return "(%s)" % text

    for kind in ("prefix", "wildcard", "regexp"):
        if kind in node:
            text = _multi_term_text(kind, node[kind])
            if text is not None:
                return text

    if "neural" in node:
        text = _neural_text(node["neural"])
        if text is not None:
            return text

    if "span_near" in node:
        xml = _span_xml(node)
        if xml is not None:
            return _nested_query("{!xmlparser}" + xml)

    if "intervals" in node:
        text = _intervals_text(node["intervals"])
        if text is not None:
            return text

    if "range" in node:
        for field, bounds in node["range"].items():
            field = normalize_field_name(field)
            lo, lo_bracket, hi, hi_bracket = _range_bounds(bounds)
            if field in _range_fields:
                return _range_field_clause(field, lo, lo_bracket, hi, hi_bracket)
            return f"{field}:{lo_bracket}{lo} TO {hi}{hi_bracket}"

    if "exists" in node:
        field = node["exists"].get("field", "*")
        field = normalize_field_name(field)
        return f"{field}:[* TO *]"

    if "ids" in node:
        values = node["ids"].get("values", [])
        if values:
            escaped = " ".join(_escape_solr_value(v) for v in values)
            return f"id:({escaped})"
        return "*:*"

    if "nested" in node:
        return _nested_clause(node["nested"])

    if "bool" in node:
        bool_q = node["bool"]
        parts = []

        def _add_to_q(clauses, prefix):
            if not clauses:
                return
            if isinstance(clauses, dict):
                clauses = [clauses]
            for clause in clauses:
                sub = translate_query_node(clause, fq_list=fq_list)
                if sub and sub != "*:*":
                    parts.append(f"{prefix}({sub})")

        def _add_to_fq(clauses):
            """Translate bool.filter clauses to Solr fq parameters."""
            if not clauses:
                return
            if isinstance(clauses, dict):
                clauses = [clauses]
            for clause in clauses:
                fq_str = _translate_node_for_fq(clause)
                if fq_str:
                    fq_list.append(fq_str)

        _add_to_q(bool_q.get("must"), "+")
        _add_to_q(bool_q.get("must_not"), "-")

        # bool.filter → Solr fq when fq_list is available; otherwise inline in q
        if fq_list is not None:
            _add_to_fq(bool_q.get("filter"))
        else:
            _add_to_q(bool_q.get("filter"), "+")

        shoulds = bool_q.get("should", [])
        if isinstance(shoulds, dict):
            shoulds = [shoulds]
        should_parts = [translate_query_node(s, fq_list=fq_list) for s in shoulds]
        should_parts = [s for s in should_parts if s and s != "*:*"]
        if should_parts:
            parts.append("(" + " ".join(should_parts) + ")")

        if parts and all(part.startswith("-") for part in parts):
            # Nothing positive selects the documents, so say "all documents" first. Lucene reads a group of
            # prohibited clauses alone as matching nothing, and this one may be nested in a required clause.
            parts.insert(0, "*:*")
        return " ".join(parts) if parts else "*:*"

    # Unknown / untranslatable query node
    if _strict.get():
        raise UntranslatableError("query type %s has no Solr translation" % list(node.keys()))
    logger.warning(
        "Cannot translate OpenSearch query type '%s' to Solr syntax. "
        "Falling back to q=*:* (results may not match workload intent). "
        "Consider rewriting this operation as a native Solr workload task.",
        list(node.keys()),
    )
    return "*:*"


def _translate_terms_clause(field: str, values: list) -> str:
    """
    Write a terms list as one Lucene clause, ``field:(v1 v2 ...)``, whatever its length: a value with a space is quoted, nothing else is
    decided by the number of values. This is the form of a terms query that sits in ``q``. A terms query that is a filter (the top-level
    query, or a clause of a ``bool`` filter that goes to ``fq``) is written by ``_translate_node_for_fq`` as ``{!terms f=field}v1,v2,...``
    instead, again whatever the length. A terms query anywhere else (under ``must``, ``should``, ``must_not``) comes here, so a long list
    there is a long clause in ``q``.
    """
    escaped = " ".join(
        f'"{_escape_solr_phrase(v)}"' if " " in str(v) else _escape_solr_value(v)
        for v in values
    )
    return f"{field}:({escaped})"


def _translate_node_for_fq(node: dict) -> str:
    """
    Translate a single query node to a Solr fq string.

    For terms clauses, uses the efficient ``{!terms f=field}v1,v2,...`` syntax
    which Solr handles as a cached bitset — ideal for large term lists in filters.

    For other clause types, delegates to _translate_query_node() without fq_list
    (filter sub-clauses are flattened into a single fq string).
    """
    if not node or not isinstance(node, dict):
        return None

    # terms → {!terms f=field}v1,v2,...  (Solr's efficient bitset filter)
    if "terms" in node:
        for field, values in node["terms"].items():
            if field.startswith("_"):
                continue
            field = normalize_field_name(field)
            if not values:
                return None
            return terms_filter(field, values)

    # range, term, exists, match etc. — translate normally
    return translate_query_node(node, fq_list=None)


def _escape_solr_value(value) -> str:
    """Escape special Lucene/Solr query characters in a field value."""
    special = r'+-&&||!(){}[]^"~*?:\/'
    if isinstance(value, float) and value.is_integer():
        # A JSON number such as -1.0 that names a whole number: the explain writes integer fields that way, and Solr reads "-1" on a float field too.
        value = int(value)
    if value == "":
        # An empty value is a term of its own on a string field; written bare, the query does not parse (`F:` followed by a closing parenthesis)
        return '""'
    result = []
    for char in str(value):
        if char in special:
            result.append('\\' + char)
        else:
            result.append(char)
    return ''.join(result)


def _escape_solr_phrase(value) -> str:
    """
    Escape a phrase value for Solr phrase queries.

    For phrases, we only need to escape quotes (and backslashes).
    Other special characters are OK within quotes.
    """
    return str(value).replace('\\', '\\\\').replace('"', '\\"')


_FVF_MODIFIERS = {
    "none": "{x}", "log": "log({x})", "log1p": "log(sum({x},1))", "log2p": "log(sum({x},2))",
    "ln": "ln({x})", "ln1p": "ln(sum({x},1))", "ln2p": "ln(sum({x},2))",
    "square": "pow({x},2)", "sqrt": "sqrt({x})", "reciprocal": "recip({x},1,1,0)",
}
_DISTANCE_TO_KM = {"km": 1.0, "m": 0.001, "mi": 1.609344}


def _num(value) -> str:
    """A number as Solr reads it: an integral value without a fraction, otherwise Python's shortest repr."""
    value = float(value)
    return str(int(value)) if value.is_integer() else repr(value)


def _distance_km(value):
    m = re.fullmatch(r"\s*([0-9.]+)\s*(km|mi|m)?\s*", str(value))
    if not m:
        return None
    return float(m.group(1)) * _DISTANCE_TO_KM[m.group(2) or "m"]


def _geo_origin(origin):
    """lat,lon of an OpenSearch geo origin given as "lat, lon", {"lat": .., "lon": ..} or [lon, lat]; None otherwise."""
    if isinstance(origin, str):
        parts = [p.strip() for p in origin.split(",")]
        if len(parts) == 2 and all(re.fullmatch(r"-?[0-9.]+", p) for p in parts):
            return "%s,%s" % tuple(parts)
        return None
    if isinstance(origin, dict) and {"lat", "lon"} <= set(origin):
        return "%s,%s" % (_num(origin["lat"]), _num(origin["lon"]))
    if isinstance(origin, list) and len(origin) == 2:
        return "%s,%s" % (_num(origin[1]), _num(origin[0]))
    return None


def _function_score_to_func(fs: dict):
    """
    The Solr function query of an OpenSearch ``function_score`` with one function over ``match_all``, or None.

    Translated (each row measured per document against OpenSearch): ``field_value_factor`` with any modifier, and
    ``gauss`` / ``exp`` / ``linear`` decays on a geo point. With ``match_all`` as the query every document scores 1,
    so ``boost_mode`` does not change the result. Anything else (several functions, ``weight``, ``missing``, numeric
    or date decays, a scoring inner query) returns None and is reported as untranslated.
    """
    inner = fs.get("query", {"match_all": {}})
    if set(fs) - {"query", "field_value_factor", "gauss", "exp", "linear", "boost_mode"} or \
            not (isinstance(inner, dict) and set(inner) == {"match_all"}):
        return None
    functions = [k for k in ("field_value_factor", "gauss", "exp", "linear") if k in fs]
    if len(functions) != 1:
        return None
    name, conf = functions[0], fs[functions[0]]
    if name == "field_value_factor":
        if set(conf) - {"field", "factor", "modifier"} or "field" not in conf:
            return None
        modifier = _FVF_MODIFIERS.get(conf.get("modifier", "none"))
        if modifier is None:
            return None
        field = normalize_field_name(conf["field"])
        factor = conf.get("factor", 1)
        x = field if float(factor) == 1.0 else "product(%s,%s)" % (field, _num(factor))
        return modifier.format(x=x)
    if not isinstance(conf, dict) or len(conf) != 1:
        return None
    (field, params), = conf.items()
    if not isinstance(params, dict) or set(params) - {"origin", "scale", "offset", "decay"}:
        return None
    origin = _geo_origin(params.get("origin"))
    scale = _distance_km(params.get("scale"))
    offset = _distance_km(params.get("offset", "0km"))
    decay = float(params.get("decay", 0.5))
    if origin is None or not scale or offset is None or not 0 < decay < 1:
        return None
    d = "geodist(%s,%s)" % (normalize_field_name(field), origin)
    if offset:
        d = "max(sub(%s,%s),0)" % (d, _num(offset))
    if name == "gauss":
        return "exp(div(product(-1,pow(%s,2)),%r))" % (d, -scale * scale / math.log(decay))
    if name == "exp":
        return "exp(product(%r,%s))" % (math.log(decay) / scale, d)
    s_lin = scale / (1.0 - decay)
    return "max(div(sub(%r,%s),%r),0)" % (s_lin, d, s_lin)


class UntranslatableError(ValueError):
    """A body holds a form that has no Solr translation yet (raised in strict mode only)."""


# Set for the length of one translate_to_solr_json_dsl call, so that the recursive helpers need no extra parameter
# and every other caller keeps the lenient behaviour.
_strict = contextvars.ContextVar("solr_orbit_translate_strict", default=False)

# A nested field's objects are child documents of one block, and a block join needs a query for each side. The side that selects
# parents is one filter (`which`); the child query cannot be written into the parent's query string, so it is passed by reference as a
# request parameter. The request being translated collects those parameters here, and the request's own `fields` for `inner_hits`.
_NESTED_PARENTS = "*:* -_nest_path_:*"
_nested_request = contextvars.ContextVar("solr_orbit_nested_request", default=None)

# Whether the mapping of the workload being converted declares a nested field. Then the children are documents of the collection,
# and a request that does not exclude them counts them too (`match_all`: 2,977 for 1,000 questions): OpenSearch hides them.
_workload_has_nested = False


# The Solr field type of each leaf of the nested fields of the workload being converted (``{"date": "pdate"}``); a sort mode that
# Solr's ``childfield`` does not have is written only for date leaves.
_nested_leaf_types: dict = {}


# The range fields of the workload being converted and their types (``{"TRANGE": "double_range"}``). A query on one asks for the
# stored range to intersect the query's, as OpenSearch's range query does.
_range_fields: dict = {}


# Fields whose terms Solr stores as written (a ``string`` field, which is OpenSearch's ``keyword``): the Lucene syntax does not lower-case a value
# for them. Set by the converter from the schema it writes; empty means no field is known to be unanalysed.
_unanalysed_fields: set = set()


def set_unanalysed_fields(names) -> None:
    """Say which fields of the workload being converted are stored as written, without analysis."""
    global _unanalysed_fields
    _unanalysed_fields = set(names)


def set_schema_fields(names) -> None:
    """Say which fields the schemas of the workload being converted name, so that a ``_source`` that excludes fields can list the others."""
    global _schema_fields
    _schema_fields = set(names)


_schema_fields = set()
# The fields a schema holds that no document carries and no request returns
# The field a term that names none is searched in; the workload converter sets it from the index settings
default_search_field = ["_text_"]
# The analysed text fields of the schemas of this workload
_text_fields = set()

_INTERNAL_FIELDS = {"_version_", "_root_", "_text_"}


def set_range_fields(fields) -> None:
    """Say which fields of the workload being converted are range fields, and of which type each is."""
    global _range_fields
    _range_fields = dict(fields)


_FLOAT32_MAX = 3.4028234663852886e38
# The widest bound of each number kind: Solr's numericRange parser reads numbers only, neither ``*`` nor an infinity.
_RANGE_LIMITS = {
    "integer_range": (-2**31, 2**31 - 1),
    "long_range": (-2**63, 2**63 - 1),
    "float_range": (-_FLOAT32_MAX, _FLOAT32_MAX),
    "double_range": (-sys.float_info.max, sys.float_info.max),
}


def _next_float32(value: float, upwards: bool) -> float:
    """The float32 next to ``value``."""
    bits = struct.unpack("<i", struct.pack("<f", value))[0]
    if value == 0:
        bits = 1 if upwards else -0x7FFFFFFF
    else:
        bits += 1 if (value > 0) == upwards else -1
    return struct.unpack("<f", struct.pack("<i", bits))[0]


def _range_end(kind: str, value, exclusive: bool, upper: bool):
    """One end of a ``numericRange`` value, which includes both its ends: an exclusive bound is the neighbouring number."""
    if value == "*":
        return _RANGE_LIMITS[kind][1 if upper else 0]
    if not exclusive:
        return value
    try:
        if kind in ("integer_range", "long_range"):
            return int(str(value)) + (-1 if upper else 1)
        if kind == "float_range":
            return _next_float32(float(value), not upper)
        return math.nextafter(float(value), -math.inf if upper else math.inf)
    except ValueError:
        _refuse("an exclusive bound of a range field that is not a number is not translated")
        return value


def _is_empty_range(low, high) -> bool:
    """Whether no number is between the two ends, which OpenSearch answers with nothing and Solr's parser refuses."""
    try:
        return float(low) > float(high)
    except ValueError:  # a parameter of the workload, known when it runs
        return False


def _range_field_clause(field: str, lo, lo_bracket, hi, hi_bracket) -> str:
    """The stored ranges that intersect the query's. A numeric range field has a query of its own; a date range is two dates, of
    which a stored [a, b] intersects [lo, hi] when a <= hi and b >= lo (strict for a bound written ``gt``/``lt``)."""
    kind = _range_fields[field]
    if kind in _RANGE_LIMITS:
        low = _range_end(kind, lo, exclusive=lo_bracket == "{", upper=False)
        high = _range_end(kind, hi, exclusive=hi_bracket == "}", upper=True)
        if _is_empty_range(low, high):
            return "(-*:*)"
        return _nested_query("{!numericRange criteria=intersects field=%s}[%s TO %s]" % (field, low, high))
    low = "{" if lo_bracket == "{" else "["
    high = "}" if hi_bracket == "}" else "]"
    return f"({field}_gte:[* TO {hi}{high} AND {field}_lte:{low}{lo} TO *])"


def set_nested_leaf_types(types: dict) -> None:
    """Say which Solr field type each leaf of the workload's nested fields has."""
    global _nested_leaf_types
    _nested_leaf_types = dict(types)


def set_nested_fields_present(present: bool) -> None:
    """Say whether the workload being converted declares a nested field; every request is then limited to the parents."""
    global _workload_has_nested
    _workload_has_nested = bool(present)


def _strip_nested_path(node, prefix: str):
    """A copy of a query in which every key naming a field of the nested path, ``answers.date``, names the child's own field ``date``."""
    if isinstance(node, dict):
        return {(k[len(prefix):] if isinstance(k, str) and k.startswith(prefix) else k): _strip_nested_path(v, prefix)
                for k, v in node.items()}
    if isinstance(node, list):
        return [_strip_nested_path(v, prefix) for v in node]
    if isinstance(node, str) and node.startswith(prefix) and "." not in node[len(prefix):]:
        return node[len(prefix):]
    return node


def _nested_child_query(path: str, inner) -> str:
    """The query selecting the child documents of ``path`` that match ``inner`` (a query in the child's own field names)."""
    return '_nest_path_:"/%s" AND (%s)' % (path.replace(".", "/"), translate_query_node(inner))


def _nested_clause(conf) -> str:
    """A ``nested`` query as a block join: the parents that have a child of the path matching the inner query."""
    request = _nested_request.get()
    if request is None or not isinstance(conf, dict) or not isinstance(conf.get("path"), str) or not isinstance(conf.get("query"), dict):
        raise UntranslatableError("a nested query without a path or an inner query, or outside a request, is not translated")
    unknown = set(conf) - {"path", "query", "inner_hits", "score_mode", "ignore_unmapped"}
    if _strict.get() and unknown:
        raise UntranslatableError("nested query option(s) %s are not translated" % sorted(unknown))
    path = conf["path"]
    params = request["params"]
    name = "nq%d" % sum(1 for key in params if key.startswith("nq"))
    params[name] = _nested_child_query(path, _strip_nested_path(conf["query"], path + "."))
    params["pw"] = _NESTED_PARENTS
    inner_hits = conf.get("inner_hits")
    if inner_hits is not None:
        if not isinstance(inner_hits, dict) or set(inner_hits) - {"size"}:
            if _strict.get():
                raise UntranslatableError("inner_hits option(s) %s are not translated" % sorted(set(inner_hits or {}) - {"size"}))
        # OpenSearch's inner_hits size is 3 unless stated; the children come back under the path's name beside the parent's fields
        size = inner_hits.get("size", 3) if isinstance(inner_hits, dict) else 3
        request["fields"] = "*,[child childFilter=$%s limit=%d]" % (name, size)
    return "{!parent which=$pw v=$%s}" % name


def translate_to_solr_json_dsl(body: dict, strict: bool = False, search_pipeline=None) -> dict:
    """
    Translate an OpenSearch query body to Solr JSON Query DSL format.

    Output is a valid Solr JSON Query DSL body for POSTing to the
    ``/solr/{collection}/query`` endpoint (Mode 2 of SolrSearch runner).
    The ``"query"`` value is always a string, making it Mode 2 compatible.

    Args:
        body: OpenSearch query body dict (may contain "query", "aggs", "size", "sort")
        strict: raise ``UntranslatableError`` for a query type or aggregation with no translation, instead of
                falling back to ``*:*`` or dropping the aggregation (which leaves an operation that measures
                something else).
        search_pipeline: the search pipeline the request names (its id or its body), which combines the results of a
                ``hybrid`` query; a body that carries its own ``search_pipeline`` takes that one.

    Returns:
        Solr JSON Query DSL dict with keys:
          - ``query``: Lucene query string
          - ``filter``: list of filter query strings (omitted if empty)
          - ``limit``: number of results (omitted if not specified)
          - ``sort``: sort string (omitted if not specified)
          - ``facet``: Solr JSON Facet API dict (omitted if no aggregations)
    """
    token = _strict.set(strict)
    nested_token = _nested_request.set({"params": {}, "fields": None, "no_result_cache": False})
    pipeline_token = _request_pipeline.set(search_pipeline)
    try:
        result = _translate_to_solr_json_dsl(body)
        request = _nested_request.get()
        if request["params"]:
            result["params"] = dict(result.get("params", {}), **request["params"])
        if request["fields"]:
            result["fields"] = request["fields"]
        if request["no_result_cache"]:
            query = result["query"]
            if query.startswith("{!"):
                raise UntranslatableError("a sort by a block join score cannot be combined with a query that starts with local parameters")
            result["query"] = "{!cache=false}" + query
        if _workload_has_nested:
            result["filter"] = list(result.get("filter", [])) + ["-_nest_path_:*"]
        return result
    finally:
        _request_pipeline.reset(pipeline_token)
        _nested_request.reset(nested_token)
        _strict.reset(token)


# The top-level keys of a search body that the translation carries over; in strict mode any other key (post_filter, collapse,
# min_score, from, _source, highlight, ...) leaves the operation out, since a body without it measures another request.
# track_total_hits is carried as the request's own hit count: Solr always counts them.
_CARRIED_BODY_KEYS = {"query", "size", "sort", "aggs", "aggregations", "track_total_hits", "min_score", "collapse", "post_filter",
                      "from", "timeout", "_source"}

# The options of a terms aggregation that are carried over; any other (include, exclude, missing, order, min_doc_count, ...)
# changes the buckets and leaves the operation out in strict mode.
_CARRIED_TERMS_OPTIONS = {"field", "size", "collect_mode", "execution_hint"}
_EXECUTION_HINT_METHOD = {"global_ordinals": "dv", "map": "dvhash"}


def _refuse(message: str):
    """A form with no translation: refused in strict mode, left out of the body with a warning otherwise."""
    if _strict.get():
        raise UntranslatableError(message)
    logger.warning("%s — not translated", message)


def _search_timeout_ms(value):
    """The ``timeout`` of an OpenSearch search (``1m``, ``500ms``, ``-1`` for none) in milliseconds; None for none or for what cannot be read."""
    if value in (-1, "-1"):
        return None
    match = re.fullmatch(r"([1-9][0-9]*)(ms|s|m|h|d)", value) if isinstance(value, str) else None
    if not match:
        _refuse("timeout %r is not a duration of whole ms, s, m, h or d" % (value,))
        return None
    return int(match.group(1)) * TIME_UNIT_MS[match.group(2)]


def _source_fields(source):
    """The Solr ``fields`` of an OpenSearch ``_source`` that lists the fields to return, or None when it asks for everything or cannot be written."""
    if source is True:
        return None
    names = source.get("includes") if isinstance(source, dict) else source
    excludes = source.get("excludes") if isinstance(source, dict) else None
    extra = set(source) - {"includes", "excludes"} if isinstance(source, dict) else set()
    plain = lambda listed: isinstance(listed, list) and listed and all(isinstance(n, str) and n and "*" not in n for n in listed)  # noqa: E731
    if excludes and names is None and not extra and plain(excludes):
        # Solr's fl cannot leave a field out ("*,-f" is refused), so the request lists every field the schema names but the excluded ones
        left = [n for n in sorted(_schema_fields - _INTERNAL_FIELDS) if n not in {normalize_field_name(e) for e in excludes}]
        if left and _schema_fields:
            return ",".join(left)
    if (extra or excludes or not plain(names)):
        _refuse("_source %r is not a plain list of field names" % (source,))
        return None
    return ",".join(normalize_field_name(n) for n in names)


def _translate_to_solr_json_dsl(body: dict) -> dict:
    if not body or not isinstance(body, dict):
        return {"query": "*:*"}

    if isinstance(body.get("query"), dict) and "hybrid" in body["query"]:
        return _hybrid_request(body)

    if _strict.get() and set(body) - _CARRIED_BODY_KEYS:
        raise UntranslatableError("the request body key(s) %s are not translated" % sorted(set(body) - _CARRIED_BODY_KEYS))

    fq_list = []
    query_val = body.get("query")
    func = (_function_score_to_func(query_val["function_score"])
            if isinstance(query_val, dict) and set(query_val) == {"function_score"} else None)
    if func:
        q = "{!func}" + func
    elif isinstance(query_val, dict):
        translated = translate_opensearch_query(body)
        q = translated["q"]
        fq_list = translated["fq"]
    else:
        q = "*:*"

    result = {"query": q}

    if fq_list:
        result["filter"] = fq_list

    if "size" in body:
        result["limit"] = body["size"]

    if "from" in body:
        start = body["from"]
        if isinstance(start, bool) or not isinstance(start, int) or start < 0:
            _refuse("from %r is not a whole number of hits to skip" % (start,))
        elif start:
            result["offset"] = start

    if "_source" in body:
        fields = _source_fields(body["_source"])
        if fields:
            result["fields"] = fields

    sort_str = extract_sort_parameter(body)
    if sort_str:
        result["sort"] = sort_str

    min_score = body.get("min_score")
    if min_score is not None:
        if isinstance(min_score, bool) or not isinstance(min_score, (int, float)):
            logger.warning("min_score %r is not a number — not translated", min_score)
        else:
            # hits and aggregations see only the documents whose score reaches it, as in OpenSearch; the score is Solr's own
            result["filter"] = list(result.get("filter", [])) + ["{!frange l=%r}query($q)" % float(min_score)]
            TRANSLATION_NOTES.add("min_score is written as a filter on the query's score: the score is Solr's (BM25), not OpenSearch's, "
                                   "so a threshold above the lowest score of a match keeps different documents")
    aggs = body.get("aggs") or body.get("aggregations")
    post_filter = body.get("post_filter")
    if post_filter is not None:
        # a post_filter narrows the hits and not the aggregations: a tagged filter query that the facets exclude
        result["filter"] = list(result.get("filter", [])) + ["{!tag=pf}" + translate_query_node(post_filter)]
    top_level = ([name for name, d in aggs.items() if isinstance(d, dict) and ("top_hits" in d or "top_metrics" in d)]
                 if isinstance(aggs, dict) else [])
    if top_level:
        # a top_hits or top_metrics that is not inside a bucket is the first documents of the whole request: a limit, a sort and the fields
        if len(top_level) != 1 or body.get("size") or body.get("sort"):
            raise UntranslatableError("top_hits or top_metrics next to another aggregation, or to hits or a sort of the request, "
                                      "is not translated")
        _hits = aggs[top_level[0]]
        aggs = {name: d for name, d in aggs.items() if name != top_level[0]}
        if set(_hits) == {"top_hits"} and isinstance(_hits["top_hits"], dict) and "sort" not in _hits["top_hits"] \
                and set(_hits["top_hits"]) <= {"size"}:
            # no sort: the first documents by score, which is what a search returns for its own hits
            _size = _hits["top_hits"].get("size", 3)
            if isinstance(_size, bool) or not isinstance(_size, int) or _size < 1:
                raise UntranslatableError("top_hits aggregation '%s' has a size that is not translated" % top_level[0])
            result["limit"] = _size
            TRANSLATION_NOTES.add(
                "a top_hits without a sort that is not inside a bucket is written as the request's first documents by score (limit = size): "
                "documents with the same score come in each engine's own order, so compare the scores, not the documents")
        else:
            _kind, _size, sort_field, order, values = _top_hit_spec(top_level[0], _hits)
            result["limit"] = _size
            result["sort"] = "%s %s" % (sort_field, order)
            if "fields" in result:
                raise UntranslatableError("_source next to a top_hits or top_metrics that is not inside a bucket is not translated")
            result["fields"] = ",".join(["id", sort_field] + values)
            TRANSLATION_NOTES.add(
                "a top_hits or top_metrics that is not inside a bucket is written as the request's first documents by the sort field "
                "(limit = size, sort, fields; the metrics are the returned fields): of the documents that share the sort value one is "
                "returned, the one with the lowest internal id in each engine, so which one depends on how each was loaded and the two "
                "need not agree; compare the sort value, not the document")
    if aggs and isinstance(aggs, dict):
        zones = _date_histogram_zones(aggs)
        if len(zones) > 1:
            raise ValueError(
                "date_histogram aggregations in one request use different time zones (%s), and Solr applies one TZ "
                "to a whole request" % ", ".join(sorted(z or "none" for z in zones)))
        facets = _convert_aggregations_to_facets(aggs, body.get("query"))
        if post_filter is not None:
            facets = {name: _outside_post_filter(facet) for name, facet in facets.items()}
        if facets:
            result["facet"] = facets
        if _has_global_domain(facets):
            # a global aggregation ignores the query and its filters: tag them, the facet's domain excludes the tag
            result["query"] = "{!tag=q}" + result["query"]
            result["filter"] = [f if f.startswith("{!tag=pf}") else "{!tag=q}" + f for f in result.get("filter", [])]
            if not result["filter"]:
                del result["filter"]
        zone = next(iter(zones), None)
        if zone and facets:
            result["params"] = {"TZ": zone}
        if _RELATEDNESS in json.dumps(facets):
            if fq_list:
                raise ValueError("significant_text over a query with filters not translated: relatedness() needs the "
                                 "whole foreground as one query")
            result["params"] = dict(result.get("params", {}), fore=q, back="*:*")

    if "timeout" in body:
        timeout_ms = _search_timeout_ms(body["timeout"])
        if timeout_ms:
            result["params"] = dict(result.get("params", {}), timeAllowed=timeout_ms)
            TRANSLATION_NOTES.add("timeout is written as timeAllowed: past that time each engine returns the hits it has collected and says "
                                   "so (timed_out in OpenSearch, partialResults in Solr)")

    min_exact_count = _min_exact_count(body.get("track_total_hits"))
    if min_exact_count is not None:
        result["params"] = dict(result.get("params", {}), minExactCount=min_exact_count)

    if has_key(body.get("query"), "query_string"):
        # OpenSearch searches the index's default field for a term that names none
        result["params"] = dict(result.get("params", {}), df=_unnamed_term_field(body.get("query")))

    if "collapse" in body:
        collapse = body["collapse"]
        if isinstance(collapse, dict) and set(collapse) == {"field"} and isinstance(collapse["field"], str):
            # Lucene's grouping module on both sides; hits.total / `matches` still counts every matching document, and the group
            # keeps the best document by the request's sort. Solr's {!collapse} filter counts the groups instead.
            result["params"] = dict(result.get("params", {}), group="true")
            result["params"]["group.field"] = normalize_field_name(collapse["field"])
        else:
            if _strict.get():
                raise UntranslatableError("collapse %s has a setting (inner_hits, a second level) that is not translated" % collapse)
            logger.warning("collapse %s has a setting (inner_hits, a second level) that is not translated — the request "
                           "will return every document, not one per group", collapse)

    return result


def _min_exact_count(track_total_hits):
    """
    Solr's minExactCount for an OpenSearch track_total_hits, or None when Solr's default already does the same work.

    ``false`` (or -1) asks OpenSearch to count nothing; it then hands Lucene a threshold of 1, which Lucene raises to
    the number of hits requested, and Solr's minExactCount reaches the same code. ``true`` or Integer.MAX_VALUE counts
    every hit, which is what Solr does by default. A search that does not state it is left as it is: OpenSearch's
    default of 10,000 is a known difference, not a request of the workload.
    """
    if track_total_hits is False or track_total_hits == -1:
        return 1
    if isinstance(track_total_hits, int) and not isinstance(track_total_hits, bool) and 0 <= track_total_hits < 2 ** 31 - 1:
        return track_total_hits
    return None


_DOTTED_FIELD = re.compile(r"[A-Za-z_]\w*\.[\w.]+\s*:")


def add_text_fields(names) -> None:
    _text_fields.update(names)


def reset_text_fields() -> None:
    _text_fields.clear()


def _query_strings(node):
    """The text of every query_string in a query body."""
    if isinstance(node, dict):
        if isinstance(node.get("query_string"), dict):
            yield str(node["query_string"].get("query", ""))
        for value in node.values():
            yield from _query_strings(value)
    elif isinstance(node, list):
        for value in node:
            yield from _query_strings(value)


def _unnamed_term_field(query) -> str:
    """
    The ``df`` of a request with a query_string: the index's default field if it names one. Without one OpenSearch searches every
    field, and words can only match analysed text, so a schema with one such field names it. A number or an address also matches
    other fields: for those, and for several text fields, it is the catch-all field of the schema.
    """
    field = default_search_field[0]
    if field != "_text_" or len(_text_fields) != 1 or any(re.search(r"\d", text) for text in _query_strings(query)):
        return field
    field = next(iter(_text_fields))
    TRANSLATION_NOTES.add(f"a term that names no field is searched in '{field}', the one analysed text field; OpenSearch also "
                          "matches the words against the whole value of each keyword field")
    return field


def has_key(node, key) -> bool:
    """True when ``key`` appears as a key anywhere in a nested query body."""
    if isinstance(node, dict):
        return key in node or any(has_key(v, key) for v in node.values())
    if isinstance(node, list):
        return any(has_key(v, key) for v in node)
    return False


def _query_string_text(conf):
    """
    The Lucene query syntax of an OpenSearch query_string, or None when it has a setting that changes the answer (fields,
    default_field, default_operator, analyzer, lenient ...) or names a dotted field, which would need the converter's field
    renaming inside the text. Both engines read the same classic syntax; a term that names no field is searched in every
    field by OpenSearch and in the request's ``df`` here (see translate_to_solr_json_dsl).
    """
    if not isinstance(conf, dict) or set(conf) - {"query"} or not isinstance(conf.get("query"), str):
        return None
    if _DOTTED_FIELD.search(conf["query"]):
        return None
    return conf["query"]


_GLOBAL_DOMAIN = {"excludeTags": ["q", "pf"]}
_NO_POST_FILTER_DOMAIN = {"excludeTags": ["pf"]}


def _has_global_domain(node) -> bool:
    """True when a facet in ``node`` has the domain of an OpenSearch ``global`` aggregation."""
    if isinstance(node, dict):
        return node.get("domain") == _GLOBAL_DOMAIN or any(_has_global_domain(v) for v in node.values())
    return False


def _outside_post_filter(facet):
    """
    A top-level facet that does not see the request's post_filter: a bucket facet excludes the tag; a bare function facet ignores
    ``domain``, so it is wrapped in a query facet over every document of the query, with the value under the key ``value``.
    """
    if isinstance(facet, str):
        return {"type": "query", "q": "*:*", "domain": dict(_NO_POST_FILTER_DOMAIN), "facet": {"value": facet}}
    if isinstance(facet, dict) and "domain" not in facet:
        return dict(facet, domain=dict(_NO_POST_FILTER_DOMAIN))
    return facet


def _nested_query(text: str) -> str:
    """A local-params query as a clause that can stand inside a Lucene query string: _query_:"..." with \\ and " escaped."""
    return '_query_:"%s"' % text.replace("\\", "\\\\").replace('"', '\\"')


# The name a collection's text-to-vector store holds the embedding model under. OpenSearch names the model by the id its registration
# returned, which a workload cannot know before it runs, so the Solr form takes one fixed name: the update chain of the config set,
# which is uploaded as it is and cannot read a workload parameter, names the same model.
TEXT_TO_VECTOR_MODEL = "text-to-vector"


def _neural_text(conf):
    """
    The Solr form of a ``neural`` query on a vector field, or None when it holds anything else. OpenSearch embeds ``query_text`` with the model and
    searches the field for the ``k`` nearest vectors; Solr's ``knn_text_to_vector`` parser embeds the query string with the model of the collection's
    text-to-vector store and ends in the same Lucene ``KnnFloatVectorQuery``. ``model_id`` is not carried (see ``TEXT_TO_VECTOR_MODEL``). A filter,
    ``min_score``, ``max_distance``, ``method_parameters``, ``rescore`` or an image are not carried either, and such a query is not translated.
    """
    if not isinstance(conf, dict) or len(conf) != 1:
        return None
    (field, spec), = conf.items()
    if not isinstance(spec, dict) or set(spec) - {"query_text", "model_id", "k"}:
        return None
    text, k = spec.get("query_text"), spec.get("k")
    if not isinstance(text, str) or not text or k is None or isinstance(k, bool) or not isinstance(k, (int, str)):
        return None
    return _nested_query(_knn_text_to_vector(field, k, text))


def _knn_text_to_vector(field, k, text) -> str:
    """The knn_text_to_vector parser, with its local parameters, in front of the text it embeds."""
    return "{!knn_text_to_vector model=%s f=%s topK=%s}%s" % (TEXT_TO_VECTOR_MODEL, normalize_field_name(field), k, text)


# The search pipeline a request names, for a hybrid query: its id, or its body. Set per request by translate_to_solr_json_dsl.
_request_pipeline = contextvars.ContextVar("solr_orbit_request_pipeline", default=None)
# The bodies of the search pipelines a workload creates, by id (set_search_pipelines)
_search_pipelines: dict = {}


def set_search_pipelines(pipelines: dict) -> None:
    """The bodies of the search pipelines the workload creates, by id: a request names one in its ``search_pipeline`` parameter."""
    _search_pipelines.clear()
    _search_pipelines.update(pipelines or {})


def _is_template_value(value) -> bool:
    """A value the workload's template fills in when it runs (the converter keeps it as a placeholder until it writes the file)."""
    return isinstance(value, str) and re.fullmatch(r"__J_\d+__", value) is not None


def _is_plain_min_max_mean(spec) -> bool:
    """A normalization-processor with min_max normalisation and an arithmetic_mean combination, and no weights or other parameters."""
    if not isinstance(spec, dict) or set(spec) - {"normalization", "combination"}:
        return False
    normalization, combination = spec.get("normalization"), spec.get("combination")
    return (isinstance(normalization, dict) and normalization == {"technique": "min_max"}
            and isinstance(combination, dict) and combination in ({"technique": "arithmetic_mean"}, {"technique": "arithmetic_mean", "parameters": {}}))


def _hybrid_combination(pipeline) -> dict:
    """
    The Solr parameters of the combination a search pipeline applies to the results of a hybrid query. OpenSearch's
    ``score-ranker-processor`` with technique ``rrf`` is Solr's ``combiner.algorithm=rrf``, and ``rank_constant`` is ``combiner.rrf.k``.
    The ``normalization-processor`` (min_max or l2 normalisation of each list, then a mean) has no Solr counterpart:
    ``combiner.algorithm`` takes ``rrf`` unless a plugin class is installed on the server.
    """
    if isinstance(pipeline, str):
        if pipeline not in _search_pipelines:
            raise UntranslatableError("the hybrid query names the search pipeline '%s', which the workload does not create" % pipeline)
        pipeline = _search_pipelines[pipeline]
    processors = pipeline.get("phase_results_processors") if isinstance(pipeline, dict) else None
    if not isinstance(processors, list) or len(processors) != 1 or not isinstance(processors[0], dict) or len(processors[0]) != 1:
        raise UntranslatableError("a hybrid query without one phase results processor to combine its results is not translated")
    (name, spec), = processors[0].items()
    if name == "normalization-processor" and _is_plain_min_max_mean(spec):
        # Solr's combiner takes rrf only (apache/solr CombinedQueryComponent), so the pipeline's ranking is replaced, and CONVERTED.md says so:
        # the benchmark then times Solr's combiner on the same sub-queries, and its lists are fused by rank, not by normalised score
        TRANSLATION_NOTES.add("the search pipeline's normalization-processor (min_max, arithmetic_mean) is written as Solr's rrf combiner "
                               "(rank_constant 60): Solr's combiner takes rrf only, so the fused order of a hybrid query is not the one "
                               "the min_max pipeline gives")
        return {"combiner": True, "combiner.algorithm": "rrf", "combiner.rrf.k": 60}
    if name != "score-ranker-processor":
        raise UntranslatableError("the %s of the search pipeline of a hybrid query normalises each result list and averages the scores, "
                                  "which Solr's combiner does not do (it takes rrf)" % name)
    combination = spec.get("combination") if isinstance(spec, dict) else None
    if set(spec) != {"combination"} or not isinstance(combination, dict) or combination.get("technique") != "rrf" \
            or set(combination) - {"technique", "rank_constant"}:
        raise UntranslatableError("a score-ranker-processor that is not a plain rrf (technique, rank_constant) is not translated")
    constant = combination.get("rank_constant", 60)
    if _is_template_value(constant):
        return {"combiner": True, "combiner.algorithm": "rrf", "combiner.rrf.k": constant}
    if isinstance(constant, bool) or not isinstance(constant, int) or constant < 1:
        raise UntranslatableError("the rank_constant %r of a hybrid query is not a positive whole number" % (constant,))
    return {"combiner": True, "combiner.algorithm": "rrf", "combiner.rrf.k": constant}


def _auto_fuzziness(term: str) -> int:
    """The edit distance of fuzziness AUTO: none up to two characters, one up to five, two beyond."""
    return 0 if len(term) <= 2 else 1 if len(term) <= 5 else 2


_ANALYSED_TERM = re.compile(r"\w+(?:'\w+)*")


def _hybrid_text_query(kind: str, field: str, spec):
    """
    A ``match`` or ``match_phrase`` of a hybrid query as a Lucene query string, or None. A ``match`` is the OR of the terms of its text;
    with fuzziness ``AUTO`` each term takes the edit distance of its length (OpenSearch: 0 up to 2 characters, 1 up to 5, 2 beyond), as
    ``term~N``. A ``match_phrase`` is the quoted text with its ``slop``. ``boost`` multiplies the score of the whole query.
    """
    if not isinstance(spec, dict) or not isinstance(spec.get("query"), str) or not spec["query"].split():
        return None
    allowed = {"query", "boost"} | ({"operator", "fuzziness"} if kind == "match" else {"slop"})
    if set(spec) - allowed:
        return None
    boost = spec.get("boost")
    if boost is not None and (isinstance(boost, bool) or not isinstance(boost, (int, float)) or boost <= 0):
        return None
    if kind == "match_phrase":
        slop = spec.get("slop", 0)
        if isinstance(slop, bool) or not isinstance(slop, int) or slop < 0:
            return None
        text = '%s:"%s"%s' % (field, _escape_solr_phrase(spec["query"]), "~%d" % slop if slop else "")
    else:
        fuzziness = spec.get("fuzziness")
        if spec.get("operator", "or") != "or" or fuzziness not in (None, "AUTO"):
            return None
        if fuzziness == "AUTO":
            terms = " ".join("%s~%d" % (_escape_solr_value(t), _auto_fuzziness(t)) if _auto_fuzziness(t) else _escape_solr_value(t)
                             for t in _ANALYSED_TERM.findall(spec["query"]))
        else:
            terms = " ".join(_escape_solr_value(t) for t in spec["query"].split())
        if not terms:
            return None
        text = "%s:(%s)" % (field, terms)
    return text if boost is None else "%s^%s" % (text, boost)


def _hybrid_sub_query(node) -> object:
    """One query of a hybrid query as a sub-query of Solr's combiner: a JSON query object, or a local-params string."""
    if isinstance(node, dict) and set(node) == {"neural"} and _neural_text(node["neural"]) is not None:
        (field, spec), = node["neural"].items()
        return _knn_text_to_vector(field, spec["k"], spec["query_text"])
    for kind in ("match", "match_phrase"):
        if isinstance(node, dict) and set(node) == {kind} and isinstance(node[kind], dict) and len(node[kind]) == 1:
            (field, spec), = node[kind].items()
            text = _hybrid_text_query(kind, normalize_field_name(field), spec)
            if text is not None:
                return {"lucene": {"query": text}}
    # a `term` or a `range` on one field is the same Lucene query in both engines, written by the translator that the `bool` queries use
    # (a `double_range` field included); an option on it (boost, relation, time_zone) is not carried, so it is refused
    if isinstance(node, dict) and set(node) == {"term"} and isinstance(node["term"], dict) and len(node["term"]) == 1:
        (spec,) = node["term"].values()
        if not isinstance(spec, dict) or set(spec) == {"value"}:
            return {"lucene": {"query": translate_query_node(node)}}
    if isinstance(node, dict) and set(node) == {"range"} and isinstance(node["range"], dict) and len(node["range"]) == 1:
        (bounds,) = node["range"].values()
        if isinstance(bounds, dict) and set(bounds) <= {"gte", "gt", "lte", "lt", "format"}:
            return {"lucene": {"query": translate_query_node(node)}}
    raise UntranslatableError("a query of a hybrid query that is not a `match` (operator or, fuzziness AUTO, boost), a `match_phrase` (slop, boost), "
                              "a `term` or a `range` (no options) or a `neural` query of a vector field is not translated")


_HYBRID_METRIC_AGGS = ("min", "max", "avg", "sum")
# the bucket aggregations that the plain translator turns into a facet and whose answer was compared with OpenSearch's over the union of the queries
_HYBRID_BUCKET_AGGS = ("terms", "range", "significant_terms", "date_histogram", "geohash_grid")


def _is_carried_under_hybrid(aggs) -> bool:
    """
    Whether every aggregation under a hybrid query is one that is carried: a metric (min, max, avg, sum) or a bucket aggregation of
    ``_HYBRID_BUCKET_AGGS``, nested in each other to any depth. A metric holds nothing; ``geohash_grid`` holds nothing either.
    Anything else (a pipeline aggregation, ``stats``, ``cardinality``, a sampler) is refused, because the plain translator skips
    an aggregation it cannot translate and the request would run without it.
    """
    if not isinstance(aggs, dict) or not aggs:
        return False
    for definition in aggs.values():
        if not isinstance(definition, dict):
            return False
        nested = definition.get("aggs") or definition.get("aggregations")
        kinds = set(definition) - {"aggs", "aggregations"}
        if len(kinds) != 1:
            return False
        (kind,) = kinds
        if kind in _HYBRID_METRIC_AGGS or kind == "geohash_grid":
            if nested:
                return False
        elif kind in _HYBRID_BUCKET_AGGS:
            if nested and not _is_carried_under_hybrid(nested):
                return False
        else:
            return False
    return True


def _hybrid_request(body: dict) -> dict:
    """
    A ``hybrid`` query and the search pipeline that combines it, as a request of Solr's combiner (``CombinedQuerySearchHandler``: each
    query runs by itself and ``combiner.algorithm`` merges the lists). Each query takes ``shards.rows`` documents from every shard, the
    window OpenSearch gives it: the ``size`` of the request, when the query has no ``pagination_depth``.
    """
    allowed = {"query", "size", "_source", "search_pipeline", "sort", "aggs", "aggregations"}
    if set(body) - allowed:
        raise UntranslatableError("the request body key(s) %s next to a hybrid query are not translated" % sorted(set(body) - allowed))
    hybrid = body["query"]["hybrid"]
    if set(body["query"]) != {"hybrid"} or not isinstance(hybrid, dict) or set(hybrid) != {"queries"}:
        raise UntranslatableError("a hybrid query with anything but `queries` (pagination_depth, filter) is not translated")
    queries = hybrid["queries"]
    if not isinstance(queries, list) or not 1 <= len(queries) <= 5:
        raise UntranslatableError("a hybrid query takes one to five queries")
    pipeline = body.get("search_pipeline", _request_pipeline.get())
    if pipeline is None:
        raise UntranslatableError("a hybrid query with no search pipeline is combined by OpenSearch's default normalization-processor")
    params = _hybrid_combination(pipeline)
    size = body.get("size", 10)
    if not _is_template_value(size) and (isinstance(size, bool) or not isinstance(size, int) or size < 1):
        raise UntranslatableError("a hybrid query whose size is not a positive whole number is not translated")
    names = ["q%d" % i for i in range(len(queries))]
    params["combiner.query"] = names
    params["shards.rows"] = size
    result = {"queries": {name: _hybrid_sub_query(q) for name, q in zip(names, queries)}, "limit": size, "params": params}
    if "_source" in body:
        fields = _source_fields(body["_source"])
        if fields:
            result["fields"] = fields
    aggs = body.get("aggs") or body.get("aggregations")
    if aggs:
        if not _is_carried_under_hybrid(aggs):
            raise UntranslatableError("an aggregation next to a hybrid query other than a metric (min, max, avg, sum) or a terms, range, "
                                      "significant_terms, date_histogram or geohash_grid bucket aggregation is not translated")
        result["facet"] = _convert_aggregations_to_facets(aggs, None)
        missing = [name for name in aggs if name not in result["facet"]]
        if missing:
            raise UntranslatableError("the aggregation(s) %s next to a hybrid query were not translated" % ", ".join(missing))
        if _RELATEDNESS in json.dumps(result["facet"]):
            # relatedness($fore,$back): the foreground of a significant_terms is the documents any of the queries matches, which is the
            # set the other facets are computed over; the background is the whole collection
            texts = [sub.get("lucene", {}).get("query") if isinstance(sub, dict) else None for sub in result["queries"].values()]
            if not all(isinstance(text, str) for text in texts):
                raise UntranslatableError("a significant_terms next to a hybrid query with a query that is not a Lucene query is not translated")
            result["params"] = dict(result["params"], fore=" OR ".join("(%s)" % text for text in texts), back="*:*")
        TRANSLATION_NOTES.add("an aggregation next to a hybrid query is computed by Solr over every document that any of the queries "
                               "matches; OpenSearch 3.10.0 computes it over a subset that depends on the size of the request (measured: "
                               "7,876 of 46,633 documents at size 100), so the buckets and values of the two engines are not equal")
    if "sort" in body:
        # a sort by `_score` is dropped by the plain translator (it is the default order); next to a hybrid query a descending one is the
        # fused order and an ascending one is refused by OpenSearch itself (3.10.0, HTTP 400), so neither is carried
        if "_score" in str(body["sort"]):
            raise UntranslatableError("a hybrid query sorted by `_score` is not translated")
        sort = extract_sort_parameter(body)
        if not sort:
            raise UntranslatableError("the sort %r of a hybrid query is not translated" % (body["sort"],))
        result["sort"] = sort
    return result


def _multi_term_text(kind: str, conf):
    """
    The Solr form of a ``prefix``, ``wildcard`` or ``regexp`` query on a field, or None when it holds anything else. All three end in Lucene's
    PrefixQuery, WildcardQuery and RegexpQuery over the terms of the field, with no analysis of the value in OpenSearch. Solr's ``{!prefix}``
    does the same. The Lucene syntax (``field:s*a*``, ``field:/s.*/``) first runs the value through the field's multi-term analysis, which lower-cases
    it on a text field, so a pattern with an upper-case letter would match in Solr what it does not in OpenSearch (measured: ``S*`` 0 against
    97,207,923, ``[A-Z].*`` 0 against 116,000,000); such a pattern is not translated, unless the field is known to be stored as written
    (``set_unanalysed_fields``: measured on ``keyword`` fields, ``*Google*`` 11 documents in OpenSearch, in Solr and by counting).
    ``case_insensitive``, ``flags``, ``max_determinized_states``,
    ``rewrite`` and ``boost`` are not carried either, and a value with whitespace or, for a wildcard, a backslash is refused.
    """
    if not isinstance(conf, dict) or len(conf) != 1:
        return None
    (field, spec), = conf.items()
    if isinstance(spec, dict):
        # a boost of 1.0 is the default and says nothing; `wildcard` and `prefix` are OpenSearch's other names for `value` in their queries
        spec = {k: v for k, v in spec.items() if not (k == "boost" and type(v) is float and v == 1.0)}
        alias = kind if kind in ("wildcard", "prefix") else "value"
        if set(spec) - {"value", alias} or ("value" in spec and alias != "value" and alias in spec):
            return None
        value = spec.get("value", spec.get(alias))
    else:
        value = spec
    if not isinstance(value, str) or not value or any(ch.isspace() for ch in value):
        return None
    field = normalize_field_name(field)
    if kind == "prefix":
        return _nested_query("{!prefix f=%s}%s" % (field, value))
    if value != value.lower() and field not in _unanalysed_fields:
        return None
    if kind == "wildcard":
        if "\\" in value or value == "*":
            return None
        return field + ":" + "".join(ch if ch in "*?" else _escape_solr_value(ch) for ch in value)
    return "%s:/%s/" % (field, value.replace("/", "\\/"))


def _span_xml(node):
    """
    The xmlparser XML of a span_term / span_near tree, or None when it holds anything else. Solr's xmlparser builds the same
    Lucene SpanNearQuery(slop, inOrder) over unanalysed terms, as OpenSearch does, so ``slop`` and ``in_order`` carry over as
    they are (OpenSearch's ``in_order`` defaults to true). Settings such as ``boost`` are not carried and refuse the node.
    """
    if not isinstance(node, dict) or len(node) != 1:
        return None
    (kind, conf), = node.items()
    if kind == "span_term" and isinstance(conf, dict) and len(conf) == 1:
        (field, value), = conf.items()
        if isinstance(value, dict):
            if set(value) != {"value"}:
                return None
            value = value["value"]
        if isinstance(value, bool) or not isinstance(value, (str, int)):
            return None
        return "<SpanTerm fieldName='%s'>%s</SpanTerm>" % (escape(normalize_field_name(field), {"'": "&apos;"}), escape(str(value)))
    if kind == "span_near" and isinstance(conf, dict) and not set(conf) - {"clauses", "slop", "in_order"}:
        clauses, slop, in_order = conf.get("clauses"), conf.get("slop"), conf.get("in_order", True)
        if (not isinstance(clauses, list) or len(clauses) < 2 or isinstance(slop, bool) or not isinstance(slop, int) or slop < 0
                or not isinstance(in_order, bool)):
            return None
        inner = [_span_xml(clause) for clause in clauses]
        if any(part is None for part in inner):
            return None
        return "<SpanNear slop='%d' inOrder='%s'>%s</SpanNear>" % (slop, "true" if in_order else "false", "".join(inner))
    return None


_INTERVAL_KEYS = {"all_of": {"ordered", "max_gaps", "intervals"}, "match": {"query", "ordered", "max_gaps"}}


def _intervals_supported(spec) -> bool:
    """True for the rules measured against OpenSearch: all_of and match with ordered and max_gaps (nested all_of allowed)."""
    if not isinstance(spec, dict) or len(spec) != 1:
        return False
    (rule, conf), = spec.items()
    if rule not in _INTERVAL_KEYS or not isinstance(conf, dict) or set(conf) - _INTERVAL_KEYS[rule]:
        return False
    if "ordered" in conf and not isinstance(conf["ordered"], bool):
        return False
    if "max_gaps" in conf and (isinstance(conf["max_gaps"], bool) or not isinstance(conf["max_gaps"], int)):
        return False
    if rule == "match":
        return isinstance(conf.get("query"), str)
    inner = conf.get("intervals")
    return isinstance(inner, list) and bool(inner) and all(_intervals_supported(part) for part in inner)


def _intervals_text(conf):
    """The Solr clause for an OpenSearch intervals query on one field, or None when its rule is not one that was compared."""
    if not isinstance(conf, dict) or len(conf) != 1:
        return None
    (field, spec), = conf.items()
    if not _intervals_supported(spec):
        return None
    return _nested_query("{!intervals df=%s}%s" % (normalize_field_name(field), json.dumps(spec, separators=(",", ":"))))


_RANGE_KEYS = {"gte", "gt", "lte", "lt", "from", "to", "include_lower", "include_upper", "format", "boost"}


def _current_range_form(bounds: dict) -> dict:
    """``bounds`` with the older ``from`` / ``to`` / ``include_lower`` / ``include_upper`` spelled as ``gte``, ``gt``, ``lte``, ``lt``.

    OpenSearch's explain writes a range that way (both ends inclusive unless stated). Left alone, those keys were not read and the bounds
    became ``[* TO *]``. A key that changes what matches and is not carried (``time_zone``, ``relation``) is refused, in strict mode.
    """
    unread = set(bounds) - _RANGE_KEYS
    if unread or (bounds.get("boost") is not None and not (type(bounds["boost"]) is float and bounds["boost"] == 1.0)):
        _refuse("a range with %s is not translated" % sorted(unread | ({"boost"} if "boost" in bounds else set())))
    legacy = {"from", "to", "include_lower", "include_upper"} & set(bounds)
    if not legacy:
        return bounds
    if {"gte", "gt", "lte", "lt"} & set(bounds):
        _refuse("a range that names its bounds both as from/to and as gte/gt/lte/lt is not translated")
        return bounds
    out = {k: v for k, v in bounds.items() if k == "format"}
    if bounds.get("from") is not None:
        out["gte" if bounds.get("include_lower", True) is not False else "gt"] = bounds["from"]
    if bounds.get("to") is not None:
        out["lte" if bounds.get("include_upper", True) is not False else "lt"] = bounds["to"]
    return out


def _range_bounds(bounds: dict) -> tuple:
    """The (low, low bracket, high, high bracket) Solr spells for an OpenSearch range clause."""
    bounds = _current_range_form(bounds)
    # gt/lt are exclusive; Solr spells that with a curly bracket.
    if "gte" in bounds:
        lo, lo_bracket, lo_key = bounds["gte"], "[", "gte"
    elif "gt" in bounds:
        lo, lo_bracket, lo_key = bounds["gt"], "{", "gt"
    else:
        lo, lo_bracket, lo_key = "*", "[", None
    if "lte" in bounds:
        hi, hi_bracket, hi_key = bounds["lte"], "]", "lte"
    elif "lt" in bounds:
        hi, hi_bracket, hi_key = bounds["lt"], "}", "lt"
    else:
        hi, hi_bracket, hi_key = "*", "]", None
    # Convert dates if format is specified (common for date fields)
    os_format = bounds.get("format")
    lo, lo_is_date_only = _convert_date_to_solr_format(lo, os_format)
    hi, hi_is_date_only = _convert_date_to_solr_format(hi, os_format)
    if hi_is_date_only and hi_key == "lte":
        hi, hi_bracket = _round_date_only_bound(hi), "}"
    if lo_is_date_only and lo_key == "gt":
        lo, lo_bracket = _round_date_only_bound(lo), "["
    return lo, lo_bracket, hi, hi_bracket


def _range_bounds_for_field(query, field: str, usable):
    """
    The (start, end, end is inclusive) of the range the query puts on ``field``, or None.

    OpenSearch derives a histogram's span from the data; a Solr range facet needs it spelled out.
    The query's own range on the aggregated field is the span the buckets cover. ``usable(lo, hi)``
    says whether the two bounds are the kind this histogram can use (instants, or numbers).
    """
    if not isinstance(query, dict):
        return None
    if "range" in query and isinstance(query["range"], dict):
        for name, bounds in query["range"].items():
            if normalize_field_name(name) == field and isinstance(bounds, dict):
                lo, _, hi, hi_bracket = _range_bounds(bounds)
                if usable(lo, hi):
                    return lo, hi, hi_bracket == "]"
        return None
    bool_q = query.get("bool")
    if isinstance(bool_q, dict):
        for key in ("must", "filter"):
            clauses = bool_q.get(key) or []
            for clause in [clauses] if isinstance(clauses, dict) else clauses:
                found = _range_bounds_for_field(clause, field, usable)
                if found:
                    return found
    return None


# A date histogram whose query names no date range has the data itself as its range in OpenSearch; Solr needs both
# ends, and only the workload's author knows them. Left unset they stay as the visible placeholder and the request fails.
# The defaults of the bounds a date_histogram or a histogram has no query to take from, for the workload being converted: its data's range,
# which the workload does not state either. Keys: date_range_start, date_range_end, <field>_histogram_start, <field>_histogram_end.
_bound_defaults: dict = {}


def set_bound_defaults(defaults) -> None:
    _bound_defaults.clear()
    _bound_defaults.update(defaults or {})


def bound_param(name: str, marker: str) -> str:
    return "{{ %s | default('%s') }}" % (name, _bound_defaults.get(name, marker))


def _date_bounds_for_field(query, field: str):
    """The date range the query puts on ``field`` as (start, end, end is inclusive), or None."""
    return _range_bounds_for_field(
        query, field, lambda lo, hi: bool(_SOLR_INSTANT.fullmatch(str(lo)) and _SOLR_INSTANT.fullmatch(str(hi))))


_COMPOSITE_DATE_KEYS = {"field", "calendar_interval", "fixed_interval", "interval", "time_zone"}


# What OpenSearch's explain writes for a terms or multi_terms aggregation although it is the default: carried by neither engine's request.
_DEFAULT_BUCKET_OPTIONS = {"min_doc_count": 1, "shard_min_doc_count": 0, "show_term_doc_count_error": False}
_DEFAULT_BUCKET_ORDER = [{"_count": "desc"}, {"_key": "asc"}]


def _without_default_bucket_options(conf: dict) -> dict:
    """``conf`` without the options that state OpenSearch's default value (``min_doc_count: 1`` is Solr's default ``mincount`` too)."""
    return {k: v for k, v in conf.items()
            if not (k in _DEFAULT_BUCKET_OPTIONS and type(v) is type(_DEFAULT_BUCKET_OPTIONS[k]) and v == _DEFAULT_BUCKET_OPTIONS[k])}


def _bucket_order(conf: dict):
    """How a terms or multi_terms aggregation orders its buckets, as ``None`` (the default, count descending then key) or
    ``(sub_aggregation, direction)`` for an order by a sub-aggregation then key ascending; ``False`` for any other order."""
    order = conf.get("order")
    if order is None or order == _DEFAULT_BUCKET_ORDER:
        return None
    if (isinstance(order, list) and len(order) == 2 and order[1] == {"_key": "asc"} and isinstance(order[0], dict) and len(order[0]) == 1):
        (name, direction), = order[0].items()
        if isinstance(name, str) and not name.startswith("_") and direction in ("asc", "desc"):
            return name, direction
    return False


def _sort_by_sub_aggregation(agg_name: str, order, sub: dict) -> dict:
    """The Solr facet ``sort`` of an order by a sub-aggregation; refused when that is not a metric of the same facet."""
    name, direction = order
    if not isinstance(sub.get(name), str):
        raise UntranslatableError("aggregation '%s' is ordered by '%s', which is not a metric among its own sub-aggregations" % (agg_name, name))
    TRANSLATION_NOTES.add(
        "a terms or multi_terms aggregation ordered by a sub-aggregation is written as a facet sorted by it: OpenSearch breaks a tie by the "
        "key ascending, Solr by its own order, so a bucket at the border of the size may differ where two buckets tie")
    return {name: direction}


def _composite_facet(agg_name: str, agg_def: dict, query=None):
    """
    A composite aggregation as nested terms facets, one level per source, each sorted by index in the source's order and
    limited to the composite's size (default 10), so the first ``size`` tuples are the first ``size`` leaves read depth first.
    A single date_histogram source is the date_histogram facet. Anything else in a source (missing_bucket, a script, a
    histogram source) or an ``after`` key is not translated: the result would not be the same tuples.
    The answer has the tuples' counts but a different shape (a tree, and up to size**sources buckets are computed).
    """
    conf = agg_def["composite"] or {}
    sources = conf.get("sources")
    size = conf.get("size", 10)
    if (set(conf) - {"sources", "size"} or not isinstance(sources, list) or not sources or not _is_number(size) or size < 1
            or not all(isinstance(src, dict) and len(src) == 1 and isinstance(next(iter(src.values())), dict)
                       and len(next(iter(src.values()))) == 1 for src in sources)):
        _refuse("composite agg '%s' has a setting (after, missing_bucket, a script) that is not translated" % agg_name)
        return None
    kinds = [next(iter(next(iter(src.values())))) for src in sources]
    nested = agg_def.get("aggs") or agg_def.get("aggregations")
    if kinds == ["date_histogram"]:
        dh = next(iter(sources[0].values()))["date_histogram"]
        dh = {k: v for k, v in dh.items() if not ((k == "missing_bucket" and v is False) or (k == "order" and v == "asc"))}
        if set(dh) - _COMPOSITE_DATE_KEYS or nested:
            _refuse("composite agg '%s' has a date_histogram source with settings that are not translated" % agg_name)
            return None
        TRANSLATION_NOTES.add(
            "a composite aggregation with a date_histogram source is written as the date_histogram facet and its size is not carried: the "
            "composite returns the first size non-empty buckets by key, the facet every bucket of the range, so a range with more than size "
            "buckets returns more here")
        return _convert_single_agg(agg_name, {"date_histogram": dh}, query)
    levels = []
    for src in sources:
        name, spec = next(iter(src.items()))
        terms = spec.get("terms")
        if isinstance(terms, dict) and terms.get("missing_bucket") is False:
            terms = {k: v for k, v in terms.items() if k != "missing_bucket"}
        if not isinstance(terms, dict) or set(terms) - {"field", "order"} or not terms.get("field") \
                or terms.get("order", "asc") not in ("asc", "desc"):
            _refuse("composite agg '%s' has a source that is not a plain terms source" % agg_name)
            return None
        levels.append((name, {"type": "terms", "field": normalize_field_name(terms["field"]),
                              "sort": "index %s" % terms.get("order", "asc"), "limit": int(size)}))
    if len({name for name, _ in levels}) != len(levels):
        _refuse("composite agg '%s' names two sources alike" % agg_name)
        return None
    if nested:
        sub = _convert_aggregations_to_facets(nested, query)
        if sub:
            levels[-1][1]["facet"] = sub
    for (_, outer), (inner_name, inner) in zip(levels[-2::-1], levels[:0:-1]):
        outer["facet"] = {inner_name: inner}
    return levels[0][1]
def _multi_terms_facet(agg_name: str, agg_def: dict, query=None):
    """
    A multi_terms aggregation as nested terms facets: every level but the last is unlimited and the last is limited to
    ``size``, all sorted by count. A tuple that is among the ``size`` best overall is among the ``size`` best inside its
    outer values, so the leaves hold the same top tuples as OpenSearch's; limiting the outer levels too (the obvious form)
    loses a tuple as soon as an outer field has more than ``size`` values. The answer is a tree that the caller reads for
    its ``size`` largest leaves, and every combination of the outer levels is counted, as OpenSearch counts them.
    Each level is refined, so the counts are exact over any number of collections or shards (OpenSearch's default is not).
    Anything but ``terms`` of plain fields and a ``size`` (order, min_doc_count, missing, shard_size, a script) is not translated.
    """
    conf = _without_default_bucket_options(agg_def["multi_terms"] or {})
    order = _bucket_order(conf)
    conf = {k: v for k, v in conf.items() if k != "order" or order is False}
    terms = conf.get("terms")
    size = conf.get("size", 10)
    if (set(conf) - {"terms", "size"} or order is False or not isinstance(terms, list) or len(terms) < 2 or not _is_number(size) or size < 1
            or not all(isinstance(t, dict) and {"field"} <= set(t) <= {"field", "value_type"} and isinstance(t["field"], str) for t in terms)):
        _refuse("multi_terms agg '%s' has a setting (an order other than by count or by a sub-aggregation, min_doc_count, missing, a script) "
                "that is not translated" % agg_name)
        return None
    if any("value_type" in t for t in terms):
        TRANSLATION_NOTES.add("multi_terms value_type only says how OpenSearch renders a key (a date as epoch milliseconds); the buckets are "
                               "the same, and Solr renders the key in the field's own type")
    # refine: a request over several collections (or shards) takes each one's best values only, so a tuple's count would miss
    # what the others hold for it; refine asks them for it
    levels = [{"type": "terms", "field": normalize_field_name(t["field"]), "sort": "count desc", "refine": True,
               "limit": int(size) if i == len(terms) - 1 else -1} for i, t in enumerate(terms)]
    levels[-1]["overrequest"] = _overrequest(size)
    nested = agg_def.get("aggs") or agg_def.get("aggregations")
    if nested:
        sub = _convert_aggregations_to_facets(nested, query)
        if sub:
            levels[-1]["facet"] = sub
    else:
        sub = {}
    if order:
        levels[-1]["sort"] = _sort_by_sub_aggregation(agg_name, order, sub)
    for i in range(len(levels) - 2, -1, -1):
        levels[i]["facet"] = {"t%d" % (i + 1): levels[i + 1]}
    return levels[0]


def _is_number(value) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _numeric_bounds_for_field(query, field: str):
    """The numeric range the query puts on ``field`` as (start, end, end is inclusive), or None."""
    return _range_bounds_for_field(query, field, lambda lo, hi: _is_number(lo) and _is_number(hi))


def _histogram_start(low, interval):
    """``low`` moved down to a multiple of ``interval``: a histogram's keys are multiples of its interval."""
    if isinstance(low, int) and isinstance(interval, int):
        return (low // interval) * interval
    return math.floor(low / interval) * interval


def _parse_instant(value: str) -> datetime:
    """A naive UTC datetime from a Solr instant, with or without fractional seconds."""
    text = value[:-1]
    return datetime.strptime(text, "%Y-%m-%dT%H:%M:%S.%f" if "." in text else "%Y-%m-%dT%H:%M:%S")


def _format_instant(moment: datetime) -> str:
    """A Solr instant; milliseconds are written only when there are some."""
    base = moment.strftime("%Y-%m-%dT%H:%M:%S")
    millis = moment.microsecond // 1000
    return "%s.%03dZ" % (base, millis) if millis else base + "Z"


def _align_to_epoch(start: str, interval: str):
    """
    ``start`` moved down to a multiple of a fixed interval counted from the epoch.

    A fixed_interval's buckets are aligned to 1970-01-01, not to the start of the range, so
    ``60d`` over 2015 begins at 2014-11-06. A Solr range facet starts where it is told to.
    Integer milliseconds throughout: a float step moves exact boundaries.
    """
    match = re.fullmatch(r"(\d*)(ms|[smhd])", str(interval).strip())
    if not match:
        return None
    step = int(match.group(1) or 1) * TIME_UNIT_MS[match.group(2)]
    if step <= 0:
        return None
    epoch = datetime(1970, 1, 1)
    elapsed = (_parse_instant(start) - epoch) // timedelta(milliseconds=1)
    return _format_instant(epoch + timedelta(milliseconds=(elapsed // step) * step))


def _floor_calendar(start: str, gap: str):
    """``start`` rounded down to the calendar unit of ``gap`` in UTC (weeks begin on Monday), or None."""
    moment = _parse_instant(start)
    if gap == "+1MINUTE":
        moment = moment.replace(second=0, microsecond=0)
    elif gap == "+1HOUR":
        moment = moment.replace(minute=0, second=0, microsecond=0)
    elif gap == "+1DAY":
        moment = moment.replace(hour=0, minute=0, second=0, microsecond=0)
    elif gap == "+7DAYS":
        moment = (moment - timedelta(days=moment.weekday())).replace(hour=0, minute=0, second=0, microsecond=0)
    elif gap == "+1MONTH":
        moment = moment.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    elif gap == "+3MONTHS":
        moment = moment.replace(month=3 * ((moment.month - 1) // 3) + 1, day=1, hour=0, minute=0, second=0, microsecond=0)
    elif gap == "+1YEAR":
        moment = moment.replace(month=1, day=1, hour=0, minute=0, second=0, microsecond=0)
    else:
        return None
    return _format_instant(moment)


_CALENDAR_ROUNDING = {"+1YEAR": "YEAR", "+1MONTH": "MONTH", "+1DAY": "DAY", "+1HOUR": "HOUR", "+1MINUTE": "MINUTE"}


def _fixed_ranges_in_zone(start: str, end: str, interval: str, zone: str, inclusive: bool = False):
    """
    Explicit ranges for a day-based fixed_interval in a named zone, or None.

    The UTC offset changes inside the range, so the buckets are N days of local calendar time
    (counted from 1970-01-01 local) and no single Solr gap describes them. A range is opened for an
    inclusive end that falls exactly on a bucket edge.
    """
    match = re.fullmatch(r"(\d*)d", str(interval).strip())
    if not match or not int(match.group(1) or 1):
        return None
    step = int(match.group(1) or 1)
    try:
        tz = ZoneInfo(zone)
    except Exception:  # pylint: disable=broad-except
        return None
    local_start = _parse_instant(start).replace(tzinfo=timezone.utc).astimezone(tz)
    last = _parse_instant(end)
    epoch = date(1970, 1, 1)
    edge = epoch + timedelta(days=((local_start.date() - epoch).days // step) * step)

    def utc(day):
        return datetime.combine(day, time()).replace(tzinfo=tz).astimezone(timezone.utc).replace(tzinfo=None)

    ranges = []
    while True:
        opens = utc(edge)
        if opens > last or (opens == last and not inclusive):
            break
        ranges.append({"from": _format_instant(opens), "to": _format_instant(utc(edge + timedelta(days=step))),
                       "inclusive_from": True, "inclusive_to": False})
        edge += timedelta(days=step)
    return ranges or None


def _date_histogram_zones(aggs):
    """The set of time_zone values (None for a histogram without one) of every date_histogram in ``aggs``."""
    zones = set()
    for agg in (aggs or {}).values():
        if not isinstance(agg, dict):
            continue
        if "date_histogram" in agg:
            zones.add((agg["date_histogram"] or {}).get("time_zone"))
        zones |= _date_histogram_zones(agg.get("aggs") or agg.get("aggregations"))
    return zones


_RELATEDNESS = "relatedness($fore,$back)"


def _overrequest(size, significant=False):
    """
    The ``overrequest`` that makes each shard return as many candidates as OpenSearch's default ``shard_size`` does: ``size * 1.5 + 10``,
    twice that for a significant_terms or significant_text. None when the size is not a number.
    """
    size = 10 if size is None else size
    if not _is_number(size) or size < 1:
        return None
    return int(size * 1.5 + 10) * (2 if significant else 1) - int(size)


def _convert_aggregations_to_facets(aggs: dict, query=None) -> dict:
    """
    Convert OpenSearch aggregations to Solr JSON Facet API format.

    Supported aggregation types:
      - ``terms``          → ``{"type":"terms","field":...}``, plus ``"limit"`` when a ``size`` is given
      - ``date_histogram`` → ``{"type":"range","field":...,"gap":"..."}``
      - ``histogram``      → ``{"type":"range","field":...,"gap":n}``
      - ``avg``            → ``"avg(field)"`` function expression
      - ``sum``            → ``"sum(field)"`` function expression
      - ``min``            → ``"min(field)"`` function expression
      - ``max``            → ``"max(field)"`` function expression
      - ``value_count``    → ``"countvals(field)"`` function expression
      - ``significant_text`` → a terms facet sorted by ``relatedness()`` of the query against the whole collection
      - ``significant_terms`` → the same facet; inside a ``terms`` bucket the foreground is that bucket within the query

    Nested aggregations within bucket aggs are recursively converted.
    Unsupported aggregation types are skipped with a WARN log.

    Args:
        aggs: OpenSearch aggregations dict (the value of "aggs" or "aggregations")
        query: the operation's OpenSearch query, which gives a date_histogram its start and end

    Returns:
        Solr JSON Facet API dict suitable for the ``"facet"`` key in JSON Query DSL
    """
    if not aggs or not isinstance(aggs, dict):
        return {}

    result = {}

    def put(key, value):
        if key in result:
            raise ValueError("aggregation name '%s' is used twice in the converted facets (a stats aggregation "
                             "also produces <name>_min, _max, _sum and _avg)" % key)
        result[key] = value

    for agg_name, agg_def in aggs.items():
        if not isinstance(agg_def, dict):
            continue
        if "stats" in agg_def:
            # `stats` is four numbers in OpenSearch and four function facets in Solr: <name>_min ... <name>_avg.
            field = normalize_field_name(agg_def["stats"].get("field", ""))
            if field:
                for stat in ("min", "max", "sum", "avg"):
                    if f"{agg_name}_{stat}" in aggs:
                        raise ValueError("stats aggregation '%s' would overwrite the aggregation '%s_%s'"
                                         % (agg_name, agg_name, stat))
                    put(f"{agg_name}_{stat}", f"{stat}({field})")
                continue
        builders = {"percentile_ranks": _percentile_ranks_facets, "matrix_stats": _matrix_stats_facets}
        kind = next((k for k in builders if k in agg_def), None)
        if kind:
            facets = builders[kind](agg_name, agg_def[kind], aggs)
            if facets is not None:
                for key, value in facets.items():
                    put(key, value)
                continue
        if "extended_stats" in agg_def:
            facets = _extended_stats_facets(agg_name, agg_def["extended_stats"], aggs)
            if facets is not None:
                for key, value in facets.items():
                    put(key, value)
                continue
        if "filters" in agg_def:
            named = _filters_facets(agg_name, agg_def, aggs, query)
            if named is not None:
                for key, value in named.items():
                    put(key, value)
                continue
        if "geo_distance" in agg_def:
            try:
                ranges = _geo_distance_facets(agg_name, agg_def)
            except UntranslatableError as exc:
                if _strict.get():
                    raise
                logger.warning("%s — skipping", exc)
                continue
            for key, value in ranges.items():
                put(key, value)
            continue
        if "geotile_grid" in agg_def or "geohash_grid" in agg_def:
            try:
                grid = _grid_facets(agg_name, agg_def)
            except UntranslatableError as exc:
                if _strict.get():
                    raise
                logger.warning("%s — skipping", exc)
                continue
            for key, value in grid.items():
                put(key, value)
            continue
        if "adjacency_matrix" in agg_def:
            named = _adjacency_facets(agg_name, agg_def, aggs, query)
            if named is not None:
                for key, value in named.items():
                    put(key, value)
                continue
        entry = _convert_single_agg(agg_name, agg_def, query)
        if entry is not None:
            put(agg_name, entry)

    return result


def _filters_facets(agg_name: str, agg_def: dict, aggs: dict, query=None):
    """
    A filters aggregation with named filters as one query facet per filter, ``<name>_<filter>``, or None when it is not
    translated (anonymous filters, ``other_bucket``, ``keyed``). The sub-aggregations are repeated under every filter.
    """
    conf = agg_def["filters"] or {}
    filters = conf.get("filters")
    if set(conf) - {"filters"} or not isinstance(filters, dict) or not filters:
        logger.warning("filters agg '%s' has anonymous filters or a setting (other_bucket, keyed) that is not translated — skipping",
                       agg_name)
        return None
    sub = {}
    nested = agg_def.get("aggs") or agg_def.get("aggregations")
    if nested:
        sub = _convert_aggregations_to_facets(nested, query)
    out = {}
    for name, node in filters.items():
        key = f"{agg_name}_{name}"
        if key in aggs or key in out:
            raise ValueError("filters aggregation '%s' would overwrite the aggregation '%s'" % (agg_name, key))
        out[key] = dict({"type": "query", "q": translate_query_node(node)}, **({"facet": sub} if sub else {}))
    return out


def _significant_text_facet(agg_name: str, agg_def: dict, kind: str = "significant_text") -> dict:
    """
    A significant_text or significant_terms aggregation (``kind``) as a terms facet sorted by relatedness() of the query
    (``$fore``) against the whole collection (``$back``), which ``translate_to_solr_json_dsl`` supplies as request
    parameters. Under a ``terms`` aggregation the facet's domain is the parent bucket within the query, so the foreground
    is that bucket, as in OpenSearch; the foreground and background counts of each term are exact.

    The score is not OpenSearch's JLH and no text is re-analysed; the counts and the order of the terms are what
    agree. ``size`` is carried when stated (both engines default to 10) and ``min_doc_count`` always, with OpenSearch's default
    of 3. Any other setting (a background filter, a heuristic, duplicate filtering) changes the answer in a way that was not
    compared, so it is refused rather than dropped; sub-aggregations are carried.
    """
    conf = agg_def[kind]
    unsupported = sorted(set(conf) - {"field", "size", "min_doc_count", "execution_hint"})
    if conf.get("execution_hint") not in (None, *_EXECUTION_HINT_METHOD):
        unsupported.append("execution_hint")
    if unsupported:
        raise ValueError("%s aggregation '%s' not translated: %s" % (kind, agg_name, ", ".join(unsupported)))
    field = normalize_field_name(conf.get("field", ""))
    if not field:
        raise ValueError("%s aggregation '%s' has no field" % (kind, agg_name))
    facet_def = {"type": "terms", "field": field}
    if "size" in conf:
        facet_def["limit"] = conf["size"]
    # OpenSearch leaves out a term of fewer than 3 documents unless the request says otherwise; Solr's default is 1
    facet_def["mincount"] = conf.get("min_doc_count", 3)
    if "execution_hint" in conf:
        facet_def["method"] = _EXECUTION_HINT_METHOD[conf["execution_hint"]]
    overrequest = _overrequest(conf.get("size"), significant=True)
    if overrequest is not None:
        facet_def["overrequest"] = overrequest
    # without refine a term's counts lack what the shards that did not return it hold, and the score is computed from those counts
    facet_def["refine"] = True
    facet_def["sort"] = "relatedness desc"
    facet_def["facet"] = {"relatedness": _RELATEDNESS}
    nested = agg_def.get("aggs") or agg_def.get("aggregations")
    if nested:
        # the counts of each term are exact, so a sub-aggregation over the term's documents agrees too (measured: avg, 20 of 20 terms)
        facet_def["facet"].update(_convert_aggregations_to_facets(nested))
    return facet_def


def _percentile_ranks_facets(agg_name: str, conf, aggs: dict):
    """
    A percentile_ranks aggregation as exact counts: one query facet ``<name>_le_<v>`` per value (the documents whose field is at
    most ``v``) and ``<name>_count`` (the documents that have the field). The rank is ``100 * le / count``, which the caller
    computes; OpenSearch estimates it with a t-digest, so the two differ by that estimate's error (2.7 points at the low end on
    300,000 documents, 0.05 to 0.3 elsewhere) and Solr's is the exact share.
    """
    conf = conf or {}
    field = normalize_field_name(conf.get("field", ""))
    values = conf.get("values")
    if (not field or set(conf) - {"field", "values"} or not isinstance(values, list) or not values
            or not all(_is_number(v) for v in values)):
        logger.warning("percentile_ranks agg '%s' has no field or a setting (keyed, tdigest, hdr, missing, a script) that is not "
                       "translated — skipping", agg_name)
        return None
    out = {f"{agg_name}_count": f"countvals({field})"}
    for v in values:
        out[f"{agg_name}_le_{v:g}"] = {"type": "query", "q": f"{field}:[* TO {v:g}]"}
    clash = [key for key in out if key in aggs]
    if clash:
        raise ValueError("percentile_ranks aggregation '%s' would overwrite the aggregation '%s'" % (agg_name, clash[0]))
    TRANSLATION_NOTES.add(
        "percentile_ranks is written as the exact counts <name>_le_<value> and <name>_count: the rank is 100 * le / count, computed "
        "by the reader; OpenSearch's rank is a t-digest estimate, so the two differ by that estimate's error")
    return out


def _matrix_stats_facets(agg_name: str, conf, aggs: dict):
    """
    A matrix_stats aggregation as raw sums, from which the caller computes everything OpenSearch returns: for every field
    ``<name>_sum_<f>``, ``<name>_sum2_<f>``, ``<name>_sum3_<f>``, ``<name>_sum4_<f>``, for every pair ``<name>_sumprod_<f>_<g>`` and
    ``<name>_count``. Count, mean, variance, skewness, kurtosis, covariance and correlation follow from them with the usual
    moment formulas (reproduced to 1e-13 relative on 1,000 documents). Every document is assumed to hold every field: a function
    over a missing value counts it as 0, where OpenSearch skips the document. Ten aggregations for two fields do more work than
    OpenSearch's one pass.
    """
    conf = conf or {}
    fields = conf.get("fields")
    if (set(conf) - {"fields"} or not isinstance(fields, list) or len(fields) < 1 or len(set(fields)) != len(fields)
            or not all(isinstance(f, str) and f for f in fields)):
        logger.warning("matrix_stats agg '%s' has no fields or a setting (mode, missing) that is not translated — skipping", agg_name)
        return None
    cols = [normalize_field_name(f) for f in fields]
    out = {f"{agg_name}_count": f"countvals({cols[0]})"}
    for c in cols:
        out[f"{agg_name}_sum_{c}"] = f"sum({c})"
        for k in (2, 3, 4):
            # pow() is a double function; mul() is a float one and loses the low digits of every product above 2**24
            out[f"{agg_name}_sum{k}_{c}"] = f"sum(pow({c},{k}))"
    for i, a in enumerate(cols):
        for b in cols[i + 1:]:
            out[f"{agg_name}_sumprod_{a}_{b}"] = f"sum(mul({a},{b}))"
    clash = [key for key in out if key in aggs]
    if clash:
        raise ValueError("matrix_stats aggregation '%s' would overwrite the aggregation '%s'" % (agg_name, clash[0]))
    TRANSLATION_NOTES.add(
        "matrix_stats is written as raw sums (<name>_sum_<f>, _sum2_, _sum3_, _sum4_, _sumprod_<f>_<g>, _count): the reader computes "
        "the mean, variance, skewness, kurtosis, covariance and correlation from them; every document is assumed to hold every field")
    return out


_EXTENDED_STATS = (("count", "countvals"), ("min", "min"), ("max", "max"), ("avg", "avg"), ("sum", "sum"), ("sumsq", "sumsq"),
                   ("variance", "variance"), ("stddev", "stddev"))


def _extended_stats_facets(agg_name: str, conf, aggs: dict):
    """
    An extended_stats aggregation as eight function facets, <name>_count ... <name>_stddev, or None when it is not translated.

    The count, minimum, maximum, average, sum and sum of squares equal OpenSearch's. Solr's variance and stddev are the
    SAMPLE ones, which OpenSearch reports as variance_sampling and std_deviation_sampling; its own ``variance`` and
    ``std_deviation`` are the population ones, and the bounds (``sigma``) are not produced.
    """
    conf = conf or {}
    field = normalize_field_name(conf.get("field", ""))
    if not field or set(conf) - {"field"}:
        logger.warning("extended_stats agg '%s' has no field or a setting (sigma, missing, a script) that is not translated — skipping", agg_name)
        return None
    out = {}
    for suffix, fn in _EXTENDED_STATS:
        key = f"{agg_name}_{suffix}"
        if key in aggs:
            raise ValueError("extended_stats aggregation '%s' would overwrite the aggregation '%s'" % (agg_name, key))
        out[key] = f"{fn}({field})"
    TRANSLATION_NOTES.add(
        "extended_stats is written as eight functions (<name>_count, _min, _max, _avg, _sum, _sumsq, _variance, _stddev): the "
        "variance and the standard deviation are Solr's sample ones, which OpenSearch calls variance_sampling and "
        "std_deviation_sampling, and its default population ones and the sigma bounds are not produced")
    return out


def _adjacency_facets(agg_name: str, agg_def: dict, aggs: dict, query=None):
    """
    An adjacency_matrix aggregation as one query facet per filter (``<name>_<filter>``) and one per pair of filters
    (``<name>_<a>&<b>``, names sorted, the intersection of both queries), as OpenSearch names its buckets. Solr returns a bucket
    with a count of 0 where OpenSearch leaves it out. A custom ``separator`` is not translated.
    """
    conf = agg_def["adjacency_matrix"] or {}
    filters = conf.get("filters")
    if set(conf) - {"filters"} or not isinstance(filters, dict) or len(filters) < 2:
        logger.warning("adjacency_matrix agg '%s' needs two or more named filters and no separator — skipping", agg_name)
        return None
    sub = {}
    nested = agg_def.get("aggs") or agg_def.get("aggregations")
    if nested:
        sub = _convert_aggregations_to_facets(nested, query)
    names = sorted(filters)
    queries = {name: translate_query_node(filters[name]) for name in names}
    out = {}
    for name in names:
        out["%s_%s" % (agg_name, name)] = dict({"type": "query", "q": queries[name]}, **({"facet": sub} if sub else {}))
    for i, first in enumerate(names):
        for second in names[i + 1:]:
            out["%s_%s&%s" % (agg_name, first, second)] = dict(
                {"type": "query", "q": "(%s) AND (%s)" % (queries[first], queries[second])}, **({"facet": sub} if sub else {}))
    clash = [key for key in out if key in aggs]
    if clash:
        raise ValueError("adjacency_matrix aggregation '%s' would overwrite the aggregation '%s'" % (agg_name, clash[0]))
    return out


def _top_hit_spec(agg_name: str, agg_def: dict):
    """
    What a ``top_hits`` (size 1) or ``top_metrics`` aggregation asks, for the two translations that need it:
    (kind, size, sort field, "asc" or "desc", [the fields it returns]). Only a single sort field is translated.
    """
    kind = "top_hits" if "top_hits" in agg_def else "top_metrics"
    conf = agg_def[kind] or {}
    allowed = {"size", "sort", "stored_fields", "docvalue_fields", "_source"} if kind == "top_hits" else {"size", "sort", "metrics"}
    if set(agg_def) - {kind} or set(conf) - allowed:
        raise UntranslatableError("%s aggregation '%s' has a setting (%s) that is not translated"
                                  % (kind, agg_name, sorted((set(conf) - allowed) | (set(agg_def) - {kind}))))
    size = conf.get("size", 1)
    sort = conf.get("sort")
    entries = sort if isinstance(sort, list) else [sort]
    if len(entries) != 1 or not isinstance(entries[0], dict) or len(entries[0]) != 1:
        raise UntranslatableError("%s aggregation '%s' needs one sort field" % (kind, agg_name))
    (sort_field, order), = entries[0].items()
    if isinstance(order, dict):
        if set(order) - {"order"}:
            raise UntranslatableError("%s aggregation '%s' sorts with a setting (%s) that is not translated" % (kind, agg_name, sorted(set(order) - {"order"})))
        order = order.get("order", "asc")
    if order not in ("asc", "desc") or not isinstance(size, int) or size < 1 or (kind == "top_hits" and size != 1):
        raise UntranslatableError("%s aggregation '%s' has a size or an order that is not translated" % (kind, agg_name))
    sort_field = normalize_field_name(sort_field)
    if kind == "top_hits":
        values = conf.get("docvalue_fields") or []
        values = [v if isinstance(v, str) else (v or {}).get("field") for v in values]
    else:
        metrics = conf.get("metrics")
        metrics = metrics if isinstance(metrics, list) else [metrics]
        values = [(m or {}).get("field") if isinstance(m, dict) else None for m in metrics]
    if not all(isinstance(v, str) and v for v in values):
        raise UntranslatableError("%s aggregation '%s' returns something other than named fields" % (kind, agg_name))
    values = [normalize_field_name(v) for v in values]
    if len(set(values)) != len(values):
        raise UntranslatableError("%s aggregation '%s' names a field twice" % (kind, agg_name))
    return kind, size, sort_field, order, values


def _last_document_facet(agg_name: str, agg_def: dict, query=None) -> dict:
    """
    A ``top_hits`` or ``top_metrics`` aggregation inside a ``terms`` bucket: the value(s) of the document that sorts first by one field.

    ``top_hits`` of size 1 is a terms facet on the unique key with ``limit`` 1, sorted by the sort field's ``max`` (``min`` for an
    ascending sort); the fields it returns become ``max`` facets of that one document. ``top_metrics`` of size n is a terms facet
    on the sort field itself, n buckets long, sorted by the index, with the metric fields as ``max`` facets: a row per distinct
    sort value, not per document.
    """
    conf = agg_def.get("top_hits")
    if isinstance(conf, dict) and set(agg_def) == {"top_hits"} and set(conf) <= {"size"} and "sort" not in conf:
        # no sort: OpenSearch orders by score, and that order is the index order of each engine only when every document scores the same
        size = conf.get("size", 3)
        if isinstance(size, bool) or not isinstance(size, int) or size < 1:
            raise UntranslatableError("top_hits aggregation '%s' has a size that is not translated" % agg_name)
        if query not in (None, {}, {"match_all": {}}):
            raise UntranslatableError("top_hits aggregation '%s' without a sort follows the score of the query, which Solr does not "
                                      "reproduce document by document; it is translated only over a match_all" % agg_name)
        TRANSLATION_NOTES.add(
            "a top_hits without a sort in a bucket, over a match_all (every document scores 1), is a terms facet on the unique key, "
            "limit = size, ordered by the index, method stream: n documents of the bucket, the lowest ids in Solr and the first in segment "
            "order in OpenSearch, so the documents differ and the bucket keys and counts are what is compared")
        return {"type": "terms", "field": "id", "method": "stream", "limit": size, "sort": "index asc"}
    kind, size, sort_field, order, values = _top_hit_spec(agg_name, agg_def)
    pick, direction = ("max", "desc") if order == "desc" else ("min", "asc")
    if kind == "top_hits":
        TRANSLATION_NOTES.add(
            "top_hits of size 1 is a terms facet on the unique key, limit 1, ordered by the sort field's max (min when ascending), "
            "method dvhash: when several documents of a bucket share the sort value Solr returns the lowest id and OpenSearch the first in "
            "segment order, and Solr reads no _source, so the stored-field variants are the same request")
        inner = {"d": "%s(%s)" % (pick, sort_field)}
        inner.update({v: "max(%s)" % v for v in values})
        return {"type": "terms", "field": "id", "method": "dvhash", "limit": 1, "sort": {"d": direction}, "facet": inner}
    TRANSLATION_NOTES.add(
        "top_metrics is not an aggregation of OpenSearch 3.10.0 (HTTP 400, opensearch-project/OpenSearch#15025); it is written as a terms facet "
        "on the sort field, size buckets long, ordered by the index, with the metric fields as max: a row per distinct sort value, "
        "not per document, and when several documents share it the maxima may come from different documents")
    return {"type": "terms", "field": sort_field, "limit": size, "sort": "index %s" % direction,
            "facet": {v: "max(%s)" % v for v in values}}


_GEOHASH_ALPHABET = "0123456789bcdefghjkmnpqrstuvwxyz"
GEO_POINT_LATLON_SUFFIX = "_ll"


def _latlon_field(field: str) -> str:
    """The LatLonPointSpatialField of a geo point: the companion beside a prefix-tree field, otherwise the field itself."""
    return field + GEO_POINT_LATLON_SUFFIX if conversion_setup["geo_rpt"] else field


def _geohash_cell(geohash: str):
    """(min_lat, max_lat, min_lon, max_lon) of a geohash cell."""
    lat, lon = [-90.0, 90.0], [-180.0, 180.0]
    even = True
    for char in geohash:
        bits = _GEOHASH_ALPHABET.find(char)
        if bits < 0:
            raise ValueError("%r is not a geohash" % geohash)
        for mask in (16, 8, 4, 2, 1):
            span = lon if even else lat
            middle = (span[0] + span[1]) / 2
            span[0 if bits & mask else 1] = middle
            even = not even
    return lat[0], lat[1], lon[0], lon[1]


def _corner(value, which: str):
    """(lat, lon) of a corner of a geo_bounding_box: a geohash cell contributes the corner named, a point itself."""
    if isinstance(value, str) and "," not in value:
        min_lat, max_lat, min_lon, max_lon = _geohash_cell(value)
        return (max_lat, min_lon) if which == "top_left" else (min_lat, max_lon)
    if isinstance(value, str):
        lat, lon = (float(part) for part in value.split(","))
        return lat, lon
    if isinstance(value, dict) and set(value) == {"lat", "lon"}:
        return float(value["lat"]), float(value["lon"])
    if isinstance(value, list) and len(value) == 2:
        return float(value[1]), float(value[0])
    raise UntranslatableError("a geo_bounding_box corner %r is not a geohash, 'lat,lon', {lat, lon} or [lon, lat]" % (value,))


def _geo_bounding_box_query(conf) -> str:
    """
    A geo_bounding_box as a range on the point field (``f:[south,west TO north,east]``). It reads the companion field of type
    LatLonPointSpatialField, which Lucene queries as OpenSearch does: the id sets were equal in 66 of 66 boxes, two of them across the
    antimeridian; the RPT field of the shipped schemas returns 1.2 % more documents for the box of noaa.
    """
    if not isinstance(conf, dict) or len(conf) != 1:
        raise UntranslatableError("a geo_bounding_box with a setting (validation_method, type, ignore_unmapped) is not translated")
    (field, box), = conf.items()
    if not isinstance(box, dict):
        raise UntranslatableError("a geo_bounding_box without corners is not translated")
    if set(box) == {"top_left", "bottom_right"}:
        north, west = _corner(box["top_left"], "top_left")
        south, east = _corner(box["bottom_right"], "bottom_right")
    elif set(box) == {"top", "left", "bottom", "right"}:
        north, west, south, east = (float(box[k]) for k in ("top", "left", "bottom", "right"))
    else:
        raise UntranslatableError("a geo_bounding_box with the corners %s is not translated" % sorted(box))
    if conversion_setup["geo_rpt"]:
        TRANSLATION_NOTES.add(
            "geo_bounding_box reads the field %s%s, a LatLonPointSpatialField that the converter adds beside the point field: its box "
            "matches the same documents as OpenSearch's, while the point field's own type (location_rpt) matches 1.2 %% more near the edge"
            % ("<field>", GEO_POINT_LATLON_SUFFIX))
    return "%s:[%s,%s TO %s,%s]" % (_latlon_field(normalize_field_name(field)),
                                       "%.12g" % south, "%.12g" % west, "%.12g" % north, "%.12g" % east)


# OpenSearch's DistanceUnit names, in kilometres; a distance with no unit is in metres
_DISTANCE_UNIT_KM = {
    "mm": 1e-6, "millimeters": 1e-6, "cm": 1e-5, "centimeters": 1e-5, "in": 2.54e-5, "inch": 2.54e-5, "ft": 3.048e-4, "feet": 3.048e-4,
    "yd": 9.144e-4, "yards": 9.144e-4, "m": 1e-3, "meters": 1e-3, "km": 1.0, "kilometers": 1.0, "mi": 1.609344, "miles": 1.609344,
    "nmi": 1.852, "NM": 1.852,
}


def _lat_lon(value, what: str):
    """(lat, lon) of a point given as 'lat,lon', {lat, lon} or [lon, lat]; a geohash is not translated."""
    if isinstance(value, str) and "," in value:
        lat, lon = (float(part) for part in value.split(","))
        return lat, lon
    if isinstance(value, dict) and set(value) == {"lat", "lon"}:
        return float(value["lat"]), float(value["lon"])
    if isinstance(value, list) and len(value) == 2:
        return float(value[1]), float(value[0])
    raise UntranslatableError("%s %r is not 'lat,lon', {lat, lon} or [lon, lat]" % (what, value))


def _kilometres(value, unit=None) -> float:
    """A distance as OpenSearch reads it ('200km', '12 mi', 500 = metres, or a number with the request's ``unit``), in kilometres."""
    if isinstance(value, (int, float)):
        return float(value) * _DISTANCE_UNIT_KM[unit or "m"]
    match = re.fullmatch(r"\s*(-?[0-9]*\.?[0-9]+)\s*([A-Za-z]*)\s*", str(value))
    if not match or (match.group(2) or "m") not in _DISTANCE_UNIT_KM:
        raise UntranslatableError("the distance %r is not a number with an OpenSearch distance unit" % (value,))
    return float(match.group(1)) * _DISTANCE_UNIT_KM[match.group(2) or "m"]


def _geo_distance_query(conf) -> str:
    """
    A geo_distance query as ``{!geofilt}`` on the LatLonPointSpatialField companion: both end in Lucene's
    ``LatLonPoint.newDistanceQuery``, and the id sets were equal (4,070 of 4,070 on 1,000,079 points). The RPT field of the shipped
    schemas returned 345 more.
    """
    fields = [k for k in conf if k not in ("distance", "distance_type", "validation_method", "ignore_unmapped")]
    if len(fields) != 1 or "distance" not in conf or conf.get("distance_type", "arc") != "arc" or set(conf) & {"validation_method", "ignore_unmapped"}:
        raise UntranslatableError("a geo_distance with a setting other than distance and distance_type 'arc' is not translated")
    lat, lon = _lat_lon(conf[fields[0]], "the origin of a geo_distance")
    if conversion_setup["geo_rpt"]:
        TRANSLATION_NOTES.add(
            "geo_distance reads the field <field>%s, a LatLonPointSpatialField that the converter adds beside the point field: it is the "
            "same Lucene distance query as OpenSearch's, while the point field's own type (location_rpt) matches more near the edge" % GEO_POINT_LATLON_SUFFIX)
    return "{!geofilt sfield=%s pt=%s,%s d=%s}" % (_latlon_field(normalize_field_name(fields[0])), "%.12g" % lat, "%.12g" % lon,
                                                    "%.12g" % _kilometres(conf["distance"]))


def _jts_note() -> str:
    """The note on the jar a polygon query needs; the version depends on the type a ``geo_shape`` field is written as."""
    from .schema import SHAPE_FIELD_TYPES, shape_type
    if shape_type == SHAPE_FIELD_TYPES["rptg"]:
        jar = ("the jar must be jts-core 1.18.0 or older, because RptWithGeometrySpatialField reads its stored geometry through "
               "Spatial4j 0.8, which a newer JTS does not match (1.17.1 was run; 1.19.0 and 1.20.0 fail at query time with an "
               "AbstractMethodError); for the Docker image, mount it at /opt/solr/server/lib/ext/")
    else:
        jar = "for the Docker image, mount jts-core-1.19.0.jar at /opt/solr/server/lib/ext/"
    return ("a polygon query needs JTS: the field type of the point or shape field carries spatialContextFactory=\"JTS\" and the node "
            "must have jts-core on the server class path (%s); a jar in solrconfig.xml, sharedLib, a modules directory or the config "
            "set is not seen by Spatial4j" % jar)


def _geo_shape_query(conf) -> str:
    """
    A geo_shape query with an ``envelope`` or a one-ring ``polygon`` and the default relation (intersects) as ``Intersects(...)
    distErrPct=0`` on the shape field, which Solr reads as an RPT field (WKT documents). Equal id sets on 1,000,079 points: polygon
    189,229 of 189,229, envelope 203,688 of 203,688; the default error of the prefix tree returned 5,552 and 5,505 more.
    """
    if not isinstance(conf, dict) or len(conf) != 1:
        raise UntranslatableError("a geo_shape with a setting (relation, ignore_unmapped) is not translated")
    (field, body), = conf.items()
    shape = body.get("shape") if isinstance(body, dict) and set(body) == {"shape"} else None
    if not isinstance(shape, dict) or set(shape) != {"type", "coordinates"}:
        raise UntranslatableError("a geo_shape without an inline shape of a type and coordinates is not translated")
    kind, coords = str(shape["type"]).lower(), shape["coordinates"]
    if kind == "envelope" and isinstance(coords, list) and len(coords) == 2 and all(isinstance(c, list) and len(c) == 2 for c in coords):
        (west, north), (east, south) = coords
        text = "ENVELOPE(%s,%s,%s,%s)" % tuple("%.12g" % float(v) for v in (west, east, north, south))
    elif kind == "polygon" and isinstance(coords, list) and len(coords) == 1 and len(coords[0]) >= 3:
        ring = [(float(lon), float(lat)) for lon, lat in coords[0]]
        if ring[0] != ring[-1]:
            ring.append(ring[0])
        text = "POLYGON((%s))" % ",".join("%s %s" % ("%.12g" % lon, "%.12g" % lat) for lon, lat in ring)
        TRANSLATION_NOTES.add(_jts_note())
    else:
        raise UntranslatableError("a geo_shape of the type %r, or a polygon with holes, is not translated" % kind)
    return "{!field f=%s}Intersects(%s) distErrPct=0" % (normalize_field_name(field), text)


def _geo_polygon_query(conf) -> str:
    """
    A geo_polygon query as ``Intersects(POLYGON(...)) distErrPct=0`` on the point field, whose field type then reads shapes with JTS.
    Both are plane geometry on longitude and latitude (OpenSearch: Lucene's ``Polygon2D``; Solr: JTS), and ``distErrPct=0`` takes away the
    prefix tree's approximation: the id sets were equal (189,229 of 189,229), where the default error returned 5,552 more.
    """
    if not isinstance(conf, dict) or len(conf) != 1:
        raise UntranslatableError("a geo_polygon with a setting (validation_method, ignore_unmapped) is not translated")
    (field, shape), = conf.items()
    points = shape.get("points") if isinstance(shape, dict) and set(shape) == {"points"} else None
    if not isinstance(points, list) or len(points) < 3:
        raise UntranslatableError("a geo_polygon without a list of at least three points is not translated")
    ring = [_lat_lon(point, "a point of a geo_polygon") for point in points]
    if ring[0] != ring[-1]:
        ring.append(ring[0])
    TRANSLATION_NOTES.add(_jts_note())
    wkt = ",".join("%s %s" % ("%.12g" % lon, "%.12g" % lat) for lat, lon in ring)
    return "{!field f=%s}Intersects(POLYGON((%s))) distErrPct=0" % (normalize_field_name(field), wkt)


def _geo_distance_facets(agg_name: str, agg_def: dict) -> dict:
    """
    A geo_distance aggregation as one ``query`` facet per range: ``{!frange l=.. u=.. incu=false}geodist(<field>_ll,lat,lon)`` (OpenSearch's
    ``from`` is included, its ``to`` is not). The count equalled OpenSearch's bucket (46,964 of 46,964); no point of the sample sits on
    an edge, so the open or closed end is not measured.
    """
    conf = agg_def["geo_distance"]
    ranges = conf.get("ranges")
    if (set(agg_def) - {"geo_distance"} or set(conf) - {"field", "origin", "unit", "ranges", "distance_type"} or not conf.get("field")
            or "origin" not in conf or not isinstance(ranges, list) or not ranges or conf.get("distance_type", "arc") != "arc"
            or any(set(r) - {"from", "to"} or not r for r in ranges)):
        raise UntranslatableError("geo_distance aggregation '%s' has a setting that is not translated" % agg_name)
    unit = conf.get("unit", "m")
    if unit not in _DISTANCE_UNIT_KM:
        raise UntranslatableError("geo_distance aggregation '%s' has the unit %r" % (agg_name, unit))
    origin = conf["origin"]
    if isinstance(origin, str) and "," not in origin:
        raise UntranslatableError("the origin %r of geo_distance aggregation '%s' is a geohash" % (origin, agg_name))
    lat, lon = _lat_lon(origin, "the origin of a geo_distance aggregation")
    field = _latlon_field(normalize_field_name(conf["field"]))
    TRANSLATION_NOTES.add(
        "geo_distance (aggregation) is written as one query facet per range on <field>%s, with geodist() in kilometres; the facet is named "
        "<name>_<from>-<to>" % ("" if not conversion_setup["geo_rpt"] else GEO_POINT_LATLON_SUFFIX))
    out = {}
    for r in ranges:
        low, high = r.get("from"), r.get("to")
        local = ["incl=true", "incu=false"]
        if low is not None:
            local.insert(0, "l=%s" % ("%.12g" % (float(low) * _DISTANCE_UNIT_KM[unit])))
        if high is not None:
            local.insert(1 if low is not None else 0, "u=%s" % ("%.12g" % (float(high) * _DISTANCE_UNIT_KM[unit])))
        name = "%s_%s-%s" % (agg_name, "*" if low is None else float(low), "*" if high is None else float(high))
        out[name] = {"type": "query", "q": "{!frange %s}geodist(%s,%s,%s)" % (" ".join(local), field, "%.12g" % lat, "%.12g" % lon)}
    return out


def _tile_edges(zoom: int, x: int, y: int):
    """(west, east, north, south) of a Web-Mercator tile, the edges of OpenSearch's geotile_grid cell."""
    n = 2 ** zoom
    def lat(row):
        return math.degrees(math.atan(math.sinh(math.pi * (1 - 2 * row / n))))
    return x / n * 360 - 180, (x + 1) / n * 360 - 180, lat(y), lat(y + 1)


def _grid_facets(agg_name: str, agg_def: dict) -> dict:
    """
    ``geohash_grid`` as a ``heatmap`` facet on the point field (RPT) with gridLevel = the precision, and ``geotile_grid`` as one
    ``query`` facet per Web-Mercator tile (``<name>_<zoom>/<x>/<y>``) on the LatLonPointSpatialField companion, each tile half-open as
    OpenSearch's are: Solr has no facet that groups by tile. Measured on the noaa sample: tiles equal to OpenSearch's in every
    (week, tile) pair at zoom 2, 3 and 4; geohash cells equal except where a point sits on the edge of a cell (OpenSearch puts it in the
    upper cell, Solr's heatmap in the lower one: 259 of 426,264 documents at precision 2), and the heatmap is a matrix, not buckets.
    """
    kind = "geotile_grid" if "geotile_grid" in agg_def else "geohash_grid"
    conf = agg_def[kind] or {}
    precision = conf.get("precision")
    limit = 4 if kind == "geotile_grid" else 3
    if (set(agg_def) - {kind} or set(conf) - {"field", "precision"} or not conf.get("field") or not isinstance(precision, int)
            or not 1 <= precision <= limit):
        raise UntranslatableError("%s aggregation '%s' has a setting, or a precision outside 1..%d, that is not translated"
                                  % (kind, agg_name, limit))
    field = normalize_field_name(conf["field"])
    if kind == "geohash_grid":
        TRANSLATION_NOTES.add(
            "geohash_grid is written as a heatmap facet (a 2-D matrix of counts, not a list of cells) with gridLevel equal to the precision: "
            "a point on the edge of a cell lands in the lower cell where OpenSearch puts it in the upper one, and Solr walks a prefix tree "
            "where OpenSearch aggregates doc values, so the work is of a different kind")
        return {agg_name: {"type": "heatmap", "field": field, "gridLevel": precision, "format": "ints2D"}}
    TRANSLATION_NOTES.add(
        "geotile_grid is written as one query facet per tile of the zoom, 4^zoom of them, on the LatLonPointSpatialField companion")
    out = {}
    for x in range(2 ** precision):
        for y in range(2 ** precision):
            west, east, north, south = _tile_edges(precision, x, y)
            e = east - (1e-9 if x < 2 ** precision - 1 else 0)
            s = south + (1e-9 if y < 2 ** precision - 1 else 0)
            out["%s_%d/%d/%d" % (agg_name, precision, x, y)] = {
                "type": "query",
                "q": "{!field f=%s}Intersects(ENVELOPE(%.12g,%.12g,%.12g,%.12g))" % (_latlon_field(field), west, e, north, s)}
    return out


_VALUE_SCRIPT = re.compile(r"_value\s*([-+*])\s*([0-9]+(?:\.[0-9]+)?)")
_VALUE_SCRIPT_FUNCTION = {"+": "add", "-": "sub", "*": "mul"}


def _sum_of_value_script(agg_name: str, metric_type: str, conf: dict):
    """A ``sum`` of a field through the Painless script ``_value <op> <number>``, as the Solr function that gives the same sum, or None.

    A document that has no value is skipped by OpenSearch and would count the number alone in Solr's ``sum(add(f,N))``, hence ``if(exists())``.
    Only ``sum``: the same wrapper cannot skip a document for ``avg``, ``min`` or ``max``.
    """
    script = conf.get("script")
    match = (_VALUE_SCRIPT.fullmatch(script.get("source", "")) if isinstance(script, dict) and set(script) <= {"lang", "source"}
             and script.get("lang", "painless") == "painless" and isinstance(script.get("source"), str) else None)
    field = normalize_field_name(conf.get("field", "")) if isinstance(conf.get("field"), str) else ""
    if metric_type != "sum" or not match or not field or set(conf) - {"field", "script"}:
        _refuse("%s aggregation '%s' has a script that is not '_value + N', '_value - N' or '_value * N' on a field's sum" % (metric_type, agg_name))
        return None
    TRANSLATION_NOTES.add("a sum of '_value <op> N' is written as sum(if(exists(f),<op>(f,N),0)): a document without a value adds nothing, "
                           "as in OpenSearch (a plain sum(add(f,N)) would add N for it)")
    function = _VALUE_SCRIPT_FUNCTION[match.group(1)]
    return "sum(if(exists(%s),%s(%s,%s),0))" % (field, function, field, _num(float(match.group(2)) if "." in match.group(2) else int(match.group(2))))


def _terms_aggregation(agg_name, agg_def, query):
    terms_conf = agg_def["terms"]
    field = normalize_field_name(terms_conf.get("field", ""))
    stated = _without_default_bucket_options(terms_conf)
    order = _bucket_order(stated)
    if order is not False:
        stated = {k: v for k, v in stated.items() if k != "order"}
    if _strict.get() and set(stated) - _CARRIED_TERMS_OPTIONS:
        raise UntranslatableError("terms aggregation '%s' has option(s) %s that are not translated"
                                  % (agg_name, sorted(set(stated) - _CARRIED_TERMS_OPTIONS)))
    if not field:
        if _strict.get():
            raise UntranslatableError("terms aggregation '%s' has no field" % agg_name)
        logger.warning("terms agg '%s' has no field — skipping", agg_name)
        return None
    hint = terms_conf.get("execution_hint")
    if hint is not None and hint not in _EXECUTION_HINT_METHOD:
        raise UntranslatableError("terms aggregation '%s' has execution_hint %r, which has no Solr method" % (agg_name, hint))
    facet_def = {"type": "terms", "field": field}
    # Solr's default limit is OpenSearch's default size (10), so only a stated size is carried over
    if "size" in terms_conf:
        facet_def["limit"] = terms_conf["size"]
    overrequest = _overrequest(terms_conf.get("size"))
    if overrequest is not None:
        facet_def["overrequest"] = overrequest
    if hint is not None:
        facet_def["method"] = _EXECUTION_HINT_METHOD[hint]
        TRANSLATION_NOTES.add(
            "terms execution_hint global_ordinals is written as method dv and map as method dvhash: both hints leave the buckets "
            "unchanged, and Solr's dvhash is keyed by global ordinal, not by value as OpenSearch's map is, so the two names "
            "select the same kind of work only in part")
    if "collect_mode" in terms_conf:
        TRANSLATION_NOTES.add(
            "terms collect_mode is not carried: it changes how much work OpenSearch does per bucket and never the buckets, "
            "and Solr has no switch for it, so the operation is the same request as the one without it")
    nested = agg_def.get("aggs") or agg_def.get("aggregations")
    if nested:
        nested = dict(nested)
        last = {}
        for sub_name in [n for n, d in nested.items() if isinstance(d, dict) and ("top_hits" in d or "top_metrics" in d)]:
            try:
                last[sub_name] = _last_document_facet(sub_name, nested.pop(sub_name), query)
            except UntranslatableError as exc:
                if _strict.get():
                    raise
                logger.warning("%s — skipping", exc)
        sub = _convert_aggregations_to_facets(nested, query) if nested else {}
        sub.update(last)
        if sub:
            facet_def["facet"] = sub
    else:
        sub = {}
    if order:
        facet_def["sort"] = _sort_by_sub_aggregation(agg_name, order, sub)
    return facet_def


def _significant_text_aggregation(agg_name, agg_def, query):
    return _significant_text_facet(agg_name, agg_def)


def _range_aggregation(agg_name, agg_def, query):
    conf = agg_def["range"] or {}
    field = normalize_field_name(conf.get("field", ""))
    ranges = conf.get("ranges")
    if not field or not isinstance(ranges, list) or not ranges or set(conf) - {"field", "ranges"} \
            or not all(isinstance(r, dict) and r and set(r) <= {"from", "to"} and all(_is_number(v) for v in r.values())
                       for r in ranges):
        logger.warning("range agg '%s' is not a numeric range on one field with from/to bounds only (no key, keyed, "
                       "format or date bounds) — skipping", agg_name)
        return None
    # Solr's `ranges` take the same bounds and the same convention as OpenSearch: from included, to excluded
    facet_def = {"type": "range", "field": field, "ranges": [dict(r) for r in ranges]}
    nested = agg_def.get("aggs") or agg_def.get("aggregations")
    if nested:
        sub = _convert_aggregations_to_facets(nested, query)
        if sub:
            facet_def["facet"] = sub
    return facet_def


def _composite_aggregation(agg_name, agg_def, query):
    return _composite_facet(agg_name, agg_def, query)


def _multi_terms_aggregation(agg_name, agg_def, query):
    return _multi_terms_facet(agg_name, agg_def, query)


def _significant_terms_aggregation(agg_name, agg_def, query):
    return _significant_text_facet(agg_name, agg_def, "significant_terms")


def _nested_aggregation(agg_name, agg_def, query):
    conf = agg_def["nested"]
    path = conf.get("path") if isinstance(conf, dict) else None
    subs = agg_def.get("aggs") or agg_def.get("aggregations")
    if not isinstance(path, str) or set(conf) - {"path"} or not subs:
        raise UntranslatableError("nested aggregation '%s' has no path, a setting, or no sub-aggregation" % agg_name)
    # the children of the parents the request matched are the documents the sub-aggregations count
    sub = _convert_aggregations_to_facets(_strip_nested_path(subs, path + "."), query)
    if not sub:
        return None
    return {"type": "query", "q": '_nest_path_:"/%s"' % path.replace(".", "/"),
            "domain": {"blockChildren": _NESTED_PARENTS}, "facet": sub}


def _filter_aggregation(agg_name, agg_def, query):
    node = agg_def["filter"]
    if not isinstance(node, dict) or not node:
        logger.warning("filter agg '%s' has no query — skipping", agg_name)
        return None
    facet_def = {"type": "query", "q": translate_query_node(node)}
    nested = agg_def.get("aggs") or agg_def.get("aggregations")
    if nested:
        sub = _convert_aggregations_to_facets(nested, query)
        if sub:
            facet_def["facet"] = sub
    return facet_def


def _global_aggregation(agg_name, agg_def, query):
    if agg_def["global"]:
        logger.warning("global agg '%s' has settings — skipping", agg_name)
        return None
    facet_def = {"type": "query", "q": "*:*", "domain": {"excludeTags": ["q", "pf"]}}
    nested = agg_def.get("aggs") or agg_def.get("aggregations")
    if nested:
        sub = _convert_aggregations_to_facets(nested, query)
        if sub:
            facet_def["facet"] = sub
    return facet_def


def _date_histogram_aggregation(agg_name, agg_def, query):
    dh_conf = agg_def["date_histogram"]
    field = normalize_field_name(dh_conf.get("field", ""))
    if not field:
        if _strict.get():
            raise UntranslatableError("date_histogram aggregation '%s' has no field" % agg_name)
        logger.warning("date_histogram agg '%s' has no field — skipping", agg_name)
        return None
    gap = _date_histogram_gap(dh_conf, agg_name)
    bounds = _date_bounds_for_field(query, field)
    zone = dh_conf.get("time_zone")
    inclusive = False
    if bounds:
        start, end, inclusive = bounds
        if "fixed_interval" in dh_conf:
            start = _align_to_epoch(start, dh_conf["fixed_interval"]) or start
        elif not zone:
            start = _floor_calendar(start, gap) or start
    else:
        logger.warning(
            "date_histogram agg '%s' has no date range on '%s' in its query: start and end "
            "are the workload parameters date_range_start and date_range_end, to be set to the data's range "
            "before the operation runs.",
            agg_name, field)
        start, end = bound_param("date_range_start", "REPLACE_WITH_START"), bound_param("date_range_end", "REPLACE_WITH_END")
    ranges, in_zone = None, False
    if zone and bounds:
        if "fixed_interval" in dh_conf:
            ranges = _fixed_ranges_in_zone(bounds[0], bounds[1], dh_conf["fixed_interval"], zone, inclusive)
            in_zone = bool(ranges)
        elif gap in _CALENDAR_ROUNDING:
            # Solr rounds date math in the request's TZ; the end is rounded first, then one gap added
            # (which also covers an inclusive end that falls on a bucket edge).
            unit = _CALENDAR_ROUNDING[gap]
            start, end = f"{start}/{unit}", f"{end}/{unit}{gap}"
            in_zone = True
            inclusive = False
    if zone and not in_zone:
        logger.warning("date_histogram agg '%s': time_zone '%s' could not be applied; buckets are in UTC",
                       agg_name, zone)
    if inclusive and bounds and not ranges:
        # An inclusive upper bound that falls on a bucket edge belongs to the bucket that starts there.
        end = f"{end}{gap}"
    if ranges:
        facet_def = {"type": "range", "field": field, "mincount": 1, "ranges": ranges}
    else:
        facet_def = {
            "type": "range",
            "field": field,
            "gap": gap,
            "mincount": 1,
            "start": start,
            "end": end,
        }
    nested = agg_def.get("aggs") or agg_def.get("aggregations")
    if nested:
        sub = _convert_aggregations_to_facets(nested, query)
        if sub:
            facet_def["facet"] = sub
    return facet_def


def _histogram_aggregation(agg_name, agg_def, query):
    h_conf = agg_def["histogram"]
    field = normalize_field_name(h_conf.get("field", ""))
    if not field:
        if _strict.get():
            raise UntranslatableError("histogram aggregation '%s' has no field" % agg_name)
        logger.warning("histogram agg '%s' has no field — skipping", agg_name)
        return None
    interval = h_conf.get("interval", 1)
    bounds = _numeric_bounds_for_field(query, field) if _is_number(interval) and interval > 0 else None
    if bounds:
        start, end, inclusive = bounds
        start = _histogram_start(start, interval)
        if inclusive:
            # An inclusive upper bound that falls on a bucket edge belongs to the bucket that starts there.
            end = end + interval
    else:
        logger.warning(
            "histogram agg '%s' has no numeric range on '%s' in its query: start and end are "
            "placeholders that must be set to the data's range before the operation runs.", agg_name, field)
        start, end = "REPLACE_WITH_START", "REPLACE_WITH_END"
        if "%s_histogram_start" % field in _bound_defaults and "%s_histogram_end" % field in _bound_defaults:
            start, end = bound_param("%s_histogram_start" % field, start), bound_param("%s_histogram_end" % field, end)
    facet_def = {
        "type": "range",
        "field": field,
        "gap": interval,
        "mincount": 1,
        "start": start,
        "end": end,
    }
    nested = agg_def.get("aggs") or agg_def.get("aggregations")
    if nested:
        sub = _convert_aggregations_to_facets(nested, query)
        if sub:
            facet_def["facet"] = sub
    return facet_def


_AGGREGATIONS = (
    ("terms", _terms_aggregation),
    ("significant_text", _significant_text_aggregation),
    ("range", _range_aggregation),
    ("composite", _composite_aggregation),
    ("multi_terms", _multi_terms_aggregation),
    ("significant_terms", _significant_terms_aggregation),
    ("nested", _nested_aggregation),
    ("filter", _filter_aggregation),
    ("global", _global_aggregation),
    ("date_histogram", _date_histogram_aggregation),
    ("histogram", _histogram_aggregation),
)


def _convert_single_agg(agg_name: str, agg_def: dict, query=None):
    """Convert a single named OpenSearch aggregation to a Solr facet entry."""
    for kind, convert in _AGGREGATIONS:
        if kind in agg_def:
            return convert(agg_name, agg_def, query)

    # --- metric aggregations (function expressions) ---
    for metric_type in ("avg", "sum", "min", "max"):
        if metric_type in agg_def:
            if isinstance(agg_def[metric_type], dict) and "script" in agg_def[metric_type]:
                return _sum_of_value_script(agg_name, metric_type, agg_def[metric_type])
            field = normalize_field_name(agg_def[metric_type].get("field", ""))
            if not field:
                if _strict.get():
                    raise UntranslatableError("%s aggregation '%s' has no field (a script, say)" % (metric_type, agg_name))
                logger.warning("%s agg '%s' has no field — skipping", metric_type, agg_name)
                return None
            return f"{metric_type}({field})"

    if "value_count" in agg_def:
        raw_field = agg_def["value_count"].get("field", "")
        # A value_count over a metadata field (clickbench uses ``_index``) counts documents, not values: every
        # document has it exactly once. Solr has no such field and answers 'undefined field: "_index"', so it
        # becomes the document count. ``count(*)`` is SQL's spelling and a syntax error in the JSON Facet API;
        # counting the values of the unique key gives the same number.
        if str(raw_field).startswith("_"):
            return "countvals(id)"
        field = normalize_field_name(raw_field)
        if not field:
            if _strict.get():
                raise UntranslatableError("value_count aggregation '%s' has no field" % agg_name)
            logger.warning("value_count agg '%s' has no field — skipping", agg_name)
            return None
        return f"countvals({field})"

    if "percentiles" in agg_def:
        conf = agg_def["percentiles"] or {}
        field = normalize_field_name(conf.get("field", ""))
        percents = conf.get("percents", [1, 5, 25, 50, 75, 95, 99])
        if (not field or set(conf) - {"field", "percents"} or not isinstance(percents, list) or not percents
                or not all(_is_number(p) and 0 <= p <= 100 for p in percents)):
            logger.warning("percentiles agg '%s' has no field or a setting (keyed, tdigest, hdr, missing, a script) that is not "
                           "translated — skipping", agg_name)
            return None
        TRANSLATION_NOTES.add(
            "percentiles is written as percentile(<field>, <percents>), an array in the order of the percents: both engines use "
            "a t-digest, and the values agree within each one's estimation error, not to the digit")
        return "percentile(%s,%s)" % (field, ",".join(("%g" % p) for p in percents))

    if "cardinality" in agg_def:
        conf = agg_def["cardinality"] or {}
        field = normalize_field_name(conf.get("field", ""))
        extra = sorted(set(conf) - {"field", "precision_threshold", "execution_hint", "rehash"})
        if not field or extra:
            logger.warning("cardinality agg '%s' has no field or uses %s, which has no Solr counterpart — skipping", agg_name, extra)
            return None
        dropped = sorted(set(conf) & {"precision_threshold", "execution_hint"})
        TRANSLATION_NOTES.add(
            "cardinality is written as hll(<field>): the facet function hll() has a fixed size (log2m 13) and takes no "
            "parameters (the stats component has its own accuracy parameter)"
            + (", so %s %s dropped" % (" and ".join(dropped), "is" if len(dropped) == 1 else "are") if dropped else "")
            + "; the count is exact only for a single-valued string field in one collection, an estimate for a number or a "
            "date even on one shard, and an estimate within about 1 % across shards or collections, so it differs from "
            "OpenSearch's estimate by the two methods' error once a field has many distinct values")
        return f"hll({field})"

    agg_type = next(iter(agg_def), "unknown")
    if _strict.get():
        raise UntranslatableError("aggregation type '%s' (name='%s') has no Solr translation" % (agg_type, agg_name))
    logger.warning(
        "Unsupported aggregation type '%s' (name='%s') — skipping in Solr conversion.",
        agg_type, agg_name,
    )
    return None


CALENDAR_INTERVAL_NAMES = {
    "minute": "+1MINUTE",
    "hour": "+1HOUR",
    "day": "+1DAY",
    "week": "+7DAYS",
    "month": "+1MONTH",
    "quarter": "+3MONTHS",
    "year": "+1YEAR",
}

CALENDAR_INTERVAL_ABBREVIATIONS = {
    "1m": "+1MINUTE",
    "1h": "+1HOUR",
    "1d": "+1DAY",
    "1w": "+7DAYS",
    "1M": "+1MONTH",
    "1q": "+3MONTHS",
    "1y": "+1YEAR",
}

FIXED_INTERVAL_UNITS = {
    "ms": "MILLI",
    "s": "SECOND",
    "m": "MINUTE",
    "h": "HOUR",
    "d": "DAY",
}

FIXED_INTERVAL_PATTERN = re.compile(r"^(\d+)(ms|s|m|h|d)$")

DEFAULT_GAP = "+1MONTH"


def _date_histogram_gap(dh_conf: dict, agg_name: str | None = None) -> str:
    """
    Solr range gap for an OpenSearch date_histogram.

    The key the interval arrives under decides how it reads: ``calendar_interval: 1m``
    is one minute and ``calendar_interval: 1M`` is one month, while a fixed_interval is
    a multiple of a fixed unit and takes no calendar names at all. The deprecated
    ``interval`` key accepts either form, so both are tried.

    An interval that is neither is logged and falls back to DEFAULT_GAP.
    """
    if "calendar_interval" in dh_conf:
        interval = dh_conf["calendar_interval"]
        gap = _calendar_interval_to_solr_gap(interval)
    elif "fixed_interval" in dh_conf:
        interval = dh_conf["fixed_interval"]
        gap = _fixed_interval_to_solr_gap(interval)
    else:
        interval = dh_conf.get("interval", "month")
        gap = _calendar_interval_to_solr_gap(interval) or _fixed_interval_to_solr_gap(interval)
    if gap:
        return gap
    logger.warning(
        "date_histogram agg '%s' has interval '%s', which is neither an OpenSearch "
        "calendar_interval nor a fixed_interval — using %s, so the buckets will not "
        "have the width the workload asks for.",
        agg_name, interval, DEFAULT_GAP,
    )
    return DEFAULT_GAP


def _calendar_interval_to_solr_gap(interval) -> str | None:
    """Solr range gap for an OpenSearch calendar_interval, or None if it is not one."""
    return (CALENDAR_INTERVAL_ABBREVIATIONS.get(str(interval))
            or CALENDAR_INTERVAL_NAMES.get(str(interval).lower()))


def _fixed_interval_to_solr_gap(interval) -> str | None:
    """Solr range gap for an OpenSearch fixed_interval, or None if it is not one."""
    match = FIXED_INTERVAL_PATTERN.match(str(interval))
    if not match:
        return None
    return "+{}{}".format(match.group(1), FIXED_INTERVAL_UNITS[match.group(2)])


OS_TO_PYTHON_FORMAT = {
    "dd/MM/yyyy": ("%d/%m/%Y", False),
    "MM/dd/yyyy": ("%m/%d/%Y", False),
    "yyyy-MM-dd": ("%Y-%m-%d", False),
    "yyyy/MM/dd": ("%Y/%m/%d", False),
    "dd-MM-yyyy": ("%d-%m-%Y", False),
    "MM-dd-yyyy": ("%m-%d-%Y", False),
    "yyyy-MM-dd HH:mm:ss": ("%Y-%m-%d %H:%M:%S", True),
}


# OpenSearch date math (`now-5000d/d`) and Solr's (`NOW-5000DAYS/DAY`): the same arithmetic, other spelling. Solr has no week unit, so
# `w` is not translated. A `{{ expression }}` standing for a number is carried through untouched.
_DATE_MATH_UNITS = {"y": "YEAR", "M": "MONTH", "d": "DAY", "h": "HOUR", "H": "HOUR", "m": "MINUTE", "s": "SECOND"}
_DATE_MATH_OP = re.compile(r"(?:([+-])(\d+|\x00\d+\x00)([yMdhHms])|/([yMdhHms]))")
_JINJA_EXPRESSION = re.compile(r"\{\{.*?\}\}", re.DOTALL)


def translate_date_math(text):
    """The Solr date math for an OpenSearch ``now`` expression, or None when ``text`` is not one Solr can spell.

    ``now-5000d/d`` becomes ``NOW-5000DAYS/DAY``; ``now`` alone becomes ``NOW``. Returns ``(solr_text, rounded)``, where ``rounded``
    says the expression ends in a rounding (``/d``), which OpenSearch moves to the END of the unit for ``lte`` and ``gt``."""
    if not isinstance(text, str) or not text.startswith("now"):
        return None
    expressions = []

    def hide(match):
        expressions.append(match.group(0))
        return "\x00%d\x00" % (len(expressions) - 1)

    rest = _JINJA_EXPRESSION.sub(hide, text[3:])
    out, position, rounded = ["NOW"], 0, False
    while position < len(rest):
        match = _DATE_MATH_OP.match(rest, position)
        if match is None:
            return None
        if match.group(4):
            out.append("/" + _DATE_MATH_UNITS[match.group(4)])
            rounded = True
        else:
            number = match.group(2)
            if number.startswith("\x00"):
                number = expressions[int(number.strip("\x00"))]
            out.append("%s%s%sS" % (match.group(1), number, _DATE_MATH_UNITS[match.group(3)]))
            rounded = False
        position = match.end()
    return "".join(out), rounded

_ZONELESS_INSTANT = re.compile(r"(\d{4}-\d{2}-\d{2}T\d{2}:\d{2})(?::(\d{2}(?:\.\d{1,3})?))?")


def _convert_date_to_solr_format(date_str, os_format=None) -> tuple:
    """
    Convert an OpenSearch date string to Solr ISO 8601 format.

    Args:
        date_str: Date string in various OpenSearch formats
        os_format: Optional OpenSearch date format pattern (e.g., "dd/MM/yyyy")

    Returns:
        (value, is_date_only) — the ISO 8601 date string for Solr
        (e.g., "2015-01-01T00:00:00Z"), and whether the source named a whole
        day rather than an instant.

    If the date is already in ISO format or conversion fails, returns the
    original string unchanged.
    """
    if not isinstance(date_str, str) or date_str == "*":
        return date_str, False
    math = translate_date_math(date_str)
    if math is not None:
        return math

    # If format is provided, use it to parse the date
    if os_format:
        pattern = OS_TO_PYTHON_FORMAT.get(os_format)
        if pattern:
            python_fmt, has_time = pattern
            try:
                dt = datetime.strptime(date_str, python_fmt)
                return dt.strftime("%Y-%m-%dT%H:%M:%SZ"), not has_time
            except ValueError:
                logger.warning(f"Failed to parse date '{date_str}' with format '{os_format}'")
                return date_str, False
        else:
            logger.warning(f"Unknown OpenSearch date format: '{os_format}'")

    # Try common patterns if no format specified
    for python_fmt, has_time in OS_TO_PYTHON_FORMAT.values():
        try:
            dt = datetime.strptime(date_str, python_fmt)
            return dt.strftime("%Y-%m-%dT%H:%M:%SZ"), not has_time
        except ValueError:
            continue

    # An ISO instant with no zone is UTC in OpenSearch (a range's time_zone defaults to UTC), and Solr
    # refuses it without the trailing Z
    zoneless = _ZONELESS_INSTANT.fullmatch(date_str)
    if zoneless:
        return "%s:%sZ" % (zoneless.group(1), zoneless.group(2) or "00"), False

    # If it's already in ISO-like format, return as-is
    # (handles cases like "2015-01-01T00:00:00Z" or partial ISO)
    if "T" in date_str:
        return date_str, False

    logger.warning(f"Could not parse date '{date_str}', using as-is")
    return date_str, False


_SOLR_INSTANT = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,3})?Z")


def _round_date_only_bound(value: str) -> str:
    """
    Advance a whole-day bound to the start of the following day.

    A date without a time names a day, and OpenSearch rounds it to the edge of
    that day: `lte` and `gt` go to its LAST millisecond, `gte` and `lt` to its
    first. Solr rounds nothing, so only the two that move to the end of the day
    need translating, and naming the next day's first instant says that without
    depending on how fine Solr's date precision happens to be.
    """
    if value.startswith("NOW") and re.search(r"/(?:YEAR|MONTH|DAY|HOUR|MINUTE|SECOND)$", value):
        # Date math rounded down to a unit: the first instant of the next unit is the same edge
        return value + "+1" + value.rsplit("/", 1)[1] + "S"
    try:
        dt = datetime.strptime(value, "%Y-%m-%dT%H:%M:%SZ")
    except ValueError:
        logger.warning(f"Could not round whole-day bound '{value}', using as-is")
        return value
    return (dt + timedelta(days=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
