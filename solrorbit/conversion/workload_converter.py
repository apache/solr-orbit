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
OpenSearch Workload to Solr Workload Converter

Converts an OpenSearch Benchmark workload directory to a Solr-native workload.

Usage:
    from solrorbit.conversion.workload_converter import convert_opensearch_workload
    result = convert_opensearch_workload("/path/to/osb_workload", "/path/to/solr_workload")

The converter:
  - Renames ``indices`` → ``collections`` and generates schema.xml files from mappings
  - Renames operation types using the same map as migrate_workload.py
  - Translates OpenSearch search bodies to Solr JSON Query DSL
  - Preserves ``corpora`` as-is (dataset files are compatible with both formats)
  - Writes a ``CONVERTED.md`` marker file to prevent double-conversion
  - Returns a summary dict with output_dir, issues, and skipped operations
"""

import ast
import json
import logging
import os
import re
import shutil
from datetime import datetime
from xml.sax.saxutils import escape

from .detector import is_opensearch_workload
from .field import normalize_field_name
from .query import translate_to_solr_json_dsl

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Jinja2 template-preserving helpers
# ---------------------------------------------------------------------------

# Matches (in order of priority):
#  1. Already-quoted Jinja2 expression: "{{expr}}"
#  2. Entire if/else/endif conditional block (may span many lines)
#  3. Any remaining Jinja2 block tag or expression
_JINJA_RE = re.compile(
    r'"(\{\{[^}]*?\}\})"'            # group 1: already-quoted {{expr}}
    r'|\{%-?\s*if\b.*?\{%-?\s*endif\s*-?%\}'  # full if/else/endif block
    r'|\{%.*?%\}'                    # any other block tag
    r'|\{\{.*?\}\}',                 # bare {{expr}}
    re.DOTALL,
)

# Matches benchmark.collect(parts="<path>") — captures prefix, path, suffix as groups
_COLLECT_RE = re.compile(r'(benchmark\.collect\s*\(\s*parts\s*=\s*")([^"]+)(")')


def _jinja_substitute(text: str):
    """
    Replace Jinja2 tokens in *text* with JSON-safe string placeholders.

    Returns ``(modified_text, token_list)`` where each element of
    ``token_list`` is ``(original_source, was_quoted)``:.

    - ``"{{expr}}"`` → ``"__J_i__"``  (store inner expr, ``was_quoted=True``)
    - bare ``{{expr}}`` or ``{%…%}`` → ``"__J_i__"`` (store full match, ``was_quoted=False``)
    - full ``{% if %}…{% endif %}`` block → ``"__J_i__"`` (``was_quoted=False``)
    """
    tokens = []

    def replacer(m):
        idx = len(tokens)
        if m.group(1) is not None:
            # Already-quoted: store inner expression only; restore will re-add quotes
            tokens.append((m.group(1), True))
        else:
            tokens.append((m.group(0), False))
        return f'"__J_{idx}__"'

    return _JINJA_RE.sub(replacer, text), tokens


def _jinja_restore(json_text: str, tokens: list) -> str:
    """
    Restore Jinja2 tokens in serialised JSON text from their placeholders.

    - For ``was_quoted=True`` tokens the placeholder ``"__J_i__"`` is replaced
      with ``"originalExpr"`` (surrounding quotes preserved).
    - For ``was_quoted=False`` tokens the placeholder string (with its
      surrounding quotes) is replaced verbatim with the original Jinja2 source.
    """
    for idx, (original, was_quoted) in enumerate(tokens):
        placeholder_json = f'"__J_{idx}__"'
        if was_quoted:
            # Was "{{expr}}" — restore with surrounding quotes
            json_text = json_text.replace(placeholder_json, f'"{original}"')
        else:
            # Was bare {{expr}} or {%…%} — replace the entire quoted placeholder
            json_text = json_text.replace(placeholder_json, original)
    return _unquote_raw(json_text)


def _parse_jinja_fragment(text: str, wrap_array: bool = False):
    """
    Parse a text that may contain Jinja2 tokens as JSON.

    If *wrap_array* is True, the text is wrapped in ``[…]`` before parsing
    (use for ``benchmark.collect()`` fragment files that are not valid JSON
    by themselves).

    Returns ``(parsed_value, tokens)`` or raises ``ValueError`` if the text
    cannot be parsed even after substitution.
    """
    modified, tokens = _jinja_substitute(text)
    to_parse = f"[{modified}]" if wrap_array else modified
    try:
        parsed = json.loads(to_parse)
        return parsed, tokens
    except json.JSONDecodeError as exc:
        raise ValueError(f"Cannot parse as JSON after Jinja2 substitution: {exc}") from exc


def _serialise_jinja_fragment(data, tokens: list, wrap_array: bool = False) -> str:
    """
    Serialise *data* back to JSON and restore the Jinja2 tokens.

    If *wrap_array* was True, the list wrapper is stripped.
    """
    text = json.dumps(data, indent=2)
    if wrap_array:
        # Strip the surrounding [ … ] added by wrap_array
        text = text.strip()
        if text.startswith("[") and text.endswith("]"):
            text = text[1:-1].strip()
    return _jinja_restore(text, tokens)


def _load_workload_json(workload_path: str) -> dict:
    """
    Load workload.json, rendering Jinja2 templates if necessary.

    OSB workload files often start with ``{% import "benchmark.helpers" ... %}``
    which is invalid JSON.  We try plain JSON first; if that fails with a
    JSONDecodeError we fall back to rendering the template (with empty vars).
    """
    with open(workload_path, encoding="utf-8") as f:
        raw = f.read()

    # Fast path: pure JSON (no template directives)
    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        pass

    # Template path: render Jinja2 then parse JSON
    try:
        from solrorbit.workload.loader import render_template_from_file
        rendered = render_template_from_file(workload_path, template_vars={})
        return json.loads(rendered)
    except Exception as exc:
        raise ValueError(
            f"Cannot parse workload file '{workload_path}' as JSON or Jinja2 template: {exc}"
        ) from exc

# Sentinel filename written to the output directory after successful conversion
CONVERTED_MARKER = "CONVERTED.md"

# Operation type mapping (same as migrate_workload.py _OP_MAP)
_OP_MAP = {
    "bulk": "bulk-index",
    "index": "bulk-index",
    "search": "search",
    "force-merge": "optimize",
    "refresh": "commit",
    "create-index": "create-collection",
    "delete-index": "delete-collection",
    "raw-request": "raw-request",
    "sleep": "sleep",
}

# Operation types solr-orbit has no runner for and no Solr counterpart to write one against
_NO_RUNNER_OPS = {"produce-stream-message"}

# The snapshot operations: Solr backs a collection up to a backup repository that is declared in the node's own configuration
# (solr.xml, with the paths it may use), so a benchmark cannot create one, and searchable snapshots have no counterpart at all
_SNAPSHOT_OPS = {"wait-for-snapshot-create", "restore-snapshot", "create-snapshot", "delete-snapshot",
                 "delete-snapshot-repository", "create-snapshot-repository"}
_SNAPSHOT_REASON = ("snapshots need a repository that Solr declares in the node's configuration (a backup repository), "
                    "which a benchmark cannot set up; searchable snapshots have no Solr counterpart")

_AUTO_DATE_HISTOGRAM_REASON = ("auto_date_histogram picks its bucket interval from the matched data while the aggregation runs; Solr has no such "
                               "aggregation and a range facet takes the interval in the request, so a port would time a fixed-gap range "
                               "facet, not the operation")

# put-settings: the workloads use it for search.default_search_timeout, a cluster-wide default timeout for every search
_OP_REASONS = {
    "put-settings": ("it sets a cluster setting, in the workloads search.default_search_timeout (-1, none, unless the user gives one); "
                     "Solr has no cluster-wide default, only a timeAllowed default per collection through the request handler's "
                     "defaults, which can be set only once the collection exists"),
}

# Operations that have no meaningful Solr equivalent (skipped with a note)
_UNSUPPORTED_OPS = {
    "wait-for-recovery",
    "wait-for-snapshot-create",
    "restore-snapshot",
    "create-snapshot",
    "delete-snapshot",
    "delete-snapshot-repository",
    "create-snapshot-repository",
    "put-settings",
    "create-transform",
    "start-transform",
    "delete-transform",
    "create-data-stream",
    "delete-data-stream",
    "create-index-template",
    "delete-index-template",
    "shrink-index",
    "put-pipeline",
    "delete-pipeline",
    "create-search-pipeline",
    "wait-for-transform",
    "reindex",
    "register-ml-model",
    "register-remote-ml-model",
    "delete-ml-model",
    "create-ml-connector",
    "delete-ml-connector",
    "delete-knn-model",
    "warmup-knn-indices",
}

# Solr calls an aggregation a facet: an operation named with the separate token `agg` is renamed
# Operations whose upstream names say index or node statistics: Solr has collections, and the Metrics API they read answers in
# Prometheus text, not the statistics JSON. Renamed with their ``<name>_*`` parameters, like the operations named after agg.
_METRICS_OPERATIONS = {"index-stats": "collection-metrics", "node-stats": "node-metrics"}

_AGG_TOKEN = re.compile(r"(?<![A-Za-z0-9])agg(?![A-Za-z0-9])")

# Words of an upstream operation name that name an OpenSearch feature, and what Solr calls the same thing:
# a scroll is paging with a cursor, a date histogram is a range facet over dates, and a function_score is a
# function query. Renamed like the operations named after agg, with their ``<name>_*`` parameters.
_SOLR_TERMS = (
    (re.compile(r"(?<![A-Za-z0-9])scroll(?![A-Za-z0-9])"), "cursor_pagination"),
    (re.compile(r"(?<![A-Za-z0-9])date_histogram(?![A-Za-z0-9])"), "date_range"),
    (re.compile(r"(?<![A-Za-z0-9])function_score(?![A-Za-z0-9])"), "function_query"),
)
_renamed_operations = {}

# Operations left out of the output, by name (after renaming), with the reason; filled as operations are converted
_excluded_operations = {}

# Solr field types of the converted schemas, by (collection, field name); filled when the config sets are generated
_field_types = {}

# Test procedures that exist only for something Solr cannot do, by (the workload's collection, procedure name)
_EXCLUDED_PROCEDURES = {
    ("nyc_taxis", "searchable-snapshot"):
        "it benchmarks searchable snapshots, which mount a snapshot as a remote index; Solr has no counterpart",
    ("geonames", "polling-ingest-index-only"):
        "it measures OpenSearch pulling documents from a Kafka topic into an index (ingestion_source); Solr has no such ingestion, "
        "its Kafka consumer is the CrossDC manager, a separate process that replays mirrored Solr requests",
    ("geonames", "append-fast-with-conflicts"):
        "its settings are OpenSearch index settings that Solr does not read (six shards, a 30 s refresh interval, a translog size) and "
        "the setup it runs appends only, since upstream's index-append has no conflict parameters, so it would measure what "
        "append-no-conflicts-index-only measures under a name that promises more",
}


# Setup steps written the way solr-orbit-workloads writes them: the collection by name, its config set,
# and shard and replica counts a run can override (num_shards, replication_factor). Filled per workload.
_setup = {"collection": None, "shards": 1, "replicas": 1}
_RAW = "__RAW__"


def _raw(expr: str) -> str:
    """A JSON string that _serialise_jinja_fragment writes back unquoted, as a Jinja2 expression."""
    return f"{_RAW}{expr}{_RAW}"


def _unquote_raw(text: str) -> str:
    return re.sub(rf'"{_RAW}(.*?){_RAW}"', r"\1", text)


def _index_default(text: str, setting: str):
    """The default an OpenSearch index body states for number_of_shards / number_of_replicas, or None."""
    m = re.search(rf'"(?:index\.)?{setting}"\s*:\s*(?:\{{\{{\s*{setting}\s*\|\s*default\((\d+)\)\s*\}}\}}|(\d+))', text)
    return int(m.group(1) or m.group(2)) if m else None


def _setup_operation(op_type: str):
    """The setup step solr-orbit-workloads writes for delete-index, create-index or a bare refresh; None without one collection."""
    c = _setup["collection"]
    if not c:
        return None
    if op_type == "delete-index":
        return {"operation-type": "delete-collection", "collection": c, "delete-configset": True, "ignore-missing": True}
    if op_type == "create-index":
        return {"operation-type": "create-collection", "collection": c, "configset-path": f"configsets/{c}",
                "num-shards": _raw("{{ num_shards | default(%d) }}" % _setup["shards"]),
                "replication-factor": _raw("{{ replication_factor | default(%d) }}" % (_setup["replicas"] + 1))}
    if op_type == "refresh":
        return {"operation-type": "commit", "collection": c}
    return None


def _commit_task_name(name):
    """Upstream names the task that follows a bulk load or a force merge refresh-after-*; the step is a Solr commit."""
    return "commit-" + name[len("refresh-"):] if isinstance(name, str) and name.startswith("refresh-after-") else name


def _is_refresh(op) -> bool:
    """An upstream refresh step, written as a bare operation name or as an object with the operation type."""
    return op == "refresh" or (isinstance(op, dict) and op.get("operation-type") == "refresh")


def _setup_text(text: str) -> str:
    """Text form of _setup_in_place, for a fragment Jinja2 keeps from being parsed: a bare refresh or delete-index."""
    for name in ("refresh", "delete-index"):
        setup = _setup_operation(name)
        if setup:
            text = re.sub(rf'"operation"(\s*):(\s*)"{name}"',
                          lambda m, setup=setup: '"operation"' + m.group(1) + ":" + m.group(2) + json.dumps(setup), text)
    # the task named after a refresh, when the operation that follows its name is a refresh (or already a commit)
    text = re.sub(r'("name"\s*:\s*)"refresh-(after-[^"]*)"(\s*,\s*"operation"\s*:\s*(?:"(?:refresh|commit)"|\{[^{}]*?"operation-type"\s*:\s*"(?:refresh|commit)"))',
                  r'\1"commit-\2"\3', text)
    text = re.sub(r'("operation"\s*:\s*)"refresh"', r'\1"commit"', text)
    return re.sub(r'("operation-type"\s*:\s*)"refresh"', r'\1"commit"', text)


# Lucene expressions (OpenSearch's lang "expression") registered as Solr functions, collected per workload:
# name -> (expression with $1..$n, arguments), and the geo fields whose lat/lon the expressions read
_expressions = {}
_expression_geo_fields = []
# JavascriptCompiler's default functions (lucene-expressions 10.4.0, as shipped with Solr 10.1.0)
_LUCENE_EXPRESSION_FUNCTIONS = {
    "abs", "acos", "acosh", "asin", "asinh", "atan", "atan2", "atanh", "ceil", "cos", "cosh", "exp", "floor", "haversin",
    "haversinMeters", "ln", "log10", "logn", "max", "min", "pow", "sin", "sinh", "sqrt", "tan", "tanh",
}
_DOC_REF = re.compile(r"""doc\[\s*(['"])([^'"]+)\1\s*\](?:\.(lat|lon|value))?""")


def _arg(args: list, arg: str) -> str:
    """The positional variable ($1, $2, ...) of *arg*, appending it on its first use."""
    if arg not in args:
        args.append(arg)
    return "$%d" % (args.index(arg) + 1)


# Painless's java.lang.Math calls that are a default function of Lucene expressions, and the name they have there
_PAINLESS_MATH = {"abs": "abs", "log": "ln", "log10": "log10", "exp": "exp", "sqrt": "sqrt", "pow": "pow", "max": "max",
                  "min": "min", "floor": "floor", "ceil": "ceil", "sin": "sin", "cos": "cos", "tan": "tan", "atan": "atan"}
# Distance units OpenSearch accepts in decayGeoGauss, in meters
_DISTANCE_METERS = {"m": 1.0, "km": 1000.0, "mi": 1609.344, "yd": 0.9144, "ft": 0.3048, "nmi": 1852.0}


def _meters(text):
    """``500km`` or ``2000`` (meters) as a number of meters."""
    found = re.fullmatch(r"\s*([0-9]*\.?[0-9]+)\s*([a-z]*)\s*", str(text))
    if not found or (found.group(2) or "m") not in _DISTANCE_METERS:
        raise ValueError("the distance %r is not one this conversion reads" % (text,))
    return float(found.group(1)) * _DISTANCE_METERS[found.group(2) or "m"]


def _painless_to_expression(source: str, params: dict = None):
    """
    A Painless score script as the Lucene expression that computes the same number, or None when it uses anything
    beyond numbers, arithmetic, ``Math`` functions Lucene expressions also have, ``doc`` values and ``_score``.

    Both compile to bytecode that is run for every matching document over its doc values; the expression is
    registered once in the config set where Painless takes the source with every request. Casts and a list's
    ``get(0)`` are dropped (the field is single-valued, and a long that fits an int reads the same), and
    ``decayGeoGauss`` is written out: ``exp(0.5 * d^2 / scaling)`` with ``scaling = 0.5 * scale^2 / ln(decay)`` and
    ``d`` the distance in meters beyond the offset.
    """
    params = params or {}
    # An int or long cast truncates, and Painless divides two integers as integers; the expression computes in doubles. A cast is
    # carried over only in front of a document value of an integer type, which is already a number of that kind, and a division
    # or remainder only where a floating literal or a (double) cast next to the division makes Painless compute in floating point.
    cast = r"\(\s*(?:int|long)\s*\)\s*"
    field_ref = r"doc(?:\.(\w+)|\['([^']+)'\])"
    carried = re.compile(rf"{cast}{field_ref}(?:\.value)?"                                            # (int)doc.f
                         rf"|{cast}\(\s*{field_ref}(?:\.value)?\s*\)"                                # (int)(doc.f)
                         rf"|{cast}\(\s*\(\s*List\s*\)\s*{field_ref}\s*\)\s*\.get\(\s*0\s*\)")  # (int)((List)doc.f).get(0)
    for found in carried.finditer(source):
        field = normalize_field_name(next(g for g in found.groups() if g))
        if _field_types.get((_setup["collection"], field)) not in ("plong", "pint"):
            return None
    if re.search(r"\(\s*(?:int|long)\s*\)", carried.sub("", source)):
        return None
    without_score = re.sub(r"\s*/\s*_score\b", "", source)
    if "%" in without_score:
        return None
    floating = r"(?:\d+\.\d*|\.\d+)"
    for division in re.finditer("/", without_score):
        left, right = without_score[:division.start()], without_score[division.end():]
        if not (re.search(rf"{floating}\s*$", left) or re.match(rf"\s*{floating}", right)
                or re.search(r"\(\s*(?:double|float)\s*\)\s*\(?[\w.\[\]'\s]*\)?\s*$", left)
                or re.match(r"\s*\(\s*(?:double|float)\s*\)", right)):
            return None
    text = re.sub(r"\(\s*(?:int|long|double|float|List)\s*\)", "", source)
    text = re.sub(r"\.get\(\s*0\s*\)", "", text)
    text = re.sub(r"\bdoc\.([A-Za-z_][A-Za-z_0-9]*)", r"doc['\1']", text)
    gauss = re.search(r"decayGeoGauss\(\s*params\.(\w+)\s*,\s*params\.(\w+)\s*,\s*params\.(\w+)\s*,\s*params\.(\w+)\s*,"
                      r"\s*doc\[\s*'([^']+)'\s*\](?:\.value)?\s*\)", text)
    if gauss:
        origin, scale, offset, decay, field = gauss.groups()
        try:
            lat, lon = (float(v) for v in str(params[origin]).split(","))
            scale_m, offset_m, decay_v = _meters(params[scale]), _meters(params[offset]), float(params[decay])
        except (KeyError, ValueError):
            return None
        if scale_m <= 0 or not 0 < decay_v < 1:
            return None
        distance = "max(0, haversinMeters(%r, %r, doc['%s'].lat, doc['%s'].lon) - %r)" % (lat, lon, field, field, offset_m)
        text = text[:gauss.start()] + "exp(pow(%s, 2) * ln(%r) / %r)" % (distance, decay_v, scale_m ** 2) + text[gauss.end():]
    text = re.sub(r"\bMath\.([A-Za-z0-9]+)\(", lambda m: _PAINLESS_MATH[m.group(1)] + "(" if m.group(1) in _PAINLESS_MATH else m.group(0), text)
    if re.search(r"\b(?:Math|params|def|return|for|while|if|new)\b|[;{}\"\[]\s*[A-Za-z]", re.sub(r"doc\['[^']*'\]", "doc", text)):
        return None
    return text


def _lucene_expression(source: str, score_arg: str = None):
    """(expression with positional $1..$n, the Solr arguments, the geo fields used), or None when it cannot be carried over.

    ``doc['f']`` / ``doc['f'].value`` is the numeric field f; ``doc['g'].lat`` / ``.lon`` is read from the numeric
    fields ``g_lat`` / ``g_lon``, which the converted config set derives from g at indexing time; the
    arguments follow their first appearance, after the score argument when there is one. A ``_score`` factor is
    dropped: the operation runs over match_all, where every score is 1, and inside a Solr function query the score is 0.
    """
    args, geo = [], []
    if score_arg:
        # the inner query's score of each document, passed in as an argument of its own
        text = re.sub(r"\b_score\b", lambda m: _arg(args, score_arg), source)
    else:
        text = re.sub(r"\s*[*/]\s*_score\b|\b_score\s*\*\s*", "", source)

    def ref(m):
        field, part = normalize_field_name(m.group(2)), m.group(3)
        arg = f"{field}_{part}" if part in ("lat", "lon") else field
        if part in ("lat", "lon") and field not in geo:
            geo.append(field)
        return _arg(args, arg)

    text = _DOC_REF.sub(ref, text)
    # what is left may only be numbers, operators and calls of the default functions
    names = re.findall(r"(?<![A-Za-z_0-9.$])([A-Za-z_][A-Za-z_0-9.]*)(\s*\()?", text)
    if not args or any(not call or name not in _LUCENE_EXPRESSION_FUNCTIONS for name, call in names):
        return None
    # a method called on a value ($1.get(1), $1.size()) and a Java literal suffix (10L, 1.5f) are not expression syntax
    if re.search(r"\$\d+\s*\.\s*[A-Za-z]|\b\d+(?:\.\d+)?[lLfFdD]\b", text):
        return None
    return text, args, geo


# How function_score combines the inner query's score q with the function's value f
_BOOST_MODES = {"multiply": "product({q},{f})", "replace": "{f}", "sum": "sum({q},{f})",
                "avg": "div(sum({q},{f}),2)", "max": "max({q},{f})", "min": "min({q},{f})"}


def _expression_query(op_name: str, query):
    """
    The Solr body parts for a function_score whose one function is a script_score in lang "expression", or None.

    Over match_all every score is 1, so the function alone is the query. Over any other query the inner query is
    passed as ``qq``: it selects the documents (``{!query v=$qq}`` as a filter), its score of each document reaches the
    expression as an argument (``query($qq)`` in place of ``_score``), and ``boost_mode`` combines that score with the
    function's value as OpenSearch does.
    """
    fs = query.get("function_score") if isinstance(query, dict) and set(query) == {"function_score"} else None
    ss = query.get("script_score") if isinstance(query, dict) and set(query) == {"script_score"} else None
    if isinstance(ss, dict) and set(ss) == {"query", "script"}:
        # the script_score query: the script's value is the score, which is boost_mode replace
        fs = {"query": ss["query"], "functions": [{"script_score": {"script": ss["script"]}}], "boost_mode": "replace"}
    if not isinstance(fs, dict) or set(fs) - {"query", "functions", "boost_mode"}:
        return None
    inner = fs.get("query", {"match_all": {}})
    functions = fs.get("functions")
    boost = _BOOST_MODES.get(fs.get("boost_mode", "multiply"))
    if not isinstance(inner, dict) or not isinstance(functions, list) or len(functions) != 1 or boost is None:
        return None
    script = (functions[0].get("script_score") or {}).get("script") if set(functions[0]) == {"script_score"} else None
    if not isinstance(script, dict) or set(script) - {"source", "lang", "params"}:
        return None
    if script.get("lang", "painless") == "painless":
        source = _painless_to_expression(script.get("source", ""), script.get("params"))
        if source is None:
            return None
        script = {"source": source}
    elif script.get("lang") != "expression" or "params" in script:
        return None
    over_all = set(inner) == {"match_all"}
    parts = {}
    if not over_all:
        inner_solr = translate_to_solr_json_dsl({"query": inner}, strict=True)  # raises for a clause that would be dropped
        if inner_solr.get("query", "*:*") == "*:*":
            return None
        parts["filter"] = ["{!query v=$qq}"] + inner_solr.get("filter", [])
        parts["params"] = {"qq": inner_solr["query"]}
    translated = _lucene_expression(script.get("source", ""), None if over_all else "query($qq)")
    if not translated or not _setup["collection"]:
        return None
    expression, args, geo = translated
    base = "custom_func_" + re.sub(r"[^A-Za-z0-9_]", "_", op_name)
    name, n = base, 1
    while name in _expressions and _expressions[name] != (expression, args):
        # a-b and a_b are two operations with one spelling: the second must not overwrite the first
        n += 1
        name = f"{base}_{n}"
    _expressions[name] = (expression, args)
    for g in geo:
        if g not in _expression_geo_fields:
            _expression_geo_fields.append(g)
    call = "%s(%s)" % (name, ",".join(args))
    # over match_all the score of every document is 1; multiply and replace leave the function alone, the other modes add it in
    parts["query"] = "{!func}" + (call if over_all and fs.get("boost_mode", "multiply") in ("multiply", "replace")
                                  else boost.format(q="1" if over_all else "query($qq)", f=call))
    return parts


def _add_expressions_to_configset(output_dir: str):
    """Register the collected expressions in the collection's solrconfig.xml, with the lat/lon fields they read."""
    if not _expressions or not _setup["collection"]:
        return
    conf = os.path.join(output_dir, "configsets", _setup["collection"])
    solrconfig, schema = os.path.join(conf, "solrconfig.xml"), os.path.join(conf, "schema.xml")
    if not (os.path.isfile(solrconfig) and os.path.isfile(schema)):
        return
    added = ""

    def xml(name):  # a field name goes into text and into attributes
        return escape(name, {'"': "&quot;"})

    if _expression_geo_fields:
        processors = []
        for g in _expression_geo_fields:
            for part in ("lat", "lon"):
                processors.append(f'    <processor class="solr.CloneFieldUpdateProcessorFactory"><str name="source">{xml(g)}</str>'
                                  f'<str name="dest">{xml(g)}_{part}</str></processor>')
        for g in _expression_geo_fields:
            processors.append(f'    <processor class="solr.RegexReplaceProcessorFactory"><str name="fieldName">{xml(g)}_lat</str>'
                              '<str name="pattern">,.*$</str><str name="replacement"></str></processor>')
            processors.append(f'    <processor class="solr.RegexReplaceProcessorFactory"><str name="fieldName">{xml(g)}_lon</str>'
                              '<str name="pattern">^[^,]*,</str><str name="replacement"></str></processor>')
        processors.append('    <processor class="solr.ParseDoubleFieldUpdateProcessorFactory">'
                          + "".join(f'<str name="fieldName">{xml(g)}_{p}</str>' for g in _expression_geo_fields for p in ("lat", "lon"))
                          + "</processor>")
        processors += ['    <processor class="solr.LogUpdateProcessorFactory" />',
                       '    <processor class="solr.DistributedUpdateProcessorFactory" />',
                       '    <processor class="solr.RunUpdateProcessorFactory" />']
        added += ("  <!-- lat and lon of the geo fields the expression functions read, derived when a document is indexed -->\n"
                  '  <updateRequestProcessorChain name="geo-split" default="true">\n' + "\n".join(processors)
                  + "\n  </updateRequestProcessorChain>\n")
    for name, (expression, _args) in _expressions.items():
        added += (f'  <valueSourceParser name="{name}" class="solr.ExpressionValueSourceParser">\n'
                  f'    <str name="expression">{escape(expression)}</str>\n  </valueSourceParser>\n')
    with open(solrconfig, encoding="utf-8") as f:
        text = f.read()
    with open(solrconfig, "w", encoding="utf-8") as f:
        f.write(text.replace("</config>", added + "</config>", 1))
    if _expression_geo_fields:
        fields = "".join(f'  <field name="{xml(g)}_{p}" type="pdouble" indexed="false" stored="false" docValues="true" />\n'
                         for g in _expression_geo_fields for p in ("lat", "lon"))
        with open(schema, encoding="utf-8") as f:
            text = f.read()
        with open(schema, "w", encoding="utf-8") as f:
            f.write(text.replace("\n  <!-- Unique Key -->", "\n" + fields + "\n  <!-- Unique Key -->", 1))


def _setup_in_place(node):
    """Replace setup steps written as a bare operation name ("operation": "refresh") inside a parsed fragment."""
    if isinstance(node, list):
        for item in node:
            _setup_in_place(item)
    elif isinstance(node, dict):
        op = node.get("operation")
        was_refresh = _is_refresh(op)
        if isinstance(op, str):
            replacement = _setup_operation(op)
            if replacement:
                node["operation"] = replacement
            elif op == "refresh":
                node["operation"] = "commit"
        elif was_refresh:
            op["operation-type"] = "commit"
        if was_refresh:
            # the step names its target as a collection, whether the index sits on the task or on the operation
            for holder in (node, op if isinstance(op, dict) else {}):
                if "index" in holder and "collection" not in holder:
                    holder["collection"] = holder.pop("index")
        if was_refresh and "name" in node:
            node["name"] = _commit_task_name(node["name"])
        for value in node.values():
            if isinstance(value, (list, dict)):
                _setup_in_place(value)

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


def detect_workload_format_from_file(workload_dir: str) -> bool:
    """
    Read ``workload.json`` from ``workload_dir`` and detect if it is OpenSearch format.

    Args:
        workload_dir: Path to the workload directory containing ``workload.json``

    Returns:
        True if the workload is OpenSearch format (needs conversion), False if Solr format.

    Raises:
        FileNotFoundError: If workload.json is not found in workload_dir
        ValueError: If workload.json is not valid JSON
    """
    workload_path = os.path.join(workload_dir, "workload.json")
    if not os.path.isfile(workload_path):
        # Check for .json extension variants
        for name in ("workload.json", "workload.yaml"):
            candidate = os.path.join(workload_dir, name)
            if os.path.isfile(candidate):
                workload_path = candidate
                break
        else:
            raise FileNotFoundError(f"No workload.json found in: {workload_dir}")

    workload_dict = _load_workload_json(workload_path)
    return is_opensearch_workload(workload_dict)


def is_already_converted(output_dir: str) -> bool:
    """
    Check if the output directory already contains a converted workload.

    Args:
        output_dir: Path to the candidate output directory

    Returns:
        True if ``CONVERTED.md`` exists in ``output_dir`` (already converted)
    """
    return os.path.isfile(os.path.join(output_dir, CONVERTED_MARKER))


def convert_opensearch_workload(source_dir: str, output_dir: str) -> dict:
    """
    Convert an OpenSearch Benchmark workload to a Solr-native workload.

    Steps performed:
      1. Read ``workload.json`` from ``source_dir``
      2. Convert ``indices`` → ``collections`` and generate configsets from mappings
      3. Rename operation types, translate search bodies to Solr JSON Query DSL
      4. Preserve ``corpora`` unchanged (dataset files are format-agnostic)
      5. Write converted ``workload.json`` to ``output_dir``
      6. Write ``CONVERTED.md`` marker with conversion summary
      7. Copy any non-JSON workload files (Python param sources, etc.)

    Args:
        source_dir: Path to the source OpenSearch workload directory
        output_dir: Path where the Solr workload will be written (created if absent)

    Returns:
        Dict with:
          - ``output_dir``: absolute path to the converted workload
          - ``issues``: list of warning strings about approximations or limitations
          - ``skipped``: list of operation names that were removed (unsupported ops)
    """
    _renamed_operations.clear()
    _renamed_operations.update(_METRICS_OPERATIONS)
    _excluded_operations.clear()
    _field_types.clear()
    _setup.update(collection=None, shards=1, replicas=1)
    _expressions.clear()
    _expression_geo_fields.clear()
    issues = []
    skipped = []

    workload_path = os.path.join(source_dir, "workload.json")
    if not os.path.isfile(workload_path):
        raise FileNotFoundError(f"workload.json not found in: {source_dir}")

    # Ensure output directory exists
    os.makedirs(output_dir, exist_ok=True)

    # --- Analyse the workload (renders Jinja2 to get the full structure) ---
    rendered_workload = _load_workload_json(workload_path)

    indices = rendered_workload.get("indices", [])
    if len(indices) == 1 and indices[0].get("name"):
        _setup["collection"] = indices[0]["name"]
        body_file = indices[0].get("body")
        body_path = os.path.join(source_dir, body_file) if body_file else None
        if body_path and os.path.isfile(body_path):
            with open(body_path, encoding="utf-8") as f:
                body_text = f.read()
            replicas = _index_default(body_text, "number_of_replicas")
            if replicas is not None:
                _setup["replicas"] = replicas
            # One shard, as solr-orbit-workloads creates its collections, whatever the OpenSearch default is
            shards = _index_default(body_text, "number_of_shards")
            if shards is not None and shards != _setup["shards"]:
                issues.append(f"create-collection: num_shards defaults to {_setup['shards']}, as in solr-orbit-workloads; "
                              f"the OpenSearch Benchmark workload defaults number_of_shards to {shards}")

    # --- Generate configsets from index mappings ---
    _generate_configsets_from_indices(rendered_workload, source_dir, output_dir, issues)

    # --- Write converted workload.json (template-preserving) ---
    _write_converted_workload_json(workload_path, rendered_workload, output_dir, issues, skipped)

    # --- Process operations / test_procedures fragment files referenced via benchmark.collect() ---
    _process_collected_files(source_dir, output_dir, issues, skipped)

    # --- Convert challenges / test procedures (inline, if present) ---
    for key in ("challenges", "test_procedures"):
        if isinstance(rendered_workload.get(key), list):
            _convert_procedures(rendered_workload[key], rendered_workload, source_dir, output_dir, issues, skipped)

    # --- Copy auxiliary files (Python param sources, templates, etc.) ---
    # Skip index body files (e.g. index.json) — replaced by generated configsets
    index_body_files = {
        index.get("body")
        for index in rendered_workload.get("indices", [])
        if index.get("body")
    }
    _copy_auxiliary_files(source_dir, output_dir, skip_files=index_body_files)

    # --- Follow external benchmark.collect() refs and make the workload self-contained ---
    _process_external_collected_files(source_dir, output_dir, issues, skipped)
    _rename_operation_references(output_dir, _renamed_operations)
    _drop_inert_keys(output_dir)
    _name_solr_in_descriptions(output_dir)
    _remove_excluded_tasks(output_dir, _setup["collection"] or os.path.basename(os.path.abspath(source_dir)), issues)
    _drop_snapshot_branch(output_dir, issues)
    _remove_empty_operation_files(output_dir)

    # --- Register the expression functions the operations call ---
    _add_expressions_to_configset(output_dir)

    # --- Write CONVERTED.md marker ---
    todos = _workload_py_todos(output_dir, skipped)
    _write_converted_marker(output_dir, source_dir, skipped, issues, todos)

    logger.info(
        "Workload conversion complete: %s → %s (%d ops, %d skipped, %d issues)",
        source_dir, output_dir, 0, len(skipped), len(issues),
    )

    return {
        "output_dir": os.path.abspath(output_dir),
        "issues": issues,
        "skipped": skipped,
    }


# ---------------------------------------------------------------------------
# Internal helpers
# ---------------------------------------------------------------------------

def _generate_configsets_from_indices(rendered_workload: dict, source_dir: str, output_dir: str, issues: list):
    """Generate Solr configsets from the rendered workload's indices section."""
    for index in rendered_workload.get("indices", []):
        collection_name = index.get("name", "unknown")
        index_body_path = index.get("body")
        if not index_body_path:
            continue
        body_abs = os.path.join(source_dir, index_body_path)
        if not os.path.isfile(body_abs):
            continue
        try:
            index_body = _load_workload_json(body_abs)
            mappings = index_body.get("mappings", {})
            properties = mappings.get("properties", {})
            if properties:
                _generate_configset(collection_name, properties, output_dir)
        except Exception as exc:
            issues.append(f"Could not generate schema for collection '{collection_name}': {exc}")


def _write_converted_workload_json(
    workload_path: str, rendered_workload: dict, output_dir: str, issues: list, skipped: list
):
    """
    Write the converted workload.json to *output_dir*, preserving Jinja2 template syntax.

    Strategy: read the raw file text and apply targeted text replacements rather than
    round-tripping through JSON serialisation (which would strip all Jinja2 directives).
    """
    with open(workload_path, encoding="utf-8") as f:
        raw_text = f.read()

    # 1. Rename "indices": → "collections":  (top-level key rename)
    #    Use word-boundary to avoid false matches like "field_indices"
    converted_text = re.sub(r'(?m)^(\s*)"indices"\s*:', r'\1"collections":', raw_text)

    # 2. Replace "body": "<index_file>" → "configset-path": "configsets/<name>" for each index.
    #    Index specs use "body" as a string file path; operation "body" fields are dicts/objects,
    #    so a string-value match is safe here.
    for index in rendered_workload.get("indices", []):
        name = index.get("name")
        body_file = index.get("body")
        if name and body_file:
            configset_path = f"configsets/{name}"
            converted_text = re.sub(
                rf'"body"\s*:\s*"{re.escape(body_file)}"',
                f'"configset-path": "{configset_path}"',
                converted_text,
            )

    # 3. If the workload inlines operations in "challenges" (not via benchmark.collect()),
    #    perform in-text operation-type renames and inline body translations.
    # For workloads using benchmark.collect(), operations are in separate files and
    # will be processed by _process_collected_files().
    uses_collect = "benchmark.collect" in raw_text
    if not uses_collect:
        converted_text = _apply_inline_conversions(converted_text, rendered_workload, issues, skipped)

    out_path = os.path.join(output_dir, "workload.json")
    with open(out_path, "w", encoding="utf-8") as f:
        f.write(converted_text)


def _apply_inline_conversions(text: str, rendered_workload: dict, issues: list, skipped: list) -> str:
    """
    Apply operation-type renames and search body translations to inline workload text.

    Used for workloads that embed operations directly in workload.json (no benchmark.collect()).
    """
    try:
        parsed, tokens = _parse_jinja_fragment(text)
        # parsed is the full workload dict with placeholder values

        # Rename indices → collections
        if "indices" in parsed:
            parsed["collections"] = parsed.pop("indices")

        # Convert operations (filter out those skipped by _convert_operation)
        parsed["operations"] = [
            op for op in parsed.get("operations", [])
            if not isinstance(op, dict) or _convert_operation(op, issues, skipped, "", "")
        ]

        # Convert the schedules of the procedures written in the workload
        for key in ("challenges", "test_procedures"):
            if isinstance(parsed.get(key), list):
                parsed[key] = _convert_procedures(parsed[key], parsed, "", "", issues, skipped)

        return _serialise_jinja_fragment(parsed, tokens)
    except Exception as exc:
        issues.append(f"Inline conversion failed, falling back to text-only: {exc}")
        return text


def _process_collected_files(source_dir: str, output_dir: str, issues: list, skipped: list):
    """
    Process JSON fragment files referenced via benchmark.collect() in workload.json.

    Scans ``operations/`` and ``test_procedures/`` sub-directories, parses each JSON
    fragment using Jinja2-placeholder substitution, applies operation conversions, and
    writes the result to the corresponding location in *output_dir*.
    """
    for subdir in ("operations", "test_procedures"):
        src_subdir = os.path.join(source_dir, subdir)
        if not os.path.isdir(src_subdir):
            continue
        dst_subdir = os.path.join(output_dir, subdir)
        os.makedirs(dst_subdir, exist_ok=True)

        for filename in os.listdir(src_subdir):
            if not filename.endswith(".json"):
                continue
            src_path = os.path.join(src_subdir, filename)
            dst_path = os.path.join(dst_subdir, filename)

            with open(src_path, encoding="utf-8") as f:
                raw = f.read()

            try:
                ops_list, tokens = _parse_jinja_fragment(raw, wrap_array=True)
            except ValueError as exc:
                issues.append(f"{subdir}/{filename}: cannot parse as JSON fragment ({exc}); copied verbatim")
                converted_ops = _convert_operations_text(raw, issues, skipped)
                merges_converted = _setup_text(converted_ops) if subdir == "test_procedures" else converted_ops
                if merges_converted == raw:
                    shutil.copy2(src_path, dst_path)
                else:
                    with open(dst_path, "w", encoding="utf-8") as f:
                        f.write(merges_converted)
                continue

            if subdir == "test_procedures":
                _setup_in_place(ops_list)
                ops_list = _convert_procedures(ops_list, {}, source_dir, output_dir, issues, skipped)

            # Convert each operation in the fragment; filter out skipped ones
            if subdir == "operations":
                ops_list = [
                    op for op in ops_list
                    if not isinstance(op, dict) or _convert_operation(op, issues, skipped, source_dir, output_dir)
                ]

            converted_text = _serialise_jinja_fragment(ops_list, tokens, wrap_array=True)

            with open(dst_path, "w", encoding="utf-8") as f:
                f.write(converted_text)


def _generate_configset(collection_name: str, properties: dict, output_dir: str) -> str:
    """
    Generate a Solr configset directory from OpenSearch field mappings.

    Returns:
        Absolute path to the generated configset directory
        (``<output_dir>/configsets/<collection_name>/``)
    """
    from .schema import translate_opensearch_mapping, generate_schema_xml

    configset_dir = os.path.join(output_dir, "configsets", collection_name)
    os.makedirs(configset_dir, exist_ok=True)

    field_defs, copy_fields = translate_opensearch_mapping(properties)
    _field_types.update({(collection_name, name): definition.get("type") for name, definition in field_defs.items()})
    schema_xml = generate_schema_xml(field_defs, copy_fields=copy_fields, unique_key="id")

    # Write schema.xml
    with open(os.path.join(configset_dir, "schema.xml"), "w", encoding="utf-8") as f:
        f.write(schema_xml)

    # Write minimal solrconfig.xml
    solrconfig_xml = _minimal_solrconfig()
    with open(os.path.join(configset_dir, "solrconfig.xml"), "w", encoding="utf-8") as f:
        f.write(solrconfig_xml)

    # Write required text analysis resource files
    for aux_file, content in [
        ("stopwords.txt", "# Auto-generated empty stopwords file\n"),
        ("synonyms.txt", "# Auto-generated empty synonyms file\n"),
    ]:
        with open(os.path.join(configset_dir, aux_file), "w", encoding="utf-8") as f:
            f.write(content)

    logger.info("Generated configset for collection '%s' at: %s", collection_name, configset_dir)
    return configset_dir


def _convert_task(task, workload, source_dir, output_dir, issues, skipped):
    """
    Convert a single schedule task in-place.

    Renames operation types, translates search bodies, and removes unsupported ops. Returns False when the operation the
    task runs is left out, and the task must go with it.
    """
    if not isinstance(task, dict):
        return True

    op = task.get("operation")
    if isinstance(op, str):
        # Operation reference by name — look it up in workload["operations"]
        op_name = op
        op_def = _find_operation(workload, op_name)
        if op_def:
            _convert_operation(op_def, issues, skipped, source_dir, output_dir)
        return True

    if isinstance(op, dict):
        return bool(_convert_operation(op, issues, skipped, source_dir, output_dir))
    return True


def _convert_schedule(tasks, workload, source_dir, output_dir, issues, skipped):
    """The tasks of a schedule with every inline operation converted: a task whose operation is left out goes, and so does a
    parallel task with nothing left in it."""
    kept = []
    for task in tasks:
        parallel = task.get("parallel") if isinstance(task, dict) else None
        if isinstance(parallel, dict) and isinstance(parallel.get("tasks"), list):
            before = len(parallel["tasks"])
            parallel["tasks"] = _convert_schedule(parallel["tasks"], workload, source_dir, output_dir, issues, skipped)
            if before and not parallel["tasks"]:
                issues.append("a parallel task is left out: every task in it was left out")
                continue
        elif not _convert_task(task, workload, source_dir, output_dir, issues, skipped):
            continue
        kept.append(task)
    return kept


def _convert_procedures(procedures, workload, source_dir, output_dir, issues, skipped):
    """The test procedures of a list with their schedules converted; one whose every task was left out is left out too."""
    kept = []
    for procedure in procedures:
        if isinstance(procedure, list):  # a file that is a list of procedures is wrapped once more by the fragment parser
            kept.append(_convert_procedures(procedure, workload, source_dir, output_dir, issues, skipped))
            continue
        schedule = procedure.get("schedule") if isinstance(procedure, dict) else None
        if isinstance(schedule, list):
            procedure["schedule"] = _convert_schedule(schedule, workload, source_dir, output_dir, issues, skipped)
            if schedule and not procedure["schedule"]:
                issues.append(f"procedure '{procedure.get('name', '?')}' is left out: every task of it was left out")
                continue
        kept.append(procedure)
    return kept


def _rename_operation_references(output_dir: str, renames: dict):
    """Rewrite references to renamed operations: schedules, `<name>_*` parameters, `workload.py` keys.

    Only the places that name an operation are rewritten, never a field, a term or a corpus that happens to spell the same:
    the value of an ``"operation"``, ``"name"`` or ``"operation-type"`` key, a name or a ``<name>_*`` parameter inside a Jinja2 tag, and a string
    literal of ``workload.py`` that is the name or starts with ``<name>_``. A parameter spells a hyphenated name with
    underscores, so both spellings are rewritten. Textual, because a test procedure whose Jinja2 cannot be parsed is copied as
    text; longest name first.
    """
    spellings = dict(renames)
    spellings.update({old.replace("-", "_"): new.replace("-", "_") for old, new in renames.items()})
    names = "|".join(re.escape(old) for old in sorted(spellings, key=len, reverse=True))
    value = re.compile(rf'("(?:operation|name|operation-type)"\s*:\s*")({names})(")')
    tag = re.compile(r"\{\{.*?\}\}|\{%.*?%\}", re.S)
    in_tag = re.compile(rf"(?<![A-Za-z0-9_'\".-])({names})(?=_[A-Za-z0-9_]*|(?![A-Za-z0-9_-]))")
    literal = re.compile(rf"""(["'])({names})((?:_[A-Za-z0-9_]*)?)\1""")
    for root, dirs, files in os.walk(output_dir):
        dirs[:] = [d for d in dirs if d not in {"__pycache__", "configsets"}]
        for entry in files:
            if entry.endswith((".json", ".py")):
                path = os.path.join(root, entry)
                with open(path, encoding="utf-8") as f:
                    text = f.read()
                if entry.endswith(".py"):
                    new_text = literal.sub(lambda m: m.group(1) + spellings[m.group(2)] + m.group(3) + m.group(1), text)
                else:
                    new_text = value.sub(lambda m: m.group(1) + spellings[m.group(2)] + m.group(3), text)
                    new_text = tag.sub(lambda m: in_tag.sub(lambda n: spellings[n.group(1)], m.group(0)), new_text)
                if new_text != text:
                    with open(path, "w", encoding="utf-8") as f:
                        f.write(new_text)


def _find_operation(workload, op_name):
    """Find an operation definition by name in workload["operations"]."""
    for op in workload.get("operations", []):
        if isinstance(op, dict) and op.get("name") == op_name:
            return op
    return None


_DESCRIPTION = re.compile(r'("description"\s*:\s*")((?:[^"\\]|\\.)*)(")')


def _name_solr_in_descriptions(output_dir: str):
    """Say Solr where a workload's or a procedure's description says OpenSearch (the wording is otherwise upstream's)."""
    for root, dirs, files in os.walk(output_dir):
        dirs[:] = [d for d in dirs if d not in {"__pycache__", "configsets"}]
        for entry in files:
            if entry.endswith(".json"):
                path = os.path.join(root, entry)
                with open(path, encoding="utf-8") as f:
                    text = f.read()
                new_text = _DESCRIPTION.sub(lambda m: m.group(1) + re.sub(r"\bOpenSearch\b", "Solr", m.group(2)) + m.group(3), text)
                if new_text != text:
                    with open(path, "w", encoding="utf-8") as f:
                        f.write(new_text)


_INERT_KEY = re.compile(r'"(?:#COMMENT|data-url)"\s*:\s*"(?:[^"\\]|\\.)*"\s*,\s*|,\s*"(?:#COMMENT|data-url)"\s*:\s*"(?:[^"\\]|\\.)*"')


def _drop_inert_keys(output_dir: str):
    """Remove the keys upstream writes that nothing in solr-orbit reads: ``"#COMMENT"`` in tasks and corpora, and ``"data-url"``
    at the top of a workload (the corpora carry their own ``base-url``)."""
    for root, dirs, files in os.walk(output_dir):
        dirs[:] = [d for d in dirs if d not in {"__pycache__", "configsets"}]
        for entry in files:
            if entry.endswith(".json"):
                path = os.path.join(root, entry)
                with open(path, encoding="utf-8") as f:
                    text = f.read()
                new_text = _INERT_KEY.sub("", text)
                if new_text != text:
                    with open(path, "w", encoding="utf-8") as f:
                        f.write(new_text)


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


def _convert_scroll(op: dict) -> None:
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

def _object_spans(text: str) -> dict:
    """Start -> end of every JSON object in *text*, skipping strings and Jinja2 tags ({{ }}, {% %}, {# #})."""
    spans, stack, i, n = {}, [], 0, len(text)
    while i < n:
        c = text[i]
        if c == '"':
            i += 1
            while i < n and text[i] != '"':
                i += 2 if text[i] == "\\" else 1
        elif c == "{" and i + 1 < n and text[i + 1] in "{%#":
            close = {"{": "}}", "%": "%}", "#": "#}"}[text[i + 1]]
            end = text.find(close, i + 2)
            i = n if end == -1 else end + 1
        elif c == "{":
            stack.append(i)
        elif c == "}" and stack:
            spans[stack.pop()] = i + 1
        i += 1
    return spans


def _cut_task_around(text: str, spans: dict, starts: list, position: int, end: int) -> str:
    """*text* without the task, the innermost object, that holds the operation at *position*, and without its comma."""
    task = max((s for s in starts if s < position and spans[s] > end), default=None)
    if task is None:
        return text
    tail = re.match(r"\s*,", text[spans[task]:])
    if tail:
        return text[:task] + text[spans[task] + tail.end():]
    head = re.search(r",\s*$", text[:task])
    cut = head.start() if head else task
    return text[:cut] + text[spans[task]:]


def _convert_operations_text(text: str, issues: list, skipped: list) -> str:
    """
    Convert every ``"operation": {...}`` object of a fragment Jinja2 keeps from being parsed as JSON.

    Each object is parsed on its own with its Jinja2 expressions held as placeholders and converted
    like an operation in an operations file; a task whose operation the converter does not support is
    removed with its comma. An object that still cannot be parsed (a Jinja2 block inside it) gets its
    operation type and parameter renamed in place.
    """
    spans = _object_spans(text)
    starts = sorted(spans)
    cut_any = False
    for m in reversed(list(re.finditer(r'"operation"\s*:\s*(?=\{(?![{%#]))', text))):
        start = m.end()
        end = spans.get(start)
        if end is None:
            continue
        obj = text[start:end]
        try:
            op, tokens = _parse_jinja_fragment(obj)
        except ValueError:
            op = None
        if isinstance(op, dict) and ("operation-type" in op or "type" in op):
            if not _convert_operation(op, issues, skipped, "", ""):
                text = _cut_task_around(text, spans, starts, m.start(), end)
                cut_any = True
                continue
            line_start = text.rfind("\n", 0, start) + 1
            indent = text[line_start:start]
            indent = indent[:len(indent) - len(indent.lstrip())]
            first_key = re.match(r"\{\s*\n([ \t]*)", obj)
            step = len(first_key.group(1)) - len(indent) if first_key else 4
            rendered = _jinja_restore(json.dumps(op, indent=max(step, 1)), tokens)
            text = text[:start] + rendered.replace("\n", "\n" + indent) + text[end:]
        elif op is None and re.search(r'"operation-type"\s*:\s*"(?:search|paginated-search|scroll-search)"', obj) \
                and re.search(r'"body"\s*:\s*\{', obj):
            # a search whose body holds Jinja2 control tags cannot be read, so it cannot be translated either
            issues.append("a search with Jinja2 control tags in its body is left out: the converter cannot translate it")
            skipped.append("a search with Jinja2 control tags in its body")
            text = _cut_task_around(text, spans, starts, m.start(), end)
            cut_any = True
        elif op is None:
            converted = re.sub(r'"max-num-segments"(\s*:)', r'"max-segments"\1', obj)
            for old_op, new_op in _OP_MAP.items():
                if old_op != new_op:
                    converted = re.sub(rf'("operation-type"\s*:\s*"){re.escape(old_op)}(")', rf"\1{new_op}\2", converted)
            text = text[:start] + converted + text[end:]
    # a task taken out of the end of a schedule leaves the comma that followed the one before it
    return _without_trailing_commas(text) if cut_any else text


def _is_opensearch_body(body):
    """A search body written in OpenSearch DSL: a dict whose `query`, if it has one, is an object.

    A body with no `query` at all (only `aggs`, or only `size`) is still OpenSearch DSL and must be
    translated; a `query` that is already a string is Solr's and is left alone.
    """
    return isinstance(body, dict) and (("query" not in body) or isinstance(body["query"], dict))


def _exclude(op, reason, skipped, label=None):
    """Leave an operation out of the output and remember why; a stub that measures something else is worse."""
    name = op.get("name")
    if name:
        # a task that names the operation is taken out by name; an inline one with no name goes with the task it sits in
        _excluded_operations[name] = reason
    skipped.append(label or name or op.get("operation-type") or "?")
    return False


_JINJA_IF_TAG = re.compile(r"\{%-?\s*(?P<tag>if|elif|else|endif)\b(?P<cond>[^%]*?)-?%\}")


def _without_snapshot_branch(text: str):
    """*text* without the ``use_snapshot`` branch of every ``{% if use_snapshot %}...{% else %}...{% endif %}`` in it, and the
    number of blocks removed. The tags are followed by their nesting, so an ``if`` inside the branch, or an ``endif`` of an
    unrelated block after it, is not mistaken for the end of the one that is cut. A block with an ``elif`` is left as it is."""
    removed = 0
    while True:
        opening = next((m for m in _JINJA_IF_TAG.finditer(text)
                        if m.group("tag") == "if" and re.fullmatch(r"\s*(not\s+)?use_snapshot\s*", m.group("cond"))), None)
        if opening is None:
            return text, removed
        negated = "not" in opening.group("cond")
        depth, else_tag, close = 0, None, None
        for tag in _JINJA_IF_TAG.finditer(text, opening.end()):
            if tag.group("tag") == "if":
                depth += 1
            elif tag.group("tag") == "endif":
                if depth == 0:
                    close = tag
                    break
                depth -= 1
            elif depth == 0:
                if tag.group("tag") == "elif":
                    return text, removed
                else_tag = tag
        if close is None:
            return text, removed
        yes = text[opening.end():else_tag.start() if else_tag else close.start()]
        no = text[else_tag.end():close.start()] if else_tag else ""
        text = text[:opening.start()] + (yes if negated else no).strip() + text[close.end():]
        removed += 1


def _drop_snapshot_branch(output_dir: str, issues: list):
    """Keep only the indexing path of a ``{% if use_snapshot %}`` setup (restoring the corpus from a snapshot is left out with
    the snapshot operations) and delete the part that restored it."""
    parts = os.path.join(output_dir, "common_operations")
    if not os.path.isdir(parts):
        return
    for entry in sorted(os.listdir(parts)):
        path = os.path.join(parts, entry)
        if not entry.endswith(".json") or not os.path.isfile(path):
            continue
        with open(path, encoding="utf-8") as f:
            text = f.read()
        new_text, _ = _without_snapshot_branch(text)
        if new_text != text:
            with open(path, "w", encoding="utf-8") as f:
                f.write(new_text)
            issues.append(f"{entry}: the use_snapshot branch is left out, the corpus is always indexed ({_SNAPSHOT_REASON})")
    restore = os.path.join(parts, "restore_snapshot.json")
    if os.path.isfile(restore):
        os.remove(restore)


def _remove_empty_operation_files(output_dir: str):
    """Delete an operations file that no operation was left in: collected with the others, it would put a comma before nothing."""
    folder = os.path.join(output_dir, "operations")
    if os.path.isdir(folder):
        for entry in os.listdir(folder):
            path = os.path.join(folder, entry)
            if entry.endswith(".json") and os.path.isfile(path):
                with open(path, encoding="utf-8") as f:
                    if not f.read().strip():
                        os.remove(path)


def _without_trailing_commas(text: str) -> str:
    """*text* without a comma that has only whitespace and Jinja2 control tags between it and the ``]`` or ``}`` that closes the list.

    Taking the last tasks out of a schedule whose first element is written as ``{{ benchmark.collect(...) }},`` leaves that comma
    before the closing bracket, and a workload with such a comma does not load. Strings are skipped."""
    out, pending, i, n = [], None, 0, len(text)
    while i < n:
        c = text[i]
        if c == '"':
            j = i + 1
            while j < n and text[j] != '"':
                j += 2 if text[j] == "\\" else 1
            out.append(text[i:j + 1])
            pending, i = None, j + 1
            continue
        if text.startswith(("{{", "{%", "{#"), i):
            closer = {"{{": "}}", "{%": "%}", "{#": "#}"}[text[i:i + 2]]
            j = text.find(closer, i + 2)
            j = n if j < 0 else j + 2
            out.append(text[i:j])
            if closer == "}}":  # an expression renders to content, so a comma before it is not a trailing one
                pending = None
            i = j
            continue
        if c == ",":
            pending = len(out)
        elif c in "]}" and pending is not None:
            out[pending] = ""
            pending = None
        elif not c.isspace():
            pending = None
        out.append(c)
        i += 1
    return "".join(out)


def _without_empty_schedules(text: str):
    """(*text* without a test procedure whose schedule is empty and a parallel task whose tasks are, what was taken out): taking
    the tasks out of one leaves a procedure that runs nothing, or a parallel that Solr Orbit may refuse."""
    taken = []
    while True:
        spans = _object_spans(text)
        hit = None
        for start in sorted(spans, reverse=True):
            end = spans[start]
            body = text[start:end]
            head = body[:body.find("{", 1)] if "{" in body[1:] else body
            empty_schedule = re.search(r'"schedule"\s*:\s*\[\s*\]', body) and '"name"' in head
            empty_parallel = re.fullmatch(r'\{\s*"parallel"\s*:\s*\{[^{}]*?"tasks"\s*:\s*\[\s*\][^{}]*\}\s*\}', body)
            if empty_schedule or empty_parallel:
                hit = (start, end, "procedure '%s'" % (re.search(r'"name"\s*:\s*"([^"]+)"', head).group(1)) if empty_schedule else
                       "a parallel task")
                break
        if hit is None:
            return text, taken
        start, end, what = hit
        after = re.match(r"\s*,", text[end:])
        if after:
            end += after.end()
        else:
            before = re.search(r",\s*$", text[:start])
            start = before.start() if before else start
        text = text[:start] + text[end:]
        taken.append(f"{what} with no task left")


def _remove_excluded_tasks(output_dir: str, workload_name: str, issues: list):
    """Take the schedule tasks that run a skipped operation, and the procedures that exist only for one, out of the
    test procedures. Textual, like the renaming: a procedure Jinja2 cannot parse is copied as text."""
    names = sorted(_excluded_operations, key=len, reverse=True)
    task = re.compile(r'"operation"\s*:\s*"(%s)"' % "|".join(re.escape(n) for n in names)) if names else None
    procedures = {name: why for (workload, name), why in _EXCLUDED_PROCEDURES.items() if workload == workload_name}
    if not task and not procedures:
        return
    for root, _dirs, files in os.walk(output_dir):
        # the procedures live in test_procedures/, or inline in the workload's own folder
        if os.path.basename(root) not in ("test_procedures", os.path.basename(output_dir)):
            continue
        for entry in files:
            if not entry.endswith(".json"):
                continue
            path = os.path.join(root, entry)
            with open(path, encoding="utf-8") as f:
                text = f.read()
            cuts = {}
            for start, end in _object_spans(text).items():
                head = text[start:end]
                head = head[:head.find("{", 1)] if "{" in head[1:] else head
                found = re.search(r'"name"\s*:\s*"([^"]+)"', head)
                if found and found.group(1) in procedures and '"schedule"' in text[start:end]:
                    cuts[(start, end)] = f"procedure '{found.group(1)}': {procedures[found.group(1)]}"
                elif task and (hit := task.search(head)):
                    cuts[(start, end)] = f"task of '{hit.group(1)}' in {entry}"
            if not cuts:
                continue
            outer = [c for c in cuts if not any(o != c and o[0] <= c[0] and c[1] <= o[1] for o in cuts)]
            dropped = [cuts[c] for c in sorted(outer)]
            for start, end in sorted(outer, reverse=True):
                after = re.match(r"\s*,", text[end:])
                if after:
                    end += after.end()
                else:
                    before = re.search(r",\s*$", text[:start])
                    start = before.start() if before else start
                text = text[:start] + text[end:]
            text = _without_trailing_commas(text)
            text, emptied = _without_empty_schedules(text)
            dropped.extend(emptied)
            if not text.strip() or not re.sub(r"[\s,\[\]]", "", text):
                os.remove(path)
            else:
                with open(path, "w", encoding="utf-8") as f:
                    f.write(text)
            issues.extend(f"removed {d}" for d in dropped)


def _convert_operation(op, issues, skipped, source_dir, output_dir):
    """Convert an operation definition dict in-place.

    Returns True if the operation should be kept, False if it should be removed.
    """
    op_type = op.get("operation-type") or op.get("type", "")
    op_name = op.get("name", op_type)
    if "name" in op:
        upstream_name = solr_name = op["name"]
        solr_name = _AGG_TOKEN.sub("facet", solr_name)
        for token, replacement in _SOLR_TERMS:
            solr_name = token.sub(replacement, solr_name)
        if solr_name != upstream_name:
            op["name"] = _renamed_operations.setdefault(upstream_name, solr_name)

    if op_type == "index-stats" and _is_merge_wait(op):
        _convert_merge_wait(op)
        return True

    if op_type in _UNSUPPORTED_OPS or op_type in _NO_RUNNER_OPS:
        logger.warning("Skipping unsupported operation '%s' (type: %s)", op_name, op_type)
        why = _OP_REASONS.get(op_type) or (_SNAPSHOT_REASON if op_type in _SNAPSHOT_OPS
                                           else f"operation type '{op_type}' has no Solr counterpart")
        return _exclude(op, why, skipped)

    # auto_date_histogram chooses its bucket interval from the matched data while it runs. A range facet takes the interval in
    # the request, so a port would time a fixed-gap range facet, which the date_histogram operations already do: left out
    if op_type in ("search", "paginated-search", "scroll-search"):
        body = op.get("body")
        if isinstance(body, dict):
            aggs = body.get("aggs") or body.get("aggregations") or {}
            if _has_auto_date_histogram(aggs):
                logger.warning("Skipping operation '%s': %s", op_name, _AUTO_DATE_HISTOGRAM_REASON)
                return _exclude(op, _AUTO_DATE_HISTOGRAM_REASON, skipped, label=f"{op_name} (auto_date_histogram)")

    new_type = _OP_MAP.get(op_type)
    if new_type and new_type != op_type:
        op["operation-type"] = new_type
        if "type" in op and op.get("type") == op_type:
            op["type"] = new_type

    # Rename index → collection
    if "index" in op:
        op["collection"] = op.pop("index")
    if "indices" in op:
        op["collection"] = op.pop("indices")

    # For create-index → create-collection: inject absolute configset-path when available
    if op_type == "create-index" and output_dir:
        collection = op.get("collection", op.get("name", ""))
        if collection:
            configset_dir = os.path.join(os.path.abspath(output_dir), "configsets", collection)
            if os.path.isdir(configset_dir):
                op.setdefault("configset-path", configset_dir)
                op.setdefault("configset", collection)

    # Translate force-merge params
    if op_type == "force-merge" and "max-num-segments" in op:
        op["max-segments"] = op.pop("max-num-segments")

    # OpenSearch index settings (codec, refresh_interval, translog) have no meaning for
    # create-collection, whose runner never reads them
    if op_type == "create-index" and "settings" in op:
        del op["settings"]
        issues.append("create-collection: OpenSearch index settings dropped, Solr does not read them")

    if op_type in ("delete-index", "create-index"):
        setup = _setup_operation(op_type)
        if setup:
            op.update(setup)

    # A search paged with pages / results-per-page is OpenSearch Benchmark's scroll: Solr pages with a cursor
    if op_type == "search" and "pages" in op and _is_opensearch_body(op.get("body")):
        try:
            _convert_scroll(op)
        except ValueError as exc:  # UntranslatableError, or a terms list that no separator fits
            logger.warning("Skipping operation '%s': %s", op.get("name", "?"), exc)
            return _exclude(op, f"not translated: {exc}", skipped, label=f"{op.get('name', '?')} (not translated: {exc})")
        return True

    # Translate search body from OpenSearch DSL to Solr JSON DSL
    if op_type in ("search", "paginated-search", "scroll-search"):
        body = op.get("body")
        try:
            expression = _expression_query(op.get("name", ""), body.get("query")) if isinstance(body, dict) else None
            # the rest of the body is translated as strictly as any other: an aggregation or a key it drops would be measured as absent
            rest = translate_to_solr_json_dsl({k: v for k, v in body.items() if k != "query"}, strict=True) if expression else None
        except ValueError as exc:  # UntranslatableError, or a terms list that no separator fits
            logger.warning("Skipping operation '%s': %s", op.get("name", "?"), exc)
            return _exclude(op, f"not translated: {exc}", skipped, label=f"{op.get('name', '?')} (not translated: {exc})")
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
                op["body"] = translate_to_solr_json_dsl(body, strict=True)
            except ValueError as exc:  # UntranslatableError, or a terms list that no separator fits
                logger.warning("Skipping operation '%s': %s", op.get("name", "?"), exc)
                return _exclude(op, f"not translated: {exc}", skipped, label=f"{op.get('name', '?')} (not translated: {exc})")

        # Load body from file if referenced
        body_file = op.get("body-params", {}).get("body") if isinstance(op.get("body-params"), dict) else None
        if body_file and isinstance(body_file, str) and not body_file.startswith("{"):
            body_abs = os.path.join(source_dir, body_file)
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
                    return _exclude(op, f"its body file '{body_file}' was not translated: {exc}", skipped,
                                    label=f"{op.get('name', '?')} (body file not translated: {exc})")
                except OSError as exc:
                    issues.append(f"Could not read body file '{body_file}': {exc}")

    return True


def _copy_auxiliary_files(source_dir: str, output_dir: str, skip_files: set = None):
    """
    Copy Python param sources and other non-JSON files from source to output.

    Files already handled elsewhere (workload.json, operations/, test_procedures/,
    configsets/) are skipped; everything else is copied verbatim.

    Args:
        source_dir: Source workload directory.
        output_dir: Destination workload directory.
        skip_files: Additional filenames to skip (e.g. index body files like ``index.json``).
    """
    _skip_files = {"workload.json"} | (skip_files or set())
    # These subdirectories are handled by _process_collected_files and _generate_configsets
    skip_dirs = {"__pycache__", ".git", "configsets", "operations", "test_procedures"}

    for root, dirs, files in os.walk(source_dir):
        dirs[:] = [d for d in dirs if d not in skip_dirs]

        rel_root = os.path.relpath(root, source_dir)
        out_root = os.path.join(output_dir, rel_root) if rel_root != "." else output_dir

        for filename in files:
            if filename in _skip_files:
                continue
            src_path = os.path.join(root, filename)
            dst_path = os.path.join(out_root, filename)
            if not os.path.exists(dst_path):
                os.makedirs(out_root, exist_ok=True)
                try:
                    shutil.copy2(src_path, dst_path)
                except OSError as exc:
                    logger.warning("Could not copy '%s': %s", src_path, exc)


def _process_external_collected_files(source_dir: str, output_dir: str, issues: list, skipped: list):
    """
    Make the converted workload self-contained by following external benchmark.collect() refs.

    Some workloads (e.g. geonames) reference shared operation fragments outside the workload
    directory via relative paths like ``../../common_operations/workload_setup.json``.
    Those files are not part of ``source_dir`` so they were not converted by
    ``_process_collected_files()``.

    This function:
      1. Scans every JSON file already written to ``output_dir`` for ``benchmark.collect()`` calls.
      2. Resolves each ``parts="..."`` path relative to the corresponding source file.
      3. If the resolved path falls **outside** ``source_dir`` (an "external" ref):
         a. Converts the external file (renames operation types, translates search bodies).
         b. Copies it into ``output_dir``, preserving the sub-directory name relative to
            ``source_dir``'s parent directory (e.g. ``common_operations/``).
         c. Rewrites the ``parts="..."`` value in the output file to the new relative path.
      4. Recurses into each newly created external file to handle nested ``benchmark.collect()``
         calls (e.g. ``workload_setup.json`` itself references ``delete_index.json`` etc.).
    """
    source_abs = os.path.abspath(source_dir)
    output_abs = os.path.abspath(output_dir)
    # Parent of source_dir (e.g. workloads/default/) — used to anchor external file paths
    source_parent = os.path.dirname(source_abs)
    # Guard: don't convert the same external file twice
    converted_dsts: set = set()

    def _ensure_external(ext_abs: str, src_file_abs: str) -> str | None:
        """
        Convert *ext_abs* (an external source file) and write it to the mirrored location
        inside *output_abs*.  Returns the absolute destination path, or None on failure.
        """
        try:
            rel_from_parent = os.path.relpath(ext_abs, source_parent)
        except ValueError:
            return None  # Different drive (Windows) — skip
        if rel_from_parent.startswith(".."):
            return None  # Too far up the tree — can't mirror safely

        dst_abs = os.path.normpath(os.path.join(output_abs, rel_from_parent))

        if dst_abs in converted_dsts:
            return dst_abs  # Already done
        converted_dsts.add(dst_abs)

        if not os.path.isfile(ext_abs):
            issues.append(f"External benchmark.collect reference not found: {ext_abs}")
            return None

        os.makedirs(os.path.dirname(dst_abs), exist_ok=True)

        with open(ext_abs, encoding="utf-8") as f:
            raw = f.read()

        converted = _convert_fragment_text(raw, issues, skipped)
        with open(dst_abs, "w", encoding="utf-8") as f:
            f.write(converted)

        # Recurse: the newly written file may itself have benchmark.collect() calls
        _process_one_file(dst_abs, ext_abs)
        return dst_abs

    def _convert_fragment_text(raw: str, issues: list, skipped: list) -> str:
        """
        Convert operation types in a fragment file (JSON or Jinja2-with-JSON).

        Tries structured parse+convert first; falls back to regex-based text rename.
        """
        try:
            ops_list, tokens = _parse_jinja_fragment(raw, wrap_array=True)
            for item in ops_list:
                if not isinstance(item, dict):
                    continue
                op = item.get("operation")
                was_refresh = _is_refresh(op)
                if isinstance(op, str):
                    setup = _setup_operation(op)
                    if setup:
                        item["operation"] = setup
                    else:
                        new_op = _OP_MAP.get(op)
                        if new_op and new_op != op:
                            item["operation"] = new_op
                elif isinstance(op, dict):
                    _convert_operation(op, issues, skipped, "", "")
                if was_refresh and "name" in item:
                    item["name"] = _commit_task_name(item["name"])
            return _serialise_jinja_fragment(ops_list, tokens, wrap_array=True)
        except ValueError:
            # Complex Jinja2 — fall back to text substitution for known op-type strings
            result = _convert_operations_text(raw, issues, skipped)
            # the parsed path renames this key in _convert_operation; do the same here
            result = re.sub(r'"max-num-segments"(\s*:)', r'"max-segments"\1', result)
            result = _setup_text(result)
            for old_op, new_op in _OP_MAP.items():
                if old_op != new_op:
                    result = re.sub(
                        rf'(:\s*"){re.escape(old_op)}(")',
                        rf'\1{new_op}\2',
                        result,
                    )
            return result

    def _process_one_file(out_file_abs: str, src_file_abs: str):
        """
        Scan *out_file_abs* for external benchmark.collect() refs, convert+copy the
        referenced files, and rewrite the ``parts="..."`` paths in-place.

        *src_file_abs* is the original source file whose location is used to resolve
        relative ``parts="..."`` paths.
        """
        with open(out_file_abs, encoding="utf-8") as f:
            content = f.read()
        if "benchmark.collect" not in content:
            return

        src_dir_of_file = os.path.dirname(src_file_abs)
        out_dir_of_file = os.path.dirname(out_file_abs)

        def replacer(m):
            prefix, parts_rel, suffix = m.group(1), m.group(2), m.group(3)
            ext_abs = os.path.normpath(os.path.join(src_dir_of_file, parts_rel))

            # If the ref points inside source_dir it was already handled
            if ext_abs.startswith(source_abs + os.sep) or ext_abs == source_abs:
                return m.group(0)

            dst_abs = _ensure_external(ext_abs, src_file_abs)
            if dst_abs is None:
                return m.group(0)

            new_rel = os.path.relpath(dst_abs, out_dir_of_file).replace(os.sep, "/")
            return f"{prefix}{new_rel}{suffix}"

        modified = _COLLECT_RE.sub(replacer, content)
        if modified != content:
            with open(out_file_abs, "w", encoding="utf-8") as f:
                f.write(modified)

    # Walk all JSON files currently in output_dir and process their external collect() refs
    for root, dirs, files in os.walk(output_abs):
        dirs[:] = [d for d in dirs if d not in {"__pycache__", ".git", "configsets"}]
        for filename in files:
            if not filename.endswith(".json"):
                continue
            out_file = os.path.join(root, filename)
            rel = os.path.relpath(out_file, output_abs)
            src_file = os.path.join(source_abs, rel)
            _process_one_file(out_file, src_file)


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


def _workload_py_todos(output_dir: str, skipped: list):
    """Mark in the copied workload.py each source it registers and return them for CONVERTED.md.

    Each is a (line, call, hint) triple. A comment ``# TODO(solr-orbit): ...`` is put above the call, once.
    """
    path = os.path.join(output_dir, "workload.py")
    if not os.path.isfile(path):
        return []
    with open(path, encoding="utf-8") as f:
        text = f.read()
    try:
        tree = ast.parse(text)
    except SyntaxError:
        return [(0, "workload.py", "could not be read as Python; port it by hand")]
    # the names in workload.py have been renamed with their operations, the left-out list keeps the upstream ones
    left_out = set()
    for entry in skipped:
        name = entry.split(" (")[0]
        left_out.update((name, _renamed_operations.get(name, name)))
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
    with open(path, "w", encoding="utf-8") as f:
        f.write("\n".join(lines))
    return marked


def _write_converted_marker(output_dir: str, source_dir: str, skipped: list, issues: list, todos: list = None):
    """Write a CONVERTED.md marker file documenting the conversion."""
    timestamp = datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%SZ")
    todo_section = ""
    if todos:
        todo_section = ("\n## workload.py: to port\n\n"
                        "`workload.py` is copied as it is. Each source it registers is marked with a `# TODO(solr-orbit)` "
                        "comment in the file and listed here with its line:\n\n"
                        + "\n".join(f"- line {line}, `{call}`: {hint}" for line, call, hint in todos) + "\n")
    skipped_section = ""
    if skipped:
        skipped_section = "\n## Skipped Operations\n\n" + "\n".join(f"- `{op}`" for op in skipped) + "\n"

    issues_section = ""
    if issues:
        issues_section = "\n## Conversion Issues\n\n" + "\n".join(f"- {i}" for i in issues) + "\n"

    content = f"""# Workload Conversion Record

This workload was automatically converted from OpenSearch Benchmark format to
Solr Orbit format by `solrorbit.conversion.workload_converter`.

## Metadata

- **Source workload**: `{os.path.abspath(source_dir)}`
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
    with open(marker_path, "w", encoding="utf-8") as f:
        f.write(content)


def _minimal_solrconfig() -> str:
    """Return a minimal solrconfig.xml suitable for benchmark workloads."""
    return """<?xml version="1.0" encoding="UTF-8" ?>
<config>
  <luceneMatchVersion>9.0</luceneMatchVersion>
  <dataDir>${solr.data.dir:}</dataDir>
  <directoryFactory name="DirectoryFactory"
                    class="${solr.directoryFactory:solr.NRTCachingDirectoryFactory}"/>
  <codecFactory class="solr.SchemaCodecFactory"/>
  <schemaFactory class="ClassicIndexSchemaFactory"/>
  <indexConfig>
    <lockType>${solr.lock.type:native}</lockType>
  </indexConfig>
  <updateHandler class="solr.DirectUpdateHandler2">
    <updateLog>
      <str name="dir">${solr.ulog.dir:}</str>
    </updateLog>
    <autoCommit>
      <maxTime>${solr.autoCommit.maxTime:15000}</maxTime>
      <openSearcher>false</openSearcher>
    </autoCommit>
    <autoSoftCommit>
      <maxTime>${solr.autoSoftCommit.maxTime:-1}</maxTime>
    </autoSoftCommit>
  </updateHandler>
  <query>
    <filterCache size="512" initialSize="512" autowarmCount="0"/>
    <queryResultCache size="512" initialSize="512" autowarmCount="0"/>
    <documentCache size="512" initialSize="512" autowarmCount="0"/>
    <enableLazyFieldLoading>true</enableLazyFieldLoading>
    <queryResultWindowSize>20</queryResultWindowSize>
    <queryResultMaxDocsCached>200</queryResultMaxDocsCached>
    <useColdSearcher>false</useColdSearcher>
  </query>
  <requestDispatcher>
    <requestParsers enableRemoteStreaming="true"
                    multipartUploadLimitInKB="-1"
                    formdataUploadLimitInKB="-1"
                    addHttpRequestToContext="false"/>
    <httpCaching never304="true" />
  </requestDispatcher>
  <requestHandler name="/select" class="solr.SearchHandler">
    <lst name="defaults">
      <str name="echoParams">explicit</str>
      <int name="rows">10</int>
    </lst>
  </requestHandler>
  <requestHandler name="/query" class="solr.SearchHandler">
    <lst name="defaults">
      <str name="echoParams">explicit</str>
      <str name="wt">json</str>
      <str name="indent">true</str>
    </lst>
  </requestHandler>
  <requestHandler name="/update" class="solr.UpdateRequestHandler" />
  <requestHandler name="/admin/ping" class="solr.PingRequestHandler">
    <lst name="invariants">
      <str name="q">solrpingquery</str>
    </lst>
    <lst name="defaults">
      <str name="echoParams">all</str>
    </lst>
  </requestHandler>
</config>
"""
