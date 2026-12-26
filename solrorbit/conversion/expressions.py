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

"""Scripts that can be written as Solr expression functions, and their registration in a config set."""

import os
import re
from xml.sax.saxutils import escape
from .field import normalize_field_name
from .ingest import GEOIP_CONFIGSET_SUFFIX
from .query import translate_to_solr_json_dsl
from .state import configset_name, expression_geo_fields, expression_functions, solr_field_types, conversion_setup
from .textfiles import read_text, write_text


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
        if solr_field_types.get((conversion_setup["collection"], field)) not in ("plong", "pint"):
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


def expression_query(op_name: str, query):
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
    if not translated or not conversion_setup["collection"]:
        return None
    expression, args, geo = translated
    base = "custom_func_" + re.sub(r"[^A-Za-z0-9_]", "_", op_name)
    name, n = base, 1
    while name in expression_functions and expression_functions[name] != (expression, args):
        # a-b and a_b are two operations with one spelling: the second must not overwrite the first
        n += 1
        name = f"{base}_{n}"
    expression_functions[name] = (expression, args)
    for g in geo:
        if g not in expression_geo_fields:
            expression_geo_fields.append(g)
    call = "%s(%s)" % (name, ",".join(args))
    # over match_all the score of every document is 1; multiply and replace leave the function alone, the other modes add it in
    parts["query"] = "{!func}" + (call if over_all and fs.get("boost_mode", "multiply") in ("multiply", "replace")
                                  else boost.format(q="1" if over_all else "query($qq)", f=call))
    return parts


def add_expressions_to_configset(output_dir: str):
    """Register the collected expressions in the collection's solrconfig.xml, with the lat/lon fields they read.

    The variants of the config set (``<name>_sorted``, ``<name>_fast``) get them too: a collection loaded by the procedure that takes one
    is searched by the same operations, and its documents need the same derived fields."""
    if not expression_functions or not conversion_setup["collection"]:
        return
    configsets = os.path.join(output_dir, "configsets")
    variant = re.compile(re.escape(configset_name(conversion_setup["collection"])) + r"(_sorted(_\d+)?|_fast(_\d+)?|%s)*" % re.escape(GEOIP_CONFIGSET_SUFFIX))
    for name in sorted(os.listdir(configsets)) if os.path.isdir(configsets) else []:
        if variant.fullmatch(name):
            _add_expressions_to(os.path.join(configsets, name))


def _add_expressions_to(conf: str):
    """``add_expressions_to_configset`` for one config set."""
    solrconfig, schema = os.path.join(conf, "solrconfig.xml"), os.path.join(conf, "schema.xml")
    if not (os.path.isfile(solrconfig) and os.path.isfile(schema)):
        return
    added = ""

    def xml(name):  # a field name goes into text and into attributes
        return escape(name, {'"': "&quot;"})

    if expression_geo_fields:
        processors = []
        for g in expression_geo_fields:
            for part in ("lat", "lon"):
                processors.append(f'    <processor class="solr.CloneFieldUpdateProcessorFactory"><str name="source">{xml(g)}</str>'
                                  f'<str name="dest">{xml(g)}_{part}</str></processor>')
        for g in expression_geo_fields:
            processors.append(f'    <processor class="solr.RegexReplaceProcessorFactory"><str name="fieldName">{xml(g)}_lat</str>'
                              '<str name="pattern">,.*$</str><str name="replacement"></str></processor>')
            processors.append(f'    <processor class="solr.RegexReplaceProcessorFactory"><str name="fieldName">{xml(g)}_lon</str>'
                              '<str name="pattern">^[^,]*,</str><str name="replacement"></str></processor>')
        processors.append('    <processor class="solr.ParseDoubleFieldUpdateProcessorFactory">'
                          + "".join(f'<str name="fieldName">{xml(g)}_{p}</str>' for g in expression_geo_fields for p in ("lat", "lon"))
                          + "</processor>")
        processors += ['    <processor class="solr.LogUpdateProcessorFactory" />',
                       '    <processor class="solr.DistributedUpdateProcessorFactory" />',
                       '    <processor class="solr.RunUpdateProcessorFactory" />']
        added += ("  <!-- lat and lon of the geo fields the expression functions read, derived when a document is indexed -->\n"
                  '  <updateRequestProcessorChain name="geo-split" default="true">\n' + "\n".join(processors)
                  + "\n  </updateRequestProcessorChain>\n")
    for name, (expression, _args) in expression_functions.items():
        added += (f'  <valueSourceParser name="{name}" class="solr.ExpressionValueSourceParser">\n'
                  f'    <str name="expression">{escape(expression)}</str>\n  </valueSourceParser>\n')
    text = read_text(solrconfig)
    write_text(solrconfig, text.replace("</config>", added + "</config>", 1))
    if expression_geo_fields:
        fields = "".join(f'  <field name="{xml(g)}_{p}" type="pdouble" indexed="false" stored="false" docValues="true" />\n'
                         for g in expression_geo_fields for p in ("lat", "lon"))
        text = read_text(schema)
        write_text(schema, text.replace("\n  <!-- Unique Key -->", "\n" + fields + "\n  <!-- Unique Key -->", 1))
