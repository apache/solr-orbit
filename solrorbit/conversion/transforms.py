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

"""OpenSearch's transform job pivots one index into a summary index. Solr has no job: a streaming expression reads the source and writes
the target, so a transform and the operations that start and await it become one streaming-expression operation."""

import json
import re
from .field import normalize_field_name
from .state import exclude, transform_waits, registered_transforms
from .jinja_text import RAW
from .units import TIME_UNIT_MS


TRANSFORM_OPS = ("create-transform", "start-transform", "wait-for-transform", "delete-transform")


# an aggregation of the plugin -> the metric a rollup computes; the suffix types the field in the target collection
_TRANSFORM_METRICS = {"value_count": ("count", "_l"), "avg": ("avg", "_d"), "sum": ("sum", "_d"), "min": ("min", "_d"), "max": ("max", "_d")}


def _fixed_interval_ms(value):
    """A ``fixed_interval`` such as ``1m`` or ``30s`` in milliseconds; None for anything else."""
    match = re.fullmatch(r"([1-9][0-9]*)(ms|s|m|h|d)", value) if isinstance(value, str) else None
    return int(match.group(1)) * TIME_UNIT_MS[match.group(2)] if match else None


# A calendar_interval is one unit (OpenSearch's DATE_FIELD_UNITS, two spellings each); a multiple such as 2d is refused by the plugin when
# the job runs. In UTC, the units up to a day are as long as a fixed interval; the others have no fixed length.
_CALENDAR_UNIT_MS = {"second": 1000, "1s": 1000, "minute": 60000, "1m": 60000, "hour": 3600000, "1h": 3600000,
                     "day": 86400000, "1d": 86400000}


_CALENDAR_UNIT = {"week": "week", "1w": "week", "month": "month", "1M": "month", "quarter": "quarter", "1q": "quarter",
                  "year": "year", "1y": "year"}


def _bucket_start(field, group):
    """(a Solr expression for the start of the bucket of *field* in epoch milliseconds, None) or (None, why it cannot be written)."""
    extra = {k: v for k, v in group.items() if k not in ("source_field", "target_field", "fixed_interval", "calendar_interval")}
    if "calendar_interval" in group and "fixed_interval" in group:
        return None, "it has both a fixed_interval and a calendar_interval"
    if extra.get("timezone") in (None, "UTC"):
        extra.pop("timezone", None)
    if extra:
        return None, f"it sets {sorted(extra)}, which the translation does not cover (it buckets in UTC and writes epoch milliseconds)"
    calendar = group.get("calendar_interval")
    if calendar is not None:
        unit = _CALENDAR_UNIT.get(calendar)
        if unit is None and calendar not in _CALENDAR_UNIT_MS:
            return None, f"its calendar_interval '{calendar}' is not one unit of second, minute, hour, day, week, month, quarter or year"
        if unit is None:
            interval_ms = _CALENDAR_UNIT_MS[calendar]
        elif unit == "week":
            # epoch day 0 is a Thursday and OpenSearch's week starts on Monday; the double `mod` keeps the days before 1970 positive
            day = f"floor(div(epoch({field}),86400000))"
            return f"mult(sub({day},mod(add(mod(add({day},3),7),7),7)),86400000)", None
        elif unit == "year":
            return f'epoch(dateTime(year({field}),"yyyy"))', None
        else:
            month = f"month({field})" if unit == "month" else f"sub(mult(quarter({field}),3),2)"
            # `dateTime` is Solr's name for parsing a date; `date` is unknown, and `select` drops a column made by a name it does not know
            return f'epoch(dateTime(concat(year({field}),{month},delim="-"),"yyyy-M"))', None
    else:
        interval_ms = _fixed_interval_ms(group.get("fixed_interval"))
        if interval_ms is None:
            return None, "it has no fixed_interval of whole ms, s, m, h or d and no calendar_interval"
    return f"mult(floor(div(epoch({field}),{interval_ms})),{interval_ms})", None


_GEOTILE_LATITUDE = "85.0511287798"   # the latitude where the Web Mercator tile grid ends; OpenSearch clamps to it


def _solr_number_or_string(value):
    """A literal for ``eq(field, ...)``: a number as it is, a string quoted; None for anything else (a bool, a list)."""
    if isinstance(value, bool) or not isinstance(value, (int, float, str)):
        return None
    return json.dumps(value) if isinstance(value, str) else repr(value)


def _read_transform(transform_id, body):
    """The transform of a ``create-transform`` body as ``(source, target, groups, aggregations)`` or ``{"reason": ...}``.

    Two bodies exist: the plugin API of OpenSearch (``transform``: ``groups`` as a list, ``aggregations`` as a dict) and the one of
    Elasticsearch that the upstream eventdata workload still carries (``source``, ``dest``, ``pivot``: ``group_by`` as a dict). A group is
    ``(target name, kind, field, the rest of its body)``, an aggregation ``(name, kind, field, the rest of its body)``."""
    if not isinstance(body, dict):
        return {"reason": f"transform '{transform_id}' has a body the converter cannot read"}
    spec = body.get("transform")
    if isinstance(spec, dict):
        source, target = spec.get("source_index"), spec.get("target_index")
        continuous = spec.get("continuous")
        query = spec.get("data_selection_query") or {"match_all": {}}
        raw_groups = []
        for group in spec.get("groups") or []:
            kind = next(iter(group), None)
            if len(group) != 1 or not isinstance(group[kind], dict) or "source_field" not in group[kind]:
                return {"reason": f"transform '{transform_id}' has a group the converter cannot read"}
            detail = dict(group[kind])
            raw_groups.append((detail.pop("target_field", None) or detail["source_field"], kind, detail.pop("source_field"), detail))
        aggregations = spec.get("aggregations") or {}
    elif isinstance(body.get("pivot"), dict):
        source = (body.get("source") or {}).get("index")
        target = (body.get("dest") or {}).get("index")
        continuous = body.get("sync")
        query = (body.get("source") or {}).get("query") or {"match_all": {}}
        raw_groups = []
        for name, group in (body["pivot"].get("group_by") or {}).items():
            kind = next(iter(group), None) if isinstance(group, dict) else None
            if len(group or {}) != 1 or not isinstance(group[kind], dict) or "field" not in group[kind]:
                return {"reason": f"transform '{transform_id}' has a group the converter cannot read"}
            detail = dict(group[kind])
            raw_groups.append((name, kind, detail.pop("field"), detail))
        aggregations = body["pivot"].get("aggregations") or body["pivot"].get("aggs") or {}
    else:
        return {"reason": f"transform '{transform_id}' has a body the converter cannot read"}
    if not isinstance(source, str) or not isinstance(target, str):
        return {"reason": f"transform '{transform_id}' names no source or target index"}
    if continuous:
        return {"reason": f"transform '{transform_id}' is continuous, and a streaming expression runs once"}
    if set(query) != {"match_all"}:
        return {"reason": f"transform '{transform_id}' selects documents with a query"}
    if not raw_groups:
        return {"reason": f"transform '{transform_id}' has no group"}
    groups = []
    for name, kind, field, detail in raw_groups:
        if kind not in ("terms", "date_histogram", "geotile_grid"):
            return {"reason": f"transform '{transform_id}' groups by {kind}, which the translation does not cover "
                              f"(terms, date_histogram and geotile_grid)"}
        groups.append((name, kind, normalize_field_name(field), detail))
    aggs, dropped = [], []
    for name, aggregation in aggregations.items():
        kind = next(iter(aggregation), None) if isinstance(aggregation, dict) else None
        detail = aggregation[kind] if kind else None
        if len(aggregation or {}) != 1 or not isinstance(detail, dict):
            return {"reason": f"transform '{transform_id}' has an aggregation the converter cannot read"}
        if kind == "terms" and detail.get("field") == "":
            # a request that names no field has nothing to count; the rest of the pivot is not changed by leaving it out
            dropped.append(f"transform '{transform_id}': the aggregation '{name}' is a terms aggregation on an empty field name, "
                           f"which names no field to count, so it is not written")
            continue
        if kind == "filter":
            term = detail.get("term")
            if set(detail) != {"term"} or not isinstance(term, dict) or len(term) != 1:
                return {"reason": f"transform '{transform_id}' counts documents of a filter that is not a single term, which the "
                                  f"translation does not cover"}
            (field, value), = term.items()
            if isinstance(value, dict) and set(value) == {"value"}:
                value = value["value"]
            if _solr_number_or_string(value) is None:
                return {"reason": f"transform '{transform_id}' filters on a term value that is neither a number nor a string"}
            aggs.append((name, kind, normalize_field_name(field), {"value": value}))
        elif kind in _TRANSFORM_METRICS or kind == "cardinality":
            if "field" not in detail or set(detail) - {"field", "precision_threshold"}:
                return {"reason": f"transform '{transform_id}' computes {kind} with parameters the translation does not cover"}
            aggs.append((name, kind, normalize_field_name(detail["field"]), {}))
        else:
            return {"reason": f"transform '{transform_id}' computes {kind} in '{name}', which a rollup does not (it has count, avg, "
                              f"sum, min, max, distinct count, and a count of a term filter)"}
    return source, target, groups, aggs, dropped


def _tile_expression(precision, lat, lon):
    """The Web Mercator tile ``zoom/x/y`` of a point, as OpenSearch's ``geotile_grid`` names it; the point is clamped to the grid."""
    n = 2 ** precision

    def clamp(expression, low, high):
        return f"if(gt({expression},{high}),{high},if(lt({expression},{low}),{low},{expression}))"

    radians = f"mult({clamp(lat, '-' + _GEOTILE_LATITUDE, _GEOTILE_LATITUDE)},0.017453292519943295)"
    x = f"round({clamp(f'round(floor(mult(div(add({lon},180),360),{n})))', 0, n - 1)})"
    y_raw = f"round(floor(mult(div(sub(1,div(log(add(tan({radians}),div(1,cos({radians})))),3.141592653589793)),2),{n})))"
    y = f"round({clamp(y_raw, 0, n - 1)})"
    return f'concat("{precision}",{x},{y},delim="/")'


def _transform_expression(transform_id, op):
    """The entry of ``registered_transforms`` for a ``create-transform`` operation."""
    body = op.get("body")
    if isinstance(body, dict) and "pivot" in body and "source" not in body:
        return {"reason": f"transform '{transform_id}' has a pivot without a source"}
    read = _read_transform(transform_id, body)
    if isinstance(read, dict):
        return read
    source, target, groups, aggs, dropped = read
    # the page size of the pivot is how many rows one batch of the update carries; Elasticsearch names it settings.max_page_search_size,
    # the plugin of OpenSearch transform.page_size, and both default to 500
    if isinstance(body.get("transform"), dict):
        page = body["transform"].get("page_size", 500)
    else:
        page = (body.get("settings") or {}).get("max_page_search_size", 500)
    if isinstance(page, str) and re.fullmatch(r"__J_\d+__", page):
        pass    # a parameter of the workload (`{{max_page_search_size | default(500)}}`): the expression carries it to the run
    elif isinstance(page, bool) or not isinstance(page, int) or page < 1:
        return {"reason": f"transform '{transform_id}' has a page size of {page!r}, which is not a positive whole number"}
    columns, sort_fields, over, products, passthrough, aliases, metrics = [], [], [], [], [], [], []
    tiles = []      # (name, expression of the tile from the columns lat and lon of its stage)
    stored = False
    for name, kind, field, detail in groups:
        if kind == "terms":
            if detail:
                return {"reason": f"transform '{transform_id}' groups by terms with {sorted(detail)}, which the translation does not cover"}
            columns.append(field)
            sort_fields.append(field)
            passthrough.append(field)
            over.append(field)
            aliases.append(f"{field} as {name}_s")
        elif kind == "date_histogram":
            start, why = _bucket_start(field, dict(detail, source_field=field, target_field=name))
            if start is None:
                return {"reason": f"transform '{transform_id}' groups by date_histogram, which the translation cannot write: {why}"}
            columns.append(field)
            sort_fields.append(field)
            products.append(f"{start} as {name}")
            over.append(name)
            aliases.append(f"{name} as {name}_l")
        else:
            precision = detail.get("precision", 7)
            if set(detail) - {"precision"} or isinstance(precision, bool) or not isinstance(precision, int) or not 0 <= precision <= 29:
                return {"reason": f"transform '{transform_id}' groups by geotile_grid with {sorted(detail)}, of which the translation "
                                  f"covers a precision from 0 to 29"}
            # a spatial field has no docValues, so the export reads it from the stored value, which is "lat,lon"
            stored = True
            columns.append(field)
            products += [f'double(valueAt(split({field},","),0)) as {name}_lat', f'double(valueAt(split({field},","),1)) as {name}_lon']
            tiles.append(f"{_tile_expression(precision, name + '_lat', name + '_lon')} as {name}")
            over.append(name)
            aliases.append(f"{name} as {name}_s")
    filters = 0
    for name, kind, field, detail in aggs:
        if kind == "filter":
            columns.append(field)
            column = f"filter_{filters}"
            filters += 1
            products.append(f"if(eq({field},{_solr_number_or_string(detail['value'])}),1,0) as {column}")
            metrics.append(f"sum({column})")
            # `sum` is a double and a long field refuses 3.0; unquoted, because `select` drops a column whose name it cannot find
            aliases.append(f"round(sum({column})) as {name}_l")
        elif kind == "cardinality":
            columns.append(field)
            passthrough.append(field)
            metrics.append(f"countDist({field})")
            aliases.append(f"countDist({field}) as {name}_l")
        else:
            function, suffix = _TRANSFORM_METRICS[kind]
            columns.append(field)
            passthrough.append(field)
            metrics.append(f"{function}({field})")
            aliases.append(f"{function}({field}) as {name}{suffix}")
    columns = list(dict.fromkeys(columns))
    # `fl` reads a name that does not start like an identifier to the next space, not the next comma, so it must be the last of the
    # list, and only one can be
    odd = [field for field in columns if not re.match(r"[A-Za-z_]", field)]
    if len(odd) > 1:
        return {"reason": f"transform '{transform_id}' reads {odd}, field names an export field list cannot hold together"}
    # an export needs a sort; a tile cannot be one, so such a transform sorts by the key of the document and rolls up in memory
    if not sort_fields:
        sort_fields, columns = ["id"], ["id"] + columns
    export = [field for field in columns if field not in odd] + odd
    order = ",".join(f"{field} asc" for field in sort_fields)
    flag = ',includeStoredFields="true"' if stored else ""
    stream = f'search({source},q="*:*",qt="/export",fl="{",".join(export)}",sort="{order}"{flag})'
    carried = list(dict.fromkeys(passthrough))
    if products:
        stream = f"select({stream},{','.join(carried + products)})"
    if tiles:
        stream = f"select({stream},{','.join(carried + [f'filter_{i}' for i in range(filters)] + tiles)})"
    rollup = "hashRollup" if tiles else "rollup"
    expression = f'{rollup}({stream},over="{",".join(over)}",{",".join(dict.fromkeys(metrics))})'
    expression = f"update({target},batchSize={page},select({expression},{','.join(aliases)}))"
    return {"source": source, "target": target, "expression": expression, "notes": dropped}


_DURATION_UNITS = {"s": 1, "m": 60, "h": 3600, "d": 86400}


def _seconds(value):
    """A duration of a workload (``1800``, ``"30m"``, ``"2h"``) in seconds, None for anything else."""
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return int(value) if value > 0 else None
    match = re.fullmatch(r"(\d+)\s*([smhd]?)", value.strip()) if isinstance(value, str) else None
    return int(match.group(1)) * _DURATION_UNITS[match.group(2) or "s"] if match and int(match.group(1)) > 0 else None


def register_transform(op, tokens=()):
    """Remember a ``create-transform`` operation, so that the tasks of the same transform that come before or after it can be written.

    ``tokens`` are the Jinja2 tokens of the text the operation was read from. The task that starts the transform is read from another
    text, with tokens of its own, so a parameter that reached the expression is written into it here."""
    if (op.get("operation-type") or op.get("type")) == "wait-for-transform" and isinstance(op.get("transform-id"), str):
        # a streaming expression has no job to wait for, so the longest the workload waits is how long the expression may run
        waits = [w for w in (_seconds(op.get("timeout")), _seconds(op.get("transform-timeout"))) if w]
        if waits:
            transform_waits[op["transform-id"]] = max(waits)
    if (op.get("operation-type") or op.get("type")) == "create-transform" and isinstance(op.get("transform-id"), str):
        entry = _transform_expression(op["transform-id"], op)
        for idx, (original, _quoted) in enumerate(tokens):
            if "expression" in entry and original.startswith("{{"):
                entry["expression"] = entry["expression"].replace(f"__J_{idx}__", original)
        registered_transforms.setdefault(op["transform-id"], entry)


def convert_transform_operation(op, issues, skipped):
    """Rewrite a transform operation in place as its Solr counterpart. False: the task goes."""
    op_type = op.get("operation-type") or op.get("type")
    entry = registered_transforms.get(op.get("transform-id"))
    if entry is None:
        return exclude(op, f"transform '{op.get('transform-id')}' is not created in the procedure", skipped, label=op_type)
    if "reason" in entry:
        issues.append(entry["reason"]) if entry["reason"] not in issues else None
        return exclude(op, entry["reason"], skipped, label=op_type)
    transform_id = op.get("transform-id")
    for key in [k for k in op if k not in ("name", "operation-type", "type")]:
        del op[key]
    op.pop("type", None)
    for note in entry.get("notes", ()):
        if note not in issues:
            issues.append(note)
    if op_type == "wait-for-transform":
        note = "wait-for-transform: the streaming expression has returned when the target collection is written, so nothing is waited for"
        if note not in issues:
            issues.append(note)
        return False
    if op_type == "delete-transform":
        op.update({"operation-type": "delete-collection", "collection": entry["target"], "delete-configset": False,
                   "ignore-missing": True})
    elif op_type == "create-transform":
        op.update({"operation-type": "create-collection", "collection": entry["target"], "configset": "_default"})
    else:
        op.update({"operation-type": "streaming-expression", "collection": entry["source"], "expression": entry["expression"]})
        if transform_id in transform_waits:
            # the request answers when the target is written, which is what the wait was for
            # and it is a parameter, since a pivot of the whole corpus can take longer than the workload waits upstream
            op["request-timeout"] = f"{RAW}{{{{ transform_timeout | default({transform_waits[transform_id]}) | tojson }}}}{RAW}"
    return True
