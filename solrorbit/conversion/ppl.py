# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements. See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License. You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""A PPL query of OpenSearch's SQL plugin, written as a statement of Solr's SQL handler or, where that cannot run it, as a
streaming expression (or a select request, for a selection of every field).

PPL is a pipe of commands (``source = idx | where ... | stats ... by ... | sort ... | head N``). The part of it that Solr's SQL
handler can say is a selection, a grouping with ``count``, ``sum``, ``min``, ``max``, ``avg`` and distinct count, a sort and a limit.
Anything else (``eval``, ``join``, ``span``, a function call in an aggregate or in a group key) is refused with the reason, and the
operation stays out of the conversion. ``request`` chooses between the forms; ``to_stream`` documents the streaming side.

Conventions that Solr's SQL needs and PPL does not have:

* a field named ``@...`` in a selection, a sort or an aggregate is refused: Solr's ``fl`` fails on a list that starts with such a name;
* a selection of every field is refused, since ``SELECT *`` fails on a schema with fields the handler cannot export;
* an empty string is a value, so ``field != ''`` stays in SQL and is ``field:?*`` in a Solr query;
* an unaliased ``count()`` of a grouping is aliased ``c``, since the handler sorts by a named column;
* ``AVG`` of a column of an integer type is cast to ``DOUBLE``, otherwise the handler returns the integer part;
* a selection without ``head`` is limited to 100000 rows, as the handler needs a limit; a grouping without ``head`` has none in the default mode,
  since PPL returns every group, and 100000 in ``map_reduce``, which would otherwise return 100 groups;
* ``head N from M`` is ``OFFSET M FETCH NEXT N ROWS ONLY``;
* a grouping by two fields or more, or sorted by a count and a field, runs with ``aggregationMode=map_reduce``: in the default ``facet`` mode the
  handler silently drops the documents that lack one of the fields, and refuses a sort on a count and a field. ``map_reduce`` fails on a
  group key of an integer type (``java.lang.Integer cannot be cast to java.lang.Long``), so a grouping by two fields one of which is of an integer
  type stays in ``facet`` mode, unless it sorts by several keys, which only
  ``map_reduce`` takes, and such a grouping that sorts by several keys is refused, since neither mode runs it;
* a grouped ``COUNT(DISTINCT)`` with no ``WHERE`` gets ``WHERE <first group field> IS NOT NULL``, which every document that is grouped satisfies:
  the handler refuses the statement without a ``WHERE``.
"""

import re
from datetime import datetime, timezone
from urllib.parse import quote_plus

from .field import normalize_field_name
from .units import TIME_UNIT_MS


SELECT_ROWS = 100000  # rows of a selection that has no head


class PplUntranslatable(ValueError):
    """A PPL query that has no statement in Solr's SQL, with the reason."""


class PplNeedsStream(PplUntranslatable):
    """A PPL query that Solr's SQL handler cannot run but a streaming expression over /export can."""


class _NEEDS_LUCENE(str):
    """A condition that has no form in Solr's SQL, with the reason; its Lucene form is read from the text as written."""


_TOKEN = re.compile(r"""\s*(?:(?P<tick>`[^`]*`)|(?P<str>'(?:[^'\\]|\\.)*')|(?P<num>-?\d+(?:\.\d+)?)|(?P<id>[A-Za-z_@][\w.@]*)"""
                    r"""|(?P<op><=|>=|!=|<>|=|<|>|\(|\)|\[|\]|,|\*|\+|-|/))""")
_BARE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\Z")
_RESERVED = {"count", "sum", "min", "max", "avg", "by", "group", "order", "limit", "select", "from", "where", "date", "time", "timestamp"}
_JINJA = re.compile(r"\{\{.*?\}\}")


def _tokens(text):
    out, pos = [], 0
    text = text.strip()
    while pos < len(text):
        m = _TOKEN.match(text, pos)
        if not m or m.end() == pos:
            raise PplUntranslatable("cannot read '%s' of the PPL query" % text[pos:pos + 20])
        pos = m.end()
        kind = m.lastgroup
        out.append((kind, m.group(kind)))
    return out


def _split_top(text, sep):
    parts, depth, quote, cur = [], 0, None, ""
    for ch in text:
        if quote:
            cur += ch
            if ch == quote:
                quote = None
            continue
        if ch in "'`":
            quote = ch
        elif ch in "(":
            depth += 1
        elif ch in ")":
            depth -= 1
        elif ch == sep and depth == 0:
            parts.append(cur)
            cur = ""
            continue
        cur += ch
    parts.append(cur)
    return parts


def _column(name):
    name = normalize_field_name(name.strip("`"))
    return name if _BARE.match(name) and name.lower() not in _RESERVED else "`%s`" % name


def _literal(text):
    """A string literal: a timestamp written ``YYYY-MM-DD HH:MM:SS`` is written the way Solr reads a date."""
    body = text[1:-1]
    if re.fullmatch(r"\d{4}-\d\d-\d\d \d\d:\d\d:\d\d", body):
        body = body.replace(" ", "T") + "Z"
    return "'%s'" % body


class _Conditions:
    def __init__(self, text):
        self.t, self.i = _tokens(text), 0

    def _peek(self, n=0):
        return self.t[self.i + n] if self.i + n < len(self.t) else (None, None)

    def _take(self):
        tok = self.t[self.i]
        self.i += 1
        return tok

    def parse(self):
        out = self._or()
        if self.i != len(self.t):
            raise PplUntranslatable("cannot read the condition after '%s'" % self.t[self.i][1])
        return out

    def _or(self):
        parts = [self._and()]
        while self._peek() == ("id", "or"):
            self._take()
            parts.append(self._and())
        return parts[0] if len(parts) == 1 else self._join_or(parts)

    def _and(self):
        parts = [self._not()]
        while self._peek() == ("id", "and"):
            self._take()
            parts.append(self._not())
        return parts[0] if len(parts) == 1 else self._join_and(parts)

    def _join_or(self, parts):
        return "(" + " OR ".join(parts) + ")"

    def _join_and(self, parts):
        return " AND ".join(parts)

    def _negate(self, inner):
        if " LIKE " in inner:
            return inner.replace(" LIKE ", " NOT LIKE ", 1)
        return "NOT " + inner

    def _group(self, inner):
        return "(" + inner + ")" if " OR " in inner else inner

    def _like(self, field, pattern):
        if any(ch.isalpha() for ch in pattern):
            raise PplNeedsStream("like() ignores case in PPL, LIKE in Solr's SQL does not and LOWER() has no form there: "
                                 "the select handler and a streaming search read it as a case-insensitive Lucene regular expression")
        return "%s LIKE %s" % (field, pattern)

    def _null(self, field, is_null):
        return "%s IS %sNULL" % (field, "" if is_null else "NOT ")

    def _regex(self, field, pattern):
        raise PplNeedsStream("regex_match() has no form in Solr's SQL: a streaming search reads it as a Lucene regular expression")

    def _query_string(self, fields, text):
        raise PplNeedsStream("query_string has no form in Solr's SQL: it is a Lucene query")

    def _in(self, left, values):
        return "%s IN (%s)" % (left, ", ".join(values))

    def _compare(self, left, op, right, right_kind):
        if right == "''":
            if op in ("!=", "<>"):
                return "%s <> ''" % left
            raise PplUntranslatable("a comparison with the empty string other than != has no form here")
        return "%s %s %s" % (left, "<>" if op == "!=" else op, right)

    def _not(self):
        if self._peek() == ("id", "not"):
            self._take()
            return self._negate(self._atom())
        return self._atom()

    def _operand(self):
        kind, value = self._take()
        if kind in ("tick", "id"):
            if self._peek() == ("op", "("):
                raise PplUntranslatable("the function '%s' in a condition has no form in Solr's SQL here" % value)
            return _column(value), "col"
        if kind == "num":
            return value, "num"
        if kind == "str":
            return _literal(value), "str"
        raise PplUntranslatable("cannot read '%s' in a condition" % value)

    def _atom(self):
        if self._peek() == ("op", "("):
            self._take()
            inner = self._or()
            if self._take() != ("op", ")"):
                raise PplUntranslatable("an unclosed parenthesis in a condition")
            return self._group(inner)
        if self._peek()[0] == "id" and self._peek()[1].lower() in ("isnotnull", "isnull") and self._peek(1) == ("op", "("):
            negated = self._take()[1].lower() == "isnull"
            self._take()
            field, _ = self._operand()
            if self._take() != ("op", ")"):
                raise PplUntranslatable("an unclosed isnotnull()")
            return self._null(field, negated)
        if self._peek() == ("id", "query_string") and self._peek(1) == ("op", "("):
            self._take(), self._take()
            if self._take() != ("op", "["):
                raise PplUntranslatable("query_string() takes a list of fields")
            fields = []
            while True:
                kind, value = self._take()
                if kind != "str":
                    raise PplUntranslatable("query_string() names its fields as strings")
                fields.append(normalize_field_name(value[1:-1]))
                kind, sep = self._take()
                if sep == "]":
                    break
                if sep != ",":
                    raise PplUntranslatable("cannot read the field list of query_string()")
            if self._take() != ("op", ","):
                raise PplUntranslatable("query_string() takes a list of fields and a query")
            kind, text = self._take()
            if kind != "str" or self._take() != ("op", ")"):
                raise PplUntranslatable("query_string() takes a list of fields and a query string")
            return self._query_string(fields, text[1:-1])
        if self._peek() == ("id", "regex_match") and self._peek(1) == ("op", "("):
            self._take(), self._take()
            field, _ = self._operand()
            if self._take() != ("op", ","):
                raise PplUntranslatable("regex_match() takes a field and a pattern")
            kind, pattern = self._take()
            if kind != "str" or self._take() != ("op", ")"):
                raise PplUntranslatable("regex_match() takes a field and a pattern written as a string")
            return self._regex(field, pattern[1:-1])
        if self._peek() == ("id", "like") and self._peek(1) == ("op", "("):
            self._take(), self._take()
            field, _ = self._operand()
            if self._take() != ("op", ","):
                raise PplUntranslatable("like() takes a field and a pattern")
            pattern, _ = self._operand()
            if self._take() != ("op", ")"):
                raise PplUntranslatable("an unclosed like()")
            return self._like(field, pattern)
        left, _ = self._operand()
        if self._peek() == ("id", "in"):
            self._take()
            if self._take() != ("op", "("):
                raise PplUntranslatable("in takes a list")
            values = []
            while True:
                value, _ = self._operand()
                values.append(value)
                kind, sep = self._take()
                if sep == ")":
                    break
                if sep != ",":
                    raise PplUntranslatable("cannot read the list of in")
            return self._in(left, values)
        kind, op = self._take()
        if kind != "op" or op not in ("=", "!=", "<>", "<", "<=", ">", ">="):
            raise PplUntranslatable("cannot read the comparison '%s'" % op)
        right, right_kind = self._operand()
        return self._compare(left, op, right, right_kind)


def _quoted(value):
    return '"%s"' % value.replace("\\", "\\\\").replace('"', '\\"')


def _stream_quoted(value):
    """A quoted parameter of a streaming expression: its parser turns ``\\"`` into a quote and leaves every other backslash alone."""
    return '"%s"' % value.replace('"', '\\"')


def _lucene_regex(pattern):
    """A Lucene regular expression for a ``regex_match`` pattern, which finds a match anywhere in the value while Lucene matches the whole
    value and has no anchors. ``^`` at the start, ``$`` at the end and a last group of the form ``(x|$)`` are read; anything else that
    means something different in Lucene is refused."""
    refused = PplUntranslatable("the regular expression '%s' has no form here" % pattern[:60])
    body, start, end = pattern, ".*", ".*"
    if body.startswith("^"):
        body, start = body[1:], ""
    if body.endswith("|$)") and "(" in body:
        opening = body.rindex("(")
        last = body[opening + 1:-3]
        if len(_split_top(last, "|")) > 1:
            last = "(%s)" % last
        body, end = "%s(%s.*)?" % (body[:opening], last), ""
    elif body.endswith("$") and not body.endswith("\\$"):
        body, end = body[:-1], ""
    in_class, out, i = False, [], 0
    while i < len(body):
        ch = body[i]
        if ch == "\\":
            if i + 1 >= len(body) or body[i + 1].isalnum():
                raise refused  # \d, \w, \b: classes and boundaries Lucene does not read
            out.append(body[i:i + 2])
            i += 2
            continue
        if in_class:
            in_class = ch != "]"
        elif ch == "[":
            in_class = True
            if body[i + 1:i + 2] == "^":
                out.append("[^")
                i += 2
                continue
        elif ch in '^$"@&<>#~' or body[i:i + 2] == "(?":
            raise refused
        out.append("\\/" if ch == "/" else ch)
        i += 1
    inner = "".join(out)
    if len(_split_top(inner, "|")) > 1:
        inner = "(%s)" % inner
    return start + inner + end


def _regex_of_like(pattern):
    """A Lucene regular expression for a LIKE pattern; PPL's ``like`` ignores case, so a letter becomes ``[xX]``."""
    out = []
    for ch in pattern:
        if ch == "%":
            out.append(".*")
        elif ch == "_":
            out.append(".")
        elif ch.isalpha():
            out.append("[%s%s]" % (ch.lower(), ch.upper()) if ch.lower() != ch.upper() else ch)
        elif ch.isdigit():
            out.append(ch)
        else:
            out.append("\\" + ch)
    return "".join(out)


class _LuceneConditions(_Conditions):
    """The same conditions as a query of Solr's standard parser, for the ``q`` of a streaming ``search``."""

    def __init__(self, text, date_fields=()):
        super().__init__(text)
        self.date_fields = date_fields

    def _operand(self):
        kind, value = self._take()
        if kind in ("tick", "id"):
            if self._peek() == ("op", "("):
                raise PplUntranslatable("the function '%s' in a condition has no form in a Solr query here" % value)
            return normalize_field_name(value.strip("`")), "col"
        if kind == "num":
            return value, "num"
        if kind == "str":
            return value[1:-1], "str"
        raise PplUntranslatable("cannot read '%s' in a condition" % value)

    @staticmethod
    def _value(raw, kind, in_range=False):
        if kind == "str" and re.fullmatch(r"\d{4}-\d\d-\d\d \d\d:\d\d:\d\d", raw):
            return raw.replace(" ", "T") + "Z"
        if kind == "num" and not in_range and raw.startswith("-"):
            return "\\" + raw  # a bare -1 after the colon reads as a prohibited clause
        return raw if kind == "num" or in_range and kind == "str" and re.fullmatch(r"[\w:.+-]+", raw) else _quoted(raw)

    def _join_and(self, parts):
        return "(" + " AND ".join(parts) + ")"

    def _negate(self, inner):
        # PPL's comparison with a missing value is null, and so is its negation: a negated condition on one field keeps only the
        # documents that have it. (A negated group of several conditions keeps the documents that lack a field, as before.)
        one = re.match(r"([A-Za-z_@][\w.@]*):(?!\*$)", inner)
        return "(%s:* -%s)" % (one.group(1), inner) if one else "(*:* -%s)" % inner

    def _group(self, inner):
        return inner if inner.startswith("(") else "(" + inner + ")"  # an OR and an AND are written in parentheses already

    def _like(self, field, pattern):
        return "%s:/%s/" % (field, _regex_of_like(pattern))

    def _regex(self, field, pattern):
        return "%s:/%s/" % (field, _lucene_regex(pattern))

    def _null(self, field, is_null):
        return "(*:* -%s:*)" % field if is_null else "%s:*" % field

    def _query_string(self, fields, text):
        # OpenSearch's query_string splits plain words on white space and ORs them; only plain words are read here
        words = text.split()
        if not words or any(not re.fullmatch(r"[\w]+", w) for w in words):
            raise PplUntranslatable("query_string '%s' is not plain words" % text)
        one = "(" + " OR ".join(words) + ")"
        return "(" + " OR ".join("%s:%s" % (f, one) for f in fields) + ")"

    def _in(self, left, values):
        return "%s:(%s)" % (left, " OR ".join(_quoted(v) if not re.fullmatch(r"-?\d+(\.\d+)?", v) else
                                              "\\" + v if v.startswith("-") else v for v in values))

    def _compare(self, left, op, right, right_kind):
        if right_kind == "str" and left in self.date_fields and re.fullmatch(r"\d{4}-\d\d-\d\d", right):
            right += " 00:00:00"  # PPL reads a date as its midnight; Solr refuses a date without a time
        if right == "" and right_kind == "str":
            if op in ("!=", "<>"):
                return "%s:?*" % left  # at least one character
            raise PplUntranslatable("a comparison with the empty string other than != has no form here")
        if op == "=":
            return "%s:%s" % (left, self._value(right, right_kind))
        if op in ("!=", "<>"):
            return self._negate("%s:%s" % (left, self._value(right, right_kind)))
        v = self._value(right, right_kind, in_range=True)
        return {">": "%s:{%s TO *]", ">=": "%s:[%s TO *]", "<": "%s:[* TO %s}", "<=": "%s:[* TO %s]"}[op] % (left, v)


_AGG = re.compile(r"\s*(?P<fn>[a-z_]+)\s*\(\s*(?P<arg>length\([^()]*\)|[^()]*?)\s*\)\s*(?:as\s+(?P<alias>`[^`]+`|\w+))?\s*\Z", re.I)


_SPAN = re.compile(r"span\(\s*(`[^`]+`|[A-Za-z_@][\w.@]*)\s*,\s*(\d+)\s*([A-Za-z]+)\s*\)(?:\s+as\s+(`[^`]+`|\w+))?\Z", re.I)


class _Span(str):
    """A group key ``span(field, 5m) [as name]``: the field, the width in milliseconds and the name of the column."""

    def __new__(cls, text, field, millis, name):
        self = super().__new__(cls, text)
        self.field, self.millis, self.name = field, millis, name
        return self


def _plain_name(name):
    return name.strip().strip("`")


def _parse(query, integer_fields):
    """The parts of a PPL query: (collection, jinja, where as SQL, where as written, group, aggs, fields, sort, limit, offset)."""
    jinja = []

    def stash(m):
        jinja.append(m.group(0))
        return "JJ%dJJ" % (len(jinja) - 1)

    text = _JINJA.sub(stash, query)
    if re.search(r"\{%|__J_\d+__", text):
        raise PplUntranslatable("the query holds a Jinja2 condition")
    stages = [s.strip() for s in _split_top(text, "|")]
    head = re.fullmatch(r"source\s*=\s*(\S+)(?:\s+(?P<filter>.+))?", stages[0])
    if not head:
        raise PplUntranslatable("the query does not start with 'source = <index>'")
    collection = head.group(1)
    where, where_raw, group, aggs, fields, sort, limit, offset = [], [], [], None, None, [], None, None
    evals = {}
    if head.group("filter"):
        # a search after the source, `process.name=kernel` or `log.file.path="/var/log"`: a field equal to a value
        bare = re.fullmatch(r"(`[^`]+`|[A-Za-z_@][\w.@]*)\s*=\s*(\"[^\"]*\"|'[^']*'|[^\s'\"]+)", head.group("filter").strip().replace('\\"', '"'))
        if not bare:
            raise PplUntranslatable("the search '%s' after 'source = <index>' is not a field equal to a value" % head.group("filter")[:60])
        value = bare.group(2)
        if value[0] in "\"'":
            value = "'" + value[1:-1] + "'"
        elif not re.fullmatch(r"-?\d+(\.\d+)?", value):
            value = "'" + value + "'"
        condition = "%s = %s" % (bare.group(1), value)
        where.append(_Conditions(condition).parse())
        where_raw.append(condition)
    for stage in stages[1:]:
        word, _, rest = stage.partition(" ")
        word, rest = word.lower(), rest.strip()
        if word == "where":
            if aggs is not None:
                raise PplNeedsStream("a condition after stats filters the groups and has no form in Solr's SQL here")
            try:
                where.append(_Conditions(rest).parse())
            except PplNeedsStream as exc:
                where.append(_NEEDS_LUCENE(str(exc)))  # the SQL handler refuses it; the select handler and a streaming search read it as Lucene
            where_raw.append(rest)
        elif word == "eval":
            if aggs is not None:
                raise PplNeedsStream("an eval after stats has no form in Solr's SQL here")
            for assignment in (part.strip() for part in _split_top(rest, ",")):
                m = re.fullmatch(r"(\w+)\s*=\s*if\(\s*(`[^`]+`|[A-Za-z_@][\w.@]*)\s*(>=|<=|!=|=|>|<)\s*"
                                 r"(-?\d+(?:\.\d+)?)\s*,\s*(-?\d+(?:\.\d+)?)\s*,\s*(-?\d+(?:\.\d+)?)\s*\)", assignment, re.S)
                if not m:
                    case = _parse_case(assignment) or _parse_computed(assignment)
                    if case is None:
                        raise PplUntranslatable("the PPL command 'eval %s' has no form here: only name = if(field <op> number, number, number) or "
                                                "name = case(field <op> number [and ...], 'label', ...)" % assignment[:60])
                    evals[case[0]] = case[1]
                    continue
                evals[m.group(1)] = (normalize_field_name(_plain_name(m.group(2))), m.group(3), m.group(4), m.group(5), m.group(6))
        elif word == "stats":
            if aggs is not None:
                raise PplUntranslatable("a second stats")
            body, by = rest, ""
            nullable = re.match(r"bucket_nullable\s*=\s*(true|false)\s+", rest, re.I)
            drop_null_keys = bool(nullable) and nullable.group(1).lower() == "false"
            if nullable:
                rest = rest[nullable.end():]
                body = rest
            parts = re.split(r"\s+by\s+", rest, maxsplit=1, flags=re.I)
            if len(parts) == 2:
                body, by = parts
            aggs = []
            for item in _split_top(body, ","):
                m = _AGG.match(item)
                if not m:
                    raise PplUntranslatable("the aggregate '%s' has no form in Solr's SQL" % item.strip())
                fn, arg, alias = m.group("fn").lower(), m.group("arg"), m.group("alias")
                if alias:
                    alias = _plain_name(alias)
                pm = re.fullmatch(r"(`[^`]+`|[A-Za-z_@][\w.@]*)\s*,\s*(\d+(?:\.\d+)?)", arg)
                if fn in ("percentile", "percentile_approx", "perc") and pm:
                    aggs.append([fn, "PERCENTILE(%s, %s)" % (_column(pm.group(1)), pm.group(2)), alias])
                    continue
                length = re.fullmatch(r"length\(\s*(`[^`]+`|[A-Za-z_@][\w.@]*)\s*\)", arg)
                if fn == "avg" and length:
                    aggs.append([fn, "AVG_LENGTH(%s)" % _column(length.group(1)), alias])
                    continue
                shift = re.fullmatch(r"(`[^`]+`|[A-Za-z_@][\w.@]*)\s*([+-])\s*(\d+)", arg)
                if fn == "sum" and shift:
                    number = int(shift.group(3)) * (-1 if shift.group(2) == "-" else 1)
                    aggs.append([fn, "SUM_SHIFTED(%s, %d)" % (_column(shift.group(1)), number), alias])
                    continue
                if not re.fullmatch(r"`[^`]+`|[A-Za-z_@][\w.@]*|\*|", arg):
                    raise PplUntranslatable("the aggregate '%s' takes an expression, not a field" % item.strip())
                col = _column(arg) if arg and arg != "*" else None
                if fn == "count":
                    expr = "COUNT(*)" if col is None else "COUNT(%s)" % col
                elif fn in ("dc", "distinct_count") and col:
                    expr = "COUNT(DISTINCT %s)" % col
                elif fn in ("sum", "min", "max") and col:
                    expr = "%s(%s)" % (fn.upper(), col)
                elif fn == "avg" and col:
                    expr = "AVG(CAST(%s AS DOUBLE))" % col if _plain_name(arg) in integer_fields else "AVG(%s)" % col
                else:
                    raise PplUntranslatable("the aggregate '%s' has no form in Solr's SQL" % item.strip())
                aggs.append([fn, expr, alias])
            if by.strip():
                for g in _split_top(by, ","):
                    g = g.strip()
                    sp = _SPAN.match(g)
                    if sp:
                        unit = TIME_UNIT_MS.get(sp.group(3).lower() if sp.group(3) != "M" else "M")
                        if unit is None:
                            raise PplUntranslatable("the span unit '%s' is not a fixed width in milliseconds" % sp.group(3))
                        group.append(_Span(g, normalize_field_name(_plain_name(sp.group(1))), int(sp.group(2)) * unit,
                                           _plain_name(sp.group(4)) if sp.group(4) else "span"))
                        continue
                    if not re.fullmatch(r"`[^`]+`|[A-Za-z_@][\w.@]*", g):
                        raise PplUntranslatable("the group key '%s' is an expression" % g)
                    group.append(_column(g))
                    if drop_null_keys:
                        # bucket_nullable = false: a document without the key is in no bucket
                        where.append(_Conditions("isnotnull(%s)" % g).parse())
                        where_raw.append("isnotnull(%s)" % g)
        elif word == "sort":
            for item in _split_top(rest, ","):
                m = re.fullmatch(r"\s*([+-]?)\s*(`[^`]+`|[A-Za-z_@][\w.@]*)\s*", item)
                if not m:
                    raise PplUntranslatable("the sort key '%s' is an expression" % item.strip())
                sort.append((m.group(2), m.group(1) == "-"))
        elif word == "head":
            m = re.fullmatch(r"(\d+)(?:\s+from\s+(\d+))?", rest)
            if not m:
                raise PplUntranslatable("cannot read 'head %s'" % rest)
            limit, offset = int(m.group(1)), (int(m.group(2)) if m.group(2) else None)
        elif word == "fields":
            fields = [_column(f.strip()) for f in rest.split(",")]
            if any(not re.fullmatch(r"`[^`]+`|[A-Za-z_@][\w.@]*", f.strip()) for f in rest.split(",")):
                raise PplUntranslatable("fields takes names only")
        elif word == "bin" and re.search(r"\bbins\s*=", rest):
            raise PplUntranslatable("bin with bins=N on a time field is OpenSearch's auto_date_histogram (the SQL plugin pushes it down as one): "
                                    "the interval is chosen from the matched data while it aggregates, and Solr has no such aggregation; "
                                    "not ported, as the DSL operations that use it are not")
        elif word == "timechart":
            raise PplNeedsStream("the PPL command 'timechart' has no form in Solr's SQL here")
        elif word == "rex":
            raise PplNeedsStream("the PPL command 'rex' has no form in Solr's SQL here")
        elif word == "dedup":
            raise PplNeedsStream("the PPL command 'dedup' has no form in Solr's SQL here")
        else:
            raise PplUntranslatable("the PPL command '%s' has no form in Solr's SQL here" % word)

    return collection, jinja, where, where_raw, group, aggs, fields, sort, limit, offset, evals


def to_sql(query, integer_fields=()):
    """The Solr SQL statement for *query*, with the collection as written in the query, or raise PplUntranslatable.

    *integer_fields* are the names of the fields of an integer type that is not long: ``AVG`` over one is cast to DOUBLE.
    Returns (sql, collection) where the collection is a plain name or a Jinja2 expression.
    """
    collection, jinja, where, where_raw, group, aggs, fields, sort, limit, offset, evals = _parse(query, integer_fields)
    for condition in where:
        if isinstance(condition, _NEEDS_LUCENE):
            raise PplNeedsStream(str(condition))
    if any(isinstance(g, _Span) for g in group):
        raise PplNeedsStream("a group key span() has no form in Solr's SQL, which has no date truncation")
    if evals:
        raise PplNeedsStream("an eval has no form in Solr's SQL here")
    if any(expr.startswith("SUM_SHIFTED(") for _, expr, _ in aggs or []):
        raise PplNeedsStream("a sum of a field plus a number has no form in Solr's SQL here")
    for _, expr, _ in aggs or []:
        if expr.startswith("AVG_LENGTH("):
            raise PplNeedsStream("the aggregate 'avg(length(%s))' has no form in Solr's SQL" % expr[11:-1].strip("`"))
    if any(expr.startswith("PERCENTILE(") for _, expr, _ in (aggs or [])):
        raise PplNeedsStream("a percentile has no form in Solr's SQL")
    aliases = {}
    if aggs is not None:
        select = list(group)
        for fn, expr, alias in aggs:
            if alias is None and fn == "count" and expr == "COUNT(*)" and group:
                alias = "c"
            if alias:
                aliases[alias] = alias
                if fn == "count" and expr == "COUNT(*)":
                    aliases["count()"] = alias
                expr = "%s AS %s" % (expr, _column(alias))
            select.append(expr)
    else:
        if not fields:
            # the handler's SELECT * asks for every stored field and fails on a schema whose fields it cannot all export (big5, elb_logs)
            raise PplNeedsStream("a selection of every field has no stable form in Solr's SQL: name the fields")
        select = fields
    order = []
    for name, desc in sort:
        plain = _plain_name(name)
        key = _column(aliases[plain]) if plain in aliases else _column(name)
        order.append(key + (" DESC" if desc else " ASC" if len(sort) > 1 else ""))
    used = [e for e in select if e != "*"] + [k for k, _ in sort]
    if any(re.search(r"(?<![\w`])`?@", str(e)) for e in used):
        # Solr's fl parameter fails on a field list that starts with a field named @...: 'Error parsing fieldname: Expected identifier at
        # pos 0' (reproduced with a streaming expression and /select, without SQL). The handler puts a sorted or aggregated field first.
        raise PplNeedsStream("a field whose name starts with @ in the selection, a sort or an aggregate: Solr's fl parameter cannot "
                                "start with it")
    if group and not where and any(expr.startswith("COUNT(DISTINCT") for _, expr, _ in (aggs or [])):
        where.append("%s IS NOT NULL" % group[0])
    sql = "SELECT %s FROM %s" % (", ".join(select), "JJ_COLLECTION")
    if where:
        sql += " WHERE " + " AND ".join(where)
    if group:
        sql += " GROUP BY " + ", ".join(group)
    if order:
        sql += " ORDER BY " + ", ".join(order)
    if offset is not None:
        sql += " OFFSET %d FETCH NEXT %d ROWS ONLY" % (offset, limit)
    elif limit is not None:
        sql += " LIMIT %d" % limit
    elif aggs is None:
        sql += " LIMIT 100000"
    keys = [_plain_name(g) for g in group]
    if group and len(sort) > 1 and any(k in integer_fields for k in keys):
        # facet mode refuses a sort on several keys, and map_reduce throws 'cannot be cast to java.lang.Long' on a key of an integer type
        raise PplNeedsStream("a grouping by a field of an integer type sorted by several keys has no mode that Solr's SQL runs "
                                "(facet refuses the sort, map_reduce fails on the key)")
    # a sort on several keys is refused in facet mode, so there it is map_reduce

    mode = "map_reduce" if group and (len(sort) > 1 or (len(group) > 1 and not any(k in integer_fields for k in keys))) else None
    if mode and limit is None and offset is None:
        # map_reduce returns 100 rows of a grouping that has no LIMIT, silently: 9,306 groups came back as 100
        sql += " LIMIT 100000"
    return sql, collection, jinja, mode, offset is not None and bool(group)


def _stream_parts(query, integer_fields):
    collection, jinja, where, where_raw, group, aggs, fields, sort, limit, offset, evals = _parse(query, integer_fields)
    return collection, jinja, where_raw, group, aggs, fields, sort, limit, offset, evals


def _fl(names):
    """A field list for a streaming ``search``: Solr's fl parser fails on a name that starts with @ when a comma follows it."""
    names = list(dict.fromkeys(names))
    odd = [n for n in names if not re.fullmatch(r"[A-Za-z_][\w.-]*", n)]
    if len(odd) > 1:
        raise PplUntranslatable("more than one field whose name is not a plain identifier in one field list: %s" % ", ".join(odd))
    return ",".join([n for n in names if n not in odd] + odd)


class _Case:
    """``eval name = case(cond, value, ... [else value])``: each condition is ``field <op> number`` joined by ``and``; a value is a
    quoted label or a field. A document that meets no condition and has no ``else`` has no label."""

    def __init__(self, arms, default=None):
        self.arms = arms  # [([(field, op, number), ...], (is_field, value)), ...]
        self.default = default

    @property
    def fields(self):
        """The fields a document must have. With an ``else`` there are none: a missing one makes its condition false."""
        if self.default is not None:
            return []
        return list(dict.fromkeys(f for conds, _ in self.arms for f, _, _ in conds))

    @property
    def reads(self):
        values = [value for _, value in self.arms] + ([self.default] if self.default else [])
        conditions = [f for conds, _ in self.arms for f, _, _ in conds]
        return list(dict.fromkeys(conditions + [name for is_field, name in values if is_field]))


_CASE_TERM = re.compile(r"(`[^`]+`|[A-Za-z_@][\w.@]*)\s*(>=|<=|>|<|=)\s*(-?\d+(?:\.\d+)?)")


def _case_value(text):
    """(is_field, the label or the field) of what an arm of ``case`` gives, or None."""
    literal = re.fullmatch(r"'([^']*)'", text.strip())
    if literal:
        return False, literal.group(1)
    if re.fullmatch(_EVAL_FIELD, text.strip()) and text.strip().lower() not in ("true", "false", "null"):
        return True, normalize_field_name(_plain_name(text.strip()))
    return None


def _parse_case(rest):
    """(name, _Case) of ``name = case(...)``, or None if it is not one this reads."""
    m = re.fullmatch(r"(\w+)\s*=\s*case\((.*)\)", rest.strip(), re.S | re.I)
    if not m:
        return None
    items, default = [part.strip() for part in _split_top(m.group(2), ",")], None
    last = re.fullmatch(r"(.*?)\s+else\s+('[^']*'|[^\s']+)", items[-1], re.S | re.I)
    if last:
        items[-1], default = last.group(1), _case_value(last.group(2))
        if default is None:
            return None
    if len(items) % 2:
        return None
    arms = []
    for condition, value in zip(items[::2], items[1::2]):
        terms = []
        for part in re.split(r"\s+and\s+", condition, flags=re.I):
            term = _CASE_TERM.fullmatch(part.strip())
            if not term:
                return None
            terms.append((normalize_field_name(_plain_name(term.group(1))), term.group(2), term.group(3)))
        given = _case_value(value)
        if given is None:
            return None
        arms.append((terms, given))
    return (m.group(1), _Case(arms, default)) if arms else None


class _Computed:
    """``eval name = a / 1000.0``, ``a + b`` or ``minute(t)``: a value computed per document in a streaming ``select``."""

    def __init__(self, fields, expression, summable, reads=None):
        self.fields, self.expression, self.summable = fields, expression, summable
        self.reads = fields if reads is None else reads

    @property
    def present(self):
        """1 for a document that has every field, 0 for one that does not: PPL's value is null there."""
        missing = ["isNull(%s)" % f for f in self.fields]
        return "if(%s,0,1)" % (missing[0] if len(missing) == 1 else "or(%s)" % ",".join(missing))


_EVAL_FIELD = r"(`[^`]+`|[A-Za-z_@][\w.@]*)"
_OPERATORS = {"+": "add", "-": "sub", "*": "mult", "/": "div"}


def _alias(name):
    """A PPL column name such as ``ClientIP - 1`` as a name a streaming expression can take."""
    return name if re.fullmatch(r"\w+", name) else re.sub(r"\W+", "_", name).strip("_")


def _parse_computed(rest):
    """(name, _Computed) of an ``eval`` of a number, one arithmetic operation or the minute of a date, or None."""
    name = r"(\w+|`[^`]+`)\s*=\s*"
    constant = re.fullmatch(name + r"(\d+)", rest.strip())
    if constant:
        # a bare number in select() reads as the name of a field, which no document has
        return _plain_name(constant.group(1)), _Computed([], "val(%s)" % constant.group(2), False)
    m = re.fullmatch(name + r"(?:minute\(\s*%s\s*\)|extract\(\s*minute\s+from\s+%s\s*\))" % (_EVAL_FIELD, _EVAL_FIELD), rest.strip(), re.I)
    if m:
        field = normalize_field_name(_plain_name(m.group(2) or m.group(3)))
        return _plain_name(m.group(1)), _Computed([field], "floor(mod(div(epoch(%s),60000),60))" % field, False)
    renamed = re.fullmatch(name + _EVAL_FIELD, rest.strip())
    if renamed and renamed.group(2).lower() not in ("true", "false", "null"):
        field = normalize_field_name(_plain_name(renamed.group(2)))
        return _plain_name(renamed.group(1)), _Computed([], field, False, reads=[field])
    m = re.fullmatch(name + r"%s\s*([-+*/])\s*(?:%s|(\d+(?:\.\d+)?))" % (_EVAL_FIELD, _EVAL_FIELD), rest.strip())
    if not m:
        return None
    left, op, right, number = m.group(2), m.group(3), m.group(4), m.group(5)
    fields = [normalize_field_name(_plain_name(f)) for f in (left, right) if f]
    if op == "/" and (right or not float(number)):
        return None  # a zero or missing divisor gives null in PPL and fails the whole request here
    computed = _Computed(list(dict.fromkeys(fields)), None, True)
    # if() evaluates both of its branches, and div() of a missing value fails the request
    value = "%s(coalesce(%s,0),%s)" % (_OPERATORS[op], fields[0], "coalesce(%s,0)" % fields[-1] if right else number)
    missing = ["isNull(%s)" % f for f in computed.fields]
    # sum() skips a null, so a document without a field adds nothing
    computed.expression = "if(%s,0,%s)" % (missing[0] if len(missing) == 1 else "or(%s)" % ",".join(missing), value)
    return _plain_name(m.group(1)), computed


_EVAL_FUNCTIONS = {">=": "gteq", ">": "gt", "<=": "lteq", "<": "lt", "=": "eq"}


def _case_expression(name, case):
    """Nested ``if`` of a streaming ``select``: the first arm whose conditions hold gives the value (a label is a double-quoted string:
    a single-quoted one is read as a field name, which no document has)."""
    def value(given):
        return given[1] if given[0] else _stream_quoted(given[1])

    def test(field, op, number):
        if case.default is None:
            return "%s(%s,%s)" % (_EVAL_FUNCTIONS[op], field, number)
        # a comparison with a missing value fails the request: it takes a number for which the condition is false
        step = {"=": 1, ">": 0, ">=": -1, "<": 0, "<=": 1}[op]
        false = (float(number) if "." in number else int(number)) + step
        return "%s(coalesce(%s,%s),%s)" % (_EVAL_FUNCTIONS[op], field, false, number)

    out = '"null"' if case.default is None else value(case.default)
    for conds, given in reversed(case.arms):
        tests = [test(*cond) for cond in conds]
        out = "if(%s,%s,%s)" % (tests[0] if len(tests) == 1 else "and(%s)" % ",".join(tests), value(given), out)
    return "%s as %s" % (out, name)


def _eval_expression(name, spec):
    if isinstance(spec, _Computed):
        return "%s as %s" % (spec.expression, name)
    if isinstance(spec, _Case):
        return _case_expression(name, spec)
    field, op, number, yes, no = spec
    # a comparison with a missing value fails the request, and if() evaluates it whatever the outer test says; PPL takes the else value
    value = "coalesce(%s,%s)" % (field, number)
    if op == "!=":
        test = "if(eq(%s,%s),%s,%s)" % (value, number, no, yes)
    else:
        test = "if(%s(%s,%s),%s,%s)" % (_EVAL_FUNCTIONS[op], value, number, yes, no)
    return "if(isNull(%s),%s,%s) as %s" % (field, no, test, name)


def _facet(q, keys, aggs, sort_names, limit, spans, evals):
    """A ``facet`` expression: the metrics a stream ``rollup`` has no form of, such as a percentile. Buckets of a missing key do not exist."""
    if spans:
        raise PplUntranslatable("a percentile by a time span needs the window of the data, which the query does not hold")
    if evals:
        raise PplUntranslatable("a percentile next to an eval has no form here")
    if any(key in _OPTIONAL_KEYS for key in keys):
        raise PplUntranslatable("a percentile by a field that some documents lack has no form here: a facet would drop their group")
    metrics, names = [], {}
    for fn, expr, alias in aggs:
        m = re.fullmatch(r"PERCENTILE\((.+), ([\d.]+)\)", expr)
        if m:
            metric = "per(%s,%s)" % (normalize_field_name(_plain_name(m.group(1))), m.group(2))
        else:
            distinct = re.fullmatch(r"COUNT\(DISTINCT (.+)\)", expr)
            m = distinct or re.fullmatch(r"(COUNT|SUM|MIN|MAX|AVG)\((\*|`?[^`()]+`?)\)|AVG\(CAST\((.+) AS DOUBLE\)\)", expr)
            if not m:
                raise PplUntranslatable("the aggregate %s has no facet metric here" % expr)
            if distinct:
                metric = "countDist(%s)" % normalize_field_name(_plain_name(distinct.group(1)))
            elif m.group(3):
                metric = "avg(%s)" % normalize_field_name(_plain_name(m.group(3)))
            else:
                metric = "%s(%s)" % (m.group(1).lower(), "*" if m.group(2) == "*" else normalize_field_name(_plain_name(m.group(2))))
        metrics.append(metric)
        names[alias or ("count()" if fn == "count" else metric)] = metric
    order = []
    for name, desc in sort_names:
        target = names.get(name) or (name if name in keys else None)
        if target is None:
            raise PplUntranslatable("the sort key '%s' is neither a group key nor an aggregate" % name)
        order.append("%s %s" % (target, "desc" if desc else "asc"))
    if not order:
        if limit is not None:
            raise PplUntranslatable("a head without a sort has no facet form")
        order = ["%s asc" % keys[0]]
    return 'facet(JJ_COLLECTION, q=%s, buckets=%s, bucketSorts=%s, bucketSizeLimit=%d, %s)' % (
        _stream_quoted(q), _stream_quoted(",".join(keys)), _stream_quoted(",".join(order)), limit if limit is not None else -1, ", ".join(metrics))


def _flag_facet(q, keys, aggs, evals, having, sort_names, limit, date_fields):
    """A percentile next to ``sum(flag)``, where ``flag = if(field <op> number, 1, 0)``, and a condition after ``stats``: a ``facet`` for the
    metrics, and for each flag a second one that counts the documents the condition matches, joined by the group keys. Both are sorted
    again by the streaming comparator, which the join reads them by. Returns None for what this does not read."""
    columns, metrics, joins, names = list(keys), [], [], {}
    for fn, expr, alias in aggs:
        if not alias or alias in keys:
            return None
        flag = re.fullmatch(r"SUM\((`?[^`()]+`?)\)", expr)
        name = normalize_field_name(_plain_name(flag.group(1))) if flag else None
        if name in evals:
            spec = evals[name]
            if not isinstance(spec, tuple) or (spec[3], spec[4]) != ("1", "0"):
                return None
            joins.append((alias, _LuceneConditions("%s %s %s" % spec[:3], date_fields).parse()))
            columns.append("coalesce(%s,0) as %s" % (alias, alias))
        else:
            percentile = re.fullmatch(r"PERCENTILE\((.+), ([\d.]+)\)", expr)
            plain = re.fullmatch(r"(COUNT|SUM|MIN|MAX|AVG)\((\*|`?[^`()]+`?)\)", expr)
            if percentile:
                metric = "per(%s,%s)" % (normalize_field_name(_plain_name(percentile.group(1))), percentile.group(2))
            elif plain:
                argument = "*" if plain.group(2) == "*" else normalize_field_name(_plain_name(plain.group(2)))
                metric = "%s(%s)" % (plain.group(1).lower(), argument)
            else:
                return None
            metrics.append(metric)
            columns.append("%s as %s" % (metric, alias))
        names[alias] = alias
    if not metrics:
        return None
    order = []
    for name, desc in sort_names:
        if name not in names and name not in keys:
            return None
        order.append("%s %s" % (name, "desc" if desc else "asc"))

    def grouped(absent):
        """The joined rows of the documents that lack the keys *absent*, which no bucket of a ``facet`` holds."""
        present = [key for key in keys if key not in absent]
        by_present = _stream_quoted(",".join("%s asc" % key for key in present))

        def facet(query, wanted):
            return "facet(JJ_COLLECTION, q=%s, buckets=%s, bucketSorts=%s, bucketSizeLimit=-1, %s)" % (
                _stream_quoted(query), _stream_quoted(",".join(present)), by_present, ", ".join(wanted))

        lacking = ["-%s:*" % key for key in absent]
        base = " AND ".join(([] if q == "*:*" else ["(%s)" % q]) + lacking) if lacking else q
        stream = "sort(%s, by=%s)" % (facet(base, metrics), by_present)
        for alias, condition in joins:
            matching = condition if base == "*:*" else "(%s) AND %s" % (base, condition)
            counted = "select(%s, %s, count(*) as %s)" % (facet(matching, ["count(*)"]), ", ".join(present), alias)
            stream = "leftOuterJoin(%s, sort(%s, by=%s), on=%s)" % (stream, counted, by_present, _stream_quoted(",".join(present)))
        missing = ['if(isNull(%s),"NULL",%s) as %s' % (key, key, key) for key in absent]
        return "select(%s, %s)" % (stream, ", ".join([c for c in columns if c not in absent] + missing))

    optional = [key for key in keys if key in _OPTIONAL_KEYS]
    if optional and (not order or len(optional) == len(keys)):
        return None
    subsets = [[key for bit, key in enumerate(optional) if mask >> bit & 1] for mask in range(2 ** len(optional))]
    streams = [grouped(absent) for absent in subsets]
    if len(streams) > 1:
        by_order = _stream_quoted(",".join(order))
        stream = "merge(%s, on=%s)" % (", ".join("sort(%s, by=%s)" % (s, by_order) for s in streams), by_order)
    else:
        stream = streams[0]
    for condition in having:
        m = re.fullmatch(r"(`[^`]+`|\w+)\s*(>=|<=|>|<|=)\s*(\d+(?:\.\d+)?)", condition.strip())
        if not m or _plain_name(m.group(1)) not in names:
            return None
        stream = "having(%s, %s(%s,%s))" % (stream, _EVAL_FUNCTIONS[m.group(2)], _plain_name(m.group(1)), m.group(3))
    if order:
        stream = "sort(%s, by=%s)" % (stream, _stream_quoted(",".join(order)))
    if limit is not None:
        if not order:
            return None
        stream = "top(n=%d, %s, sort=%s)" % (limit, stream, _stream_quoted(",".join(order)))
    return stream


def _shifted_sums(q, aggs, evals, date_fields, sort, limit):
    """``sum(f + 1) as a, sum(f + 2) as b`` as ``sum(f)`` and ``count(*)`` over the documents that have the field: the sum of ``f + n`` is
    the sum of ``f`` plus ``n`` for each of them. Only sums of one field are read, since the query is narrowed to it."""
    parts = [re.fullmatch(r"SUM_SHIFTED\((.+), (-?\d+)\)|SUM\((.+)\)", expr) for _, expr, _ in aggs]
    if not all(parts) or sort or limit is not None:
        raise PplUntranslatable("sums of a field plus a number are read only when every aggregate is a sum of the same field")
    fields = {normalize_field_name(_plain_name(m.group(1) or m.group(3))) for m in parts}
    field = fields.pop()
    if fields or field in evals or field in date_fields:
        raise PplUntranslatable("sums of a field plus a number are read only when every aggregate is a sum of the same field")
    has = "%s:*" % field
    q = "(%s) AND %s" % (q, has) if q != "*:*" else has
    total = "sum(%s)" % field
    columns = ["%s as %s" % (total if not m.group(2) or m.group(2) == "0" else "add(%s,mult(%s,count(*)))" % (total, m.group(2)), alias)
               # a column without a name gets a short one: the expression is the URL of the request
               for i, (m, (_, _, alias)) in enumerate(zip(parts, aggs))
               for alias in [alias or "s%d" % i]]
    return "select(stats(JJ_COLLECTION, q=%s, %s, count(*)), %s)" % (_stream_quoted(q), total, ", ".join(columns))


def _stages(query):
    """The commands of a PPL query; a Jinja2 expression keeps its ``|``."""
    jinja = []

    def stash(m):
        jinja.append(m.group(0))
        return "__ppl_jinja_%d__" % (len(jinja) - 1)

    parts = [part.strip() for part in _split_top(_JINJA.sub(stash, query), "|")]
    return [re.sub(r"__ppl_jinja_(\d+)__", lambda m: jinja[int(m.group(1))], part) for part in parts]


def _dedup_stream(stages):
    """``sort ... | dedup a, b | fields ... [| sort ...] [| head n]``: the first document of each combination in the order of the first sort.

    ``unique`` keeps the first tuple of each run, so the search is ordered by the keys and then by that sort. PPL's dedup drops a document
    that lacks a key, so the query keeps the documents that have them all."""
    at = next(i for i, stage in enumerate(stages) if stage.split(" ", 1)[0].lower() == "dedup")
    names = stages[at].partition(" ")[2]
    if not re.fullmatch(r"\s*(`[^`]+`|[A-Za-z_@][\w.@]*)(\s*,\s*(`[^`]+`|[A-Za-z_@][\w.@]*))*\s*", names):
        raise PplUntranslatable("dedup with a number or an option has no form here")
    keys = [normalize_field_name(_plain_name(k)) for k in names.split(",")]
    before, after = stages[:at], stages[at + 1:]
    words = [stage.split(" ", 1)[0].lower() for stage in after]
    if words[:1] != ["fields"] or words[1:] not in ([], ["sort"], ["head"], ["sort", "head"]):
        raise PplUntranslatable("only 'fields', then 'sort' and 'head', are read after a dedup")
    if any(stage.split(" ", 1)[0].lower() not in ("where", "sort") for stage in before[1:]):
        raise PplUntranslatable("only 'where' and 'sort' are read before a dedup")
    collection, jinja, _, where_raw, _, _, _, first, _, _, _ = _parse(" | ".join(before), ())
    _, _, _, _, _, _, fields, last, limit, offset, _ = _parse(" | ".join([before[0]] + after), ())
    if offset is not None:
        raise PplUntranslatable("'head N from M' has no streaming form")
    wanted = [normalize_field_name(_plain_name(f)) for f in fields]
    first = [(normalize_field_name(_plain_name(n)), desc) for n, desc in first]
    last = [(normalize_field_name(_plain_name(n)), desc) for n, desc in last] or first or [(k, False) for k in keys]

    def order(pairs):
        return ",".join("%s %s" % (name, "desc" if desc else "asc") for name, desc in pairs)

    q = " AND ".join([_LuceneConditions(w).parse() for w in where_raw] + ["%s:*" % k for k in keys])
    searched = [(k, False) for k in keys] + [(n, desc) for n, desc in first if n not in keys]
    search = 'search(JJ_COLLECTION, q=%s, fl=%s, sort=%s, qt="/export")' % (
        _stream_quoted(q), _stream_quoted(_fl(wanted + [n for n, _ in searched + last])), _stream_quoted(order(searched)))
    unique = "unique(%s, over=%s)" % (search, _stream_quoted(",".join(keys)))
    if limit is None:
        return "sort(%s, by=%s)" % (unique, _stream_quoted(order(last))), collection, jinja, []
    return "top(n=%d, %s, sort=%s)" % (limit, unique, _stream_quoted(order(last))), collection, jinja, []


def _derived(text, columns):
    """``round(a * 100.0 / b, 4)`` over the columns of a ``stats`` as streaming evaluators. PPL's division by zero is null."""
    refused = PplUntranslatable("the expression '%s' after stats has no form here" % text.strip()[:60])
    tokens = re.findall(r"\s*(\d+(?:\.\d+)?|\w+|[-+*/(),])", text)
    if "".join(tokens) != re.sub(r"\s", "", text):
        raise refused
    tokens.append(None)

    def take(expected=None):
        token = tokens.pop(0)
        if expected and token != expected:
            raise refused
        return token

    def value():
        token = take()
        if token == "(":
            inner = total()
            take(")")
            return inner
        if token == "round" and tokens[0] == "(":
            take("(")
            inner = total()
            take(",")
            digits = take()
            take(")")
            if not digits or not digits.isdigit():
                raise refused
            return "precision(%s,%s)" % (inner, digits)
        if token and re.fullmatch(r"\d+(\.\d+)?", token):
            return token
        if token in columns:
            return columns[token]
        raise refused

    def product():
        out = value()
        while tokens[0] in ("*", "/"):
            if take() == "*":
                out = "mult(%s,%s)" % (out, value())
            else:
                by = value()
                # if() evaluates both of its branches, so the division itself must not see a zero
                out = 'if(eq(%s,0),"null",div(%s,if(eq(%s,0),1,%s)))' % (by, out, by, by)
        return out

    def total():
        out = product()
        while tokens[0] in ("+", "-"):
            out = "%s(%s,%s)" % ("add" if take() == "+" else "sub", out, product())
        return out

    out = total()
    if tokens != [None]:
        raise refused
    return out


_GAP_UNITS = (("DAY", 86400000), ("HOUR", 3600000), ("MINUTE", 60000), ("SECOND", 1000))


def _count_window(q, span, windowed):
    """The ``start`` and ``end`` of a ``timeseries`` that counts what *q* matches by *span*, or None where rows could fall outside it.

    A range with both ends in the query gives them: the start is put on a multiple of the span, as PPL's buckets are. With no range on
    the field, the window parameters of the workload stand for the data, if it has them (*windowed*)."""
    field = re.escape(span.field)
    if span.millis % 1000 or " OR " in q or "-" + span.field + ":" in q:
        return None
    lower = re.findall(r"(?<![\w.@])%s:[\[{](\d{4}-[\d:T.-]+Z) TO \*\]" % field, q)
    upper = re.findall(r"(?<![\w.@])%s:\[\* TO (\d{4}-[\d:T.-]+Z)[\]}]" % field, q)
    if len(lower) == 1 and len(upper) == 1:
        millis = int(datetime.fromisoformat(lower[0].replace("Z", "+00:00")).timestamp() * 1000)
        first = datetime.fromtimestamp((millis - millis % span.millis) / 1000, timezone.utc)
        return first.strftime("%Y-%m-%dT%H:%M:%SZ"), upper[0]
    # /DAY is a multiple of the span only for a span that divides a day
    if not lower and not upper and windowed and 86400000 % span.millis == 0:
        return "JJ_START/DAY", "JJ_END"
    return None


def _timeseries(q, span, aggs, sort_names, limit, evals, window=("JJ_START/DAY", "JJ_END")):
    """Metrics by a time span as a ``timeseries`` expression. *window* is its ``start`` and ``end``; ``JJ_START`` and ``JJ_END`` stand for
    the workload parameters. Intervals with no documents are dropped, as PPL returns none."""
    if evals:
        raise PplUntranslatable("a percentile next to an eval has no form here")
    unit = next(((name, width) for name, width in _GAP_UNITS if span.millis % width == 0), None)
    if unit is None:
        raise PplUntranslatable("a span under a second has no timeseries form")
    metrics = []
    for _, expr, _ in aggs:
        percentile = re.fullmatch(r"PERCENTILE\((.+), ([\d.]+)\)", expr)
        other = re.fullmatch(r"(COUNT|SUM|MIN|MAX|AVG)\((\*|`?[^`()]+`?)\)|AVG\(CAST\((.+) AS DOUBLE\)\)", expr)
        if percentile:
            metrics.append("per(%s,%s)" % (normalize_field_name(_plain_name(percentile.group(1))), percentile.group(2)))
        elif other:
            fn = "avg" if other.group(3) else other.group(1).lower()
            arg = other.group(3) or other.group(2)
            metrics.append("%s(%s)" % (fn, arg if arg == "*" else normalize_field_name(_plain_name(arg))))
        else:
            raise PplUntranslatable("the aggregate %s has no timeseries metric here" % expr)
    if any(name not in (span.name, span.field) for name, _ in sort_names) or (limit is not None and not sort_names):
        raise PplUntranslatable("a time series is sorted by its time only")
    descending = bool(sort_names) and sort_names[0][1]
    if "count(*)" not in metrics:
        metrics.append("count(*)")
    series = ('timeseries(JJ_COLLECTION, q=%s, field=%s, start="%s", end="%s", gap="+%d%s", format="yyyy-MM-dd HH:mm:ss", %s)'
              % (_stream_quoted(q), _stream_quoted(span.field), window[0], window[1], span.millis // unit[1], unit[0], ", ".join(metrics)))
    kept = "having(%s, gt(count(*),0))" % series
    by = _stream_quoted("%s %s" % (span.field, "desc" if descending else "asc"))
    if limit is not None:
        return "top(n=%d, %s, sort=%s)" % (limit, kept, by)
    return "sort(%s, by=%s)" % (kept, by) if descending else kept


# The fields that some documents of the workload lack among those its statements group, which a ``facet`` would leave out of the answer.
_OPTIONAL_KEYS = ()


def set_optional_keys(keys):
    global _OPTIONAL_KEYS
    _OPTIONAL_KEYS = tuple(keys)


def _fold_series(rolled, q, field):
    """PPL's ``timechart`` keeps the ten series with the most documents and adds the rest up as ``OTHER``; a series of no value stays
    ``NULL``. Every label becomes a string, since the joins and the sorts cannot compare a number with one of these."""
    label = 'concat(%s,"") as %s' % (field, field)
    by_field = _stream_quoted("%s asc" % field)
    totals = "facet(JJ_COLLECTION, q=%s, buckets=%s, bucketSorts=%s, bucketSizeLimit=%d, count(*))" % (
        _stream_quoted(q), _stream_quoted(field), _stream_quoted("count(*) desc"), _TIMECHART_SERIES)
    kept = "sort(select(%s, %s, val(1) as kept), by=%s)" % (totals, label, by_field)
    named = "sort(select(%s, span, %s, count(*) as series_count), by=%s)" % (rolled, label, by_field)
    labelled = 'select(leftOuterJoin(%s, %s, on=%s), span, if(isNull(kept),if(eq(%s,"NULL"),"NULL","OTHER"),%s) as %s, series_count)' % (
        named, kept, field, field, field, field)
    return 'select(hashRollup(%s, over=%s, sum(series_count)), span, %s, sum(series_count) as count)' % (
        labelled, _stream_quoted("span,%s" % field), field)


_TIMECHART_SERIES = 10


def _timechart(stage):
    """``timechart span=1h count() by f`` as the ``stats`` it is; ``_fold_series`` then folds the series beyond the tenth into OTHER."""
    m = re.fullmatch(r"timechart\s+span\s*=\s*(\d+\w+)\s+count\(\)\s+by\s+(`[^`]+`|[A-Za-z_@][\w.@]*)", stage.strip(), re.I)
    if not m:
        raise PplUntranslatable("only 'timechart span=N count() by field' is read")
    return "stats count() by span(`@timestamp`, %s), %s" % (m.group(1), m.group(2))


_REX_SUFFIX = re.compile(r'''rex\s+field\s*=\s*(`[^`]+`|[A-Za-z_@][\w.@]*)\s+"(?:\[([.:;,|#])\]|\\{1,2}([.|]))'''
                         r'''\(\?<(\w+)>\[([A-Za-z0-9_\-]+)\]\+\)\$"''')


def _rex_suffix(stages):
    """(the stages without it, {name: _Computed}, Lucene conditions) for ``rex`` of the text after the last delimiter,
    ``"[.](?<ext>[a-z]+)$"``, followed by the ``where`` that drops the documents without a match. Any other ``rex`` stays and is refused."""
    for at, stage in enumerate(stages[:-1]):
        m = _REX_SUFFIX.fullmatch(stage.replace('\\"', '"'))
        if not m:
            continue
        field, delimiter, name, chars = normalize_field_name(_plain_name(m.group(1))), m.group(2) or m.group(3), m.group(4), m.group(5)
        word, _, condition = stages[at + 1].partition(" ")
        terms = {re.sub(r"\s+", "", term).lower() for term in re.split(r"\s+and\s+", condition.strip(), flags=re.I)}
        drops = "isnotnull(%s)" % name.lower()
        if word.lower() != "where" or drops not in terms or terms - {drops, "%s!=''" % name.lower()} or re.match("[%s]" % chars, delimiter):
            continue
        split = 'valueAt(rev(split(%s,"[%s]")),0)' % (field, delimiter)
        return (stages[:at] + stages[at + 2:], {name: _Computed([], split, False, reads=[field])},
                ["%s:/.*[%s][%s]+/" % (field, delimiter, chars)])
    return stages, {}, []


def to_stream(query, integer_fields=(), numeric_fields=None, date_fields=(), windowed=False):
    """(streaming expression, collection, jinja, sort keys left out) for *query*, ``JJ_COLLECTION`` standing for the collection, or raise
    PplUntranslatable.

    A streaming ``search`` over ``/export`` takes the fields and the sort in the order the query gives them, so it runs what the SQL handler
    cannot: a field named ``@...`` in the selection, and a grouping by an integer field with a sort on several keys. Two things differ from
    PPL. ``hashRollup`` reports a missing group key as the string ``NULL``, and ``sort`` throws ``Long cannot be cast to String`` when it
    reaches a tie between such a key and a number, so a numeric group key is left out of the sort (equal counts then come in Solr's order).
    ``min`` and ``max`` of a date field go through ``epoch()``, since the metric reads numbers only; the answer is milliseconds since the epoch.
    """
    numeric = set(integer_fields) if numeric_fields is None else set(numeric_fields)
    timechart = any(stage.split(" ", 1)[0].lower() == "timechart" for stage in _stages(query))
    stages = [_timechart(stage) if stage.split(" ", 1)[0].lower() == "timechart" else stage for stage in _stages(query)]
    words = [stage.split(" ", 1)[0].lower() for stage in stages]
    if "dedup" in words:
        return _dedup_stream(stages)
    stages, extracted, matches = _rex_suffix(stages)
    words = [stage.split(" ", 1)[0].lower() for stage in stages]
    after, having = [], []
    if "stats" in words:
        at = words.index("stats")
        after = [stage.partition(" ")[2] for stage, word in zip(stages[at:], words[at:]) if word == "eval"]
        having = [stage.partition(" ")[2] for stage, word in zip(stages[at:], words[at:]) if word == "where"]
        stages = [stage for i, (stage, word) in enumerate(zip(stages, words)) if i < at or word not in ("eval", "where")]
    collection, jinja, where_raw, group, aggs, fields, sort, limit, offset, evals = _stream_parts(" | ".join(stages), integer_fields)
    evals.update(extracted)
    if not sort and (aggs is None or limit is not None):
        raise PplUntranslatable("a streaming top needs a sort")
    q = " AND ".join([_LuceneConditions(w, date_fields).parse() for w in where_raw] + matches) or "*:*"
    spans = {g.name: g for g in group if isinstance(g, _Span)}
    keys = [g.name if isinstance(g, _Span) else normalize_field_name(_plain_name(g)) for g in group]
    case_keys = [k for k in keys if isinstance(evals.get(k), _Case)]
    # a column such as `ClientIP - 1` takes a plain name in the expression
    renamed = {k: _alias(k) for k in evals}
    evals = {renamed[k]: v for k, v in evals.items()}
    keys = [renamed.get(k, k) for k in keys]
    computed_keys = [k for k in keys if isinstance(evals.get(k), _Computed)]
    if any(k in evals and k not in case_keys + computed_keys for k in keys):
        raise PplUntranslatable("a grouping by this eval has no streaming form here")
    case_fields = list(dict.fromkeys(f for k in case_keys + computed_keys for f in evals[k].fields))
    read_fields = list(dict.fromkeys(f for k in case_keys + computed_keys for f in evals[k].reads))
    # a renamed numeric field is still a number for the sort
    numeric |= {k for k in computed_keys if evals[k].expression in numeric}
    sort_names = [(normalize_field_name(_plain_name(n)), desc) for n, desc in sort]
    sort_names = [(renamed.get(name, name), desc) for name, desc in sort_names]
    n = limit if limit is not None else 100000
    if offset is not None:
        if aggs is None or not group or spans or any(expr.startswith(("PERCENTILE(", "COUNT(DISTINCT ")) for _, expr, _ in aggs):
            raise PplUntranslatable("'head N from M' has a streaming form only after a count, sum, min, max or avg by group keys")
        n += offset
    if spans:
        # epoch() fails on a document without the field, so the query keeps the documents that have it
        q = "(%s) AND %s" % (q, " AND ".join("%s:*" % s.field for s in spans.values())) if q != "*:*" else " AND ".join("%s:*" % s.field for s in spans.values())
    if case_fields:
        # the labels are computed from the fields, which a document without them cannot give: the query keeps the documents that have them
        has = " AND ".join("%s:*" % f for f in case_fields)
        q = "(%s) AND %s" % (q, has) if q != "*:*" else has
    if aggs is None:
        if evals:
            raise PplUntranslatable("an eval in a selection has no form here: its column would be missing")
        if not fields:
            raise PplUntranslatable("a selection of every field has no stable form: name the fields")
        wanted = [normalize_field_name(_plain_name(f)) for f in fields]
        order = ",".join("%s %s" % (name, "desc" if desc else "asc") for name, desc in sort_names)
        inner = 'search(JJ_COLLECTION, q=%s, fl=%s, sort=%s, qt="/export")' % (_stream_quoted(q), _stream_quoted(_fl(wanted + [s for s, _ in sort_names])), _stream_quoted(order))
        return "top(n=%d, %s, sort=%s)" % (n, inner, _stream_quoted(order)), collection, jinja, []
    if not group and any(expr.startswith("SUM_SHIFTED(") for _, expr, _ in aggs):
        return _shifted_sums(q, aggs, evals, date_fields, sort, limit), collection, jinja, []
    # a stats without a group key over an eval, or followed by one, is a rollup over one constant key
    one_group = not group and (after or any(re.search(r"\((%s)\)" % "|".join(map(re.escape, evals)), expr) for _, expr, _ in aggs or [] if evals))
    if one_group and (sort or limit is not None):
        raise PplUntranslatable("a sort or a head after an aggregate without a group key has no streaming form")
    if not group and not one_group:
        metrics = []
        for _, expr, _ in aggs:
            m = re.fullmatch(r"(COUNT|SUM|MIN|MAX)\((\*|`?[^`()]+`?)\)", expr)
            arg = None if not m else ("*" if m.group(2) == "*" else normalize_field_name(_plain_name(m.group(2))))
            if not m or arg in evals or arg in date_fields:
                raise PplUntranslatable("an aggregate without a group key has no streaming form here except count, sum, min and max of a field")
            metrics.append("%s(%s)" % (m.group(1).lower(), arg))
        if limit is not None or sort:
            raise PplUntranslatable("a sort or a head after an aggregate without a group key has no streaming form")
        return "stats(JJ_COLLECTION, q=%s, %s)" % (_stream_quoted(q), ", ".join(metrics)), collection, jinja, []
    if (group and (having or evals) and not after and offset is None and not spans and not any(k in evals for k in keys)
            and any(expr.startswith("PERCENTILE(") for _, expr, _ in aggs)):
        joined = _flag_facet(q, keys, aggs, evals, having, sort_names, limit, date_fields)
        if joined:
            return joined, collection, jinja, []
    if having and (not group or any(expr.startswith(("PERCENTILE(", "COUNT(DISTINCT ")) for _, expr, _ in aggs)):
        raise PplUntranslatable("a condition after this stats has no streaming form here")
    if after and (one_group is False and not group or any(expr.startswith(("PERCENTILE(", "COUNT(DISTINCT ", "AVG(")) for _, expr, _ in aggs)):
        raise PplUntranslatable("an eval after this stats has no streaming form here")
    if any(expr.startswith(("PERCENTILE(", "COUNT(DISTINCT ")) for _, expr, _ in aggs):
        if len(spans) == 1 and len(keys) == 1:
            return _timeseries(q, next(iter(spans.values())), aggs, sort_names, limit, evals), collection, jinja, []
        return _facet(q, keys, aggs, sort_names, limit, spans, evals), collection, jinja, []
    # a count by a time span alone is what a range facet computes: Solr counts where the documents are and none are exported
    if (len(spans) == 1 and len(keys) == 1 and not evals and not having and not after
            and all(expr == "COUNT(*)" for _, expr, _ in aggs)
            and all(name in (keys[0], next(iter(spans.values())).field) for name, _ in sort_names) and (limit is None or sort_names)):
        span = next(iter(spans.values()))
        window = _count_window(q, span, windowed)
        if window:
            return _timeseries(q, span, aggs, sort_names, limit, evals, window), collection, jinja, []
    metrics, names, metric_fields, epochs, used_evals = [], {}, [], {}, {}
    present, averages = [], {}
    for fn, expr, alias in aggs:
        length = re.fullmatch(r"AVG_LENGTH\((.+)\)", expr)
        if length:
            field = normalize_field_name(_plain_name(length.group(1)))
            value, count = field + "_length", field + "_present"
            # split(x,"") has one element more than x has characters; the functions fail on a missing value
            present.append('if(isNull(%s),0,sub(length(split(coalesce(%s,"-"),"")),1)) as %s' % (field, field, value))
            present.append("if(isNull(%s),0,1) as %s" % (field, count))
            column = _alias(alias or "avg_length_%s" % field)
            averages[column] = "if(gt(sum(%s),0),div(sum(%s),if(gt(sum(%s),0),sum(%s),1)),\"null\") as %s" % (count, value, count, count, column)
            metrics.extend(["sum(%s)" % value, "sum(%s)" % count])
            names[alias or "avg(length(%s))" % field] = column
            metric_fields.append(field)
            continue
        mean = re.fullmatch(r"AVG\(CAST\((.+) AS DOUBLE\)\)|AVG\((`?[^`()]+`?)\)", expr)
        if mean:
            field = normalize_field_name(_plain_name(mean.group(1) or mean.group(2)))
            computed = evals.get(field) if isinstance(evals.get(field), _Computed) and evals[field].summable else None
            if (field in evals and computed is None) or field in date_fields:
                raise PplUntranslatable("an average of an eval or of a date field has no streaming form here")
            # the rollup's avg divides by every document of the group, PPL's by those that have the field
            value, count = field + "_value", field + "_present"
            present.append("%s as %s" % (computed.expression if computed else "coalesce(%s,0)" % field, value))
            present.append("%s as %s" % (computed.present if computed else "if(isNull(%s),0,1)" % field, count))
            column = alias or "avg_%s" % field
            # if() evaluates both of its branches, so the division itself must not see a zero
            averages[column] = "if(gt(sum(%s),0),div(sum(%s),if(gt(sum(%s),0),sum(%s),1)),\"null\") as %s" % (count, value, count, count, column)
            metrics.extend(["sum(%s)" % value, "sum(%s)" % count])
            names[alias or "avg(%s)" % field] = column
            metric_fields.extend(computed.fields if computed else [field])
            continue
        m = re.fullmatch(r"(COUNT|SUM|MIN|MAX)\((\*|`?[^`()]+`?)\)", expr)
        if not m:
            raise PplUntranslatable("the aggregate %s has no streaming metric here" % expr)
        arg = "*" if m.group(2) == "*" else normalize_field_name(_plain_name(m.group(2)))
        if arg in evals:
            if isinstance(evals[arg], _Case):
                raise PplUntranslatable("an aggregate of a case() has no streaming form here")
            if isinstance(evals[arg], _Computed) and (not evals[arg].summable or m.group(1) != "SUM"):
                raise PplUntranslatable("%s of this eval has no streaming form here" % m.group(1).lower())
            if m.group(1) not in ("SUM", "MIN", "MAX"):
                raise PplUntranslatable("%s of an eval has no streaming form here" % m.group(1).lower())
            used_evals[arg] = evals[arg]
            metrics.append("%s(%s)" % (m.group(1).lower(), arg))
            names[(alias or "%s(%s)" % (fn, arg))] = metrics[-1]
            continue
        if arg in date_fields:
            if m.group(1) not in ("MIN", "MAX"):
                raise PplUntranslatable("%s of a date field has no streaming form" % m.group(1).lower())
            epochs[arg] = "ts_" + re.sub(r"\W", "_", arg).strip("_")
            metric = "%s(%s)" % (m.group(1).lower(), epochs[arg])
        else:
            metric = "%s(%s)" % (m.group(1).lower(), arg)
        metrics.append(metric)
        names[(alias or ("count()" if fn == "count" else metric))] = metric
        if arg != "*":
            metric_fields.append(arg)
    columns = {}
    if averages:
        # the averages need a select after the rollup, which reads a bare count(*) or sum(f) as a function call: every metric gets a name
        helpers = {"sum(%s)" % name.rsplit(" ", 1)[1] for name in present}
        given = {metric: name for name, metric in names.items() if metric not in averages}
        for metric in dict.fromkeys(metrics):
            if metric not in helpers:
                label = given.get(metric, metric)
                columns[metric] = label if re.fullmatch(r"\w+", label) else re.sub(r"\W+", "_", metric).strip("_")
        names = {name: columns.get(metric, metric) for name, metric in names.items()}
    real = [k for k in keys if k not in spans and k not in case_keys + computed_keys]
    flagged = [k for k in real if offset is not None and k in numeric and k in [name for name, _ in sort_names]]
    order_parts, left_out = [], []
    for name, desc in sort_names:
        target = names.get(name)
        if target is None and name in keys:
            # which rows a page holds depends on the order of the ties, so a page keeps every key of the sort
            if name in numeric and name not in spans and offset is None:
                left_out.append(name)
                continue
            target = name
        if target is None:
            raise PplUntranslatable("the sort key '%s' is neither a group key nor an aggregate" % name)
        order_parts.append("%s %s" % (target, "desc" if desc else "asc"))
    if sort and not order_parts:
        raise PplUntranslatable("the sort is on numeric group keys only, which a streaming sort cannot take")
    # a missing numeric key is the string NULL, which a sort cannot compare with a number: a flag before the key keeps them apart. The
    # key is not rewritten, since an evaluator turns a long into a double and two keys past 2^53 into one
    order_parts = [part for entry in order_parts for part in
                   (["%s_set %s" % tuple(entry.split(" ")), entry] if entry.split(" ")[0] in flagged else [entry])]
    order = ",".join(order_parts)
    filters = []
    for condition in having:
        m = re.fullmatch(r"(`[^`]+`|\w+)\s*(>=|<=|>|<|=)\s*(\d+(?:\.\d+)?)", condition.strip())
        metric = names.get(_plain_name(m.group(1))) if m else None
        if metric is None:
            raise PplUntranslatable("only a condition of one aggregate against a number is read after stats")
        filters.append("%s(%s,%s)" % (_EVAL_FUNCTIONS[m.group(2)], metric, m.group(3)))
    constant = []
    if one_group:
        used = metric_fields + [f for v in used_evals.values() for f in (v.fields if isinstance(v, _Computed) else [v[0]])]
        if not used:
            raise PplUntranslatable("an eval after a stats that reads no field has no streaming form here")
        keys, constant, first = ["all_rows"], ["val(1) as all_rows"], used[0]
    else:
        first = real[0] if real else next(iter(spans.values())).field if spans else (case_fields + read_fields)[0]
    # Sorted by every group key, the stream is read one group at a time (rollup); hashRollup and sort() hold all the groups, which a key
    # that is nearly one per document does not fit in the heap. /export cannot sort by a computed key, and it sorts a missing number as 0.
    by_keys = not one_group and not flagged and keys == real and not any(k in numeric and k in _OPTIONAL_KEYS for k in keys)
    search = 'search(JJ_COLLECTION, q=%s, fl=%s, sort=%s, qt="/export")' % (
        _stream_quoted(q),
        _stream_quoted(_fl(real + [s.field for s in spans.values()] + case_fields + read_fields + metric_fields
                          + [f for v in used_evals.values() for f in (v.fields if isinstance(v, _Computed) else [v[0]])])),
        _stream_quoted(",".join("%s asc" % k for k in keys) if by_keys else "%s asc" % first))
    if epochs or spans or used_evals or case_keys or computed_keys or present or constant or flagged:
        search = "select(%s, %s)" % (search, ", ".join(list(dict.fromkeys(real + [m for m in metric_fields if m not in epochs]))
                                                         + ["if(isNull(%s),0,1) as %s_set" % (k, k) for k in flagged]
                                                         + ["epoch(%s) as %s" % (f, a) for f, a in epochs.items()]
                                                         + [_eval_expression(n, v) for n, v in used_evals.items()]
                                                         + [_eval_expression(k, evals[k]) for k in case_keys + computed_keys]
                                                         + list(dict.fromkeys(present)) + constant
                                                         + ["mult(floor(div(epoch(%s),%d)),%d) as %s" % (s.field, s.millis, s.millis, s.name)
                                                            for s in spans.values()]))
    rolled = "%s(%s, over=%s, %s)" % ("rollup" if by_keys else "hashRollup", search, _stream_quoted(",".join(keys + ["%s_set" % k for k in flagged])),
        ", ".join(dict.fromkeys(metrics)))
    if averages:
        rolled = "select(%s, %s)" % (rolled, ", ".join(keys + ["%s as %s" % pair for pair in columns.items()] + list(averages.values())))
    for condition in filters:
        rolled = "having(%s, %s)" % (rolled, condition)
    if timechart:
        if filters or order or limit is not None or after or len(keys) != 2:
            raise PplUntranslatable("only a timechart with nothing after it is read")
        return _fold_series(rolled, q, keys[1]), collection, jinja, []
    # top() orders and keeps the first n itself
    if order and not (by_keys and limit is not None):
        rolled = "sort(%s, by=%s)" % (rolled, _stream_quoted(order))
    if limit is not None:
        rolled = "top(n=%d, %s, sort=%s)" % (n, rolled, _stream_quoted(order))
    if after:
        # the columns take their PPL names here, after the sort, which reads them by the metric names
        given = {metric: name for name, metric in names.items() if name != "count()"}
        labels = {metric: given.get(metric, "count" if metric == "count(*)" else re.sub(r"\W+", "_", metric).strip("_"))
                  for metric in dict.fromkeys(metrics)}
        columns = {labels[metric]: metric for metric in labels}
        selected = ([] if one_group else keys) + ["%s as %s" % pair for pair in labels.items()]
        for item in after:
            name, _, text = item.partition("=")
            columns[name.strip()] = _derived(text, columns)
            selected.append("%s as %s" % (columns[name.strip()], name.strip()))
        rolled = "select(%s, %s)" % (rolled, ", ".join(selected))
    return rolled, collection, jinja, left_out


def to_select(query, integer_fields=()):
    """(query string of a /select request, collection, jinja) for a selection of every field, or raise PplUntranslatable.

    The SQL handler's ``SELECT *`` fails on a schema it cannot export whole, and a streaming ``search`` needs the fields named; the select
    handler returns the stored fields of the documents, as PPL does.
    """
    collection, jinja, where, where_raw, group, aggs, fields, sort, limit, offset, evals = _parse(query, integer_fields)
    if aggs is not None or fields:
        raise PplUntranslatable("only a selection of every field is written for the select handler")
    if evals:
        raise PplUntranslatable("an eval in a selection has no form here: its column would be missing")
    q = " AND ".join(_LuceneConditions(w).parse() for w in where_raw) or "*:*"
    params = [("q", q)]
    if sort:
        params.append(("sort", ",".join("%s %s" % (normalize_field_name(_plain_name(n)), "desc" if desc else "asc") for n, desc in sort)))
    params.append(("rows", str(limit if limit is not None else SELECT_ROWS)))
    if offset is not None:
        params.append(("start", str(offset)))
    return params, collection, jinja


def statement(query, integer_fields=()):
    """(collection expression as Jinja2 text, SQL text) for a PPL query."""
    sql, collection, jinja, _mode, _dropped = to_sql(query, integer_fields)
    m = re.fullmatch(r"JJ(\d+)JJ", collection)
    if m:
        collection = jinja[int(m.group(1))].replace("index_name", "collection_name")
    else:
        collection = "{{ collection_name | default('%s') }}" % collection
    return collection, sql.replace("JJ_COLLECTION", "JJCOLLJJ")


def _collection_text(collection, jinja):
    m = re.fullmatch(r"JJ(\d+)JJ", collection)
    if m:
        return jinja[int(m.group(1))].replace("index_name", "collection_name")
    return "{{ collection_name | default('%s') }}" % collection


# the one regular expression that is read as a group key: the host of a URL, without a leading "www."
_HOST_PATTERN = r"^https?://(?:www\.)?([^/]+)/.*$"


def _host_groups(query):
    """(streaming expression, collection, jinja) of the query that groups URLs by their host, or None for any other query.

    ``<field> != '' | eval k = regexp_replace(<field>, <the host pattern>, '\\1') | stats avg(length(<field>)) as l, count() as c,
    min(<field>) by k | where c > N | sort - l | head M``

    ``min`` of a stream reads numbers only, so the smallest value of each host is the first row of the rows sorted by host and value,
    and it is joined to the metrics of the hosts that pass the condition. No evaluator replaces by a regular expression: the host is
    the third part of the value split at "/", and "www." is put before it so that the split which removes it always finds one.
    """
    stages = _stages(query)
    if len(stages) != 7:
        return None
    source, condition, evaluated, stats, having, sort, head = stages
    where = re.fullmatch(r"(?:where\s+)?(\w+)\s*!=\s*''", condition)
    if not where:
        return None
    field = where.group(1)
    name = re.fullmatch(r"eval\s+(\w+)\s*=\s*regexp_replace\(\s*%s\s*,\s*'([^']*)'\s*,\s*'\\1'\s*\)" % field, evaluated)
    if not name or name.group(2) != _HOST_PATTERN:
        return None
    key = name.group(1)
    metrics = re.fullmatch(r"stats\s+avg\(\s*length\(\s*%s\s*\)\s*\)\s+as\s+(\w+)\s*,\s*count\(\)\s+as\s+(\w+)\s*,\s*min\(\s*%s\s*\)\s+by\s+%s"
                           % (field, field, key), stats)
    if not metrics:
        return None
    average, count = metrics.groups()
    more = re.fullmatch(r"where\s+%s\s*>\s*(\d+)" % count, having)
    limit = re.fullmatch(r"head\s+(\d+)", head)
    if not more or not limit or not re.fullmatch(r"sort\s+-\s*%s" % average, sort):
        return None
    collection, jinja = _parse(source, ())[:2]
    host = 'valueAt(split(concat(%s,"/a/b/c"),"/"),2)' % field
    stripped = 'valueAt(split(concat("www.",%s),"^www[.](www[.](?=.))?"),1)' % host
    keyed = 'select(search(JJ_COLLECTION, q="%s:?*", fl="%s", sort="%s asc", qt="/export"), %s, %%sif(matches(%s,%s),%s,%s) as %s)' % (
        field, field, field, field, field, _stream_quoted("^https?://[^/]+/.*$"), stripped, field, key)
    measured = keyed % ("sub(length(split(%s,\"\")),1) as length_of, " % field)
    totals = 'having(rollup(sort(%s, by="%s asc"), over="%s", count(*), avg(length_of)), gt(count(*),%s))' % (measured, key, key, more.group(1))
    smallest = 'unique(sort(%s, by="%s asc, %s asc"), over="%s")' % (keyed % "", key, field, key)
    joined = 'hashJoin(%s, hashed=sort(%s, by="%s asc"), on="%s")' % (smallest, totals, key, key)
    columns = "select(%s, %s, avg(length_of) as %s, count(*) as %s, %s as min_%s)" % (joined, key, average, count, field, field)
    return 'top(n=%s, %s, sort="%s desc")' % (limit.group(1), columns, average), collection, jinja


def request(query, integer_fields=(), numeric_fields=None, date_fields=(), window=("REPLACE_WITH_START", "REPLACE_WITH_END")):
    """(the path of the raw request, a note or None) for a PPL query: ``/solr/<collection>/sql?stmt=...``, or, for a statement the handler
    cannot run, ``/solr/<collection>/stream?expr=...``."""
    hosts = _host_groups(query)
    if hosts:
        expr, collection, jinja = hosts
        collection = _collection_text(collection, jinja)
        path = "/solr/%s/stream?expr=%s" % (collection, collection.join(quote_plus(part) for part in expr.split("JJ_COLLECTION")))
        return path, ("Written as a streaming expression, since neither Solr's SQL nor a stream replaces by a regular expression: the host "
                      "is split out of the value, and the smallest value of each host is the first row of the rows sorted by host and value. "
                      "The rows of the collection are sorted in the memory of one node, twice. The columns keep the PPL names, and "
                      "min(field) is min_field.")
    try:
        sql, collection, jinja, mode, offset_on_group = to_sql(query, integer_fields)
    except PplNeedsStream as sql_refusal:
        try:
            selected = None
            try:
                # a selection of every field is the select handler's: the SQL handler's SELECT * fails on some schemas, and a Lucene
                # condition such as query_string has no SQL form at all
                selected = to_select(query, integer_fields)
            except PplUntranslatable:
                if "every field" in str(sql_refusal):
                    raise
            if selected is not None:
                params, collection, jinja = selected
                collection = _collection_text(collection, jinja)
                path = "/solr/%s/select?%s&fl=*" % (collection, "&".join("%s=%s" % (k, quote_plus(v)) for k, v in params))
                return path, "Written for Solr's select handler, which returns the stored fields as PPL's selection of every field does."
            expr, collection, jinja, left_out = to_stream(query, integer_fields, numeric_fields, date_fields,
                                                          windowed="REPLACE_WITH" not in window[0] + window[1])
        except PplUntranslatable as exc:
            raise PplUntranslatable("%s; a streaming expression was tried too and refused: %s" % (sql_refusal, exc))
        collection = _collection_text(collection, jinja)
        path = "/solr/%s/stream?expr=%s" % (collection, collection.join(quote_plus(part) for part in expr.split("JJ_COLLECTION")))
        path = path.replace("JJ_START", window[0]).replace("JJ_END", window[1])
        if " as series_count)" in expr:
            return path, ("Written as a streaming expression over /export, since Solr's SQL cannot run this statement (%s). As PPL's "
                          "timechart does, it keeps the ten series with the most documents and adds the rest up as OTHER. The columns are "
                          "span, the field and count, and a missing value of the field is the series NULL." % sql_refusal)
        if "leftOuterJoin(" in expr:
            absent = ("A document that lacks one of %s is grouped under NULL by a second facet; one that lacks another group key is in "
                      "no group." % ", ".join(_OPTIONAL_KEYS) if "merge(" in expr else "A document that lacks a group key is in no group.")
            return path, ("Written as a streaming expression, since Solr's SQL cannot run this statement (%s): a facet for the metrics, "
                          "joined with a filtered count for each sum of a condition. The columns keep the PPL aliases. %s"
                          % (sql_refusal, absent))
        note = ("Written as a streaming expression%s, since Solr's SQL cannot run this statement (%s). The columns are named after "
                "the Solr metrics, such as count(*), not after the PPL aliases, and a missing group key is the string NULL."
                % ("" if "timeseries(" in expr else " over /export", sql_refusal))
        if "per(" in expr:
            note += (" A percentile is Solr's t-digest estimate: on a group of a few hundred values at p99 it can lie far from OpenSearch's, "
                     "which returned the exact nearest-rank value there (0.262 against Solr's 1.36 on a group of 182).")
        page = re.search(r"\|\s*head\s+(\d+)\s+from\s+(\d+)", query)
        if page:
            note += (" A stream has no skip: the request returns the first %d rows, and the page the query asks for is the last %s."
                     % (int(page.group(1)) + int(page.group(2)), page.group(1)))
        if left_out:
            note += " The sort leaves out the numeric group keys %s, which Solr's sort cannot compare with NULL; equal counts come in Solr's order." % ", ".join(left_out)
        return path, note
    collection, sql = statement(query, integer_fields)
    path = "/solr/%s/sql?stmt=%s" % (collection, quote_plus(sql).replace("JJCOLLJJ", collection))
    if mode:
        path += "&aggregationMode=" + mode
    note = None
    if offset_on_group:
        note = ("Solr 10.1.0 drops OFFSET on an aggregation without an error, so until that is fixed this request returns the first page "
                "instead of the page that starts at the offset; with the defect fixed the same statement returns the OpenSearch page.")
    return path, note


def path(query, integer_fields=()):
    """The path of the raw request for a PPL query."""
    return request(query, integer_fields)[0]
