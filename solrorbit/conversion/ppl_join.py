# SPDX-License-Identifier: Apache-2.0
#
# The OpenSearch Contributors require contributions made to
# this file be licensed under the Apache-2.0 license or a
# compatible open source license.
"""PPL over several collections (joins, subqueries, expressions in aggregates) as one Solr streaming expression.

A query is parsed into a tree, its conditions are sorted into the ones a collection's own query answers, the equalities that join
two collections and the rest, and the streams are put together with ``hashJoin``, ``outerHashJoin``, ``hashRollup``, ``having``
and ``select``. The largest collection is read as a stream and the others are held in memory (``hashed=``), chosen by the
document counts of the corpora. Anything not read here is refused with ``PplJoinUntranslatable``, never dropped.
"""
import datetime
import decimal
import itertools
import re
from urllib.parse import quote_plus


class PplJoinUntranslatable(ValueError):
    pass


def _refuse(message, *args):
    raise PplJoinUntranslatable(message % args if args else message)


_JINJA = re.compile(r"\{\{.*?\}\}")
_TOKEN = re.compile(r"""\s*(?:(?P<tick>`[^`]*`)|(?P<str>'(?:[^'\\]|\\.)*')|(?P<num>\d+(?:\.\d+)?|\.\d+)|(?P<id>[A-Za-z_@][\w@]*(?:\.[A-Za-z_@]\w*)*)"""
                    r"""|(?P<op>!=|<>|<=|>=|=|<|>|\(|\)|\[|\]|,|\||\+|-|\*|/))""")


def _tokens(text):
    out, pos, text = [], 0, text.strip()
    while pos < len(text):
        m = _TOKEN.match(text, pos)
        if not m or m.end() == pos:
            _refuse("cannot read '%s' of the PPL query", text[pos:pos + 20])
        pos = m.end()
        out.append((m.lastgroup, m.group(m.lastgroup)))
    return out


_COMMANDS = {"join", "inner", "left", "where", "eval", "stats", "sort", "head", "fields"}
_AGGREGATES = {"count", "sum", "avg", "min", "max", "distinct_count", "dc"}


class _Query:
    def __init__(self, source, alias):
        self.source, self.alias = source, alias  # a table name or a _Query
        self.steps = []


class _Parser:
    def __init__(self, text):
        self.tokens, self.at = _tokens(text), 0

    def peek(self, n=0):
        return self.tokens[self.at + n] if self.at + n < len(self.tokens) else (None, None)

    def word(self, n=0):
        kind, value = self.peek(n)
        return value.lower() if kind == "id" else value

    def take(self, expected=None):
        kind, value = self.peek()
        if kind is None or expected is not None and self.word() != expected:
            _refuse("cannot read the PPL query at '%s' (expected %s)", value, expected)
        self.at += 1
        return value

    def accept(self, word):
        if self.word() == word:
            self.at += 1
            return True
        return False

    # -- commands

    def query(self):
        if self.accept("source"):
            self.take("=")
        source, alias = self.relation()
        query = _Query(source, alias)
        while self.accept("|"):
            query.steps.append(self.command())
        return query

    def relation(self):
        if self.accept("["):
            source = self.query()
            self.take("]")
        else:
            source = self.take()
        alias = self.take() if self.accept("as") else None
        return source, alias

    def command(self):
        word = self.word()
        if word not in _COMMANDS:
            _refuse("the PPL command '%s' has no form over several collections here", word)
        self.at += 1
        if word in ("join", "inner", "left"):
            kind = "inner"
            if word == "inner":
                self.take("join")
            elif word == "left":
                kind = "left"
                self.accept("outer")
                self.take("join")
            named = None
            while self.word() in ("left", "right") and self.peek(1)[1] == "=":
                side = self.word()
                self.at += 2
                name = self.take()
                if side == "right":
                    named = name
            self.take("on")
            condition = self.expression()
            source, alias = self.relation()
            return ("join", kind, condition, source, alias or named)
        if word == "where":
            return ("where", self.expression())
        if word == "eval":
            assignments = []
            while True:
                name = self.name()
                self.take("=")
                assignments.append((name, self.expression()))
                if not self.accept(","):
                    return ("eval", assignments)
        if word == "stats":
            aggregates = []
            while True:
                function = self.take().lower()
                if function not in _AGGREGATES:
                    _refuse("the aggregate '%s' has no form here", function)
                self.take("(")
                argument = None if self.word() == ")" else self.expression()
                self.take(")")
                label = self.name() if self.accept("as") else None
                aggregates.append(("distinct_count" if function == "dc" else function, argument, label))
                if not self.accept(","):
                    break
            keys = []
            if self.accept("by"):
                keys.append(self.name())
                while self.accept(","):
                    keys.append(self.name())
            return ("stats", aggregates, keys)
        if word == "sort":
            keys = []
            while True:
                descending = self.accept("-")
                if not descending:
                    self.accept("+")
                keys.append((self.name(), descending))
                if not self.accept(","):
                    return ("sort", keys)
        if word == "head":
            number = int(self.take())
            if self.word() == "from":
                _refuse("'head N from M' has no form over several collections here")
            return ("head", number)
        names = [self.name()]
        while self.accept(","):
            names.append(self.name())
        return ("fields", names)

    def name(self):
        kind, value = self.peek()
        if kind not in ("id", "tick"):
            _refuse("a field name was expected at '%s'", value)
        self.at += 1
        return value.strip("`")

    # -- expressions: or, and, not, comparison, sum, product, atom

    def expression(self):
        parts = [self.conjunction()]
        while self.accept("or"):
            parts.append(self.conjunction())
        return parts[0] if len(parts) == 1 else ("or", parts)

    def conjunction(self):
        parts = [self.negation()]
        while self.accept("and"):
            parts.append(self.negation())
        return parts[0] if len(parts) == 1 else ("and", parts)

    def negation(self):
        if self.accept("not"):
            return ("not", self.negation())
        return self.comparison()

    def comparison(self):
        if self.word() == "exists" and self.peek(1)[1] == "[":
            self.at += 2
            sub = self.query()
            self.take("]")
            return ("exists", sub)
        left = self.sum()
        word = self.word()
        if word in ("=", "!=", "<>", "<", "<=", ">", ">="):
            self.at += 1
            if self.accept("["):
                sub = self.query()
                self.take("]")
                return ("cmp", "!=" if word == "<>" else word, left, ("sub", sub))
            return ("cmp", "!=" if word == "<>" else word, left, self.sum())
        if word == "between":
            self.at += 1
            low = self.sum()
            self.take("and")
            return ("and", [("cmp", ">=", left, low), ("cmp", "<=", left, self.sum())])
        negated = False
        if word == "not" and self.word(1) == "in":
            self.at += 1
            word, negated = "in", True
        if word == "in":
            self.at += 1
            if self.accept("["):
                sub = self.query()
                self.take("]")
                found = ("insub", left, sub)
            else:
                self.take("(")
                values = [self.sum()]
                while self.accept(","):
                    values.append(self.sum())
                self.take(")")
                found = ("or", [("cmp", "=", left, value) for value in values])
            return ("not", found) if negated else found
        return left

    def sum(self):
        value = self.product()
        while self.word() in ("+", "-"):
            value = _fold(("arith", self.take(), value, self.product()))
        return value

    def product(self):
        value = self.atom()
        while self.word() in ("*", "/"):
            value = _fold(("arith", self.take(), value, self.atom()))
        return value

    def atom(self):
        kind, value = self.peek()
        if kind == "num":
            self.at += 1
            return ("lit", decimal.Decimal(value))
        if kind == "str":
            self.at += 1
            return ("lit", value[1:-1].replace("\\'", "'"))
        if value == "-":
            self.at += 1
            return _fold(("arith", "-", ("lit", decimal.Decimal(0)), self.atom()))
        if value == "(":
            self.at += 1
            inner = self.expression()
            self.take(")")
            return inner
        if kind == "tick":
            self.at += 1
            return ("col", value.strip("`"))
        if kind != "id":
            _refuse("cannot read '%s' in an expression", value)
        if self.peek(1)[1] != "(":
            self.at += 1
            return ("col", value)
        function = value.lower()
        self.at += 2
        if function == "case":
            arms, default = [], None
            while True:
                condition = self.expression()
                self.take(",")
                arms.append((condition, self.expression()))
                if self.accept("else"):
                    default = self.expression()
                    break
                if not self.accept(","):
                    break
            self.take(")")
            return ("case", arms, default)
        arguments = []
        while self.word() != ")":
            if self.accept("interval"):
                amount = self.sum()
                arguments.append(("interval", amount, self.take().lower()))
            else:
                arguments.append(self.expression())
            if not self.accept(","):
                break
        self.take(")")
        if function == "date" and len(arguments) == 1:
            return ("date", _date(arguments[0]))
        if function in ("date_add", "date_sub") and len(arguments) == 2 and arguments[1][0] == "interval":
            return ("date", _shift(_date(arguments[0]), arguments[1], -1 if function == "date_sub" else 1))
        if function == "like" and len(arguments) >= 2 and arguments[1][0] == "lit":
            return ("like", arguments[0], arguments[1][1])
        if function == "year" and len(arguments) == 1:
            return ("year", arguments[0])
        if function == "substring" and len(arguments) == 3 and arguments[1] == ("lit", 1) and arguments[2][0] == "lit":
            return ("prefix", arguments[0], int(arguments[2][1]))
        _refuse("the function '%s' has no form here", function)


def _fold(node):
    """Arithmetic of two numbers as one number, in decimal: .06 - 0.01 is 0.05."""
    _, op, left, right = node
    if left[0] == right[0] == "lit" and isinstance(left[1], decimal.Decimal) and isinstance(right[1], decimal.Decimal):
        a, b = left[1], right[1]
        return ("lit", a + b if op == "+" else a - b if op == "-" else a * b if op == "*" else a / b)
    return node


def _date(node):
    if node[0] == "date":
        return node[1]
    if node[0] == "lit" and isinstance(node[1], str) and re.fullmatch(r"\d{4}-\d\d-\d\d", node[1]):
        return datetime.date.fromisoformat(node[1])
    _refuse("a date written as 'yyyy-mm-dd' was expected")


def _shift(date, interval, sign):
    _, amount, unit = interval
    if amount[0] != "lit":
        _refuse("an interval of a number that is not written out has no form here")
    n = sign * int(amount[1])
    if unit == "day":
        return date + datetime.timedelta(days=n)
    if unit in ("month", "year"):
        months = date.year * 12 + date.month - 1 + n * (12 if unit == "year" else 1)
        if date.day > 28:
            _refuse("a month added to the %dth has no form here", date.day)
        return date.replace(year=months // 12, month=months % 12 + 1)
    _refuse("the interval unit '%s' has no form here", unit)


def _walk(node):
    """Every node of an expression, subqueries left closed."""
    yield node
    if node[0] in ("and", "or"):
        children = node[1]
    elif node[0] == "not":
        children = [node[1]]
    elif node[0] == "cmp":
        children = [node[2], node[3]]
    elif node[0] == "arith":
        children = [node[2], node[3]]
    elif node[0] == "case":
        children = [part for arm in node[1] for part in arm] + ([node[2]] if node[2] else [])
    elif node[0] in ("like", "year", "prefix", "insub"):
        children = [node[1]]
    else:
        children = []
    for child in children:
        yield from _walk(child)


def _columns(node):
    return [n[1] for n in _walk(node) if n[0] == "col"]


def _has_subquery(node):
    return any(n[0] in ("sub", "exists", "insub") for n in _walk(node))


def _conjuncts(node):
    if node[0] == "and":
        return [c for part in node[1] for c in _conjuncts(part)]
    return [node]


def _factor(node):
    """``(a and x) or (a and y)`` as ``a`` and ``x or y``."""
    if node[0] != "or":
        return [node]
    branches = [_conjuncts(branch) for branch in node[1]]
    common = [c for c in branches[0] if all(c in other for other in branches[1:])]
    if not common:
        return [node]
    rest = []
    for branch in branches:
        left = [c for c in branch if c not in common]
        if not left:
            return common
        rest.append(left[0] if len(left) == 1 else ("and", left))
    return common + [("or", rest)]


def _quoted(value):
    return '"%s"' % value.replace("\\", "\\\\").replace('"', '\\"')


def _stream_quoted(value):
    return '"%s"' % value.replace('"', '\\"')


def _wildcard(pattern):
    return "".join("*" if ch == "%" else "?" if ch == "_" or ch == " " else "\\" + ch if ch in '+-&|!(){}[]^"~*?:\\/' else ch
                   for ch in pattern)


def _regex(pattern):
    return "".join(".*" if ch == "%" else "." if ch == "_" else re.escape(ch) if not ch.isalnum() and ch != " " else ch for ch in pattern)


def _number(value):
    text = format(value, "f")
    return text.rstrip("0").rstrip(".") if "." in text else text


class _Stream:
    """A streaming expression and the columns it gives: {name: type}."""

    def __init__(self, expr, columns, rows):
        self.expr, self.columns, self.rows = expr, columns, rows


class _Leaf:
    """A collection, or a subquery, as one of the relations a block joins."""

    def __init__(self, alias, columns, rows, table=None, stream=None):
        self.alias, self.table, self.stream, self.rows = alias, table, stream, rows
        self.columns = columns  # {name as the query says it: type}
        self.names = {name: name for name in columns}  # the name in the streams
        self.queries, self.filters, self.having, self.semi = [], [], [], []


class _Planner:
    def __init__(self, catalog):
        self.catalog = catalog
        self.counter = itertools.count()

    def fresh(self, prefix):
        return "%s%d" % (prefix, next(self.counter))

    # -- expressions over a stream

    def value(self, node, scope):
        """A streaming evaluator for *node*, over the columns *scope* maps names to."""
        kind = node[0]
        if kind == "col":
            return scope.name(node[1])
        if kind == "lit":
            if isinstance(node[1], str):
                return _stream_quoted(node[1])
            return _number(node[1])
        if kind == "arith":
            op = {"+": "add", "-": "sub", "*": "mult", "/": "div"}[node[1]]
            return "%s(%s,%s)" % (op, self.value(node[2], scope), self.value(node[3], scope))
        if kind == "year":
            return 'valueAt(split(%s,"-"),0)' % self.value(node[1], scope)
        if kind == "prefix":
            return 'valueAt(split(%s,%s),0)' % (self.value(node[1], scope), _stream_quoted("(?<=^.{%d})" % node[2]))
        if kind == "case":
            out = self.value(node[2], scope) if node[2] else '"null"'
            for condition, given in reversed(node[1]):
                out = "if(%s,%s,%s)" % (self.condition(condition, scope), self.value(given, scope), out)
            return out
        _refuse("'%s' is not a value here", kind)

    def condition(self, node, scope):
        kind = node[0]
        if kind in ("and", "or"):
            parts = [self.condition(part, scope) for part in node[1]]
            out = parts[-1]
            for part in reversed(parts[:-1]):
                out = "%s(%s,%s)" % (kind, part, out)  # in pairs: with three arguments the result was empty (Solr 10.1.0)
            return out
        if kind == "not":
            return "not(%s)" % self.condition(node[1], scope)
        if kind == "like":
            column = self.value(node[1], scope)
            return "matches(%s,%s)" % (column, _stream_quoted(_regex(node[2])))
        if kind == "cmp":
            _, op, left, right = node
            for side in (left, right):
                if side[0] == "date" or side[0] == "col" and scope.kind(side[1]) == "date":
                    _refuse("a comparison of dates after a join has no form here")
            a, b = self.value(left, scope), self.value(right, scope)
            if op == "!=":
                return "not(eq(%s,%s))" % (a, b)
            return "%s(%s,%s)" % ({"=": "eq", "<": "lt", "<=": "lteq", ">": "gt", ">=": "gteq"}[op], a, b)
        _refuse("'%s' is not a condition here", kind)

    # -- conditions of one collection

    def lucene(self, node, leaf):
        """*node* as a query of the collection of *leaf*, or None when Lucene syntax does not say it."""
        kind = node[0]
        if kind in ("and", "or"):
            parts = [self.lucene(part, leaf) for part in node[1]]
            if any(p is None for p in parts):
                return None
            return "(%s)" % (" %s " % kind.upper()).join(parts)
        if kind == "not":
            inner = self.lucene(node[1], leaf)
            return None if inner is None else "(*:* -%s)" % inner
        if kind == "like" and node[1][0] == "col":
            if leaf.columns.get(node[1][1].split(".")[-1]) != "string":
                return None
            return "%s:%s" % (node[1][1].split(".")[-1], _wildcard(node[2]))
        if kind != "cmp":
            return None
        _, op, left, right = node
        if left[0] == "prefix" and left[1][0] == "col" and right[0] == "lit" and op == "=" and len(right[1]) == left[2]:
            return "%s:%s*" % (left[1][1].split(".")[-1], _wildcard(right[1]))
        if left[0] != "col" or right[0] not in ("lit", "date"):
            return None
        name = left[1].split(".")[-1]
        if right[0] == "date":
            text = '"%sT00:00:00Z"' % right[1].isoformat()
        elif leaf.columns[name] == "date":
            return None
        else:
            text = _quoted(right[1]) if isinstance(right[1], str) else _number(right[1])
        if op == "=":
            return "%s:%s" % (name, text)
        if op == "!=":
            return "(%s:* -%s:%s)" % (name, name, text)
        return "%s:%s" % (name, {">": "{%s TO *]", ">=": "[%s TO *]", "<": "[* TO %s}", "<=": "[* TO %s]"}[op] % text)

    def add_filter(self, node, leaf):
        query = self.lucene(node, leaf)
        if query is not None:
            leaf.queries.append(query)
            return
        if node[0] == "cmp" and node[2][0] == node[3][0] == "col":
            a, b = node[2][1].split(".")[-1], node[3][1].split(".")[-1]
            difference = "sub(ms(%s),ms(%s))" % (a, b) if leaf.columns[a] == leaf.columns[b] == "date" else "sub(%s,%s)" % (a, b)
            unit = "1"  # dates differ by whole milliseconds; numbers are compared below with the same bounds
            if leaf.columns[a] != "date" and leaf.columns[a] not in ("long", "int"):
                _refuse("a comparison of two fields of type %s has no form here", leaf.columns[a])
            bounds = {"<": "u=-%s" % unit, "<=": "u=0", ">": "l=%s" % unit, ">=": "l=0", "=": "l=0 u=0"}.get(node[1])
            if bounds is None:
                _refuse("two fields that differ has no filter here")
            leaf.filters.append("{!frange %s}%s" % (bounds, difference))
            return
        leaf.having.append(node)

    # -- blocks

    def plan(self, query, wanted=None):
        """The stream of *query*. *wanted* limits the columns a plain join gives (None: what its ``fields`` or ``stats`` say)."""
        steps = list(query.steps)
        joins, conditions = [], []
        while steps and steps[0][0] in ("join", "where"):
            step = steps.pop(0)
            if step[0] == "where":
                conditions.extend(c for part in _conjuncts(step[1]) for c in _factor(part))
            else:
                joins.append(step)
        first_stats = next((s for s in steps if s[0] == "stats"), None)

        leaves = [self.leaf(query.source, query.alias)]
        left_joins = []
        for _, kind, condition, source, alias in joins:
            leaf = self.leaf(source, alias)
            if kind == "left":
                left_joins.append((leaf, condition))
            else:
                leaves.append(leaf)
                conditions.extend(c for part in _conjuncts(condition) for c in _factor(part))
        scope = _Scope(leaves + [leaf for leaf, _ in left_joins])

        # sort the conditions: of one relation, joining two, or neither
        edges, rest = [], []
        for condition in conditions:
            if _has_subquery(condition):
                owners = scope.owners(self.outer_columns(condition, scope))
                if len(owners) == 1:
                    owners.pop().semi.append(condition)
                else:
                    rest.append(condition)
                continue
            owners = scope.owners(_columns(condition))
            if len(owners) == 1:
                self.add_filter(condition, owners.pop())
                continue
            if (condition[0] == "cmp" and condition[1] == "=" and condition[2][0] == condition[3][0] == "col" and len(owners) == 2):
                edges.append((scope.leaf(condition[2][1]), condition[2][1], scope.leaf(condition[3][1]), condition[3][1]))
                continue
            # what every branch of an `or` says about one relation narrows it
            if condition[0] == "or":
                for leaf in owners:
                    branches = []
                    for branch in condition[1]:
                        own = [c for c in _conjuncts(branch) if scope.owners(_columns(c)) == {leaf}]
                        if not own:
                            break
                        branches.append(own[0] if len(own) == 1 else ("and", own))
                    else:
                        self.add_filter(("or", branches), leaf)
            rest.append(condition)

        # the columns the streams must carry
        used = [name for _, a, _, b in edges for name in (a, b)]
        for condition in rest:
            used += self.outer_columns(condition, scope)
        for leaf in leaves:
            for condition in leaf.having + leaf.semi:
                used += self.outer_columns(condition, scope)
        for step in steps:
            if step[0] == "eval":
                for _, expression in step[1]:
                    used += _columns(expression)
                    if _has_subquery(expression):
                        _refuse("a subquery in eval has no form here")
            elif step[0] == "stats":
                for _, argument, _ in step[1]:
                    used += _columns(argument) if argument else []
                used += step[2]
                break
            elif step[0] == "where":
                used += self.outer_columns(step[1], scope)
            elif step[0] == "fields":
                used += step[1]
            elif step[0] == "sort":
                used += [name for name, _ in step[1]]
        if first_stats is None and not any(s[0] == "fields" for s in steps):
            _refuse("a join that names no fields and no stats has no stable form")
        if wanted:
            used += wanted
        for leaf, condition in left_joins:
            used += _columns(condition)
        used = set(used)

        stream = self.join(leaves, edges, used, scope)
        for leaf, condition in left_joins:
            stream = self.left_join(stream, leaf, condition, used, scope)
        for condition in rest:
            stream = self.restrict(stream, condition, scope)
        return self.pipeline(stream, steps)

    def leaf(self, source, alias):
        if isinstance(source, _Query):
            stream = self.plan(source)
            return _Leaf(alias or self.fresh("rel"), dict(stream.columns), stream.rows, stream=stream)
        entry = self.catalog.get(source)
        if entry is None:
            _refuse("the collection '%s' is not one the workload declares", source)
        return _Leaf(alias or source, dict(entry["fields"]), entry["rows"], table=entry["collection"])

    def outer_columns(self, node, scope):
        """The columns of *scope* that *node* names, those a subquery refers to from outside included."""
        names = [n for n in _columns(node) if scope.has(n)]
        for n in _walk(node):
            if n[0] in ("sub", "exists", "insub"):
                sub = n[1] if n[0] != "insub" else n[2]
                inner = self.inner_columns(sub)
                for step in sub.steps:
                    if step[0] == "where":
                        names += [c for c in _columns(step[1]) if c not in inner and scope.has(c)]
        return names

    def inner_columns(self, query):
        """The names a subquery's own collections give."""
        found = set()
        for source, alias in [(query.source, query.alias)] + [(s[3], s[4]) for s in query.steps if s[0] == "join"]:
            if isinstance(source, _Query):
                found |= self.inner_columns(source)
                found |= {name for step in source.steps if step[0] == "eval" for name, _ in step[1]}
                continue
            fields = self.catalog.get(source, {}).get("fields", {})
            found |= set(fields) if not alias else {"%s.%s" % (alias, f) for f in fields} | set(fields)
        return found

    def read(self, leaf, used, scope):
        """The stream of one relation, with its own conditions."""
        needed = [name for name in leaf.columns if scope.is_used(leaf, name, used)]
        for condition in leaf.having:
            needed += [n.split(".")[-1] for n in _columns(condition)]
        needed = list(dict.fromkeys(needed)) or [next(iter(leaf.columns))]
        if leaf.table is None:
            stream = leaf.stream
            if leaf.queries or leaf.filters:
                _refuse("a condition on a subquery's column has no form here")
        else:
            args = ["q=%s" % _stream_quoted(" AND ".join(leaf.queries) or "*:*")]
            args += ["fq=%s" % _stream_quoted(f) for f in leaf.filters]
            texts = [name for name in needed if leaf.columns[name] == "text"]
            plain = [name for name in needed if name not in texts]
            if not plain:
                needed = [next(n for n in leaf.columns if leaf.columns[n] != "text")] + needed
                plain = needed[:1]
            # a text field has no doc values: /export reads it from the stored fields, as a list of its one value
            stored = ', includeStoredFields="true"' if texts else ""
            stream = _Stream('search(%s, %s, fl="%s", sort="%s asc", qt="/export"%s)' % (
                leaf.table, ", ".join(args), ",".join(needed), plain[0], stored), {name: leaf.columns[name] for name in needed}, leaf.rows)
            if texts:
                stream.expr = "select(%s, %s)" % (stream.expr, ", ".join("valueAt(%s,0) as %s" % (n, n) if n in texts else n for n in needed))
        renamed = [(name, leaf.names[name]) for name in stream.columns]
        if any(a != b for a, b in renamed):
            stream = _Stream("select(%s, %s)" % (stream.expr, ", ".join(a if a == b else "%s as %s" % (a, b) for a, b in renamed)),
                             {b: stream.columns[a] for a, b in renamed}, stream.rows)
        for condition in leaf.having:
            stream = _Stream("having(%s, %s)" % (stream.expr, self.condition(condition, scope)), stream.columns, stream.rows)
        return stream

    def join(self, leaves, edges, used, scope):
        """The relations as one stream: the largest is read as a stream and each neighbour of what is joined so far is held in memory,
        one after another. A ``hashed`` side is one relation, not a join: an expression with a join inside a ``hashed`` side can stall
        until the node's idle timeout (measured on Solr 10.1.0)."""
        root = max(leaves, key=lambda leaf: leaf.rows)
        stream, joined = self.read(root, used, scope), [root]
        held = list(root.semi)
        while len(joined) < len(leaves):
            for leaf in leaves:
                keys = [] if leaf in joined else [
                    (scope.name(x), scope.name(y)) if a in joined else (scope.name(y), scope.name(x))
                    for a, x, b, y in edges if (a is leaf and b in joined) or (b is leaf and a in joined)]
                if keys:
                    stream = self.hash_join(stream, self.read(leaf, used, scope), keys)
                    break
            else:
                leaf = next(leaf for leaf in leaves if leaf not in joined)
                if leaf.table is not None:
                    _refuse("the collection '%s' is joined by no equality", leaf.alias)
                stream = self.cross(stream, self.read(leaf, used, scope))
            joined.append(leaf)
            held += leaf.semi
        for condition in held:
            stream = self.restrict(stream, condition, scope)
        return stream

    def hash_join(self, stream, other, keys, outer=False):
        on = ",".join("%s=%s" % pair for pair in keys)
        # sort() reads the whole held side when it is opened, which is before hashJoin opens the other side. Without it that side's
        # /export waits unread while this one is loaded, and expressions stalled until the idle timeout (measured on Solr 10.1.0)
        other = _Stream('sort(%s, by="%s")' % (other.expr, ",".join("%s asc" % key for _, key in keys)), other.columns, other.rows)
        columns = dict(stream.columns, **other.columns)
        return _Stream('%s(%s, hashed=%s, on="%s")' % ("outerHashJoin" if outer else "hashJoin", stream.expr, other.expr, on),
                       columns, stream.rows)

    def with_constant(self, stream, name):
        return "select(%s, %s, val(1) as %s)" % (stream.expr, ", ".join(stream.columns), name)

    def cross(self, stream, other, outer=False):
        key, other_key = self.fresh("one"), self.fresh("one")
        left = _Stream(self.with_constant(stream, key), stream.columns, stream.rows)
        right = _Stream(self.with_constant(other, other_key), other.columns, other.rows)
        return self.hash_join(left, right, [(key, other_key)], outer)

    def left_join(self, stream, leaf, condition, used, scope):
        keys = []
        for part in _conjuncts(condition):
            owners = scope.owners(_columns(part))
            if owners == {leaf}:
                self.add_filter(part, leaf)
            elif part[0] == "cmp" and part[1] == "=" and part[2][0] == part[3][0] == "col" and leaf in owners:
                a, b = part[2][1], part[3][1]
                if scope.leaf(a) is leaf:
                    a, b = b, a
                keys.append((scope.name(a), scope.name(b)))
            else:
                _refuse("a left join takes equalities and conditions of its right side")
        if not keys:
            _refuse("a left join without an equality has no form here")
        return self.hash_join(stream, self.read(leaf, used, scope), keys, outer=True)

    # -- subqueries

    def correlated(self, sub, scope):
        """(the subquery without what refers outside, [(inner name, op, outer name)])."""
        inner = self.inner_columns(sub)
        pairs, steps = [], []
        for step in sub.steps:
            if step[0] != "where":
                steps.append(step)
                continue
            kept = []
            for part in _conjuncts(step[1]):
                outside = [c for c in _columns(part) if scope.has(c) and (c not in inner or "." in c and not self.declares(sub, c))]
                if not outside:
                    kept.append(part)
                    continue
                if part[0] != "cmp" or part[2][0] != "col" or part[3][0] != "col" or len(outside) != 1:
                    _refuse("a subquery may refer outside by a comparison of two fields only")
                op, a, b = part[1], part[2][1], part[3][1]
                if a == outside[0]:
                    a, b = b, a
                    op = {"<": ">", ">": "<", "<=": ">=", ">=": "<="}.get(op, op)
                pairs.append((a, op, b))
            if kept:
                steps.append(("where", kept[0] if len(kept) == 1 else ("and", kept)))
        out = _Query(sub.source, sub.alias)
        out.steps = steps
        return out, pairs

    def declares(self, query, qualified):
        alias = qualified.split(".")[0]
        return alias in [query.alias] + [s[4] for s in query.steps if s[0] == "join"]

    def keys_stream(self, query, keys, aggregates):
        """*query*'s rows grouped by *keys* (inner names) with *aggregates*, every column under a fresh name."""
        names = {key: self.fresh("k") for key in keys}
        labels = [self.fresh("m") for _ in aggregates]
        grouped = _Query(query.source, query.alias)
        grouped.steps = query.steps + [("stats", [(f, a, label) for (f, a), label in zip(aggregates, labels)], list(keys))]
        stream = self.plan(grouped)
        plain = [key.split(".")[-1] for key in keys]
        columns = {names[key]: stream.columns[short] for key, short in zip(keys, plain)}
        columns.update({label: stream.columns[label] for label in labels})
        select = ["%s as %s" % (short, names[key]) for key, short in zip(keys, plain)] + labels
        return _Stream("select(%s, %s)" % (stream.expr, ", ".join(select)), columns, stream.rows), [names[k] for k in keys], labels

    def restrict(self, stream, condition, scope):
        """*stream* with a condition that may hold a subquery."""
        negated = condition[0] == "not"
        inner = condition[1] if negated else condition
        columns = stream.columns
        if inner[0] == "insub":
            left, sub = inner[1], inner[2]
            if left[0] != "col":
                _refuse("`in [subquery]` takes a field on its left")
            sub, pairs = self.correlated(sub, scope)
            if pairs:
                _refuse("a correlated `in [subquery]` has no form here")
            found = self.plan(sub)
            if len(found.columns) != 1:
                _refuse("a subquery of `in` must give one column")
            key, value = self.fresh("k"), next(iter(found.columns))
            distinct = _Stream("select(hashRollup(%s, over=\"%s\", count(*)), %s as %s)" % (found.expr, value, value, key),
                               {key: found.columns[value]}, found.rows)
            return self.anti_or_semi(stream, distinct, [(scope.name(left[1]), key)], negated)
        if inner[0] == "exists":
            sub, pairs = self.correlated(inner[1], scope)
            equal = [(a, b) for a, op, b in pairs if op == "="]
            differ = [(a, b) for a, op, b in pairs if op == "!="]
            if not equal or len(equal) + len(differ) != len(pairs) or len(differ) > 1:
                _refuse("`exists` takes equalities with the outer query and at most one field that differs")
            keys = [a for a, _ in equal]
            aggregates = [("min", ("col", differ[0][0])), ("max", ("col", differ[0][0]))] if differ else [("count", None)]
            found, names, labels = self.keys_stream(sub, keys, aggregates)
            on = [(scope.name(b), name) for (_, b), name in zip(equal, names)]
            if not differ:
                return self.anti_or_semi(stream, found, on, negated)
            # a row with another value exists when the smallest or the largest of the group is not this one
            outer = scope.name(differ[0][1])
            low, high = labels
            joined = self.hash_join(stream, found, on, outer=negated)
            if negated:
                expr = "select(%s, %s, coalesce(%s,%s) as %s, coalesce(%s,%s) as %s)" % (
                    joined.expr, ", ".join(columns), low, outer, low + "x", high, outer, high + "x")
                test = "and(eq(%s,%s),eq(%s,%s))" % (low + "x", outer, high + "x", outer)
            else:
                expr, test = joined.expr, "or(not(eq(%s,%s)),not(eq(%s,%s)))" % (low, outer, high, outer)
            return _Stream("having(%s, %s)" % (expr, test), columns, stream.rows)
        if condition[0] == "cmp" and condition[3][0] == "sub":
            _, op, left, (_, sub) = condition
            sub, pairs = self.correlated(sub, scope)
            if not pairs:
                found = self.plan(sub)
                if len(found.columns) != 1:
                    _refuse("a scalar subquery must give one column")
                name, value = self.fresh("v"), next(iter(found.columns))
                other = _Stream("select(%s, %s as %s)" % (found.expr, value, name), {name: found.columns[value]}, 1)
                joined = self.cross(stream, other)
            else:
                if any(op_ != "=" for _, op_, _ in pairs):
                    _refuse("a scalar subquery takes equalities with the outer query only")
                steps = list(sub.steps)
                at = next((i for i, s in enumerate(steps) if s[0] == "stats"), None)
                if at is None or len(steps[at][1]) != 1 or steps[at][2]:
                    _refuse("a correlated scalar subquery must be one aggregate without a group")
                function, argument, label = steps[at][1][0]
                plain = _Query(sub.source, sub.alias)
                plain.steps = steps[:at]
                found, names, labels = self.keys_stream(plain, [a for a, _, _ in pairs], [(function, argument)])
                value = labels[0]
                for step in steps[at + 1:]:
                    if step[0] == "eval" and len(step[1]) == 1:
                        result, expression = step[1][0]
                        renamed = self.value(expression, _Fixed({label: value}))
                        name = self.fresh("v")
                        found = _Stream("select(%s, %s, %s as %s)" % (found.expr, ", ".join(names), renamed, name),
                                        dict({n: found.columns[n] for n in names}, **{name: "double"}), found.rows)
                        value, label = name, result
                    elif step[0] != "fields":
                        _refuse("a correlated scalar subquery takes eval and fields after its stats only")
                name = value
                joined = self.hash_join(stream, found, [(scope.name(b), n) for (_, _, b), n in zip(pairs, names)])
            test = self.condition(("cmp", op, left, ("col", name)), _Fixed({name: name}, scope))
            return _Stream("having(%s, %s)" % (joined.expr, test), columns, stream.rows)
        if _has_subquery(condition):
            _refuse("a subquery under `or` or a function has no form here")
        return _Stream("having(%s, %s)" % (stream.expr, self.condition(condition, scope)), columns, stream.rows)

    def anti_or_semi(self, stream, found, on, negated):
        joined = self.hash_join(stream, found, on, outer=negated)
        expr = joined.expr
        if negated:
            expr = "having(%s, isNull(%s))" % (expr, on[0][1])
        return _Stream(expr, stream.columns, stream.rows)

    # -- after the joins: eval, stats, where, sort, head, fields

    def pipeline(self, stream, steps):
        order, limit = [], None
        for step in steps:
            scope = _Fixed({name: name for name in stream.columns}, kinds=stream.columns)
            if step[0] == "eval":
                for name, expression in step[1]:
                    scope = _Fixed({n: n for n in stream.columns}, kinds=stream.columns)
                    safe = _safe(name)
                    columns = dict(stream.columns, **{safe: "value"})
                    stream = _Stream("select(%s, %s, %s as %s)" % (stream.expr, ", ".join(n for n in stream.columns if n != safe),
                                                                    self.value(expression, scope), safe), columns, stream.rows)
            elif step[0] == "stats":
                stream = self.stats(stream, step[1], step[2])
            elif step[0] == "where":
                for part in _conjuncts(step[1]):
                    stream = self.restrict(stream, part, scope)
            elif step[0] == "sort":
                order = [(scope.name(name), descending) for name, descending in step[1]]
            elif step[0] == "head":
                limit = step[1]
            elif step[0] == "fields":
                names = [scope.name(name) for name in step[1]]
                stream = _Stream("select(%s, %s)" % (stream.expr, ", ".join(names)), {n: stream.columns[n] for n in names}, stream.rows)
            else:
                _refuse("a join after stats, eval or sort has no form here")
        if order:
            by = _stream_quoted(",".join("%s %s" % (n, "desc" if d else "asc") for n, d in order))
            missing = [n for n, _ in order if n not in stream.columns]
            if missing:
                _refuse("the sort key '%s' is not a column of the result", missing[0])
            stream = _Stream("sort(%s, by=%s)" % (stream.expr, by), stream.columns, stream.rows)
            if limit is not None:
                stream = _Stream("top(n=%d, %s, sort=%s)" % (limit, stream.expr, by), stream.columns, limit)
        elif limit is not None:
            _refuse("a head without a sort has no stable form")
        return stream

    def stats(self, stream, aggregates, keys):
        scope = _Fixed({name: name for name in stream.columns}, kinds=stream.columns)
        keys = [scope.name(key) for key in keys]
        computed, metrics, labels, types = [], [], [], {}
        distinct = [a for a in aggregates if a[0] == "distinct_count"]
        if distinct:
            if len(aggregates) != 1:
                _refuse("distinct_count next to another aggregate has no form here")
            column = scope.name(distinct[0][1][1])
            label = _safe(distinct[0][2] or "distinct_count")
            inner = "hashRollup(%s, over=%s, count(*))" % (stream.expr, _stream_quoted(",".join(keys + [column])))
            expr = "select(hashRollup(%s, over=%s, count(*)), %s, count(*) as %s)" % (
                inner, _stream_quoted(",".join(keys)), ", ".join(keys), label)
            return _Stream(expr, dict({k: stream.columns[k] for k in keys}, **{label: "long"}), stream.rows)
        for function, argument, label in aggregates:
            label = _safe(label or ("%s_%s" % (function, "_".join(_columns(argument)) if argument else "all")))
            if argument is None:
                if function != "count":
                    _refuse("%s() takes a field", function)
                metric = "count(*)"
            else:
                if argument[0] == "col":
                    column = scope.name(argument[1])
                else:
                    column = self.fresh("x")
                    computed.append("%s as %s" % (self.value(argument, scope), column))
                metric = "%s(%s)" % (function, column)
            metrics.append(metric)
            labels.append(label)
            types[label] = "long" if function == "count" else "double"
        group = keys
        if not keys:
            group = [self.fresh("all")]
            computed.append("val(1) as %s" % group[0])
        source = stream.expr
        if computed:
            plain = [c for c in stream.columns if c in keys or any("%s(%s)" % (f, c) in metrics for f in ("count", "sum", "avg", "min", "max"))]
            source = "select(%s, %s)" % (source, ", ".join(plain + computed))
        rolled = "hashRollup(%s, over=%s, %s)" % (source, _stream_quoted(",".join(group)), ", ".join(dict.fromkeys(metrics)))
        selected = keys + ["%s as %s" % pair for pair in zip(metrics, labels)]
        columns = dict({k: stream.columns[k] for k in keys}, **types)
        return _Stream("select(%s, %s)" % (rolled, ", ".join(selected)), columns, stream.rows)


def _safe(name):
    return name if re.fullmatch(r"\w+", name) else re.sub(r"\W+", "_", name).strip("_")


class _Scope:
    """The names a block's relations give; a name two relations share is written with its alias."""

    def __init__(self, leaves):
        self.leaves = leaves
        shared = {name for i, a in enumerate(leaves) for b in leaves[i + 1:] for name in a.columns if name in b.columns}
        for leaf in leaves:
            leaf.names = {name: "%s_%s" % (leaf.alias, name) if name in shared else name for name in leaf.columns}

    def _find(self, name):
        alias, _, short = name.rpartition(".")
        for leaf in self.leaves:
            if short in leaf.columns and (not alias or leaf.alias == alias):
                return leaf, short
        return None, None

    def has(self, name):
        return self._find(name)[0] is not None

    def leaf(self, name):
        leaf, _ = self._find(name)
        if leaf is None:
            _refuse("no collection of the query has the field '%s'", name)
        return leaf

    def name(self, name):
        leaf, short = self._find(name)
        if leaf is None:
            _refuse("no collection of the query has the field '%s'", name)
        return leaf.names[short]

    def kind(self, name):
        leaf, short = self._find(name)
        return leaf.columns[short] if leaf else None

    def owners(self, names):
        return {self.leaf(name) for name in names}

    def is_used(self, leaf, short, used):
        return any(self._find(name) == (leaf, short) for name in used)


class _Fixed:
    """The names of the columns of a stream that is already built."""

    def __init__(self, names, outer=None, kinds=None):
        self.names, self.outer, self.kinds = names, outer, kinds or {}

    def name(self, name):
        short = name if name in self.names else _safe(name) if _safe(name) in self.names else name.split(".")[-1]
        if short in self.names:
            return self.names[short]
        if self.outer is not None:
            return self.outer.name(name)
        _refuse("the result has no column '%s' here", name)

    def has(self, name):
        return name in self.names or bool(self.outer and self.outer.has(name))

    def kind(self, name):
        short = name.split(".")[-1]
        return self.kinds.get(short) or (self.outer.kind(name) if self.outer else None)


def request(query, catalog):
    """(the path of the raw request, the collections' order in it) for a PPL query over the collections of *catalog*.

    The collection names of the catalog may hold Jinja2 expressions, which stay as written in the path.
    """
    held, marked = {}, {}
    for index, (name, entry) in enumerate(catalog.items()):
        mark = "JJC%dJJ" % index
        held[mark] = entry["collection"]
        marked[name] = dict(entry, collection=mark)
    expr, _ = to_stream(_JINJA.sub("", query), marked)
    encoded = quote_plus(expr)
    first = re.search(r"JJC\d+JJ", expr).group(0)  # the collection read as a stream answers the request
    path = "/solr/%s/stream?expr=%s" % (first, encoded)
    for mark, name in held.items():
        path = path.replace(mark, name)
    return path


def to_stream(query, catalog):
    """(the streaming expression, the columns of its result) for *query*.

    *catalog* is ``{table: {"collection": name in the expression, "rows": documents, "fields": {name: type}}}``, the type one of
    ``string``, ``text``, ``date``, ``long``, ``int`` and ``double``.
    """
    parser = _Parser(query)
    tree = parser.query()
    if parser.peek()[0] is not None:
        _refuse("cannot read the PPL query at '%s'", parser.peek()[1])
    stream = _Planner(catalog).plan(tree)
    return stream.expr, list(stream.columns)
