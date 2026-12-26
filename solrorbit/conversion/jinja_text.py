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

"""Workload files are JSON templates that Jinja2 renders, so they are read and rewritten as text: the spans of their objects, cuts that
keep the JSON whole, and placeholders that stand for the Jinja2 tags while a fragment is parsed."""

import json
import re
from .query import translate_date_math
from .state import jinja_tokens, source_variables


# Matches (in order of priority):
#  1. Already-quoted Jinja2 expression: "{{expr}}"
#  2. Entire if/else/endif conditional block (may span many lines)
#  3. Any remaining Jinja2 block tag or expression
_JINJA_RE = re.compile(
    r'"(\{\{[^}]*?\}\})"'            # group 1: already-quoted {{expr}}
    # group 2: a string literal that only *contains* an expression, e.g. "now-{{p}}d/d". The whole literal is one token: replacing
    # the expression alone would put the placeholder's quotes in the middle of the literal. Only the text between the quotes is
    # kept, so that restore can put it back as a whole value or inside a longer string.
    r'|"((?:[^"\\\n]|\\.)*?\{\{[^}]*?\}\}(?:[^"\\\n]|\\.)*?)"'
    r'|\{%-?\s*if\b.*?\{%-?\s*endif\s*-?%\}'  # full if/else/endif block
    # a for block generates array elements, so its opening tag alone is not a value
    r'|\{%-?\s*for\b.*?\{%-?\s*endfor\s*-?%\}'
    r'|\{%.*?%\}'                    # any other block tag
    r'|\{\{.*?\}\}',                 # bare {{expr}}
    re.DOTALL,
)


# Matches benchmark.collect(parts="<path>") — captures prefix, path, suffix as groups
COLLECT_RE = re.compile(r'(benchmark\.collect\s*\(\s*parts\s*=\s*")([^"]+)(")')


# An `{% if %}` block that stands between the members of an object: every branch is `"key": value,` (or `, "key": value`).
_IF_BLOCK = re.compile(r'\{%-?\s*if\b.*?\{%-?\s*endif\s*-?%\}', re.S)


_FOR_BLOCK = re.compile(r'\{%-?\s*for\b.*?\{%-?\s*endfor\s*-?%\}', re.S)


_BLOCK_TAG = re.compile(r'\{%.*?%\}', re.S)


_MEMBER = re.compile(r'"[\w.-]+"\s*:')


def _member_block_style(block: str):
    """"trailing" or "leading" (where the comma of each branch stands) for a block of conditional object members, else None."""
    if len(re.findall(r'\{%-?\s*if\b', block)) != 1:
        return None
    branches = [part.strip() for part in _BLOCK_TAG.split(block) if part.strip()]
    if branches and all(_MEMBER.match(part) and part.endswith(",") for part in branches):
        return "trailing"
    if branches and all(part.startswith(",") and _MEMBER.match(part[1:].lstrip()) and not part.endswith(",") for part in branches):
        return "leading"
    return None


def _jinja_substitute(text: str, members: bool = False):
    """
    Replace Jinja2 tokens in *text* with JSON-safe string placeholders.

    Returns ``(modified_text, token_list)`` where each element of
    ``token_list`` is ``(original_source, was_quoted)``:.

    - ``"{{expr}}"`` → ``"__J_i__"``  (store inner expr, ``was_quoted=True``)
    - bare ``{{expr}}`` or ``{%…%}`` → ``"__J_i__"`` (store full match, ``was_quoted=False``)
    - full ``{% if %}…{% endif %}`` block → ``"__J_i__"`` (``was_quoted=False``)
    """
    tokens = []

    if members:
        loops = [m.span() for m in _FOR_BLOCK.finditer(text)]

        def hold(m):
            style = _member_block_style(m.group(0))
            if style is None or any(start < m.start() < end for start, end in loops):
                return m.group(0)
            tokens.append((m.group(0), style))
            held = '"__JC_%d__": 0' % (len(tokens) - 1)
            return held + "," if style == "trailing" else ", " + held

        text = _IF_BLOCK.sub(hold, text)

    def replacer(m):
        idx = len(tokens)
        if m.group(1) is not None:
            # Already-quoted: store inner expression only; restore will re-add quotes
            tokens.append((m.group(1), True))
        elif m.group(2) is not None:
            # A literal that contains an expression: its contents are stored, quoted again on restore. The bound of a range
            # that is date math (`"gte": "now-{{n}}d/d"`) is stored in Solr's spelling, since the translation of the query sees only
            # the placeholder. Only `gte` and `lt`: OpenSearch rounds an `lte` or `gt` bound up to the end of the unit and a
            # placeholder carries no bracket to move.
            before = text[:m.start()]
            math = translate_date_math(m.group(2)) if re.search(r'"(?:gte|lt)"\s*:\s*$', before) else None
            tokens.append((math[0] if math else m.group(2), True))
        else:
            tokens.append((m.group(0), False))
        return f'"__J_{idx}__"'

    return _JINJA_RE.sub(replacer, text), tokens


def jinja_restore(json_text: str, tokens: list) -> str:
    """
    Restore Jinja2 tokens in serialised JSON text from their placeholders.

    - For ``was_quoted=True`` tokens the placeholder ``"__J_i__"`` is replaced
      with ``"originalExpr"`` (surrounding quotes preserved).
    - For ``was_quoted=False`` tokens the placeholder string (with its
      surrounding quotes) is replaced verbatim with the original Jinja2 source.
    """
    for idx, (original, was_quoted) in enumerate(tokens):
        placeholder_json = f'"__J_{idx}__"'
        if was_quoted == "trailing":
            json_text = re.sub(f'"__JC_{idx}__": 0,?', lambda m: original, json_text)
        elif was_quoted == "leading":
            json_text = re.sub(f',?\\s*"__JC_{idx}__": 0', lambda m: original, json_text)
        elif was_quoted:
            # Was "{{expr}}" — restore with surrounding quotes
            json_text = json_text.replace(placeholder_json, f'"{original}"')
            # A placeholder a translation has written into a longer string (a range bound inside a query) has no quotes of its own
            json_text = json_text.replace(f"__J_{idx}__", original)
        else:
            # Was bare {{expr}} or {%…%} — replace the entire quoted placeholder
            json_text = json_text.replace(placeholder_json, original)
            # A parameter a translation has written into a longer string (the page size inside a streaming expression) has no quotes
            # of its own, and it lands inside a JSON string, so a quote in it is escaped
            if original.startswith("{{"):
                json_text = json_text.replace(f"__J_{idx}__", json.dumps(original)[1:-1])
    return unquote_raw(json_text)


def _members_in_place(data, tokens: list):
    """*data* with the placeholders of conditional members first (their commas trail) or last (their commas lead) in their object,
    so that the object stays JSON whichever branch is taken."""
    if isinstance(data, list):
        return [_members_in_place(item, tokens) for item in data]
    if not isinstance(data, dict):
        return data

    def rank(key):
        held = re.fullmatch(r"__JC_(\d+)__", key)
        if not held:
            return 1
        return 0 if tokens[int(held.group(1))][1] == "trailing" else 2
    return {key: _members_in_place(data[key], tokens) for key in sorted(data, key=rank)}


def parse_jinja_fragment(text: str, wrap_array: bool = False, members: bool = False):
    """
    Parse a text that may contain Jinja2 tokens as JSON.

    If *wrap_array* is True, the text is wrapped in ``[…]`` before parsing
    (use for ``benchmark.collect()`` fragment files that are not valid JSON
    by themselves).

    Returns ``(parsed_value, tokens)`` or raises ``ValueError`` if the text
    cannot be parsed even after substitution.
    """
    modified, tokens = _jinja_substitute(text, members)
    to_parse = f"[{modified}]" if wrap_array else modified
    try:
        parsed = json.loads(to_parse)
        jinja_tokens[:] = tokens  # the operations read next are converted with these
        return parsed, tokens
    except json.JSONDecodeError as exc:
        raise ValueError(f"Cannot parse as JSON after Jinja2 substitution: {exc}") from exc


# Solr Orbit has no OpenSearch distribution_version, and the branch an `{% if distribution_version ... %}` picks only chooses between
# spellings of one OpenSearch parameter ("interval" before 7.0, "calendar_interval" from 7.0). The conversion keeps the branch of the
# newest OpenSearch Benchmark is run against.
OPENSEARCH_VERSION = "3.10.0"


_VERSION_IF = re.compile(
    r"\{%-?\s*if\s+(?P<cond>(?:(?!%\}).)*?\bdistribution_version\b(?:(?!%\}).)*?)-?%\}(?P<then>.*?)"
    r"(?:\{%-?\s*else\s*-?%\}(?P<other>.*?))?\{%-?\s*endif\s*-?%\}", re.S)


def resolve_version_conditions(text: str) -> str:
    """*text* with every ``{% if distribution_version ... %}`` block replaced by the branch the newest OpenSearch takes.

    A block that holds another Jinja2 block, or whose condition cannot be evaluated, is left as it is."""
    import jinja2
    environment = jinja2.Environment()

    def pick(match):
        if "{%" in match.group("then") or "{%" in (match.group("other") or ""):
            return match.group(0)
        try:
            taken = environment.compile_expression(match.group("cond").strip())(distribution_version=OPENSEARCH_VERSION)
        except Exception:  # an expression that uses more than the version stays for the loader to render
            return match.group(0)
        return match.group("then") if taken else (match.group("other") or "")
    return _VERSION_IF.sub(pick, text)


def resolve_parameter_conditions(text: str) -> str:
    """*text* with every Jinja2 control block decided by the workload parameters given to the conversion.

    A body such as ``{%- if k is defined and k %}"k": {{ k }},{%- elif min_score %}...{%- endif %}`` keeps one branch,
    the one the parameters take; the ``{{ ... }}`` expressions are kept for the loader. Only used when parameters were
    given: without them every condition is decided by an empty variable, which is the else branch and not a choice."""
    if not source_variables or "{%" not in text:
        return text
    import jinja2
    # A loop runs over a parameter of the run (``filter_percentages``), and its variable is only known then: it is kept as text,
    # as its ``{{ ... }}`` are, or the conversion would run it once with the variable undefined and write the body that many times.
    protected = re.sub(r"\{%-?\s*for\b.*?\{%-?\s*endfor\s*-?%\}|\{\{.*?\}\}",
                       lambda m: "{% raw %}" + m.group(0) + "{% endraw %}", text, flags=re.S)
    return jinja2.Environment(keep_trailing_newline=True).from_string(protected).render(**source_variables)


def serialise_jinja_fragment(data, tokens: list, wrap_array: bool = False) -> str:
    """
    Serialise *data* back to JSON and restore the Jinja2 tokens.

    If *wrap_array* was True, the list wrapper is stripped.
    """
    text = json.dumps(_members_in_place(data, tokens), indent=2)
    if wrap_array:
        # Strip the surrounding [ … ] added by wrap_array
        text = text.strip()
        if text.startswith("[") and text.endswith("]"):
            text = text[1:-1].strip()
    return jinja_restore(text, tokens)


RAW = "__RAW__"


def jinja_raw(expr: str) -> str:
    """A JSON string that _serialise_jinja_fragment writes back unquoted, as a Jinja2 expression."""
    return f"{RAW}{expr}{RAW}"


OPTIONAL = "__OPT__"


def unquote_raw(text: str) -> str:
    # a key written as "__OPT__name" with a raw value is kept only when the expression's variable is defined
    # (a text written before the expression, such as a collection's name, is kept with it)
    text = re.sub(rf'"{OPTIONAL}(\w+)":\s*"{RAW}([^{{"]*)\{{\{{\s*(\w+)\s*\}}\}}{RAW}",\s*',
                  r'{% if \3 is defined %}"\1": "\2{{ \3 }}",{% endif %}', text)
    return re.sub(rf'"{RAW}(.*?){RAW}"', r"\1", text)


def closing_brace(text: str, start: int):
    """Index just after the ``}`` that closes the ``{`` at *start*, skipping strings; None when it never closes. Used inside a
    ``{% with %}`` tag, where _object_spans does not look."""
    depth, i, n = 0, start, len(text)
    while i < n:
        c = text[i]
        if c == '"':
            i += 1
            while i < n and text[i] != '"':
                i += 2 if text[i] == "\\" else 1
        elif c == "{":
            depth += 1
        elif c == "}":
            depth -= 1
            if depth == 0:
                return i + 1
        i += 1
    return None


def object_spans(text: str) -> dict:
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


def cut_task_around(text: str, spans: dict, starts: list, position: int, end: int) -> str:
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


_JINJA_IF_TAG = re.compile(r"\{%-?\s*(?P<tag>if|elif|else|endif)\b(?P<cond>[^%]*?)-?%\}")


def _dead_condition(cond: str, parameters):
    """False when the ``if`` condition holds only while a parameter of a left-out feature is set, True when it holds exactly
    while it is not (``not use_snapshot``), None when it says anything else."""
    cond = cond.strip()
    negated = re.fullmatch(r"not\s+(\w+)", cond)
    if negated and negated.group(1) in parameters:
        return True
    parts = re.split(r"\s+and\s+", cond)
    if all(any(re.search(rf"\b{re.escape(name)}\b", part) for name in parameters) and "not" not in part.split() for part in parts):
        return False
    return None


def without_branches_of(text: str, parameters):
    """*text* without the branches of every ``{% if %}...{% elif %}...{% else %}...{% endif %}`` that test a parameter of a left-out
    feature, and the names of the parameters whose branches were cut. The tags are followed by their nesting, so an ``if``
    inside a branch, or an ``endif`` of an unrelated block after it, is not mistaken for the end of the one that is cut. A block
    with a condition that tests anything else is left as it is."""
    cut = []
    position = 0
    while True:
        opening = next((m for m in _JINJA_IF_TAG.finditer(text, position)
                        if m.group("tag") == "if" and _dead_condition(m.group("cond"), parameters) is not None), None)
        if opening is None:
            return text, cut
        depth, branches, close = 0, [opening], None
        for tag in _JINJA_IF_TAG.finditer(text, opening.end()):
            if tag.group("tag") == "if":
                depth += 1
            elif tag.group("tag") == "endif":
                if depth == 0:
                    close = tag
                    break
                depth -= 1
            elif depth == 0:
                branches.append(tag)
        if close is None:
            return text, cut
        branches.append(close)
        kept, resolved, promoted = "", True, None
        for i, tag in enumerate(branches[:-1]):
            body = text[tag.end():branches[i + 1].start()]
            if tag.group("tag") == "else":
                kept = body
                break
            value = _dead_condition(tag.group("cond"), parameters)
            if value is None:
                resolved = False
                if i > 0 and all(_dead_condition(t.group("cond"), parameters) is False for t in branches[:i]):
                    # the branches before this one are dead and it tests something else: it becomes the first branch of the block
                    promoted = tag
                break
            if value is True:
                kept = body
                break
        if promoted is not None:
            new_tag = promoted.group(0).replace("elif", "if", 1)
            cut.extend(name for name in parameters if re.search(rf"\b{re.escape(name)}\b", text[opening.start():promoted.start()]))
            text = text[:opening.start()] + new_tag + text[promoted.end():]
            position = opening.start() + len(new_tag)
            continue
        if not resolved:
            position = opening.end()
            continue
        cut.extend(name for name in parameters if re.search(rf"\b{re.escape(name)}\b", text[opening.start():close.end()]))
        text = text[:opening.start()] + kept.strip() + text[close.end():]
        position = opening.start()


def without_trailing_commas(text: str) -> str:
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
        spans = object_spans(text)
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


def cut_spans(text: str, cuts: dict):
    """*text* without the objects at the given (start, end) spans, their commas and the schedules they leave empty; and what was dropped."""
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
    text = without_trailing_commas(text)
    text, emptied = _without_empty_schedules(text)
    dropped.extend(emptied)
    return text, dropped
