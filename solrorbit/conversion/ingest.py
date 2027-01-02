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
"""The Solr counterpart of an OpenSearch ingest pipeline: an update processor chain of the configset, selected by an update handler.

Two kinds of pipeline have one that holds the same fields, and the conversion carries them:

* ``grok`` over a field, with one pattern: the named captures of the pattern become fields. The chain copies the field once for each capture
  (``CloneField``), cuts the capture out of each copy with a ``RegexReplace`` whose pattern is the grok pattern expanded to a regular
  expression and whose replacement is the group of that capture, drops the copies that matched nothing (``RemoveBlankField``) and, for a
  capture that lands in a date field, parses the date (``ParseDateField``).
* ``geoip`` of a field with the three properties city_name, country_name and location: a processor of the workload's own (``GEOIP_CLASS``,
  the source is shipped with the workload), which needs MaxMind's reader on the node and a database file named by the system property
  ``geoip.database``.
* ``uppercase`` of a field the schema does not have, with ``ignore_missing``: OSB's baseline for the cost of a pipeline, a processor that
  changes nothing. The chain holds a processor that matches no field.

What it does not carry: a line the pattern does not match fails the document in OpenSearch (the bulk item reports it) and here leaves the
captured fields out, so the document is indexed with the field of the line only; and a pattern is matched by one expression for each capture
where OpenSearch matches it once. Any other processor, option or pattern syntax is refused with the reason.
"""

import re

# The patterns of OpenSearch's libs/grok (grok-patterns, Apache-2.0) that the pipelines of the workloads use, with the ones they name
_GROK_PATTERNS = r"""
USERNAME [a-zA-Z0-9._-]+
USER %{USERNAME}
EMAILLOCALPART [a-zA-Z][a-zA-Z0-9_.+-=:]+
EMAILADDRESS %{EMAILLOCALPART}@%{HOSTNAME}
HTTPDUSER %{EMAILADDRESS}|%{USER}
INT (?:[+-]?(?:[0-9]+))
BASE10NUM (?<![0-9.+-])(?>[+-]?(?:(?:[0-9]+(?:\.[0-9]+)?)|(?:\.[0-9]+)))
NUMBER (?:%{BASE10NUM})
POSINT \b(?:[1-9][0-9]*)\b
NONNEGINT \b(?:[0-9]+)\b
WORD \b\w+\b
NOTSPACE \S+
SPACE \s*
DATA .*?
GREEDYDATA .*
IPV6 ((([0-9A-Fa-f]{1,4}:){7}([0-9A-Fa-f]{1,4}|:))|(([0-9A-Fa-f]{1,4}:){6}(:[0-9A-Fa-f]{1,4}|((25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)(\.(25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)){3})|:))|(([0-9A-Fa-f]{1,4}:){5}(((:[0-9A-Fa-f]{1,4}){1,2})|:((25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)(\.(25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)){3})|:))|(([0-9A-Fa-f]{1,4}:){4}(((:[0-9A-Fa-f]{1,4}){1,3})|((:[0-9A-Fa-f]{1,4})?:((25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)(\.(25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)){3}))|:))|(([0-9A-Fa-f]{1,4}:){3}(((:[0-9A-Fa-f]{1,4}){1,4})|((:[0-9A-Fa-f]{1,4}){0,2}:((25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)(\.(25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)){3}))|:))|(([0-9A-Fa-f]{1,4}:){2}(((:[0-9A-Fa-f]{1,4}){1,5})|((:[0-9A-Fa-f]{1,4}){0,3}:((25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)(\.(25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)){3}))|:))|(([0-9A-Fa-f]{1,4}:){1}(((:[0-9A-Fa-f]{1,4}){1,6})|((:[0-9A-Fa-f]{1,4}){0,4}:((25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)(\.(25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)){3}))|:))|(:(((:[0-9A-Fa-f]{1,4}){1,7})|((:[0-9A-Fa-f]{1,4}){0,5}:((25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)(\.(25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)){3}))|:)))(%.+)?
IPV4 (?<![0-9])(?:(?:[0-1]?[0-9]{1,2}|2[0-4][0-9]|25[0-5])[.](?:[0-1]?[0-9]{1,2}|2[0-4][0-9]|25[0-5])[.](?:[0-1]?[0-9]{1,2}|2[0-4][0-9]|25[0-5])[.](?:[0-1]?[0-9]{1,2}|2[0-4][0-9]|25[0-5]))(?![0-9])
IP (?:%{IPV6}|%{IPV4})
HOSTNAME \b(?:[0-9A-Za-z][0-9A-Za-z-]{0,62})(?:\.(?:[0-9A-Za-z][0-9A-Za-z-]{0,62}))*(\.?|\b)
IPORHOST (?:%{IP}|%{HOSTNAME})
URIHOST %{IPORHOST}(?::%{POSINT:port})?
MONTH \b(?:[Jj]an(?:uary|uar)?|[Ff]eb(?:ruary|ruar)?|[Mm](?:a|ä)?r(?:ch|z)?|[Aa]pr(?:il)?|[Mm]a(?:y|i)?|[Jj]un(?:e|i)?|[Jj]ul(?:y|i)?|[Aa]ug(?:ust)?|[Ss]ep(?:tember)?|[Oo](?:c|k)?t(?:ober)?|[Nn]ov(?:ember)?|[Dd]e(?:c|z)(?:ember)?)\b
MONTHNUM (?:0?[1-9]|1[0-2])
MONTHDAY (?:(?:0[1-9])|(?:[12][0-9])|(?:3[01])|[1-9])
DAY (?:Mon(?:day)?|Tue(?:sday)?|Wed(?:nesday)?|Thu(?:rsday)?|Fri(?:day)?|Sat(?:urday)?|Sun(?:day)?)
YEAR (?>\d\d){1,2}
HOUR (?:2[0123]|[01]?[0-9])
MINUTE (?:[0-5][0-9])
SECOND (?:(?:[0-5]?[0-9]|60)(?:[:.,][0-9]+)?)
TIME (?!<[0-9])%{HOUR}:%{MINUTE}(?::%{SECOND})(?![0-9])
ISO8601_TIMEZONE (?:Z|[+-]%{HOUR}(?::?%{MINUTE}))
ISO8601_HOUR (?:2[0123]|[01][0-9])
TIMESTAMP_ISO8601 %{YEAR}-%{MONTHNUM}-%{MONTHDAY}[T ]%{ISO8601_HOUR}:?%{MINUTE}(?::?%{SECOND})?%{ISO8601_TIMEZONE}?
HTTPDATE %{MONTHDAY}/%{MONTH}/%{YEAR}:%{TIME} %{INT}

"""  # noqa: E501


class UnsupportedPipeline(Exception):
    """The pipeline has no chain; the message is the reason. *specific* says the pipeline is one of the kinds this module knows (its reason
    is worth giving), as against a processor it has never seen."""

    def __init__(self, message, specific=True):
        super().__init__(message)
        self.specific = specific


_GROK_REFERENCE = re.compile(r"%\{(\w+)(?::([^:}]+))?(?::\w+)?\}")


def _definitions() -> dict:
    definitions = {}
    for line in _GROK_PATTERNS.strip().splitlines():
        name, _, regex = line.partition(" ")
        definitions[name] = regex
    return definitions


def _non_capturing(regex: str) -> str:
    """The regular expression with each plain group made a non-capturing one: of the groups of a grok pattern only a named one captures."""
    out, i, n = [], 0, len(regex)
    while i < n:
        c = regex[i]
        if c == "\\":
            out.append(regex[i:i + 2])
            i += 2
        elif c == "[":
            j = i + 1
            if j < n and regex[j] == "^":
                j += 1
            if j < n and regex[j] == "]":
                j += 1
            while j < n and regex[j] != "]":
                j += 2 if regex[j] == "\\" else 1
            out.append(regex[i:j + 1])
            i = j + 1
        elif c == "(" and not regex.startswith("(?", i):
            out.append("(?:")
            i += 1
        else:
            out.append(c)
            i += 1
    return "".join(out)


def _inline(text: str, plain: dict, depth: int = 0) -> str:
    """The text with each pattern it names replaced by its definition, in a group that does not capture."""
    if depth > 12:
        raise UnsupportedPipeline("a grok pattern refers to itself")

    def put(found):
        if found.group(1) not in plain:
            raise UnsupportedPipeline(f"the grok pattern '{found.group(1)}' is not one the conversion knows")
        return "(?:" + _inline(plain[found.group(1)], plain, depth + 1) + ")"
    return _GROK_REFERENCE.sub(put, text)


def expand_grok(pattern: str):
    """(the regular expression of the grok pattern, the names of its captures in the order of their groups).

    ``%{NAME:capture}`` is a capturing group and ``%{NAME}`` is not. A type suffix (``%{NUMBER:size:int}``) is read as the name alone: the
    fields of the index are typed by the schema."""
    plain = {name: _non_capturing(regex) for name, regex in _definitions().items()}
    names, out, last = [], [], 0
    for found in _GROK_REFERENCE.finditer(pattern):
        out.append(_non_capturing(pattern[last:found.start()]))
        base, alias = found.group(1), found.group(2)
        if base not in plain:
            raise UnsupportedPipeline(f"the grok pattern '{base}' is not one the conversion knows")
        inner = _inline(plain[base], plain)
        if alias:
            if alias in names:
                raise UnsupportedPipeline(f"the grok capture '{alias}' is named twice")
            names.append(alias)
            out.append("(" + inner + ")")
        else:
            out.append("(?:" + inner + ")")
        last = found.end()
    out.append(_non_capturing(pattern[last:]))
    return "".join(out), names


def _xml(text: str) -> str:
    return text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


_CHAIN_END = ('    <processor class="solr.LogUpdateProcessorFactory"/>\n'
              '    <processor class="solr.DistributedUpdateProcessorFactory"/>\n'
              '    <processor class="solr.RunUpdateProcessorFactory"/>\n')

# the instant a grok capture of an ISO 8601 timestamp holds: with a zone offset ("-05:00") or "Z"
_DATE_FORMATS = ("yyyy-MM-dd'T'HH:mm:ssXXX",)


_GEOIP_PROPERTIES = {"city_name", "country_name", "location"}
# The class that stands for OpenSearch's geoip processor, the system property that names the database file, and the path it has when the
# property is not set
GEOIP_CLASS = "org.solrorbit.geoip.GeoIpUpdateProcessorFactory"
GEOIP_DATABASE_PROPERTY = "geoip.database"
GEOIP_DATABASE_DEFAULT = "/opt/geoip/GeoLite2-City.mmdb"
# The suffix of the config sets that hold the chains which need that class
GEOIP_CONFIGSET_SUFFIX = "_geoip"


def uses_geoip(body: dict) -> bool:
    """Whether a pipeline body has a geoip processor."""
    return any(isinstance(p, dict) and "geoip" in p for p in body.get("processors") or [])


def handler_name(pipeline_id: str) -> str:
    """The update handler that applies the chain of a pipeline: a request to it indexes the documents through the chain."""
    return "update/" + re.sub(r"[^A-Za-z0-9_.-]", "_", pipeline_id)


def pipeline_chain(pipeline_id: str, body: dict, field_types: dict, known_fields=()) -> str:
    """The update chain, and the handler that selects it, for the ingest pipeline *body* (a put-pipeline body).

    *field_types* maps a field of the schema to its type, so that a capture that lands in a date field is parsed as one; *known_fields*
    are the names the schema holds. Raises UnsupportedPipeline with the reason when a processor or an option has no counterpart."""
    processors = body.get("processors") or []
    if not processors:
        raise UnsupportedPipeline("the pipeline has no processor")
    steps, dates = [], []
    for processor in processors:
        if not isinstance(processor, dict) or len(processor) != 1:
            raise UnsupportedPipeline("a processor of the pipeline is not a single named one")
        (kind, options), = processor.items()
        if kind == "grok":
            if set(options) - {"field", "patterns"}:
                raise UnsupportedPipeline("its grok processor has options (" + ", ".join(sorted(set(options) - {"field", "patterns"})) + ") the chain does not carry")
            patterns = options.get("patterns") or []
            if len(patterns) != 1:
                raise UnsupportedPipeline("its grok processor has more than one pattern, and the first one that matches wins in OpenSearch")
            regex, names = expand_grok(patterns[0])
            if not names:
                raise UnsupportedPipeline("its grok pattern has no capture")
            source = options["field"]
            for name in names:
                steps.append(f'    <processor class="solr.CloneFieldUpdateProcessorFactory"><str name="source">{_xml(source)}</str>'
                             f'<str name="dest">{_xml(name)}</str></processor>\n')
            # the first match of the pattern anywhere in the value (what grok does), the group of the capture as the new value; a value the
            # pattern does not match is emptied and dropped
            for index, name in enumerate(names, start=1):
                full = "(?s)^.*?(?:" + regex + ").*$|^.*$"
                steps.append('    <processor class="solr.RegexReplaceProcessorFactory">'
                             f'<str name="fieldName">{_xml(name)}</str><str name="pattern">{_xml(full)}</str>'
                             f'<str name="replacement">${index}</str><bool name="literalReplacement">false</bool></processor>\n')
                if str(field_types.get(name, "")).endswith("date"):
                    dates.append(name)
            steps.append('    <processor class="solr.RemoveBlankFieldUpdateProcessorFactory"/>\n')
        elif kind == "uppercase":
            if set(options) - {"field", "ignore_missing"} or not options.get("ignore_missing") or options.get("field") in known_fields:
                raise UnsupportedPipeline("its uppercase processor changes a field of the schema; Solr has no stock processor that upper-cases a value")
            steps.append(f'    <processor class="solr.IgnoreFieldUpdateProcessorFactory"><str name="fieldName">{_xml(options["field"])}</str></processor>\n')
        elif kind == "geoip":
            extra = set(options) - {"field", "properties"}
            if extra:
                raise UnsupportedPipeline("its geoip processor has options (" + ", ".join(sorted(extra)) + ") the chain does not carry")
            if set(options.get("properties") or _GEOIP_PROPERTIES) != _GEOIP_PROPERTIES:
                raise UnsupportedPipeline("its geoip processor keeps other properties than city_name, country_name and location")
            # Solr has no stock processor that looks an address up in a GeoIP database: this is the class of the workload's own (the
            # source is in the _tools folder of the workload) and it needs MaxMind's reader on the node and the database file of the user
            steps.append(f'    <processor class="{GEOIP_CLASS}"><str name="database">${{{GEOIP_DATABASE_PROPERTY}:{GEOIP_DATABASE_DEFAULT}}}</str>'
                         f'<str name="fieldName">{_xml(options["field"])}</str></processor>\n')
        else:
            raise UnsupportedPipeline(f"its '{kind}' processor has no counterpart among the update processors of Solr", specific=False)
    for name in dates:
        steps.append('    <processor class="solr.ParseDateFieldUpdateProcessorFactory">'
                     f'<str name="fieldName">{_xml(name)}</str><arr name="format">' + "".join(f"<str>{_xml(f)}</str>" for f in _DATE_FORMATS) +
                     '</arr></processor>\n')
    chain = re.sub(r"[^A-Za-z0-9_.-]", "_", pipeline_id)
    handler = handler_name(pipeline_id)
    return (f'  <!-- the ingest pipeline "{_xml(pipeline_id)}" of the OpenSearch workload -->\n'
            f'  <updateRequestProcessorChain name="{chain}">\n' + "".join(steps) + _CHAIN_END + '  </updateRequestProcessorChain>\n'
            f'  <requestHandler name="/{handler}" class="solr.UpdateRequestHandler"><lst name="defaults">'
            f'<str name="update.chain">{chain}</str></lst></requestHandler>\n')
