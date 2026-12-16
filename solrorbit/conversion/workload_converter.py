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
import base64
import fnmatch
import json
import logging
import os
import re
import shutil
from datetime import datetime, timezone

from .detector import is_opensearch_workload
from .field import normalize_field_name
from .query import (GEO_POINT_LATLON_SUFFIX, TEXT_TO_VECTOR_MODEL, set_bound_defaults, set_search_pipelines, set_nested_fields_present, set_nested_leaf_types,
                    set_range_fields, set_schema_fields, set_unanalysed_fields, take_translation_notes,
                    translate_date_math, translate_to_solr_json_dsl)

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
            # A placeholder a translation has written into a longer string (a range bound inside a query) has no quotes of its own
            json_text = json_text.replace(f"__J_{idx}__", original)
        else:
            # Was bare {{expr}} or {%…%} — replace the entire quoted placeholder
            json_text = json_text.replace(placeholder_json, original)
            # A parameter a translation has written into a longer string (the page size inside a streaming expression) has no quotes
            # of its own, and it lands inside a JSON string, so a quote in it is escaped
            if original.startswith("{{"):
                json_text = json_text.replace(f"__J_{idx}__", json.dumps(original)[1:-1])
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


# Solr Orbit has no OpenSearch distribution_version, and the branch an `{% if distribution_version ... %}` picks only chooses between
# spellings of one OpenSearch parameter ("interval" before 7.0, "calendar_interval" from 7.0). The conversion keeps the branch of the
# newest OpenSearch Benchmark is run against.
_OPENSEARCH_VERSION = "3.10.0"
_VERSION_IF = re.compile(
    r"\{%-?\s*if\s+(?P<cond>(?:(?!%\}).)*?\bdistribution_version\b(?:(?!%\}).)*?)-?%\}(?P<then>.*?)"
    r"(?:\{%-?\s*else\s*-?%\}(?P<other>.*?))?\{%-?\s*endif\s*-?%\}", re.S)


def _resolve_version_conditions(text: str) -> str:
    """*text* with every ``{% if distribution_version ... %}`` block replaced by the branch the newest OpenSearch takes.

    A block that holds another Jinja2 block, or whose condition cannot be evaluated, is left as it is."""
    import jinja2
    environment = jinja2.Environment()

    def pick(match):
        if "{%" in match.group("then") or "{%" in (match.group("other") or ""):
            return match.group(0)
        try:
            taken = environment.compile_expression(match.group("cond").strip())(distribution_version=_OPENSEARCH_VERSION)
        except Exception:  # an expression that uses more than the version stays for the loader to render
            return match.group(0)
        return match.group("then") if taken else (match.group("other") or "")
    return _VERSION_IF.sub(pick, text)


def _resolve_parameter_conditions(text: str) -> str:
    """*text* with every Jinja2 control block decided by the workload parameters given to the conversion.

    A body such as ``{%- if k is defined and k %}"k": {{ k }},{%- elif min_score %}...{%- endif %}`` keeps one branch,
    the one the parameters take; the ``{{ ... }}`` expressions are kept for the loader. Only used when parameters were
    given: without them every condition is decided by an empty variable, which is the else branch and not a choice."""
    if not _template_vars or "{%" not in text:
        return text
    import jinja2
    # A loop runs over a parameter of the run (``filter_percentages``), and its variable is only known then: it is kept as text,
    # as its ``{{ ... }}`` are, or the conversion would run it once with the variable undefined and write the body that many times.
    protected = re.sub(r"\{%-?\s*for\b.*?\{%-?\s*endfor\s*-?%\}|\{\{.*?\}\}",
                       lambda m: "{% raw %}" + m.group(0) + "{% endraw %}", text, flags=re.S)
    return jinja2.Environment(keep_trailing_newline=True).from_string(protected).render(**_template_vars)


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


# Variables the source workload is rendered with (set per conversion).
_template_vars: dict = {}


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
        rendered = render_template_from_file(workload_path, template_vars=dict(_template_vars))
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
_NO_RUNNER_OPS = {"produce-stream-message", "proto-bulk", "proto-search"}

# The snapshot operations: Solr backs a collection up to a backup repository that is declared in the node's own configuration
# (solr.xml, with the paths it may use), so a benchmark cannot create one, and searchable snapshots have no counterpart at all
_SNAPSHOT_OPS = {"wait-for-snapshot-create", "restore-snapshot", "create-snapshot", "delete-snapshot",
                 "delete-snapshot-repository", "create-snapshot-repository"}
# vectorsearch backs a collection up and restores it by the Collections API: the default repository writes to a path the node allows,
# so the two operations that do the work are renamed (the workload's runners ask for the backup and the restore and wait for each
# to finish) and the three that only register or wait are left out, with the reason each one is not needed
_COLLECTION_BACKUP_OPS = {"create-snapshot": "backup-collection", "restore-snapshot": "restore-collection"}
_COLLECTION_BACKUP_DROPPED = {
    "create-snapshot-repository":
        "Solr writes a backup to the location the backup operation names, through the node's default repository: nothing is registered",
    "wait-for-snapshot-create": "the backup operation returns when the backup is complete",
    "wait-for-recovery": "the restore operation returns when the collection can be searched",
}
_SNAPSHOT_REASON = ("snapshots need a repository that Solr declares in the node's configuration (a backup repository), "
                    "which a benchmark cannot set up; searchable snapshots have no Solr counterpart")

# A PPL operation is a search written in the piped query language of OpenSearch's SQL plugin and sent to /_plugins/_ppl: it would answer 404
# on Solr. The nearest Solr thing is its SQL handler (/sql, a module that has to be enabled), another language that can say the simple
# selections and groupings but not a bucket by date or by a CASE expression, so each query needs its own translation
_PPL_REASON = ("it is a search in PPL, the piped query language of OpenSearch's SQL plugin (/_plugins/_ppl), which Solr does not have; "
               "the nearest Solr form is its SQL handler (/sql, another language, a module to enable) and needs a translation per query")

_AUTO_DATE_HISTOGRAM_REASON = ("auto_date_histogram picks its bucket interval from the matched data while the aggregation runs; Solr has no such "
                               "aggregation and a range facet takes the interval in the request, so a port would time a fixed-gap range "
                               "facet, not the operation")

# put-settings: the workloads use it for search.default_search_timeout, a cluster-wide default timeout for every search
_OP_REASONS = {
    "proto-bulk": ("it indexes over OpenSearch's gRPC transport (protobuf); Solr has no gRPC front end for requests and solr-orbit has no "
                   "runner for this operation type"),
    "proto-search": ("it searches over OpenSearch's gRPC transport (protobuf); Solr has no gRPC front end for requests and solr-orbit has "
                     "no runner for this operation type"),
    "register-ml-model": ("an embedding model of OpenSearch runs inside the cluster, and registering it returns the id the pipeline and the query name; "
                          "a Solr model is a reference to an external embedding service (a class and a baseUrl) uploaded to the collection's "
                          "text-to-vector model store, which exists once the collection does, and a benchmark cannot know the address of that service"),
    "deploy-ml-model": "a Solr text-to-vector model is a reference to an external embedding service, so there is no model to load into the cluster",
    "delete-ml-model": "the model of a Solr collection lives in the collection's own text-to-vector store, which deleting the collection removes",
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
    "deploy-ml-model",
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
# a scroll is paging with a cursor, a date histogram is a range facet over dates, a function_score is a
# function query, and a search_after (with_after) is a cursor that starts at given sort values. Renamed like the operations named after agg, with their ``<name>_*`` parameters.
_SOLR_TERMS = (
    (re.compile(r"(?<![A-Za-z0-9])scroll(?![A-Za-z0-9])"), "cursor_pagination"),
    (re.compile(r"(?<![A-Za-z0-9])date_histogram(?![A-Za-z0-9])"), "date_range"),
    (re.compile(r"(?<![A-Za-z0-9])function_score(?![A-Za-z0-9])"), "function_query"),
    (re.compile(r"(?<![A-Za-z0-9])significant_text(?![A-Za-z0-9])"), "relatedness"),
    (re.compile(r"(?<![A-Za-z0-9])with_after(?![A-Za-z0-9])"), "with_cursor"),
)

# The test procedure that runs the significant_text operations is named after the aggregation too.
_SOLR_TEST_PROCEDURES = {"significant-text": "relatedness"}
_renamed_operations = {}

# Operations left out of the output, by name (after renaming), with the reason; filled as operations are converted
_excluded_operations = {}
# the reason of every skipped item as CONVERTED.md lists it, named or not
_skip_reasons = {}

# Solr field types of the converted schemas, by (collection, field name); filled when the config sets are generated
_field_types = {}
# Procedures left out because their index sort cannot be carried over, by name, with the reason; filled by _sort_indexes
_excluded_procedures = {}

_ONLY_INDEXES = "with the search left out it would only index, under a name that promises a %s search"
_NEURAL_SP = ("its search is a `neural_sparse` query over a sparse-encoding model of the cluster, which the converter does not translate; "
              + _ONLY_INDEXES % "sparse")
_NEURAL_MM = ("its search is a `neural` query whose text and image a model behind a remote connector (Bedrock) embeds, which the converter "
              "does not translate; " + _ONLY_INDEXES % "multimodal")

# Test procedures that exist only for something Solr cannot do, by (the workload's collection, procedure name)
_EXCLUDED_PROCEDURES = {
    ("vectorsearch", "grpc-no-train-test"):
        "it searches over OpenSearch's gRPC transport (the proto-search operation); Solr has no gRPC search endpoint",
    ("vectorsearch", "grpc-no-train-test-index-only"):
        "it indexes over OpenSearch's gRPC transport (the proto-bulk operation); Solr has no gRPC indexing endpoint",
    ("vectorsearch", "grpc-cbor-no-train-test-index-only"):
        "it indexes over OpenSearch's gRPC transport (the proto-bulk operation); Solr has no gRPC indexing endpoint",
    ("vectorsearch", "no-train-test-aoss"):
        "it runs against Amazon OpenSearch Serverless, whose collection and endpoint operations have no Solr counterpart",
    ("vectorsearch", "timed-search-aoss"):
        "it runs against Amazon OpenSearch Serverless, whose collection and endpoint operations have no Solr counterpart",
    ("vectorsearch", "train-test"):
        "it trains a k-NN model (train-knn-model) for a faiss IVF or PQ index; a Solr vector index is a graph that needs no training",
    ("nyc_taxis", "searchable-snapshot"):
        "it benchmarks searchable snapshots, which mount a snapshot as a remote index; Solr has no counterpart",
    ("http_logs", "grpc-append-no-conflicts-index-only"):
        "it indexes over OpenSearch's gRPC transport (the proto-bulk operation); Solr has no gRPC indexing endpoint",
    ("http_logs", "append-index-only-with-ingest-pipeline"):
        "it indexes through an OpenSearch ingest pipeline (grok, set, remove processors) created by an operation of its own; "
        "solr-orbit has no operation that creates a Solr update processor chain, which lives in the configset",
    ("http_logs", "append-no-conflicts-index-reindex-only"):
        "its one measured task is the reindex of all seven indexes into one; Solr's REINDEXCOLLECTION takes one source and creates its "
        "own target, so with the task left out the procedure would only index, under a name that promises a reindex",
    ("geonames", "polling-ingest-index-only"):
        "it measures OpenSearch pulling documents from a Kafka topic into an index (ingestion_source); Solr has no such ingestion, "
        "its Kafka consumer is the CrossDC manager, a separate process that replays mirrored Solr requests",
    ("geonames", "append-fast-with-conflicts"):
        "its settings are OpenSearch index settings that Solr does not read (six shards, a 30 s refresh interval, a translog size) and "
        "the setup it runs appends only, since upstream's index-append has no conflict parameters, so it would measure what "
        "append-no-conflicts-index-only measures under a name that promises more",
    ("neural_search", "sparse-search"): _NEURAL_SP,
    ("neural_search", "sparse-search-create-resources-and-index-document"): _NEURAL_SP,
    ("neural_search", "multimodal-search"): _NEURAL_MM,
    ("neural_search", "multimodal-search-create-resources-and-index-document"): _NEURAL_MM,
    ("neural_search", "neural-search-with-semantic-field-search-only"):
        "its search is a `neural` query on a `semantic` field, a field the neural-search plugin fills with the embedding of its text "
        "(and with a sparse model, a field of token weights); with a dense model and no chunking the same primitives are the embedding "
        "chain and the knn_text_to_vector query of the semantic-search procedure, and with a sparse model they are the sparse search, "
        "which is not carried",
}

# Operations that exist only for a procedure left out above, by (the workload's folder, operation name): their translation would be a
# search the procedure no longer runs, and for a `semantic` field one that asks a text field for vectors
_LEFT_OUT_OPERATIONS = {
    ("neural_search", "hybrid-search-bool"):
        "no procedure runs it: a `bool` of the match and the neural query adds their scores, which is not a hybrid query",
    ("neural_search", "create-index-with-semantic-field"):
        "it creates an index with a `semantic` field; its dense form is the collection of the semantic-search procedure",
    ("neural_search", "neural-search-semantic-field"):
        "it queries a `semantic` field; its dense form is the query of the semantic-search procedure",
}
# The operations of the combined-engine procedure that build, merge and search a faiss index: faiss is a native library of the k-NN
# plugin and Solr has only Lucene's, so the procedure keeps its lucene phases
_FAISS_OPERATIONS = (
    [f"{verb}-faiss-{kind}" for kind in ("fp32", "sq")
     for verb in ("delete-index", "create-index", "custom-vector-bulk", "refresh-index", "force-merge", "warmup-indices", "prod-queries")]
    + ["radial-queries-faiss-max-distance", "radial-queries-faiss-min-score"])
_LEFT_OUT_OPERATIONS.update({
    ("vectorsearch", name): "it builds or searches a faiss index, and faiss is a native library of the k-NN plugin that Solr does not have"
    for name in _FAISS_OPERATIONS})
_source_name = [""]
# The procedure that is the default of a workload whose upstream marks none, by the workload's folder (the first one left otherwise)
_DEFAULT_PROCEDURES = {"neural_search": "semantic-search"}
# The bodies of the search pipelines the workload creates, by id: a hybrid query's request names one
_search_pipeline_bodies = {}
# whether a file of the workload holds a hybrid query, which the handler of the config set answers
_hybrid_workload = [False]

# Collections that only a left-out operation fills, by (workload, collection name): left undeclared, so no procedure creates them
_UNUSED_COLLECTIONS = {
    ("vectorsearch", "train_index"):
        "only the training of a k-NN model fills it, and the training is left out",
    ("vectorsearch", "faiss_fp32_index"):
        "only the faiss phases of the combined-engine procedure use it, and Solr does not have the faiss engine",
    ("vectorsearch", "faiss_sq_index"):
        "only the faiss phases of the combined-engine procedure use it, and Solr does not have the faiss engine",
    ("http_logs", "reindexed-logs"):
        "only the reindex fills it and the reindex is left out (REINDEXCOLLECTION takes one source and creates its own target), "
        "so it would stay empty",
}

# Setup steps written the way solr-orbit-workloads writes them: the collection by name, its config set,
# and shard and replica counts a run can override (num_shards, replication_factor). Filled per workload.
_setup = {"collection": None, "shards": 1, "replicas": 0, "sorted": False}

# Date fields whose mapping accepts an epoch number, with the unit: {field: "epoch_second" | "epoch_millis"}.
# `pdate` takes only ISO-8601, so a bulk operation carries this for the runner to convert those numbers.
_epoch_date_fields = {}
_geo_point_fields = set()
# geo_point fields that a geo_bounding_box or a geotile_grid reads: they get a LatLonPointSpatialField companion
_geo_ll_fields = set()
_zoneless_date_fields = set()
_coerced_integer_fields = set()
_EPOCH_UNITS = ("epoch_second", "epoch_millis")

# Names of the collections the workload declares, in declaration order. A target such as `logs-*` is an OpenSearch
# index pattern and Solr has no collection wildcard (`/solr/logs-*/query` answers 404), so it is spelt out from these.
# Filled per workload, like `_setup`.
_declared_collections = []
_unused_collections = []
# the entries of the "indices" of the rendered workload before the unused ones are taken out, in the order of the file
_all_indices = []
_PATTERN_READ_OPS = ("search", "paginated-search", "scroll-search")
_RAW = "__RAW__"


def _raw(expr: str) -> str:
    """A JSON string that _serialise_jinja_fragment writes back unquoted, as a Jinja2 expression."""
    return f"{_RAW}{expr}{_RAW}"


_OPTIONAL = "__OPT__"


def _unquote_raw(text: str) -> str:
    # a key written as "__OPT__name" with a raw value is kept only when the expression's variable is defined
    # (a text written before the expression, such as a collection's name, is kept with it)
    text = re.sub(rf'"{_OPTIONAL}(\w+)":\s*"{_RAW}([^{{"]*)\{{\{{\s*(\w+)\s*\}}\}}{_RAW}",\s*',
                  r'{% if \3 is defined %}"\1": "\2{{ \3 }}",{% endif %}', text)
    return re.sub(rf'"{_RAW}(.*?){_RAW}"', r"\1", text)


def _index_default(text: str, setting: str):
    """The default an OpenSearch index body states for number_of_shards / number_of_replicas, or None."""
    m = re.search(rf'"(?:index\.)?{setting}"\s*:\s*(?:\{{\{{\s*{setting}\s*\|\s*default\((\d+)\)\s*\}}\}}|(\d+))', text)
    return int(m.group(1) or m.group(2)) if m else None


def _setup_operation(op_type: str, collection: str = None, configset: str = None):
    """The setup step solr-orbit-workloads writes for delete-index, create-index or a bare refresh; None without one collection."""
    c = collection or _setup["collection"]
    if not c:
        return None
    # Solr keeps the config it loaded under a config set's name, so a config set that is deleted and uploaded again with other
    # content under the same name is served from that cache; a sorted index therefore has a config set name of its own,
    # written only in the procedure that passes `configset_name`, so the other procedures keep the collection's own.
    # With several collections each one has its own config set, so a procedure names a suffix for all of them instead.
    several = not _setup["collection"]
    name = ({_OPTIONAL + "configset": _raw(c + "{{ configset_suffix }}" if several else "{{ configset_name }}")}
            if _setup["sorted"] else {})
    if op_type == "delete-index":
        return {"operation-type": "delete-collection", "collection": c, **name, "delete-configset": True, "ignore-missing": True}
    if op_type == "create-index":
        # a procedure that sorts the index names its own config set in `configset_path`
        path = ("configsets/%s{{ configset_suffix | default('') }}" if several else "{{ configset_path | default('configsets/%s') }}") % c \
            if _setup["sorted"] else f"configsets/{configset or c}"
        return {"operation-type": "create-collection", "collection": c, **name, "configset-path": path,
                "num-shards": _raw("{{ num_shards | default(%d) }}" % _setup["shards"]),
                "replication-factor": _raw("{{ replication_factor | default(%d) }}" % (_setup["replicas"] + 1))}
    if op_type == "refresh":
        return {"operation-type": "commit", "collection": c}
    return None


def _setup_per_collection(items: list) -> list:
    """Spell a bare delete or create step out once per declared collection.

    OpenSearch's ``create-index`` with no index creates every index the workload declares. Solr Orbit's bare
    ``delete-collection`` and ``create-collection`` act on the first collection only (their param sources say a workload
    with several runs one step each), so a workload that declares several gets one explicit step for each.
    """
    if len(_declared_collections) < 2:
        return items
    result = []
    for item in items:
        op = item.get("operation") if isinstance(item, dict) else None
        op_type = op.get("operation-type") if isinstance(op, dict) else op
        bare = op_type in ("delete-collection", "create-collection") and (not isinstance(op, dict) or "collection" not in op)
        if not bare or set(item) != {"operation"}:
            result.append(item)
            continue
        upstream = "delete-index" if op_type == "delete-collection" else "create-index"
        # a procedure cannot hold two tasks of one name, so each is named after its collection
        result.extend({"name": f"{op_type}-{c}", "operation": _setup_operation(upstream, c)} for c in _declared_collections)
    return result


_BARE_STEP = re.compile(
    r'\{\s*(?:"name"\s*:\s*"([^"]*)"\s*,\s*)?"operation"\s*:\s*'
    r'(?:"(commit|optimize|wait-for-merges)"|\{\s*"operation-type"\s*:\s*"(commit|optimize|wait-for-merges)")')


def _per_collection_tasks(text: str) -> str:
    """Write each task of a bare ``commit``, ``optimize`` or ``wait-for-merges`` once per declared collection.

    OpenSearch's refresh, force merge and the wait for merges with no index act on every index; Solr Orbit's act on the one
    collection they name and refuse ``_all``, so a workload that declares several gets one task for each, named after it.
    """
    if len(_declared_collections) < 2:
        return text
    spans = _object_spans(text)
    for start in sorted(spans, reverse=True):
        end = spans[start]
        task = text[start:end]
        found = _BARE_STEP.match(task)
        if not found or '"collection"' in task:
            continue
        name, op_type = found.group(1), found.group(2) or found.group(3)
        copies = []
        for c in _declared_collections:
            copy = task
            if name is not None:
                copy = copy.replace(f'"name": "{name}"', f'"name": "{name}-{c}"', 1) if f'"name": "{name}"' in copy \
                    else re.sub(r'"name"\s*:\s*"[^"]*"', f'"name": "{name}-{c}"', copy, count=1)
            else:
                copy = '{"name": "%s-%s", ' % (op_type, c) + copy[1:].lstrip()
            if found.group(2):
                copy = re.sub(r'"operation"(\s*):(\s*)"%s"' % op_type,
                              lambda m, c=c: '"operation"%s:%s{"operation-type": "%s", "collection": "%s"}' % (m.group(1), m.group(2), op_type, c),
                              copy, count=1)
            else:
                copy = re.sub(r'"operation-type"(\s*):(\s*)"%s"' % op_type,
                              lambda m, c=c: '"operation-type"%s:%s"%s", "collection": "%s"' % (m.group(1), m.group(2), op_type, c),
                              copy, count=1)
            copies.append(copy)
        text = text[:start] + ",\n".join(copies) + text[end:]
    return text


def _write_tasks_per_collection(output_dir: str):
    """Apply _per_collection_tasks to the workload file, the shared parts and the test procedures."""
    if len(_declared_collections) < 2:
        return
    for root, dirs, files in os.walk(output_dir):
        dirs[:] = [d for d in dirs if d not in {"__pycache__", "configsets"}]
        for entry in files:
            if entry.endswith(".json"):
                path = os.path.join(root, entry)
                with open(path, encoding="utf-8") as f:
                    text = f.read()
                new_text = _per_collection_tasks(text)
                if new_text != text:
                    with open(path, "w", encoding="utf-8") as f:
                        f.write(new_text)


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
                          lambda m, setup=setup: '"operation"' + m.group(1) + ":" + m.group(2) + _unquote_raw(json.dumps(setup)), text)
    # the task named after a refresh, when the operation that follows its name is a refresh (or already a commit)
    text = re.sub(r'("name"\s*:\s*)"refresh-(after-[^"]*)"(\s*,\s*"operation"\s*:\s*(?:"(?:refresh|commit)"|\{[^{}]*?"operation-type"\s*:\s*"(?:refresh|commit)"))',
                  r'\1"commit-\2"\3', text)
    text = re.sub(r'("operation"\s*:\s*)"refresh"', r'\1"commit"', text)
    return re.sub(r'("operation-type"\s*:\s*)"refresh"', r'\1"commit"', text)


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


def convert_opensearch_workload(source_dir: str, output_dir: str, workload_params: dict | None = None) -> dict:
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
    _template_vars.clear()
    _template_vars.update(workload_params or {})
    _source_name[0] = os.path.basename(os.path.abspath(source_dir))
    _renamed_operations.clear()
    _renamed_operations.update(_METRICS_OPERATIONS)
    _excluded_operations.clear()
    _search_pipeline_bodies.clear()
    _hybrid_workload[0] = _has_hybrid_query(source_dir)
    set_search_pipelines({})
    _transforms.clear()
    _transform_waits.clear()
    _skip_reasons.clear()
    _field_types.clear()
    _excluded_procedures.clear()
    _all_indices.clear()
    _setup.update(collection=None, shards=1, replicas=0, sorted=_declares_index_sort(source_dir))
    _collections_with_objects.clear()
    set_nested_fields_present(False)
    set_nested_leaf_types({})
    set_range_fields(())
    set_unanalysed_fields(())
    set_schema_fields(())
    _registers_embedding_model.clear()
    set_bound_defaults(_BOUND_DEFAULTS.get(os.path.basename(os.path.abspath(source_dir)), {}))
    _epoch_date_fields.clear()
    _geo_point_fields.clear()
    _geo_ll_fields.clear()
    _zoneless_date_fields.clear()
    _coerced_integer_fields.clear()
    _declared_collections.clear()
    issues = []
    skipped = []

    workload_path = os.path.join(source_dir, "workload.json")
    if not os.path.isfile(workload_path):
        raise FileNotFoundError(f"workload.json not found in: {source_dir}")

    # Ensure output directory exists
    os.makedirs(output_dir, exist_ok=True)

    # --- Analyse the workload (renders Jinja2 to get the full structure) ---
    rendered_workload = _load_workload_json(workload_path)

    _epoch_date_fields.update(_collect_epoch_date_fields(rendered_workload, source_dir, issues))
    _geo_point_fields.update(_collect_geo_point_fields(rendered_workload, source_dir))
    _geo_ll_fields.update(_collect_geo_ll_fields(rendered_workload))
    _zoneless_date_fields.update(_collect_zoneless_date_fields(rendered_workload, source_dir))
    _coerced_integer_fields.update(_collect_coerced_integer_fields(rendered_workload, source_dir))

    workload_name = os.path.basename(os.path.abspath(source_dir))
    unused = {name: why for (workload, name), why in _UNUSED_COLLECTIONS.items() if workload == workload_name}
    for name, why in unused.items():
        if any(index.get("name") == name for index in rendered_workload.get("indices", [])):
            issues.append(f"collection '{name}' is not declared: {why}")
    _all_indices[:] = rendered_workload.get("indices", [])
    rendered_workload["indices"] = [i for i in rendered_workload.get("indices", []) if i.get("name") not in unused]
    indices = rendered_workload["indices"]
    _unused_collections[:] = list(unused)
    _declared_collections.extend(index["name"] for index in indices if index.get("name"))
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
    _copy_auxiliary_files(source_dir, output_dir, skip_files=index_body_files, issues=issues)

    # --- Follow external benchmark.collect() refs and make the workload self-contained ---
    _process_external_collected_files(source_dir, output_dir, issues, skipped)
    _rename_operation_references(output_dir, _renamed_operations)
    _write_workloads_parts(output_dir, issues)
    _write_workloads_tasks(output_dir, issues)
    _drop_inert_keys(output_dir)
    _rename_corpus_target(output_dir)
    _name_solr_in_descriptions(output_dir)
    _sort_indexes(output_dir, issues, source_dir)
    _write_tasks_per_collection(output_dir)
    _remove_excluded_tasks(output_dir, _setup["collection"] or os.path.basename(os.path.abspath(source_dir)), issues, skipped,
                           os.path.basename(os.path.abspath(source_dir)))
    _open_loop_comma(output_dir)
    _add_model_upload(output_dir, issues)
    _translate_index_settings(output_dir)
    _drop_snapshot_branch(output_dir, issues)
    _drop_left_out_branches(output_dir, issues)
    _remove_empty_operation_files(output_dir)
    _rename_test_procedures(output_dir, _SOLR_TEST_PROCEDURES)

    # --- Write CONVERTED.md marker ---
    todos = _workload_py_todos(output_dir, skipped, issues)
    issues.extend(take_translation_notes())
    issues.extend(_rename_index_name_parameter(output_dir))
    _pass_ef_search_to_vector_search(output_dir)
    if workload_params:
        _drop_unused_parameters(output_dir, issues)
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

# Fields the documents of a corpus carry that the index body does not map. OpenSearch maps them from the first document that has them (strings
# as text), a Solr schema refuses a document with a field it does not name (HTTP 400, undefined field), so the config set names them, by
# (workload, collection). treccovid_semantic_search: each of its documents has an `_id` (OpenSearch 3.10.0 refuses such a document: *Field [_id] is a
# metadata field and cannot be added inside a document*), a `title` and a `metadata` object of two strings, the mapping names only `id`, `text` and
# `passage_embedding`. The keyword sub-field OpenSearch adds to a string is not written: nothing reads it.
# Set when an operation of the workload registers an embedding model: the Solr counterpart is an upload to the collection's model store
_registers_embedding_model = []

_UNMAPPED_DOCUMENT_FIELDS = {
    ("treccovid_semantic_search", "treccovid"): {
        "_id": {"type": "keyword"},
        "title": {"type": "text"},
        "metadata": {"properties": {"url": {"type": "text"}, "pubmed_id": {"type": "text"}}},
    },
    # neural_search, quora corpus: the same `_id`, `title` and `metadata` in each of 522,931 documents, `metadata` an empty object in all of them;
    # the mapping names only `id`, `text` and `passage_embedding`, and the documents have no `id`, which the JSON docs handler gives them
    ("neural_search", "quora-dense-embedding"): {
        "_id": {"type": "keyword"},
        "title": {"type": "text"},
        "metadata": {"type": "object"},
    },
}

# Fields whose documents carry arrays, by collection. The mapping cannot say so (every OpenSearch field may hold several values)
# and Solr refuses a second value in a field that is not multiValued. big5's `tags` is an array in every document, one element
# in the sample, and no operation sorts on it (Solr cannot sort on a multiValued field).
_MULTI_VALUED_FIELDS = {"big5": ("tags",), "sonested": ("tag",)}

# Fields whose documents carry a date with no zone (`2009-06-16T09:55:57.320`), by collection. OpenSearch reads one as UTC; Solr's
# date field refuses it, and an update processor chain does not reach the child documents of a nested field, so the bulk-index
# operation that loads the collection names the fields and the runner writes the zone (UTC) into them.
_ZONELESS_DATE_FIELDS = {"sonested": ("creationDate", "date")}
# The data range of a workload whose histograms are not bounded by their queries. A week of OpenSearch's date_histogram starts on a Monday
# and its fixed intervals count from the epoch, so the start is a Monday that is also a multiple of 2000 days: 1997-05-19. TAVG is in tenths
# of a degree; its buckets are 10 wide and start at a multiple of 10.
_BOUND_DEFAULTS = {"noaa": {"date_range_start": "1997-05-19T00:00:00Z", "date_range_end": "2017-01-01T00:00:00Z",
                            "TAVG_histogram_start": "-100", "TAVG_histogram_end": "2730"}}

# The collections whose mapping has objects: their documents are nested JSON, and Solr's /update reads an object as an atomic
# update, while /update/json/docs flattens it into one document, with the leaves named by their path joined with a dot.
# The config set of such a collection renames the dots to underscores, as the schema names its fields, and the bulk-index
# operations that load it name the handler.
_collections_with_objects = set()
_JSON_DOCS_HANDLER = "update/json/docs"
_FLATTEN_CHAIN = """  <updateRequestProcessorChain name="dots-to-underscores" default="true">
    <processor class="solr.FieldNameMutatingUpdateProcessorFactory">
      <str name="pattern">\\.</str>
      <str name="replacement">_</str>
    </processor>
    <processor class="solr.LogUpdateProcessorFactory"/>
    <processor class="solr.DistributedUpdateProcessorFactory"/>
    <processor class="solr.RunUpdateProcessorFactory"/>
  </updateRequestProcessorChain>
"""


def _has_objects(properties: dict) -> bool:
    """Whether a mapping has an object: an entry with its own properties, or of type object. A nested field is not one: its
    objects are child documents, which Solr's /update indexes as they stand, and flattening them would lose the blocks."""
    return any(isinstance(config, dict) and config.get("type") != "nested"
               and (config.get("type") == "object" or isinstance(config.get("properties"), dict))
               for config in properties.values())


def _has_nested(properties: dict) -> bool:
    """Whether a mapping has a nested field, at any depth."""
    return any(isinstance(config, dict) and (config.get("type") == "nested" or _has_nested(config.get("properties") or {}))
               for config in properties.values())
def _collect_epoch_date_fields(rendered_workload: dict, source_dir: str, issues: list) -> dict:
    """Date fields of the workload's index mappings that read an epoch number, with the unit.

    A field's format is a ``||``-separated list tried in order, so the first epoch unit in it is the one a
    number is read as. Only top-level fields are looked at. A field name that two collections give different
    units is left out and reported: the bulk operation cannot tell which collection a document goes to.
    """
    found, conflicting = {}, set()
    for index in rendered_workload.get("indices", []):
        body_file = index.get("body")
        body_abs = os.path.join(source_dir, body_file) if body_file else None
        if not body_abs or not os.path.isfile(body_abs):
            continue
        try:
            properties = _load_workload_json(body_abs).get("mappings", {}).get("properties", {})
        except Exception:
            continue  # reported by _generate_configsets_from_indices
        for name, config in properties.items():
            if not isinstance(config, dict) or config.get("type") != "date":
                continue
            unit = next((part.strip() for part in str(config.get("format", "")).split("||")
                         if part.strip() in _EPOCH_UNITS), None)
            if unit is None:
                continue
            if found.setdefault(name, unit) != unit:
                conflicting.add(name)
    for name in sorted(conflicting):
        del found[name]
        issues.append(f"bulk-index: date field '{name}' reads epoch_second in one collection and epoch_millis in "
                      f"another, so no epoch unit is written for it; its numbers are sent as they are")
    return found


_ZONELESS_FORMAT_PARTS = {"yyyy-MM-dd HH:mm:ss", "strict_date_optional_time", "date_optional_time", "epoch_millis", "epoch_second"}


def _reads_a_date_without_a_zone(date_format) -> bool:
    """True for a ``date`` mapping that takes a date with no zone as UTC: no ``format``, ``strict_date_optional_time``, or a list that names
    both that and ``yyyy-MM-dd HH:mm:ss`` (clickbench's ``yyyy-MM-dd HH:mm:ss||strict_date_optional_time||epoch_millis``), where a day alone
    is read too. A ``format`` of one other pattern is left to it."""
    if date_format in (None, "strict_date_optional_time", "date_optional_time"):
        return True
    parts = set(str(date_format).split("||"))
    return parts <= _ZONELESS_FORMAT_PARTS and "yyyy-MM-dd HH:mm:ss" in parts and bool(parts & {"strict_date_optional_time", "date_optional_time"})


def _collect_zoneless_date_fields(rendered_workload: dict, source_dir: str) -> set:
    """Names of the ``date`` fields of the workload's index mappings that take a date without a zone, at any depth of an object.

    A ``date`` mapping with no ``format`` reads ``strict_date_optional_time`` and, as OpenSearch does, a date with no zone as UTC;
    a Solr date field refuses ``2014-06-21T00:00:00``, and so ``2014-06-21 00:00:00`` and ``2014-06-21``. The bulk operation names the fields and the runner writes the zone (UTC)
    into the values that have none. A field with a ``format`` of its own is left to it, so the epoch fields and the formats that
    carry a zone are not touched.
    """
    found = set()

    def walk(properties):
        for name, config in properties.items():
            if not isinstance(config, dict):
                continue
            if config.get("type") == "date" and _reads_a_date_without_a_zone(config.get("format")):
                found.add(name)
            walk(config.get("properties", {}))

    for index in rendered_workload.get("indices", []):
        body_file = index.get("body")
        body_abs = os.path.join(source_dir, body_file) if body_file else None
        if not body_abs or not os.path.isfile(body_abs):
            continue
        try:
            walk(_load_workload_json(body_abs).get("mappings", {}).get("properties", {}))
        except Exception:
            continue  # reported by _generate_configsets_from_indices
    return found


def _collect_coerced_integer_fields(rendered_workload: dict, source_dir: str) -> set:
    """Names of the ``byte``, ``short``, ``integer`` and ``long`` fields of the workload's index mappings that coerce, at any depth.

    OpenSearch coerces by default: ``"800.94"`` and ``800.94`` in a ``short`` field are stored as ``800``. A Solr integer field
    refuses both and the whole batch with them. The bulk operation names the fields and the runner drops the fraction. A field
    mapped with ``"coerce": false`` is left, because OpenSearch refuses those values too.
    """
    found = set()

    def walk(properties):
        for name, config in properties.items():
            if not isinstance(config, dict):
                continue
            if config.get("type") in ("byte", "short", "integer", "long") and config.get("coerce", True) is not False:
                found.add(name)
            walk(config.get("properties", {}))

    for index in rendered_workload.get("indices", []):
        body_file = index.get("body")
        body_abs = os.path.join(source_dir, body_file) if body_file else None
        if not body_abs or not os.path.isfile(body_abs):
            continue
        try:
            walk(_load_workload_json(body_abs).get("mappings", {}).get("properties", {}))
        except Exception:
            continue  # reported by _generate_configsets_from_indices
    return found


def _collect_geo_ll_fields(rendered_workload) -> set:
    """Flattened names of the fields a ``geo_bounding_box`` query or a ``geotile_grid`` aggregation reads, anywhere in the workload."""
    found = set()

    def walk(node):
        if isinstance(node, dict):
            box = node.get("geo_bounding_box")
            if isinstance(box, dict):
                found.update(normalize_field_name(name) for name in box)
            grid = node.get("geotile_grid")
            if isinstance(grid, dict) and isinstance(grid.get("field"), str):
                found.add(normalize_field_name(grid["field"]))
            for value in node.values():
                walk(value)
        elif isinstance(node, list):
            for value in node:
                walk(value)

    walk(rendered_workload)
    return found


def _collect_geo_point_fields(rendered_workload: dict, source_dir: str) -> set:
    """Names of the ``geo_point`` fields of the workload's index mappings, at any depth of an object.

    OpenSearch reads a point from the array ``[lon, lat]``; the schema gives Solr a single-valued field that reads ``"lat,lon"``,
    so the bulk operation names the fields and the runner writes the string. A name stands for every collection and every
    depth, as the zone and epoch fields do.
    """
    found = set()

    def walk(properties):
        for name, config in properties.items():
            if not isinstance(config, dict):
                continue
            if config.get("type") == "geo_point":
                found.add(name)
            walk(config.get("properties", {}))

    for index in rendered_workload.get("indices", []):
        body_file = index.get("body")
        body_abs = os.path.join(source_dir, body_file) if body_file else None
        if not body_abs or not os.path.isfile(body_abs):
            continue
        try:
            walk(_load_workload_json(body_abs).get("mappings", {}).get("properties", {}))
        except Exception:
            continue  # reported by _generate_configsets_from_indices
    return found


def _embedding_fields(rendered_workload: dict, index_body: dict) -> list:
    """The (input field, output field) pairs of the ingest pipeline an index uses by default, when every processor of it is a text_embedding.

    OpenSearch embeds the field of each pair with a model that runs in the cluster; the Solr counterpart is an update chain of the
    config set that embeds it with the model of the collection's text-to-vector store. A pipeline with any other processor (grok, set,
    remove) has no such counterpart as a whole, so nothing is carried."""
    settings = index_body.get("settings") or {}
    nested = settings.get("index") if isinstance(settings.get("index"), dict) else {}
    pipeline = settings.get("index.default_pipeline") or settings.get("default_pipeline") or nested.get("default_pipeline")
    if not isinstance(pipeline, str) or not pipeline:
        return []
    found = []

    def walk(node):
        if isinstance(node, dict):
            if node.get("operation-type") == "put-pipeline" and node.get("id") == pipeline:
                found.append(node.get("body") or {})
            for value in node.values():
                walk(value)
        elif isinstance(node, list):
            for value in node:
                walk(value)

    walk(rendered_workload)
    # a workload that holds several pipelines under one id (neural_search puts a dense, a sparse and a multimodal one
    # under the default pipeline name, one for each family of its procedures) is served by the one the translation
    # carries: the first whose every processor is a text_embedding
    pairs = []
    for body in found:
        processors = body.get("processors") or []
        if not processors or any(not (isinstance(p, dict) and set(p) == {"text_embedding"}) for p in processors):
            continue
        candidate = []
        for processor in processors:
            field_map = processor["text_embedding"].get("field_map")
            if not isinstance(field_map, dict) or not field_map:
                candidate = []
                break
            candidate.extend((normalize_field_name(source), normalize_field_name(target)) for source, target in field_map.items())
        if candidate:
            pairs = candidate
            break
    return pairs


# The model an update chain of the config set names (TEXT_TO_VECTOR_MODEL) is a reference to an embedding service, uploaded to the model store of the
# collection, which lives in the collection's config set and so goes with the collection when the procedure deletes it: the upload is a task between the
# creation of the collection and the first task that indexes. The address of the service is the user's. The upload reaches one replica; the others
# read the store when the collection is reloaded, and until then they refuse every document ("the model ... can't be found in the store", measured
# with two replicas), so a reload follows.
_MODEL_UPLOAD_TASK = (
    '{"name": "upload-text-to-vector-model", "operation": {"operation-type": "raw-request", "method": "PUT", '
    '"path": "/solr/%(collection)s/schema/text-to-vector-model-store", "body": {"name": "%(model)s", '
    '"class": "dev.langchain4j.model.openai.OpenAiEmbeddingModel", "params": {'
    '"baseUrl": "{{ embedding_base_url | default(\'http://localhost:8000/v1\') }}", '
    '"apiKey": "{{ embedding_api_key | default(\'none\') }}", '
    '"modelName": "{{ embedding_model_name | default(\'all-mpnet-base-v2\') }}", '
    '"timeout": 120, "maxRetries": 1}}}}, '
    '{"name": "reload-collection-with-the-model", "operation": {"operation-type": "raw-request", "method": "GET", '
    '"path": "/solr/admin/collections?action=RELOAD&name=%(collection)s&wt=json"}}')


# The request of the vectorsearch `index-settings` procedure: OpenSearch's PUT <index>/_settings takes the user's `index_settings`. Solr's request
# for a collection's settings is the Config API, POST /solr/<collection>/config, whose `set-property` command takes Solr's own keys (the
# user's `index_settings` are then Solr's, e.g. {"updateHandler.autoSoftCommit.maxTime": 31000}), and which writes the change to the config set
# the collection shares, so it applies to every collection made from that config set.
_INDEX_SETTINGS_TASK = re.compile(r'("method"\s*:\s*)"PUT"(\s*,\s*"path"\s*:\s*"/)(\{\{.*?\}\})/_settings"(\s*,\s*"body"\s*:\s*)(\{\{.*?\}\})')


def _translate_index_settings(output_dir: str):
    """Turn the PUT of index settings of the procedures into a Config API ``set-property`` request."""
    folder = os.path.join(output_dir, "test_procedures")
    for root, _dirs, files in os.walk(folder) if os.path.isdir(folder) else []:
        for entry in files:
            if not entry.endswith(".json"):
                continue
            path = os.path.join(root, entry)
            with open(path, encoding="utf-8") as f:
                text = f.read()
            changed = _INDEX_SETTINGS_TASK.sub(
                lambda m: '%s"POST"%ssolr/%s/config"%s{"set-property": %s}' % (m.group(1), m.group(2), m.group(3), m.group(4), m.group(5)), text)
            if changed != text:
                changed = changed.replace(
                    "PUT index_settings to the target index's _settings. Dynamic settings only; static settings need a closed index.",
                    "POST index_settings, with Solr's keys, as a set-property command to the Config API of the target collection. "
                    "The change is written to the config set the collection shares.")
                with open(path, "w", encoding="utf-8") as f:
                    f.write(changed)


# A fragment of tasks that opens with a loop (``{% for pct in ... %},{task}{% endfor %}``) has the comma that joined the loop to the task
# before it. When that task was left out, the fragment starts with the comma; the loop then writes it between its own iterations.
# And a procedure that collects such a fragment has a comma before the collect (or nothing but the collect), so when the list the loop
# runs over is empty the procedure would end in a comma: the collect, with the comma, is written only when there is a list.
_LEADING_LOOP_COMMA = re.compile(r'\A(\s*\{%-?\s*for\b[^%]*?\bin\s+([^%|]*?)(?:\s*\|[^%]*)?%\})\s*,')


_WHOLLY_CONDITIONAL_PROCEDURE = re.compile(
    r'(\{\s*"name"\s*:\s*"[^"]+"(?:(?!\{\s*"name").)*?"schedule"\s*:\s*\[\s*)\{% if ([^%]*?) %\}(\{\{[^}]*\}\})\{% endif %\}(\s*\]\s*\})(\s*,)',
    re.DOTALL)


def _drop_with_list(match):
    head, listed, collect, tail, comma = match.groups()
    return "{% if " + listed + " %}" + head + collect + tail + comma + "{% endif %}"


def _open_loop_comma(output_dir: str):
    folder = os.path.join(output_dir, "test_procedures")
    if not os.path.isdir(folder):
        return
    opened = {}   # path of the fragment, relative to test_procedures/, and the list its loop runs over
    for root, _dirs, files in os.walk(folder):
        for entry in files:
            if not entry.endswith(".json"):
                continue
            path = os.path.join(root, entry)
            with open(path, encoding="utf-8") as f:
                text = f.read()
            found = _LEADING_LOOP_COMMA.match(text)
            if found:
                opened[os.path.relpath(path, folder).replace(os.sep, "/")] = found.group(2).strip()
                changed = _LEADING_LOOP_COMMA.sub(lambda m: m.group(1) + "{% if not loop.first %},{% endif %}", text, count=1)
                with open(path, "w", encoding="utf-8") as f:
                    f.write(changed)
    for root, _dirs, files in os.walk(folder):
        for entry in files:
            if not entry.endswith(".json"):
                continue
            path = os.path.join(root, entry)
            with open(path, encoding="utf-8") as f:
                text = f.read()
            changed = text
            for part, listed in opened.items():
                call = r'\{\{\s*benchmark\.collect\(\s*parts\s*=\s*"' + re.escape(part) + r'"\s*\)\s*\}\}'
                changed = re.sub(r'(,\s*)?(' + call + ')',
                                 lambda m, listed=listed: "{% if " + listed + " %}" + (m.group(1) or "") + m.group(2) + "{% endif %}", changed)
            # a procedure with nothing in its schedule but that collect would have an empty schedule, which a workload may not have: it goes too
            changed = _WHOLLY_CONDITIONAL_PROCEDURE.sub(_drop_with_list, changed)
            if changed != text:
                with open(path, "w", encoding="utf-8") as f:
                    f.write(changed)


def _add_model_upload(output_dir: str, issues: list):
    """Put the upload of the embedding model before the first task of each procedure that indexes, when the workload registered one."""
    collection = _setup["collection"]
    folder = os.path.join(output_dir, "test_procedures")
    if not _registers_embedding_model or not collection or not os.path.isdir(folder):
        return
    indexing = set()
    for entry in os.listdir(os.path.join(output_dir, "operations")) if os.path.isdir(os.path.join(output_dir, "operations")) else []:
        with open(os.path.join(output_dir, "operations", entry), encoding="utf-8") as f:
            text = f.read()
        for start, end in _object_spans(text).items():
            found = re.search(r'"name"\s*:\s*"([^"]+)"', text[start:end])
            if found and re.search(r'"operation-type"\s*:\s*"bulk-index"', text[start:end]):
                indexing.add(found.group(1))
    if not indexing:
        return
    task = re.compile(r'"operation"\s*:\s*"(%s)"' % "|".join(re.escape(n) for n in sorted(indexing)))
    # the indexing task sits in a procedure, or in a file the procedures share (neural_search: common_operations/index_append.json)
    files = []
    for top in (folder, os.path.join(output_dir, "common_operations")):
        files.extend(os.path.join(root, entry) for root, _dirs, entries in os.walk(top) for entry in sorted(entries) if entry.endswith(".json"))
    for path in sorted(files):
        entry = os.path.relpath(path, output_dir)
        with open(path, encoding="utf-8") as f:
            text = f.read()
        first = None
        for start, end in sorted(_object_spans(text).items()):
            head = text[start:end]
            head = head[:head.find("{", 1)] if "{" in head[1:] else head
            if task.search(head):
                first = start
                break
        if first is None:
            continue
        line_start = text.rfind("\n", 0, first) + 1
        indent = text[line_start:first]
        upload = _MODEL_UPLOAD_TASK % {"collection": collection, "model": TEXT_TO_VECTOR_MODEL}
        text = text[:first] + upload + ",\n" + indent + text[first:]
        with open(path, "w", encoding="utf-8") as f:
            f.write(text)
        issues.append(f"{entry}: the upload of the embedding model to the collection's model store is added before the first indexing task; "
                      f"set embedding_base_url to the address of an OpenAI-compatible embedding service (default http://localhost:8000/v1)")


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
            unmapped = _UNMAPPED_DOCUMENT_FIELDS.get((os.path.basename(os.path.abspath(source_dir)), collection_name), {})
            added = {name: config for name, config in unmapped.items() if name not in properties}
            if properties and added:
                properties = dict(properties, **added)
                issues.append(f"configsets/{collection_name}: the schema also names {', '.join(sorted(added))}, which the documents carry "
                              f"and the index body does not map (OpenSearch maps them from the first document)")
            if properties:
                embeddings = _embedding_fields(rendered_workload, index_body)
                _generate_configset(collection_name, properties, output_dir, embeddings=embeddings)
                if embeddings:
                    issues.append(f"configsets/{collection_name}: documents are embedded by the model '{TEXT_TO_VECTOR_MODEL}' of the collection's "
                                  f"text-to-vector store (an update chain, from the ingest pipeline the index uses by default): start Solr with "
                                  f"--solr-modules=language-models and upload that model to /schema/text-to-vector-model-store before indexing")
        except Exception as exc:
            issues.append(f"Could not generate schema for collection '{collection_name}': {exc}")


def _rewrite_collection_entries(text: str):
    """The text with each entry of the "collections" array read by its position: an unused one cut, the body of the others replaced by the
    config set of its rendered name; None when the entries of the text are not the entries of the rendered workload.

    Matching an entry by its name fails when the name is a template whose value the conversion was given ("{{ n | default('x') }}" with n set),
    and a body that two entries share would give both the config set of the first."""
    array = re.search(r'"collections"\s*:\s*\[', text)
    if not array or not _all_indices:
        return None
    # the array ends at its own "]", skipping strings and template tags
    depth, i, n = 1, array.end(), len(text)
    while i < n and depth:
        c = text[i]
        if c == '"':
            i += 1
            while i < n and text[i] != '"':
                i += 2 if text[i] == "\\" else 1
        elif c == "{" and i + 1 < n and text[i + 1] in "{%#":
            close = {"{": "}}", "%": "%}", "#": "#}"}[text[i + 1]]
            end = text.find(close, i + 2)
            i = n if end == -1 else end + 1
        elif c == "[":
            depth += 1
        elif c == "]":
            depth -= 1
        i += 1
    array_end = i
    spans = _object_spans(text)
    entries, last_end = [], array.end()
    for start in sorted(s0 for s0 in spans if array.end() <= s0 < array_end):
        if start >= last_end:
            entries.append((start, spans[start]))
            last_end = spans[start]
    if len(entries) != len(_all_indices):
        return None
    cuts, edits = {}, []
    for (start, end), index in zip(entries, _all_indices):
        name = index.get("name")
        if name in _unused_collections:
            cuts[(start, end)] = f"collection '{name}'"
            continue
        body = re.search(r'"body"\s*:\s*"[^"]*"', text[start:end])
        if name and index.get("body") and body:
            edits.append((start + body.start(), start + body.end(), f'"configset-path": "configsets/{name}"'))
    for a, b, new in sorted(edits, reverse=True):
        text = text[:a] + new + text[b:]
        shift = len(new) - (b - a)
        cuts = {(cs + (shift if cs > a else 0), ce + (shift if cs > a else 0)): why for (cs, ce), why in cuts.items()}
    if cuts:
        text, _ = _cut_spans(text, cuts)
    return text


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
    by_position = _rewrite_collection_entries(converted_text)
    if by_position is not None:
        converted_text = by_position
    elif _unused_collections:
        cuts = {}
        for start, end in _object_spans(converted_text).items():
            head = converted_text[start:end]
            head = head[:head.find("{", 1)] if "{" in head[1:] else head
            found = re.search(r'"name"\s*:\s*"([^"]+)"', head)
            if found and found.group(1) in _unused_collections and '"operation' not in head:
                cuts[(start, end)] = f"collection '{found.group(1)}'"
        converted_text, _ = _cut_spans(converted_text, cuts)

    # 2. Replace "body": "<index_file>" → "configset-path": "configsets/<name>" for each index.
    #    Index specs use "body" as a string file path; operation "body" fields are dicts/objects,
    #    so a string-value match is safe here.
    for index in ([] if by_position is not None else rendered_workload.get("indices", [])):
        name = index.get("name")
        body_file = index.get("body")
        if name and body_file:
            configset_path = f"configsets/{name}"
            # the file name is often a template, "{{ index_body | default('index.json') }}": it is the same index entry
            converted_text = re.sub(
                rf'"body"\s*:\s*"(?:{re.escape(body_file)}|\{{\{{[^"]*?{re.escape(body_file)}[^"]*?\}}\}})"',
                f'"configset-path": "{configset_path}"',
                converted_text,
            )
            # a body that names a template variable ("{{ index_body }}") is the same file, once for each index
            # the name too can be a variable of the parameters the conversion was given, when the workload has the one index
            # with several, a name that is a template counts when it holds the rendered name as its default: "{{ n | default('target_index') }}"
            named = (rf'(?:{re.escape(name)}|\{{\{{[^"]*\}}\}})' if len(rendered_workload.get("indices", [])) == 1
                     else rf'(?:{re.escape(name)}|\{{\{{[^"}}]*default\(\s*[\'"]{re.escape(name)}[\'"]\s*\)[^"}}]*\}}\}})')
            converted_text = re.sub(
                rf'("name"\s*:\s*"{named}"\s*,\s*)"body"\s*:\s*"\{{\{{[^"]*\}}\}}"',
                lambda m: f'{m.group(1)}"configset-path": "{configset_path}"',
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


def _convert_task_items(ops_list: list, tokens: list, issues: list, skipped: list, defined=frozenset()):
    """Convert the tasks of a fragment that is a list of schedule tasks, in place: the operation each one names or defines.

    A string that is the name of an operation the workload defines (*defined*) refers to it and is left as it is; any other
    string is an operation type of OpenSearch Benchmark and is renamed."""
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
                if new_op and new_op != op and op not in defined:
                    item["operation"] = new_op
        elif isinstance(op, dict):
            held = re.fullmatch(r"__J_(\d+)__", str(op.get("index", "")))
            if op.get("operation-type") in ("delete-index", "create-index") and held and tokens[int(held.group(1))][1]:
                # the collection a setup step names by a template is read as that template, not as its placeholder
                op["index"] = tokens[int(held.group(1))][0]
            _convert_operation(op, issues, skipped, "", "")
        if was_refresh and "name" in item:
            item["name"] = _commit_task_name(item["name"])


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

        # a fragment can sit in a folder of its own (test_procedures/common/schedule.json) and be named by
        # benchmark.collect(parts="common/schedule.json"), so every .json below the folder is converted
        fragments = sorted(os.path.relpath(os.path.join(root, entry), src_subdir)
                           for root, _dirs, entries in os.walk(src_subdir) for entry in entries if entry.endswith(".json"))
        for filename in fragments:
            src_path = os.path.join(src_subdir, filename)
            dst_path = os.path.join(dst_subdir, filename)
            os.makedirs(os.path.dirname(dst_path), exist_ok=True)

            with open(src_path, encoding="utf-8") as f:
                raw = _resolve_version_conditions(f.read())

            failure = None
            try:
                ops_list, tokens = _parse_jinja_fragment(raw, wrap_array=True)
            except ValueError as exc:
                failure = exc
                decided = _resolve_parameter_conditions(raw)
                if decided != raw:
                    try:
                        ops_list, tokens = _parse_jinja_fragment(decided, wrap_array=True)
                        raw, failure = decided, None
                        issues.append(f"{subdir}/{filename}: its Jinja2 conditions were decided by the parameters given to the conversion, "
                                      f"so the branches those parameters do not take are not in the output")
                    except ValueError:
                        pass
            if failure is not None:
                issues.append(f"{subdir}/{filename}: cannot parse as JSON fragment ({failure}); copied verbatim")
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
                # a fragment of schedule tasks (test_procedures/common/*.json, named by benchmark.collect) holds tasks, not procedures
                # (a task's `schedule` is the name of a scheduler, as in "shape"; a procedure's is a list of tasks)
                if any(isinstance(i, dict) and "operation" in i and not isinstance(i.get("schedule"), list) for i in ops_list):
                    defined = set()
                    ops_dir = os.path.join(source_dir, "operations")
                    for root, _dirs, entries in os.walk(ops_dir):
                        for entry in entries:
                            if entry.endswith(".json"):
                                with open(os.path.join(root, entry), encoding="utf-8") as f:
                                    defined.update(re.findall(r'"name"\s*:\s*"([^"]+)"', f.read()))
                    _convert_task_items(ops_list, tokens, issues, skipped, defined)

            # Convert each operation in the fragment; filter out skipped ones
            if subdir == "operations":
                ops_list = [
                    op for op in ops_list
                    if not isinstance(op, dict) or _convert_operation(op, issues, skipped, source_dir, output_dir)
                ]

            converted_text = _serialise_jinja_fragment(ops_list, tokens, wrap_array=True)

            with open(dst_path, "w", encoding="utf-8") as f:
                f.write(converted_text)


def _generate_configset(collection_name: str, properties: dict, output_dir: str, embeddings=()) -> str:
    """
    Generate a Solr configset directory from OpenSearch field mappings.

    Returns:
        Absolute path to the generated configset directory
        (``<output_dir>/configsets/<collection_name>/``)
    """
    from .schema import translate_opensearch_mapping, generate_schema_xml, range_field_names

    configset_dir = os.path.join(output_dir, "configsets", collection_name)
    os.makedirs(configset_dir, exist_ok=True)

    field_defs, copy_fields = translate_opensearch_mapping(properties, multi_valued=_MULTI_VALUED_FIELDS.get(collection_name, ()))
    companions = [name for name, definition in field_defs.items() if definition.get("type") == "location_rpt" and name in _geo_ll_fields]
    for name in companions:
        field_defs[name + GEO_POINT_LATLON_SUFFIX] = {"type": "location_ll", "indexed": True, "stored": False, "docValues": True}
        copy_fields.append((name, name + GEO_POINT_LATLON_SUFFIX))
    _field_types.update({(collection_name, name): definition.get("type") for name, definition in field_defs.items()})
    # a name counts as unanalysed only when it is a string field in every collection that has it
    set_schema_fields({name for _, name in _field_types} | {"id"})
    set_unanalysed_fields({name for _, name in _field_types
                           if all(kind == "string" for (_, other), kind in _field_types.items() if other == name)})
    if range_field_names(properties):
        from . import query as _query
        set_range_fields(_query._range_fields | set(range_field_names(properties)))
    schema_xml = generate_schema_xml(field_defs, copy_fields=copy_fields, unique_key="id", name=collection_name)
    if companions:
        schema_xml = schema_xml.replace(
            "  <!-- Fields -->",
            '  <!-- Spatial: lat/lon point with doc values, beside the point field, for geo_bounding_box and geotile_grid -->\n'
            '  <fieldType name="location_ll" class="solr.LatLonPointSpatialField" docValues="true" />\n\n  <!-- Fields -->', 1)

    # Write schema.xml
    with open(os.path.join(configset_dir, "schema.xml"), "w", encoding="utf-8") as f:
        f.write(schema_xml)

    # Every request of a workload with a nested field must leave the children out of what it counts
    if _has_nested(properties):
        set_nested_fields_present(True)
        set_nested_leaf_types({name: definition.get("type") for name, definition in field_defs.items()})

    # Write minimal solrconfig.xml
    has_objects = _has_objects(properties)
    if has_objects:
        _collections_with_objects.add(collection_name)
    solrconfig_xml = _minimal_solrconfig(flatten_documents=has_objects, embeddings=embeddings,
                                         combiner=_hybrid_workload[0])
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


def _register_transforms_of(tasks):
    """Register the inline ``create-transform`` operations of a schedule, those inside a ``parallel`` task too."""
    for task in tasks:
        if not isinstance(task, dict):
            continue
        parallel = task.get("parallel")
        if isinstance(parallel, dict) and isinstance(parallel.get("tasks"), list):
            _register_transforms_of(parallel["tasks"])
        operation = task.get("operation")
        if isinstance(operation, dict):
            _register_transform(operation)


def _convert_schedule(tasks, workload, source_dir, output_dir, issues, skipped):
    """The tasks of a schedule with every inline operation converted: a task whose operation is left out goes, and so does a
    parallel task with nothing left in it."""
    # a delete comes before its create in a procedure, so every create is read first
    _register_transforms_of(tasks)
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


def _rename_test_procedures(output_dir: str, renames: dict):
    """Rename the test procedures that carry the name of an OpenSearch feature, where a procedure's own name is written."""
    for root, dirs, files in os.walk(output_dir):
        dirs[:] = [d for d in dirs if d not in {"__pycache__", "configsets"}]
        for entry in files:
            if not entry.endswith(".json"):
                continue
            path = os.path.join(root, entry)
            with open(path, encoding="utf-8") as f:
                text = f.read()
            spans = _object_spans(text)
            edits = []
            for old, new in renames.items():
                for found in re.finditer(rf'("name"\s*:\s*)"{re.escape(old)}"', text):
                    # only the object that holds the name directly, and only when it is a procedure (it has a schedule): an
                    # operation or a corpus with the same name is not renamed, since nothing would rename what refers to it
                    around = [(a, b) for a, b in spans.items() if a < found.start() < b]
                    if around:
                        a, b = max(around)
                        if '"schedule"' in text[a:b]:
                            edits.append((found.start(), found.end(), found.group(1) + f'"{new}"'))
            new_text = text
            for a, b, replacement in sorted(edits, reverse=True):
                new_text = new_text[:a] + replacement + new_text[b:]
            if new_text != text:
                with open(path, "w", encoding="utf-8") as f:
                    f.write(new_text)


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


_INDEX_NAME = re.compile(r"(?<![A-Za-z0-9_])index_name(?![A-Za-z0-9_])")


def _rename_index_name_parameter(output_dir: str) -> list:
    """
    Rename the workload parameter ``index_name`` to ``collection_name``, the name solr-orbit-workloads uses for it.

    Textual, in the JSON and Markdown files (the Jinja2 variable, the ``{% with %}`` blocks that set it and the README that
    documents it). A ``.py`` file that mentions it is not rewritten: a variable of that name in code may not be the
    parameter, so the file is reported for the author to check.
    """
    unrenamed, renamed = [], False
    for root, dirs, files in os.walk(output_dir):
        dirs[:] = [d for d in dirs if d not in {"__pycache__", "configsets"}]
        for entry in files:
            path = os.path.join(root, entry)
            if entry.endswith((".json", ".md")):
                with open(path, encoding="utf-8") as f:
                    text = f.read()
                new_text = _INDEX_NAME.sub("collection_name", text)
                if new_text != text:
                    renamed = True
                    with open(path, "w", encoding="utf-8") as f:
                        f.write(new_text)
            elif entry.endswith(".py"):
                with open(path, encoding="utf-8") as f:
                    if _INDEX_NAME.search(f.read()):
                        unrenamed.append(os.path.relpath(path, output_dir))
    notes = ["the workload parameter index_name is renamed collection_name in the JSON and Markdown files"] if renamed else []
    return notes + [f"{path} mentions index_name and was not rewritten: check whether it reads the workload parameter"
                    for path in unrenamed]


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
def _declares_index_sort(source_dir: str) -> bool:
    """Whether a file of the workload asks for a sorted index (``index.sort.field``)."""
    for root, _dirs, files in os.walk(source_dir):
        for entry in files:
            if entry.endswith(".json"):
                try:
                    with open(os.path.join(root, entry), encoding="utf-8") as f:
                        if "index.sort.field" in f.read():
                            return True
                except (OSError, UnicodeDecodeError):
                    continue
    return False


_INDEX_SETTINGS_WITH = re.compile(r"\{%\s*with\s+default_index_settings\s*=\s*(?=\{)")
# Index settings that change where documents go when the index is sorted; none of them has a counterpart in the merge policy
_UNCARRIED_SORT_SETTINGS = ("index.sort.missing", "index.sort.mode")
_DELETE_BEFORE_SORT = re.compile(
    r'(?P<delete>\{\{\s*benchmark\.collect\(parts="[^"]*delete_index\.json"\)\s*\}\},?)(?P<gap>\s*)'
    r'(?P<block>\{%\s*with\s+default_index_settings\s*=[^%]*configset_name="(?P<name>[^"]+)")')
_MERGE_POLICY = ('    <mergePolicyFactory class="org.apache.solr.index.SortingMergePolicyFactory">\n'
                 '      <str name="sort">%s</str>\n    </mergePolicyFactory>\n')


def _schema_sorts(schema: str, field: str) -> bool:
    """Whether the schema declares the field with doc values, which an index sort needs."""
    found = re.search(rf'<field\s+name="{re.escape(field)}"[^>]*?(?:type="(?P<type>[^"]+)")[^>]*>', schema)
    if not found:
        return False
    if re.search(r'docValues="true"', found.group(0)):
        return True
    kind = re.search(rf'<fieldType\s+name="{re.escape(found.group("type"))}"[^>]*docValues="true"', schema)
    return bool(kind)


def _closing_brace(text: str, start: int):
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


def _literal_setting(body: str, key: str):
    """(found, value) of a setting written as a JSON string or list of strings; value is None when it holds a Jinja2 expression."""
    found = re.search(r'"%s"\s*:\s*(\[[^\]]*\]|"[^"]*")' % re.escape(key), body)
    if not found:
        return False, None
    raw = found.group(1)
    if "{{" in raw or "{%" in raw:
        return True, None
    value = json.loads(raw)
    return True, [value] if isinstance(value, str) else value


def _enclosing_procedure(text: str, spans: dict, position: int):
    """Name of the innermost object around *position* that holds a ``schedule``, i.e. the test procedure it is written in."""
    best = None
    for start, end in spans.items():
        if start < position < end and '"schedule"' in text[start:end] and (best is None or start > best[0]):
            best = (start, end)
    if best is None:
        return None
    head = text[best[0]:best[1]]
    head = head[:head.find("{", 1)] if "{" in head[1:] else head
    found = re.search(r'"name"\s*:\s*"([^"]+)"', head)
    return found.group(1) if found else None


def _sort_indexes(output_dir: str, issues: list, source_dir: str = None):
    """
    Give each procedure that asks OpenSearch for a sorted index (``index.sort.field`` and ``index.sort.order`` in its index
    settings) a config set whose merge policy sorts the index the same way, and name it in the procedure's ``configset_path``.

    OpenSearch sets the sort on the index writer; Solr's SortingMergePolicyFactory does the same through
    IndexWriterConfig.setIndexSort. A procedure whose sort cannot be carried over (a sort field without doc values, settings
    that are not plain values, ``index.sort.missing`` or ``index.sort.mode``, a config set with a merge policy of its own)
    is left out and the reason is reported: run on an unsorted collection it would measure something else and still succeed.
    """
    collection = _setup["collection"]
    # with several collections every one is sorted the same way, each through a config set of its own named by a suffix
    all_collections = [c for c in ([collection] if collection else _declared_collections)
                       if os.path.isfile(os.path.join(output_dir, "configsets", c, "schema.xml"))]
    schemas = {}
    for c in all_collections:
        with open(os.path.join(output_dir, "configsets", c, "schema.xml"), encoding="utf-8") as f:
            schemas[c] = f.read()
    made = {}
    candidates = [(root, entry) for root, _dirs, files in os.walk(os.path.join(output_dir, "test_procedures")) for entry in files]
    candidates.append((output_dir, "workload.json"))  # procedures written in the workload itself
    for root, entry in candidates:
        path = os.path.join(root, entry)
        if not os.path.isfile(path):
            continue
        with open(path, encoding="utf-8") as f:
            text = f.read()
        spans = _object_spans(text)
        edits = []

        def refuse(position, why):
            procedure = _enclosing_procedure(text, spans, position)
            if procedure:
                _excluded_procedures[procedure] = f"its index sort was not applied: {why}"
                issues.append(f"procedure '{procedure}' is left out: its index sort was not applied: {why}")
            else:
                issues.append(f"{entry}: the index sort was not applied: {why}")

        for opening in _INDEX_SETTINGS_WITH.finditer(text):
            start = opening.end()
            end = _closing_brace(text, start)
            if end is None:
                continue
            body = text[start:end]
            has_field, fields = _literal_setting(body, "index.sort.field")
            if not has_field:
                continue
            if not schemas:
                refuse(start, "the workload has no collection whose config set could be sorted")
                continue
            # a create step with no collection sets up every declared one, and each is sorted the same way
            collections = all_collections
            if fields is None:
                refuse(start, "the sort field is not a plain value")
                continue
            has_order, orders = _literal_setting(body, "index.sort.order")
            if has_order and orders is None:
                refuse(start, "the sort order is not a plain value")
                continue
            orders = (orders or [])
            orders = (orders + ["asc"] * len(fields))[:len(fields)]
            uncarried = [k for k in _UNCARRIED_SORT_SETTINGS if f'"{k}"' in body]
            names = [normalize_field_name(name) for name in fields]
            no_doc_values = sorted({n for n in names for c in collections if not _schema_sorts(schemas[c], n)})
            if uncarried:
                refuse(start, f"{uncarried} have no counterpart in the merge policy")
                continue
            if no_doc_values or any(o not in ("asc", "desc") for o in orders):
                refuse(start, f"{no_doc_values} are not fields with doc values" if no_doc_values else "the order is not asc or desc")
                continue
            sort = ",".join(f"{n} {o}" for n, o in zip(names, orders))
            key = (sort, tuple(collections))
            if key not in made:
                suffix = "_sorted" + (f"_{len(made) + 1}" if made else "")
                targets = []
                for c in collections:
                    config = os.path.join(output_dir, "configsets", c, "solrconfig.xml")
                    with open(config, encoding="utf-8") as f:
                        solrconfig = f.read()
                    if "<indexConfig>" not in solrconfig or "mergePolicyFactory" in solrconfig:
                        refuse(start, f"the config set of {c} has a merge policy of its own" if not collection
                               else "the config set has a merge policy of its own")
                        break
                    targets.append((c, solrconfig))
                else:
                    for c, solrconfig in targets:
                        target = os.path.join(output_dir, "configsets", c + suffix)
                        shutil.copytree(os.path.join(output_dir, "configsets", c), target)
                        with open(os.path.join(target, "solrconfig.xml"), "w", encoding="utf-8") as f:
                            f.write(solrconfig.replace("<indexConfig>", "<indexConfig>\n" + _MERGE_POLICY % sort, 1))
                        issues.append(f"config set {c + suffix}: the merge policy sorts the index by {sort}, as {entry} asks")
                    made[key] = suffix
                if key not in made:
                    continue
            closing = text.index("%}", end)
            if collection:
                name = collection + made[key]
                edits.append((closing, f', configset_path="configsets/{name}", configset_name="{name}" '))
            else:
                edits.append((closing, f', configset_suffix="{made[key]}" '))
        new_text = text
        for position, insertion in sorted(edits, reverse=True):
            before = new_text[:position].rstrip()
            new_text = before + insertion.rstrip() + " " + new_text[position:]
        # a delete step written just before the block deletes the config set the block's create step uploads
        new_text = _DELETE_BEFORE_SORT.sub(lambda m: '{% with configset_name="' + m.group("name") + '" %}' + m.group("delete")
                                           + "{% endwith %}" + m.group("gap") + m.group("block"), new_text)
        if new_text != text:
            with open(path, "w", encoding="utf-8") as f:
                f.write(new_text)
    if source_dir:
        for root, _dirs, files in os.walk(source_dir):
            if os.path.basename(root) == "test_procedures":
                continue
            for entry in files:
                if entry.endswith(".json") and entry != "workload.json":
                    with open(os.path.join(root, entry), encoding="utf-8", errors="replace") as f:
                        if "index.sort.field" in f.read():
                            issues.append(f"{entry}: the index sort it declares was not applied: only a sort named in a "
                                          "procedure's index settings is carried over, and every procedure here runs on an unsorted collection")


# The two shared parts of a converted workload in Solr's terms: the cluster state read for a health check, and an optimize alone
_CHECK_CLUSTER_HEALTH_PART = """{
  "name": "check-cluster-health",
  "operation": {
    "operation-type": "raw-request",
    "method": "GET",
    "path": "/solr/admin/collections?action=CLUSTERSTATUS&wt=json"
  }
}
"""
_OPTIMIZE_PART = """{
  "operation": {
    "operation-type": "optimize"{% if max_segments is defined %},
    "max-segments": {{ max_segments }}{% endif %}
  }
}
"""


def _write_workloads_parts(output_dir: str, issues: list):
    """
    Write the cluster-health and force-merge parts of a converted workload for Solr.

    Upstream waits for the cluster to be green, which a Solr collection creation already is when it returns, and after a
    force-merge refreshes and waits for merges, which Solr's synchronous optimize has finished. A part that is not the
    converted upstream one is left as it is.
    """
    parts = os.path.join(output_dir, "common_operations")
    for filename, marker, text, said in (
        ("check_cluster_health.json", '"operation-type": "cluster-health"', _CHECK_CLUSTER_HEALTH_PART,
         "check-cluster-health reads the cluster state and does not wait for a status: a Solr collection creation has returned when it is read"),
        ("force_merge.json", '"operation-type": "wait-for-merges"', _OPTIMIZE_PART,
         "the force-merge part is an optimize alone: Solr's optimize returns when the merge is done, "
         "so the refresh and the wait for merges that follow it upstream are left out"),
    ):
        path = os.path.join(parts, filename)
        if os.path.isfile(path):
            with open(path, encoding="utf-8") as f:
                if marker not in f.read():
                    continue
            with open(path, "w", encoding="utf-8") as f:
                f.write(text)
            issues.append(f"{filename}: {said}")


_CHECK_CLUSTER_HEALTH_TASK = ('{"name": "check-cluster-health", "operation": {"operation-type": "raw-request", "method": "GET", '
                              '"path": "/solr/admin/collections?action=CLUSTERSTATUS&wt=json"}}')
_OPTIMIZE_OPERATION = '{"operation-type": "optimize"{% if max_segments is defined %}, "max-segments": {{ max_segments }}{% endif %}}'
# the task after a force merge is named after a commit by the time this runs: the rename of refresh-after-* comes first
_AFTER_FORCE_MERGE_TASKS = ("commit-after-force-merge", "refresh-after-force-merge", "wait-until-merges-finish")


def _write_workloads_tasks(output_dir: str, issues: list):
    """
    The same forms as ``_write_workloads_parts`` for the tasks a test procedure writes inline.

    The cluster-health task, the force-merge operation (upstream gives it a request timeout and a parameter of its own) and
    the refresh and the wait for merges after it. Textual, like the exclusions, because Jinja2 keeps the file from being parsed.
    """
    folder = os.path.join(output_dir, "test_procedures")
    if not os.path.isdir(folder):
        return
    for entry in sorted(os.listdir(folder)):
        if not entry.endswith(".json"):
            continue
        path = os.path.join(folder, entry)
        with open(path, encoding="utf-8") as f:
            text = f.read()
        spans = _object_spans(text)
        edits = []   # (start, end, replacement or None to remove the task)
        for start, end in spans.items():
            body = text[start:end]
            head = body[:body.find("{", 1)] if "{" in body[1:] else body
            name = re.search(r'"name"\s*:\s*"([^"]+)"', head)
            inner = any(start < s2 and e2 <= end for s2, e2 in spans.items())
            if name and name.group(1) == "check-cluster-health" and '"operation-type": "cluster-health"' in body:
                edits.append((start, end, _CHECK_CLUSTER_HEALTH_TASK, "the check-cluster-health task"))
            elif name and name.group(1) in _AFTER_FORCE_MERGE_TASKS and ('"operation-type": "wait-for-merges"' in body
                                                                         or '"operation-type": "commit"' in body):
                edits.append((start, end, None, f"the {name.group(1)} task"))
            elif re.match(r'\{\s*"operation-type"\s*:\s*"optimize"', body) and not inner and "request-timeout" in body:
                collection = re.search(r'"collection"\s*:\s*("(?:[^"\\]|\\.)*")', body)
                replacement = _OPTIMIZE_OPERATION if not collection else _OPTIMIZE_OPERATION.replace(
                    '"optimize"', '"optimize", "collection": ' + collection.group(1), 1)
                edits.append((start, end, replacement, "the optimize operation"))
        if not edits:
            continue
        for start, end, new, _what in sorted(edits, reverse=True):
            if new is None:
                after = re.match(r"\s*,", text[end:])
                if after:
                    end += after.end()
                else:
                    before = re.search(r",\s*$", text[:start])
                    start = before.start() if before else start
                text = text[:start] + text[end:]
            else:
                text = text[:start] + new + text[end:]
        with open(path, "w", encoding="utf-8") as f:
            f.write(text)
        issues.extend(f"{entry}: {what} written as in the shared parts" for *_rest, what in sorted(edits))


_CORPUS_TARGET_KEY = re.compile(r'"target-index"(\s*:)')


def _rename_corpus_target(output_dir: str):
    """The key a corpus names its collection by is ``target-collection`` here. With one collection the loader falls back to it,
    with several it is mandatory."""
    path = os.path.join(output_dir, "workload.json")
    if not os.path.isfile(path):
        return
    with open(path, encoding="utf-8") as f:
        text = f.read()
    new_text = _CORPUS_TARGET_KEY.sub(r'"target-collection"\1', text)
    if new_text != text:
        with open(path, "w", encoding="utf-8") as f:
            f.write(new_text)


# The two shared parts of a converted workload in Solr's terms: the cluster state read for a health check, and an optimize alone
_CHECK_CLUSTER_HEALTH_PART = """{
  "name": "check-cluster-health",
  "operation": {
    "operation-type": "raw-request",
    "method": "GET",
    "path": "/solr/admin/collections?action=CLUSTERSTATUS&wt=json"
  }
}
"""
_OPTIMIZE_PART = """{
  "operation": {
    "operation-type": "optimize",
    "request-timeout": {{ request_timeout | default(60) | tojson }}{% if max_segments is defined %},
    "max-segments": {{ max_segments }}{% endif %}
  }
}
"""


def _write_workloads_parts(output_dir: str, issues: list):
    """
    Write the cluster-health and force-merge parts of a converted workload for Solr.

    Upstream waits for the cluster to be green, which a Solr collection creation already is when it returns, and after a
    force-merge refreshes and waits for merges, which Solr's synchronous optimize has finished. A part that is not the
    converted upstream one is left as it is.
    """
    parts = os.path.join(output_dir, "common_operations")
    for filename, marker, text, said in (
        ("check_cluster_health.json", '"operation-type": "cluster-health"', _CHECK_CLUSTER_HEALTH_PART,
         "check-cluster-health reads the cluster state and does not wait for a status: a Solr collection creation has returned when it is read"),
        ("force_merge.json", '"operation-type": "wait-for-merges"', _OPTIMIZE_PART,
         "the force-merge part is an optimize alone: Solr's optimize returns when the merge is done, "
         "so the refresh and the wait for merges that follow it upstream are left out"),
    ):
        path = os.path.join(parts, filename)
        if os.path.isfile(path):
            with open(path, encoding="utf-8") as f:
                if marker not in f.read():
                    continue
            with open(path, "w", encoding="utf-8") as f:
                f.write(text)
            issues.append(f"{filename}: {said}")


_CHECK_CLUSTER_HEALTH_TASK = ('{"name": "check-cluster-health", "operation": {"operation-type": "raw-request", "method": "GET", '
                              '"path": "/solr/admin/collections?action=CLUSTERSTATUS&wt=json"}}')
# the request timeout the shared force-merge part gives, for a force-merge that upstream names by its type and gives none
_RAW_REQUEST_TIMEOUT = "{{ request_timeout | default(60) | tojson }}"


def _optimize_operation(collection, timeout):
    """The force-merge a procedure spells out, as Solr runs it. ``timeout`` is the request timeout upstream gave it (a number or a
    Jinja2 expression), which an optimize that rewrites a large index needs: the answer comes when the merge is done."""
    named = f', "collection": {collection}' if collection else ""
    limit = f', "request-timeout": {timeout}' if timeout else ""
    return f'{{"operation-type": "optimize"{named}{limit}{{% if max_segments is defined %}}, "max-segments": {{{{ max_segments }}}}{{% endif %}}}}'


# the task after a force merge is named after a commit by the time this runs: the rename of refresh-after-* comes first
_AFTER_FORCE_MERGE_TASKS = ("commit-after-force-merge", "refresh-after-force-merge", "wait-until-merges-finish")


def _write_workloads_tasks(output_dir: str, issues: list):
    """
    The same forms as ``_write_workloads_parts`` for the tasks a test procedure writes inline.

    The cluster-health task, the force-merge operation (it keeps the request timeout upstream gives it, a parameter of its own
    is the segment count) and the refresh and the wait for merges after it. Textual, like the exclusions, because Jinja2 keeps the file from being parsed.
    """
    folder = os.path.join(output_dir, "test_procedures")
    if not os.path.isdir(folder):
        return
    for entry in sorted(os.listdir(folder)):
        if not entry.endswith(".json"):
            continue
        path = os.path.join(folder, entry)
        with open(path, encoding="utf-8") as f:
            text = f.read()
        spans = _object_spans(text)
        edits = []   # (start, end, replacement or None to remove the task)
        for start, end in spans.items():
            body = text[start:end]
            head = body[:body.find("{", 1)] if "{" in body[1:] else body
            name = re.search(r'"name"\s*:\s*"([^"]+)"', head)
            inner = any(start < s2 and e2 <= end for s2, e2 in spans.items())
            if name and name.group(1) == "check-cluster-health" and '"operation-type": "cluster-health"' in body:
                edits.append((start, end, _CHECK_CLUSTER_HEALTH_TASK, "the check-cluster-health task"))
            elif name and name.group(1) in _AFTER_FORCE_MERGE_TASKS and ('"operation-type": "wait-for-merges"' in body
                                                                         or '"operation-type": "commit"' in body):
                edits.append((start, end, None, f"the {name.group(1)} task"))
            elif re.match(r'\{\s*"operation-type"\s*:\s*"optimize"', body) and not inner and "request-timeout" in body:
                collection = re.search(r'"collection"\s*:\s*("(?:[^"\\]|\\.)*")', body)
                timeout = re.search(r'"request-timeout"\s*:\s*(\d+|\{\{.*?\}\})', body)
                edits.append((start, end, _optimize_operation(collection and collection.group(1), timeout and timeout.group(1)),
                              "the optimize operation"))
            elif not inner and (bare := re.match(r'\{[^{}]*?("operation"\s*:\s*)"force-merge"', body)):
                # a task that names the operation by its type, which no workload defines: it has no request timeout of its own
                end_of_name = bare.end()
                edits.append((start + bare.start(1), start + end_of_name,
                              '"operation": ' + _optimize_operation(None, _RAW_REQUEST_TIMEOUT), "the force-merge task named by its type"))
        if not edits:
            continue
        for start, end, new, _what in sorted(edits, reverse=True):
            if new is None:
                after = re.match(r"\s*,", text[end:])
                if after:
                    end += after.end()
                else:
                    before = re.search(r",\s*$", text[:start])
                    start = before.start() if before else start
                text = text[:start] + text[end:]
            else:
                text = text[:start] + new + text[end:]
        with open(path, "w", encoding="utf-8") as f:
            f.write(text)
        issues.extend(f"{entry}: {what} written as in the shared parts" for *_rest, what in sorted(edits))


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

    Written for what was measured against Solr 10.1.0 and 11.0.0: non-negative longs (JavaBin SLONG) and strings.
    """
    body = bytes([0x80 | len(values)])
    for v in values:
        if isinstance(v, str):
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


def _search_after_body(body: dict, collection: str):
    """
    The Solr body for an OpenSearch search_after, a cursorMark built from the values. Raises ``ValueError`` when it cannot be built.

    A cursor's sort must end with the uniqueKey: ``id`` in the direction of the last sort clause, with a tie-break
    value that sorts after every id (``~``) for asc and before every id (empty) for desc, so that documents equal to
    the search_after values are skipped as OpenSearch skips them. Only plong sort fields with non-negative values are
    carried, the case measured against OpenSearch; for anything else the operation is left out, because a search that
    drops the values would fetch the first page again and report success.
    """
    after, sort = body.get("search_after"), body.get("sort")
    known = {name for name, _ in _field_types}
    if collection not in known:
        # an operation names its collection with a template ({{ index_name | default('big5') }}), which is a placeholder while
        # it is converted, or with a list of collections (an index pattern spelt out); the field types are kept under each
        # declared collection, and the first one that has them speaks for the list
        listed = [name for name in str(collection).split(",") if name in known]
        collection = listed[0] if listed else _setup["collection"]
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
            or any(_field_types.get((collection, normalize_field_name(f))) not in ("plong", "pdate") for f, _ in fields)):
        raise ValueError("search_after is carried for plong and pdate sort fields with non-negative values only")
    after = [_cursor_value(_field_types[(collection, normalize_field_name(f))], v) for (f, _), v in zip(fields, after)]
    if any(v is None for v in after):
        raise ValueError("search_after is carried for plong and pdate sort fields with non-negative values only")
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
    # the tasks of one transform are converted last to first below, so what a create names is read first
    for m in re.finditer(r'"operation"\s*:\s*(?=\{(?![{%#]))', text):
        if m.end() in spans and re.search(r"create-transform|wait-for-transform", text[m.end():spans[m.end()]]):
            try:
                found, found_tokens = _parse_jinja_fragment(text[m.end():spans[m.end()]])
            except ValueError:
                continue
            if isinstance(found, dict):
                _register_transform(found, found_tokens)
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
            # the operation's own `index` parameter (a key at the depth of the object's first key) names a collection in Solr
            first_key = re.match(r"\{\s*\n([ \t]*)", converted)
            if first_key:
                converted = re.sub(rf'(?m)^({first_key.group(1)})"index"(\s*:)', r'\1"collection"\2', converted)
            for old_op, new_op in _OP_MAP.items():
                if old_op != new_op:
                    converted = re.sub(rf'("operation-type"\s*:\s*"){re.escape(old_op)}(")', rf"\1{new_op}\2", converted)
            text = text[:start] + converted + text[end:]
    # a task taken out of the end of a schedule leaves the comma that followed the one before it
    return _without_trailing_commas(text) if cut_any else text


def _is_opensearch_body(body):
    """A search body written in OpenSearch DSL: a dict whose `query`, if it has one, is an object.

    A body with no `query` at all (only `aggs`, or only `size`) is still OpenSearch DSL and must be
    translated; a `query` that is already a string is Solr's and is left alone, and so is a body of `queries`
    (the combiner's request, which OpenSearch's DSL has no top-level key for).
    """
    return isinstance(body, dict) and "queries" not in body and (("query" not in body) or isinstance(body["query"], dict))


# --- transforms -----------------------------------------------------------------------------------------------------------
# OpenSearch's transform job pivots one index into a summary index. Solr has no job: a streaming expression reads the
# source sorted, rolls it up and `update`s the summary collection, and it returns when that is written. A pivot becomes
#   delete-transform -> delete-collection of the target, create-transform -> create-collection (the default config set, which
#   types a field by the suffix the expression gives it), start-transform -> streaming-expression, and wait-for-transform
#   goes, because the expression has returned when the target is written.
# A pivot the translation cannot express is left out whole, with the reason.
_transforms = {}    # transform id -> {"source", "target", "expression"} or {"reason"}
_transform_waits = {}    # transform id -> seconds the workload waits for it to finish

_TRANSFORM_OPS = ("create-transform", "start-transform", "wait-for-transform", "delete-transform")
# an aggregation of the plugin -> the metric a rollup computes; the suffix types the field in the target collection
_TRANSFORM_METRICS = {"value_count": ("count", "_l"), "avg": ("avg", "_d"), "sum": ("sum", "_d"), "min": ("min", "_d"), "max": ("max", "_d")}


_FIXED_INTERVAL_MS = {"ms": 1, "s": 1000, "m": 60000, "h": 3600000, "d": 86400000}


def _fixed_interval_ms(value):
    """A ``fixed_interval`` such as ``1m`` or ``30s`` in milliseconds; None for anything else."""
    match = re.fullmatch(r"([1-9][0-9]*)(ms|s|m|h|d)", value) if isinstance(value, str) else None
    return int(match.group(1)) * _FIXED_INTERVAL_MS[match.group(2)] if match else None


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
    """The entry of ``_transforms`` for a ``create-transform`` operation."""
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


def _register_transform(op, tokens=()):
    """Remember a ``create-transform`` operation, so that the tasks of the same transform that come before or after it can be written.

    ``tokens`` are the Jinja2 tokens of the text the operation was read from. The task that starts the transform is read from another
    text, with tokens of its own, so a parameter that reached the expression is written into it here."""
    if (op.get("operation-type") or op.get("type")) == "wait-for-transform" and isinstance(op.get("transform-id"), str):
        # a streaming expression has no job to wait for, so the longest the workload waits is how long the expression may run
        waits = [w for w in (_seconds(op.get("timeout")), _seconds(op.get("transform-timeout"))) if w]
        if waits:
            _transform_waits[op["transform-id"]] = max(waits)
    if (op.get("operation-type") or op.get("type")) == "create-transform" and isinstance(op.get("transform-id"), str):
        entry = _transform_expression(op["transform-id"], op)
        for idx, (original, _quoted) in enumerate(tokens):
            if "expression" in entry and original.startswith("{{"):
                entry["expression"] = entry["expression"].replace(f"__J_{idx}__", original)
        _transforms.setdefault(op["transform-id"], entry)


def _convert_transform_operation(op, issues, skipped):
    """Rewrite a transform operation in place as its Solr counterpart. False: the task goes."""
    op_type = op.get("operation-type") or op.get("type")
    entry = _transforms.get(op.get("transform-id"))
    if entry is None:
        return _exclude(op, f"transform '{op.get('transform-id')}' is not created in the procedure", skipped, label=op_type)
    if "reason" in entry:
        issues.append(entry["reason"]) if entry["reason"] not in issues else None
        return _exclude(op, entry["reason"], skipped, label=op_type)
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
        if transform_id in _transform_waits:
            # the request answers when the target is written, which is what the wait was for
            # and it is a parameter, since a pivot of the whole corpus can take longer than the workload waits upstream
            op["request-timeout"] = f"{_RAW}{{{{ transform_timeout | default({_transform_waits[transform_id]}) | tojson }}}}{_RAW}"
    return True


def _unsupported_ops():
    """The operation types with no counterpart, less the two a vectorsearch workload turns into a backup and a restore."""
    if _source_name[0] == "vectorsearch":
        return (_UNSUPPORTED_OPS - set(_COLLECTION_BACKUP_OPS)) | (set(_COLLECTION_BACKUP_DROPPED) - _NO_RUNNER_OPS)
    return _UNSUPPORTED_OPS


def _convert_backup_operation(op, op_type):
    """``create-snapshot`` -> ``backup-collection`` and ``restore-snapshot`` -> ``restore-collection``, on the collection the body names.

    The snapshot is the backup's name; the location is the ``location`` of the snapshot repository settings of the run, which has no
    default because the path a node allows is the node's."""
    body = op.pop("body", None) or {}
    op["operation-type"] = _COLLECTION_BACKUP_OPS[op_type]
    op["collection"] = op.pop("index", None) or body.get("indices")
    op["backup-name"] = op.pop("snapshot")
    op["location"] = "{{ (snapshot_repository_settings | default({})).location }}"
    for key in ("repository", "wait-for-completion", "completion-recheck-wait-period", "include-in-reporting"):
        op.pop(key, None)


def _exclude(op, reason, skipped, label=None):
    """Leave an operation out of the output and remember why; a stub that measures something else is worse."""
    name = op.get("name")
    if name:
        # a task that names the operation is taken out by name; an inline one with no name goes with the task it sits in
        _excluded_operations[name] = reason
    item = label or name or op.get("operation-type") or "?"
    _skip_reasons.setdefault(item, reason)
    skipped.append(item)
    return False


_JINJA_IF_TAG = re.compile(r"\{%-?\s*(?P<tag>if|elif|else|endif)\b(?P<cond>[^%]*?)-?%\}")


# Parameters that only a left-out feature reads: a branch that tests one is never taken, so it is cut, with the reason
_LEFT_OUT_PARAMETERS = {
    "use_snapshot": None,  # the reason is _SNAPSHOT_REASON
    "generated_corpus": "the corpus it names is generated by a script the workload does not ship",
    "ingest_pipeline": "it selects an ingest pipeline, and the ingest pipelines are left out",
}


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


def _without_branches_of(text: str, parameters):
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
        kept, resolved = "", True
        for i, tag in enumerate(branches[:-1]):
            body = text[tag.end():branches[i + 1].start()]
            if tag.group("tag") == "else":
                kept = body
                break
            value = _dead_condition(tag.group("cond"), parameters)
            if value is None:
                resolved = False
                break
            if value is True:
                kept = body
                break
        if not resolved:
            position = opening.end()
            continue
        cut.extend(name for name in parameters if re.search(rf"\b{re.escape(name)}\b", text[opening.start():close.end()]))
        text = text[:opening.start()] + kept.strip() + text[close.end():]
        position = opening.start()


def _without_snapshot_branch(text: str):
    """*text* without the ``use_snapshot`` branches (see ``_without_branches_of``), and the number of blocks removed."""
    new_text, cut = _without_branches_of(text, ("use_snapshot",))
    return new_text, len(cut)


def _drop_left_out_branches(output_dir: str, issues: list):
    """Cut the branches that test a parameter only a left-out feature reads, in the workload and its shared parts."""
    paths = [os.path.join(output_dir, "workload.json")]
    parts = os.path.join(output_dir, "common_operations")
    if os.path.isdir(parts):
        paths += [os.path.join(parts, entry) for entry in sorted(os.listdir(parts))]
    for path in paths:
        if not path.endswith(".json") or not os.path.isfile(path):
            continue
        with open(path, encoding="utf-8") as f:
            text = f.read()
        new_text, cut = _without_branches_of(text, tuple(_LEFT_OUT_PARAMETERS))
        if new_text == text:
            continue
        with open(path, "w", encoding="utf-8") as f:
            f.write(new_text)
        for name in dict.fromkeys(cut):
            issues.append(f"{os.path.basename(path)}: the branch on '{name}' is left out: "
                          f"{_LEFT_OUT_PARAMETERS[name] or _SNAPSHOT_REASON}")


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


def _cut_spans(text: str, cuts: dict):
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
    text = _without_trailing_commas(text)
    text, emptied = _without_empty_schedules(text)
    dropped.extend(emptied)
    return text, dropped


# A task that passes a search pipeline in its request parameters; the operations that create one have no Solr counterpart
_PIPELINE_PARAM = re.compile(r'"search-pipeline"\s*:')
_PIPELINE_REASON = ("its tasks pass a search pipeline and the operations that create the pipelines have no Solr counterpart; Solr "
                    "ignores the unknown parameter, so it would measure the plain search under a pipeline's name")


# A schedule task that carries its operation in place: {"operation": {"operation-type": "put-settings", ...}}
_INLINE_TASK = re.compile(r'\{\s*"operation"\s*:\s*\{\s*"operation-type"\s*:\s*"([^"]+)"')


def _remove_excluded_tasks(output_dir: str, workload_name: str, issues: list, skipped: list = None, source_name: str = None):
    """Take the schedule tasks that run a skipped operation, and the procedures that exist only for one, out of the
    test procedures. Textual, like the renaming: a procedure Jinja2 cannot parse is copied as text."""
    names = sorted(_excluded_operations, key=len, reverse=True)
    task = re.compile(r'"operation"\s*:\s*"(%s)"' % "|".join(re.escape(n) for n in names)) if names else None
    # a task that names an operation type no operation defines ("operation": "deploy-ml-model") runs that type as it is
    bare_types = sorted(_unsupported_ops() | _NO_RUNNER_OPS, key=len, reverse=True)
    bare = re.compile(r'"operation"\s*:\s*"(%s)"' % "|".join(re.escape(n) for n in bare_types))
    # keyed by the collection of the workload, or by its folder when the collection is a parameter of it (neural_search)
    procedures = {name: why for (workload, name), why in _EXCLUDED_PROCEDURES.items() if workload in (workload_name, source_name)}
    procedures.update(_excluded_procedures)
    removed_files = set()
    dropped_refs = []      # (folder, path) of the fragments that a procedure which was dropped collected
    for root, _dirs, files in os.walk(output_dir):
        # the procedures live in test_procedures/ (or a folder of it that benchmark.collect names), or inline in the workload's own folder;
        # the tasks of a shared fragment sit in common_operations/, and the definitions of the operations in operations/
        if os.path.relpath(root, output_dir).split(os.sep)[0] not in ("test_procedures", ".", "operations", "common_operations"):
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
                if found and '"schedule"' in head and _PIPELINE_PARAM.search(text[start:end]) and found.group(1) not in procedures:
                    procedures[found.group(1)] = _PIPELINE_REASON
                if found and found.group(1) in procedures and '"schedule"' in text[start:end]:
                    cuts[(start, end)] = f"procedure '{found.group(1)}': {procedures[found.group(1)]}"
                    dropped_refs.extend((root, ref) for ref in _collected_parts(text[start:end]))
                elif task and (hit := task.search(head)):
                    cuts[(start, end)] = f"task of '{hit.group(1)}' in {entry}"
                elif (named := bare.match(text[start:end]) or bare.match(text[start:end].lstrip("{ \n\t"))) and not text[start:end].count('"schedule"'):
                    # a task that names an operation type no operation of the workload defines
                    kind = named.group(1)
                    _skip_reasons.setdefault(kind, _OP_REASONS.get(kind) or f"operation type '{kind}' has no Solr counterpart")
                    if skipped is not None and kind not in skipped:
                        skipped.append(kind)
                    cuts[(start, end)] = f"task of type '{kind}' in {entry}"
                elif (inline := _INLINE_TASK.match(text[start:end])) and (inline.group(1) in _unsupported_ops() or inline.group(1) in _NO_RUNNER_OPS):
                    # a task that defines its operation in place, with no name to be matched by
                    cuts[(start, end)] = f"inline task of type '{inline.group(1)}' in {entry}"
                elif found and found.group(1) in _excluded_operations and '"operation-type"' in text[start:end] \
                        and '"schedule"' not in text[start:end]:
                    # a definition kept as text, because Jinja2 inside a string kept the file from being parsed;
                    # one that is the value of a task's "operation" takes the task with it, or the key would be left with no value
                    span = (start, end)
                    if re.search(r'"operation"\s*:\s*$', text[:start]):
                        span = min(((s, e) for s, e in _object_spans(text).items() if s < start and e >= end),
                                   key=lambda se: se[1] - se[0], default=span)
                    cuts[span] = f"operation '{found.group(1)}' in {entry}"
            if not cuts:
                continue
            text, dropped = _cut_spans(text, cuts)
            if not text.strip() or not re.sub(r"[\s,\[\]]", "", text):
                os.remove(path)
                removed_files.add(os.path.relpath(path, output_dir).replace(os.sep, "/"))
            else:
                with open(path, "w", encoding="utf-8") as f:
                    f.write(text)
            issues.extend(f"removed {d}" for d in dropped)
    for folder in ("test_procedures", "operations", "common_operations"):
        for root, dirs, files in os.walk(os.path.join(output_dir, folder), topdown=False):
            if not dirs and not files and root != output_dir:
                try:
                    os.rmdir(root)
                except OSError:
                    pass

    # a procedure that collects a schedule file whose every task was left out has nothing left to run: it goes too
    for root, _dirs, files in os.walk(output_dir):
        if not task or os.path.relpath(root, output_dir).split(os.sep)[0] not in ("test_procedures", "."):
            continue
        for entry in files:
            if not entry.endswith(".json"):
                continue
            path = os.path.join(root, entry)
            with open(path, encoding="utf-8") as f:
                text = f.read()
            cuts = {}
            for start, end in _object_spans(text).items():
                segment = text[start:end]
                found = re.search(r'"name"\s*:\s*"([^"]+)"', segment)
                refs = re.findall(r'benchmark\.collect\s*\(\s*parts\s*=\s*"([^"]+)"', segment)
                gone = [ref for ref in refs if any(r.endswith(ref.replace("../", "").lstrip("./")) for r in removed_files)
                        or not os.path.isdir(os.path.dirname(os.path.join(root, ref)))]
                if found and '"schedule"' in segment and gone:
                    cuts[(start, end)] = f"procedure '{found.group(1)}': every task of {gone[0]} was left out"
                    dropped_refs.extend((root, ref) for ref in refs)
            if cuts:
                text, dropped = _cut_spans(text, cuts)
                if not re.sub(r"[\s,\[\]]", "", text):
                    # a file with no procedure left collects to nothing, and the comma that follows it in the list would be a syntax error
                    os.remove(path)
                else:
                    with open(path, "w", encoding="utf-8") as f:
                        f.write(text)
                issues.extend(f"removed {d}" for d in dropped)
    _remove_orphaned_fragments(output_dir, dropped_refs, issues)
    _name_a_default_procedure(output_dir, issues)


# The keys of a search body that choose which fields a hit returns and nothing about which hits
_RETURNED_FIELD_KEYS = {"docvalue_fields", "stored_fields", "_source"}

_VECTOR_SEARCH_TYPE = re.compile(r'("operation-type"[ \t]*:[ \t]*"vector-search"[ \t]*,)([ \t]*\n?)([ \t]*)')


def _pass_ef_search_to_vector_search(output_dir: str):
    """Hand ``hnsw_ef_search`` to every ``vector-search`` operation as ``ef_search``.

    In OpenSearch it is an index setting (``knn.algo_param.ef_search``) that Solr has no counterpart of: Solr takes the breadth of a
    vector search with the query. Left as it was, the parameter was read by nothing and dropped, and a search by parent, whose
    breadth is nothing but its ``topK``, looked at ``k`` vectors where OpenSearch looks at ``ef_search``. It is added the way the
    workload adds its other optional keys, so a run that does not set it sends the query as before."""
    for folder in ("operations", "test_procedures", "common_operations"):
        for root, _dirs, files in os.walk(os.path.join(output_dir, folder)):
            for entry in files:
                if not entry.endswith(".json"):
                    continue
                path = os.path.join(root, entry)
                with open(path, encoding="utf-8") as f:
                    text = f.read()
                spans = _object_spans(text)
                converted = text
                # last to first, so a position read from the text is still where it was; an operation that names ef_search keeps its own
                for m in reversed(list(_VECTOR_SEARCH_TYPE.finditer(text))):
                    inside = [start for start, end in spans.items() if start < m.start() and end > m.end()]
                    if inside and "ef_search" in text[max(inside):spans[max(inside)]]:
                        continue
                    added = ('{% if hnsw_ef_search is defined %}"ef_search": {{ hnsw_ef_search }}, {% endif %}'
                             + ("\n" + m.group(3) if m.group(2) else ""))
                    converted = converted[:m.end()] + added + converted[m.end():]
                if converted != text:
                    with open(path, "w", encoding="utf-8") as f:
                        f.write(converted)


def _drop_unused_parameters(output_dir: str, issues: list):
    """Take the keys that nothing of the converted workload reads out of its parameter files.

    A run refuses a parameter the workload does not use, and the parameter files of an OpenSearch workload name what
    only OpenSearch reads (the file of the index body, the id of an ingest pipeline, the k-NN switch of the index)."""
    used = set()
    for folder in ("operations", "test_procedures", "common_operations"):
        for root, _dirs, files in os.walk(os.path.join(output_dir, folder)):
            for entry in files:
                with open(os.path.join(root, entry), encoding="utf-8") as f:
                    used.update(re.findall(r"[A-Za-z_][A-Za-z0-9_]*", f.read()))
    path = os.path.join(output_dir, "workload.json")
    if os.path.isfile(path):
        with open(path, encoding="utf-8") as f:
            used.update(re.findall(r"[A-Za-z_][A-Za-z0-9_]*", f.read()))
    # the Python of a workload reads a parameter by a quoted name
    path = os.path.join(output_dir, "workload.py")
    if os.path.isfile(path):
        with open(path, encoding="utf-8") as f:
            used.update(re.findall(r"""["']([A-Za-z_][A-Za-z0-9_]*)["']""", f.read()))
    for root, _dirs, files in os.walk(os.path.join(output_dir, "params")):
        for entry in sorted(files):
            if not entry.endswith(".json"):
                continue
            path = os.path.join(root, entry)
            try:
                with open(path, encoding="utf-8") as f:
                    data = json.load(f)
            except ValueError:
                continue
            if not isinstance(data, dict):
                continue
            gone = [key for key in data if key not in used]
            if not gone:
                continue
            with open(path, "w", encoding="utf-8") as f:
                json.dump({key: value for key, value in data.items() if key in used}, f, indent=2)
                f.write("\n")
            issues.append(f"{os.path.relpath(path, output_dir)}: {', '.join(gone)} left out, nothing of the converted workload reads "
                          f"{'it' if len(gone) == 1 else 'them'}")


def _name_a_default_procedure(output_dir: str, issues: list):
    """Mark the first procedure that is left as the default when the default one was left out: a workload with procedures and none
    marked ``"default": true`` does not load. Textual, like the cuts: a procedure Jinja2 cannot parse is copied as text."""
    files = []
    for root, dirs, names in os.walk(output_dir):
        dirs.sort()
        if os.path.relpath(root, output_dir).split(os.sep)[0] not in ("test_procedures", "."):
            continue
        files.extend(os.path.join(root, n) for n in sorted(names) if n.endswith(".json") and n != "workload.json")
    texts = {}
    for path in files:
        with open(path, encoding="utf-8") as f:
            texts[path] = f.read()
    flag = re.compile(r'("name"\s*:\s*"([^"]+)"[^{}]*?"default"\s*:\s*)(true|false)')
    found = [(path, m) for path in files for m in flag.finditer(texts[path])]
    if not found or any(m.group(3) == "true" for _path, m in found):
        return
    # a workload whose upstream names no default: the one its README presents first, else the first left
    preferred = _DEFAULT_PROCEDURES.get(_source_name[0])
    path, m = next(((p, hit) for p, hit in found if hit.group(2) == preferred), found[0])
    text = texts[path]
    with open(path, "w", encoding="utf-8") as f:
        f.write(text[:m.start(3)] + "true" + text[m.end(3):])
    issues.append(f"procedure '{m.group(2)}' is the default: the upstream default was left out and a workload needs one")


def _resolve_collection_pattern(op, issues, skipped):
    """Spell out an index pattern (``logs-*``) in an operation's target as the declared collections it matches.

    A read gets all of them as a comma-separated list, which Solr searches as one whole. Any other operation gets the
    first one: a request through a comma-separated path acts on the first collection only, so the others are named in
    ``issues``. A pattern that matches no declared collection leaves the operation out. Returns False in that case.
    """
    target = op.get("collection")
    if not isinstance(target, str) or "*" not in target:
        return True
    matched = [name for name in _declared_collections if fnmatch.fnmatchcase(name, target)]
    op_type = op.get("operation-type") or op.get("type", "")
    op_name = op.get("name", op_type)
    if not matched:
        return _exclude(op, f"target '{target}' matches none of the collections the workload declares: "
                            f"{', '.join(_declared_collections) or 'none'}", skipped)
    if op_type in _PATTERN_READ_OPS:
        op["collection"] = ",".join(matched)
        return True
    op["collection"] = matched[0]
    if len(matched) > 1:
        issues.append(f"{op_name} ({op_type}): target '{target}' matches {len(matched)} collections and a Solr update "
                      f"request acts on the first one only, so it was pointed at '{matched[0]}'; not covered: "
                      f"{', '.join(matched[1:])}")
    return True


def _collected_parts(text: str):
    """The ``parts`` paths that ``benchmark.collect`` names in *text*."""
    return re.findall(r'benchmark\.collect\s*\(\s*parts\s*=\s*"([^"]+)"', text)


def _fragment_inside(output_dir: str, path: str) -> bool:
    """True for a .json file that is not a link and lies under *output_dir*: a ``benchmark.collect`` path comes from the workload that is
    being converted, and nothing outside the output may be read or removed on its say."""
    root = os.path.realpath(output_dir)
    real = os.path.realpath(path)
    return (path.endswith(".json") and os.path.isfile(path) and not os.path.islink(path)
            and os.path.commonpath([root, real]) == root)


def _same_path_by_glob(path: str, pattern: str) -> bool:
    """Whether *path* is one a glob *pattern* names: a ``*`` stands for part of one name and never crosses a folder
    (``fnmatch`` lets it, so ``test_procedures/*.json`` would name every fragment in the folders below)."""
    path_parts, pattern_parts = path.split(os.sep), pattern.split(os.sep)
    return len(path_parts) == len(pattern_parts) and all(fnmatch.fnmatchcase(a, b) for a, b in zip(path_parts, pattern_parts))


def _remove_orphaned_fragments(output_dir: str, dropped_refs: list, issues: list):
    """Delete a fragment file that only a procedure that was dropped collected: nothing runs it, and it would be shipped as dead weight.
    A fragment that a remaining file collects, by its path or by a pattern, stays."""
    candidates = set()
    for root, ref in dropped_refs:
        path = os.path.normpath(os.path.join(root, ref))
        if not os.path.isabs(ref) and not any(c in ref for c in "*?[") and _fragment_inside(output_dir, path):
            candidates.add(path)
    if not candidates:
        return
    pending = list(candidates)
    while pending:     # a fragment can collect another one: when it goes, that one is a candidate too
        path = pending.pop()
        with open(path, encoding="utf-8") as f:
            for ref in _collected_parts(f.read()):
                inner = os.path.normpath(os.path.join(os.path.dirname(path), ref))
                if (not os.path.isabs(ref) and not any(c in ref for c in "*?[") and inner not in candidates
                        and _fragment_inside(output_dir, inner)):
                    candidates.add(inner)
                    pending.append(inner)
    # what a remaining file collects, and what that collects in turn, stays; the rest was only collected by what was dropped
    stack = [os.path.join(root, entry) for root, _dirs, files in os.walk(output_dir) for entry in files
             if entry.endswith(".json") and os.path.join(root, entry) not in candidates]
    kept = set()
    while stack:
        path = stack.pop()
        with open(path, encoding="utf-8") as f:
            refs = _collected_parts(f.read())
        for ref in refs:
            target = os.path.normpath(os.path.join(os.path.dirname(path), ref))
            for c in candidates:
                if c not in kept and _same_path_by_glob(c, target):
                    kept.add(c)
                    stack.append(c)
    for path in sorted(candidates - kept):
        os.remove(path)
        issues.append(f"removed {os.path.relpath(path, output_dir)}: only a procedure that was left out collected it")
    for folder in ("test_procedures", "operations", "common_operations"):
        for root, dirs, files in os.walk(os.path.join(output_dir, folder), topdown=False):
            if not dirs and not files:
                os.rmdir(root)


def _is_raw_search(op):
    """A raw request that posts a query body to `/_search`: a search, whatever type it declares."""
    path = str(op.get("path") or "").split("?")[0].rstrip("/")
    return op.get("operation-type") == "raw-request" and path == "/_search" and isinstance(op.get("body"), dict)


def _convert_operation(op, issues, skipped, source_dir, output_dir):
    """Convert an operation definition dict in-place.

    Returns True if the operation should be kept, False if it should be removed.
    """
    # Such a request names an OpenSearch path, so left as it is it would be sent to a Solr path that does not exist.
    if _is_raw_search(op):
        op["operation-type"] = "search"
        op.pop("path")
        op.pop("method", None)
    op_type = op.get("operation-type") or op.get("type", "")
    op_name = op.get("name", op_type)
    if "name" in op:
        upstream_name = solr_name = op["name"]
        solr_name = _AGG_TOKEN.sub("facet", solr_name)
        for token, replacement in _SOLR_TERMS:
            solr_name = token.sub(replacement, solr_name)
        if solr_name != upstream_name:
            op["name"] = _renamed_operations.setdefault(upstream_name, solr_name)

    if (_source_name[0], op_name) in _LEFT_OUT_OPERATIONS:
        return _exclude(op, _LEFT_OUT_OPERATIONS[(_source_name[0], op_name)], skipped)

    if op_type in _TRANSFORM_OPS:
        _register_transform(op)
        return _convert_transform_operation(op, issues, skipped)

    # a bulk through an ingest pipeline: Solr has no pipeline of that name to apply, so it would index plainly under that name
    if op_type == "bulk" and op.get("pipeline"):
        return _exclude(op, f"it indexes through the ingest pipeline '{op['pipeline']}', which Solr has no counterpart of", skipped)

    if op_type == "index-stats" and _is_merge_wait(op):
        _convert_merge_wait(op)
        return True

    if op_type == "raw-request" and str(op.get("path", "")).startswith("/_plugins/_ppl"):
        logger.warning("Skipping operation '%s': %s", op_name, _PPL_REASON)
        return _exclude(op, _PPL_REASON, skipped)

    if op_type == "create-search-pipeline" and op.get("id") and isinstance(op.get("body"), dict):
        _search_pipeline_bodies[op["id"]] = op["body"]
        set_search_pipelines(_search_pipeline_bodies)

    if op_type == "register-ml-model":
        _registers_embedding_model.append(op_name)
    if _source_name[0] == "vectorsearch" and op_type in _COLLECTION_BACKUP_OPS:
        _convert_backup_operation(op, op_type)
        return True
    if op_type in _unsupported_ops() or op_type in _NO_RUNNER_OPS:
        logger.warning("Skipping unsupported operation '%s' (type: %s)", op_name, op_type)
        why = _OP_REASONS.get(op_type) or (_SNAPSHOT_REASON if op_type in _SNAPSHOT_OPS
                                           else f"operation type '{op_type}' has no Solr counterpart")
        if _source_name[0] == "vectorsearch" and op_type in _COLLECTION_BACKUP_DROPPED:
            why = _COLLECTION_BACKUP_DROPPED[op_type]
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

    # documents with objects go through the handler that flattens them
    if op.get("operation-type") == "bulk-index" and _setup["collection"] in _collections_with_objects:
        op.setdefault("update-handler", _JSON_DOCS_HANDLER)

    if op.get("operation-type") == "bulk-index" and (_zoneless_date_fields or _ZONELESS_DATE_FIELDS.get(_setup["collection"])):
        op.setdefault("zoneless-date-fields", sorted(_zoneless_date_fields | set(_ZONELESS_DATE_FIELDS.get(_setup["collection"], ()))))
    if op.get("operation-type") == "bulk-index" and _coerced_integer_fields:
        op.setdefault("coerce-integer-fields", sorted(_coerced_integer_fields))
    if op.get("operation-type") == "bulk-index" and _epoch_date_fields:
        op.setdefault("epoch-date-fields", dict(_epoch_date_fields))
    if op.get("operation-type") == "bulk-index" and _geo_point_fields:
        op.setdefault("geo-point-fields", sorted(_geo_point_fields))

    # Rename index → collection
    if "index" in op:
        op["collection"] = op.pop("index")
    if "indices" in op:
        op["collection"] = op.pop("indices")
        # the one collection of a list is named as a string: the schema of an operation takes no list
        if isinstance(op["collection"], list) and len(op["collection"]) == 1:
            op["collection"] = op["collection"][0]
    if not _resolve_collection_pattern(op, issues, skipped):
        return False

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
        named_by = op.get("index") if isinstance(op.get("index"), str) else op.get("collection")
        if not setup and isinstance(named_by, str):
            # a step that names its own index, by a template whose default is one of the declared collections:
            # "{{ target_index_name | default('target_index') }}" -> that collection, and the config set of its default name
            named = re.search(r"default\(\s*['\"]([^'\"]+)['\"]\s*\)", named_by)
            declared = named.group(1) if named else named_by
            if declared in _declared_collections:
                setup = _setup_operation(op_type, named_by, configset=declared)
                if setup:
                    for key in ("index", "only-if-exists"):
                        op.pop(key, None)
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

    # A search_after is a page that starts after given sort values: Solr starts a cursor there
    if op_type in ("search", "paginated-search", "scroll-search") and isinstance(op.get("body"), dict) and "search_after" in op["body"]:
        try:
            if op_type != "search":
                raise ValueError("a paged operation starts its own cursor, so a search_after has nowhere to go")
            op["body"] = _search_after_body(op["body"], op.get("collection") or op.get("index") or _setup["collection"])
        except ValueError as exc:
            logger.warning("Skipping operation '%s': %s", op.get("name", "?"), exc)
            return _exclude(op, f"not translated: {exc}", skipped, label=f"{op.get('name', '?')} (not translated: {exc})")
        return True

    # The random-vector-search of vectorsearch sends a {!knn} query of its own, so a request body that only names the fields a hit
    # returns (upstream's params files carry one) has nothing to translate and nothing to refuse
    if (op_type == "search" and op.get("param-source") == "random-vector-search-param-source" and isinstance(op.get("body"), dict)
            and op["body"] and set(op["body"]) <= _RETURNED_FIELD_KEYS):
        op["body"] = {}

    # Translate search body from OpenSearch DSL to Solr JSON DSL
    if op_type in ("search", "paginated-search", "scroll-search"):
        body = op.get("body")
        if _is_opensearch_body(body):
            try:
                # a hybrid query is combined by the search pipeline the request names; Solr's request carries the combination itself
                pipeline = (op.get("request-params") or {}).get("search_pipeline")
                op["body"] = translate_to_solr_json_dsl(body, strict=True, search_pipeline=pipeline)
                if pipeline is not None:
                    op["request-params"].pop("search_pipeline")
                    if not op["request-params"]:
                        del op["request-params"]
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


def _imports_osbenchmark(path: str) -> bool:
    try:
        with open(path, encoding="utf-8") as f:
            return re.search(r"^\s*(?:from|import)\s+osbenchmark\b", f.read(), re.MULTILINE) is not None
    except (OSError, UnicodeDecodeError):
        return False


def _copy_auxiliary_files(source_dir: str, output_dir: str, skip_files: set = None, issues: list | None = None):
    """
    Copy Python param sources and other non-JSON files from source to output.

    Files already handled elsewhere (workload.json, operations/, test_procedures/,
    configsets/) are skipped; everything else is copied verbatim.

    Args:
        source_dir: Source workload directory.
        output_dir: Destination workload directory.
        skip_files: Additional filenames to skip (e.g. index body files like ``index.json``).
        issues: Where to report a Python file that was not copied.

    A Python file that imports ``osbenchmark`` is not copied: Solr Orbit loads every Python file of a workload, so one such
    import stops the whole workload from loading ("Could not load component"), including the operations that do not use it.
    """
    _skip_files = {"workload.json"} | (skip_files or set())
    # These subdirectories are handled by _process_collected_files and _generate_configsets
    skip_dirs = {"__pycache__", ".git", "configsets", "operations", "test_procedures"}

    sources = None
    for root, dirs, files in os.walk(source_dir):
        dirs[:] = [d for d in dirs if d not in skip_dirs]

        rel_root = os.path.relpath(root, source_dir)
        out_root = os.path.join(output_dir, rel_root) if rel_root != "." else output_dir

        for filename in files:
            if filename in _skip_files or filename.endswith(".ppl"):   # a .ppl file is a query of a PPL operation, which is left out
                continue
            src_path = os.path.join(root, filename)
            if filename.endswith(".py") and _imports_osbenchmark(src_path):
                if issues is not None:
                    issues.append(f"{os.path.relpath(src_path, source_dir)}: imports osbenchmark, which Solr Orbit cannot load, so the file is not copied; "
                                  f"the operations that name its param sources or runners need a Solr Orbit version of it")
                continue
            if filename.endswith(".json") and _is_search_body(src_path):
                if sources is None:
                    sources = _source_texts(source_dir)
                if not any(src_path != other and filename in text for other, text in sources):
                    # an OpenSearch search body that nothing names: the converted operations carry their own translated bodies
                    logger.info("Not copying '%s': an OpenSearch search body that nothing in the workload refers to", src_path)
                    continue
            dst_path = os.path.join(out_root, filename)
            if not os.path.exists(dst_path):
                os.makedirs(out_root, exist_ok=True)
                try:
                    shutil.copy2(src_path, dst_path)
                except OSError as exc:
                    logger.warning("Could not copy '%s': %s", src_path, exc)


def _is_search_body(path: str) -> bool:
    """True for a JSON file that holds an OpenSearch search body: an object with a top-level ``query``, ``aggs`` or ``aggregations``."""
    try:
        with open(path, encoding="utf-8") as f:
            data = json.load(f)
    except (OSError, ValueError):
        return False
    return isinstance(data, dict) and any(key in data for key in ("query", "aggs", "aggregations"))


def _source_texts(source_dir: str):
    """(path, text) of the JSON and Python files of the source workload, which can name a file by its name."""
    out = []
    for root, dirs, files in os.walk(source_dir):
        dirs[:] = [d for d in dirs if d not in {"__pycache__", ".git"}]
        for entry in files:
            if entry.endswith((".json", ".py")):
                path = os.path.join(root, entry)
                try:
                    if os.path.getsize(path) < 5_000_000:
                        with open(path, encoding="utf-8", errors="replace") as f:
                            out.append((path, f.read()))
                except OSError:
                    continue
    return out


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
            _convert_task_items(ops_list, tokens, issues, skipped)
            return _serialise_jinja_fragment(_setup_per_collection(ops_list), tokens, wrap_array=True)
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


def _workload_py_todos(output_dir: str, skipped: list, issues: list = None):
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
    if todos and all(hint == _LEFT_OUT_HINT for _, _, hint in todos):
        # everything the file registers belongs to an operation that is left out: nothing runs it, and a runner that is not asynchronous,
        # as upstream registers it, makes the whole workload refuse to load
        os.remove(path)
        if issues is not None:
            issues.append("workload.py is not copied: every source it registers (%s) belongs to an operation that is left out"
                          % ", ".join(call for _, call, _ in todos))
        return []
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
        # an operation left out by its type has no reason in its label: list each reason once, with the operations it covers
        by_reason = {}
        for op in skipped:
            if op in _skip_reasons and " (" not in op:
                by_reason.setdefault(_skip_reasons[op], []).append(op)
        if by_reason:
            skipped_section += "\n### Why they were left out\n\n" + "\n".join(
                f"- {reason}: " + ", ".join(f"`{op}`" for op in ops[:3]) + (f" and {len(ops) - 3} more" if len(ops) > 3 else "")
                for reason, ops in ((r, list(dict.fromkeys(o))) for r, o in by_reason.items())) + "\n"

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


def _has_hybrid_query(source_dir: str) -> bool:
    """Whether a file of the workload holds a ``hybrid`` query, which Solr's combiner answers."""
    pattern = re.compile(r'"hybrid"\s*:')
    for root, _dirs, files in os.walk(source_dir):
        for entry in files:
            if entry.endswith(".json"):
                try:
                    with open(os.path.join(root, entry), encoding="utf-8") as f:
                        if pattern.search(f.read()):
                            return True
                except (OSError, UnicodeDecodeError):
                    continue
    return False


def _minimal_solrconfig(flatten_documents: bool = False, embeddings=(), combiner: bool = False) -> str:
    """Return a minimal solrconfig.xml suitable for benchmark workloads.

    With *flatten_documents* the update chain renames the dots that /update/json/docs puts in the names of flattened leaves.
    With *embeddings*, a list of (input field, output field), the default update chain also embeds each input field with the model
    of the collection's text-to-vector store, and the knn_text_to_vector parser is registered."""
    config = _MINIMAL_SOLRCONFIG
    if combiner:
        # the handler of the JSON requests answers a request with `combiner=true` by running each of its queries and merging the lists;
        # a request without it is answered as the plain handler does
        config = config.replace('<requestHandler name="/query" class="solr.SearchHandler">',
                                '<searchComponent class="solr.CombinedQueryComponent" name="combined_query"/>\n'
                                '  <requestHandler name="/query" class="solr.CombinedQuerySearchHandler">')
    if embeddings:
        return config.replace("</config>", _EMBEDDING_PARSER + _embedding_chain(embeddings, flatten_documents) + "</config>")
    return config.replace("</config>", _FLATTEN_CHAIN + "</config>") if flatten_documents else config


_EMBEDDING_PARSER = ('  <queryParser name="knn_text_to_vector" class="org.apache.solr.languagemodels.search.TextToVectorQParserPlugin"/>\n')


def _embedding_chain(embeddings, flatten_documents: bool) -> str:
    """The default update chain of a collection whose documents carry an embedding of a text field (OpenSearch's text_embedding processor)."""
    processors = []
    if flatten_documents:
        processors.append('    <processor class="solr.FieldNameMutatingUpdateProcessorFactory">\n'
                          '      <str name="pattern">\\.</str>\n      <str name="replacement">_</str>\n    </processor>\n')
    for source, target in embeddings:
        processors.append('    <processor class="solr.languagemodels.update.processor.factory.TextToVectorUpdateProcessorFactory">\n'
                          f'      <str name="inputField">{source}</str>\n      <str name="outputField">{target}</str>\n'
                          f'      <str name="model">{TEXT_TO_VECTOR_MODEL}</str>\n    </processor>\n')
    return ('  <updateRequestProcessorChain name="text-to-vector" default="true">\n' + "".join(processors) +
            '    <processor class="solr.LogUpdateProcessorFactory"/>\n'
            '    <processor class="solr.DistributedUpdateProcessorFactory"/>\n'
            '    <processor class="solr.RunUpdateProcessorFactory"/>\n  </updateRequestProcessorChain>\n')


_MINIMAL_SOLRCONFIG = """<?xml version="1.0" encoding="UTF-8" ?>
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
