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

"""What one conversion knows about the workload it converts, shared by the converter's modules. The containers are filled and emptied in
place, never replaced, so that every module sees the same object; ``_convert_into`` empties them before a conversion."""


# The Jinja2 tokens of the fragment parsed last, for an operation whose string value the translation has to read
jinja_tokens = []


# Variables the source workload is rendered with (set per conversion).
source_variables: dict = {}


renamed_operations = {}


# Operations written as a statement of Solr's SQL handler (a PPL query translated); a procedure that runs one needs the module sql
sql_operations = set()


# Operations left out of the output, by name (after renaming), with the reason; filled as operations are converted
excluded_operations = {}


# the reason of every skipped item as CONVERTED.md lists it, named or not
skip_reasons = {}


# Solr field types of the converted schemas, by (collection, field name); filled when the config sets are generated
solr_field_types = {}


# Procedures left out because their index sort cannot be carried over, by name, with the reason; filled by _sort_indexes
excluded_procedures = {}


source_workload = [""]


# Index names that more than one OSB workload declares, with different mappings. Solr keeps the config it loaded under the name of a
# config set (SOLR-18632: the cache is keyed by path and version, and a config set deleted and uploaded again starts at version 0),
# so two workloads whose config sets are both named after such a collection cannot run one after the other on one node: the collection of
# the second is created from the config of the first. The config sets of these collections are named after the workload as well.
SHARED_INDEX_NAMES = frozenset({"weather-data-2016"})


def configset_name(collection: str) -> str:
    """The name of the config set (and of its folder under ``configsets``) of *collection* in the workload being converted."""
    return f"{source_workload[0]}-{collection}" if collection in SHARED_INDEX_NAMES else collection


# the directory being written, for the passes that convert an operation without being given it
output_folder = [""]


# The bodies of the search pipelines the workload creates, by id: a hybrid query's request names one
search_pipeline_bodies = {}


# The ingest pipelines of the workload that have an update chain (id -> body), and the reason of each that has none (id -> reason)
ingest_chains = {}


ingest_refused = {}


# The names of the bulk operations that index through a pipeline whose chain needs a class of the workload's own (geoip)
geoip_operations = set()


# whether a file of the workload holds a hybrid query, which the handler of the config set answers
hybrid_workload = [False]


# Setup steps written the way solr-orbit-workloads writes them: the collection by name, its config set,
# and shard and replica counts a run can override (num_shards, replication_factor). Filled per workload.
# geo_rpt: the workload asks a geo point for a polygon or a geohash grid, which only the prefix-tree type answers.
# geo_polygon: a geo_polygon query is in the workload, so the point field's type reads shapes with JTS. default_timeout: a procedure sets
# search.default_search_timeout, so the request handlers read the parameter sets that carry it
conversion_setup = {"collection": None, "shards": 1, "replicas": 0, "sorted": False, "source_shards": 1, "geo_polygon": False, "default_timeout": False,
                    "geo_rpt": True}


# what a PPL query over several collections is planned with: {name: {"collection": name in the converted workload, "rows": documents}}
collection_catalog = {}


# the parts of the output that --share-common-parts moved out of it, as paths from the output
removed_parts = []


# Date fields whose mapping accepts an epoch number, with the unit: {field: "epoch_second" | "epoch_millis"}.
# `pdate` takes only ISO-8601, so a bulk operation carries this for the runner to convert those numbers.
epoch_date_fields = {}


geo_point_field_names = set()


# geo_point fields that a geo_bounding_box or a geotile_grid reads: they get a LatLonPointSpatialField companion
geo_ll_fields = set()


zoneless_date_fields = set()


coerced_integer_fields = set()


string_fields = set()


# Names of the collections the workload declares, in declaration order. A target such as `logs-*` is an OpenSearch
# index pattern and Solr has no collection wildcard (`/solr/logs-*/query` answers 404), so it is spelt out from these.
# Filled per workload, like `_setup`.
declared_collections = []


unused_collections = []


# the entries of the "indices" of the rendered workload before the unused ones are taken out, in the order of the file
all_indices = []


# Lucene expressions (OpenSearch's lang "expression") registered as Solr functions, collected per workload:
# name -> (expression with $1..$n, arguments), and the geo fields whose lat/lon the expressions read
expression_functions = {}


expression_geo_fields = []


# The collections whose mapping has objects: their documents are nested JSON, and Solr's /update reads an object as an atomic
# update, while /update/json/docs flattens it into one document, with the leaves named by their path joined with a dot.
# The config set of such a collection renames the dots to underscores, as the schema names its fields, and the bulk-index
# operations that load it name the handler.
collections_with_objects = set()


# --- transforms -----------------------------------------------------------------------------------------------------------
# OpenSearch's transform job pivots one index into a summary index. Solr has no job: a streaming expression reads the
# source sorted, rolls it up and `update`s the summary collection, and it returns when that is written. A pivot becomes
#   delete-transform -> delete-collection of the target, create-transform -> create-collection (the default config set, which
#   types a field by the suffix the expression gives it), start-transform -> streaming-expression, and wait-for-transform
#   goes, because the expression has returned when the target is written.
# A pivot the translation cannot express is left out whole, with the reason.
registered_transforms = {}    # transform id -> {"source", "target", "expression"} or {"reason"}


transform_waits = {}    # transform id -> seconds the workload waits for it to finish


def exclude(op, reason, skipped, label=None):
    """Leave an operation out of the output and remember why; a stub that measures something else is worse."""
    name = op.get("name")
    if name:
        # a task that names the operation is taken out by name; an inline one with no name goes with the task it sits in
        excluded_operations[name] = reason
    item = label or name or op.get("operation-type") or "?"
    skip_reasons.setdefault(item, reason)
    skipped.append(item)
    return False


# the collections a reindex creates for its destination, by task name: (collection, config set directory, source collections)
reindex_targets = {}
