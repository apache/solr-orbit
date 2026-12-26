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

"""What the converter knows by name: the operation types and settings it maps or leaves out, each with its reason."""

import re
from .state import source_workload


# The solr-orbit name of an operation type of OpenSearch Benchmark
OP_MAP = {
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
NO_RUNNER_OPS = {"produce-stream-message", "proto-bulk", "proto-bulk-vector-data-set", "proto-search"}


# The snapshot operations: Solr backs a collection up to a backup repository that is declared in the node's own configuration
# (solr.xml, with the paths it may use), so a benchmark cannot create one, and searchable snapshots have no counterpart at all
SNAPSHOT_OPS = {"wait-for-snapshot-create", "restore-snapshot", "create-snapshot", "delete-snapshot",
                 "delete-snapshot-repository", "create-snapshot-repository"}


# vectorsearch backs a collection up and restores it by the Collections API: the default repository writes to a path the node allows,
# so the two operations that do the work are renamed (the workload's runners ask for the backup and the restore and wait for each
# to finish) and the three that only register or wait are left out, with the reason each one is not needed
COLLECTION_BACKUP_OPS = {"create-snapshot": "backup-collection", "restore-snapshot": "restore-collection"}


COLLECTION_BACKUP_DROPPED = {
    "create-snapshot-repository":
        "Solr writes a backup to the location the backup operation names, through the node's default repository: nothing is registered",
    "wait-for-snapshot-create": "the backup operation returns when the backup is complete",
    "wait-for-recovery": "the restore operation returns when the collection can be searched",
}


SNAPSHOT_REASON = ("snapshots need a repository that Solr declares in the node's configuration (a backup repository), "
                    "which a benchmark cannot set up; searchable snapshots have no Solr counterpart")


# A PPL operation is a search written in the piped query language of OpenSearch's SQL plugin and sent to /_plugins/_ppl: it would answer 404
# on Solr. The nearest Solr thing is its SQL handler (/sql, a module that has to be enabled), another language that can say the simple
# selections and groupings but not a bucket by date or by a CASE expression, so each query needs its own translation
PPL_REASON = ("it is a search in PPL, the piped query language of OpenSearch's SQL plugin (/_plugins/_ppl), which Solr does not have; "
               "the nearest Solr form is its SQL handler (/sql, another language, a module to enable) and needs a translation per query")


# A flush of every index (POST /_flush) would answer 404 on Solr, which commits one collection at a time; the commit of each collection
# is written after the bulk operation
FLUSH_ALL_REASON = ("it flushes every index (/_flush), a path Solr does not have, since a commit is per collection; "
                     "the converter writes a commit of each collection after the bulk operation")


AUTO_DATE_HISTOGRAM_REASON = ("auto_date_histogram picks its bucket interval from the matched data while the aggregation runs; Solr has no such "
                               "aggregation and a range facet takes the interval in the request, so a port would time a fixed-gap range "
                               "facet, not the operation")


# put-settings: the workloads use it for search.default_search_timeout, a cluster-wide default timeout for every search
OP_REASONS = {
    "proto-bulk-vector-data-set": ("it indexes over OpenSearch's gRPC transport (protobuf); Solr has no gRPC indexing endpoint"),
    "proto-bulk": ("it indexes over OpenSearch's gRPC transport (protobuf); Solr has no gRPC front end for requests and solr-orbit has no "
                   "runner for this operation type"),
    "proto-search": ("it searches over OpenSearch's gRPC transport (protobuf); Solr has no gRPC front end for requests and solr-orbit has "
                     "no runner for this operation type"),
    "register-ml-model": ("an embedding model of OpenSearch runs inside the cluster, and registering it returns the id the pipeline and the query name; "
                          "a Solr model is a reference to an external embedding service (a class and a baseUrl) uploaded to the collection's "
                          "text-to-vector model store, which exists once the collection does, and a benchmark cannot know the address of that service"),
    "deploy-ml-model": "a Solr text-to-vector model is a reference to an external embedding service, so there is no model to load into the cluster",
    "delete-ml-model": "the model of a Solr collection lives in the collection's own text-to-vector store, which deleting the collection removes",
    "register-remote-ml-model": ("a remote model of OpenSearch is a model served through a connector that is registered in the cluster; a Solr "
                                 "model is a reference to an external embedding service (a class and a baseUrl) in the collection's "
                                 "text-to-vector model store, and a benchmark cannot know the address of that service"),
    "create-ml-connector": ("an OpenSearch connector stores the address and the credentials of an external model service inside the cluster; "
                            "a Solr model carries the address of the service itself, so there is no cluster-side object to create"),
    "delete-ml-connector": "Solr has no connector object: the address of an embedding service belongs to the model of a collection, which deleting the collection removes",
    "close-index": ("a Solr collection has no closed state: nothing in Solr takes a collection offline and back, so the operation, which "
                    "OpenSearch uses to let a settings change take effect, has no counterpart"),
    "open-index": ("a Solr collection has no closed state: nothing in Solr takes a collection offline and back, so the operation, which "
                   "OpenSearch uses to let a settings change take effect, has no counterpart"),
    "put-settings": ("it sets a cluster setting; only search.default_search_timeout, alone, has a Solr form, a timeAllowed "
                     "parameter set of the collection"),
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
    "close-index",
    "open-index",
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


_ONLY_INDEXES = "with the search left out it would only index, under a name that promises a %s search"


_NEURAL_SP = ("its search is a `neural_sparse` query over a sparse-encoding model of the cluster, which the converter does not translate; "
              + _ONLY_INDEXES % "sparse")


_NEURAL_MM = ("its search is a `neural` query whose text and image a model behind a remote connector (Bedrock) embeds, which the converter "
              "does not translate; " + _ONLY_INDEXES % "multimodal")


# Test procedures that exist only for something Solr cannot do, by (the workload's collection, procedure name)
EXCLUDED_PROCEDURES = {
    ("clickbench", "datafusion-ppl"):
        "upstream runs the queries of the `clickbench` procedure a second time for DataFusion, an engine of OpenSearch",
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
    ("geonames", "polling-ingest-index-only"):
        "it measures OpenSearch pulling documents from a Kafka topic into an index (ingestion_source); Solr has no such ingestion, "
        "its Kafka consumer is the CrossDC manager, a separate process that replays mirrored Solr requests",
    ("big5", "ppl-calcite-disabled"):
        "it runs the PPL operations without the histograms, for OpenSearch 3.2.0 with its Calcite engine switched off; the SQL handler of "
        "Solr is built on Calcite and has no setting to switch it off, so the procedure that runs every operation is the only one",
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
LEFT_OUT_OPERATIONS = {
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


LEFT_OUT_OPERATIONS.update({
    ("vectorsearch", name): "it builds or searches a faiss index, and faiss is a native library of the k-NN plugin that Solr does not have"
    for name in _FAISS_OPERATIONS})


# The procedure that is the default of a workload whose upstream marks none, by the workload's folder (the first one left otherwise)
DEFAULT_PROCEDURES = {"neural_search": "semantic-search"}


# Collections that only a left-out operation fills, by (workload, collection name): left undeclared, so no procedure creates them
UNUSED_COLLECTIONS = {
    ("vectorsearch", "train_index"):
        "only the training of a k-NN model fills it, and the training is left out",
    ("vectorsearch", "faiss_fp32_index"):
        "only the faiss phases of the combined-engine procedure use it, and Solr does not have the faiss engine",
    ("vectorsearch", "faiss_sq_index"):
        "only the faiss phases of the combined-engine procedure use it, and Solr does not have the faiss engine",
    ("http_logs", "reindexed-logs"):
        "only the reindex fills it, and the procedure of the reindex creates it itself, so no other procedure makes an empty one",
}


PATTERN_READ_OPS = ("search", "paginated-search", "scroll-search")


SQL_MODULE_NOTE = "Needs Solr started with the module sql (SOLR_MODULES=sql)."


def unsupported_ops():
    """The operation types with no counterpart, less the two a vectorsearch workload turns into a backup and a restore."""
    if source_workload[0] == "vectorsearch":
        return (_UNSUPPORTED_OPS - set(COLLECTION_BACKUP_OPS)) | (set(COLLECTION_BACKUP_DROPPED) - NO_RUNNER_OPS)
    return _UNSUPPORTED_OPS


# A task that passes a search pipeline in its request parameters; the operations that create one have no Solr counterpart
PIPELINE_PARAM = re.compile(r'"search-pipeline"\s*:')


PIPELINE_REASON = ("its tasks pass a search pipeline and the operations that create the pipelines have no Solr counterpart; Solr "
                    "ignores the unknown parameter, so it would measure the plain search under a pipeline's name")


# A schedule task that carries its operation in place: {"operation": {"operation-type": "put-settings", ...}}
INLINE_TASK = re.compile(r'\{\s*"operation"\s*:\s*\{\s*"operation-type"\s*:\s*"([^"]+)"')
