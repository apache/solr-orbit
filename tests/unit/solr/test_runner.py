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

"""Unit tests for Solr runners (solrorbit/worker_coordinator/runner.py)"""

import asyncio
import unittest
from unittest.mock import MagicMock

import requests

from solrorbit import exceptions
from solrorbit.worker_coordinator.runner import (
    RawRequest,
    _translate_ndjson_batch,
    SolrBulkIndex,
    SolrWaitForMerges,
    SolrCollectionMetrics,
    SolrNodeMetrics,
    SolrOptimize,
    SolrSearch,
    SolrCreateCollection,
    SolrDeleteCollection,
)
from solrorbit.conversion.field import normalize_field_name
from solrorbit.conversion.query import translate_opensearch_query


# Backward compatibility aliases for tests
def _normalize_field_name(field):
    """Test compatibility wrapper."""
    return normalize_field_name(field)


def _translate_query_node(node):
    """Test compatibility wrapper — returns only the q string."""
    return translate_opensearch_query({"query": node})["q"]


def _run(coro):
    """Run an async coroutine synchronously for testing."""
    return asyncio.get_event_loop().run_until_complete(coro)


class TestFieldNameNormalization(unittest.TestCase):
    """Test OpenSearch to Solr field name normalization with underscore convention."""

    def test_raw_suffix_to_underscore(self):
        """Test that .raw suffix is converted to underscore."""
        self.assertEqual("country_code_raw", _normalize_field_name("country_code.raw"))
        self.assertEqual("name_raw", _normalize_field_name("name.raw"))
        self.assertEqual("title_raw", _normalize_field_name("title.raw"))

    def test_keyword_suffix_to_underscore(self):
        """Test that .keyword suffix is converted to underscore."""
        self.assertEqual("country_code_keyword", _normalize_field_name("country_code.keyword"))
        self.assertEqual("name_keyword", _normalize_field_name("name.keyword"))

    def test_sort_suffix_to_underscore(self):
        """Test that .sort suffix is converted to underscore."""
        self.assertEqual("title_sort", _normalize_field_name("title.sort"))
        self.assertEqual("name_sort", _normalize_field_name("name.sort"))

    def test_regular_fields_unchanged(self):
        """Test that regular field names are unchanged."""
        self.assertEqual("country_code", _normalize_field_name("country_code"))
        self.assertEqual("title", _normalize_field_name("title"))
        self.assertEqual("_id", _normalize_field_name("_id"))

    def test_term_query_with_raw_field(self):
        """Test that term queries with .raw fields are normalized to _raw."""
        query = {"term": {"country_code.raw": "US"}}
        result = _translate_query_node(query)
        # Should use country_code_raw (underscore convention)
        self.assertEqual("country_code_raw:US", result)

    def test_term_query_with_keyword_field(self):
        """Test that term queries with .keyword fields are normalized to _keyword."""
        query = {"term": {"name.keyword": "John"}}
        result = _translate_query_node(query)
        self.assertEqual("name_keyword:John", result)

    def test_range_query_with_raw_field(self):
        """Test that range queries with .raw fields are normalized to _raw."""
        query = {"range": {"population.raw": {"gte": 1000, "lte": 5000}}}
        result = _translate_query_node(query)
        self.assertEqual("population_raw:[1000 TO 5000]", result)

    def test_exists_query_with_raw_field(self):
        """Test that exists queries with .raw fields are normalized to _raw."""
        query = {"exists": {"field": "country_code.raw"}}
        result = _translate_query_node(query)
        self.assertEqual("country_code_raw:[* TO *]", result)


class TestTranslateNdjsonBatch(unittest.TestCase):
    def test_id_injected_from_action_line(self):
        lines = [
            '{"index": {"_id": "doc-1", "_index": "my-index"}}',
            '{"title": "hello", "body": "world"}',
        ]
        docs = _translate_ndjson_batch(lines)
        self.assertEqual(1, len(docs))
        self.assertEqual("doc-1", docs[0]["id"])
        self.assertEqual("hello", docs[0]["title"])

    def test_id_absent_when_action_has_no_id(self):
        lines = [
            '{"index": {"_index": "my-index"}}',
            '{"title": "no id"}',
        ]
        docs = _translate_ndjson_batch(lines)
        self.assertEqual(1, len(docs))
        self.assertNotIn("id", docs[0])

    def test_type_dropped(self):
        lines = [
            '{"index": {"_id": "1", "_type": "_doc", "_index": "idx"}}',
            '{"field": "value"}',
        ]
        docs = _translate_ndjson_batch(lines)
        self.assertNotIn("_type", docs[0])

    def test_index_not_stored_in_doc(self):
        lines = [
            '{"index": {"_id": "1", "_index": "my-collection"}}',
            '{"x": 1}',
        ]
        docs = _translate_ndjson_batch(lines)
        self.assertNotIn("_index", docs[0])
        self.assertNotIn("my-collection", docs[0].values())

    def test_multiple_pairs(self):
        lines = [
            '{"index": {"_id": "a"}}',
            '{"f": 1}',
            '{"index": {"_id": "b"}}',
            '{"f": 2}',
        ]
        docs = _translate_ndjson_batch(lines)
        self.assertEqual(2, len(docs))
        self.assertEqual("a", docs[0]["id"])
        self.assertEqual("b", docs[1]["id"])

    def test_malformed_json_skipped(self):
        lines = [
            "not json",
            '{"f": 1}',
        ]
        docs = _translate_ndjson_batch(lines)
        self.assertEqual(0, len(docs))

    def test_empty_lines_ignored(self):
        lines = ["", '{"index": {"_id": "1"}}', '{"f": 1}', ""]
        docs = _translate_ndjson_batch(lines)
        self.assertEqual(1, len(docs))


class TestSolrBulkIndex(unittest.TestCase):
    def _params(self, corpus_lines):
        return {
            "host": "localhost",
            "port": 8983,
            "collection": "test",
            "corpus": corpus_lines,
            "bulk-size": 500,
        }

    def test_bulk_index_returns_weight(self):
        mock_sc = MagicMock()
        mock_sc.add.return_value = None

        lines = [
            '{"index": {"_id": "1"}}',
            '{"title": "doc"}',
        ]
        runner = SolrBulkIndex()
        result = _run(runner(mock_sc, self._params(lines)))

        self.assertEqual(1, result["weight"])
        self.assertEqual("docs", result["unit"])
        self.assertTrue(result["success"])

    def test_bulk_index_reports_errors(self):
        import pysolr
        mock_sc = MagicMock()
        mock_sc.add.side_effect = pysolr.SolrError("Indexing error")

        lines = [
            '{"index": {"_id": "1"}}',
            '{"title": "doc"}',
        ]
        runner = SolrBulkIndex()
        result = _run(runner(mock_sc, self._params(lines)))
        self.assertFalse(result["success"])
        self.assertGreater(result["error-count"], 0)

    def test_partial_failure_counts_failed_docs_once(self):
        """A failed batch is reported as errors, not also subtracted from the indexed docs."""
        import pysolr
        mock_sc = MagicMock()
        mock_sc.add.side_effect = [None, pysolr.SolrError("Indexing error")]

        lines = [
            '{"index": {"_id": "1"}}',
            '{"title": "doc"}',
            '{"index": {"_id": "2"}}',
            '{"title": "doc"}',
        ]
        params = {**self._params(lines), "bulk-size": 1}
        result = _run(SolrBulkIndex()(mock_sc, params))

        self.assertEqual(1, result["weight"])
        self.assertEqual(2, result["bulk-size"])
        self.assertEqual(1, result["error-count"])
        self.assertFalse(result["success"])

    def test_failed_bulk_has_zero_weight(self):
        import pysolr
        mock_sc = MagicMock()
        mock_sc.add.side_effect = pysolr.SolrError("Indexing error")

        lines = [
            '{"index": {"_id": "1"}}',
            '{"title": "doc"}',
        ]
        result = _run(SolrBulkIndex()(mock_sc, self._params(lines)))

        self.assertEqual(0, result["weight"])
        self.assertEqual(1, result["bulk-size"])
        self.assertEqual(1, result["error-count"])

    def test_simple_ndjson_format(self):
        """Test simple NDJSON (one doc per line, no action lines)."""
        mock_sc = MagicMock()
        mock_sc.add.return_value = None

        # Simple NDJSON: just document lines, no action lines
        lines = [
            '{"vendor_id": "1", "trip_distance": 1.2}',
            '{"vendor_id": "2", "trip_distance": 3.5}',
            '{"vendor_id": "1", "trip_distance": 0.8}',
        ]
        runner = SolrBulkIndex()
        result = _run(runner(mock_sc, self._params(lines)))

        self.assertEqual(3, result["weight"])
        self.assertTrue(result["success"])
        # Verify add was called with 3 docs (collection + docs batch as positional args)
        self.assertEqual(1, mock_sc.add.call_count)
        added_docs = mock_sc.add.call_args[0][1]
        self.assertEqual(3, len(added_docs))


class TestSolrBulkIndexUpdateActions(unittest.TestCase):
    """An `update` action sends its `{"doc": ...}` fields as an atomic update of the existing document."""

    def _sent(self, lines):
        mock_sc = MagicMock()
        mock_sc.add.return_value = None
        result = _run(SolrBulkIndex()(mock_sc, {"collection": "test", "corpus": lines, "bulk-size": 500}))
        return result, mock_sc.add.call_args[0][1]

    def test_update_fields_become_atomic_set_operations(self):
        result, docs = self._sent([
            '{"update": {"_id": "7"}}',
            '{"doc": {"passenger_count": 2, "vendor_id": "1"}}',
        ])
        self.assertTrue(result["success"])
        self.assertEqual([{"id": "7", "passenger_count": {"set": 2}, "vendor_id": {"set": "1"}}], docs)

    def test_update_fields_get_the_same_value_conversions_as_indexed_documents(self):
        _, docs = self._sent([
            '{"update": {"_id": "7"}}',
            '{"doc": {"pickup_location": [-73.98, 40.75], "pickup_datetime": "2015-01-04 10:01:12"}}',
        ])
        self.assertEqual({"set": "40.75,-73.98"}, docs[0]["pickup_location"])
        self.assertEqual({"set": "2015-01-04T10:01:12Z"}, docs[0]["pickup_datetime"])
        self.assertNotIn("doc", docs[0])

    def test_index_actions_in_the_same_batch_are_unchanged(self):
        _, docs = self._sent([
            '{"index": {"_id": "1"}}',
            '{"pickup_location": [-73.98, 40.75]}',
            '{"update": {"_id": "1"}}',
            '{"doc": {"pickup_location": [-73.99, 40.76]}}',
        ])
        self.assertEqual({"id": "1", "pickup_location": "40.75,-73.98"}, docs[0])
        self.assertEqual({"id": "1", "pickup_location": {"set": "40.76,-73.99"}}, docs[1])


class TestSolrSearch(unittest.TestCase):
    def _base_params(self):
        return {
            "host": "localhost",
            "port": 8983,
            "collection": "test",
        }

    def test_classic_mode(self):
        mock_results = MagicMock()
        mock_results.hits = 42
        mock_sc = MagicMock()
        mock_sc.search.return_value = mock_results

        params = {**self._base_params(), "q": "hello world", "rows": 10}
        runner = SolrSearch()
        result = _run(runner(mock_sc, params))

        self.assertEqual(42, result["hits"])
        self.assertEqual(1, result["weight"])

    def test_json_dsl_mode(self):
        """Mode 2: body with a Solr-style string query → POST to /query endpoint via raw_request."""
        mock_resp = MagicMock()
        mock_resp.raise_for_status = MagicMock()
        mock_resp.json.return_value = {"response": {"numFound": 7}}
        mock_sc = MagicMock()
        mock_sc.raw_request.return_value = mock_resp

        # Solr JSON DSL uses a string for the 'query' key, not a dict
        params = {**self._base_params(), "body": {"query": "*:*", "limit": 5}}
        runner = SolrSearch()
        result = _run(runner(mock_sc, params))

        self.assertEqual(7, result["hits"])
        mock_sc.raw_request.assert_called_once()

    def test_dict_query_body_posted_to_solr(self):
        """Body with dict query (Solr JSON DSL) is POSTed to /query endpoint via raw_request."""
        mock_resp = MagicMock()
        mock_resp.raise_for_status = MagicMock()
        mock_resp.json.return_value = {"response": {"numFound": 3}}
        mock_sc = MagicMock()
        mock_sc.raw_request.return_value = mock_resp

        params = {**self._base_params(), "body": {"query": {"match_all": {}}, "size": 20}}
        runner = SolrSearch()
        result = _run(runner(mock_sc, params))

        self.assertEqual(3, result["hits"])
        mock_sc.raw_request.assert_called_once()


class TestSolrCreateCollection(unittest.TestCase):
    def test_two_step_sequence(self):
        import tempfile
        mock_sc = MagicMock()

        with tempfile.TemporaryDirectory() as tmpdir:
            params = {
                "collection": "my-coll",
                "configset": "my-config",
                "configset-path": tmpdir,
            }
            runner = SolrCreateCollection()
            _run(runner(mock_sc, params))

        # Verify upload_configset called before create_collection
        mock_sc.upload_configset.assert_called_once_with("my-config", tmpdir)
        mock_sc.create_collection.assert_called_once()

    def test_create_collection_passes_tlog_pull_replicas(self):
        """Runner should pass tlog-replicas and pull-replicas to create_collection."""
        mock_sc = MagicMock()

        params = {
            "collection": "my-coll",
            "configset": "my-config",
            "num-shards": 2,
            "replication-factor": 1,
            "tlog-replicas": 2,
            "pull-replicas": 1,
        }
        runner = SolrCreateCollection()
        _run(runner(mock_sc, params))

        mock_sc.create_collection.assert_called_once_with(
            "my-coll", "my-config", 2, 1, 2, 1
        )

    def test_create_collection_defaults_tlog_pull_to_zero(self):
        """Runner defaults tlog-replicas and pull-replicas to 0 when omitted."""
        mock_sc = MagicMock()

        params = {
            "collection": "my-coll",
            "configset": "my-config",
        }
        runner = SolrCreateCollection()
        _run(runner(mock_sc, params))

        mock_sc.create_collection.assert_called_once_with(
            "my-coll", "my-config", 1, 1, 0, 0
        )


class TestSolrDeleteCollection(unittest.TestCase):
    def test_delete_ignores_missing_by_default(self):
        from solrorbit.client import CollectionNotFoundError
        mock_sc = MagicMock()
        mock_sc.delete_collection.side_effect = CollectionNotFoundError("not found")

        params = {
            "collection": "missing-coll",
            "ignore-missing": True,
        }
        runner = SolrDeleteCollection()
        # Should not raise
        _run(runner(mock_sc, params))


class TestSolrOptimize(unittest.TestCase):
    """Optimize follows Solr's own default, which is no longer one segment.

    Modern Solr honours the merge policy's maxSegmentSizeMB when maxSegments
    is not given. Forcing maxSegments=1 produces an index shape no production
    system would hold, and pays a full rewrite of the index to reach it --
    which on a real corpus is the longest single operation in a run.
    """

    def test_no_max_segments_is_sent_by_default(self):
        client = MagicMock()
        _run(SolrOptimize()(client, {"collection": "c"}))
        _args, kwargs = client.optimize.call_args
        assert "maxSegments" not in kwargs

    def test_an_explicit_value_is_honoured(self):
        client = MagicMock()
        _run(SolrOptimize()(client, {"collection": "c", "max-segments": 1}))
        _args, kwargs = client.optimize.call_args
        assert kwargs["maxSegments"] == 1

    def test_a_string_value_is_coerced(self):
        # Workload params arrive as JSON and a template can render a string.
        client = MagicMock()
        _run(SolrOptimize()(client, {"collection": "c", "max-segments": "4"}))
        _args, kwargs = client.optimize.call_args
        assert kwargs["maxSegments"] == 4

    def test_an_empty_value_means_unset(self):
        client = MagicMock()
        _run(SolrOptimize()(client, {"collection": "c", "max-segments": ""}))
        _args, kwargs = client.optimize.call_args
        assert "maxSegments" not in kwargs

    def test_it_reports_how_long_the_merge_took(self):
        client = MagicMock()
        result = _run(SolrOptimize()(client, {"collection": "c"}))
        assert result["weight"] == 1 and result["unit"] == "ops"
        assert result["took"] >= 0


class TestSolrMetricsRunners(unittest.TestCase):
    @staticmethod
    def _client():
        sc = MagicMock()
        sc.raw_request.return_value = MagicMock()
        return sc

    def test_collection_metrics_asks_the_metrics_api_for_the_collection(self):
        sc = self._client()
        result = _run(SolrCollectionMetrics()(sc, {"collection": "geonames"}))
        sc.raw_request.assert_called_once_with("GET", "/solr/admin/metrics?collection=geonames")
        self.assertTrue(result["success"])
        self.assertEqual(1, result["weight"])

    def test_collection_metrics_without_a_collection_or_for_all_asks_for_the_node(self):
        for params in ({}, {"collection": "_all"}):
            sc = self._client()
            _run(SolrCollectionMetrics()(sc, params))
            sc.raw_request.assert_called_once_with("GET", "/solr/admin/metrics")

    def test_a_collection_name_is_quoted_in_the_query(self):
        sc = self._client()
        _run(SolrCollectionMetrics()(sc, {"collection": "a&b c"}))
        sc.raw_request.assert_called_once_with("GET", "/solr/admin/metrics?collection=a%26b%20c")

    def test_a_named_collection_with_an_empty_answer_fails_the_task(self):
        sc = self._client()
        sc.raw_request.return_value.text = ""
        with self.assertRaises(exceptions.DataError):
            _run(SolrCollectionMetrics()(sc, {"collection": "missing"}))

    def test_an_empty_answer_for_the_node_is_not_a_failure(self):
        sc = self._client()
        sc.raw_request.return_value.text = ""
        self.assertTrue(_run(SolrCollectionMetrics()(sc, {}))["success"])

    def test_collection_metrics_with_a_condition_is_refused(self):
        with self.assertRaises(exceptions.DataError):
            _run(SolrCollectionMetrics()(self._client(), {"condition": {"path": "_all.total.merges.current", "expected-value": 0}}))

    def test_node_metrics_asks_for_every_metric_of_the_node(self):
        sc = self._client()
        result = _run(SolrNodeMetrics()(sc, {}))
        sc.raw_request.assert_called_once_with("GET", "/solr/admin/metrics")
        self.assertTrue(result["success"])

    def test_an_error_response_fails_the_operation(self):
        sc = self._client()
        sc.raw_request.return_value.raise_for_status.side_effect = RuntimeError("HTTP 400")
        with self.assertRaises(RuntimeError):
            _run(SolrNodeMetrics()(sc, {}))

    def test_both_are_registered_under_the_names_workloads_use(self):
        from solrorbit.worker_coordinator import runner as runner_module
        runner_module.register_default_runners()
        self.assertIsNotNone(runner_module.runner_for("collection-metrics"))
        self.assertIsNotNone(runner_module.runner_for("node-metrics"))


class TestRunnerRegistrationSmoke(unittest.TestCase):
    """
    Verify that Solr runners work end-to-end through the MultiClientRunner wrapper.

    The wrapper (created by register_runner) does client_extractor=lambda c: c["default"]
    before calling the runner's __call__.  Tests that bypass register_runner and call
    __call__ directly would miss this extraction and test the wrong calling convention.
    These smoke-tests go through runner_for() so the full wrapper stack is exercised.
    """

    def setUp(self):
        from solrorbit.worker_coordinator.runner import register_default_runners
        register_default_runners()

    def _run_via_framework(self, op_type, clients_dict, params):
        """Look up a registered runner and invoke it the same way execute_single does."""
        from solrorbit.worker_coordinator.runner import runner_for
        wrapped = runner_for(op_type)
        return _run(wrapped(clients_dict, params))

    def test_delete_collection_via_framework(self):
        """SolrDeleteCollection receives SolrClient directly after MultiClientRunner extraction."""
        mock_sc = MagicMock()
        params = {"collection": "smoke-coll", "ignore-missing": True}
        # Pass the dict — the wrapper extracts ["default"] before calling __call__
        self._run_via_framework("delete-collection", {"default": mock_sc}, params)
        mock_sc.delete_collection.assert_called_once_with("smoke-coll")

    def test_bulk_index_via_framework(self):
        """SolrBulkIndex receives SolrClient directly after MultiClientRunner extraction."""
        mock_sc = MagicMock()
        mock_sc.add.return_value = None
        lines = ['{"index": {"_id": "1"}}', '{"title": "doc"}']
        params = {"collection": "smoke-coll", "corpus": lines, "bulk-size": 500}
        result = self._run_via_framework("bulk-index", {"default": mock_sc}, params)
        self.assertTrue(result["success"])
        mock_sc.add.assert_called_once()

    def test_search_via_framework(self):
        """SolrSearch receives SolrClient directly after MultiClientRunner extraction."""
        mock_results = MagicMock()
        mock_results.hits = 5
        mock_sc = MagicMock()
        mock_sc.search.return_value = mock_results
        params = {"collection": "smoke-coll", "q": "*:*"}
        result = self._run_via_framework("search", {"default": mock_sc}, params)
        self.assertEqual(5, result["hits"])


class TestRawRequest(unittest.TestCase):
    @staticmethod
    def _client(status_code):
        resp = requests.Response()
        resp.status_code = status_code
        resp.url = "http://localhost:8983/api/collections/test"
        mock_sc = MagicMock()
        mock_sc.raw_request.return_value = resp
        return mock_sc

    def test_success_reports_http_status(self):
        result = _run(RawRequest()(self._client(200), {"path": "/api/collections/test"}))
        self.assertEqual(200, result["http-status"])
        self.assertEqual(1, result["weight"])

    def test_server_error_is_a_transport_error(self):
        """A rejected request must count as an error, not as a successful operation."""
        with self.assertRaises(exceptions.BenchmarkTransportError) as ctx:
            _run(RawRequest()(self._client(500), {"path": "/api/collections/test", "method": "POST"}))
        self.assertEqual(500, ctx.exception.status_code)

    def test_not_found_is_a_transport_error(self):
        with self.assertRaises(exceptions.BenchmarkNotFoundError):
            _run(RawRequest()(self._client(404), {"path": "/api/collections/missing"}))


class TestSolrWaitForMerges(unittest.TestCase):
    @staticmethod
    def _colstatus(running):
        """COLSTATUS of collections a (shards s1, s2) and b (s1); running: (collection, shard) -> runningMerges map"""
        shards = {"a": ("s1", "s2"), "b": ("s1",)}
        body = {"responseHeader": {"status": 0}}
        for coll, names in shards.items():
            body[coll] = {"shards": {n: {"leader": {"segInfos": dict({"segments": {}}, **(
                {"runningMerges": running[(coll, n)]} if running.get((coll, n)) else {}))}} for n in names}}
        return body

    def _client(self, polls):
        sc = MagicMock()
        responses = iter(polls)
        def raw_request(method, path):
            resp = MagicMock()
            resp.json.return_value = self._colstatus(next(responses))
            return resp
        sc.raw_request.side_effect = raw_request
        return sc

    def test_waits_while_a_leader_merges(self):
        sc = self._client([{("a", "s2"): {"_0": 100}}, {("a", "s2"): {"_0": 100}}, {}, {}])
        r = _run(SolrWaitForMerges()(sc, {"retry-wait-period": 0, "confirm-wait-period": 0}))
        self.assertTrue(r["success"])
        self.assertEqual(4, sc.raw_request.call_count)

    def test_every_collection_is_asked_for(self):
        sc = self._client([{}, {}])
        _run(SolrWaitForMerges()(sc, {"retry-wait-period": 0, "confirm-wait-period": 0}))
        self.assertEqual("/solr/admin/collections?action=COLSTATUS&segments=true&wt=json", sc.raw_request.call_args.args[1])

    def test_waits_for_a_merge_in_any_collection(self):
        sc = self._client([{("b", "s1"): {"_0": 7}}, {}, {}])
        r = _run(SolrWaitForMerges()(sc, {"retry-wait-period": 0, "confirm-wait-period": 0}))
        self.assertTrue(r["success"])
        self.assertEqual(3, sc.raw_request.call_count)

    def test_gives_up_after_max_wait(self):
        sc = self._client([{("b", "s1"): {"_0": 1}}] * 1000)
        r = _run(SolrWaitForMerges()(sc, {"retry-wait-period": 0, "confirm-wait-period": 0, "max-wait-seconds": 0}))
        self.assertFalse(r["success"])

    @staticmethod
    def _answers(*bodies):
        sc = MagicMock()
        results = iter(bodies)

        def raw_request(method, path):
            body = next(results)
            if isinstance(body, Exception):
                raise body
            resp = MagicMock()
            resp.json.return_value = body
            return resp
        sc.raw_request.side_effect = raw_request
        return sc

    def test_a_shard_whose_leader_cannot_be_asked_is_not_a_shard_without_merges(self):
        down = {"c1": {"shards": {"s1": {"leader": {"coreNode": "n2", "state": "down"}},
                                  "s2": {"leader": {"segInfos": {}}}}}}
        sc = self._answers(*[down] * 1000)
        r = _run(SolrWaitForMerges()(sc, {"retry-wait-period": 0, "confirm-wait-period": 0, "max-wait-seconds": 0}))
        self.assertFalse(r["success"])
        # and it keeps waiting while the leader may still come back
        up = {"c1": {"shards": {"s1": {"leader": {"segInfos": {}}}, "s2": {"leader": {"segInfos": {}}}}}}
        sc = self._answers(down, down, up, up)
        r = _run(SolrWaitForMerges()(sc, {"retry-wait-period": 0, "confirm-wait-period": 0}))
        self.assertTrue(r["success"])
        self.assertEqual(4, sc.raw_request.call_count)

    def test_a_failed_poll_is_asked_again(self):
        ok = {"c1": {"shards": {"s1": {"leader": {"segInfos": {}}}}}}
        sc = self._answers(RuntimeError("503"), ok, ok)
        r = _run(SolrWaitForMerges()(sc, {"retry-wait-period": 0, "confirm-wait-period": 0}))
        self.assertTrue(r["success"])
        self.assertEqual(3, sc.raw_request.call_count)

    def test_a_shard_with_a_null_leader_is_unknown_and_does_not_raise(self):
        sc = self._answers(*[{"c1": {"shards": {"s1": {"leader": None}}}}] * 1000)
        r = _run(SolrWaitForMerges()(sc, {"retry-wait-period": 0, "confirm-wait-period": 0, "max-wait-seconds": 0}))
        self.assertFalse(r["success"])

    def test_a_finished_merge_whose_segment_is_not_there_yet_is_not_the_end(self):
        """Measured on Solr 10.1: for 0.7 to 0.9 s after a merge ends, COLSTATUS shows no running merge and the old segments"""
        def shard(running, *segments):
            seg = {"segments": {name: {} for name in segments}}
            if running:
                seg["runningMerges"] = {"_a": 1}
            return {"c1": {"shards": {"s1": {"leader": {"segInfos": seg}}}}}
        merging = shard(True, "_0", "_1")
        old = shard(False, "_0", "_1")      # the merge is over, its result is not listed yet
        merged = shard(False, "_2")
        sc = self._answers(merging, old, merged, merged)
        r = _run(SolrWaitForMerges()(sc, {"retry-wait-period": 0, "confirm-wait-period": 0}))
        self.assertTrue(r["success"])
        self.assertEqual(4, sc.raw_request.call_count)

    def test_a_merge_that_starts_between_the_two_polls_keeps_the_wait_going(self):
        idle = {"c1": {"shards": {"s1": {"leader": {"segInfos": {"segments": {"_0": {}}}}}}}}
        busy = {"c1": {"shards": {"s1": {"leader": {"segInfos": {"segments": {"_0": {}}, "runningMerges": {"_a": 1}}}}}}}
        sc = self._answers(idle, busy, idle, idle)
        r = _run(SolrWaitForMerges()(sc, {"retry-wait-period": 0, "confirm-wait-period": 0}))
        self.assertTrue(r["success"])
        self.assertEqual(4, sc.raw_request.call_count)


if __name__ == "__main__":
    unittest.main()
