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
import json
import unittest

import pysolr
import urllib.parse
from unittest import mock
from unittest.mock import MagicMock

import requests

from solrorbit.client import SolrClient
from solrorbit import exceptions
from solrorbit.worker_coordinator.runner_documents import (
    translate_ndjson_stream,
    write_zone_into_dates,
    coerce_integers,
)
from solrorbit.worker_coordinator.runner_solr import (
    RawRequest,
    SolrStreamingExpression,
    SolrBulkIndex,
    SolrWaitForMerges,
    SolrCollectionMetrics,
    SolrNodeMetrics,
    SolrSampledSearch,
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


def translate_query_node(node):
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
        result = translate_query_node(query)
        # Should use country_code_raw (underscore convention)
        self.assertEqual("country_code_raw:US", result)

    def test_term_query_with_keyword_field(self):
        """Test that term queries with .keyword fields are normalized to _keyword."""
        query = {"term": {"name.keyword": "John"}}
        result = translate_query_node(query)
        self.assertEqual("name_keyword:John", result)

    def test_range_query_with_raw_field(self):
        """Test that range queries with .raw fields are normalized to _raw."""
        query = {"range": {"population.raw": {"gte": 1000, "lte": 5000}}}
        result = translate_query_node(query)
        self.assertEqual("population_raw:[1000 TO 5000]", result)

    def test_exists_query_with_raw_field(self):
        """Test that exists queries with .raw fields are normalized to _raw."""
        query = {"exists": {"field": "country_code.raw"}}
        result = translate_query_node(query)
        self.assertEqual("country_code_raw:[* TO *]", result)


class TestTranslateNdjsonStreamGeneratedIds(unittest.TestCase):
    """A document without an id gets a new one each time it is read, so indexing it again adds a document
    and does not replace the first one (the unique key is the only thing Solr compares)."""

    def test_identical_documents_without_id_get_different_ids(self):
        lines = ['{"title": "same"}', '{"title": "same"}', '{"title": "same"}']
        docs = list(translate_ndjson_stream(lines))
        self.assertEqual(3, len(docs))
        self.assertEqual(3, len({d["id"] for d in docs}))

    def test_identical_documents_after_an_action_without_id_get_different_ids(self):
        lines = ['{"index": {"_index": "c"}}', '{"title": "same"}', '{"index": {"_index": "c"}}', '{"title": "same"}']
        docs = list(translate_ndjson_stream(lines))
        self.assertEqual(2, len(docs))
        self.assertEqual(2, len({d["id"] for d in docs}))

    def test_an_id_given_by_the_action_is_kept(self):
        lines = ['{"index": {"_id": "a"}}', '{"title": "same"}', '{"index": {"_id": "a"}}', '{"title": "same"}']
        self.assertEqual(["a", "a"], [d["id"] for d in translate_ndjson_stream(lines)])

    def test_the_documents_own_id_is_kept_when_the_action_gives_none(self):
        lines = ['{"index": {"_index": "c"}}', '{"id": "geo-1"}']
        self.assertEqual(["geo-1"], [d["id"] for d in translate_ndjson_stream(lines)])


class TestWriteZoneIntoDates(unittest.TestCase):
    """OpenSearch reads `2009-06-16T09:55:57.320` as UTC; a Solr date field refuses a date with no zone."""

    def test_a_named_field_at_any_depth_gets_the_zone(self):
        doc = {"created": "2009-06-16T07:28:42.770", "answers": [{"date": "2009-06-16T09:55:57.320"}, {"date": "2009-06-17T12:34:22"}]}
        write_zone_into_dates(doc, frozenset({"created", "date"}))
        self.assertEqual("2009-06-16T07:28:42.770Z", doc["created"])
        self.assertEqual(["2009-06-16T09:55:57.320Z", "2009-06-17T12:34:22Z"], [a["date"] for a in doc["answers"]])

    def test_a_date_that_has_a_zone_is_left(self):
        doc = {"date": "2009-06-16T09:55:57.320Z", "other": "2009-06-16T09:55:57+02:00"}
        write_zone_into_dates(doc, frozenset({"date", "other"}))
        self.assertEqual({"date": "2009-06-16T09:55:57.320Z", "other": "2009-06-16T09:55:57+02:00"}, doc)

    def test_a_field_that_is_not_named_is_left_even_when_it_looks_like_a_date(self):
        doc = {"title": "2009-06-16T09:55:57.320", "date": "2009-06-16T09:55:57.320"}
        write_zone_into_dates(doc, frozenset({"date"}))
        self.assertEqual("2009-06-16T09:55:57.320", doc["title"])

    def test_a_day_alone_is_midnight_and_a_space_is_a_t(self):
        doc = {"EventDate": "2013-07-15", "EventTime": "2013-07-15 04:20:55", "other": "2013-07-15"}
        write_zone_into_dates(doc, frozenset({"EventDate", "EventTime"}))
        self.assertEqual({"EventDate": "2013-07-15T00:00:00Z", "EventTime": "2013-07-15T04:20:55Z", "other": "2013-07-15"}, doc)

    def test_a_value_that_is_not_a_date_is_left(self):
        doc = {"date": "yesterday", "n": 3}
        write_zone_into_dates(doc, frozenset({"date", "n"}))
        self.assertEqual({"date": "yesterday", "n": 3}, doc)


class TestCoerceIntegers(unittest.TestCase):
    def test_the_fraction_of_a_number_or_a_numeric_string_is_dropped_in_the_named_fields(self):
        doc = {"a": "800.94", "b": 700.9, "c": "-3.5", "d": "12", "e": "800.94", "o": {"a": "1.5"}}
        coerce_integers(doc, frozenset({"a", "b", "c", "d", "o"}))
        self.assertEqual({"a": 800, "b": 700, "c": -3, "d": "12", "e": "800.94", "o": {"a": 1}}, doc)

    def test_a_value_that_is_not_a_number_is_left(self):
        doc = {"a": "abc", "b": True, "c": None}
        coerce_integers(doc, frozenset({"a", "b", "c"}))
        self.assertEqual({"a": "abc", "b": True, "c": None}, doc)


class TestTranslateNdjsonStream(unittest.TestCase):
    def test_id_injected_from_action_line(self):
        lines = [
            '{"index": {"_id": "doc-1", "_index": "my-index"}}',
            '{"title": "hello", "body": "world"}',
        ]
        docs = list(translate_ndjson_stream(lines))
        self.assertEqual(1, len(docs))
        self.assertEqual("doc-1", docs[0]["id"])
        self.assertEqual("hello", docs[0]["title"])

    def test_type_dropped(self):
        lines = [
            '{"index": {"_id": "1", "_type": "_doc", "_index": "idx"}}',
            '{"field": "value"}',
        ]
        docs = list(translate_ndjson_stream(lines))
        self.assertNotIn("_type", docs[0])

    def test_index_not_stored_in_doc(self):
        lines = [
            '{"index": {"_id": "1", "_index": "my-collection"}}',
            '{"x": 1}',
        ]
        docs = list(translate_ndjson_stream(lines))
        self.assertNotIn("_index", docs[0])
        self.assertNotIn("my-collection", docs[0].values())

    def test_multiple_pairs(self):
        lines = [
            '{"index": {"_id": "a"}}',
            '{"f": 1}',
            '{"index": {"_id": "b"}}',
            '{"f": 2}',
        ]
        docs = list(translate_ndjson_stream(lines))
        self.assertEqual(2, len(docs))
        self.assertEqual("a", docs[0]["id"])
        self.assertEqual("b", docs[1]["id"])

    def test_malformed_json_skipped(self):
        lines = [
            "not json",
            '{"f": 1}',
        ]
        docs = list(translate_ndjson_stream(lines))
        self.assertEqual(0, len(docs))

    def test_empty_lines_ignored(self):
        lines = ["", '{"index": {"_id": "1"}}', '{"f": 1}', ""]
        docs = list(translate_ndjson_stream(lines))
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


class TestSolrBulkIndexChildChunk(unittest.TestCase):
    CHUNK = {"source": "text", "field": "chunks", "input": "chunk_text"}

    def _run(self, docs, **mock):
        mock_sc = MagicMock()
        mock_sc.add.configure_mock(**(mock or {"return_value": None}))
        params = {"collection": "test", "corpus": [json.dumps(d) for d in docs], "bulk-size": 500, "child-chunk": self.CHUNK}
        result = _run(SolrBulkIndex()(mock_sc, params))
        return result, [c[0][1] for c in mock_sc.add.call_args_list]

    def test_the_block_is_added_and_each_child_is_then_updated_with_its_text(self):
        _, sent = self._run([{"id": "1", "text": "a b", "metadata": {}}, {"id": "2", "text": ""}])
        self.assertEqual([[{"id": "1", "text": "a b", "chunks": [{"id": "1-chunks-0", "chunk_text": "a b"}]}, {"id": "2"}],
                          [{"id": "1-chunks-0", "_root_": "1", "chunk_text": "a b", "chunk_ordinal": {"set": 0}}]], sent)

    def test_a_failed_update_of_the_children_fails_the_batch(self):
        import pysolr
        result, _ = self._run([{"id": "1", "text": "a"}], side_effect=[None, pysolr.SolrError("no")])
        self.assertEqual((0, 1), (result["weight"], result["error-count"]))


class TestSolrBulkIndexEmptyStrings(unittest.TestCase):
    def _added(self, doc, **extra):
        mock_sc = MagicMock()
        mock_sc.add.return_value = None
        params = {"collection": "test", "corpus": [json.dumps(doc)], "bulk-size": 500}
        params.update(extra)
        _run(SolrBulkIndex()(mock_sc, params))
        return mock_sc.add.call_args[0][1][0]

    def test_an_empty_string_stays_only_in_a_named_string_field(self):
        added = self._added({"id": "1", "phrase": "", "size": ""}, **{"empty-string-fields": ["phrase"]})
        self.assertEqual({"id": "1", "phrase": ""}, added)

    def test_without_the_list_empty_strings_are_left_out(self):
        self.assertEqual({"id": "1"}, self._added({"id": "1", "phrase": ""}))

    def test_the_client_sends_an_empty_string(self):
        solr = SolrClient(host="localhost", port=8983)._get_pysolr("test")
        self.assertEqual({"a": "", "b": 0}, solr._build_json_doc({"a": "", "b": 0, "c": None}))


class TestSolrBulkIndexHandler(unittest.TestCase):
    """The handler a batch is posted to is the operation's parameter."""

    def _call(self, **extra):
        mock_sc = MagicMock()
        mock_sc.add.return_value = None
        params = {"collection": "test", "corpus": ['{"index": {"_id": "1"}}', '{"title": "doc"}'], "bulk-size": 500}
        params.update(extra)
        result = _run(SolrBulkIndex()(mock_sc, params))
        self.assertTrue(result["success"])
        return mock_sc.add.call_args.kwargs

    def test_the_default_is_the_default_handler_of_the_client(self):
        self.assertNotIn("handler", self._call())

    def test_the_handler_is_passed_on_to_every_batch(self):
        self.assertEqual("update/json/docs", self._call(**{"update-handler": "update/json/docs"})["handler"])

    def test_the_final_short_batch_goes_to_the_same_handler(self):
        mock_sc = MagicMock()
        lines = [x for i in range(3) for x in ('{"index": {"_id": "%d"}}' % i, '{"title": "doc"}')]
        _run(SolrBulkIndex()(mock_sc, {"collection": "test", "corpus": lines, "bulk-size": 2, "update-handler": "update/json/docs"}))
        self.assertEqual(2, mock_sc.add.call_count)
        self.assertEqual(["update/json/docs"] * 2, [c.kwargs["handler"] for c in mock_sc.add.call_args_list])


class TestSolrBulkIndexEpochDateFields(unittest.TestCase):
    """A number in a date field the workload names is an epoch, and `pdate` takes only ISO-8601."""

    def _sent(self, lines, epoch_fields):
        mock_sc = MagicMock()
        mock_sc.add.return_value = None
        params = {"collection": "test", "corpus": lines, "bulk-size": 500}
        if epoch_fields is not None:
            params["epoch-date-fields"] = epoch_fields
        _run(SolrBulkIndex()(mock_sc, params))
        return mock_sc.add.call_args[0][1]

    def test_epoch_seconds_become_an_iso_instant(self):
        docs = self._sent(['{"index": {"_id": "1"}}', '{"@timestamp": 893966178, "status": 200}'],
                          {"@timestamp": "epoch_second"})
        self.assertEqual("1998-04-30T19:56:18Z", docs[0]["@timestamp"])
        self.assertEqual(200, docs[0]["status"])

    def test_epoch_millis_keep_the_milliseconds(self):
        docs = self._sent(['{"index": {"_id": "1"}}', '{"ts": 893966178123}'], {"ts": "epoch_millis"})
        self.assertEqual("1998-04-30T19:56:18.123Z", docs[0]["ts"])

    def test_a_string_in_an_epoch_field_is_left_alone(self):
        docs = self._sent(['{"index": {"_id": "1"}}', '{"@timestamp": "1998-04-30T19:56:18Z"}'],
                          {"@timestamp": "epoch_second"})
        self.assertEqual("1998-04-30T19:56:18Z", docs[0]["@timestamp"])

    def test_every_value_of_a_multivalued_field_is_converted(self):
        docs = self._sent(['{"index": {"_id": "1"}}', '{"ts": [0, 86400]}'], {"ts": "epoch_second"})
        self.assertEqual(["1970-01-01T00:00:00Z", "1970-01-02T00:00:00Z"], docs[0]["ts"])

    def test_a_number_in_a_field_the_workload_did_not_name_is_unchanged(self):
        docs = self._sent(['{"index": {"_id": "1"}}', '{"@timestamp": 893966178, "size": 24736}'],
                          {"@timestamp": "epoch_second"})
        self.assertEqual(24736, docs[0]["size"])

    def test_without_the_parameter_nothing_changes(self):
        docs = self._sent(['{"index": {"_id": "1"}}', '{"@timestamp": 893966178}'], None)
        self.assertEqual(893966178, docs[0]["@timestamp"])

    def test_an_update_action_converts_the_fields_it_sets(self):
        docs = self._sent(['{"update": {"_id": "7"}}', '{"doc": {"@timestamp": 893966178}}'],
                          {"@timestamp": "epoch_second"})
        self.assertEqual({"set": "1998-04-30T19:56:18Z"}, docs[0]["@timestamp"])


class TestSolrBulkIndexGeoPointFields(unittest.TestCase):
    """OpenSearch reads a point from `[lon, lat]`; `location_rpt` is single-valued and reads `"lat,lon"`."""

    def _sent(self, line, geo_fields):
        mock_sc = MagicMock()
        mock_sc.add.return_value = None
        params = {"collection": "test", "corpus": ['{"index": {"_id": "1"}}', line], "bulk-size": 500}
        if geo_fields is not None:
            params["geo-point-fields"] = geo_fields
        _run(SolrBulkIndex()(mock_sc, params))
        return mock_sc.add.call_args[0][1][0]

    def test_a_lon_lat_array_becomes_a_lat_lon_string(self):
        doc = self._sent('{"location": [-86.158, 39.7684]}', ["location"])
        self.assertEqual("39.7684,-86.158", doc["location"])

    def test_a_point_inside_an_object_is_found(self):
        doc = self._sent('{"geoip": {"country_name": "US", "location": [-2.0, 54.0]}}', ["location"])
        self.assertEqual({"country_name": "US", "location": "54.0,-2.0"}, doc["geoip"])

    def test_a_string_point_is_left(self):
        self.assertEqual("54.0,-2.0", self._sent('{"location": "54.0,-2.0"}', ["location"])["location"])

    def test_a_lat_lon_object_becomes_a_lat_lon_string(self):
        # the noaa corpus writes {"station": {"location": {"lon": -95.0867, "lat": 30.3106}}}
        self.assertEqual("30.3106,-95.0867",
                         self._sent('{"location": {"lon": -95.0867, "lat": 30.3106}}', ["location"])["location"])
        doc = self._sent('{"station": {"id": "A", "location": {"lat": 54.0, "lon": -2.0}}}', ["location"])
        self.assertEqual({"id": "A", "location": "54.0,-2.0"}, doc["station"])

    def test_an_object_that_is_not_just_a_lat_and_a_lon_is_left(self):
        for point in ('{"lat": 54.0, "lon": -2.0, "alt": 3}', '{"lat": "54.0", "lon": "-2.0"}', '{"lat": 54.0}'):
            self.assertEqual(__import__("json").loads(point), self._sent('{"location": %s}' % point, ["location"])["location"], point)

    def test_an_array_of_other_than_two_numbers_is_left(self):
        self.assertEqual([1, 2, 3], self._sent('{"location": [1, 2, 3]}', ["location"])["location"])
        self.assertEqual(["a", "b"], self._sent('{"location": ["a", "b"]}', ["location"])["location"])

    def test_a_nested_pair_in_a_field_the_workload_did_not_name_is_unchanged(self):
        doc = self._sent('{"geoip": {"range": [1.5, 2.5]}}', ["location"])
        self.assertEqual([1.5, 2.5], doc["geoip"]["range"])

    def test_without_the_parameter_a_nested_point_is_unchanged(self):
        doc = self._sent('{"geoip": {"location": [-86.158, 39.7684]}}', None)
        self.assertEqual([-86.158, 39.7684], doc["geoip"]["location"])


class TestSolrBulkIndexKeepsValues(unittest.TestCase):
    """A value is rewritten only for a field the operation names: its shape alone says nothing about what it is."""

    def test_two_numbers_and_a_date_like_string_are_sent_as_they_are(self):
        for lines in (['{"index": {"_id": "1"}}', '{"ports": [80, 443], "note": "2015-01-04 10:01:12"}'],
                      ['{"id": "1", "ports": [80, 443], "note": "2015-01-04 10:01:12"}']):
            mock_sc = MagicMock()
            _run(SolrBulkIndex()(mock_sc, {"collection": "test", "corpus": lines, "bulk-size": 500}))
            doc = mock_sc.add.call_args[0][1][0]
            self.assertEqual([80, 443], doc["ports"], lines)
            self.assertEqual("2015-01-04 10:01:12", doc["note"], lines)


class TestSolrBulkIndexUpdateActions(unittest.TestCase):
    """An `update` action sends its `{"doc": ...}` fields as an atomic update of the existing document."""

    def _sent(self, lines):
        mock_sc = MagicMock()
        mock_sc.add.return_value = None
        result = _run(SolrBulkIndex()(mock_sc, {"collection": "test", "corpus": lines, "bulk-size": 500,
                                                "geo-point-fields": ["pickup_location"],
                                                "zoneless-date-fields": ["pickup_datetime"],
                                                "coerce-integer-fields": ["passenger_count"]}))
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

    def test_a_request_timeout_reaches_the_client(self):
        client = MagicMock()
        _run(SolrOptimize()(client, {"collection": "c", "request-timeout": 7200}))
        _args, kwargs = client.optimize.call_args
        assert kwargs["timeout"] == 7200

    def test_without_a_request_timeout_the_client_keeps_its_own(self):
        client = MagicMock()
        _run(SolrOptimize()(client, {"collection": "c"}))
        _args, kwargs = client.optimize.call_args
        assert "timeout" not in kwargs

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
class TestSolrSampledSearch(unittest.TestCase):
    BODY = {"query": "alternatenames:street", "limit": 0, "filter": ["x:1"],
            "facet": {"sig": {"type": "terms", "field": "alternatenames"}},
            "params": {"fore": "alternatenames:street", "back": "*:*"}}

    @staticmethod
    def _client(*answers):
        sc = MagicMock()
        responses = []
        for answer in answers:
            response = MagicMock()
            response.json.return_value = answer
            responses.append(response)
        sc.raw_request.side_effect = responses
        return sc

    def _run(self, ids, sample=None):
        docs = [{"id": i} for i in ids]
        sc = self._client({"response": {"docs": docs}}, {"response": {"numFound": len(ids)}})
        params = {"collection": "c", "sample": sample or {"query": "alternatenames:street", "size": 100}, "body": dict(self.BODY)}
        return sc, _run(SolrSampledSearch()(sc, params))

    def test_the_best_documents_are_picked_first(self):
        sc, _ = self._run(["1", "2"])
        method, path, body = sc.raw_request.call_args_list[0][0][:3]
        self.assertEqual(("POST", "/solr/c/query"), (method, path))
        self.assertEqual({"query": "alternatenames:street", "limit": 100, "fields": "id", "sort": "score desc"}, body)

    def test_the_statistics_are_computed_over_those_documents_only(self):
        sc, result = self._run(["1", "2", "3"])
        body = sc.raw_request.call_args_list[1][0][2]
        self.assertEqual("{!terms f=id}1,2,3", body["query"])
        self.assertNotIn("filter", body)
        self.assertEqual({"fore": "{!terms f=id}1,2,3", "back": "*:*"}, body["params"])
        self.assertEqual(self.BODY["facet"], body["facet"])
        self.assertEqual(3, result["hits"])

    def test_an_id_that_holds_the_separator_is_not_cut_in_two(self):
        sc, _ = self._run(["a,b", "c"])
        self.assertEqual("{!terms f=id separator='|'}a,b|c", sc.raw_request.call_args_list[1][0][2]["query"])

    def test_the_samples_own_filter_is_sent_with_the_first_request(self):
        sc, _ = self._run(["1"], {"query": "q", "size": 5, "filter": ["f:1"]})
        self.assertEqual(["f:1"], sc.raw_request.call_args_list[0][0][2]["filter"])

    def test_with_no_document_in_the_sample_the_statistics_are_still_asked_for_over_nothing(self):
        sc, result = self._run([])
        self.assertEqual(2, sc.raw_request.call_count)
        body = sc.raw_request.call_args_list[1][0][2]
        self.assertEqual("-*:*", body["query"])
        self.assertEqual("-*:*", body["params"]["fore"])
        self.assertEqual(0, result["hits"])

    def test_a_collection_whose_unique_key_is_not_id_is_sampled_by_its_own_key(self):
        sc = self._client({"response": {"docs": [{"geonameid": "7"}, {"geonameid": "9"}]}}, {"response": {"numFound": 2}})
        params = {"collection": "c", "unique-key": "geonameid", "sample": {"query": "q", "size": 2}, "body": dict(self.BODY)}
        _run(SolrSampledSearch()(sc, params))
        self.assertEqual("geonameid", sc.raw_request.call_args_list[0][0][2]["fields"])
        self.assertEqual("{!terms f=geonameid}7,9", sc.raw_request.call_args_list[1][0][2]["query"])

    def test_a_request_of_its_own_picks_the_sample_and_each_list_of_its_combiner_is_asked_for_the_whole_size(self):
        request = {"queries": {"q0": "a", "q1": "b"}, "params": {"combiner": True, "combiner.query": ["q0", "q1"]}}
        sc, result = self._run(["1", "2"], {"request": request, "size": 1000})
        pick = sc.raw_request.call_args_list[0][0][2]
        self.assertEqual({"queries": {"q0": "a", "q1": "b"}, "limit": 1000, "fields": "id",
                          "params": {"combiner": True, "combiner.query": ["q0", "q1"], "shards.rows": 1000}}, pick)
        self.assertNotIn("sort", pick)
        self.assertEqual("{!terms f=id}1,2", sc.raw_request.call_args_list[1][0][2]["query"])
        self.assertNotIn("shards.rows", request["params"])

    def test_the_combined_request_goes_to_its_own_handler_and_the_statistics_to_query(self):
        request = {"queries": {"q0": "a"}, "params": {"combiner": True, "combiner.query": ["q0"]}}
        sc, _ = self._run(["1"], {"request": request, "size": 10})
        self.assertEqual(["/solr/c/combined", "/solr/c/query"],
                         [call[0][1].replace(call[0][1].split("/")[2], "c") for call in sc.raw_request.call_args_list])

    def test_a_shards_rows_of_the_request_is_kept(self):
        request = {"queries": {"q0": "a"}, "params": {"combiner": True, "shards.rows": 50}}
        sc, _ = self._run(["1"], {"request": request, "size": 1000})
        self.assertEqual(50, sc.raw_request.call_args_list[0][0][2]["params"]["shards.rows"])

    def test_it_is_registered_under_the_name_the_converter_writes(self):
        from solrorbit.worker_coordinator import runner as runner_module
        runner_module.register_default_runners()
        self.assertIsNotNone(runner_module.runner_for("sampled-search"))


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


class TestStreamingExpression(unittest.TestCase):
    @staticmethod
    def _client(docs, status_code=200):
        resp = requests.Response()
        resp.status_code = status_code
        resp.url = "http://localhost:8983/solr/source/stream"
        resp._content = json.dumps({"result-set": {"docs": docs}}).encode()
        mock_sc = MagicMock()
        mock_sc.raw_request.return_value = resp
        return mock_sc

    def test_posts_the_expression_to_the_stream_handler_of_the_collection(self):
        client = self._client([{"EOF": True, "RESPONSE_TIME": 3}])
        _run(SolrStreamingExpression()(client, {"collection": "source", "expression": 'search(source,q="*:*")'}))
        method, path, body, headers, timeout = client.raw_request.call_args.args
        self.assertEqual(("POST", "/solr/source/stream"), (method, path))
        self.assertIsNone(timeout)
        self.assertEqual({"expr": ['search(source,q="*:*")']}, urllib.parse.parse_qs(body))
        self.assertEqual("application/x-www-form-urlencoded", headers["Content-Type"])

    def test_the_request_waits_as_long_as_the_operation_says(self):
        client = self._client([{"EOF": True}])
        _run(SolrStreamingExpression()(client, {"collection": "source", "expression": "update(...)", "request-timeout": 1800}))
        self.assertEqual(1800, client.raw_request.call_args.args[4])

    def test_reports_what_update_indexed(self):
        client = self._client([{"batchIndexed": 500, "totalIndexed": 500}, {"batchIndexed": 6, "totalIndexed": 506}, {"EOF": True}])
        result = _run(SolrStreamingExpression()(client, {"collection": "source", "expression": "update(...)"}))
        self.assertEqual(506, result["weight"])
        self.assertEqual("docs", result["unit"])

    def test_counts_the_tuples_of_an_expression_without_update(self):
        client = self._client([{"a": 1}, {"a": 2}, {"EOF": True}])
        result = _run(SolrStreamingExpression()(client, {"collection": "source", "expression": "search(...)"}))
        self.assertEqual(2, result["weight"])

    def test_an_exception_in_the_body_fails_the_request(self):
        """/stream answers 200 for an expression that fails: the failure is in the body."""
        client = self._client([{"EXCEPTION": "Error parsing fieldname", "EOF": True}])
        with self.assertRaises(exceptions.BenchmarkTransportError) as ctx:
            _run(SolrStreamingExpression()(client, {"collection": "source", "expression": "search(...)"}))
        self.assertIn("Error parsing fieldname", str(ctx.exception))

    def test_a_server_error_is_a_transport_error(self):
        with self.assertRaises(exceptions.BenchmarkTransportError):
            _run(SolrStreamingExpression()(self._client([], status_code=500), {"collection": "source", "expression": "search(...)"}))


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

    @staticmethod
    def _answer(docs, path="/solr/c/stream?expr=search(c)"):
        resp = requests.Response()
        resp.status_code = 200
        resp._content = json.dumps({"result-set": {"docs": docs}}).encode()
        mock_sc = MagicMock()
        mock_sc.raw_request.return_value = resp
        return mock_sc, {"path": path}

    def test_an_exception_in_the_body_of_stream_or_sql_fails_the_request(self):
        """/stream and /sql answer 200 for a statement that fails: the failure is in the body."""
        for path in ("/solr/c/stream?expr=search(c)", "/solr/c/sql", "/solr/c/sql/"):
            client, params = self._answer([{"EXCEPTION": "Unknown field", "EOF": True}], path)
            with self.assertRaises(exceptions.BenchmarkTransportError) as ctx:
                _run(RawRequest()(client, params))
            self.assertIn("Unknown field", str(ctx.exception))

    def test_a_result_of_stream_without_exception_succeeds(self):
        client, params = self._answer([{"a": 1}, {"EOF": True}])
        self.assertEqual(200, _run(RawRequest()(client, params))["http-status"])

    def test_a_body_that_is_not_a_result_set_does_not_fail_a_request_to_stream(self):
        resp = requests.Response()
        resp.status_code = 200
        resp._content = b"not json"
        client = MagicMock()
        client.raw_request.return_value = resp
        self.assertEqual(200, _run(RawRequest()(client, {"path": "/solr/c/stream"}))["http-status"])

    def test_another_path_is_not_read_for_an_exception(self):
        client, params = self._answer([{"EXCEPTION": "x"}], "/solr/c/select?q=*:*")
        self.assertEqual(200, _run(RawRequest()(client, params))["http-status"])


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


class TestSolrRequestIsTimedAndSentAsAsked(unittest.TestCase):
    def test_a_search_marks_the_start_and_the_end_of_its_request(self):
        from solrorbit import context

        async def run():
            holder = context.RequestContextHolder()
            async with holder.new_request_context() as ctx:
                sc = MagicMock()
                sc.raw_request.return_value.json.return_value = {"response": {"numFound": 1}}
                await SolrSearch()(sc, {"collection": "c", "body": {"query": "*:*"}})
                return ctx.request_start, ctx.request_end, ctx.client_request_start, ctx.client_request_end

        times = _run(run())
        self.assertNotIn(None, times)
        self.assertLessEqual(times[0], times[1])

    def test_a_json_search_carries_its_request_params_and_timeout(self):
        sc = MagicMock()
        sc.raw_request.return_value.json.return_value = {"response": {"numFound": 1}}
        _run(SolrSearch()(sc, {"collection": "c", "body": {"query": "*:*"}, "request-params": {"timeAllowed": 5},
                               "request-timeout": 7200}))
        self.assertEqual("/solr/c/query?timeAllowed=5", sc.raw_request.call_args[0][1])
        self.assertEqual(7200, sc.raw_request.call_args[0][4])

    def test_the_param_source_passes_the_classic_parameters_on(self):
        from solrorbit.workload import params, workload
        source = params.SearchParamSource(workload.Workload(name="w"), {"collection": "c", "q": "a:b", "fq": "c:d", "rows": 3,
                                                                        "fl": "id", "sort": "id asc", "request-timeout": 9})
        sent = source.params()
        self.assertEqual(["a:b", "c:d", 3, "id", "id asc", 9],
                         [sent[k] for k in ("q", "fq", "rows", "fl", "sort", "request-timeout")])


class TestSolrErrorsAreToldApart(unittest.TestCase):
    def _translate(self, error):
        from solrorbit.worker_coordinator.runner_solr import _translate_solr_error
        return _translate_solr_error(error)

    def test_the_status_of_a_solr_answer_is_read(self):
        from solrorbit.client import SolrClientError
        for error in (pysolr.SolrError("Solr responded with an error (HTTP 400): [Reason: bad]"),
                      SolrClientError("Solr delete collection 'c' failed (HTTP 500): boom")):
            translated = self._translate(error)
            self.assertIn(translated.status_code, (400, 500), str(error))
        self.assertEqual(400, self._translate(pysolr.SolrError("Solr responded with an error (HTTP 400): x")).status_code)

    def test_an_unreachable_node_and_a_timeout_are_not_alike(self):
        from solrorbit import exceptions
        refused = self._translate(pysolr.SolrError("Failed to connect to server at http://x: [Errno 61] Connection refused"))
        slow = self._translate(pysolr.SolrError("Connection to server 'http://x' timed out: read timed out"))
        self.assertIsInstance(refused, exceptions.BenchmarkConnectionError)
        self.assertIsInstance(slow, exceptions.BenchmarkConnectionTimeout)
        self.assertNotIsInstance(slow, exceptions.BenchmarkConnectionError)

    def _bulk(self, error):
        sc = MagicMock()
        sc.add.side_effect = error
        return _run(SolrBulkIndex()(sc, {"collection": "c", "corpus": ['{"index": {}}', '{"a": 1}'], "bulk-size": 10}))

    def test_a_bulk_on_an_unreachable_node_fails_the_task(self):
        from solrorbit import exceptions
        with self.assertRaises(exceptions.BenchmarkConnectionError):
            self._bulk(pysolr.SolrError("Failed to connect to server at http://x: [Errno 61] Connection refused"))

    def test_a_refused_bulk_says_why(self):
        result = self._bulk(pysolr.SolrError("Solr responded with an error (HTTP 400): unknown field"))
        self.assertEqual((False, 1, "bulk"), (result["success"], result["error-count"], result["error-type"]))
        self.assertIn("unknown field", result["error-description"])


class TestCollectionBackupAndRestore(unittest.TestCase):
    def _client(self, *states):
        sc = MagicMock()
        answers = [MagicMock(status_code=200)]
        for state in states:
            answer = MagicMock(status_code=200)
            answer.json.return_value = {"status": {"state": state, "msg": ""}}
            answers.append(answer)
        answers.append(MagicMock(status_code=200))
        sc.raw_request.side_effect = answers
        return sc

    def test_a_restore_is_asked_for_and_waited_for(self):
        from solrorbit.worker_coordinator.runner_solr import RestoreCollection
        sc = self._client("completed")
        result = _run(RestoreCollection()(sc, {"collection": "c", "backup-name": "b", "location": "/var/solr/data"}))
        self.assertTrue(result["success"])
        paths = [call[0][1] for call in sc.raw_request.call_args_list]
        self.assertEqual(["RESTORE", "REQUESTSTATUS", "DELETESTATUS"], [p.split("action=")[1].split("&")[0] for p in paths])

    def test_a_backup_without_a_location_is_refused(self):
        from solrorbit import exceptions
        from solrorbit.worker_coordinator.runner_solr import BackupCollection
        with self.assertRaises(exceptions.ConfigurationError):
            _run(BackupCollection()(MagicMock(), {"collection": "c", "backup-name": "b", "location": ""}))

    def test_both_are_registered(self):
        from solrorbit.worker_coordinator import runner as runner_module
        runner_module.register_default_runners()
        for name in ("backup-collection", "restore-collection"):
            self.assertIsNotNone(runner_module.runner_for(name))


class TestCreateCollectionThatExists(unittest.TestCase):
    def _create(self, **params):
        from solrorbit.client import CollectionAlreadyExistsError
        from solrorbit.worker_coordinator.runner_solr import SolrCreateCollection
        sc = MagicMock()
        sc.create_collection.side_effect = CollectionAlreadyExistsError("there")
        return _run(SolrCreateCollection()(sc, {"collection": "c", **params}))

    def test_it_stops_the_run(self):
        from solrorbit import exceptions
        with self.assertRaises(exceptions.SystemSetupError):
            self._create()

    def test_it_is_used_as_it_is_when_asked_for(self):
        self.assertEqual(1, self._create(**{"ignore-existing": True})["weight"])


class TestAConnectionThatBrokeIsNotANodeThatIsGone(unittest.TestCase):
    def test_a_dropped_connection_is_one_failed_request(self):
        from solrorbit import exceptions
        from solrorbit.worker_coordinator.runner_solr import _translate_solr_error
        dropped = _translate_solr_error(pysolr.SolrError(
            "Failed to connect to server at http://x: ('Connection aborted.', RemoteDisconnected('Remote end closed connection'))"))
        self.assertNotIsInstance(dropped, exceptions.BenchmarkConnectionError)
        self.assertIsInstance(dropped, exceptions.BenchmarkTransportError)


class TestBackupAndRestoreWaitForTheEnd(unittest.TestCase):
    def _answers(self, *states):
        sc = MagicMock()
        answers = [MagicMock(status_code=200)]
        for state in states:
            answer = MagicMock(status_code=200)
            answer.json.return_value = {"status": {"state": state, "msg": "m"}}
            answers.append(answer)
        answers.append(MagicMock(status_code=200))
        sc.raw_request.side_effect = answers
        return sc

    def test_submitted_is_not_the_end(self):
        from solrorbit.worker_coordinator.runner_solr import BackupCollection
        with mock.patch("asyncio.sleep", new=lambda s: _done()):
            result = _run(BackupCollection()(self._answers("submitted", "running", "completed"),
                                             {"collection": "c", "backup-name": "b", "location": "/x"}))
        self.assertTrue(result["success"])

    def test_a_failed_one_says_what_it_was_and_how_it_ended(self):
        from solrorbit.worker_coordinator.runner_solr import RestoreCollection
        with mock.patch("asyncio.sleep", new=lambda s: _done()):
            result = _run(RestoreCollection()(self._answers("failed"), {"collection": "c", "backup-name": "b", "location": "/x"}))
        self.assertEqual("restore", result["error-type"])
        self.assertIn("ended as failed", result["error-description"])

    def test_the_executor_waits_for_the_timeout_of_the_operation_not_the_clients(self):
        from solrorbit.worker_coordinator.runner_solr import BackupCollection
        self.assertTrue(BackupCollection.waits_for_completion)


async def _done():
    return None


class TestCreateCollectionThatCannotBeCreated(unittest.TestCase):
    def test_a_refusal_of_solr_stops_the_run(self):
        from solrorbit import exceptions
        from solrorbit.client import SolrClientError
        from solrorbit.worker_coordinator.runner_solr import SolrCreateCollection
        sc = MagicMock()
        sc.create_collection.side_effect = SolrClientError("Solr create collection 'c' failed (HTTP 400): Can not find the config set")
        with self.assertRaises(exceptions.SystemSetupError):
            _run(SolrCreateCollection()(sc, {"collection": "c"}))


class TestEpochRewriteOnPlainLines(unittest.TestCase):
    def test_a_line_without_an_action_is_rewritten_too(self):
        mock_sc = MagicMock()
        _run(SolrBulkIndex()(mock_sc, {"collection": "c", "corpus": ['{"@timestamp": 893966178}'], "bulk-size": 5,
                                       "epoch-date-fields": {"@timestamp": "epoch_second"}}))
        self.assertEqual("1998-04-30T19:56:18Z", mock_sc.add.call_args[0][1][0]["@timestamp"])
