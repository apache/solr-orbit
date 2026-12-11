# SPDX-License-Identifier: Apache-2.0
#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements. See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Unit tests for Solr telemetry devices (solrorbit/telemetry.py)"""

import os
import time
import unittest
from unittest.mock import MagicMock

from solrorbit.telemetry import (
    SolrCacheStats,
    SolrCollectionStats,
    SolrIndexingStats,
    SolrJvmStats,
    SolrNodeStats,
    SolrQueryStats,
    SolrTelemetryDevice,
    _by_collection,
    _parse_prometheus_samples,
    _parse_prometheus_text,
    _total,
)


# ---------------------------------------------------------------------------
# Helper: captured metrics store
# ---------------------------------------------------------------------------

def _make_metrics_store():
    """Return a MagicMock metrics store and a dict that captures stored values."""
    stored = {}
    store = MagicMock()
    store.put_value_cluster_level = MagicMock(
        side_effect=lambda name, value, **kw: stored.update({name: value})
    )
    return store, stored


def _recording_store():
    """A metrics store that keeps every ``(name, value, meta)`` it is given, in order."""
    recorded = []
    store = MagicMock()
    store.put_value_cluster_level = MagicMock(
        side_effect=lambda name, value, **kw: recorded.append((name, value, kw.get("meta_data") or {}))
    )
    return store, recorded


def _values(recorded, name):
    return [(value, meta) for n, value, meta in recorded if n == name]


# What a Solr 10.1.0 node answers on /solr/admin/metrics, reduced to the series the telemetry devices read.
# It was taken from a node that had run two benchmarks (collections geonames and nyc_taxis, one shard each).
SOLR_10_METRICS = os.path.join(os.path.dirname(__file__), "data", "solr-10.1-metrics.prom")


def _solr_10_metrics():
    with open(SOLR_10_METRICS) as f:
        return f.read()


# ---------------------------------------------------------------------------
# _parse_prometheus_samples
# ---------------------------------------------------------------------------

class TestParsePrometheusSamples(unittest.TestCase):
    def test_labels_are_kept(self):
        samples = _parse_prometheus_samples('requests_total{collection="a",handler="/select"} 5\n')
        self.assertEqual([("requests_total", {"collection": "a", "handler": "/select"}, 5.0)], samples)

    def test_trailing_comma_and_exponent_as_solr_writes_them(self):
        samples = _parse_prometheus_samples('jvm_memory_used_bytes{jvm_memory_type="heap",} 1.9071296E7\n')
        self.assertEqual([("jvm_memory_used_bytes", {"jvm_memory_type": "heap"}, 19071296.0)], samples)

    def test_label_value_with_comma_brace_and_space(self):
        samples = _parse_prometheus_samples('m{pool="CodeHeap \'non-nmethods\'",x="a,b} c"} 2\n')
        self.assertEqual({"pool": "CodeHeap 'non-nmethods'", "x": "a,b} c"}, samples[0][1])

    def test_no_labels_and_comments(self):
        samples = _parse_prometheus_samples("# HELP a x\n# TYPE a gauge\na 3\nb{} 4\n")
        self.assertEqual([("a", {}, 3.0), ("b", {}, 4.0)], samples)

    def test_unparsable_value_is_skipped(self):
        self.assertEqual([], _parse_prometheus_samples("a{x=\"1\"} not_a_number\n"))

    def test_total_and_by_collection(self):
        samples = _parse_prometheus_samples(_solr_10_metrics())
        self.assertEqual(2, len(_by_collection(samples, "solr_core_segments")))
        self.assertIsNone(_total(samples, "solr_core_segments", collection="no_such_collection"))
        self.assertGreater(_total(samples, "jvm_memory_used_bytes", jvm_memory_type="heap"), 0)


# ---------------------------------------------------------------------------
# _parse_prometheus_text
# ---------------------------------------------------------------------------

class TestParsePrometheusText(unittest.TestCase):
    def test_basic_metric(self):
        text = "jvm_heap_used_bytes 1234567\n"
        result = _parse_prometheus_text(text)
        self.assertAlmostEqual(1234567.0, result["jvm_heap_used_bytes"])

    def test_comment_lines_skipped(self):
        text = "# HELP jvm_heap JVM heap\n# TYPE jvm_heap gauge\njvm_heap 9999\n"
        result = _parse_prometheus_text(text)
        self.assertIn("jvm_heap", result)
        self.assertAlmostEqual(9999.0, result["jvm_heap"])

    def test_labels_stripped(self):
        text = 'http_requests_total{method="GET",code="200"} 42\n'
        result = _parse_prometheus_text(text)
        self.assertIn("http_requests_total", result)
        self.assertAlmostEqual(42.0, result["http_requests_total"])

    def test_labels_accumulated(self):
        text = (
            'requests_total{status="200"} 100\n'
            'requests_total{status="404"} 10\n'
        )
        result = _parse_prometheus_text(text)
        self.assertAlmostEqual(110.0, result["requests_total"])

    def test_empty_text(self):
        result = _parse_prometheus_text("")
        self.assertEqual({}, result)

    def test_multiple_metrics(self):
        text = "a 1\nb 2\nc 3\n"
        result = _parse_prometheus_text(text)
        self.assertEqual(3, len(result))
        self.assertAlmostEqual(2.0, result["b"])

    def test_invalid_value_skipped(self):
        text = "good_metric 1.5\nbad_metric NaN_text\n"
        result = _parse_prometheus_text(text)
        self.assertIn("good_metric", result)
        self.assertNotIn("bad_metric", result)


# ---------------------------------------------------------------------------
# SolrTelemetryDevice base class helpers
# ---------------------------------------------------------------------------

class TestBaseClassHelpers(unittest.TestCase):
    def _make_device(self, raw_metrics):
        client = MagicMock()
        client.get_node_metrics.return_value = raw_metrics
        store, _ = _make_metrics_store()
        # Use a concrete subclass for testing
        device = SolrJvmStats(client, store)
        return device

    def test_fetch_node_metrics_json(self):
        data = {"metrics": {"solr.jvm": {"memory.heap.used": 512}}}
        device = self._make_device(data)
        fmt, result = device._fetch_node_metrics_parsed()
        self.assertEqual("json", fmt)
        self.assertIsInstance(result, dict)

    def test_fetch_node_metrics_prometheus(self):
        text = 'jvm_memory_used_bytes{jvm_memory_type="heap",} 512000\n'
        device = self._make_device(text)
        fmt, result = device._fetch_node_metrics_parsed()
        self.assertEqual("prometheus", fmt)
        self.assertEqual([("jvm_memory_used_bytes", {"jvm_memory_type": "heap"}, 512000.0)], result)
    def test_get_metric_json_nested(self):
        data = {"a": {"b.c": {"d.e": 42}}}
        result = SolrTelemetryDevice._get_metric_json(data, "a", "b.c", "d.e")
        self.assertEqual(42, result)

    def test_get_metric_json_missing_key(self):
        data = {"a": {"b": 1}}
        result = SolrTelemetryDevice._get_metric_json(data, "a", "x", default=99)
        self.assertEqual(99, result)

    def test_get_metric_json_non_dict_intermediate(self):
        data = {"a": 5}
        result = SolrTelemetryDevice._get_metric_json(data, "a", "b", default="fallback")
        self.assertEqual("fallback", result)



# ---------------------------------------------------------------------------
# SolrJvmStats
# ---------------------------------------------------------------------------

class TestSolrJvmStatsJson(unittest.TestCase):
    def _device(self, json_data):
        store, stored = _make_metrics_store()
        client = MagicMock()
        client.get_node_metrics.return_value = json_data
        return SolrJvmStats(client, store), stored

    def test_heap_metrics_extracted(self):
        data = {"metrics": {"solr.jvm": {
            "memory.heap.used": 512_000_000,
            "memory.heap.max": 2_000_000_000,
        }}}
        device, stored = self._device(data)
        device._collect()
        self.assertEqual(512_000_000, stored["jvm_heap_used_bytes"])
        self.assertEqual(2_000_000_000, stored["jvm_heap_max_bytes"])

    def test_gc_metrics_summed(self):
        data = {"metrics": {"solr.jvm": {
            "memory.heap.used": 1,
            "memory.heap.max": 2,
            "gc.G1-Young-Generation.count": 10,
            "gc.G1-Old-Generation.count": 2,
            "gc.G1-Young-Generation.time": 150,
            "gc.G1-Old-Generation.time": 30,
        }}}
        device, stored = self._device(data)
        device._collect()
        self.assertEqual(12, stored["jvm_gc_count"])
        self.assertEqual(180, stored["jvm_gc_time_ms"])

    def test_gc_young_old_split(self):
        data = {"metrics": {"solr.jvm": {
            "gc.G1 Young Generation.count": 10,
            "gc.G1 Young Generation.time": 100,
            "gc.G1 Old Generation.count": 2,
            "gc.G1 Old Generation.time": 50,
        }}}
        device, stored = self._device(data)
        device._collect()
        self.assertEqual(10, stored.get("jvm_gc_young_count"))
        self.assertEqual(100, stored.get("jvm_gc_young_time_ms"))
        self.assertEqual(2, stored.get("jvm_gc_old_count"))
        self.assertEqual(50, stored.get("jvm_gc_old_time_ms"))

    def test_thread_metrics_extracted(self):
        data = {"metrics": {"solr.jvm": {
            "threads.count": 42,
            "threads.peak.count": 50,
        }}}
        device, stored = self._device(data)
        device._collect()
        self.assertEqual(42, stored["jvm_thread_count"])
        self.assertEqual(50, stored["jvm_thread_peak_count"])

    def test_buffer_pool_metrics_extracted(self):
        data = {"metrics": {"solr.jvm": {
            "buffers.direct.MemoryUsed": 1_048_576,
            "buffers.mapped.MemoryUsed": 0,
        }}}
        device, stored = self._device(data)
        device._collect()
        self.assertEqual(1_048_576, stored["jvm_buffer_pool_direct_bytes"])
        self.assertEqual(0, stored["jvm_buffer_pool_mapped_bytes"])

    def test_missing_jvm_section_no_error(self):
        client = MagicMock()
        client.get_node_metrics.return_value = {"metrics": {}}
        device = SolrJvmStats(client, MagicMock())
        device._collect()  # must not raise


class TestSolrJvmStatsPrometheus(unittest.TestCase):
    def test_solr_10_metrics(self):
        store, recorded = _recording_store()
        client = MagicMock()
        client.get_node_metrics.return_value = _solr_10_metrics()
        SolrJvmStats(client, store)._collect()

        names = {n for n, _, _ in recorded}
        self.assertTrue({"jvm_heap_used_bytes", "jvm_heap_max_bytes", "jvm_thread_count", "jvm_gc_count", "jvm_gc_time_ms",
                         "jvm_gc_young_count", "jvm_gc_young_time_ms", "jvm_gc_old_count", "jvm_gc_old_time_ms"} <= names)
        # young and old collections are a part of the total, the concurrent collector is only in the total
        total = _values(recorded, "jvm_gc_count")[0][0]
        self.assertGreater(total, _values(recorded, "jvm_gc_young_count")[0][0] + _values(recorded, "jvm_gc_old_count")[0][0])
        self.assertGreater(_values(recorded, "jvm_heap_max_bytes")[0][0], _values(recorded, "jvm_heap_used_bytes")[0][0])

    def test_gc_time_is_written_in_milliseconds(self):
        store, recorded = _recording_store()
        client = MagicMock()
        client.get_node_metrics.return_value = (
            'jvm_gc_duration_seconds_count{jvm_gc_name="G1 Young Generation",} 4\n'
            'jvm_gc_duration_seconds_sum{jvm_gc_name="G1 Young Generation",} 1.5\n'
        )
        SolrJvmStats(client, store)._collect()
        self.assertEqual([(1500.0, {})], _values(recorded, "jvm_gc_young_time_ms"))
        self.assertEqual([(4.0, {})], _values(recorded, "jvm_gc_young_count"))
        self.assertEqual([(0.0, {})], _values(recorded, "jvm_gc_old_count"))


# ---------------------------------------------------------------------------
# SolrNodeStats
# ---------------------------------------------------------------------------

class TestSolrNodeStats(unittest.TestCase):
    def _make_client(self, system_data=None, metrics_raw=None):
        client = MagicMock()
        system_resp = MagicMock()
        system_resp.ok = True
        system_resp.json.return_value = {"system": system_data or {}}

        props_resp = MagicMock()
        props_resp.ok = True
        props_resp.json.return_value = metrics_raw or {}

        def _get_side_effect(path):
            if "/api/node/system" in path:
                return system_resp
            return props_resp

        client._get.side_effect = _get_side_effect
        client.get_node_metrics.return_value = metrics_raw or {}
        return client

    def test_cpu_extracted_from_system(self):
        store, stored = _make_metrics_store()
        client = self._make_client(
            system_data={"processCpuLoad": 0.45, "freePhysicalMemorySize": 4_000_000_000},
            metrics_raw={}
        )
        device = SolrNodeStats(client, store)
        device._collect()

        self.assertAlmostEqual(45.0, stored["cpu_usage_percent"])
        self.assertEqual(4_000_000_000, stored["os_memory_free_bytes"])

    def test_file_descriptors_extracted(self):
        store, stored = _make_metrics_store()
        client = self._make_client(
            system_data={"openFileDescriptorCount": 128, "maxFileDescriptorCount": 65536},
            metrics_raw={}
        )
        device = SolrNodeStats(client, store)
        device._collect()

        self.assertEqual(128, stored["node_file_descriptors_open"])
        self.assertEqual(65536, stored["node_file_descriptors_max"])

    def test_query_handler_avg_latency_json(self):
        store, stored = _make_metrics_store()
        metrics_data = {"metrics": {"solr.core": {
            "QUERY./select.requests": 500,
            "QUERY./select.errors": 3,
            "QUERY./select.requestTimes.mean": 12.5,
        }, "solr.jetty": {
            "org.eclipse.jetty.server.handler.StatisticsHandler.requests": 1000,
        }}}
        client = self._make_client(system_data={}, metrics_raw=metrics_data)
        device = SolrNodeStats(client, store)
        device._collect()

        self.assertEqual(500, stored["query_handler_requests_total"])
        self.assertEqual(3, stored["query_handler_errors_total"])
        self.assertAlmostEqual(12.5, stored["query_handler_avg_latency_ms"])
        self.assertEqual(1000, stored["node_http_requests_total"])

    def test_prometheus_format_node_stats(self):
        store, recorded = _recording_store()
        client = self._make_client(system_data={}, metrics_raw=_solr_10_metrics())
        client.get_node_metrics.return_value = _solr_10_metrics()
        SolrNodeStats(client, store)._collect()

        self.assertGreater(_values(recorded, "node_http_requests_total")[0][0], 0)


# ---------------------------------------------------------------------------
# SolrCollectionStats
# ---------------------------------------------------------------------------

class TestSolrCollectionStats(unittest.TestCase):
    def test_num_docs_extracted_from_properties(self):
        store, stored = _make_metrics_store()

        props_resp = MagicMock()
        props_resp.ok = True
        props_resp.json.return_value = {
            "core-properties": {
                "my-coll_shard1_replica1": {"numDocs": 5000}
            }
        }
        luke_resp = MagicMock()
        luke_resp.ok = True
        luke_resp.json.return_value = {
            "index": {"numDocs": 5000, "deletedDocs": 50, "segmentCount": 3}
        }

        def _get_side(path):
            if "luke" in path:
                return luke_resp
            return props_resp

        client = MagicMock()
        client.get_cluster_status.return_value = {"collections": {"my-coll": {}}}
        client._get.side_effect = _get_side

        device = SolrCollectionStats(client, store, collections=["my-coll"])
        device._collect()

        self.assertEqual(5000, stored["num_docs"])

    def test_solr_10_metrics_give_index_size_segments_and_tlog_per_collection(self):
        store, recorded = _recording_store()
        luke_resp = MagicMock()
        luke_resp.json.return_value = {"index": {}}
        client = MagicMock()
        client.get_cluster_status.return_value = {"collections": {"geonames": {}, "nyc_taxis": {}}}
        client.get_node_metrics.return_value = _solr_10_metrics()
        client._get.return_value = luke_resp

        SolrCollectionStats(client, store)._collect()

        for collection in ("geonames", "nyc_taxis"):
            meta = {"collection": collection}
            size = [v for v, m in _values(recorded, "index_size_bytes") if m == meta]
            self.assertEqual(1, len(size), collection)
            self.assertGreater(size[0], 0)
            self.assertEqual(1, len([1 for _, m in _values(recorded, "segment_count") if m == meta]), collection)
            self.assertEqual(1, len([1 for _, m in _values(recorded, "tlog_size_bytes") if m == meta]), collection)
        # the index size is the size of the files, in bytes, not the heap that the index uses
        geonames_size = [v for v, m in _values(recorded, "index_size_bytes") if m == {"collection": "geonames"}][0]
        samples = _parse_prometheus_samples(_solr_10_metrics())
        self.assertAlmostEqual(_by_collection(samples, "solr_core_index_size_megabytes")["geonames"] * 1024 * 1024, geonames_size)

    def test_deleted_docs_extracted_from_luke(self):
        store, stored = _make_metrics_store()

        props_resp = MagicMock()
        props_resp.ok = True
        props_resp.json.return_value = {"core-properties": {}}

        luke_resp = MagicMock()
        luke_resp.ok = True
        luke_resp.json.return_value = {
            "index": {"numDocs": 100, "deletedDocs": 10, "segmentCount": 2}
        }

        def _get_side(path):
            if "luke" in path:
                return luke_resp
            return props_resp

        client = MagicMock()
        client.get_cluster_status.return_value = {"collections": {"test-coll": {}}}
        client._get.side_effect = _get_side

        device = SolrCollectionStats(client, store, collections=["test-coll"])
        device._collect()

        self.assertEqual(10, stored["num_deleted_docs"])
        self.assertEqual(2, stored["segment_count"])

    def test_no_deleted_documents_is_reported_as_zero(self):
        store, stored = _make_metrics_store()
        luke_resp = MagicMock()
        luke_resp.json.return_value = {"index": {"numDocs": 1000, "deletedDocs": 0, "segmentCount": 3}}
        client = MagicMock()
        client.get_cluster_status.return_value = {"collections": {"c": {}}}
        client._get.return_value = luke_resp

        SolrCollectionStats(client, store, collections=["c"])._collect()

        self.assertEqual(0, stored["num_deleted_docs"])

    def test_luke_stats_on_error_no_crash(self):
        client = MagicMock()
        client.get_cluster_status.return_value = {"collections": {"coll": {}}}
        client._get.side_effect = Exception("connection refused")

        device = SolrCollectionStats(client, MagicMock(), collections=["coll"])
        device._collect()  # must not raise


# ---------------------------------------------------------------------------
# SolrQueryStats
# ---------------------------------------------------------------------------

class TestSolrQueryStats(unittest.TestCase):
    def _device(self, raw_metrics):
        store, stored = _make_metrics_store()
        client = MagicMock()
        client.get_node_metrics.return_value = raw_metrics
        return SolrQueryStats(client, store), stored

    def test_latency_percentiles_json(self):
        data = {"metrics": {"solr.core": {
            "QUERY./select.requestTimes.p_50": 8.0,
            "QUERY./select.requestTimes.p_99": 45.0,
            "QUERY./select.requestTimes.p_99_9": 120.0,
            "QUERY./select.requests": 1000,
            "QUERY./select.errors": 5,
            "CACHE.searcher.filterCache.hitratio": 0.94,
        }}}
        device, stored = self._device(data)
        device._collect()

        self.assertAlmostEqual(8.0, stored["query_latency_p50_ms"])
        self.assertAlmostEqual(45.0, stored["query_latency_p99_ms"])
        self.assertAlmostEqual(120.0, stored["query_latency_p999_ms"])
        self.assertEqual(1000, stored["query_requests_total"])
        self.assertEqual(5, stored["query_errors_total"])
        self.assertAlmostEqual(0.94, stored["query_cache_hit_ratio"])

    def test_alternate_p999_key(self):
        data = {"metrics": {"solr.core": {
            "QUERY./select.requestTimes.p_999": 200.0,
        }}}
        device, stored = self._device(data)
        device._collect()
        self.assertAlmostEqual(200.0, stored["query_latency_p999_ms"])

    def test_solr_10_metrics(self):
        device, stored = self._device(_solr_10_metrics())
        device._collect()

        # the reduced node answer has a query on one collection
        self.assertGreaterEqual(stored["query_requests_total"], 1)
        self.assertIn("query_avg_latency_ms", stored)

    def test_cache_hit_ratio_is_hits_over_lookups_of_the_filter_cache(self):
        device, stored = self._device(
            'solr_core_indexsearcher_cache_lookups_total{collection="c",name="filterCache",result="hit",} 30\n'
            'solr_core_indexsearcher_cache_lookups_total{collection="c",name="filterCache",result="miss",} 10\n'
            'solr_core_indexsearcher_cache_lookups_total{collection="c",name="queryResultCache",result="hit",} 0\n'
            'solr_core_indexsearcher_cache_lookups_total{collection="c",name="queryResultCache",result="miss",} 90\n')
        device._collect()
        self.assertAlmostEqual(0.75, stored["query_cache_hit_ratio"])

    def test_queries_and_updates_are_told_apart_by_category(self):
        device, stored = self._device(
            'solr_core_requests_total{category="QUERY",collection="c",handler="/select",} 7\n'
            'solr_core_requests_total{category="UPDATE",collection="c",handler="/update",} 99\n'
            'solr_core_requests_times_milliseconds_sum{category="QUERY",collection="c",handler="/select",} 70.0\n'
            'solr_core_requests_times_milliseconds_count{category="QUERY",collection="c",handler="/select",} 7\n')
        device._collect()
        self.assertEqual(7, stored["query_requests_total"])
        self.assertAlmostEqual(10.0, stored["query_avg_latency_ms"])
    def test_missing_metrics_no_error(self):
        device, stored = self._device({})
        device._collect()
        self.assertEqual({}, stored)


# ---------------------------------------------------------------------------
# SolrIndexingStats
# ---------------------------------------------------------------------------

class TestSolrIndexingStats(unittest.TestCase):
    def _device(self, raw_metrics):
        store, stored = _make_metrics_store()
        client = MagicMock()
        client.get_node_metrics.return_value = raw_metrics
        return SolrIndexingStats(client, store), stored

    def test_indexing_stats_json(self):
        data = {"metrics": {"solr.core": {
            "UPDATE./update.requests": 500,
            "UPDATE./update.errors": 2,
            "UPDATE./update.requestTimes.mean": 3.5,
            "INDEX.merge.major.running": 0,
            "INDEX.merge.minor.running": 1,
        }}}
        device, stored = self._device(data)
        device._collect()

        self.assertEqual(500, stored["indexing_requests_total"])
        self.assertEqual(2, stored["indexing_errors_total"])
        self.assertAlmostEqual(3.5, stored["indexing_avg_time_ms"])
        self.assertEqual(0, stored["index_merge_major_running"])
        self.assertEqual(1, stored["index_merge_minor_running"])

    def test_solr_10_metrics(self):
        device, stored = self._device(_solr_10_metrics())
        device._collect()

        self.assertGreater(stored["indexing_requests_total"], 0)
        self.assertGreater(stored["indexing_docs_added_total"], 0)
        self.assertGreater(stored["index_flushes_total"], 0)
        self.assertIn("indexing_avg_time_ms", stored)

    def test_docs_added_counts_adds_only(self):
        device, stored = self._device(
            'solr_core_update_cumulative_ops{collection="c",ops="adds",} 1000\n'
            'solr_core_update_cumulative_ops{collection="c",ops="deletes_by_id",} 3\n')
        device._collect()
        self.assertEqual(1000, stored["indexing_docs_added_total"])
    def test_missing_core_section_no_error(self):
        device, stored = self._device({"metrics": {}})
        device._collect()
        self.assertEqual({}, stored)


# ---------------------------------------------------------------------------
# SolrCacheStats
# ---------------------------------------------------------------------------

class TestSolrCacheStats(unittest.TestCase):
    def _device(self, raw_metrics):
        store = MagicMock()
        stored = {}

        def _capture(name, value, unit, task="", operation_type="", meta_data=None):
            key = f"{name}:{(meta_data or {}).get('cache', '')}"
            stored[key] = value

        store.put_value_cluster_level = MagicMock(side_effect=_capture)
        client = MagicMock()
        client.get_node_metrics.return_value = raw_metrics
        return SolrCacheStats(client, store), stored

    def test_cache_stats_json(self):
        data = {"metrics": {"solr.core": {
            "CACHE.searcher.queryResultCache.hits": 8000,
            "CACHE.searcher.queryResultCache.inserts": 500,
            "CACHE.searcher.queryResultCache.evictions": 100,
            "CACHE.searcher.queryResultCache.ramBytesUsed": 1_000_000,
            "CACHE.searcher.queryResultCache.hitratio": 0.94,
            "CACHE.searcher.filterCache.hits": 5000,
            "CACHE.searcher.filterCache.inserts": 200,
            "CACHE.searcher.filterCache.evictions": 10,
            "CACHE.searcher.filterCache.ramBytesUsed": 500_000,
            "CACHE.searcher.filterCache.hitratio": 0.96,
        }}}
        device, stored = self._device(data)
        device._collect()

        self.assertEqual(8000, stored["cache_hits_total:queryResultCache"])
        self.assertEqual(500, stored["cache_inserts_total:queryResultCache"])
        self.assertEqual(100, stored["cache_evictions_total:queryResultCache"])
        self.assertEqual(1_000_000, stored["cache_memory_bytes:queryResultCache"])
        self.assertAlmostEqual(0.94, stored["cache_hit_ratio:queryResultCache"])
        self.assertEqual(5000, stored["cache_hits_total:filterCache"])
        self.assertAlmostEqual(0.96, stored["cache_hit_ratio:filterCache"])

    def test_solr_10_metrics_are_reported_per_cache(self):
        device, stored = self._device(
            'solr_core_indexsearcher_cache_lookups_total{collection="c",name="filterCache",result="hit",} 30\n'
            'solr_core_indexsearcher_cache_lookups_total{collection="c",name="filterCache",result="miss",} 10\n'
            'solr_core_indexsearcher_cache_ops_total{collection="c",name="filterCache",ops="evictions",} 4\n'
            'solr_core_indexsearcher_cache_ops_total{collection="c",name="documentCache",ops="evictions",} 9\n')
        device._collect()

        self.assertEqual(30, stored["cache_hits_total:filterCache"])
        self.assertAlmostEqual(0.75, stored["cache_hit_ratio:filterCache"])
        self.assertEqual(4, stored["cache_evictions_total:filterCache"])
        self.assertEqual(9, stored["cache_evictions_total:documentCache"])
        self.assertNotIn("cache_hits_total:documentCache", stored)
    def test_empty_metrics_no_error(self):
        device, stored = self._device({})
        device._collect()
        self.assertEqual({}, stored)


# ---------------------------------------------------------------------------
# Polling thread lifecycle
# ---------------------------------------------------------------------------

class TestTelemetryPollingThread(unittest.TestCase):
    def test_start_and_stop(self):
        """Verify that the polling thread starts and stops cleanly."""
        client = MagicMock()
        client.get_node_metrics.return_value = {}
        client.get_cluster_status.return_value = {"collections": {}}

        collected = []
        metrics_store = MagicMock()
        metrics_store.put_value_cluster_level = MagicMock(
            side_effect=lambda **kw: collected.append(kw)
        )

        device = SolrJvmStats(client, metrics_store, sample_interval_s=0.05)
        device.on_benchmark_start()
        time.sleep(0.15)
        device.on_benchmark_stop()

        self.assertFalse(device._thread.is_alive())

    def test_a_last_sample_is_taken_when_the_benchmark_stops(self):
        client = MagicMock()
        client.get_node_metrics.return_value = _solr_10_metrics()
        store, recorded = _recording_store()

        # an interval that is longer than the test: only the sample at the start and the one at the stop can exist
        device = SolrJvmStats(client, store, sample_interval_s=60)
        device.on_benchmark_start()
        time.sleep(0.2)
        device.on_benchmark_stop()

        self.assertEqual(2, len(_values(recorded, "jvm_gc_young_count")))


if __name__ == "__main__":
    unittest.main()
