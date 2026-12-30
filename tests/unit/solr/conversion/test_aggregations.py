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

"""Unit tests of the converter: aggregations."""

import json
import os
import tempfile
import unittest
from solrorbit.conversion import state as state_module
from unittest import mock
from solrorbit.conversion.operations import (
    convert_operation,
)
from solrorbit.conversion.workload_converter import (
    convert_opensearch_workload,
)
from solrorbit.conversion.query import (
    UntranslatableError,
    take_translation_notes,
    translate_to_solr_json_dsl,
    _convert_aggregations_to_facets,
    _date_histogram_gap,
)
# the fixtures of this module, which pytest and unittest find by name
from .support import setUpModule, tearDownModule  # noqa: F401
from .support import temp_dir


class TestOperationNamesUseSolrTerms(unittest.TestCase):
    """The names of an OpenSearch feature in an operation name become what Solr calls it, with every reference."""

    def _convert(self, operations, schedule, extra_files=None):
        src, dst = temp_dir(), temp_dir()
        files = {"workload.json": json.dumps({
            "indices": [],
            "operations": [dict(op, **{"operation-type": "search", "body": {"query": {"match_all": {}}}}) for op in operations],
            "test_procedures": [{"name": "default", "schedule": schedule}]})}
        files.update(extra_files or {})
        for rel, text in files.items():
            with open(os.path.join(src, rel), "w") as f:
                f.write(text)
        convert_opensearch_workload(src, dst)
        with open(os.path.join(dst, "workload.json")) as f:
            return f.read()

    def test_scroll_is_cursor_pagination(self):
        out = self._convert([{"name": "scroll"}],
                            [{"operation": "scroll", "iterations": "{{ scroll_iterations | default(10) }}"}])
        self.assertIn('"name": "cursor_pagination"', out)
        self.assertIn('"operation": "cursor_pagination"', out)
        self.assertIn("cursor_pagination_iterations", out)
        self.assertNotIn("scroll", out)

    def test_a_date_histogram_is_a_date_range(self):
        out = self._convert([{"name": "date_histogram_calendar_interval"}, {"name": "date_histogram_agg"}],
                            [{"operation": "date_histogram_calendar_interval"}, {"operation": "date_histogram_agg"}])
        self.assertIn('"operation": "date_range_calendar_interval"', out)
        self.assertIn('"operation": "date_range_facet"', out)
        self.assertNotIn("date_histogram", out)

    def test_a_function_score_is_a_function_query(self):
        out = self._convert([{"name": "decay_geo_gauss_function_score"}],
                            [{"operation": "decay_geo_gauss_function_score",
                              "target-throughput": "{{ decay_geo_gauss_function_score_target_throughput | default(5) }}"}])
        self.assertIn('"operation": "decay_geo_gauss_function_query"', out)
        self.assertIn("decay_geo_gauss_function_query_target_throughput", out)
        self.assertNotIn("function_score", out)

    def test_significant_text_is_relatedness_and_so_is_its_test_procedure(self):
        src, dst = temp_dir(), temp_dir()
        with open(os.path.join(src, "workload.json"), "w") as f:
            json.dump({"indices": [],
                       "operations": [{"name": "significant_text_selective", "operation-type": "search",
                                       "body": {"query": {"match_all": {}}}}],
                       "test_procedures": [{"name": "significant-text", "schedule": [{
                           "operation": "significant_text_selective",
                           "iterations": "{{ significant_text_selective_iterations | default(10) }}"}]},
                           {"name": "other", "schedule": [{"operation": "significant_text_selective"}]}]}, f)
        convert_opensearch_workload(src, dst)
        with open(os.path.join(dst, "workload.json")) as f:
            out = f.read()
        self.assertIn('"name": "relatedness_selective"', out)
        self.assertIn('"name": "relatedness"', out)
        self.assertIn("relatedness_selective_iterations", out)
        self.assertIn('"name": "other"', out)
        self.assertNotIn("significant", out)

    def test_a_search_after_is_a_cursor(self):
        out = self._convert([{"name": "asc_sort_with_after_population"}],
                            [{"operation": "asc_sort_with_after_population",
                              "iterations": "{{ asc_sort_with_after_population_iterations | default(10) }}"}])
        self.assertIn('"operation": "asc_sort_with_cursor_population"', out)
        self.assertIn("asc_sort_with_cursor_population_iterations", out)
        self.assertNotIn("with_after", out)

    def test_the_name_scroll_does_not_reach_the_type_scroll_search(self):
        from solrorbit.conversion.renames import rename_operation_references
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "workload.json")
            with open(path, "w") as f:
                f.write('{"operation": "scroll", "operation-type": "scroll-search"}')
            rename_operation_references(tmp, {"scroll": "cursor_pagination"})
            with open(path) as f:
                self.assertEqual('{"operation": "cursor_pagination", "operation-type": "scroll-search"}', f.read())


class TestCachedAggregationIsLeftOut(unittest.TestCase):
    def _convert(self, **change):
        op = {"name": "monthly_agg_cached", "operation-type": "search", "cache": True,
              "body": {"size": 0, "aggs": {"months": {"date_histogram": {"field": "timestamp", "calendar_interval": "month"}}}}}
        op.update(change)
        with mock.patch.dict(state_module.excluded_operations), mock.patch.dict(state_module.skip_reasons):
            skipped = []
            return convert_operation(op, [], skipped, "", ""), skipped

    def test_cached_aggregation_is_left_out(self):
        self.assertEqual((False, ["monthly_facet_cached"]), self._convert())

    def test_uncached_aggregation_stays(self):
        self.assertTrue(self._convert(cache=False)[0])

    def test_cached_search_that_returns_documents_stays(self):
        self.assertTrue(self._convert(body={"query": {"match_all": {}}})[0])


class TestOperationNamesUseFacet(unittest.TestCase):
    """Operations named with the token `agg` are renamed to `facet`, and so is every reference to them."""

    def _convert(self, files):
        src, dst = temp_dir(), temp_dir()
        for rel, text in files.items():
            os.makedirs(os.path.dirname(os.path.join(src, rel)) or src, exist_ok=True)
            with open(os.path.join(src, rel), "w") as f:
                f.write(text)
        convert_opensearch_workload(src, dst)
        out = {}
        for root, _, entries in os.walk(dst):
            for entry in entries:
                with open(os.path.join(root, entry)) as f:
                    out[os.path.relpath(os.path.join(root, entry), dst)] = f.read()
        return out

    def test_definition_schedule_parameters_and_value_source_are_renamed(self):
        out = self._convert({
            "workload.json": json.dumps({
                "indices": [],
                "operations": [{"name": "country_agg_cached", "operation-type": "search",
                                "body": {"query": {"match_all": {}}}}],
                "test_procedures": [{"name": "default", "schedule": [{
                    "operation": "country_agg_cached",
                    "iterations": "{{ country_agg_cached_iterations | default(10) }}"}]}],
            }),
            "workload.py": "def register(registry):\n"
                           "    registry.register_standard_value_source(\"country_agg_cached\", \"f\", None)\n",
        })
        self.assertNotIn("country_agg_cached", out["workload.json"] + out["workload.py"])
        self.assertIn('"name": "country_facet_cached"', out["workload.json"])
        self.assertIn('"operation": "country_facet_cached"', out["workload.json"])
        self.assertIn("country_facet_cached_iterations", out["workload.json"])
        self.assertIn('register_standard_value_source("country_facet_cached"', out["workload.py"])

    def test_hyphenated_names_and_longest_name_first(self):
        out = self._convert({"workload.json": json.dumps({
            "indices": [],
            "operations": [{"name": "x-agg", "operation-type": "search", "body": {"query": {"match_all": {}}}},
                           {"name": "x-agg-cached", "operation-type": "search", "body": {"query": {"match_all": {}}}}],
            "test_procedures": [{"name": "default", "schedule": [{"operation": "x-agg"}, {"operation": "x-agg-cached"}]}],
        })})
        self.assertIn('"operation": "x-facet"', out["workload.json"])
        self.assertIn('"operation": "x-facet-cached"', out["workload.json"])

    def test_agg_inside_a_word_and_test_procedure_names_are_left_alone(self):
        out = self._convert({"workload.json": json.dumps({
            "indices": [],
            "operations": [{"name": "aggs-query-large", "operation-type": "search", "body": {"query": {"match_all": {}}}}],
            "test_procedures": [{"name": "streaming-agg-clickbench", "schedule": [{"operation": "aggs-query-large"}]}],
        })})
        self.assertIn('"name": "aggs-query-large"', out["workload.json"])
        self.assertIn('"name": "streaming-agg-clickbench"', out["workload.json"])

    def test_a_parameter_spells_a_hyphenated_name_with_underscores(self):
        out = self._convert({"workload.json": json.dumps({
            "indices": [],
            "operations": [{"name": "numeric-term-cardinality-agg-high", "operation-type": "search",
                            "body": {"query": {"match_all": {}}}}],
            "test_procedures": [{"name": "default", "schedule": [{
                "operation": "numeric-term-cardinality-agg-high",
                "iterations": "{{ numeric_term_cardinality_agg_high_iterations | default(10) }}"}]}],
        })})
        self.assertIn('"operation": "numeric-term-cardinality-facet-high"', out["workload.json"])
        self.assertIn("numeric_term_cardinality_facet_high_iterations", out["workload.json"])
        self.assertNotIn("agg", out["workload.json"])


class TestTermsFacetLimit(unittest.TestCase):
    """A terms facet carries a limit only when the aggregation states a size: both engines default to 10."""

    def test_significant_text_becomes_a_terms_facet_sorted_by_relatedness(self):
        body = translate_to_solr_json_dsl({"size": 0, "query": {"match": {"alternatenames": "street"}},
                                           "aggs": {"sig": {"significant_text": {"field": "alternatenames"}}}})
        self.assertEqual({"query": "alternatenames:street", "limit": 0,
                          "facet": {"sig": {"type": "terms", "field": "alternatenames", "mincount": 3, "overrequest": 40, "refine": True,
                                            "sort": "relatedness desc",
                                            "facet": {"relatedness": "relatedness($fore,$back)"}}},
                          "params": {"fore": "alternatenames:street", "back": "*:*"}}, body)

    def test_significant_terms_under_a_terms_aggregation_is_a_nested_relatedness_facet(self):
        body = translate_to_solr_json_dsl({"size": 0, "query": {"match": {"message": "x"}}, "aggs": {
            "streams": {"terms": {"field": "aws.cloudwatch.log_stream", "size": 10},
                        "aggs": {"sig": {"significant_terms": {"field": "process.name"}}}}}})
        self.assertEqual({"type": "terms", "field": "aws_cloudwatch_log_stream", "limit": 10, "overrequest": 15,
                          "facet": {"sig": {"type": "terms", "field": "process_name", "mincount": 3, "overrequest": 40, "refine": True,
                                            "sort": "relatedness desc",
                                            "facet": {"relatedness": "relatedness($fore,$back)"}}}}, body["facet"]["streams"])
        self.assertEqual({"fore": "message:x", "back": "*:*"}, body["params"])

    def test_significant_terms_settings_that_change_the_answer_are_refused(self):
        for agg in ({"significant_terms": {"field": "f", "background_filter": {"term": {"a": "b"}}}},
                    {"significant_terms": {"field": "f", "jlh": {}}}):
            with self.assertRaises(ValueError, msg=agg):
                translate_to_solr_json_dsl({"query": {"match_all": {}}, "aggs": {"sig": agg}})

    def test_significant_text_size_and_min_doc_count_are_carried(self):
        body = translate_to_solr_json_dsl({"query": {"match": {"timezone": "America"}}, "aggs": {
            "sig": {"significant_text": {"field": "alternatenames", "size": 25, "min_doc_count": 5}}}})
        self.assertEqual(25, body["facet"]["sig"]["limit"])
        self.assertEqual(5, body["facet"]["sig"]["mincount"])

    def test_significant_text_settings_that_change_the_answer_are_refused(self):
        for agg in ({"significant_text": {"field": "alternatenames", "background_filter": {"term": {"country_code": "US"}}}},
                    {"significant_text": {"field": "alternatenames", "filter_duplicate_text": True}}):
            with self.assertRaises(ValueError, msg=agg):
                translate_to_solr_json_dsl({"query": {"match_all": {}}, "aggs": {"sig": agg}})
        with self.assertRaises(ValueError):
            translate_to_solr_json_dsl({"query": {"bool": {"must": {"match": {"name": "x"}}, "filter": {"term": {"country_code": "US"}}}},
                                        "aggs": {"sig": {"significant_text": {"field": "alternatenames"}}}})

    def test_track_total_hits_becomes_min_exact_count(self):
        def params(value):
            return translate_to_solr_json_dsl({"track_total_hits": value, "query": {"match_all": {}}}).get("params")

        self.assertEqual({"minExactCount": 1}, params(False))
        self.assertEqual({"minExactCount": 1}, params(-1))
        self.assertEqual({"minExactCount": 500}, params(500))
        self.assertIsNone(params(True))
        self.assertIsNone(params(2147483647))
        self.assertNotIn("params", translate_to_solr_json_dsl({"query": {"match_all": {}}}))

    def test_no_size_no_limit(self):
        body = translate_to_solr_json_dsl({"size": 0, "aggs": {"c": {"terms": {"field": "country"}}}})
        self.assertEqual({"type": "terms", "field": "country", "overrequest": 15}, body["facet"]["c"])

    def test_a_stated_size_becomes_the_limit(self):
        body = translate_to_solr_json_dsl({"size": 0, "aggs": {"c": {"terms": {"field": "country", "size": 50000}}}})
        self.assertEqual(50000, body["facet"]["c"]["limit"])

    def test_a_stated_size_of_ten_is_kept(self):
        body = translate_to_solr_json_dsl({"size": 0, "aggs": {"c": {"terms": {"field": "country", "size": 10}}}})
        self.assertEqual(10, body["facet"]["c"]["limit"])


class TestConvertAggregationsToFacets(unittest.TestCase):
    def test_empty_returns_empty(self):
        self.assertEqual({}, _convert_aggregations_to_facets({}))
        self.assertEqual({}, _convert_aggregations_to_facets(None))

    def test_nested_agg_within_terms(self):
        aggs = {
            "by_vendor": {
                "terms": {"field": "vendor_id", "size": 10},
                "aggs": {
                    "avg_fare": {"avg": {"field": "fare_amount"}}
                }
            }
        }
        result = _convert_aggregations_to_facets(aggs)
        self.assertIn("by_vendor", result)
        self.assertIn("facet", result["by_vendor"])
        self.assertEqual("avg(fare_amount)", result["by_vendor"]["facet"]["avg_fare"])

    def test_histogram_aggregation(self):
        aggs = {"fare_hist": {"histogram": {"field": "fare_amount", "interval": 5}}}
        result = _convert_aggregations_to_facets(aggs)
        self.assertEqual("range", result["fare_hist"]["type"])
        self.assertEqual(5, result["fare_hist"]["gap"])

    def test_a_histogram_keeps_its_sub_aggregations(self):
        aggs = {"distance_histo": {"histogram": {"field": "trip_distance", "interval": 1},
                                   "aggs": {"total_amount_stats": {"stats": {"field": "total_amount"}}}}}
        facet = _convert_aggregations_to_facets(aggs)["distance_histo"]
        self.assertEqual({"total_amount_stats_min": "min(total_amount)", "total_amount_stats_max": "max(total_amount)",
                          "total_amount_stats_sum": "sum(total_amount)", "total_amount_stats_avg": "avg(total_amount)"},
                         facet["facet"])

    def test_unsupported_agg_skipped_with_warning(self):
        aggs = {"my_bounds": {"geo_bounds": {"field": "location"}}}
        with self.assertLogs("solrorbit.conversion.query", level="WARNING") as log:
            result = _convert_aggregations_to_facets(aggs)
        self.assertEqual({}, result)
        self.assertTrue(any("geo_bounds" in msg for msg in log.output))

    def test_a_range_aggregation_keeps_its_bounds_and_its_sub_aggregations(self):
        aggs = {"tmax": {"range": {"field": "metrics.size", "ranges": [{"to": -10}, {"from": -10, "to": 10}, {"from": 2000}]},
                         "aggs": {"tsum": {"sum": {"field": "metrics.size"}}, "tstats": {"stats": {"field": "metrics.size"}}}}}
        facet = _convert_aggregations_to_facets(aggs)["tmax"]
        self.assertEqual({"type": "range", "field": "metrics_size",
                          "ranges": [{"to": -10}, {"from": -10, "to": 10}, {"from": 2000}],
                          "facet": {"tsum": "sum(metrics_size)", "tstats_min": "min(metrics_size)", "tstats_max": "max(metrics_size)",
                                    "tstats_sum": "sum(metrics_size)", "tstats_avg": "avg(metrics_size)"}}, facet)

    def test_a_range_aggregation_with_keys_or_date_bounds_is_not_translated(self):
        for conf in ({"field": "f", "ranges": [{"from": 1, "to": 2, "key": "a"}]},
                     {"field": "f", "ranges": [{"from": 1}], "keyed": True},
                     {"field": "d", "ranges": [{"from": "2020-01-01"}]},
                     {"field": "f", "ranges": []}):
            with self.assertLogs("solrorbit.conversion.query", level="WARNING"):
                self.assertEqual({}, _convert_aggregations_to_facets({"a": {"range": conf}}))

    def test_value_count_metric(self):
        aggs = {"doc_count": {"value_count": {"field": "vendor_id"}}}
        result = _convert_aggregations_to_facets(aggs)
        self.assertEqual("countvals(vendor_id)", result["doc_count"])

    def test_cardinality_is_an_hll_facet_and_the_dropped_parameters_are_noted(self):
        take_translation_notes()
        aggs = {"agent": {"cardinality": {"field": "agent.name", "precision_threshold": 100, "execution_hint": "ordinals"}}}
        self.assertEqual("hll(agent_name)", _convert_aggregations_to_facets(aggs)["agent"])
        notes = take_translation_notes()
        self.assertEqual(1, len(notes))
        self.assertIn("execution_hint and precision_threshold are dropped", notes[0])
        self.assertEqual([], take_translation_notes())

    def test_cardinality_with_a_script_or_missing_value_is_not_translated(self):
        take_translation_notes()
        with self.assertLogs("solrorbit.conversion.query", level="WARNING"):
            result = _convert_aggregations_to_facets({"a": {"cardinality": {"field": "f", "missing": "x"}}})
        self.assertEqual({}, result)
        self.assertEqual([], take_translation_notes())

    def test_converted_md_states_the_cardinality_limit(self):
        with tempfile.TemporaryDirectory() as src, tempfile.TemporaryDirectory() as dst:
            with open(os.path.join(src, "workload.json"), "w") as f:
                json.dump({"indices": [], "operations": [{"name": "agents", "operation-type": "search",
                           "body": {"size": 0, "aggs": {"a": {"cardinality": {"field": "agent.name"}}}}}],
                           "test_procedures": []}, f)
            convert_opensearch_workload(src, dst)
            with open(os.path.join(dst, "CONVERTED.md")) as f:
                text = f.read()
            with open(os.path.join(dst, "workload.json")) as f:
                body = json.load(f)["operations"][0]["body"]
        self.assertEqual("hll(agent_name)", body["facet"]["a"])
        self.assertIn("cardinality is written as hll(<field>)", text)
        self.assertIn("exact only for a single-valued string field in one collection", text)
        self.assertIn("an estimate for a number or a date even on one shard", text)
        self.assertNotIn("exact on a one-shard collection", text)


class TestCompositeAggregation(unittest.TestCase):
    def _agg(self, sources, **extra):
        return {"logs": dict({"composite": dict({"sources": sources}, **extra)})}

    def test_terms_sources_become_nested_terms_facets_in_their_order(self):
        aggs = self._agg([{"process_name": {"terms": {"field": "process.name", "order": "desc"}}},
                          {"cloud_region": {"terms": {"field": "cloud.region"}}}])
        self.assertEqual({"type": "terms", "field": "process_name", "sort": "index desc", "limit": 10,
                          "facet": {"cloud_region": {"type": "terms", "field": "cloud_region", "sort": "index asc", "limit": 10}}},
                         _convert_aggregations_to_facets(aggs)["logs"])

    def test_three_sources_nest_three_deep_and_size_is_the_limit_of_every_level(self):
        aggs = self._agg([{"a": {"terms": {"field": "x"}}}, {"b": {"terms": {"field": "y"}}}, {"c": {"terms": {"field": "z"}}}], size=5)
        facet = _convert_aggregations_to_facets(aggs)["logs"]
        self.assertEqual(["x", "y", "z"], [facet["field"], facet["facet"]["b"]["field"], facet["facet"]["b"]["facet"]["c"]["field"]])
        self.assertEqual({5}, {facet["limit"], facet["facet"]["b"]["limit"], facet["facet"]["b"]["facet"]["c"]["limit"]})

    def test_sub_aggregations_go_on_the_innermost_level(self):
        aggs = self._agg([{"a": {"terms": {"field": "x"}}}, {"b": {"terms": {"field": "y"}}}])
        aggs["logs"]["aggs"] = {"total": {"sum": {"field": "n"}}}
        self.assertEqual({"total": "sum(n)"}, _convert_aggregations_to_facets(aggs)["logs"]["facet"]["b"]["facet"])

    def test_a_single_date_histogram_source_is_the_date_histogram_facet(self):
        dh = {"field": "dropoff_datetime", "calendar_interval": "day"}
        query = {"range": {"dropoff_datetime": {"gte": "2015-01-01T00:00:00", "lt": "2015-01-05T00:00:00"}}}
        composite = _convert_aggregations_to_facets(self._agg([{"date": {"date_histogram": dh}}]), query)["logs"]
        self.assertEqual(_convert_aggregations_to_facets({"logs": {"date_histogram": dh}}, query)["logs"], composite)
        self.assertEqual("range", composite["type"])

    def test_settings_that_change_the_tuples_are_not_translated(self):
        for aggs in (self._agg([{"a": {"terms": {"field": "x", "missing_bucket": True}}}]),
                     self._agg([{"a": {"terms": {"field": "x"}}}], after={"a": "q"}),
                     self._agg([{"a": {"histogram": {"field": "x", "interval": 5}}}]),
                     self._agg([{"a": {"terms": {"field": "x", "order": "sideways"}}}]),
                     self._agg([{"a": {"terms": {"field": "x"}}}, {"a": {"terms": {"field": "y"}}}])):
            with self.assertLogs("solrorbit.conversion.query", level="WARNING"):
                self.assertEqual({}, _convert_aggregations_to_facets(aggs))


class TestMultiTermsAggregation(unittest.TestCase):
    def _facet(self, conf, **extra):
        return _convert_aggregations_to_facets({"m": dict({"multi_terms": conf}, **extra)})

    def test_outer_levels_are_unlimited_and_the_last_is_limited_to_size(self):
        facet = self._facet({"terms": [{"field": "process.name"}, {"field": "cloud.region"}, {"field": "host.name"}], "size": 5})["m"]
        self.assertEqual({"type": "terms", "field": "process_name", "sort": "count desc", "refine": True, "limit": -1,
                          "facet": {"t1": {"type": "terms", "field": "cloud_region", "sort": "count desc", "refine": True, "limit": -1,
                                           "facet": {"t2": {"type": "terms", "field": "host_name", "sort": "count desc",
                                                            "refine": True, "limit": 5, "overrequest": 12}}}}},
                         facet)

    def test_size_defaults_to_ten_as_in_opensearch(self):
        facet = self._facet({"terms": [{"field": "a"}, {"field": "b"}]})["m"]
        self.assertEqual(10, facet["facet"]["t1"]["limit"])

    def test_sub_aggregations_go_on_the_last_level(self):
        facet = self._facet({"terms": [{"field": "a"}, {"field": "b"}]}, aggs={"s": {"sum": {"field": "n"}}})["m"]
        self.assertEqual({"s": "sum(n)"}, facet["facet"]["t1"]["facet"])

    def test_settings_that_change_the_tuples_are_not_translated(self):
        for conf in ({"terms": [{"field": "a"}, {"field": "b"}], "order": {"_key": "asc"}},
                     {"terms": [{"field": "a"}, {"field": "b", "missing": "x"}]},
                     {"terms": [{"field": "a"}, {"field": "b"}], "min_doc_count": 5},
                     {"terms": [{"field": "a"}]}):
            with self.assertLogs("solrorbit.conversion.query", level="WARNING"):
                self.assertEqual({}, self._facet(conf))

    def test_every_level_is_refined_so_counts_are_exact_over_several_collections(self):
        facet = self._facet({"terms": [{"field": "a"}, {"field": "b"}]})["m"]
        self.assertTrue(facet["refine"] and facet["facet"]["t1"]["refine"])


class TestPercentilesAndExtendedStats(unittest.TestCase):
    def setUp(self):
        take_translation_notes()

    def test_percentiles_default_to_opensearchs_seven_and_keep_their_order(self):
        facets = _convert_aggregations_to_facets({"p": {"percentiles": {"field": "metrics.size"}}})
        self.assertEqual("percentile(metrics_size,1,5,25,50,75,95,99)", facets["p"])
        facets = _convert_aggregations_to_facets({"p": {"percentiles": {"field": "f", "percents": [99.9, 50]}}})
        self.assertEqual("percentile(f,99.9,50)", facets["p"])
        self.assertTrue(any("t-digest" in n for n in take_translation_notes()))

    def test_percentiles_with_other_settings_are_not_translated(self):
        for conf in ({"field": "f", "keyed": False}, {"field": "f", "tdigest": {"compression": 200}}, {"field": "f", "percents": []},
                     {"field": "f", "percents": [101]}, {"percents": [50]}):
            with self.assertLogs("solrorbit.conversion.query", level="WARNING"):
                self.assertEqual({}, _convert_aggregations_to_facets({"p": {"percentiles": conf}}), conf)

    def test_extended_stats_is_eight_function_facets_and_the_note_names_the_variance(self):
        facets = _convert_aggregations_to_facets({"e": {"extended_stats": {"field": "metrics.size"}}})
        self.assertEqual({"e_count": "countvals(metrics_size)", "e_min": "min(metrics_size)", "e_max": "max(metrics_size)",
                          "e_avg": "avg(metrics_size)", "e_sum": "sum(metrics_size)", "e_sumsq": "sumsq(metrics_size)",
                          "e_variance": "variance(metrics_size)", "e_stddev": "stddev(metrics_size)"}, facets)
        self.assertTrue(any("variance_sampling" in n for n in take_translation_notes()))

    def test_extended_stats_with_sigma_is_not_translated_and_a_clash_of_names_is_an_error(self):
        with self.assertLogs("solrorbit.conversion.query", level="WARNING"):
            self.assertEqual({}, _convert_aggregations_to_facets({"e": {"extended_stats": {"field": "f", "sigma": 3}}}))
        with self.assertRaises(ValueError):
            _convert_aggregations_to_facets({"e": {"extended_stats": {"field": "f"}}, "e_min": {"min": {"field": "f"}}})


class TestSignificantSubAggregations(unittest.TestCase):
    def test_a_sub_aggregation_sits_beside_relatedness_under_each_term(self):
        body = translate_to_solr_json_dsl({"size": 0, "query": {"match": {"cloud.region": "x"}}, "aggs": {
            "s": {"significant_terms": {"field": "host.name", "size": 10}, "aggs": {"avg_size": {"avg": {"field": "metrics.size"}}}}}})
        self.assertEqual({"relatedness": "relatedness($fore,$back)", "avg_size": "avg(metrics_size)"}, body["facet"]["s"]["facet"])
        self.assertEqual("relatedness desc", body["facet"]["s"]["sort"])


class TestPercentileRanksAndMatrixStats(unittest.TestCase):
    def setUp(self):
        take_translation_notes()

    def test_percentile_ranks_are_exact_counts_and_the_note_says_who_divides(self):
        facets = _convert_aggregations_to_facets({"r": {"percentile_ranks": {"field": "metrics.size", "values": [100, 500, 1000]}}})
        self.assertEqual({"r_count": "countvals(metrics_size)",
                          "r_le_100": {"type": "query", "q": "metrics_size:[* TO 100]"},
                          "r_le_500": {"type": "query", "q": "metrics_size:[* TO 500]"},
                          "r_le_1000": {"type": "query", "q": "metrics_size:[* TO 1000]"}}, facets)
        self.assertTrue(any("100 * le / count" in n for n in take_translation_notes()))

    def test_percentile_ranks_with_other_settings_are_not_translated(self):
        for conf in ({"field": "f", "values": [1], "keyed": False}, {"field": "f", "values": []}, {"field": "f", "values": ["a"]},
                     {"values": [1]}, {"field": "f", "values": [1], "tdigest": {"compression": 200}}):
            with self.assertLogs("solrorbit.conversion.query", level="WARNING"):
                self.assertEqual({}, _convert_aggregations_to_facets({"r": {"percentile_ranks": conf}}), conf)

    def test_matrix_stats_is_the_raw_sums_of_every_field_and_pair(self):
        facets = _convert_aggregations_to_facets({"m": {"matrix_stats": {"fields": ["metrics.size", "metrics.tmin"]}}})
        self.assertEqual("countvals(metrics_size)", facets["m_count"])
        self.assertEqual("sum(metrics_size)", facets["m_sum_metrics_size"])
        self.assertEqual("sum(pow(metrics_size,2))", facets["m_sum2_metrics_size"])
        self.assertEqual("sum(pow(metrics_size,3))", facets["m_sum3_metrics_size"])
        self.assertEqual("sum(pow(metrics_tmin,4))", facets["m_sum4_metrics_tmin"])
        self.assertEqual("sum(mul(metrics_size,metrics_tmin))", facets["m_sumprod_metrics_size_metrics_tmin"])
        self.assertEqual(1 + 2 * 4 + 1, len(facets))
        self.assertTrue(any("every document is assumed" in n for n in take_translation_notes()))

    def test_matrix_stats_with_a_mode_or_no_fields_is_not_translated(self):
        for conf in ({"fields": ["a", "b"], "mode": "max"}, {"fields": []}, {"fields": ["a", "a"]}, {}):
            with self.assertLogs("solrorbit.conversion.query", level="WARNING"):
                self.assertEqual({}, _convert_aggregations_to_facets({"m": {"matrix_stats": conf}}), conf)


class TestDateHistogramGap(unittest.TestCase):
    def test_the_key_decides_how_the_interval_reads(self):
        self.assertEqual("+1MONTH", _date_histogram_gap({"calendar_interval": "1M"}))
        self.assertEqual("+1MINUTE", _date_histogram_gap({"calendar_interval": "1m"}))
        self.assertEqual("+60DAY", _date_histogram_gap({"fixed_interval": "60d"}))

    def test_deprecated_interval_key_accepts_either_form(self):
        self.assertEqual("+1MONTH", _date_histogram_gap({"interval": "1M"}))
        self.assertEqual("+60DAY", _date_histogram_gap({"interval": "60d"}))

    def test_missing_interval_defaults_to_month(self):
        self.assertEqual("+1MONTH", _date_histogram_gap({"field": "dropoff_datetime"}))

    def test_unconvertible_interval_warns(self):
        with self.assertLogs("solrorbit.conversion.query", level="WARNING") as log:
            gap = _date_histogram_gap({"calendar_interval": "fortnight"}, "dropoffs_over_time")
        self.assertEqual("+1MONTH", gap)
        self.assertTrue(any("fortnight" in msg for msg in log.output))
        self.assertTrue(any("dropoffs_over_time" in msg for msg in log.output))


class TestDateHistogramFacetGap(unittest.TestCase):
    def _gap(self, date_histogram):
        body = {"aggs": {"dropoffs_over_time": {"date_histogram": date_histogram}}}
        facets = _convert_aggregations_to_facets(body["aggs"])
        return facets["dropoffs_over_time"]["gap"]

    def test_fixed_interval_keeps_its_width(self):
        gap = self._gap({"field": "dropoff_datetime", "fixed_interval": "60d"})
        self.assertEqual("+60DAY", gap)

    def test_calendar_month_abbreviation_is_not_a_minute(self):
        gap = self._gap({"field": "dropoff_datetime", "calendar_interval": "1M"})
        self.assertEqual("+1MONTH", gap)


class TestDateHistogramFacetBounds(unittest.TestCase):
    def _facet(self, date_histogram, range_clause):
        body = {
            "query": range_clause,
            "aggs": {"dropoffs_over_time": {"date_histogram": date_histogram}},
        }
        return translate_to_solr_json_dsl(body)["facet"]["dropoffs_over_time"]

    def _range(self, **bounds):
        return {"range": {"dropoff_datetime": bounds}}

    def test_bounds_come_from_the_query_range_on_the_same_field(self):
        facet = self._facet(
            {"field": "dropoff_datetime", "calendar_interval": "month"},
            self._range(gte="2015-01-01 00:00:00", lt="2016-01-01 00:00:00", format="yyyy-MM-dd HH:mm:ss"))
        self.assertEqual("2015-01-01T00:00:00Z", facet["start"])
        self.assertEqual("2016-01-01T00:00:00Z", facet["end"])

    def test_bounds_are_found_inside_bool_filter(self):
        clause = {"bool": {"filter": [self._range(gte="2015-01-01", lte="2015-01-21", format="yyyy-MM-dd")]}}
        facet = self._facet({"field": "dropoff_datetime", "calendar_interval": "day"}, clause)
        self.assertEqual("2015-01-01T00:00:00Z", facet["start"])
        self.assertEqual("2015-01-22T00:00:00Z", facet["end"])

    def test_fixed_interval_starts_where_the_engine_aligns_it(self):
        facet = self._facet(
            {"field": "dropoff_datetime", "fixed_interval": "60d"},
            self._range(gte="2015-01-01 00:00:00", lt="2016-01-01 00:00:00", format="yyyy-MM-dd HH:mm:ss"))
        self.assertEqual("2014-11-06T00:00:00Z", facet["start"])

    def test_range_on_another_field_is_not_used(self):
        clause = {"range": {"fare_amount": {"gte": 1, "lt": 5}}}
        facet = self._facet({"field": "dropoff_datetime", "calendar_interval": "month"}, clause)
        self.assertIn("date_range_start", facet["start"])

    def test_no_range_names_workload_parameters_and_says_so(self):
        with self.assertLogs("solrorbit.conversion.query", level="WARNING") as log:
            facet = self._facet({"field": "dropoff_datetime", "calendar_interval": "month"}, {"match_all": {}})
        self.assertEqual("{{ date_range_start | default('REPLACE_WITH_START') }}", facet["start"])
        self.assertEqual("{{ date_range_end | default('REPLACE_WITH_END') }}", facet["end"])
        self.assertTrue(any("dropoffs_over_time" in msg for msg in log.output))

    def test_date_math_bounds_are_not_taken_as_dates(self):
        facet = self._facet({"field": "dropoff_datetime", "calendar_interval": "month"},
                            self._range(gte="now-30d", lt="now"))
        self.assertIn("date_range_start", facet["start"])


class TestDateHistogramTimeZoneAndStats(unittest.TestCase):
    QUERY = {"range": {"dropoff_datetime": {"gte": "2015-01-01 00:00:00", "lt": "2016-01-01 00:00:00",
                                            "format": "yyyy-MM-dd HH:mm:ss"}}}

    def _convert(self, date_histogram, sub_aggs=None):
        agg = {"date_histogram": dict({"field": "dropoff_datetime"}, **date_histogram)}
        if sub_aggs:
            agg["aggs"] = sub_aggs
        return translate_to_solr_json_dsl({"query": self.QUERY, "aggs": {"over_time": agg}})

    def test_calendar_interval_in_a_zone_rounds_in_that_zone(self):
        result = self._convert({"calendar_interval": "month", "time_zone": "America/New_York"})
        facet = result["facet"]["over_time"]
        self.assertEqual({"TZ": "America/New_York"}, result["params"])
        self.assertEqual("2015-01-01T00:00:00Z/MONTH", facet["start"])
        self.assertEqual("2016-01-01T00:00:00Z/MONTH+1MONTH", facet["end"])

    def test_fixed_interval_in_a_zone_follows_the_offset_change(self):
        facet = self._convert({"fixed_interval": "60d", "time_zone": "America/New_York"})["facet"]["over_time"]
        edges = [(r["from"], r["to"]) for r in facet["ranges"]]
        self.assertEqual(8, len(edges))
        self.assertEqual(("2014-11-06T05:00:00Z", "2015-01-05T05:00:00Z"), edges[0])
        # 2015-05-05 is after the clocks change: local midnight is 04:00Z, not 05:00Z
        self.assertEqual("2015-05-05T04:00:00Z", edges[2][1])
        self.assertEqual("2015-12-31T05:00:00Z", edges[7][0])

    def test_no_time_zone_adds_no_params(self):
        self.assertNotIn("params", self._convert({"calendar_interval": "month"}))

    def test_stats_becomes_four_function_facets(self):
        facet = self._convert({"fixed_interval": "60d"}, {"total_amount": {"stats": {"field": "total_amount"}}}
                              )["facet"]["over_time"]["facet"]
        self.assertEqual({"total_amount_min": "min(total_amount)", "total_amount_max": "max(total_amount)",
                          "total_amount_sum": "sum(total_amount)", "total_amount_avg": "avg(total_amount)"}, facet)


class TestDateHistogramReviewCases(unittest.TestCase):
    """Edges of the bounds / time_zone / stats conversion that a review reproduced."""

    def _range(self, lo, hi, op="lt"):
        return {"range": {"dropoff_datetime": {"gte": lo, op: hi}}}

    def _convert(self, query, aggs):
        return translate_to_solr_json_dsl({"query": query, "aggs": aggs})

    def _hist(self, **conf):
        return {"date_histogram": dict({"field": "dropoff_datetime"}, **conf)}

    def test_two_time_zones_in_one_request_are_refused(self):
        aggs = {"ny": self._hist(calendar_interval="month", time_zone="America/New_York"),
                "paris": self._hist(calendar_interval="month", time_zone="Europe/Paris")}
        with self.assertRaises(ValueError):
            self._convert(self._range("2015-01-01T00:00:00Z", "2016-01-01T00:00:00Z"), aggs)

    def test_a_zoned_and_an_unzoned_histogram_in_one_request_are_refused(self):
        aggs = {"utc": self._hist(calendar_interval="month"),
                "ny": self._hist(calendar_interval="month", time_zone="America/New_York")}
        with self.assertRaises(ValueError):
            self._convert(self._range("2015-01-01T00:00:00Z", "2016-01-01T00:00:00Z"), aggs)

    def test_inclusive_upper_bound_on_a_bucket_edge_gets_the_bucket_that_starts_there(self):
        facet = self._convert(self._range("2015-01-01T00:00:00Z", "2015-01-02T00:00:00Z", "lte"),
                              {"d": self._hist(fixed_interval="1d")})["facet"]["d"]
        self.assertEqual("2015-01-02T00:00:00Z+1DAY", facet["end"])

    def test_exclusive_upper_bound_keeps_its_end(self):
        facet = self._convert(self._range("2015-01-01T00:00:00Z", "2015-01-02T00:00:00Z"),
                              {"d": self._hist(fixed_interval="1d")})["facet"]["d"]
        self.assertEqual("2015-01-02T00:00:00Z", facet["end"])

    def test_inclusive_end_on_an_edge_opens_one_more_zoned_range(self):
        ranges = self._convert(self._range("2015-01-01T00:00:00Z", "2015-01-05T05:00:00Z", "lte"),
                               {"d": self._hist(fixed_interval="60d", time_zone="America/New_York")})["facet"]["d"]["ranges"]
        self.assertEqual("2015-01-05T05:00:00Z", ranges[-1]["from"])

    def test_millisecond_fixed_intervals_align_in_integer_milliseconds(self):
        facet = lambda interval: self._convert(self._range("2015-01-01T00:00:00Z", "2015-01-02T00:00:00Z"),
                                               {"d": self._hist(fixed_interval=interval)})["facet"]["d"]["start"]
        self.assertEqual("2015-01-01T00:00:00Z", facet("1ms"))
        self.assertEqual("2014-12-31T23:51:14.048Z", facet("2699999ms"))

    def test_stats_does_not_overwrite_a_sibling_aggregation(self):
        for aggs in ({"fare": {"stats": {"field": "fare_amount"}}, "fare_avg": {"avg": {"field": "tip_amount"}}},
                     {"fare_avg": {"avg": {"field": "tip_amount"}}, "fare": {"stats": {"field": "fare_amount"}}}):
            with self.assertRaises(ValueError):
                self._convert({"match_all": {}}, aggs)

    def test_calendar_intervals_start_on_their_unit_in_utc(self):
        start = lambda lo, interval: self._convert(self._range(lo, "2016-06-01T00:00:00Z"),
                                                   {"d": self._hist(calendar_interval=interval)})["facet"]["d"]["start"]
        self.assertEqual("2015-01-01T00:00:00Z", start("2015-01-15T12:00:00Z", "month"))
        self.assertEqual("2015-01-12T00:00:00Z", start("2015-01-15T12:00:00Z", "week"))     # a Monday
        self.assertEqual("2015-01-01T00:00:00Z", start("2015-02-10T00:00:00Z", "quarter"))
        self.assertEqual("2015-01-01T00:00:00Z", start("2015-05-17T08:30:00Z", "year"))
        self.assertEqual("2015-01-01T00:00:00Z", start("2015-01-01T00:00:00Z", "month"))   # already on the edge

    def test_fractional_second_bounds_are_accepted(self):
        facet = self._convert(self._range("2015-01-01T00:00:00.000Z", "2016-01-01T00:00:00.000Z"),
                              {"d": self._hist(calendar_interval="month")})["facet"]["d"]
        self.assertEqual("2015-01-01T00:00:00Z", facet["start"])
        self.assertNotIn("REPLACE", facet["end"])
        ranges = self._convert(self._range("2015-01-01T00:00:00.500Z", "2016-01-01T00:00:00.000Z"),
                               {"d": self._hist(fixed_interval="60d", time_zone="America/New_York")})["facet"]["d"]["ranges"]
        self.assertEqual("2014-11-06T05:00:00Z", ranges[0]["from"])


class TestHistogramBounds(unittest.TestCase):
    def _facet(self, query, interval=1, field="trip_distance"):
        body = {"query": query, "aggs": {"h": {"histogram": {"field": field, "interval": interval}}}}
        return translate_to_solr_json_dsl(body)["facet"]["h"]

    def _range(self, low, high, operator="lt", field="trip_distance"):
        return {"bool": {"filter": {"range": {field: {"gte": low, operator: high}}}}}

    def test_bounds_come_from_the_query_range_on_the_same_field(self):
        facet = self._facet(self._range(0, 50))
        self.assertEqual((0, 50, 1), (facet["start"], facet["end"], facet["gap"]))

    def test_start_is_a_multiple_of_the_interval(self):
        self.assertEqual(5, self._facet(self._range(7, 40), 5)["start"])
        self.assertEqual(0, self._facet(self._range(0.5, 12.3), 1)["start"])
        self.assertEqual(5.0, self._facet(self._range(6, 30), 2.5)["start"])

    def test_inclusive_upper_bound_gets_the_bucket_that_starts_there(self):
        self.assertEqual(51, self._facet(self._range(0, 50, "lte"))["end"])
        self.assertEqual(50, self._facet(self._range(0, 50))["end"])

    def test_no_range_leaves_a_placeholder_and_says_so(self):
        with self.assertLogs("solrorbit.conversion.query", level="WARNING") as log:
            facet = self._facet({"match_all": {}}, 100, "size")
        self.assertEqual(("REPLACE_WITH_START", "REPLACE_WITH_END"), (facet["start"], facet["end"]))
        self.assertTrue(any("'h'" in msg for msg in log.output))

    def test_a_range_on_another_field_is_not_used(self):
        facet = self._facet(self._range(0, 50, field="fare_amount"))
        self.assertEqual("REPLACE_WITH_START", facet["start"])

    def test_negative_low_bounds_round_down_to_a_multiple(self):
        self.assertEqual(-10, self._facet(self._range(-7, 40), 5)["start"])
        self.assertEqual(-500, self._facet(self._range(-321, 1000, "lte"), 250)["start"])

    def test_the_range_may_be_at_the_top_of_the_query_or_in_bool_must(self):
        top = {"range": {"trip_distance": {"gte": 3, "lt": 20}}}
        must = {"bool": {"must": [{"match_all": {}}, {"range": {"trip_distance": {"gte": 3, "lt": 20}}}]}}
        for query in (top, must):
            facet = self._facet(query, 2)
            self.assertEqual((2, 20), (facet["start"], facet["end"]))

    def test_date_bounds_are_still_found_after_the_refactor(self):
        body = {"query": {"range": {"dropoff_datetime": {"gte": "2015-01-01T00:00:00Z", "lt": "2016-01-01T00:00:00Z"}}},
                "aggs": {"d": {"date_histogram": {"field": "dropoff_datetime", "calendar_interval": "month"}}}}
        facet = translate_to_solr_json_dsl(body)["facet"]["d"]
        self.assertEqual(("2015-01-01T00:00:00Z", "2016-01-01T00:00:00Z"), (facet["start"], facet["end"]))


class TestTermsTransformBecomesAStreamingExpression(unittest.TestCase):
    """A terms pivot becomes: delete the target collection, create it, run `update(select(rollup(search)))`."""

    def _convert(self):
        src, dst = temp_dir(), temp_dir()
        with open(os.path.join(src, "events.json"), "w") as f:
            json.dump({"mappings": {"properties": {"bytes": {"type": "integer"}, "useragent": {"properties": {
                "name": {"type": "keyword"}}}}}}, f)
        transform = {"transform": {
            "source_index": "events", "target_index": "by-browser", "continuous": False,
            "groups": [{"terms": {"source_field": "useragent.name", "target_field": "browser"}}],
            "aggregations": {"count": {"value_count": {"field": "useragent.name"}}, "bytes_avg": {"avg": {"field": "bytes"}}}}}
        with open(os.path.join(src, "workload.json"), "w") as f:
            json.dump({
                "indices": [{"name": "events", "body": "events.json"}],
                "test_procedures": [{"name": "transform", "schedule": [
                    {"name": "delete-t", "operation": {"operation-type": "delete-transform", "transform-id": "by-browser"}},
                    {"name": "create-t", "operation": {"operation-type": "create-transform", "transform-id": "by-browser", "body": transform}},
                    {"name": "start-t", "operation": {"operation-type": "start-transform", "transform-id": "by-browser"}},
                    {"name": "wait-t", "operation": {"operation-type": "wait-for-transform", "transform-id": "by-browser"}}]}],
            }, f)
        convert_opensearch_workload(src, dst)
        with open(os.path.join(dst, "workload.json")) as f:
            procedure = json.load(f)["test_procedures"][0]
        return {task["name"]: task["operation"] for task in procedure["schedule"]}

    def test_the_four_transform_steps_become_three_tasks(self):
        tasks = self._convert()
        self.assertEqual(["delete-collection", "create-collection", "streaming-expression"],
                         [op["operation-type"] for op in tasks.values()])

    def test_the_metric_columns_are_selected_by_unquoted_names(self):
        # Measured on Solr 10.1.0: select(rollup(...), "count(f)" as c) returns tuples without `c`, with no error.
        expression = self._convert()["start-t"]["expression"]
        self.assertIn("count(useragent_name) as count_l", expression)
        self.assertIn("avg(bytes) as bytes_avg_d", expression)
        self.assertNotIn('"count(', expression)
        self.assertNotIn('"avg(', expression)


class TestDateHistogramTransform(unittest.TestCase):
    """A `date_histogram` pivot becomes a rollup over the start of each interval, written in epoch milliseconds as OpenSearch does."""

    def _convert(self, groups, aggregations=None):
        """Returns (the tasks of the procedure by name, the conversion issues)."""
        src, dst = temp_dir(), temp_dir()
        with open(os.path.join(src, "events.json"), "w") as f:
            json.dump({"mappings": {"properties": {"@timestamp": {"type": "date"}, "bytes": {"type": "integer"},
                                                   "agent": {"type": "keyword"}}}}, f)
        transform = {"transform": {
            "source_index": "events", "target_index": "by-minute", "continuous": False, "groups": groups,
            "aggregations": aggregations or {"count": {"value_count": {"field": "@timestamp"}},
                                             "bytes_avg": {"avg": {"field": "bytes"}}}}}
        with open(os.path.join(src, "workload.json"), "w") as f:
            json.dump({
                "indices": [{"name": "events", "body": "events.json"}],
                "test_procedures": [{"name": "transform", "schedule": [
                    {"name": "create-t", "operation": {"operation-type": "create-transform", "transform-id": "t", "body": transform}},
                    {"name": "start-t", "operation": {"operation-type": "start-transform", "transform-id": "t"}}]},
                    {"name": "other", "schedule": [{"operation": {"operation-type": "create-collection", "collection": "events"}}]}],
            }, f)
        result = convert_opensearch_workload(src, dst)
        with open(os.path.join(dst, "workload.json")) as f:
            procedures = {p["name"]: p for p in json.load(f)["test_procedures"]}
        tasks = {task["name"]: task["operation"] for task in procedures.get("transform", {}).get("schedule", [])}
        return tasks, result["issues"]

    @staticmethod
    def _minute(interval="1m"):
        return [{"date_histogram": {"source_field": "@timestamp", "target_field": "date", "fixed_interval": interval}}]

    def test_a_minute_becomes_the_start_of_the_minute_in_epoch_milliseconds(self):
        expression = self._convert(self._minute())[0]["start-t"]["expression"]
        self.assertIn("mult(floor(div(epoch(@timestamp),60000)),60000) as date", expression)
        self.assertIn('over="date"', expression)
        self.assertIn("date as date_l", expression)
        self.assertIn("count(@timestamp) as count_l", expression)

    def test_a_field_that_does_not_start_like_an_identifier_is_last_in_the_export_list(self):
        # Measured on Solr 10.1.0: fl="@timestamp,bytes" is read as one field name; fl="bytes,@timestamp" is read as two.
        expression = self._convert(self._minute())[0]["start-t"]["expression"]
        self.assertIn('fl="bytes,@timestamp"', expression)
        self.assertIn('sort="@timestamp asc"', expression)

    def test_other_fixed_intervals_are_written_in_milliseconds(self):
        self.assertIn(",30000)", self._convert(self._minute("30s"))[0]["start-t"]["expression"])
        self.assertIn(",3600000)", self._convert(self._minute("1h"))[0]["start-t"]["expression"])

    def test_terms_and_a_minute_sort_by_the_terms_first(self):
        groups = [{"terms": {"source_field": "agent", "target_field": "browser"}}] + self._minute()
        expression = self._convert(groups)[0]["start-t"]["expression"]
        self.assertIn('sort="agent asc,@timestamp asc"', expression)
        self.assertIn('over="agent,date"', expression)

    @staticmethod
    def _calendar(interval, **more):
        return [{"date_histogram": dict({"source_field": "@timestamp", "target_field": "date", "calendar_interval": interval}, **more)}]

    def _bucket(self, interval):
        return self._convert(self._calendar(interval))[0]["start-t"]["expression"]

    def test_a_calendar_month_is_the_first_day_of_its_month(self):
        # Measured against OpenSearch 3.10.0 transforms on 2524 documents: 39 of 39 buckets equal. `dateTime` is Solr's name; `date` is dropped.
        for spelling in ("month", "1M"):
            self.assertIn('epoch(dateTime(concat(year(@timestamp),month(@timestamp),delim="-"),"yyyy-M")) as date', self._bucket(spelling))

    def test_a_calendar_quarter_is_the_first_month_of_its_quarter(self):
        for spelling in ("quarter", "1q"):
            self.assertIn("concat(year(@timestamp),sub(mult(quarter(@timestamp),3),2),delim=\"-\")", self._bucket(spelling))

    def test_a_calendar_year_is_the_first_of_january(self):
        for spelling in ("year", "1y"):
            self.assertIn('epoch(dateTime(year(@timestamp),"yyyy")) as date', self._bucket(spelling))

    def test_a_calendar_week_starts_on_monday_and_stays_positive_before_1970(self):
        for spelling in ("week", "1w"):
            expression = self._bucket(spelling)
            self.assertIn("mod(add(mod(add(floor(div(epoch(@timestamp),86400000)),3),7),7),7)", expression)
            self.assertIn(",86400000) as date", expression)

    def test_a_calendar_unit_up_to_a_day_is_the_fixed_interval_of_the_same_length(self):
        self.assertIn("mult(floor(div(epoch(@timestamp),3600000)),3600000) as date", self._bucket("hour"))
        self.assertIn("mult(floor(div(epoch(@timestamp),86400000)),86400000) as date", self._bucket("1d"))

    def test_a_bucket_that_the_translation_cannot_write_is_left_out_with_its_reason(self):
        for groups, reason in ((self._calendar("2d"), "calendar_interval '2d'"),
                               (self._calendar("month", timezone="America/New_York"), "timezone"),
                               (self._calendar("month", format="yyyy-MM"), "format"),
                               ([{"date_histogram": {"source_field": "@timestamp", "target_field": "date",
                                      "fixed_interval": "1d", "calendar_interval": "1d"}}], "both")):
            tasks, issues = self._convert(groups)
            self.assertEqual({}, tasks, groups)
            self.assertTrue(any(reason in issue for issue in issues), (reason, issues))

    def test_an_explicit_utc_timezone_is_the_default_and_is_accepted(self):
        self.assertIn("epoch(dateTime(year(@timestamp)", self._convert(self._calendar("year", timezone="UTC"))[0]["start-t"]["expression"])

    def test_two_fields_an_export_list_cannot_hold_together_are_left_out(self):
        groups = self._minute()
        aggregations = {"n": {"value_count": {"field": "@other"}}}
        tasks, issues = self._convert(groups, aggregations)
        self.assertEqual({}, tasks)
        self.assertTrue(any("export field list" in issue for issue in issues), issues)


class TestExecutionHintOnSignificantTerms(unittest.TestCase):
    def test_the_hint_becomes_the_facet_method_and_an_unknown_one_is_refused(self):
        facets = _convert_aggregations_to_facets({"c": {"significant_terms": {"field": "station.country", "execution_hint": "map"}}})
        self.assertEqual("dvhash", facets["c"]["method"])
        facets = _convert_aggregations_to_facets({"c": {"significant_terms": {"field": "station.country", "execution_hint": "global_ordinals"}}})
        self.assertEqual("dv", facets["c"]["method"])
        with self.assertRaises(ValueError):
            _convert_aggregations_to_facets({"c": {"significant_terms": {"field": "station.country", "execution_hint": "bogus"}}})


class TestRangeInTheFromToForm(unittest.TestCase):
    """`{"range": {"EventDate": {"from": ..., "to": ..., "include_lower": true, "include_upper": true}}}`: the bounds were not read and matched everything."""

    def _q(self, bounds):
        return translate_to_solr_json_dsl({"size": 0, "query": {"range": {"EventDate": bounds}}}, strict=True)["query"]

    def test_from_to_and_their_inclusion_become_the_bounds(self):
        self.assertEqual(self._q({"from": 5, "to": 9, "include_lower": True, "include_upper": True}), self._q({"gte": 5, "lte": 9}))
        self.assertEqual(self._q({"from": 5, "to": 9, "include_lower": False, "include_upper": False}), self._q({"gt": 5, "lt": 9}))
        self.assertEqual(self._q({"from": 5, "to": None}), self._q({"gte": 5}))
        self.assertIn("5", self._q({"from": 5, "to": 9}))
        self.assertNotIn("* TO *", self._q({"from": 5, "to": 9}))

    def test_a_range_key_that_is_not_carried_is_refused(self):
        for bounds in ({"gte": 1, "time_zone": "+01:00"}, {"from": 1, "gte": 2}, {"gte": 1, "boost": 2.0}):
            with self.assertRaises(UntranslatableError, msg=bounds):
                self._q(bounds)
