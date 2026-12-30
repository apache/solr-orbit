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

"""Unit tests of the converter: operations."""

import base64
import json
import jinja2
import os
import tempfile
import unittest

from solrorbit.conversion import query as query_module
from solrorbit.conversion import configset as configset_module
from solrorbit.conversion import operations as operations_module
from solrorbit.conversion import paging as paging_module
from solrorbit.conversion import state as state_module
from solrorbit.conversion import workload_converter
from solrorbit.conversion.schema import generate_schema_xml
from unittest import mock
from solrorbit.conversion.operations import (
    convert_operation,
)
# the fixtures of this module, which pytest and unittest find by name
from .support import setUpModule, tearDownModule  # noqa: F401


class TestCatchAllField(unittest.TestCase):
    def test_one_default_field_of_the_index_is_the_default_field(self):
        self.assertEqual("message", operations_module.index_search_field('{"index.query.default_field": ["message"]}'))

    def test_several_default_fields_leave_the_catch_all(self):
        self.assertIsNone(operations_module.index_search_field('{"index.query.default_field": ["a", "b"]}'))

    def _convert_schema(self, operations):
        with tempfile.TemporaryDirectory() as out:
            os.makedirs(os.path.join(out, "configsets", "c"))
            os.makedirs(os.path.join(out, "operations"))
            schema = os.path.join(out, "configsets", "c", "schema.xml")
            with open(schema, "w", encoding="utf-8") as f:
                f.write(generate_schema_xml({}))
            with open(os.path.join(out, "operations", "default.json"), "w", encoding="utf-8") as f:
                f.write(operations)
            configset_module.drop_unused_catch_all_field(out)
            with open(schema, encoding="utf-8") as f:
                return f.read()

    def test_the_catch_all_goes_when_nothing_searches_it(self):
        self.assertNotIn("_text_", self._convert_schema('{"query": "{!knn_text_to_vector f=v}text"}'))

    def test_the_catch_all_stays_when_a_query_searches_it(self):
        self.assertIn('dest="_text_"', self._convert_schema('{"params": {"df": "_text_"}}'))


class TestSearchAfter(unittest.TestCase):
    """search_after becomes a cursorMark built from the values, on a sort ending with the uniqueKey."""

    def setUp(self):
        from solrorbit.conversion import workload_converter as wc
        self.wc = wc
        state_module.solr_field_types.clear()
        state_module.excluded_operations.clear()
        state_module.conversion_setup.update(collection="c")
        for field, kind in (("geonameid", "plong"), ("population", "plong"), ("name", "string"), ("n", "pint"), ("ts", "pdate")):
            state_module.solr_field_types[("c", field)] = kind

    def _op(self, body):
        op = {"name": "after", "operation-type": "search", "body": body}
        issues = []
        convert_operation(op, issues, [], "", "")
        return op, issues

    def test_ascending_and_descending_marks(self):
        op, _ = self._op({"track_total_hits": False, "query": {"match_all": {}}, "sort": [{"geonameid": "asc"}], "search_after": [5000000]})
        self.assertEqual({"query": "*:*", "sort": "geonameid asc,id asc", "params": {"minExactCount": 1, "cursorMark": "AoJwtIkTIX4="}}, op["body"])
        op, _ = self._op({"query": {"match_all": {}}, "sort": [{"geonameid": "desc"}], "search_after": [5000000]})
        self.assertEqual({"query": "*:*", "sort": "geonameid desc,id desc", "params": {"cursorMark": "AoJwtIkTIA=="}}, op["body"])

    def test_a_float_sort_value_is_a_javabin_float(self):
        # 0x83: a list of three; 8: FLOAT, then the four bytes of 5.0; 0x62: the long 2; 0x21 0x7e: the string "~"
        self.assertEqual(base64.b64encode(bytes([2, 0x83, 8, 0x40, 0xA0, 0, 0, 0x62, 0x21, 0x7E])).decode(), paging_module._cursor_mark([5.0, 2, "~"]))

    def test_a_pfloat_and_a_pdate_sort_make_a_cursor(self):
        state_module.solr_field_types[("c", "PRCP")] = "pfloat"
        state_module.solr_field_types[("c", "date")] = "pdate"
        op, _ = self._op({"query": {"match_all": {}}, "sort": [{"PRCP": "desc"}, {"date": "asc"}], "search_after": [5, 2]})
        self.assertEqual("PRCP desc,date asc,id asc", op["body"]["sort"])
        self.assertEqual(paging_module._cursor_mark([5.0, 2, "~"]), op["body"]["params"]["cursorMark"])

    def test_next_to_a_hybrid_query_a_search_after_is_a_filter(self):
        state_module.solr_field_types[("c", "PRCP")] = "pfloat"
        state_module.solr_field_types[("c", "date")] = "pdate"
        op, _ = self._op({"size": 100, "query": {"hybrid": {"queries": [{"term": {"n": "x"}}]}},
                          "sort": [{"PRCP": "desc"}, {"date": "asc"}], "search_after": [5, 2],
                          "search_pipeline": {"phase_results_processors": [{"score-ranker-processor": {"combination": {"technique": "rrf"}}}]}})
        self.assertEqual(['(PRCP:[* TO 5.0} OR (PRCP:5.0 AND date:{"1970-01-01T00:00:00.002Z" TO *]))'], op["body"]["filter"])
        self.assertEqual("PRCP desc, date asc", op["body"]["sort"])
        self.assertNotIn("cursorMark", json.dumps(op))

    def test_a_search_after_on_the_score_is_left_out(self):
        state_module.solr_field_types[("c", "PRCP")] = "pfloat"
        for body in ({"query": {"match_all": {}}, "sort": [{"_score": {"order": "asc"}}], "search_after": [5]},
                     {"query": {"match_all": {}}, "sort": [{"PRCP": "desc"}], "search_after": [-1]}):
            op, _ = self._op(body)
            self.assertNotIn("cursorMark", json.dumps(op), body)

    def test_the_encoding_of_small_and_large_values(self):
        self.assertEqual("AoJgIX4=", paging_module._cursor_mark([0, "~"]))
        self.assertEqual("AoJwpOgDIX4=", paging_module._cursor_mark([1000000, "~"]))

    def test_what_was_not_measured_leaves_the_operation_out_with_the_reason(self):
        for body in ({"query": {"match_all": {}}, "sort": [{"name": "asc"}], "search_after": ["x"]},
                     {"query": {"match_all": {}}, "sort": [{"n": "asc"}], "search_after": [1]},
                     {"query": {"match_all": {}}, "sort": [{"population": "asc"}], "search_after": [-1]},
                     {"query": {"match_all": {}}, "sort": [{"population": "asc"}], "search_after": [1, 2]}):
            state_module.excluded_operations.clear()
            op = {"name": "after", "operation-type": "search", "body": body}
            skipped = []
            kept = convert_operation(op, [], skipped, "", "")
            self.assertFalse(kept, body)
            self.assertIn("search_after", state_module.excluded_operations["after"], body)
            self.assertEqual(1, len(skipped), body)

    def test_a_bare_sort_field_gets_its_direction(self):
        op, _ = self._op({"query": {"match_all": {}}, "sort": ["geonameid"], "search_after": [5]})
        self.assertEqual("geonameid asc,id asc", op["body"]["sort"])
        op, _ = self._op({"query": {"match_all": {}}, "sort": [{"geonameid": {"order": "DESC"}}], "search_after": [5]})
        self.assertEqual("geonameid desc,id desc", op["body"]["sort"])

    def test_the_type_of_a_field_is_the_one_of_the_operations_own_collection(self):
        state_module.solr_field_types[("other", "geonameid")] = "pint"
        op = {"name": "after", "operation-type": "search", "index": "other",
              "body": {"query": {"match_all": {}}, "sort": [{"geonameid": "asc"}], "search_after": [5]}}
        skipped = []
        self.assertFalse(convert_operation(op, [], skipped, "", ""))
        self.assertEqual(1, len(skipped))

    def test_a_sort_that_sets_missing_or_mode_is_not_turned_into_a_cursor(self):
        for spec in ({"order": "asc", "missing": "_first"}, {"order": "desc", "mode": "max"}):
            state_module.excluded_operations.clear()
            op = {"name": "after", "operation-type": "search",
                  "body": {"query": {"match_all": {}}, "sort": [{"population": spec}], "search_after": [1]}}
            skipped = []
            self.assertFalse(convert_operation(op, [], skipped, "", ""), spec)
            self.assertEqual(1, len(skipped), spec)

    def test_a_paged_operation_with_a_search_after_is_left_out(self):
        op = {"name": "paged-after", "operation-type": "paginated-search",
              "body": {"query": {"match_all": {}}, "sort": [{"geonameid": "asc"}], "search_after": [5]}}
        skipped = []
        self.assertFalse(convert_operation(op, [], skipped, "", ""))
        self.assertIn("search_after", state_module.excluded_operations["paged-after"])

    def test_a_date_sort_carries_the_instant_in_milliseconds(self):
        op, _ = self._op({"query": {"match_all": {}}, "sort": [{"ts": "asc"}], "search_after": ["2023-01-01T23:59:58.000Z"]})
        self.assertEqual("ts asc,id asc", op["body"]["sort"])
        self.assertEqual(paging_module._cursor_mark([1672617598000, "~"]), op["body"]["params"]["cursorMark"])
        op, _ = self._op({"query": {"match_all": {}}, "sort": [{"ts": "desc"}], "search_after": [1672617598000]})
        self.assertEqual(paging_module._cursor_mark([1672617598000, ""]), op["body"]["params"]["cursorMark"])

    def test_an_operation_whose_collection_is_a_template_uses_the_workloads_collection(self):
        op = {"name": "after", "operation-type": "search", "index": "__J_3__",
              "body": {"query": {"match_all": {}}, "sort": [{"ts": "desc"}], "search_after": ["2023-01-01T23:59:58.000Z"]}}
        self.assertTrue(convert_operation(op, [], [], "", ""))
        self.assertIn("cursorMark", op["body"]["params"])

    def test_milliseconds_and_the_fraction_of_a_second_of_an_instant(self):
        self.assertEqual(1672531200123, paging_module._cursor_value("pdate", "2023-01-01T00:00:00.123Z"))
        self.assertEqual(1672531200100, paging_module._cursor_value("pdate", "2023-01-01T00:00:00.1Z"))
        self.assertEqual(1672531200000, paging_module._cursor_value("pdate", "2023-01-01T00:00:00Z"))

    def test_a_date_that_cannot_be_built_leaves_the_operation_out(self):
        for value in ("2023-01-01T00:00:00", "2023-02-30T00:00:00Z", "1969-12-31T23:59:59Z", "yesterday"):
            state_module.excluded_operations.clear()
            op = {"name": "after", "operation-type": "search", "body": {"query": {"match_all": {}}, "sort": [{"ts": "asc"}], "search_after": [value]}}
            self.assertFalse(convert_operation(op, [], [], "", ""), value)
            self.assertIn("search_after", state_module.excluded_operations["after"], value)

    def test_a_list_of_collections_takes_the_field_types_of_its_first_known_collection(self):
        state_module.solr_field_types[("c2", "ts")] = "pdate"
        state_module.conversion_setup.update(collection=None)  # as for a workload with several collections
        op = {"name": "after", "operation-type": "search", "collection": "c,c2",
              "body": {"query": {"match_all": {}}, "sort": [{"ts": "desc"}], "search_after": ["2023-01-01T23:59:58.000Z"]}}
        self.assertTrue(convert_operation(op, [], [], "", ""))
        self.assertIn("cursorMark", op["body"]["params"])

    def test_a_date_with_no_time_is_midnight_utc(self):
        """OpenSearch reads `1998-06-10` in `strict_date_optional_time` as that day at 00:00 UTC (http_logs' mark)."""
        self.assertEqual(897436800000, paging_module._cursor_value("pdate", "1998-06-10"))
        op, _ = self._op({"query": {"match_all": {}}, "sort": [{"ts": "desc"}], "search_after": ["1998-06-10"]})
        self.assertEqual(paging_module._cursor_mark([897436800000, ""]), op["body"]["params"]["cursorMark"])

    def test_a_date_with_no_time_that_does_not_exist_or_has_no_zone_after_a_time_is_not_built(self):
        self.assertIsNone(paging_module._cursor_value("pdate", "1998-02-30"))
        self.assertIsNone(paging_module._cursor_value("pdate", "1998-06-10T12:00:00"))


class TestAParameterOfAPivotInAProcedureFile(unittest.TestCase):
    def test_the_page_size_parameter_reaches_the_task_that_starts_the_transform(self):
        # the create and the start of a transform are read apart, each with the tokens of its own text
        state_module.registered_transforms.clear()
        text = """{"name": "t", "schedule": [
          {"name": "create-t", "operation": {
            "operation-type": "create-transform",
            "transform-id": "t",
            "body": {
              "source": {"index": "events"},
              "dest": {"index": "out"},
              "pivot": {
                "group_by": {"v": {"terms": {"field": "verb"}}},
                "aggregations": {"n": {"value_count": {"field": "verb"}}}
              },
              "settings": {
                "max_page_search_size": {{max_page_search_size | default(500)}}
              }
            }
          }},
          {"name": "start-t", "operation": {"operation-type": "start-transform", "transform-id": "t"}}
        ]}"""
        converted = operations_module.convert_operations_text(text, [], [])
        self.assertIn("update(out,batchSize={{max_page_search_size | default(500)}},", converted)
        self.assertNotIn("__J_", converted)
        state_module.registered_transforms.clear()


class TestTermsOrderedByTheLastDocument(unittest.TestCase):
    """A terms aggregation whose buckets are ordered by a metric of the last document of each."""

    BODY = {"size": 0, "query": {"range": {"station.elevation": {"gt": 1000}}},
            "aggs": {"station": {"terms": {"field": "station.id", "size": 10, "order": {"last_temp.TMAX": "desc"}},
                                 "aggs": {"last_temp": {"top_metrics": {"sort": {"date": "desc"}, "metrics": {"field": "TMAX"}}}}}}}

    def _convert(self, change=None):
        body = json.loads(json.dumps(self.BODY))
        if change:
            change(body["aggs"]["station"])
        state_module.conversion_setup["collection"] = "w"
        try:
            return paging_module.top_by_last_document(body)
        finally:
            state_module.conversion_setup["collection"] = None

    def test_the_last_document_of_each_key_is_kept_and_the_keys_are_ordered_by_its_metric(self):
        from urllib.parse import unquote_plus
        path = self._convert()
        self.assertTrue(path.startswith("/solr/{{collection_name | default('w')}}/stream?expr="))
        self.assertEqual("top(n=10, unique(search({{collection_name | default('w')}}, "
                         'q="(station_elevation:{1000 TO *]) AND station_id:* AND date:*", fl="station_id,date,TMAX", '
                         'sort="station_id asc,date desc", qt="/export"), over="station_id"), sort="TMAX desc")',
                         unquote_plus(path.split("expr=")[1]))

    def test_what_was_not_checked_is_not_translated(self):
        for change in (lambda agg: agg["terms"].update(order={"last_temp.TMAX": "asc"}),
                       lambda agg: agg["terms"].update(order={"_count": "desc"}),
                       lambda agg: agg["terms"].update(min_doc_count=2),
                       lambda agg: agg["aggs"].update(high={"max": {"field": "TMAX"}}),
                       lambda agg: agg["aggs"]["last_temp"]["top_metrics"].update(size=3),
                       lambda agg: agg["aggs"]["last_temp"]["top_metrics"].update(sort={"date": "asc"})):
            self.assertIsNone(self._convert(change))


class TestBulkThroughAPipeline(unittest.TestCase):
    """A bulk that names an ingest pipeline would index as a plain bulk on Solr, which has no pipeline of that name to apply."""

    def test_the_operation_is_left_out_and_a_plain_bulk_kept(self):
        issues, skipped = [], []
        piped = {"name": "index-with-pipeline", "operation-type": "bulk", "bulk-size": 5000, "pipeline": "p"}
        plain = {"name": "index-append", "operation-type": "bulk", "bulk-size": 5000}
        self.assertFalse(operations_module.convert_operation(piped, issues, skipped, "", ""))
        self.assertTrue(operations_module.convert_operation(plain, issues, skipped, "", ""))
        self.assertEqual(["index-with-pipeline"], skipped)
        self.assertIn("ingest pipeline", state_module.excluded_operations["index-with-pipeline"])
        state_module.excluded_operations.clear()


class TestValueChanges(unittest.TestCase):
    """The operations of big5 whose original values match no document are written with values that do."""

    def setUp(self):
        self.saved = list(state_module.source_workload)
        state_module.source_workload[0] = "big5"

    def tearDown(self):
        state_module.source_workload[:] = self.saved

    def test_a_dsl_range_takes_the_measured_values(self):
        op = {"name": "range-numeric", "operation-type": "search",
              "body": {"query": {"range": {"metrics.size": {"gte": 20, "lte": 200}}}}}
        operations_module._apply_value_changes(op, [])
        self.assertEqual({"gte": 2000, "lte": 2200}, op["body"]["query"]["range"]["metrics.size"])

    def test_a_ppl_query_takes_them_where_it_is_read(self):
        query = "source = big5 | where `metrics.size` >= 20 and `metrics.size` <= 200 | head 10"
        self.assertEqual("source = big5 | where `metrics.size` >= 2000 and `metrics.size` <= 2200 | head 10",
                         operations_module._with_value_changes("ppl-range-numeric", query, []))

    def test_an_operation_read_again_is_not_reported(self):
        issues = []
        once = operations_module._with_value_changes("sort_numeric_asc_with_match", "log solarshark", issues)
        self.assertEqual("log quartzheron", operations_module._with_value_changes("sort_numeric_asc_with_match", once, issues))
        self.assertEqual([], issues)

    def test_a_value_that_is_not_there_is_reported(self):
        issues = []
        operations_module._with_value_changes("sort_numeric_asc_with_match", "nothing here", issues)
        self.assertEqual(1, len(issues))

    def test_another_workload_is_left_alone(self):
        state_module.source_workload[0] = "http_logs"
        self.assertEqual("solarshark", operations_module._with_value_changes("sort_numeric_asc_with_match", "solarshark", []))


class TestDefaultSearchTimeout(unittest.TestCase):
    SETTING = """{"operation": {"operation-type": "put-settings", "body": {"transient": {"search.default_search_timeout": "{{default_search_timeout | default(-1)}}"}}}},"""
    SCHEDULE = """{"name": "p", "schedule": [
  %s
  {"operation": {"operation-type": "create-collection", "collection": "c"}},
  {"operation": "match-all"}
]}"""

    def _render(self, **params):
        with tempfile.TemporaryDirectory() as source, tempfile.TemporaryDirectory() as out:
            for folder, text in ((source, self.SCHEDULE % self.SETTING), (out, self.SCHEDULE % "")):
                os.makedirs(os.path.join(folder, "test_procedures"))
                with open(os.path.join(folder, "test_procedures", "default.json"), "w", encoding="utf-8") as f:
                    f.write(text)
            workload_converter._apply_default_search_timeout(source, out, "c", [])
            with open(os.path.join(out, "test_procedures", "default.json"), encoding="utf-8") as f:
                return json.loads(jinja2.Template(f.read()).render(**params))["schedule"]

    def test_without_a_timeout_the_schedule_is_unchanged(self):
        for params in ({}, {"default_search_timeout": -1}):
            self.assertEqual(2, len(self._render(**params)))

    def test_a_timeout_is_set_after_the_collection_is_created(self):
        for value, millis in (("500ms", "500"), ("2s", "2000"), ("1m", "60000"), (250, "250"), ("soon", "soon")):
            task = self._render(default_search_timeout=value)[1]
            self.assertEqual("/solr/c/config/params", task["operation"]["path"])
            self.assertEqual(millis, task["operation"]["body"]["set"]["_QUERY"]["timeAllowed"])

    def test_the_setting_is_not_reported_as_left_out(self):
        op = {"operation-type": "put-settings", "body": {"transient": {"search.default_search_timeout": "-1"}}}
        skipped = []
        self.assertFalse(operations_module.convert_operation(op, [], skipped, "", ""))
        self.assertEqual([], skipped)

    def test_the_handlers_read_the_parameter_sets(self):
        with mock.patch.dict(state_module.conversion_setup, {"default_timeout": True}):
            config = configset_module._minimal_solrconfig()
        self.assertIn('name="/select" class="solr.SearchHandler" useParams="_SELECT">', config)
        self.assertIn('useParams="_QUERY">', config)


class TestTermThatNamesNoField(unittest.TestCase):
    """The ``df`` of a query_string whose index names no default field."""

    def setUp(self):
        query_module.reset_text_fields()
        query_module.default_search_field[0] = "_text_"
        self.addCleanup(query_module.reset_text_fields)

    def _df(self, text):
        body = {"query": {"query_string": {"query": text}}}
        return query_module.translate_to_solr_json_dsl(body)["params"]["df"]

    def test_words_are_searched_in_the_one_text_field(self):
        query_module.add_text_fields(["request"])
        self.assertEqual("request", self._df("request: french images GET"))

    def test_a_number_keeps_the_catch_all_field(self):
        query_module.add_text_fields(["request"])
        self.assertEqual("_text_", self._df("images 200"))

    def test_two_text_fields_keep_the_catch_all_field(self):
        query_module.add_text_fields(["request", "title"])
        self.assertEqual("_text_", self._df("french images"))
