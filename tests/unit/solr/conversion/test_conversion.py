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

"""Unit tests of the converter: conversion."""

import json
import jinja2
import os
import re
import tempfile
import unittest
from solrorbit.conversion import state as state_module
from solrorbit.conversion import workload_converter as convert_module
from solrorbit.conversion.expressions import _lucene_expression, _painless_to_expression
from solrorbit.conversion.leave_out import remove_excluded_tasks
from solrorbit.conversion.operations import (
    convert_operation,
    _convert_rest_loops_text,
    rest_loop,
)
from solrorbit.conversion.report import CONVERTED_MARKER
from solrorbit.conversion.state import excluded_operations
from solrorbit.conversion.workload_converter import (
    _convert_task,
    convert_opensearch_workload,
    detect_workload_format_from_file,
    is_already_converted,
)
from solrorbit.conversion.query import (
    UntranslatableError,
    translate_to_solr_json_dsl,
    _convert_aggregations_to_facets,
)
# the fixtures of this module, which pytest and unittest find by name
from .support import setUpModule, tearDownModule  # noqa: F401
from .support import temp_dir


class TestDetectWorkloadFormatFromFile(unittest.TestCase):
    def _make_workload(self, tmpdir, workload_dict):
        path = os.path.join(tmpdir, "workload.json")
        with open(path, "w") as f:
            json.dump(workload_dict, f)
        return tmpdir

    def test_detects_opensearch_format_by_indices_key(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            self._make_workload(tmpdir, {"indices": [{"name": "my-index"}], "challenges": []})
            self.assertTrue(detect_workload_format_from_file(tmpdir))

    def test_detects_solr_format_by_collections_key(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            self._make_workload(tmpdir, {"collections": [{"name": "my-coll"}], "challenges": []})
            self.assertFalse(detect_workload_format_from_file(tmpdir))

    def test_raises_if_no_workload_json(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            with self.assertRaises(FileNotFoundError):
                detect_workload_format_from_file(tmpdir)


class TestIsAlreadyConverted(unittest.TestCase):
    def test_returns_false_when_no_marker(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            self.assertFalse(is_already_converted(tmpdir))

    def test_returns_true_when_marker_present(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            marker = os.path.join(tmpdir, CONVERTED_MARKER)
            with open(marker, "w") as f:
                f.write("# converted")
            self.assertTrue(is_already_converted(tmpdir))


class TestConvertOpensearchWorkload(unittest.TestCase):
    """Integration tests for the main conversion function."""

    def _make_source_workload(self, tmpdir, workload_dict):
        path = os.path.join(tmpdir, "workload.json")
        with open(path, "w") as f:
            json.dump(workload_dict, f)

    def test_python_file_importing_osbenchmark_is_not_copied(self):
        # Solr Orbit loads every Python file of a workload, so one `import osbenchmark` stops the whole workload from loading
        with tempfile.TemporaryDirectory() as src, tempfile.TemporaryDirectory() as dst:
            self._make_source_workload(src, {"indices": [{"name": "my-index"}], "challenges": []})
            with open(os.path.join(src, "runners.py"), "w") as f:
                f.write("from osbenchmark import exceptions\n")
            with open(os.path.join(src, "helpers.py"), "w") as f:
                f.write("import math\n")
            result = convert_opensearch_workload(src, dst)
            self.assertFalse(os.path.exists(os.path.join(dst, "runners.py")))
            self.assertTrue(os.path.exists(os.path.join(dst, "helpers.py")))
            self.assertTrue(any("runners.py" in issue and "osbenchmark" in issue for issue in result["issues"]))

    def test_index_parameter_of_an_unparsed_operation_becomes_collection(self):
        # an operation holding a Jinja2 block cannot be parsed, so its parameter is renamed in place; nested keys stay
        with tempfile.TemporaryDirectory() as src, tempfile.TemporaryDirectory() as dst:
            self._make_source_workload(src, {"indices": [{"name": "my-index"}], "challenges": [
                {"name": "c", "schedule": [{"operation": "{{ op }}"}]}]})
            os.makedirs(os.path.join(src, "test_procedures"))
            with open(os.path.join(src, "test_procedures", "frag.json"), "w") as f:
                f.write('''{
    "operation": {
      "name": "q",
      "operation-type": "vector-search",
      {% if x is defined %}"ef_search": {{ x }}, {% endif %}
      "index": "{{ target_index_name | default('t') }}",
      "body": {"settings": {"index": {"k": 1}}}
    }
}''')
            convert_opensearch_workload(src, dst)
            with open(os.path.join(dst, "test_procedures", "frag.json")) as f:
                out = f.read()
            self.assertIn('"collection": "{{ target_index_name', out)
            self.assertNotIn('\n      "index":', out)
            self.assertIn('"index": {"k": 1}', out)

    def test_task_with_a_named_scheduler_has_its_index_renamed(self):
        # a task whose `schedule` is a scheduler name ("shape") is a task, not a procedure
        with tempfile.TemporaryDirectory() as src, tempfile.TemporaryDirectory() as dst:
            self._make_source_workload(src, {"indices": [{"name": "my-index"}], "challenges": []})
            os.makedirs(os.path.join(src, "test_procedures"))
            with open(os.path.join(src, "test_procedures", "frag.json"), "w") as f:
                f.write('''{
    "operation": {
      "name": "q",
      "operation-type": "vector-search",
      "index": "my-index",
      "k": 5
    },
    "clients": 1,
    "schedule": "shape"
}''')
            convert_opensearch_workload(src, dst)
            with open(os.path.join(dst, "test_procedures", "frag.json")) as f:
                out = f.read()
            self.assertIn('"collection": "{{ collection_name | default(\'my-index\') }}"', out)
            self.assertNotIn('"index"', out)

    def test_renames_indices_to_collections(self):
        with tempfile.TemporaryDirectory() as src, tempfile.TemporaryDirectory() as dst:
            self._make_source_workload(src, {
                "indices": [{"name": "my-index"}],
                "challenges": [],
            })
            result = convert_opensearch_workload(src, dst)
            self.assertEqual(["the steps that delete, create and fill the collection take the workload parameter collection_name (default 'my-index')"],
                             result["issues"])

            with open(os.path.join(dst, "workload.json")) as f:
                out = json.load(f)
            self.assertIn("collections", out)
            self.assertNotIn("indices", out)
            self.assertEqual("{{ collection_name | default('my-index') }}", out["collections"][0]["name"])

    def test_renames_operation_types(self):
        with tempfile.TemporaryDirectory() as src, tempfile.TemporaryDirectory() as dst:
            self._make_source_workload(src, {
                "indices": [],
                "challenges": [
                    {
                        "name": "default",
                        "schedule": [
                            {
                                "operation": {
                                    "name": "index-docs",
                                    "operation-type": "bulk",
                                },
                            },
                            {
                                "operation": {
                                    "name": "run-search",
                                    "operation-type": "search",
                                },
                            },
                        ],
                    }
                ],
            })
            convert_opensearch_workload(src, dst)
            with open(os.path.join(dst, "workload.json")) as f:
                out = json.load(f)
            schedule = out["challenges"][0]["schedule"]
            self.assertEqual("bulk-index", schedule[0]["operation"]["operation-type"])
            self.assertEqual("search", schedule[1]["operation"]["operation-type"])

    def test_translates_search_body_to_solr_json_dsl(self):
        with tempfile.TemporaryDirectory() as src, tempfile.TemporaryDirectory() as dst:
            self._make_source_workload(src, {
                "indices": [],
                "challenges": [
                    {
                        "name": "default",
                        "schedule": [
                            {
                                "operation": {
                                    "name": "search-all",
                                    "operation-type": "search",
                                    "body": {"query": {"match_all": {}}, "size": 10},
                                }
                            }
                        ],
                    }
                ],
            })
            convert_opensearch_workload(src, dst)
            with open(os.path.join(dst, "workload.json")) as f:
                out = json.load(f)
            body = out["challenges"][0]["schedule"][0]["operation"]["body"]
            # Body should be Solr JSON DSL (query is a string, not a dict)
            self.assertIsInstance(body["query"], str)
            self.assertEqual("*:*", body["query"])
            self.assertEqual(10, body["limit"])

    def test_unsupported_ops_are_skipped(self):
        with tempfile.TemporaryDirectory() as src, tempfile.TemporaryDirectory() as dst:
            self._make_source_workload(src, {
                "indices": [],
                "challenges": [
                    {
                        "name": "default",
                        "schedule": [
                            {
                                "operation": {
                                    "name": "snap",
                                    "operation-type": "create-snapshot",
                                }
                            }
                        ],
                    }
                ],
            })
            result = convert_opensearch_workload(src, dst)
            self.assertIn("snap", result["skipped"])

    def test_writes_converted_marker(self):
        with tempfile.TemporaryDirectory() as src, tempfile.TemporaryDirectory() as dst:
            self._make_source_workload(src, {"indices": [], "challenges": []})
            convert_opensearch_workload(src, dst)
            self.assertTrue(os.path.isfile(os.path.join(dst, CONVERTED_MARKER)))

    def test_idempotent_after_marker(self):
        """is_already_converted returns True after a successful conversion."""
        with tempfile.TemporaryDirectory() as src, tempfile.TemporaryDirectory() as dst:
            self._make_source_workload(src, {"indices": [], "challenges": []})
            convert_opensearch_workload(src, dst)
            self.assertTrue(is_already_converted(dst))

    def test_returns_output_dir_in_result(self):
        with tempfile.TemporaryDirectory() as src, tempfile.TemporaryDirectory() as dst:
            self._make_source_workload(src, {"indices": [], "challenges": []})
            result = convert_opensearch_workload(src, dst)
            self.assertEqual(os.path.abspath(dst), result["output_dir"])


class TestWorkloadPyTodos(unittest.TestCase):
    """The sources a copied workload.py registers are marked in the file and listed in CONVERTED.md."""

    WORKLOAD_PY = ("import random\n\n\n"
                   "def register(registry):\n"
                   "    registry.register_param_source(\"terms-source\", TermsSource)\n"
                   "    registry.register_standard_value_source(\"range\", \"total_amount\", total_amount)\n"
                   "    registry.register_standard_value_source(\"auto_histo\", \"when\", when)\n"
                   "    registry.register_runner(\"delete-snapshot\", delete_snapshot, async_runner=True)\n")

    def _todos(self, text, skipped=()):
        from solrorbit.conversion.report import workload_py_todos
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "workload.py")
            if text is not None:
                with open(path, "w") as f:
                    f.write(text)
            todos = workload_py_todos(tmp, list(skipped))
            written = open(path).read() if text is not None else None
            return todos, written

    def test_each_registered_source_is_listed_with_its_line_in_the_file_as_written(self):
        todos, written = self._todos(self.WORKLOAD_PY)
        lines = written.split("\n")
        self.assertEqual(4, len(todos))
        for line, call, _ in todos:
            self.assertIn(call.split("(")[0], lines[line - 1])
            self.assertIn("TODO(solr-orbit)", lines[line - 2])

    def test_the_comment_has_the_indentation_of_the_call_and_is_not_added_twice(self):
        from solrorbit.conversion.report import workload_py_todos
        _, written = self._todos(self.WORKLOAD_PY)
        self.assertTrue(all(line.startswith("    # TODO(solr-orbit)") for line in written.split("\n") if "TODO" in line))
        with tempfile.TemporaryDirectory() as tmp:
            with open(os.path.join(tmp, "workload.py"), "w") as f:
                f.write(written)
            again = workload_py_todos(tmp, [])
            self.assertEqual(written, open(os.path.join(tmp, "workload.py")).read())
            self.assertEqual(4, len(again))

    def test_a_source_of_a_left_out_operation_says_to_remove_it(self):
        todos, _ = self._todos(self.WORKLOAD_PY, skipped=["auto_histo (auto_date_histogram)", "delete-snapshot"])
        hints = {call.split("(")[1].split(",")[0].strip("'"): hint for _, call, hint in todos}
        self.assertIn("remove this line", hints["auto_histo"])
        self.assertIn("remove this line", hints["delete-snapshot"])
        self.assertNotIn("remove this line", hints["range"])

    def test_a_workload_py_whose_every_source_belongs_to_a_left_out_operation_is_not_copied(self):
        from solrorbit.conversion.report import workload_py_todos
        text = ("def put_settings(es, params):\n    es.cluster.put_settings(body=params[\"body\"])\n\n\n"
                "def register(registry):\n    registry.register_runner(\"put-settings\", put_settings)\n")
        with tempfile.TemporaryDirectory() as tmp:
            with open(os.path.join(tmp, "workload.py"), "w") as f:
                f.write(text)
            issues = []
            todos = workload_py_todos(tmp, ["put-settings (type: put-settings)"], issues)
            self.assertEqual([], todos)
            self.assertFalse(os.path.exists(os.path.join(tmp, "workload.py")))
            self.assertEqual(1, len(issues))
            self.assertIn("register_runner('put-settings', put_settings)", issues[0])

    def test_a_workload_py_with_one_source_that_is_still_needed_is_kept(self):
        todos, written = self._todos(self.WORKLOAD_PY, skipped=["delete-snapshot"])
        self.assertEqual(4, len(todos))
        self.assertIsNotNone(written)

    def test_without_a_workload_py_there_is_nothing_to_port(self):
        self.assertEqual(([], None), self._todos(None))

    def test_a_workload_py_that_is_not_python_is_one_line(self):
        todos, _ = self._todos("def register(:\n")
        self.assertEqual(1, len(todos))
        self.assertIn("by hand", todos[0][2])

    def test_converted_md_lists_them_under_their_own_heading(self):
        src, dst = temp_dir(), temp_dir()
        with open(os.path.join(src, "workload.json"), "w") as f:
            json.dump({"indices": [], "operations": [], "test_procedures": []}, f)
        with open(os.path.join(src, "workload.py"), "w") as f:
            f.write(self.WORKLOAD_PY)
        convert_opensearch_workload(src, dst)
        with open(os.path.join(dst, "CONVERTED.md")) as f:
            record = f.read()
        self.assertIn("## workload.py: to port", record)
        self.assertEqual(4, record.count("- line "))
        self.assertIn("register_param_source('terms-source', TermsSource)", record)


class TestTranslateToSolrJsonDsl(unittest.TestCase):
    """Tests for translate_to_solr_json_dsl() in query.py."""

    def test_match_all_query(self):
        body = {"query": {"match_all": {}}, "size": 20}
        result = translate_to_solr_json_dsl(body)
        self.assertEqual("*:*", result["query"])
        self.assertEqual(20, result["limit"])
        self.assertNotIn("filter", result)

    def test_term_query(self):
        body = {"query": {"term": {"vendor_id": "CMT"}}}
        result = translate_to_solr_json_dsl(body)
        self.assertIn("vendor_id", result["query"])

    def _range(self, bounds):
        return translate_to_solr_json_dsl(
            {"query": {"range": {"fare_amount": bounds}}})["query"]

    def test_range_query(self):
        self.assertEqual("fare_amount:[5 TO 100]", self._range({"gte": 5, "lte": 100}))

    def test_exclusive_bounds_use_curly_brackets(self):
        self.assertEqual("fare_amount:[5 TO 100}", self._range({"gte": 5, "lt": 100}))
        self.assertEqual("fare_amount:{5 TO 100]", self._range({"gt": 5, "lte": 100}))
        self.assertEqual("fare_amount:{5 TO 100}", self._range({"gt": 5, "lt": 100}))

    def test_a_missing_bound_is_open_and_inclusive(self):
        # An absent bound is `*`, which has nothing to exclude.
        self.assertEqual("fare_amount:[5 TO *]", self._range({"gte": 5}))
        self.assertEqual("fare_amount:{5 TO *]", self._range({"gt": 5}))
        self.assertEqual("fare_amount:[* TO 100}", self._range({"lt": 100}))
        self.assertEqual("fare_amount:[* TO 100]", self._range({"lte": 100}))

    def _date_range(self, bounds):
        return translate_to_solr_json_dsl(
            {"query": {"range": {"dropoff_datetime": bounds}}})["query"]

    def test_a_datetime_with_a_space_separator_is_converted(self):
        self.assertEqual(
            "dropoff_datetime:[2015-01-01T00:00:00Z TO 2016-01-01T00:00:00Z}",
            self._date_range({"gte": "2015-01-01 00:00:00", "lt": "2016-01-01 00:00:00"}))

    def test_an_instant_without_a_zone_is_utc(self):
        self.assertEqual(
            "dropoff_datetime:[2023-01-01T00:00:00Z TO 2023-01-03T00:00:00Z}",
            self._date_range({"gte": "2023-01-01T00:00:00", "lt": "2023-01-03T00:00:00"}))
        self.assertEqual("dropoff_datetime:[2023-01-01T10:30:00Z TO *]", self._date_range({"gte": "2023-01-01T10:30"}))

    def test_an_instant_with_a_zone_is_left_alone(self):
        self.assertEqual("dropoff_datetime:[2023-01-01T00:00:00Z TO *]", self._date_range({"gte": "2023-01-01T00:00:00Z"}))

    def test_a_whole_day_lte_covers_that_day(self):
        self.assertEqual(
            "dropoff_datetime:[2015-01-01T00:00:00Z TO 2015-01-22T00:00:00Z}",
            self._date_range({"gte": "01/01/2015", "lte": "21/01/2015",
                              "format": "dd/MM/yyyy"}))

    def test_a_whole_day_gt_excludes_that_day(self):
        self.assertEqual(
            "dropoff_datetime:[2015-01-02T00:00:00Z TO *]",
            self._date_range({"gt": "01/01/2015", "format": "dd/MM/yyyy"}))

    def test_the_bounds_that_round_down_do_not_move(self):
        self.assertEqual(
            "dropoff_datetime:[2015-01-01T00:00:00Z TO *]",
            self._date_range({"gte": "01/01/2015", "format": "dd/MM/yyyy"}))
        self.assertEqual(
            "dropoff_datetime:[* TO 2015-01-01T00:00:00Z}",
            self._date_range({"lt": "01/01/2015", "format": "dd/MM/yyyy"}))

    def test_only_the_bound_that_is_used_is_rounded(self):
        self.assertEqual(
            "dropoff_datetime:[2015-01-01T00:00:00Z TO 2015-01-22T00:00:00Z}",
            self._date_range({"gte": "01/01/2015", "gt": "05/01/2015",
                              "lte": "21/01/2015", "lt": "10/01/2015",
                              "format": "dd/MM/yyyy"}))

    def test_a_bound_that_is_not_a_date_keeps_its_bracket(self):
        for value in ("0000000010", "not-a-date", "2015-02-30"):
            self.assertEqual(
                f"serial_no:[0000000001 TO {value}]",
                translate_to_solr_json_dsl(
                    {"query": {"range": {"serial_no": {"gte": "0000000001",
                                                      "lte": value}}}})["query"])

    def test_an_instant_is_not_rounded(self):
        self.assertEqual(
            "dropoff_datetime:[2015-01-01T00:00:00Z TO 2016-01-01T00:00:00Z]",
            self._date_range({"gte": "2015-01-01T00:00:00Z",
                              "lte": "2016-01-01T00:00:00Z"}))
        self.assertEqual(
            "dropoff_datetime:[* TO 2016-01-01T00:00:00Z]",
            self._date_range({"lte": "2016-01-01 00:00:00"}))

    def test_bool_with_filter_goes_to_fq(self):
        body = {
            "query": {
                "bool": {
                    "must": [{"match_all": {}}],
                    "filter": [{"term": {"payment_type": "CRD"}}],
                }
            }
        }
        result = translate_to_solr_json_dsl(body)
        self.assertIn("filter", result)
        self.assertTrue(len(result["filter"]) > 0)

    def test_sort_is_extracted(self):
        body = {"query": {"match_all": {}}, "sort": [{"fare_amount": "desc"}]}
        result = translate_to_solr_json_dsl(body)
        self.assertIn("sort", result)
        self.assertIn("desc", result["sort"])

    def test_a_sort_names_its_direction_the_way_solr_requires(self):
        """Solr answers 400 "Can't determine a Sort Order" for a field without asc or desc, and has no field _score"""
        for sort, expected in (
            (["population"], "population asc"),
            ("population", "population asc"),
            (["population desc"], "population desc"),
            (["_score"], "score desc"),
            (["_score asc", "population"], "score asc, population asc"),
            ([{"population": "desc"}, "name"], "population desc, name asc"),
            ([{"_score": "asc"}], "score asc"),
            ([{"_score": {"order": "desc"}}, {"population": {"order": "asc"}}], "score desc, population asc"),
            ([{"_score": {}}], "score desc"),
        ):
            self.assertEqual(expected, translate_to_solr_json_dsl({"query": {"match_all": {}}, "sort": sort})["sort"], sort)

    def test_the_doc_sort_is_dropped_because_solr_has_no_index_order_to_sort_on(self):
        for sort in (["_doc"], [{"_doc": "asc"}], "_doc", {"_doc": {"order": "asc"}}):
            self.assertNotIn("sort", translate_to_solr_json_dsl({"query": {"match_all": {}}, "sort": sort}), sort)
        body = translate_to_solr_json_dsl({"query": {"match_all": {}}, "sort": [{"population": "desc"}, "_doc"]})
        self.assertEqual("population desc", body["sort"])

    def test_terms_aggregation_converted_to_facet(self):
        body = {
            "query": {"match_all": {}},
            "aggs": {
                "vendors": {
                    "terms": {"field": "vendor_id", "size": 5}
                }
            }
        }
        result = translate_to_solr_json_dsl(body)
        self.assertIn("facet", result)
        facet = result["facet"]["vendors"]
        self.assertEqual("terms", facet["type"])
        self.assertEqual("vendor_id", facet["field"])
        self.assertEqual(5, facet["limit"])

    def test_date_histogram_converted_to_range_facet(self):
        body = {
            "query": {"match_all": {}},
            "aggs": {
                "pickup_by_month": {
                    "date_histogram": {
                        "field": "pickup_datetime",
                        "calendar_interval": "month",
                    }
                }
            }
        }
        result = translate_to_solr_json_dsl(body)
        facet = result["facet"]["pickup_by_month"]
        self.assertEqual("range", facet["type"])
        self.assertEqual("pickup_datetime", facet["field"])
        self.assertEqual("+1MONTH", facet["gap"])

    def test_avg_metric_aggregation(self):
        body = {
            "query": {"match_all": {}},
            "aggs": {"avg_fare": {"avg": {"field": "fare_amount"}}}
        }
        result = translate_to_solr_json_dsl(body)
        self.assertEqual("avg(fare_amount)", result["facet"]["avg_fare"])

    def test_empty_body_returns_star_star(self):
        self.assertEqual({"query": "*:*"}, translate_to_solr_json_dsl({}))
        self.assertEqual({"query": "*:*"}, translate_to_solr_json_dsl(None))

    def test_non_dict_query_value_ignored(self):
        """If body['query'] is already a string (Solr native), return body unchanged."""
        body = {"query": "vendor_id:CMT", "limit": 5}
        result = translate_to_solr_json_dsl(body)
        # query is not a dict, so we just get q=*:* and limit from size (not present here)
        self.assertEqual("*:*", result["query"])

    def test_a_term_value_with_spaces_is_one_quoted_value(self):
        """`request.raw` holds the whole request line; unquoted, the spaces end the value and Solr answers HTTP 400."""
        result = translate_to_solr_json_dsl({"query": {"term": {"request.raw": {"value": "GET / HTTP/1.0"}}}})
        self.assertEqual('request_raw:"GET / HTTP/1.0"', result["query"])

    def test_a_term_value_with_a_quote_or_backslash_in_a_quoted_value_is_escaped(self):
        result = translate_to_solr_json_dsl({"query": {"term": {"msg": 'say "hi" \\ now'}}})
        self.assertEqual('msg:"say \\"hi\\" \\\\ now"', result["query"])

    def test_a_term_value_without_spaces_is_escaped_as_before(self):
        result = translate_to_solr_json_dsl({"query": {"term": {"url": "a/b:c"}}})
        self.assertEqual(r"url:a\/b\:c", result["query"])


class TestSourceExcludes(unittest.TestCase):
    """Solr's fl cannot leave a field out, so a _source that excludes fields lists the other fields of the schemas."""

    def setUp(self):
        from solrorbit.conversion.query import set_schema_fields
        set_schema_fields({"id", "text", "title", "passage_embedding", "_version_", "_root_", "_text_"})
        self.addCleanup(set_schema_fields, ())

    @staticmethod
    def _t(source):
        return translate_to_solr_json_dsl({"_source": source, "query": {"match_all": {}}}, strict=True)

    def test_the_excluded_field_is_the_only_one_left_out(self):
        self.assertEqual("id,text,title", self._t({"excludes": ["passage_embedding"]})["fields"])

    def test_a_pattern_or_an_exclusion_of_every_field_is_not_translated(self):
        for source in ({"excludes": ["pass*"]}, {"excludes": ["id", "text", "title", "passage_embedding"]}):
            with self.assertRaises(UntranslatableError, msg=str(source)):
                self._t(source)

    def test_without_the_schema_fields_an_exclusion_is_not_translated(self):
        from solrorbit.conversion.query import set_schema_fields
        set_schema_fields(())
        with self.assertRaises(UntranslatableError):
            self._t({"excludes": ["passage_embedding"]})


class TestDocumentsWithObjects(unittest.TestCase):
    """A mapping with objects means nested documents: the config set renames the dots that /update/json/docs puts in the names
    of the leaves it flattens, and the bulk-index operation names that handler."""

    def _convert(self, properties):
        with tempfile.TemporaryDirectory() as src, tempfile.TemporaryDirectory() as dst:
            with open(os.path.join(src, "index.json"), "w") as f:
                json.dump({"mappings": {"properties": properties}}, f)
            with open(os.path.join(src, "workload.json"), "w") as f:
                json.dump({"indices": [{"name": "w", "body": "index.json"}],
                           "operations": [{"name": "index-append", "operation-type": "bulk", "bulk-size": 500},
                                          {"name": "match-all", "operation-type": "search", "body": {"query": {"match_all": {}}}}],
                           "test_procedures": []}, f)
            convert_opensearch_workload(src, dst)
            with open(os.path.join(dst, "workload.json")) as f:
                operations = {op["name"]: op for op in json.load(f)["operations"]}
            with open(os.path.join(dst, "configsets", "w", "solrconfig.xml")) as f:
                return operations, f.read()

    def test_a_mapping_with_objects_gets_the_chain_and_the_handler(self):
        operations, solrconfig = self._convert({"aws": {"properties": {"region": {"type": "keyword"}}}})
        self.assertEqual("update/json/docs", operations["index-append"]["update-handler"])
        self.assertIn("FieldNameMutatingUpdateProcessorFactory", solrconfig)
        self.assertNotIn("update-handler", operations["match-all"])

    def test_a_flat_mapping_is_left_alone(self):
        operations, solrconfig = self._convert({"name": {"type": "keyword"}})
        self.assertNotIn("update-handler", operations["index-append"])
        self.assertNotIn("FieldNameMutatingUpdateProcessorFactory", solrconfig)

    def test_an_object_without_properties_counts_too(self):
        operations, _ = self._convert({"host": {"type": "object"}})
        self.assertEqual("update/json/docs", operations["index-append"]["update-handler"])


class TestRestLoops(unittest.TestCase):
    TEXT = """[
  {
    "name": "p",
    "schedule": [
      {
        "name": "segment-stats-loop",
        "operation": {
          "operation-type": "raw-request",
          "method": "GET",
          "path": "/_stats",
          "request-timeout": 60
        },
        "clients": 5,
        "target-interval": 1,
        "time-period": {{ default_time_period or time_period | default(300) | tojson }}
      },
      {
        "name": "refresh-loop",
        "operation": {
          "operation-type": "raw-request",
          "method": "POST",
          "path": "/nyc_taxis/_refresh",
          "request-timeout": 60
        },
        "clients": 1,
        "target-interval": 1,
        "time-period": {{ default_time_period or time_period | default(300) | tojson }}
      },
      {
        "name": "other",
        "operation": {"operation-type": "raw-request", "method": "GET", "path": "/_cat/indices"},
        "clients": 2,
        "target-interval": 3
      }
    ]
  }
]"""

    def test_a_refresh_of_several_collections_or_a_pattern_is_not_taken_for_a_commit_of_one(self):
        from solrorbit.conversion.operations import rest_loop
        for path in ("/logs-*/_refresh", "/a,b/_refresh", "/*/_refresh"):
            self.assertIsNone(rest_loop({"operation-type": "raw-request", "method": "POST", "path": path}), path)
        self.assertIsNotNone(rest_loop({"operation-type": "raw-request", "method": "POST", "path": "/logs/_refresh"}))

    def setUp(self):
        from solrorbit.conversion import workload_converter as wc
        self.wc = wc
        state_module.conversion_setup["collection"] = "nyc_taxis"

    def tearDown(self):
        state_module.conversion_setup["collection"] = None

    def test_the_stats_call_asks_for_the_cluster_state_of_the_collection(self):
        op, rate, names = rest_loop({"operation-type": "raw-request", "method": "GET", "path": "/_stats"})
        self.assertEqual(("segment-stats-loop", "cluster-status-loop"), names)
        self.assertEqual({"operation-type": "raw-request", "method": "GET",
                          "path": "/solr/admin/collections?action=CLUSTERSTATUS&collection=nyc_taxis&wt=json"}, op)
        self.assertEqual({"clients": 1, "target-interval": 10}, rate)

    def test_without_a_collection_it_asks_for_every_collection(self):
        state_module.conversion_setup["collection"] = None
        op, _, _ = rest_loop({"operation-type": "raw-request", "method": "GET", "path": "/_stats"})
        self.assertEqual("/solr/admin/collections?action=CLUSTERSTATUS&wt=json", op["path"])

    def test_a_refresh_of_an_index_is_a_commit_of_the_collection(self):
        op, rate, names = rest_loop({"operation-type": "raw-request", "method": "POST", "path": "/nyc_taxis/_refresh"})
        self.assertEqual(("refresh-loop", "commit-loop"), names)
        self.assertEqual({"operation-type": "commit", "collection": "nyc_taxis"}, op)
        self.assertEqual({"clients": 1, "target-interval": 30}, rate)

    def test_other_raw_requests_are_not_taken_for_these_loops(self):
        for method, path in (("GET", "/_cat/indices"), ("POST", "/_refresh"), ("POST", "/_all/_refresh"), ("GET", "/nyc_taxis/_stats"),
                             ("DELETE", "/nyc_taxis/_refresh")):
            self.assertIsNone(rest_loop({"operation-type": "raw-request", "method": method, "path": path}), (method, path))
        self.assertIsNone(rest_loop({"operation-type": "search", "method": "GET", "path": "/_stats"}))

    def test_a_procedure_in_text_gets_the_operation_and_the_rate_and_nothing_else_changes(self):
        issues = []
        out = _convert_rest_loops_text(self.TEXT, issues)
        self.assertIn('"path": "/solr/admin/collections?action=CLUSTERSTATUS&collection=nyc_taxis&wt=json"', out)
        self.assertIn('"operation-type": "commit"', out)
        self.assertNotIn("request-timeout", out)
        self.assertEqual(2, out.count("{{ default_time_period or time_period | default(300) | tojson }}"))
        rendered = out.replace("{{ default_time_period or time_period | default(300) | tojson }}", "300")
        tasks = json.loads(rendered)[0]["schedule"]
        self.assertEqual([(1, 10), (1, 30), (2, 3)], [(t["clients"], t["target-interval"]) for t in tasks])
        self.assertEqual(["cluster-status-loop", "commit-loop", "other"], [t["name"] for t in tasks])
        self.assertEqual("/_cat/indices", tasks[2]["operation"]["path"])
        self.assertEqual(2, len(issues))

    def test_a_parsed_procedure_gets_the_same(self):
        task = {"name": "t", "operation": {"operation-type": "raw-request", "method": "POST", "path": "/c/_refresh"},
                "clients": 1, "target-interval": 1}
        issues = []
        _convert_task(task, {}, "", "", issues, [])
        self.assertEqual({"operation-type": "commit", "collection": "c"}, task["operation"])
        self.assertEqual((1, 30), (task["clients"], task["target-interval"]))
        self.assertEqual("t", task["name"])   # a task that is not the one upstream names keeps its name
        task = {"name": "refresh-loop", "operation": {"operation-type": "raw-request", "method": "POST", "path": "/c/_refresh"}}
        _convert_task(task, {}, "", "", [], [])
        self.assertEqual("commit-loop", task["name"])

    def test_each_rewrite_says_it_is_not_the_same_work(self):
        issues = []
        _convert_rest_loops_text(self.TEXT, issues)
        said = " | ".join(issues)
        self.assertIn("without the index statistics of the original call", said)
        self.assertIn("flushes to disk, where the original only reopens the reader", said)

    def test_a_rate_that_is_not_a_plain_number_is_left_and_reported(self):
        text = '[{"name": "t", "operation": {"operation-type": "raw-request", "method": "GET", "path": "/_stats"}, "clients": {{ n }}, "target-interval": 1}]'
        issues = []
        out = _convert_rest_loops_text(text, issues)
        self.assertIn('"clients": {{ n }}', out)
        self.assertTrue(any("no plain clients" in i for i in issues))


class TestTrailingCommas(unittest.TestCase):
    def test_a_comma_before_the_closing_bracket_goes_and_the_others_stay(self):
        from solrorbit.conversion.jinja_text import without_trailing_commas
        text = '{"schedule": [\n {% with a=1 %}\n {{ benchmark.collect(parts="x.json") }},\n {% endwith %}\n ], "n": [1, 2], "s": "a,]"}'
        self.assertEqual('{"schedule": [\n {% with a=1 %}\n {{ benchmark.collect(parts="x.json") }}\n {% endwith %}\n ], "n": [1, 2], "s": "a,]"}',
                         without_trailing_commas(text))

    def test_a_comma_before_an_expression_is_not_a_trailing_comma(self):
        from solrorbit.conversion.jinja_text import without_trailing_commas
        text = '[{"a": 1},\n {{ benchmark.collect(parts="x.json") }}\n ]'
        self.assertEqual(text, without_trailing_commas(text))

    def test_a_procedure_left_with_only_its_setup_stays_loadable(self):
        with tempfile.TemporaryDirectory() as out:
            os.makedirs(os.path.join(out, "test_procedures"))
            path = os.path.join(out, "test_procedures", "default.json")
            with open(path, "w", encoding="utf-8") as f:
                f.write('[{"name": "p", "schedule": [\n {{ benchmark.collect(parts="setup.json") }},\n'
                        ' {"operation": "gone"}\n ]}]')
            excluded_operations.clear()
            excluded_operations["gone"] = "no Solr translation"
            remove_excluded_tasks(out, "w", [])
            with open(path, encoding="utf-8") as f:
                self.assertEqual('[{"name": "p", "schedule": [\n {{ benchmark.collect(parts="setup.json") }}\n ]}]', f.read())


class TestDataListLineEnds(unittest.TestCase):
    def test_a_csv_is_copied_with_one_kind_of_line_end(self):
        src, dst = temp_dir(), temp_dir()
        with open(os.path.join(src, "workload.json"), "w") as f:
            json.dump({"indices": [], "operations": [], "challenges": []}, f)
        with open(os.path.join(src, "queries.csv"), "wb") as f:
            f.write(b"a,b\r\nc,d\r\n")
        convert_opensearch_workload(src, dst)
        with open(os.path.join(dst, "queries.csv"), "rb") as f:
            self.assertEqual(b"a,b\nc,d\n", f.read())


class TestWhatStrictModeRefuses(unittest.TestCase):
    """A request body or an aggregation option the translation does not carry leaves the operation out, instead of measuring
    another request."""

    def _strict(self, body):
        from solrorbit.conversion.query import translate_to_solr_json_dsl
        return translate_to_solr_json_dsl(body, strict=True)

    def test_a_body_key_that_is_not_carried_is_refused(self):
        from solrorbit.conversion.query import UntranslatableError
        for key in ("collapse", "highlight", "terminate_after", "search_after"):
            with self.assertRaises(UntranslatableError, msg=key):
                self._strict({"query": {"match_all": {}}, "size": 10, key: {}})

    def test_the_keys_that_are_carried_are_accepted(self):
        self.assertEqual({"query": "*:*", "limit": 10, "sort": "a asc", "params": {"minExactCount": 1}},
                         self._strict({"query": {"match_all": {}}, "size": 10, "sort": [{"a": "asc"}], "track_total_hits": False}))

    def test_a_terms_option_that_changes_the_buckets_is_refused(self):
        from solrorbit.conversion.query import UntranslatableError
        for option in ({"include": "a.*"}, {"missing": "n/a"}, {"order": {"_count": "asc"}}, {"min_doc_count": 5}):
            with self.assertRaises(UntranslatableError, msg=str(option)):
                self._strict({"aggs": {"a": {"terms": dict({"field": "f", "size": 3}, **option)}}})
        self.assertEqual({"type": "terms", "field": "f", "limit": 3, "overrequest": 11},
                         self._strict({"aggs": {"a": {"terms": {"field": "f", "size": 3}}}})["facet"]["a"])

    def test_an_aggregation_with_no_field_is_refused_where_it_used_to_be_dropped(self):
        from solrorbit.conversion.query import UntranslatableError
        for agg in ({"terms": {"script": "x"}}, {"avg": {"script": "x"}}, {"date_histogram": {"calendar_interval": "day"}}):
            with self.assertRaises(UntranslatableError, msg=str(agg)):
                self._strict({"aggs": {"a": agg}})


class TestConvertingIntoAnExistingFolder(unittest.TestCase):
    """--force converts into a folder that already holds a conversion."""

    def _files(self, top):
        found = {}
        for root, _dirs, names in os.walk(top):
            for name in names:
                if name == "CONVERTED.md":
                    continue  # carries the time of the conversion
                with open(os.path.join(root, name), "rb") as f:
                    found[os.path.relpath(os.path.join(root, name), top)] = f.read()
        return found

    def _source(self, top):
        source = os.path.join(top, "w")
        os.makedirs(os.path.join(source, "common_operations"))
        os.makedirs(os.path.join(source, "operations"))
        files = {
            # with more than one collection, the conversion writes the folder of the config set here as a path from the root
            "operations/default.json": '{"name": "make", "operation-type": "create-index", "index": "w"}',
            "workload.json": '{"indices": [{"name": "w", "body": "index.json"}, {"name": "v", "body": "index.json"}], "operations": [], "test_procedures": ['
                             '{"name": "p", "schedule": [{{ benchmark.collect(parts="common_operations/workload_setup.json") }}]}]}',
            "index.json": '{"mappings": {"properties": {"f": {"type": "keyword"}}}}',
            "files.txt": "first\n",
            "common_operations/workload_setup.json": '{{ benchmark.collect(parts="delete_index.json") }},\n'
                                                     '{{ benchmark.collect(parts="create_index.json") }}',
            "common_operations/delete_index.json": '{"operation": "delete-index"}',
            "common_operations/create_index.json": '{"operation": "create-index"}',
        }
        for name, text in files.items():
            with open(os.path.join(source, name), "w", encoding="utf-8") as f:
                f.write(text)
        return source

    def test_the_second_conversion_writes_what_the_first_wrote_and_keeps_other_files(self):
        from solrorbit.conversion.workload_converter import convert_opensearch_workload
        top = temp_dir()
        self.addCleanup(__import__("shutil").rmtree, top)
        source, out = self._source(top), os.path.join(top, "out")
        convert_opensearch_workload(source, out)
        first = self._files(out)
        for folder in (top, out):
            os.chmod(folder, 0o755)
        with open(os.path.join(out, "by-hand.json"), "w", encoding="utf-8") as f:
            f.write("{}")
        with open(os.path.join(source, "files.txt"), "w", encoding="utf-8") as f:
            f.write("second\n")
        result = convert_opensearch_workload(source, out)
        self.assertEqual(out, result["output_dir"])
        self.assertEqual({**first, "files.txt": b"second\n", "by-hand.json": b"{}"}, self._files(out))
        self.assertEqual(["out", "w"], sorted(os.listdir(top)))
        self.assertEqual([0o755, 0o755], [os.stat(folder).st_mode & 0o777 for folder in (top, out)])


class TestDateMath(unittest.TestCase):
    """`now-5000d/d` in OpenSearch and `NOW-5000DAYS/DAY` in Solr are the same arithmetic."""

    def test_the_units_and_the_rounding_are_spelled_as_solr_spells_them(self):
        from solrorbit.conversion.query import translate_date_math
        self.assertEqual(("NOW", False), translate_date_math("now"))
        self.assertEqual(("NOW/DAY", True), translate_date_math("now/d"))
        self.assertEqual(("NOW-5000DAYS/DAY", True), translate_date_math("now-5000d/d"))
        self.assertEqual(("NOW+1HOURS-30MINUTES", False), translate_date_math("now+1h-30m"))
        self.assertEqual(("NOW-2MONTHS/MONTH", True), translate_date_math("now-2M/M"))

    def test_an_expression_that_stands_for_the_number_is_carried_through(self):
        from solrorbit.conversion.query import translate_date_math
        self.assertEqual(("NOW-{{ n | default(3) }}DAYS/DAY", True), translate_date_math("now-{{ n | default(3) }}d/d"))

    def test_what_solr_cannot_spell_is_not_translated(self):
        from solrorbit.conversion.query import translate_date_math
        for text in ("now/w", "now-1w", "nowhere", "1998-01-01", "now-d", None, 5):
            self.assertIsNone(translate_date_math(text), text)

    def test_range_bounds_in_date_math(self):
        out = translate_to_solr_json_dsl({"query": {"range": {"@timestamp": {"gte": "now-5000d/d", "lt": "now/d"}}}})
        self.assertEqual("@timestamp:[NOW-5000DAYS/DAY TO NOW/DAY}", out["query"])

    def test_an_lte_or_gt_bound_rounded_up_names_the_first_instant_of_the_next_unit(self):
        self.assertEqual("@timestamp:[* TO NOW/DAY+1DAYS}",
                         translate_to_solr_json_dsl({"query": {"range": {"@timestamp": {"lte": "now/d"}}}})["query"])
        self.assertEqual("@timestamp:[NOW-1HOURS/HOUR+1HOURS TO *]",
                         translate_to_solr_json_dsl({"query": {"range": {"@timestamp": {"gt": "now-1h/h"}}}})["query"])

    def test_a_bound_that_is_only_now_is_the_instant_and_is_not_rounded(self):
        self.assertEqual("@timestamp:[* TO NOW]", translate_to_solr_json_dsl({"query": {"range": {"@timestamp": {"lte": "now"}}}})["query"])

    def test_a_range_bound_that_holds_an_expression_is_translated_in_a_converted_operations_file(self):
        with tempfile.TemporaryDirectory() as src, tempfile.TemporaryDirectory() as dst:
            with open(os.path.join(src, "index.json"), "w") as f:
                json.dump({"mappings": {"properties": {"@timestamp": {"type": "date"}}}}, f)
            os.makedirs(os.path.join(src, "operations"))
            with open(os.path.join(src, "operations", "default.json"), "w") as f:
                f.write('{"name": "range", "operation-type": "search", "body": {"query": {"range": {"@timestamp": '
                        '{"gte": "now-{{\'15-05-1998\' | days_ago(now)}}d/d", "lt": "now/d"}}}}}')
            with open(os.path.join(src, "workload.json"), "w") as f:
                f.write('{"version": 2, "indices": [{"name": "logs", "body": "index.json"}], "corpora": [], '
                        '"operations": [{% import "benchmark.helpers" as benchmark with context %}{{ benchmark.collect(parts="operations/*.json") }}]}')
            convert_opensearch_workload(src, os.path.join(dst, "out"))
            with open(os.path.join(dst, "out", "operations", "default.json")) as f:
                text = f.read()
        self.assertIn("@timestamp:[NOW-{{'15-05-1998' | days_ago(now)}}DAYS/DAY TO NOW/DAY}", text)


class TestElasticsearchStylePivot(unittest.TestCase):
    """The upstream eventdata workload still asks for its pivots in the shape of Elasticsearch (`source`, `pivot`, `group_by`), with
    filters, distinct counts and a geo tile, which OpenSearch's own transform rejects; they become streaming expressions."""

    def _convert(self, pivot, source="events", extra=None, raw=None):
        """Returns (the tasks of the procedure by name, the conversion issues). ``raw`` maps text of the workload file to its replacement."""
        src, dst = temp_dir(), temp_dir()
        with open(os.path.join(src, "events.json"), "w") as f:
            json.dump({"mappings": {"properties": {"@timestamp": {"type": "date"}, "bytes": {"type": "integer"},
                                                   "response": {"type": "short"}, "verb": {"type": "keyword"},
                                                   "geoip": {"properties": {"location": {"type": "geo_point"}}}}}}, f)
        body = dict({"source": {"index": source}, "dest": {"index": "out"}, "pivot": pivot}, **(extra or {}))
        with open(os.path.join(src, "workload.json"), "w") as f:
            json.dump({
                "indices": [{"name": "events", "body": "events.json"}],
                "test_procedures": [{"name": "transform", "schedule": [
                    {"name": "create-t", "operation": {"operation-type": "create-transform", "transform-id": "t", "body": body}},
                    {"name": "start-t", "operation": {"operation-type": "start-transform", "transform-id": "t"}}]},
                    {"name": "other", "schedule": [{"operation": {"operation-type": "create-collection", "collection": "events"}}]}],
            }, f)
        if raw:
            with open(os.path.join(src, "workload.json")) as f:
                text = json.dumps(json.load(f), indent=2)    # a file as people write it: the converter reads a literal line by line
            for old, new in raw.items():
                self.assertIn(old, text)
                text = text.replace(old, new)
            with open(os.path.join(src, "workload.json"), "w") as f:
                f.write(text)
        result = convert_opensearch_workload(src, dst)
        with open(os.path.join(dst, "workload.json")) as f:
            procedures = {p["name"]: p for p in json.load(f)["test_procedures"]}
        return {t["name"]: t["operation"] for t in procedures.get("transform", {}).get("schedule", [])}, result["issues"]

    TERMS = {"group_by": {"browser": {"terms": {"field": "verb"}}},
             "aggregations": {"count": {"value_count": {"field": "verb"}},
                              "200": {"filter": {"term": {"response": 200}}},
                              "get": {"filter": {"term": {"verb": "GET"}}},
                              "bytes.avg": {"avg": {"field": "bytes"}},
                              "bytes.dc": {"cardinality": {"field": "bytes"}}}}

    def test_the_page_size_of_the_pivot_is_the_batch_of_the_update(self):
        self.assertIn("update(out,batchSize=500,", self._convert(self.TERMS)[0]["start-t"]["expression"])
        for size in (50, 10000):
            expression = self._convert(self.TERMS, extra={"settings": {"max_page_search_size": size}})[0]["start-t"]["expression"]
            self.assertIn(f"update(out,batchSize={size},", expression)

    def test_the_page_size_of_the_plugin_is_the_batch_of_the_update(self):
        src, dst = temp_dir(), temp_dir()
        with open(os.path.join(src, "workload.json"), "w") as f:
            json.dump({"test_procedures": [{"name": "transform", "schedule": [
                {"operation": {"operation-type": "create-transform", "transform-id": "t", "body": {"transform": {
                    "source_index": "events", "target_index": "out", "enabled": False, "page_size": 250,
                    "groups": [{"terms": {"source_field": "verb", "target_field": "verb"}}],
                    "aggregations": {"n": {"value_count": {"field": "verb"}}}}}}},
                {"operation": {"operation-type": "start-transform", "transform-id": "t"}}]}]}, f)
        convert_opensearch_workload(src, dst)
        with open(os.path.join(dst, "workload.json")) as f:
            self.assertIn("update(out,batchSize=250,", f.read())

    def test_a_page_size_that_is_a_workload_parameter_stays_one(self):
        # the upstream workload writes `"max_page_search_size": {{max_page_search_size | default(500)}}`, bare or quoted
        for old, new in (('"__PAGE__"', "{{max_page_search_size | default(500)}}"), ('"__PAGE__"', '"{{max_page_search_size | default(500)}}"')):
            tasks, issues = self._convert(self.TERMS, extra={"settings": {"max_page_search_size": "__PAGE__"}}, raw={old: new})
            self.assertIn("update(out,batchSize={{max_page_search_size | default(500)}},", tasks["start-t"]["expression"])
            self.assertNotIn("__J_", tasks["start-t"]["expression"])

    def _timeout_of_start(self, waits):
        """The request-timeout of the task that starts the transform, for a workload that waits with ``waits`` (a dict of the wait)."""
        src, dst = temp_dir(), temp_dir()
        schedule = [
            {"operation": {"operation-type": "create-transform", "transform-id": "t", "body": {
                "source": {"index": "events"}, "dest": {"index": "out"},
                "pivot": {"group_by": {"v": {"terms": {"field": "verb"}}}, "aggregations": {"n": {"value_count": {"field": "verb"}}}}}}},
            {"operation": {"operation-type": "start-transform", "transform-id": "t"}}]
        if waits is not None:
            schedule.append({"operation": dict({"operation-type": "wait-for-transform", "transform-id": "t"}, **waits)})
        with open(os.path.join(src, "workload.json"), "w") as f:
            json.dump({"test_procedures": [{"name": "transform", "schedule": schedule}]}, f)
        convert_opensearch_workload(src, dst)
        with open(os.path.join(dst, "workload.json")) as f:
            text = f.read()
        self.assertNotIn("__J_", text)
        self.assertNotIn("__RAW__", text)
        # the value is a parameter of the workload, so the output is a template: the default is read from it, and it is rendered below
        match = re.search(r'"request-timeout": \{\{ transform_timeout \| default\((\d+)\) \| tojson \}\}', text)
        if match is None:
            self.assertNotIn("request-timeout", text)
            return None
        rendered = jinja2.Template(text).render(**self.rendered_with)
        timeout = json.loads(rendered)["test_procedures"][0]["schedule"]
        return next(t["operation"] for t in timeout if t["operation"]["operation-type"] == "streaming-expression")["request-timeout"]

    rendered_with = {}

    def test_a_pivot_that_takes_longer_than_the_workload_waits_upstream_is_given_the_time_as_a_parameter(self):
        self.assertEqual(1800, self._timeout_of_start({"timeout": "30m"}))
        self.rendered_with = {"transform_timeout": 3000}
        try:
            self.assertEqual(3000, self._timeout_of_start({"timeout": "30m"}))
        finally:
            self.rendered_with = {}

    def test_the_longest_wait_of_the_workload_is_how_long_the_expression_may_run(self):
        # the wait comes after the start, and OpenSearch Benchmark waited that long for the job
        self.assertEqual(1800, self._timeout_of_start({"transform-timeout": 1800, "timeout": "30m"}))
        self.assertEqual(7200, self._timeout_of_start({"timeout": "2h"}))
        self.assertEqual(3600, self._timeout_of_start({"transform-timeout": 3600, "timeout": "30m"}))
        self.assertEqual(90, self._timeout_of_start({"timeout": 90}))

    def test_a_transform_with_no_wait_gets_no_request_timeout(self):
        self.assertIsNone(self._timeout_of_start(None))
        self.assertIsNone(self._timeout_of_start({"timeout": "soon"}))

    def test_a_page_size_that_is_not_a_positive_number_is_not_translated(self):
        for size in (0, -5, "500", 2.5, True):
            tasks, issues = self._convert(self.TERMS, extra={"settings": {"max_page_search_size": size}})
            self.assertNotIn("expression", tasks.get("start-t", {}), size)
            self.assertTrue(any("page size" in str(i) for i in issues), (size, issues))

    def test_a_terms_pivot_with_filters_and_a_distinct_count_is_a_rollup(self):
        expression = self._convert(self.TERMS)[0]["start-t"]["expression"]
        self.assertIn("if(eq(response,200),1,0) as filter_0", expression)
        self.assertIn('if(eq(verb,"GET"),1,0) as filter_1', expression)
        self.assertIn("countDist(bytes)", expression)
        # `sum` is a double and a long field refuses 3.0
        self.assertIn("round(sum(filter_0)) as 200_l", expression)
        self.assertIn("countDist(bytes) as bytes.dc_l", expression)
        self.assertIn("avg(bytes) as bytes.avg_d", expression)
        self.assertTrue(expression.startswith("update(out,"), expression)
        self.assertIn("rollup(", expression)
        self.assertNotIn("hashRollup", expression)
        self.assertIn('sort="verb asc"', expression)

    def test_a_geo_tile_is_read_from_the_stored_value_and_rolled_up_in_memory(self):
        pivot = {"group_by": {"tile": {"geotile_grid": {"field": "geoip.location", "precision": 15}}},
                 "aggregations": {"count": {"value_count": {"field": "@timestamp"}}, "200": {"filter": {"term": {"response": 200}}}}}
        expression = self._convert(pivot)[0]["start-t"]["expression"]
        # a spatial field has no docValues; Solr says so and names the way out
        self.assertIn('includeStoredFields="true"', expression)
        self.assertIn('double(valueAt(split(geoip_location,","),0)) as tile_lat', expression)
        # a tile cannot be a sort of the export, so the groups are held in memory
        self.assertIn("hashRollup(", expression)
        self.assertIn('sort="id asc"', expression)
        self.assertIn("32767", expression)       # x and y end at 2^15 - 1
        self.assertIn("85.0511287798", expression)
        self.assertIn('concat("15",', expression)
        self.assertIn("tile as tile_s", expression)
        self.assertIn("round(sum(filter_0)) as 200_l", expression)

    def test_a_tile_is_named_with_the_precision_it_was_asked_for(self):
        pivot = {"group_by": {"tile": {"geotile_grid": {"field": "geoip.location", "precision": 4}}},
                 "aggregations": {"count": {"value_count": {"field": "@timestamp"}}}}
        expression = self._convert(pivot)[0]["start-t"]["expression"]
        self.assertIn('concat("4",', expression)
        self.assertIn(",15)", expression)

    def test_a_date_histogram_of_the_elasticsearch_body_is_a_bucket(self):
        pivot = {"group_by": {"date": {"date_histogram": {"field": "@timestamp", "fixed_interval": "1m"}}},
                 "aggregations": {"count": {"value_count": {"field": "@timestamp"}}}}
        expression = self._convert(pivot)[0]["start-t"]["expression"]
        self.assertIn("mult(floor(div(epoch(@timestamp),60000)),60000) as date", expression)
        self.assertIn('over="date"', expression)

    def test_what_a_rollup_cannot_say_is_left_out_with_its_reason(self):
        cases = (
            ({"group_by": self.TERMS["group_by"], "aggregations": {"codes": {"terms": {"field": "verb", "size": 10}}}}, "computes terms"),
            ({"group_by": self.TERMS["group_by"], "aggregations": {"r": {"filter": {"range": {"response": {"gte": 200}}}}}}, "single term"),
            ({"group_by": self.TERMS["group_by"], "aggregations": {"r": {"filter": {"term": {"response": True}}}}}, "neither a number"),
            ({"group_by": {"t": {"geotile_grid": {"field": "geoip.location", "precision": 40}}}, "aggregations": {}}, "precision"),
            ({"group_by": {"h": {"histogram": {"field": "bytes", "interval": 10}}}, "aggregations": {}}, "histogram"),
        )
        for pivot, reason in cases:
            tasks, issues = self._convert(pivot)
            self.assertEqual({}, tasks, pivot)
            self.assertTrue(any(reason in issue for issue in issues), (reason, issues))

    def test_a_terms_aggregation_on_an_empty_field_is_dropped_and_the_rest_is_translated(self):
        # upstream's minute pivot has {"codes": {"terms": {"field": "", "size": 10}}} beside its real metrics
        pivot = dict(self.TERMS, aggregations=dict(self.TERMS["aggregations"], codes={"terms": {"field": "", "size": 10}}))
        tasks, issues = self._convert(pivot)
        expression = tasks["start-t"]["expression"]
        self.assertIn("countDist(bytes) as bytes.dc_l", expression)
        self.assertNotIn("codes", expression)
        self.assertTrue(any("'codes'" in issue and "empty field name" in issue for issue in issues), issues)

    def test_a_continuous_transform_is_left_out(self):
        tasks, issues = self._convert(self.TERMS, extra={"sync": {"time": {"field": "@timestamp"}}})
        self.assertEqual({}, tasks)
        self.assertTrue(any("continuous" in issue for issue in issues), issues)


class TestLastDocumentOfABucket(unittest.TestCase):
    """`top_hits` and `top_metrics` inside a `terms` bucket: the value(s) of the document that sorts last by a field."""

    MAPPING = {"TMAX": {"type": "float"}, "date": {"type": "date"}, "station": {"properties": {"id": {"type": "keyword"}, "country": {"type": "keyword"}}}}

    def _operation(self, last, terms_extra=None):
        terms = dict({"field": "station.id", "size": 10}, **(terms_extra or {}))
        op = {"name": "o", "operation-type": "search", "index": "w",
              "body": {"size": 0, "aggs": {"station": {"terms": terms, "aggs": {"last": last}}}}}
        src, dst = temp_dir(), temp_dir()
        with open(os.path.join(src, "w.json"), "w") as f:
            json.dump({"mappings": {"properties": self.MAPPING}}, f)
        with open(os.path.join(src, "workload.json"), "w") as f:
            json.dump({"indices": [{"name": "w", "body": "w.json"}], "operations": [op],
                       "test_procedures": [{"name": "d", "schedule": [{"operation": "o"}]}]}, f)
        convert_opensearch_workload(src, dst)
        with open(os.path.join(dst, "workload.json")) as f:
            ops = {o["name"]: o for o in json.load(f)["operations"]}
        return ops.get("o")

    def _facets(self, last, terms_extra=None):
        op = self._operation(last, terms_extra)
        return op["body"]["facet"]["station"] if op else None

    def test_top_hits_of_one_is_a_terms_facet_on_the_unique_key_ordered_by_the_sort_field(self):
        facet = self._facets({"top_hits": {"size": 1, "sort": {"date": "desc"}, "docvalue_fields": ["TMAX"]}}, {"execution_hint": "map"})
        self.assertEqual({"type": "terms", "field": "id", "method": "dvhash", "limit": 1, "sort": {"d": "desc"},
                          "facet": {"d": "max(date)", "TMAX": "max(TMAX)"}}, facet["facet"]["last"])
        self.assertEqual("dvhash", facet["method"])

    def test_an_ascending_top_hits_orders_by_the_minimum(self):
        facet = self._facets({"top_hits": {"sort": [{"date": {"order": "asc"}}]}})
        self.assertEqual({"d": "min(date)"}, facet["facet"]["last"]["facet"])
        self.assertEqual({"d": "asc"}, facet["facet"]["last"]["sort"])

    def test_top_metrics_is_a_terms_facet_on_the_sort_field_with_the_metrics_as_maxima(self):
        facet = self._facets({"top_metrics": {"size": 5, "sort": {"date": "desc"}, "metrics": [{"field": "TMAX"}, {"field": "station.country"}]}})
        self.assertEqual({"type": "terms", "field": "date", "limit": 5, "sort": "index desc",
                          "facet": {"TMAX": "max(TMAX)", "station_country": "max(station_country)"}}, facet["facet"]["last"])

    def test_two_sort_fields_or_a_top_hits_of_more_than_one_are_left_out(self):
        self.assertIsNone(self._facets({"top_hits": {"size": 1, "sort": [{"date": "desc"}, {"TMAX": "desc"}]}}))
        self.assertIsNone(self._facets({"top_hits": {"size": 3, "sort": {"date": "desc"}}}))

    def test_a_terms_ordered_by_the_metric_of_the_last_document_is_a_streaming_expression(self):
        op = self._operation({"top_metrics": {"sort": {"date": "desc"}, "metrics": {"field": "TMAX"}}}, {"order": {"last.TMAX": "desc"}})
        self.assertEqual("raw-request", op["operation-type"])
        self.assertIn("/stream?expr=top", op["path"])
        self.assertNotIn("body", op)

    def test_a_terms_ordered_ascending_by_that_metric_is_left_out(self):
        self.assertIsNone(self._operation({"top_metrics": {"sort": {"date": "desc"}, "metrics": {"field": "TMAX"}}},
                                          {"order": {"last.TMAX": "asc"}}))

    def test_collect_mode_is_dropped_and_an_unknown_execution_hint_is_left_out(self):
        facet = self._facets({"max": {"field": "TMAX"}}, {"collect_mode": "depth_first"})
        self.assertNotIn("collect_mode", facet)
        self.assertIsNone(self._facets({"max": {"field": "TMAX"}}, {"execution_hint": "bogus"}))


class TestBoundDefaults(unittest.TestCase):
    AGGS = {"w": {"date_histogram": {"field": "date", "calendar_interval": "1w"}}, "t": {"histogram": {"field": "TAVG", "interval": 10}}}

    def tearDown(self):
        from solrorbit.conversion.query import set_bound_defaults
        set_bound_defaults({})

    def test_without_defaults_the_bounds_are_markers(self):
        facets = _convert_aggregations_to_facets(self.AGGS)
        self.assertEqual("{{ date_range_start | default('REPLACE_WITH_START') }}", facets["w"]["start"])
        self.assertEqual("REPLACE_WITH_START", facets["t"]["start"])

    def test_a_workload_with_defaults_gets_its_data_range_as_the_default_of_each_parameter(self):
        from solrorbit.conversion.query import set_bound_defaults
        set_bound_defaults({"date_range_start": "1997-05-19T00:00:00Z", "date_range_end": "2017-01-01T00:00:00Z",
                            "TAVG_histogram_start": "-130", "TAVG_histogram_end": "3050"})
        facets = _convert_aggregations_to_facets(self.AGGS)
        self.assertEqual("{{ date_range_start | default('1997-05-19T00:00:00Z') }}", facets["w"]["start"])
        self.assertEqual("{{ TAVG_histogram_end | default('3050') }}", facets["t"]["end"])


    def test_the_workloads_whose_histograms_have_no_bounds_in_their_queries_carry_their_measured_data_range(self):
        from solrorbit.conversion.query import set_bound_defaults
        from solrorbit.conversion.workload_converter import _BOUND_DEFAULTS
        aggs = {"d": {"date_histogram": {"field": "date", "calendar_interval": "1h"}}, "n": {"histogram": {"field": "metrics.size", "interval": 100}}}
        set_bound_defaults(_BOUND_DEFAULTS["big5"])
        facets = _convert_aggregations_to_facets(aggs)
        self.assertEqual("{{ date_range_end | default('2023-01-13T02:00:00Z') }}", facets["d"]["end"])
        self.assertEqual("{{ metrics_size_histogram_start | default('1000') }}", facets["n"]["start"])
        for workload in ("clickbench", "http_logs", "nested", "pmc"):
            self.assertIn("date_range_start", _BOUND_DEFAULTS[workload])
            self.assertIn("date_range_end", _BOUND_DEFAULTS[workload])


class TestTopHitsOfTheWholeRequest(unittest.TestCase):
    BODY = {"size": 0, "query": {"range": {"station.elevation": {"gt": 1000}}},
            "aggs": {"last_temp": {"top_hits": {"size": 1, "sort": {"date": "desc"}, "stored_fields": "_none_", "docvalue_fields": ["TMAX"]}}}}

    def test_a_top_hits_outside_any_bucket_is_the_first_document_by_its_sort(self):
        from solrorbit.conversion.query import translate_to_solr_json_dsl
        result = translate_to_solr_json_dsl(self.BODY)
        self.assertEqual((1, "date desc", "id,date,TMAX"), (result["limit"], result["sort"], result["fields"]))
        self.assertNotIn("facet", result)

    def test_a_top_hits_beside_hits_or_another_aggregation_is_refused(self):
        from solrorbit.conversion.query import _translate_to_solr_json_dsl
        with self.assertRaises(Exception):
            _translate_to_solr_json_dsl(dict(self.BODY, size=10))
        with self.assertRaises(Exception):
            _translate_to_solr_json_dsl(dict(self.BODY, aggs=dict(self.BODY["aggs"], m={"max": {"field": "TMAX"}}, **{"x": {"top_hits": {"size": 1, "sort": {"date": "asc"}}}})))


class TestTopMetricsOfTheWholeRequest(unittest.TestCase):
    def test_a_top_metrics_outside_any_bucket_is_the_first_documents_by_its_sort(self):
        from solrorbit.conversion.query import translate_to_solr_json_dsl
        body = {"size": 0, "aggs": {"last": {"top_metrics": {"size": 3, "sort": {"date": "desc"}, "metrics": [{"field": "TMAX"}]}}}}
        result = translate_to_solr_json_dsl(body)
        self.assertEqual((3, "date desc", "id,date,TMAX"), (result["limit"], result["sort"], result["fields"]))


class TestFromTimeoutAndSource(unittest.TestCase):
    """`from`, `timeout` and `_source` of a search body: the hits to skip, the time allowed, the fields to return."""

    def _t(self, **extra):
        return translate_to_solr_json_dsl(dict({"query": {"match_all": {}}, "size": 5}, **extra), strict=True)

    def test_from_zero_adds_nothing_and_from_n_is_an_offset(self):
        self.assertNotIn("offset", self._t(**{"from": 0}))
        self.assertEqual(1000, self._t(**{"from": 1000})["offset"])

    def test_a_from_that_is_not_a_count_is_refused(self):
        from solrorbit.conversion.query import UntranslatableError
        for value in (-1, 1.5, "10", True):
            with self.assertRaises(UntranslatableError, msg=repr(value)):
                self._t(**{"from": value})

    def test_a_timeout_is_the_time_allowed_in_milliseconds(self):
        self.assertEqual({"timeAllowed": 60000}, self._t(timeout="1m")["params"])
        self.assertEqual({"timeAllowed": 500}, self._t(timeout="500ms")["params"])
        self.assertNotIn("params", self._t(timeout=-1))

    def test_a_timeout_that_is_not_a_duration_is_refused(self):
        from solrorbit.conversion.query import UntranslatableError
        for value in ("soon", "1.5s", "0s", 60):
            with self.assertRaises(UntranslatableError, msg=repr(value)):
                self._t(timeout=value)

    def test_source_includes_are_the_fields_returned(self):
        self.assertEqual("URL,CounterID", self._t(_source={"includes": ["URL", "CounterID"], "excludes": []})["fields"])
        self.assertEqual("URL", self._t(_source=["URL"])["fields"])
        self.assertNotIn("fields", self._t(_source=True))

    def test_a_source_that_is_not_a_plain_list_of_fields_is_refused(self):
        from solrorbit.conversion.query import UntranslatableError
        for value in (False, {"includes": ["a"], "excludes": ["b"]}, {"includes": ["a*"]}, {"includes": []}, "a"):
            with self.assertRaises(UntranslatableError, msg=repr(value)):
                self._t(_source=value)

    def test_a_source_next_to_a_top_level_top_hits_is_refused(self):
        from solrorbit.conversion.query import UntranslatableError
        body = {"size": 0, "query": {"match_all": {}}, "_source": ["a"],
                "aggs": {"t": {"top_hits": {"size": 1, "sort": [{"a": "asc"}], "_source": {"includes": ["b"]}}}}}
        with self.assertRaises(UntranslatableError):
            translate_to_solr_json_dsl(body, strict=True)


class TestBucketOptionsTheExplainWrites(unittest.TestCase):
    """OpenSearch's explain states a terms, multi_terms or composite aggregation with its defaults written out."""

    DEFAULTS = {"min_doc_count": 1, "shard_min_doc_count": 0, "show_term_doc_count_error": False,
                "order": [{"_count": "desc"}, {"_key": "asc"}]}

    def _t(self, aggs):
        return translate_to_solr_json_dsl({"size": 0, "query": {"match_all": {}}, "aggregations": aggs}, strict=True)["facet"]

    def _refused(self, aggs):
        from solrorbit.conversion.query import UntranslatableError
        with self.assertRaises(UntranslatableError):
            self._t(aggs)

    def test_a_terms_that_states_its_defaults_is_the_plain_terms(self):
        stated = self._t({"a": {"terms": dict({"field": "f", "size": 10}, **self.DEFAULTS)}})
        self.assertEqual(self._t({"a": {"terms": {"field": "f", "size": 10}}}), stated)
        self.assertNotIn("sort", stated["a"])

    def test_a_terms_ordered_by_a_metric_sorts_by_it(self):
        facet = self._t({"a": {"terms": {"field": "f", "size": 10, "order": [{"u": "desc"}, {"_key": "asc"}]},
                               "aggregations": {"u": {"cardinality": {"field": "g"}}}}})["a"]
        self.assertEqual({"u": "desc"}, facet["sort"])
        self.assertIn("u", facet["facet"])

    def test_an_order_by_something_that_is_no_metric_of_the_facet_is_refused(self):
        self._refused({"a": {"terms": {"field": "f", "order": [{"u": "desc"}, {"_key": "asc"}]}}})
        self._refused({"a": {"terms": {"field": "f", "order": [{"_count": "asc"}, {"_key": "asc"}]}}})
        self._refused({"a": {"terms": {"field": "f", "order": [{"u": "desc"}]},
                             "aggregations": {"u": {"cardinality": {"field": "g"}}}}})

    def test_a_setting_that_is_not_the_default_is_still_refused(self):
        for option in ({"min_doc_count": 2}, {"shard_min_doc_count": 3}, {"show_term_doc_count_error": True}):
            self._refused({"a": {"terms": dict({"field": "f"}, **option)}})
            self._refused({"a": {"multi_terms": dict({"terms": [{"field": "f"}, {"field": "g"}]}, **option)}})

    def test_a_multi_terms_that_states_its_defaults_is_the_plain_multi_terms(self):
        plain = self._t({"a": {"multi_terms": {"terms": [{"field": "f"}, {"field": "g"}], "size": 10}}})
        stated = self._t({"a": {"multi_terms": dict({"terms": [{"field": "f"}, {"field": "g", "value_type": "long"}], "size": 10},
                                                    **self.DEFAULTS)}})
        self.assertEqual(plain, stated)

    def test_a_multi_terms_ordered_by_a_metric_sorts_its_last_level(self):
        facet = self._t({"a": {"multi_terms": {"terms": [{"field": "f"}, {"field": "g"}], "size": 10,
                                               "order": [{"c": "desc"}, {"_key": "asc"}]},
                               "aggregations": {"c": {"value_count": {"field": "h"}}}}})["a"]
        last = facet["facet"]["t1"]
        self.assertEqual({"c": "desc"}, last["sort"])
        self.assertEqual("count desc", facet["sort"])

    def test_a_multi_terms_it_cannot_write_is_refused_and_not_kept_without_its_aggregation(self):
        self._refused({"a": {"multi_terms": {"terms": [{"field": "f"}, {"field": "g"}], "order": [{"_key": "desc"}]}}})
        self._refused({"a": {"multi_terms": {"terms": [{"field": "f"}, {"field": "g"}], "missing": 0}}})

    def test_a_composite_source_that_states_missing_bucket_false_is_the_plain_source(self):
        plain = self._t({"a": {"composite": {"size": 10, "sources": [{"x": {"terms": {"field": "f", "order": "asc"}}}]}}})
        stated = self._t({"a": {"composite": {"size": 10, "sources": [
            {"x": {"terms": {"field": "f", "missing_bucket": False, "order": "asc"}}}]}}})
        self.assertEqual(plain, stated)
        self._refused({"a": {"composite": {"size": 10, "sources": [{"x": {"terms": {"field": "f", "missing_bucket": True}}}]}}})


class TestSumOfAValueScript(unittest.TestCase):
    """clickbench sums `_value + N` of one field 89 times; the script must not be dropped and the missing value must add nothing."""

    def _t(self, conf):
        return translate_to_solr_json_dsl({"size": 0, "query": {"match_all": {}}, "aggregations": {"s": {"sum": conf}}}, strict=True)["facet"]["s"]

    def test_a_value_plus_n_is_a_sum_that_skips_a_document_without_a_value(self):
        script = {"lang": "painless", "source": "_value + 5"}
        self.assertEqual("sum(if(exists(ResolutionWidth),add(ResolutionWidth,5),0))", self._t({"field": "ResolutionWidth", "script": script}))

    def test_minus_times_and_a_decimal(self):
        for source, expected in (("_value - 2", "sub(a,2)"), ("_value*3", "mul(a,3)"), ("_value + 1.5", "add(a,1.5)")):
            self.assertEqual("sum(if(exists(a),%s,0))" % expected, self._t({"field": "a", "script": {"lang": "painless", "source": source}}))

    def test_other_scripts_and_other_aggregations_are_refused(self):
        from solrorbit.conversion.query import UntranslatableError
        for agg in ({"sum": {"field": "a", "script": {"source": "_value / 2"}}},
                    {"sum": {"field": "a", "script": {"source": "doc['b'].value"}}},
                    {"sum": {"script": {"source": "_value + 1"}}},
                    {"avg": {"field": "a", "script": {"source": "_value + 1"}}},
                    {"sum": {"field": "a", "missing": 0, "script": {"source": "_value + 1"}}},
                    {"sum": {"field": "a", "script": {"lang": "expression", "source": "_value + 1"}}}):
            with self.assertRaises(UntranslatableError, msg=str(agg)):
                translate_to_solr_json_dsl({"size": 0, "query": {"match_all": {}}, "aggregations": {"s": agg}}, strict=True)


class TestAWholeNumberWrittenWithADecimalPoint(unittest.TestCase):
    """`terms: {"TraficSourceID": [-1.0, 6.0]}` is what the explain writes for an integer field; `-1.0` is not an integer in Solr."""

    def test_terms_and_term_values_that_are_whole_numbers_lose_the_point(self):
        q = lambda n: translate_to_solr_json_dsl({"size": 0, "query": n}, strict=True)["query"]
        self.assertEqual(q({"terms": {"T": [-1.0, 6.0]}}), q({"terms": {"T": [-1, 6]}}))
        self.assertEqual(q({"term": {"T": 6.0}}), q({"term": {"T": 6}}))
        self.assertIn("2.5", q({"term": {"T": 2.5}}))


class TestPainlessScripts(unittest.TestCase):
    """The four Painless scripts of geonames become Lucene expressions that compute the same number."""

    STATIC = "Math.abs(Math.log(Math.abs((int)((List)doc.population).get(0)) + 1) + (double)(doc.location.lon) * (double)(doc.location.lat))/_score"
    DYNAMIC = "Math.abs(Math.log(Math.abs(doc['population'].value) + 1) + doc['location'].lon * doc['location'].lat)/_score"
    GAUSS = "decayGeoGauss(params.origin, params.scale, params.offset, params.decay, doc['location'].value)"
    GAUSS_PARAMS = {"origin": "52.37, 4.8951", "scale": "500km", "offset": "0km", "decay": 0.1}

    def test_an_integer_cast_is_carried_over_a_field_of_an_integer_type_only(self):
        from solrorbit.conversion.expressions import _painless_to_expression
        self.assertIsNotNone(_painless_to_expression("(int)doc['population'].value * 2"))
        self.assertIsNone(_painless_to_expression("(int)doc['price'].value * 2"))  # a double: the cast truncates it
        self.assertIsNone(_painless_to_expression("(int)doc['unknown'].value * 2"))

    def test_a_decimal_literal_elsewhere_does_not_license_an_integer_division(self):
        from solrorbit.conversion.expressions import _painless_to_expression
        for source in ("doc['population'].value / doc['a'].value + 0.5", "(doc['population'].value + 1) / 2 * 1.0"):
            self.assertIsNone(_painless_to_expression(source), source)
        for source in ("doc['population'].value / 2.0", "1.0 / doc['population'].value", "(double)doc['population'].value / 3"):
            self.assertIsNotNone(_painless_to_expression(source), source)

    def test_integer_arithmetic_of_painless_is_not_carried_over_as_floating_point(self):
        from solrorbit.conversion.expressions import _painless_to_expression
        for source in ("doc['a'].value / 3", "doc['a'].value % 2", "(int)(doc['a'].value / 3.0)", "1 / 3 * doc['a'].value",
                       "(long)(Math.log(doc['a'].value))"):
            self.assertIsNone(_painless_to_expression(source), source)
        for source in ("doc['a'].value / 3.0", "(double)doc['a'].value / 3", "(int)doc['a'].value * 2", "doc['a'].value * 2 / _score"):
            self.assertIsNotNone(_painless_to_expression(source), source)

    def setUp(self):
        from solrorbit.conversion import workload_converter as wc
        self.wc = wc
        state_module.expression_functions.clear()
        state_module.expression_geo_fields.clear()
        state_module.conversion_setup["collection"] = "geonames"
        state_module.solr_field_types.clear()
        state_module.solr_field_types.update({("geonames", "population"): "plong", ("geonames", "a"): "plong", ("geonames", "price"): "pdouble"})

    def tearDown(self):
        state_module.expression_functions.clear()
        state_module.expression_geo_fields.clear()
        state_module.conversion_setup["collection"] = None

    def _expression(self, source, params=None):
        text = _painless_to_expression(source, params)
        return text and _lucene_expression(text)[0]

    def test_static_and_dynamic_typing_give_the_same_expression(self):
        self.assertEqual("abs(ln(abs($1) + 1) + $2 * $3)", self._expression(self.DYNAMIC))
        # the casts and the list access are gone; what they left behind are redundant parentheses
        self.assertEqual("abs(ln(abs(($1)) + 1) + ($2) * ($3))", self._expression(self.STATIC))

    def test_math_log10_and_arithmetic(self):
        self.assertEqual("log10($1 * 1.2 + 2)", self._expression("Math.log10(doc['population'].value * 1.2 + 2)"))

    def test_decay_geo_gauss_is_written_out_with_meters(self):
        # exp(0.5 * d^2 / scaling) with scaling = 0.5 * scale^2 / ln(decay), d = max(0, distance - offset), in meters
        self.assertEqual("exp(pow(max(0, haversinMeters(52.37, 4.8951, $1, $2) - 0.0), 2) * ln(0.1) / 250000000000.0)",
                         self._expression(self.GAUSS, self.GAUSS_PARAMS))

    def test_scripts_beyond_the_numeric_subset_are_refused(self):
        for source in ("for (int i = 0; i < 3; i++) { }", "Math.random()", "def x = doc['a'].value; x", "new int[3]",
                       "doc['a'].value; return 1", "params.missing + 1"):
            self.assertIsNone(_painless_to_expression(source, {}), source)

    def test_a_gauss_call_with_an_unreadable_distance_or_decay_is_refused(self):
        for params in (dict(self.GAUSS_PARAMS, scale="5 parsecs"), dict(self.GAUSS_PARAMS, decay=1.5),
                       dict(self.GAUSS_PARAMS, origin="not,a point"), {k: v for k, v in self.GAUSS_PARAMS.items() if k != "scale"}):
            self.assertIsNone(_painless_to_expression(self.GAUSS, params), params)

    def test_dividing_by_the_score_of_match_all_is_dividing_by_one(self):
        self.assertEqual("$1", _lucene_expression("doc['a'].value / _score")[0])
        self.assertEqual("$1", _lucene_expression("doc['a'].value * _score")[0])

    def _convert(self, query, name="op"):
        op = {"name": name, "operation-type": "search", "body": {"query": query}}
        kept = convert_operation(op, [], [], "", "")
        return kept, op

    def test_a_function_score_with_a_painless_script_becomes_a_registered_function(self):
        kept, op = self._convert({"function_score": {"query": {"match_all": {}}, "functions": [
            {"script_score": {"script": {"source": self.DYNAMIC, "lang": "painless"}}}]}}, "painless_dynamic")
        self.assertTrue(kept)
        self.assertEqual("{!func}custom_func_painless_dynamic(population,location_lon,location_lat)", op["body"]["query"])
        self.assertEqual(["location"], state_module.expression_geo_fields)

    def test_a_script_score_query_without_a_lang_is_painless_and_replaces_the_score(self):
        kept, op = self._convert({"script_score": {"query": {"match_all": {}}, "script": {"source": "Math.log10(doc['population'].value * 1.2 + 2)"}}}, "fv")
        self.assertTrue(kept)
        self.assertEqual("{!func}custom_func_fv(population)", op["body"]["query"])

    def test_a_script_with_params_is_converted_and_one_it_cannot_carry_is_left_out(self):
        kept, op = self._convert({"script_score": {"query": {"match_all": {}}, "script": {
            "source": self.GAUSS, "params": self.GAUSS_PARAMS}}}, "gauss")
        self.assertTrue(kept)
        self.assertEqual("{!func}custom_func_gauss(location_lat,location_lon)", op["body"]["query"])
        _, op = self._convert({"script_score": {"query": {"match_all": {}}, "script": {"source": "Math.random()"}}}, "random")
        self.assertNotIn("custom_func", op["body"]["query"])


class TestUnparseableOperationsFile(unittest.TestCase):
    SEARCH = """{
  "name": "s",
  "operation-type": "search",
  "index": "{{ index_name }}",
  {%% if x is defined %%}"size": 1,{%% endif %%}
  "body": {"query": %s}
}"""

    def _run(self, query):
        import tempfile
        from solrorbit.conversion.workload_converter import _process_collected_files
        with tempfile.TemporaryDirectory() as src, tempfile.TemporaryDirectory() as out:
            os.makedirs(os.path.join(src, "operations"))
            with open(os.path.join(src, "operations", "o.json"), "w", encoding="utf-8") as f:
                f.write(self.SEARCH % query)
            issues = []
            _process_collected_files(src, out, issues, [])
            return issues

    def test_an_opensearch_search_that_cannot_be_parsed_stops_the_conversion(self):
        with self.assertRaises(ValueError) as caught:
            self._run('{"match": {"text": "a b"}}')
        self.assertIn("--workload-params", str(caught.exception))

    def test_a_file_converted_as_text_is_not_reported_as_copied(self):
        from unittest import mock as patching
        with patching.patch.object(convert_module, "convert_operations_text", lambda raw, issues, skipped: raw.replace('"s"', '"t"')):
            issues = self._run('"text:a"')
        self.assertTrue(any("converted as text" in i for i in issues))
        self.assertFalse(any("copied verbatim" in i for i in issues))

    def test_a_file_without_such_a_search_is_still_copied(self):
        issues = self._run('"text:a"')
        self.assertTrue(any("copied verbatim" in i for i in issues))


class TestBodyFileOutsideTheWorkload(unittest.TestCase):
    def test_a_body_file_that_leaves_the_workload_is_not_written_outside_the_output(self):
        from solrorbit.conversion import operations
        with tempfile.TemporaryDirectory() as tmp:
            source, output = os.path.join(tmp, "a", "src"), os.path.join(tmp, "b", "out")
            os.makedirs(source)
            os.makedirs(output)
            victim = os.path.join(tmp, "a", "victim.json")
            with open(victim, "w", encoding="utf-8") as f:
                json.dump({"query": {"match_all": {}}}, f)
            op = {"name": "s", "operation-type": "search", "body-params": {"body": "../victim.json"}}
            skipped = []
            kept = operations.convert_operation(op, [], skipped, source, output)
            self.assertFalse(kept)
            self.assertFalse(os.path.exists(os.path.join(tmp, "b", "victim.json")))
        self.assertIn("body file not read", skipped[0])

    def test_without_the_folders_of_the_workload_nothing_is_read_or_written(self):
        from solrorbit.conversion import operations
        with tempfile.TemporaryDirectory() as tmp:
            here = os.getcwd()
            os.chdir(tmp)
            try:
                with open("body.json", "w", encoding="utf-8") as f:
                    json.dump({"query": {"match_all": {}}}, f)
                op = {"name": "s", "operation-type": "search", "body-params": {"body": "body.json"}}
                kept = operations.convert_operation(op, [], [], "", "")
                with open("body.json", encoding="utf-8") as f:
                    left = json.load(f)
            finally:
                os.chdir(here)
        self.assertFalse(kept)
        self.assertEqual({"query": {"match_all": {}}}, left)
