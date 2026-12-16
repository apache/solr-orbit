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

"""Unit tests for solrorbit/conversion/workload_converter.py"""

import json
import jinja2
import math
import os
import re
import tempfile
import unittest

from solrorbit.conversion import workload_converter as convert_module
from solrorbit.conversion.workload_converter import (
    CONVERTED_MARKER,
    _parse_jinja_fragment,
    _serialise_jinja_fragment,
    _convert_merge_wait,
    _convert_merge_wait_text,
    _convert_operations_text,
    _convert_operation,
    _excluded_operations,
    _remove_excluded_tasks,
    _generate_configset,
    _declares_index_sort,
    _setup_operation,
    _sort_indexes,
    convert_opensearch_workload,
    detect_workload_format_from_file,
    is_already_converted,
)
from solrorbit.conversion.query import (
    UntranslatableError,
    set_nested_fields_present,
    set_nested_leaf_types,
    set_search_pipelines,
    set_unanalysed_fields,
    take_translation_notes,
    translate_to_solr_json_dsl,
    _convert_aggregations_to_facets,
    _calendar_interval_to_solr_gap,
    _date_histogram_gap,
    _fixed_interval_to_solr_gap,
)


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
            self.assertIn('"collection": "my-index"', out)
            self.assertNotIn('"index"', out)

    def test_renames_indices_to_collections(self):
        with tempfile.TemporaryDirectory() as src, tempfile.TemporaryDirectory() as dst:
            self._make_source_workload(src, {
                "indices": [{"name": "my-index"}],
                "challenges": [],
            })
            result = convert_opensearch_workload(src, dst)
            self.assertEqual(0, len(result["issues"]))

            with open(os.path.join(dst, "workload.json")) as f:
                out = json.load(f)
            self.assertIn("collections", out)
            self.assertNotIn("indices", out)
            self.assertEqual("my-index", out["collections"][0]["name"])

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


class TestOperationNamesUseSolrTerms(unittest.TestCase):
    """The names of an OpenSearch feature in an operation name become what Solr calls it, with every reference."""

    def _convert(self, operations, schedule, extra_files=None):
        src, dst = tempfile.mkdtemp(), tempfile.mkdtemp()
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
        src, dst = tempfile.mkdtemp(), tempfile.mkdtemp()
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
        from solrorbit.conversion.workload_converter import _rename_operation_references
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "workload.json")
            with open(path, "w") as f:
                f.write('{"operation": "scroll", "operation-type": "scroll-search"}')
            _rename_operation_references(tmp, {"scroll": "cursor_pagination"})
            with open(path) as f:
                self.assertEqual('{"operation": "cursor_pagination", "operation-type": "scroll-search"}', f.read())


class TestRenameReachesOnlyReferences(unittest.TestCase):
    def _rename(self, files, renames):
        from solrorbit.conversion.workload_converter import _rename_operation_references
        with tempfile.TemporaryDirectory() as tmp:
            for name, text in files.items():
                with open(os.path.join(tmp, name), "w") as f:
                    f.write(text)
            _rename_operation_references(tmp, renames)
            return {name: open(os.path.join(tmp, name)).read() for name in files}

    def test_a_field_or_a_term_with_the_same_spelling_is_left_alone(self):
        written = self._rename({
            "default.json": '{"name": "scroll", "operation-type": "search", "body": {"query": "scroll_id:abc AND title:scroll"}},'
                            '{"term": {"scroll_id": "abc"}, "match": {"title": "scroll"}}',
            "procedure.json": '{"operation": "scroll", "iterations": {{ scroll_iterations or iterations | default(5) }}}'},
            {"scroll": "cursor_pagination"})
        self.assertIn('"name": "cursor_pagination"', written["default.json"])
        self.assertIn('scroll_id:abc AND title:scroll', written["default.json"])
        self.assertIn('{"term": {"scroll_id": "abc"}, "match": {"title": "scroll"}}', written["default.json"])
        self.assertIn('"operation": "cursor_pagination"', written["procedure.json"])
        self.assertIn("{{ cursor_pagination_iterations or iterations", written["procedure.json"])

    def test_the_keys_a_workload_py_registers_are_renamed_and_its_other_strings_are_not(self):
        written = self._rename({"workload.py": 'register("scroll", f)\nregister("scroll_foo", g)\nx = "a scroll here"\ny = "scroll_id"\n'},
                               {"scroll": "cursor_pagination"})["workload.py"]
        self.assertIn('register("cursor_pagination", f)', written)
        self.assertIn('register("cursor_pagination_foo", g)', written)
        self.assertIn('x = "a scroll here"', written)
        self.assertIn('"cursor_pagination_id"', written)  # a literal that starts with <name>_ is renamed as a key would be

    def test_a_refresh_task_with_an_index_names_a_collection_after_the_conversion(self):
        from solrorbit.conversion.workload_converter import _setup_in_place
        tasks = [{"operation": "refresh", "index": "a"}, {"operation": {"operation-type": "refresh", "index": "b"}}]
        _setup_in_place(tasks)
        self.assertEqual({"operation": "commit", "collection": "a"}, tasks[0])
        self.assertEqual({"operation": {"operation-type": "commit", "collection": "b"}}, tasks[1])
class TestWorkloadPyTodos(unittest.TestCase):
    """The sources a copied workload.py registers are marked in the file and listed in CONVERTED.md."""

    WORKLOAD_PY = ("import random\n\n\n"
                   "def register(registry):\n"
                   "    registry.register_param_source(\"terms-source\", TermsSource)\n"
                   "    registry.register_standard_value_source(\"range\", \"total_amount\", total_amount)\n"
                   "    registry.register_standard_value_source(\"auto_histo\", \"when\", when)\n"
                   "    registry.register_runner(\"delete-snapshot\", delete_snapshot, async_runner=True)\n")

    def _todos(self, text, skipped=()):
        from solrorbit.conversion.workload_converter import _workload_py_todos
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "workload.py")
            if text is not None:
                with open(path, "w") as f:
                    f.write(text)
            todos = _workload_py_todos(tmp, list(skipped))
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
        from solrorbit.conversion.workload_converter import _workload_py_todos
        _, written = self._todos(self.WORKLOAD_PY)
        self.assertTrue(all(line.startswith("    # TODO(solr-orbit)") for line in written.split("\n") if "TODO" in line))
        with tempfile.TemporaryDirectory() as tmp:
            with open(os.path.join(tmp, "workload.py"), "w") as f:
                f.write(written)
            again = _workload_py_todos(tmp, [])
            self.assertEqual(written, open(os.path.join(tmp, "workload.py")).read())
            self.assertEqual(4, len(again))

    def test_a_source_of_a_left_out_operation_says_to_remove_it(self):
        todos, _ = self._todos(self.WORKLOAD_PY, skipped=["auto_histo (auto_date_histogram)", "delete-snapshot"])
        hints = {call.split("(")[1].split(",")[0].strip("'"): hint for _, call, hint in todos}
        self.assertIn("remove this line", hints["auto_histo"])
        self.assertIn("remove this line", hints["delete-snapshot"])
        self.assertNotIn("remove this line", hints["range"])

    def test_a_workload_py_whose_every_source_belongs_to_a_left_out_operation_is_not_copied(self):
        from solrorbit.conversion.workload_converter import _workload_py_todos
        text = ("def put_settings(es, params):\n    es.cluster.put_settings(body=params[\"body\"])\n\n\n"
                "def register(registry):\n    registry.register_runner(\"put-settings\", put_settings)\n")
        with tempfile.TemporaryDirectory() as tmp:
            with open(os.path.join(tmp, "workload.py"), "w") as f:
                f.write(text)
            issues = []
            todos = _workload_py_todos(tmp, ["put-settings (type: put-settings)"], issues)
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
        src, dst = tempfile.mkdtemp(), tempfile.mkdtemp()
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


class TestOperationNamesUseFacet(unittest.TestCase):
    """Operations named with the token `agg` are renamed to `facet`, and so is every reference to them."""

    def _convert(self, files):
        src, dst = tempfile.mkdtemp(), tempfile.mkdtemp()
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
                          "facet": {"sig": {"type": "terms", "field": "alternatenames", "sort": "relatedness desc",
                                            "facet": {"relatedness": "relatedness($fore,$back)"}}},
                          "params": {"fore": "alternatenames:street", "back": "*:*"}}, body)

    def test_significant_terms_under_a_terms_aggregation_is_a_nested_relatedness_facet(self):
        body = translate_to_solr_json_dsl({"size": 0, "query": {"match": {"message": "x"}}, "aggs": {
            "streams": {"terms": {"field": "aws.cloudwatch.log_stream", "size": 10},
                        "aggs": {"sig": {"significant_terms": {"field": "process.name"}}}}}})
        self.assertEqual({"type": "terms", "field": "aws_cloudwatch_log_stream", "limit": 10,
                          "facet": {"sig": {"type": "terms", "field": "process_name", "sort": "relatedness desc",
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
        self.assertEqual({"type": "terms", "field": "country"}, body["facet"]["c"])

    def test_a_stated_size_becomes_the_limit(self):
        body = translate_to_solr_json_dsl({"size": 0, "aggs": {"c": {"terms": {"field": "country", "size": 50000}}}})
        self.assertEqual(50000, body["facet"]["c"]["limit"])

    def test_a_stated_size_of_ten_is_kept(self):
        body = translate_to_solr_json_dsl({"size": 0, "aggs": {"c": {"terms": {"field": "country", "size": 10}}}})
        self.assertEqual(10, body["facet"]["c"]["limit"])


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


class TestQueryString(unittest.TestCase):
    def test_a_query_string_keeps_its_text_and_searches_every_field_for_a_bare_term(self):
        body = translate_to_solr_json_dsl({"query": {"query_string": {"query": "message: monkey jackal bear"}}})
        self.assertEqual("(message: monkey jackal bear)", body["query"])
        self.assertEqual("_text_", body["params"]["df"])

    def test_a_query_string_inside_a_bool_is_one_required_clause(self):
        body = translate_to_solr_json_dsl({"query": {"bool": {"must": [
            {"term": {"process.name": "kernel"}},
            {"query_string": {"query": "message: monkey jackal bear"}}]}}})
        self.assertEqual("+(process_name:kernel) +((message: monkey jackal bear))", body["query"])
        self.assertEqual("_text_", body["params"]["df"])

    def test_a_request_without_a_query_string_gets_no_default_field(self):
        self.assertNotIn("params", translate_to_solr_json_dsl({"query": {"match": {"message": "monkey"}}}))

    def test_a_setting_that_changes_the_answer_is_not_translated(self):
        for conf in ({"query": "a b", "default_operator": "AND"}, {"query": "a", "fields": ["message"]},
                     {"query": "agent.name:x"}, {"query": "a", "default_field": "message"}):
            with self.assertLogs("solrorbit.conversion.query", level="WARNING"):
                self.assertEqual("*:*", translate_to_solr_json_dsl({"query": {"query_string": conf}})["query"])


class TestCollapse(unittest.TestCase):
    def test_collapse_becomes_grouping_on_the_field(self):
        body = translate_to_solr_json_dsl({"query": {"match_all": {}}, "collapse": {"field": "host.name"}, "size": 10})
        self.assertEqual({"group": "true", "group.field": "host_name"}, body["params"])
        self.assertEqual(10, body["limit"])

    def test_a_request_without_collapse_is_not_grouped(self):
        self.assertNotIn("params", translate_to_solr_json_dsl({"query": {"match_all": {}}}))

    def test_a_collapse_with_inner_hits_is_not_translated_and_says_so(self):
        with self.assertLogs("solrorbit.conversion.query", level="WARNING"):
            body = translate_to_solr_json_dsl({"query": {"match_all": {}}, "collapse": {"field": "f", "inner_hits": {"name": "x"}}})
        self.assertNotIn("params", body)

    def test_in_strict_mode_a_collapse_with_inner_hits_leaves_the_operation_out(self):
        from solrorbit.conversion.query import UntranslatableError
        with self.assertRaises(UntranslatableError):
            translate_to_solr_json_dsl({"query": {"match_all": {}}, "collapse": {"field": "f", "inner_hits": {"name": "x"}}}, strict=True)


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
                                                            "refine": True, "limit": 5}}}}},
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


class TestIndexNameParameter(unittest.TestCase):
    def _convert(self, files):
        with tempfile.TemporaryDirectory() as src, tempfile.TemporaryDirectory() as dst:
            with open(os.path.join(src, "workload.json"), "w") as f:
                json.dump({"indices": [], "operations": [], "test_procedures": []}, f)
            for name, text in files.items():
                with open(os.path.join(src, name), "w") as f:
                    f.write(text)
            result = convert_opensearch_workload(src, dst)
            out = {}
            for name in files:
                with open(os.path.join(dst, name)) as f:
                    out[name] = f.read()
            with open(os.path.join(dst, "CONVERTED.md")) as f:
                out["CONVERTED.md"] = f.read()
            return out, result

    def test_the_parameter_is_renamed_in_json_and_markdown(self):
        out, _ = self._convert({"setup.json": '{% with index_name="big5" %}{"collection": "{{ index_name | default(\'big5\') }}"}{% endwith %}',
                                "README.md": "* `index_name` (default: big5)"})
        self.assertEqual('{% with collection_name="big5" %}{"collection": "{{ collection_name | default(\'big5\') }}"}{% endwith %}', out["setup.json"])
        self.assertEqual("* `collection_name` (default: big5)", out["README.md"])
        self.assertIn("renamed collection_name", out["CONVERTED.md"])

    def test_a_longer_name_that_contains_it_is_left_alone(self):
        out, _ = self._convert({"setup.json": '{"a": "{{ my_index_name }}", "b": "{{ index_name_prefix }}", "c": "{{ index_name }}"}'})
        self.assertEqual('{"a": "{{ my_index_name }}", "b": "{{ index_name_prefix }}", "c": "{{ collection_name }}"}', out["setup.json"])

    def test_a_python_file_that_mentions_it_is_reported_and_not_rewritten(self):
        out, _ = self._convert({"workload.py": "def f(params):\n    return params['index_name']\n"})
        self.assertEqual("def f(params):\n    return params['index_name']\n", out["workload.py"])
        self.assertIn("workload.py mentions index_name", out["CONVERTED.md"])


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


class TestFilterGlobalAndPostFilter(unittest.TestCase):
    def test_a_filter_aggregation_is_a_query_facet_with_its_sub_aggregations(self):
        body = translate_to_solr_json_dsl({"size": 0, "aggs": {"a": {"filter": {"term": {"cloud.region": "us-east-1"}},
                                                                    "aggs": {"m": {"avg": {"field": "metrics.size"}}}}}})
        self.assertEqual({"type": "query", "q": "cloud_region:us\\-east\\-1", "facet": {"m": "avg(metrics_size)"}}, body["facet"]["a"])

    def test_filters_become_one_query_facet_per_name(self):
        body = translate_to_solr_json_dsl({"size": 0, "aggs": {"a": {"filters": {"filters": {
            "east": {"term": {"cloud.region": "us-east-1"}}, "west": {"term": {"cloud.region": "us-west-2"}}}}}}})
        self.assertEqual({"a_east": {"type": "query", "q": "cloud_region:us\\-east\\-1"},
                          "a_west": {"type": "query", "q": "cloud_region:us\\-west\\-2"}}, body["facet"])

    def test_anonymous_filters_and_other_bucket_are_not_translated(self):
        for conf in ({"filters": [{"term": {"a": "b"}}]}, {"filters": {"x": {"term": {"a": "b"}}}, "other_bucket": True}):
            with self.assertLogs("solrorbit.conversion.query", level="WARNING"):
                self.assertNotIn("facet", translate_to_solr_json_dsl({"aggs": {"a": {"filters": conf}}}))

    def test_a_global_aggregation_leaves_the_query_and_its_filters_through_a_tag(self):
        body = translate_to_solr_json_dsl({"query": {"bool": {"must": {"match": {"message": "monkey"}}, "filter": {"term": {"process.name": "kernel"}}}},
                                           "aggs": {"all": {"global": {}, "aggs": {"t": {"avg": {"field": "metrics.size"}}}}}})
        self.assertTrue(body["query"].startswith("{!tag=q}"))
        self.assertEqual(["{!tag=q}process_name:kernel"], body["filter"])
        self.assertEqual({"type": "query", "q": "*:*", "domain": {"excludeTags": ["q", "pf"]}, "facet": {"t": "avg(metrics_size)"}}, body["facet"]["all"])

    def test_a_request_without_global_is_not_tagged(self):
        body = translate_to_solr_json_dsl({"query": {"match": {"message": "monkey"}}, "aggs": {"t": {"avg": {"field": "metrics.size"}}}})
        self.assertEqual("message:monkey", body["query"])

    def test_a_post_filter_narrows_the_hits_and_not_the_aggregations(self):
        body = translate_to_solr_json_dsl({"query": {"match": {"message": "monkey"}}, "post_filter": {"term": {"cloud.region": "sa-east-1"}},
                                           "aggs": {"by": {"terms": {"field": "cloud.region"}}, "m": {"avg": {"field": "metrics.size"}}}})
        self.assertEqual(["{!tag=pf}cloud_region:sa\\-east\\-1"], body["filter"])
        self.assertEqual({"excludeTags": ["pf"]}, body["facet"]["by"]["domain"])
        self.assertEqual({"type": "query", "q": "*:*", "domain": {"excludeTags": ["pf"]}, "facet": {"value": "avg(metrics_size)"}}, body["facet"]["m"])

    def test_a_post_filter_without_aggregations_is_just_a_tagged_filter(self):
        body = translate_to_solr_json_dsl({"query": {"match_all": {}}, "post_filter": {"term": {"a": "b"}}})
        self.assertEqual(["{!tag=pf}a:b"], body["filter"])
        self.assertNotIn("facet", body)


class TestSpanIntervalsMinScoreAdjacency(unittest.TestCase):
    NEAR = {"span_near": {"clauses": [{"span_term": {"message": "monkey"}}, {"span_term": {"message": "jackal"}}], "slop": 10, "in_order": False}}

    def test_span_near_is_an_xmlparser_clause_in_a_nested_query(self):
        body = translate_to_solr_json_dsl({"query": self.NEAR})
        self.assertEqual("_query_:\"{!xmlparser}<SpanNear slop='10' inOrder='false'><SpanTerm fieldName='message'>monkey</SpanTerm>"
                         "<SpanTerm fieldName='message'>jackal</SpanTerm></SpanNear>\"", body["query"])

    def test_in_order_defaults_to_true_and_nested_span_near_is_carried(self):
        inner = {"span_near": {"clauses": [{"span_term": {"a": "x"}}, {"span_term": {"a": "y"}}], "slop": 0}}
        body = translate_to_solr_json_dsl({"query": {"span_near": {"clauses": [inner, {"span_term": {"a": "z"}}], "slop": 2}}})
        self.assertIn("<SpanNear slop='2' inOrder='true'><SpanNear slop='0' inOrder='true'>", body["query"])

    def test_a_span_clause_that_is_not_carried_is_not_translated(self):
        for node in ({"span_near": {"clauses": [{"span_term": {"a": "x"}}, {"span_first": {}}], "slop": 1}},
                     {"span_near": {"clauses": [{"span_term": {"a": "x"}}, {"span_term": {"a": "y"}}], "slop": -1}},
                     {"span_near": {"clauses": [{"span_term": {"a": "x"}}], "slop": 1}},
                     {"span_near": {"clauses": [{"span_term": {"a": "x"}}, {"span_term": {"a": "y"}}], "slop": 1, "boost": 2}}):
            with self.assertLogs("solrorbit.conversion.query", level="WARNING"):
                self.assertEqual("*:*", translate_to_solr_json_dsl({"query": node})["query"], node)

    def test_intervals_keeps_its_json_in_a_nested_query_with_the_field_as_df(self):
        spec = {"all_of": {"ordered": True, "intervals": [{"match": {"query": "monkey"}}, {"match": {"query": "rabbit"}}]}}
        body = translate_to_solr_json_dsl({"query": {"intervals": {"message": spec}}})
        self.assertTrue(body["query"].startswith('_query_:"{!intervals df=message}{\\"all_of\\":{\\"ordered\\":true,'), body["query"])

    def test_an_intervals_rule_that_was_not_compared_is_not_translated(self):
        for spec in ({"prefix": {"prefix": "mon"}}, {"any_of": {"intervals": [{"match": {"query": "a"}}]}},
                     {"match": {"query": "a", "analyzer": "keyword"}}, {"all_of": {"intervals": [{"match": {"query": "a"}}], "filter": {}}}):
            with self.assertLogs("solrorbit.conversion.query", level="WARNING"):
                self.assertEqual("*:*", translate_to_solr_json_dsl({"query": {"intervals": {"message": spec}}})["query"], spec)

    def test_min_score_is_a_filter_on_the_score_of_the_query(self):
        body = translate_to_solr_json_dsl({"min_score": 0.5, "query": {"match": {"message": "monkey"}}})
        self.assertEqual(["{!frange l=0.5}query($q)"], body["filter"])

    def test_a_request_without_min_score_gets_no_score_filter(self):
        self.assertNotIn("filter", translate_to_solr_json_dsl({"query": {"match": {"message": "monkey"}}}))

    def test_adjacency_matrix_is_one_facet_per_filter_and_one_per_sorted_pair(self):
        filters = {"west": {"term": {"cloud.region": "us-west-2"}}, "east": {"term": {"cloud.region": "us-east-1"}},
                   "kernel": {"term": {"process.name": "kernel"}}}
        facets = translate_to_solr_json_dsl({"size": 0, "aggs": {"a": {"adjacency_matrix": {"filters": filters}}}})["facet"]
        self.assertEqual(["a_east", "a_east&kernel", "a_east&west", "a_kernel", "a_kernel&west", "a_west"], sorted(facets))
        self.assertEqual("(cloud_region:us\\-east\\-1) AND (process_name:kernel)", facets["a_east&kernel"]["q"])

    def test_adjacency_matrix_with_a_separator_or_one_filter_is_not_translated(self):
        for conf in ({"filters": {"a": {"term": {"x": "y"}}, "b": {"term": {"x": "z"}}}, "separator": "|"}, {"filters": {"a": {"term": {"x": "y"}}}}):
            with self.assertLogs("solrorbit.conversion.query", level="WARNING"):
                self.assertNotIn("facet", translate_to_solr_json_dsl({"aggs": {"a": {"adjacency_matrix": conf}}}))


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
        self.assertEqual("sum(mul(metrics_size,metrics_size))", facets["m_sum2_metrics_size"])
        self.assertEqual("sum(mul(metrics_size,mul(metrics_size,metrics_size)))", facets["m_sum3_metrics_size"])
        self.assertEqual("sum(mul(mul(metrics_tmin,metrics_tmin),mul(metrics_tmin,metrics_tmin)))", facets["m_sum4_metrics_tmin"])
        self.assertEqual("sum(mul(metrics_size,metrics_tmin))", facets["m_sumprod_metrics_size_metrics_tmin"])
        self.assertEqual(1 + 2 * 4 + 1, len(facets))
        self.assertTrue(any("every document is assumed" in n for n in take_translation_notes()))

    def test_matrix_stats_with_a_mode_or_no_fields_is_not_translated(self):
        for conf in ({"fields": ["a", "b"], "mode": "max"}, {"fields": []}, {"fields": ["a", "a"]}, {}):
            with self.assertLogs("solrorbit.conversion.query", level="WARNING"):
                self.assertEqual({}, _convert_aggregations_to_facets({"m": {"matrix_stats": conf}}), conf)


class TestPluginAndGrpcOperationsAreLeftOut(unittest.TestCase):
    def _convert(self, op):
        from solrorbit.conversion import workload_converter as wc
        wc._excluded_operations.clear()
        skipped = []
        kept = _convert_operation(op, [], skipped, "", "")
        return kept, skipped, wc._excluded_operations

    def test_a_ppl_request_is_left_out_with_the_reason(self):
        kept, skipped, excluded = self._convert({"name": "ppl-term", "operation-type": "raw-request", "path": "/_plugins/_ppl",
                                                 "method": "POST", "body": {"query": "source = x | head 10"}})
        self.assertFalse(kept)
        self.assertEqual(1, len(skipped))
        self.assertIn("PPL", excluded["ppl-term"])

    def test_another_raw_request_is_kept(self):
        kept, skipped, _ = self._convert({"name": "ping", "operation-type": "raw-request", "path": "/", "method": "GET"})
        self.assertTrue(kept)
        self.assertEqual([], skipped)

    def test_a_grpc_operation_is_left_out_with_the_reason(self):
        for op_type in ("proto-bulk", "proto-search"):
            kept, _, excluded = self._convert({"name": "grpc-" + op_type, "operation-type": op_type})
            self.assertFalse(kept, op_type)
            self.assertIn("gRPC", excluded["grpc-" + op_type])


class TestAProcedureWhoseTasksAreAllLeftOutGoesToo(unittest.TestCase):
    def test_the_procedure_and_the_file_it_collected_disappear_and_the_workload_still_parses(self):
        with tempfile.TemporaryDirectory() as src, tempfile.TemporaryDirectory() as dst:
            os.makedirs(os.path.join(src, "test_procedures", "grpc"))
            with open(os.path.join(src, "workload.json"), "w") as f:
                f.write('{"version": 2, "indices": [], "operations": [{"name": "match-all", "operation-type": "search", "body": {"query": {"match_all": {}}}},'
                        '{"name": "grpc-match-all", "operation-type": "proto-search", "body": {}}],'
                        ' "test_procedures": [{{ benchmark.collect(parts="test_procedures/*.json") }}]}')
            with open(os.path.join(src, "test_procedures", "default.json"), "w") as f:
                f.write('{"name": "main", "default": true, "schedule": [{"operation": "match-all"}]},\n'
                        '{"name": "grpc-main", "schedule": [{{ benchmark.collect(parts="grpc/grpc-schedule.json") }}]}')
            with open(os.path.join(src, "test_procedures", "grpc", "grpc-schedule.json"), "w") as f:
                f.write('{"operation": "grpc-match-all"}')
            result = convert_opensearch_workload(src, dst)
            with open(os.path.join(dst, "test_procedures", "default.json")) as f:
                text = f.read()
            self.assertIn('"name": "main"', text)
            self.assertNotIn("grpc-main", text)
            self.assertFalse(os.path.exists(os.path.join(dst, "test_procedures", "grpc", "grpc-schedule.json")))
            self.assertTrue(any("grpc-main" in i and "left out" in i for i in result["issues"]), result["issues"])
            self.assertEqual("main", json.loads("[" + re.sub(r"\{\{.*?\}\}", "", text) + "]")[0]["name"])


class TestFilesOfLeftOutOperationsAreNotCopied(unittest.TestCase):
    """What only an operation that is left out uses (its definition, its query files, the procedure and the fragments that run it) is not written."""

    def _convert(self):
        base, dst = tempfile.mkdtemp(), tempfile.mkdtemp()
        src = os.path.join(base, "wl")
        for sub in ("operations", "test_procedures/ppl", "test_procedures/grpc", "queries/ppl", "../common_operations"):
            os.makedirs(os.path.join(src, *sub.split("/")))
        files = {
            "workload.json": '{"version": 2, "indices": [], "operations": [{{ benchmark.collect(parts="operations/*.json") }}],'
                             ' "test_procedures": [{{ benchmark.collect(parts="test_procedures/*.json") }}]}',
            # the {% if %} inside a string keeps the file from being parsed as JSON, so it is converted as text
            "operations/ppl.json": '{"name": "ppl-a", "operation-type": "raw-request", "path": "/_plugins/_ppl", "method": "POST",'
                                   ' "body": {"query": "source = c {% if x %}| head 1{% endif %}"}}',
            "operations/default.json": '{"name": "match-all", "operation-type": "search", "body": {"query": {"match_all": {}}}},'
                                       ' {"name": "grpc-a", "operation-type": "proto-search", "body": {}}',
            "test_procedures/default.json": '{"name": "main", "default": true, "schedule": [{{ benchmark.collect(parts="../../common_operations/setup.json") }},'
                                            ' {"operation": "match-all"}]},\n'
                                            '{"name": "ppl-main", "schedule": [{{ benchmark.collect(parts="../../common_operations/setup.json") }},'
                                            ' {{ benchmark.collect(parts="ppl/ppl-schedule.json") }}]},\n'
                                            '{"name": "grpc-main", "schedule": [{{ benchmark.collect(parts="../../common_operations/grpc-setup.json") }},'
                                            ' {{ benchmark.collect(parts="grpc/grpc-schedule.json") }}]}',
            "test_procedures/grpc/grpc-schedule.json": '{"operation": "grpc-a"}',
            "test_procedures/ppl/ppl-schedule.json": '{"operation": "ppl-a"}',
            "queries/ppl/a.ppl": "source = c | head 1",
            "queries/b.json": '{"rows": [1]}',
        }
        for rel, text in files.items():
            with open(os.path.join(src, rel), "w") as f:
                f.write(text)
        with open(os.path.join(base, "common_operations", "setup.json"), "w") as f:
            f.write('{"operation": "match-all"}')
        with open(os.path.join(base, "common_operations", "grpc-setup.json"), "w") as f:
            f.write('{"operation": "match-all"}')   # a step that is not gRPC, so the file is not emptied: only the dropped procedure collects it
        result = convert_opensearch_workload(src, dst)
        return dst, result

    def test_a_ppl_definition_kept_as_text_goes_with_its_file_and_its_query_files(self):
        dst, result = self._convert()
        self.assertFalse(os.path.exists(os.path.join(dst, "operations", "ppl.json")))
        self.assertFalse(os.path.exists(os.path.join(dst, "queries", "ppl")))
        self.assertTrue(os.path.exists(os.path.join(dst, "queries", "b.json")))
        self.assertTrue(any("ppl-a" in i and "removed" in i for i in result["issues"]), result["issues"])

    def test_the_folder_of_a_schedule_that_was_left_out_does_not_stay_empty(self):
        dst, _ = self._convert()
        self.assertFalse(os.path.exists(os.path.join(dst, "test_procedures", "ppl")))

    def test_a_shared_fragment_only_a_dropped_procedure_collected_goes_and_one_that_is_still_collected_stays(self):
        dst, result = self._convert()
        self.assertFalse(os.path.exists(os.path.join(dst, "common_operations", "grpc-setup.json")))
        self.assertTrue(os.path.exists(os.path.join(dst, "common_operations", "setup.json")))
        self.assertTrue(any("grpc-setup.json" in i and "only a procedure that was left out" in i for i in result["issues"]), result["issues"])
        with open(os.path.join(dst, "test_procedures", "default.json")) as f:
            text = f.read()
        self.assertIn('"name": "main"', text)
        self.assertNotIn("ppl-main", text)
        self.assertNotIn("grpc-main", text)


class TestOrphanRemovalStaysInsideTheOutput(unittest.TestCase):
    def test_a_collect_path_that_leaves_the_output_is_not_removed(self):
        from solrorbit.conversion import workload_converter as wc
        base = tempfile.mkdtemp()
        out = os.path.join(base, "out")
        os.makedirs(os.path.join(out, "test_procedures"))
        outside = os.path.join(base, "keep.json")
        with open(outside, "w") as f:
            f.write("{}")
        issues = []
        # a procedure that was dropped collected "../../keep.json", which from out/test_procedures is a file outside the output
        wc._remove_orphaned_fragments(out, [(os.path.join(out, "test_procedures"), "../../keep.json")], issues)
        self.assertTrue(os.path.exists(outside))
        self.assertEqual([], issues)

    def test_a_fragment_that_a_fragment_inside_the_output_points_outside_with_is_not_removed(self):
        from solrorbit.conversion import workload_converter as wc
        base = tempfile.mkdtemp()
        out = os.path.join(base, "out")
        os.makedirs(os.path.join(out, "common_operations"))
        outside = os.path.join(base, "keep.json")
        with open(outside, "w") as f:
            f.write("{}")
        inner = os.path.join(out, "common_operations", "setup.json")
        with open(inner, "w") as f:
            f.write('{{ benchmark.collect(parts="../../keep.json") }}')
        issues = []
        wc._remove_orphaned_fragments(out, [(os.path.join(out, "test_procedures"), "../common_operations/setup.json")], issues)
        self.assertTrue(os.path.exists(outside))
        self.assertFalse(os.path.exists(inner))     # the fragment inside the output is still removed

    def test_a_link_in_the_output_is_not_followed(self):
        from solrorbit.conversion import workload_converter as wc
        out, other = tempfile.mkdtemp(), tempfile.mkdtemp()
        target = os.path.join(other, "t.json")
        with open(target, "w") as f:
            f.write("{}")
        link = os.path.join(out, "l.json")
        os.symlink(target, link)
        real = os.path.join(out, "r.json")
        with open(real, "w") as f:
            f.write("{}")
        self.assertFalse(wc._fragment_inside(out, link))
        self.assertFalse(wc._fragment_inside(out, target))
        self.assertTrue(wc._fragment_inside(out, real))


class TestSearchBodiesNothingNamesAreNotCopied(unittest.TestCase):
    def _convert(self, extra):
        src, dst = tempfile.mkdtemp(), tempfile.mkdtemp()
        os.makedirs(os.path.join(src, "queries"))
        with open(os.path.join(src, "workload.json"), "w") as f:
            f.write('{"version": 2, "indices": [], "operations": [{"name": "match-all", "operation-type": "search",'
                    ' "body": {"query": {"match_all": {}}}}], "test_procedures": [{"name": "p", "schedule": [{"operation": "match-all"}]}]}')
        for rel, text in {"queries/unused.json": '{"query": {"term": {"a": "b"}}}', "queries/used.json": '{"query": {"term": {"a": "c"}}}',
                          "queries/data.json": '{"rows": [1, 2]}', **extra}.items():
            with open(os.path.join(src, rel), "w") as f:
                f.write(text)
        convert_opensearch_workload(src, dst)
        return dst

    def test_a_search_body_that_nothing_names_is_left_behind(self):
        dst = self._convert({"params.py": "# no mention of a query file here\n"})
        self.assertFalse(os.path.exists(os.path.join(dst, "queries", "unused.json")))

    def test_one_a_param_source_names_is_copied(self):
        dst = self._convert({"params.py": "path = 'queries/used.json'\n"})
        self.assertTrue(os.path.exists(os.path.join(dst, "queries", "used.json")))
        self.assertFalse(os.path.exists(os.path.join(dst, "queries", "unused.json")))

    def test_a_json_file_that_is_not_a_search_body_is_copied(self):
        dst = self._convert({})
        self.assertTrue(os.path.exists(os.path.join(dst, "queries", "data.json")))


class TestTheIndexBodyThatIsATemplate(unittest.TestCase):
    """An index whose body file is named by a template still gets the path of its config set: without it nothing uploads the config set."""

    def _convert(self, body):
        src, dst = tempfile.mkdtemp(), tempfile.mkdtemp()
        with open(os.path.join(src, "index.json"), "w") as f:
            json.dump({"mappings": {"properties": {"a": {"type": "keyword"}}}}, f)
        os.makedirs(os.path.join(src, "test_procedures"))
        with open(os.path.join(src, "test_procedures", "default.json"), "w") as f:
            f.write('{"name": "p", "default": true, "schedule": []}')
        with open(os.path.join(src, "workload.json"), "w") as f:      # benchmark.collect, as in big5, makes the conversion work on the text
            f.write('{"version": 2, "indices": [{"name": "c", "body": "%s"}], "operations": [],'
                    ' "test_procedures": [{{ benchmark.collect(parts="test_procedures/*.json") }}]}' % body)
        convert_opensearch_workload(src, dst)
        with open(os.path.join(dst, "workload.json")) as f:
            return f.read()

    def test_a_plain_file_name_becomes_the_config_set_path(self):
        self.assertIn('"configset-path": "configsets/c"', self._convert("index.json"))

    def test_a_template_that_names_the_file_becomes_the_config_set_path_too(self):
        text = self._convert("{{ index_body | default('index.json') }}")
        self.assertIn('"configset-path": "configsets/c"', text)
        self.assertNotIn("index_body", text)


class TestNeuralQuery(unittest.TestCase):
    """A neural query ends in Lucene's KnnFloatVectorQuery over the embedding of the text in both engines: Solr's knn_text_to_vector parser."""

    @staticmethod
    def _q(spec, **kw):
        return translate_to_solr_json_dsl({"query": {"neural": {"passage_embedding": spec}}}, strict=True, **kw)["query"]

    def test_a_neural_query_is_the_text_to_vector_parser_on_the_field(self):
        self.assertEqual(
            '_query_:"{!knn_text_to_vector model=text-to-vector f=passage_embedding topK=10}rapid tests"',
            self._q({"query_text": "rapid tests", "model_id": "", "k": 10}))

    def test_a_quote_in_the_text_stays_inside_the_clause(self):
        self.assertIn('}say \\"rapid\\" tests"', self._q({"query_text": 'say "rapid" tests', "model_id": "", "k": 3}))

    def test_a_parameter_for_k_is_carried_as_it_is(self):
        self.assertIn("topK=__J_0__}", self._q({"query_text": "t", "model_id": "", "k": "__J_0__"}))

    def test_an_option_that_is_not_carried_leaves_the_query_untranslated(self):
        for extra in ({"filter": {"term": {"a": 1}}}, {"min_score": 0.5}, {"max_distance": 3}, {"method_parameters": {"ef_search": 5}}):
            with self.assertRaises(UntranslatableError, msg=str(extra)):
                self._q(dict({"query_text": "t", "model_id": "", "k": 5}, **extra))

    def test_a_query_without_text_or_k_is_not_translated(self):
        for spec in ({"model_id": "", "k": 5}, {"query_text": "t", "model_id": ""}, {"query_text": "", "k": 5}):
            with self.assertRaises(UntranslatableError, msg=str(spec)):
                self._q(spec)

    def test_outside_strict_mode_a_neural_query_is_not_match_all(self):
        self.assertNotEqual("*:*", translate_to_solr_json_dsl(
            {"query": {"neural": {"v": {"query_text": "t", "model_id": "", "k": 5}}}})["query"])


class TestEmbeddingChain(unittest.TestCase):
    """OpenSearch's text_embedding ingest pipeline, used by default by an index, is an update chain of the config set in Solr."""

    PIPELINE = {"name": "create-ingest-pipeline", "operation-type": "put-pipeline", "id": "nlp",
                "body": {"processors": [{"text_embedding": {"model_id": "", "field_map": {"text": "passage_embedding"}}}]}}

    def _pairs(self, settings, operation=None):
        from solrorbit.conversion.workload_converter import _embedding_fields
        return _embedding_fields({"operations": [operation or self.PIPELINE]}, {"settings": settings})

    def test_the_pipeline_an_index_uses_by_default_gives_its_field_map(self):
        self.assertEqual([("text", "passage_embedding")], self._pairs({"default_pipeline": "nlp"}))
        self.assertEqual([("text", "passage_embedding")], self._pairs({"index.default_pipeline": "nlp"}))

    def test_an_index_with_no_default_pipeline_or_another_one_gives_nothing(self):
        self.assertEqual([], self._pairs({}))
        self.assertEqual([], self._pairs({"default_pipeline": "other"}))

    def test_a_pipeline_with_a_processor_that_is_not_an_embedding_is_not_carried_at_all(self):
        mixed = dict(self.PIPELINE, body={"processors": self.PIPELINE["body"]["processors"] + [{"grok": {"field": "m", "patterns": ["x"]}}]})
        self.assertEqual([], self._pairs({"default_pipeline": "nlp"}, mixed))

    def test_the_config_set_has_the_chain_as_default_and_the_parser(self):
        from solrorbit.conversion.workload_converter import _minimal_solrconfig
        config = _minimal_solrconfig(embeddings=[("text", "passage_embedding")])
        self.assertIn('<updateRequestProcessorChain name="text-to-vector" default="true">', config)
        self.assertIn('<str name="inputField">text</str>', config)
        self.assertIn('<str name="outputField">passage_embedding</str>', config)
        self.assertIn('<str name="model">text-to-vector</str>', config)
        self.assertIn('name="knn_text_to_vector"', config)
        self.assertEqual(1, config.count('default="true"'))

    def test_a_workload_that_also_flattens_objects_has_one_default_chain_with_both(self):
        from solrorbit.conversion.workload_converter import _minimal_solrconfig
        config = _minimal_solrconfig(flatten_documents=True, embeddings=[("text", "passage_embedding")])
        self.assertEqual(1, config.count('default="true"'))
        self.assertLess(config.index("FieldNameMutatingUpdateProcessorFactory"), config.index("TextToVectorUpdateProcessorFactory"))

    def test_without_an_embedding_the_config_set_is_what_it_was(self):
        from solrorbit.conversion.workload_converter import _minimal_solrconfig
        self.assertNotIn("TextToVector", _minimal_solrconfig())
        self.assertNotIn("knn_text_to_vector", _minimal_solrconfig(flatten_documents=True))


class TestEmbeddingModelUpload(unittest.TestCase):
    """The model OpenSearch registers by a task is a model-store entry of the collection in Solr, and the collection is reloaded to see it."""

    OPERATIONS = '[\n  {\n    "name": "index-append",\n    "operation-type": "bulk-index",\n    "bulk-size": 100\n  }\n]\n'
    PROCEDURE = ('{\n  "name": "default",\n  "schedule": [\n'
                 '    {"operation": "delete-collection"},\n'
                 '    {\n      "operation": "index-append",\n      "clients": 1\n    }\n  ]\n}\n')

    def _output(self):
        out = tempfile.mkdtemp()
        os.makedirs(os.path.join(out, "operations"))
        os.makedirs(os.path.join(out, "test_procedures"))
        with open(os.path.join(out, "operations", "default.json"), "w", encoding="utf-8") as f:
            f.write(self.OPERATIONS)
        with open(os.path.join(out, "test_procedures", "default.json"), "w", encoding="utf-8") as f:
            f.write(self.PROCEDURE)
        return out

    def _run(self, registered):
        from unittest import mock
        from solrorbit.conversion import workload_converter as wc
        out, issues = self._output(), []
        with mock.patch.object(wc, "_registers_embedding_model", [True] if registered else []), \
                mock.patch.dict(wc._setup, {"collection": "treccovid"}):
            wc._add_model_upload(out, issues)
        with open(os.path.join(out, "test_procedures", "default.json"), encoding="utf-8") as f:
            return f.read(), issues

    def test_the_upload_and_the_reload_come_before_the_first_indexing_task(self):
        text, issues = self._run(True)
        self.assertLess(text.index("delete-collection"), text.index("upload-text-to-vector-model"))
        self.assertLess(text.index("upload-text-to-vector-model"), text.index("reload-collection-with-the-model"))
        self.assertLess(text.index("reload-collection-with-the-model"), text.index('"operation": "index-append"'))
        self.assertIn("/solr/treccovid/schema/text-to-vector-model-store", text)
        self.assertIn("action=RELOAD&name=treccovid", text)
        self.assertIn("embedding_base_url", issues[0])
        self.assertIsInstance(json.loads(re.sub(r"\{\{[^}]*\}\}", "x", text)), dict)

    def test_an_indexing_task_in_a_file_the_procedures_share_gets_the_upload_before_it(self):
        from unittest import mock
        from solrorbit.conversion import workload_converter as wc
        out = self._output()
        os.makedirs(os.path.join(out, "common_operations"))
        shared = os.path.join(out, "common_operations", "index_append.json")
        with open(shared, "w", encoding="utf-8") as f:
            f.write('{\n    "operation": "index-append",\n    "clients": 1\n  }')
        with mock.patch.object(wc, "_registers_embedding_model", [True]), mock.patch.dict(wc._setup, {"collection": "treccovid"}):
            wc._add_model_upload(out, [])
        with open(shared, encoding="utf-8") as f:
            text = f.read()
        self.assertLess(text.index("upload-text-to-vector-model"), text.index('"operation": "index-append"'))

    def test_a_workload_that_registered_no_model_is_left_alone(self):
        text, issues = self._run(False)
        self.assertEqual(self.PROCEDURE, text)
        self.assertEqual([], issues)


class TestEmbeddingChainAmongSeveralPipelines(unittest.TestCase):
    """neural_search keeps a dense, a sparse and a multimodal pipeline under one id: the chain is the one the translation carries."""

    def test_the_first_pipeline_that_is_all_embeddings_is_the_one_carried(self):
        from solrorbit.conversion.workload_converter import _embedding_fields
        other = {"operation-type": "put-pipeline", "id": "nlp",
                 "body": {"processors": [{"sparse_encoding": {"model_id": "", "field_map": {"text": "passage_embedding"}}}]}}
        dense = {"operation-type": "put-pipeline", "id": "nlp",
                 "body": {"processors": [{"text_embedding": {"model_id": "", "field_map": {"text": "passage_embedding"}}}]}}
        self.assertEqual([("text", "passage_embedding")],
                         _embedding_fields({"operations": [other, dense]}, {"settings": {"default_pipeline": "nlp"}}))
        self.assertEqual([], _embedding_fields({"operations": [other]}, {"settings": {"default_pipeline": "nlp"}}))


class TestWorkloadDrivenByParameters(unittest.TestCase):
    """A workload that names its index, the body of it and the branch of its query by parameters is converted with the parameters of a run."""

    WORKLOAD = (
        '{% import "benchmark.helpers" as benchmark with context %}\n'
        '{"version": 2, "indices": [{"name": "{{ index_name }}", "body": "{{ index_body }}"}],\n'
        ' "corpora": [{"name": "c", "documents": [{"source-file": "d.json.bz2", "document-count": 1, "uncompressed-bytes": 1}]}],\n'
        ' "operations": [{{ benchmark.collect(parts="operations/*.json") }}],\n'
        ' "test_procedures": [{"name": "p", "schedule": [{"operation": "index-append"}, {"operation": "semantic-search"}]}]}\n')
    OPERATIONS = (
        '{"name": "index-append", "operation-type": "bulk", "indices": ["{{ index_name }}"], "corpora": "c"},\n'
        '{"name": "pipeline", "operation-type": "put-pipeline", "id": "{{ pipeline | default(\'nlp\') }}",\n'
        ' "body": {"processors": [{"text_embedding": {"model_id": "", "field_map": {"text": "passage_embedding"}}}]}},\n'
        '{"name": "register", "operation-type": "register-ml-model", "model-name": "m"},\n'
        '{"name": "semantic-search", "operation-type": "search", "index": "{{ index_name }}", "body": {"query": {\n'
        ' {%- if nested is defined and nested == true %}"match_all": {}\n'
        ' {% else %}"neural": {"passage_embedding": {\n'
        '  {%- if k is defined and k %}"k": {{ k }},\n'
        '  {%- elif min_score is defined and min_score %}"min_score": {{ min_score }},\n'
        '  {%- endif %}\n'
        '  "query_text": "tests", "model_id": ""}}\n'
        ' {% endif %}}}}\n')
    INDEX = ('{"settings": {"default_pipeline": "{{ pipeline | default(\'nlp\') }}"}, "mappings": {"properties": {'
             '"text": {"type": "text"}, "passage_embedding": {"type": "knn_vector", "dimension": {{ dimensions | default(8) }}, '
             '"method": {"name": "hnsw", "space_type": "l2", "engine": "lucene"}}}}}')
    PARAMS = {"index_name": "docs", "index_body": "indices/docs.json", "k": 50}

    def _convert(self, params):
        src, dst = tempfile.mkdtemp(), os.path.join(tempfile.mkdtemp(), "out")
        os.makedirs(os.path.join(src, "operations"))
        os.makedirs(os.path.join(src, "indices"))
        for name, text in (("workload.json", self.WORKLOAD), ("operations/default.json", self.OPERATIONS), ("indices/docs.json", self.INDEX)):
            with open(os.path.join(src, name), "w", encoding="utf-8") as f:
                f.write(text)
        result = convert_opensearch_workload(src, dst, params)
        return dst, result

    def _text(self, dst, name):
        with open(os.path.join(dst, name), encoding="utf-8") as f:
            return f.read()

    def test_the_parameters_name_the_index_and_the_configset_follows(self):
        dst, _ = self._convert(self.PARAMS)
        self.assertTrue(os.path.isfile(os.path.join(dst, "configsets", "docs", "schema.xml")))
        workload = self._text(dst, "workload.json")
        self.assertIn('"configset-path": "configsets/docs"', workload)
        self.assertNotIn("index_body", workload)

    def test_the_branch_of_the_query_the_parameters_take_is_the_one_translated(self):
        dst, result = self._convert(self.PARAMS)
        operations = self._text(dst, "operations/default.json")
        self.assertIn("{!knn_text_to_vector model=text-to-vector f=passage_embedding topK={{ k }}}tests", operations)
        self.assertNotIn("min_score", operations)
        self.assertTrue(any("decided by the parameters" in issue for issue in result["issues"]))

    def test_the_embedding_chain_follows(self):
        dst, _ = self._convert(self.PARAMS)
        self.assertIn("knn_text_to_vector", self._text(dst, "configsets/docs/solrconfig.xml"))

    def test_the_one_collection_of_a_list_is_named_as_a_string(self):
        dst, _ = self._convert(self.PARAMS)
        operations = self._text(dst, "operations/default.json")
        self.assertNotIn('"collection": [', operations)
        self.assertIn('"collection": "{{ collection_name }}"', operations)

    def test_a_parameter_nothing_reads_is_left_out_of_the_parameter_files(self):
        src_params = dict(self.PARAMS, default_ingest_pipeline="nlp", index_knn=True)
        src, dst = tempfile.mkdtemp(), os.path.join(tempfile.mkdtemp(), "out")
        os.makedirs(os.path.join(src, "operations"))
        os.makedirs(os.path.join(src, "indices"))
        os.makedirs(os.path.join(src, "params"))
        for name, text in (("workload.json", self.WORKLOAD), ("operations/default.json", self.OPERATIONS), ("indices/docs.json", self.INDEX),
                           ("params/run.json", json.dumps(src_params))):
            with open(os.path.join(src, name), "w", encoding="utf-8") as f:
                f.write(text)
        result = convert_opensearch_workload(src, dst, self.PARAMS)
        with open(os.path.join(dst, "params", "run.json"), encoding="utf-8") as f:
            kept = json.load(f)
        self.assertEqual({"collection_name", "k"}, set(kept))
        self.assertTrue(any("index_knn" in issue and "left out" in issue for issue in result["issues"]))

    def test_without_parameters_nothing_is_decided_for_the_workload(self):
        dst, _ = self._convert(None)
        self.assertFalse(os.path.isdir(os.path.join(dst, "configsets", "docs")))


class TestUnmappedDocumentFields(unittest.TestCase):
    """treccovid_semantic_search: the documents carry title and a metadata object the index body does not map."""

    def _convert(self, workload):
        src, dst = tempfile.mkdtemp(), os.path.join(tempfile.mkdtemp(), "out")
        root = os.path.join(src, workload)
        os.makedirs(root)
        with open(os.path.join(root, "workload.json"), "w") as f:
            json.dump({"version": 2, "indices": [{"name": "treccovid", "body": "index.json"}], "operations": [], "test_procedures": []}, f)
        with open(os.path.join(root, "index.json"), "w") as f:
            json.dump({"mappings": {"properties": {"id": {"type": "text"}, "text": {"type": "text"}}}}, f)
        convert_opensearch_workload(root, dst)
        with open(os.path.join(dst, "configsets", "treccovid", "schema.xml")) as f:
            return f.read()

    def test_the_schema_names_the_fields_the_documents_carry(self):
        schema = self._convert("treccovid_semantic_search")
        for name in ("title", "metadata_url", "metadata_pubmed_id"):
            self.assertIn(f'<field name="{name}" type="text_general"', schema)
        self.assertIn('<field name="_id" type="string"', schema)

    def test_another_workload_gets_no_such_field(self):
        schema = self._convert("another")
        self.assertNotIn('name="title"', schema)
        self.assertNotIn("metadata_url", schema)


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


class TestPrefixWildcardAndRegexp(unittest.TestCase):
    """prefix, wildcard and regexp end in Lucene's PrefixQuery, WildcardQuery and RegexpQuery over the terms of the field in both engines."""

    @staticmethod
    def _q(kind, value, **more):
        return translate_to_solr_json_dsl({"size": 0, "track_total_hits": True, "query": {kind: {"message": dict({"value": value}, **more)}}},
                                          strict=True)["query"]

    def test_a_prefix_is_the_prefix_parser_which_does_not_analyse_the_value(self):
        self.assertEqual('_query_:"{!prefix f=message}s"', self._q("prefix", "s"))

    def test_a_prefix_with_an_upper_case_letter_is_carried_as_it_is(self):
        self.assertEqual('_query_:"{!prefix f=message}S"', self._q("prefix", "S"))

    def test_a_wildcard_and_a_regexp_are_written_in_the_lucene_syntax(self):
        self.assertEqual("message:s*a*", self._q("wildcard", "s*a*"))
        self.assertEqual("message:m?nkey", self._q("wildcard", "m?nkey"))
        self.assertEqual("message:/s.*/", self._q("regexp", "s.*"))

    def test_the_other_characters_of_a_wildcard_are_escaped_and_a_slash_of_a_regexp_is(self):
        self.assertEqual("message:ip\\-1*", self._q("wildcard", "ip-1*"))
        self.assertEqual("message:/a\\/b.*/", self._q("regexp", "a/b.*"))

    def test_a_field_name_is_normalised_like_the_other_queries(self):
        body = translate_to_solr_json_dsl({"query": {"wildcard": {"log.file.path": {"value": "/var/log/*"}}}}, strict=True)
        self.assertEqual("log_file_path:\\/var\\/log\\/*", body["query"])

    def test_an_upper_case_wildcard_or_regexp_is_not_translated_because_solr_lower_cases_it(self):
        # measured on 116,000,000 documents: OpenSearch 0 for "S*" and "[A-Z].*", Solr's Lucene syntax 97,207,923 and 116,000,000
        for kind, value in (("wildcard", "S*"), ("regexp", "[A-Z].*"), ("regexp", "\\D+")):
            with self.assertRaises(UntranslatableError, msg=value):
                self._q(kind, value)

    def test_settings_that_are_not_carried_and_values_that_cannot_be_written_are_not_translated(self):
        for kind, value, more in (("prefix", "s", {"case_insensitive": True}), ("wildcard", "s*", {"rewrite": "scoring_boolean"}),
                                  ("regexp", "s.*", {"flags": "ALL"}), ("regexp", "s.*", {"max_determinized_states": 100}),
                                  ("wildcard", "a b*", {}), ("wildcard", "a\\*b", {}), ("wildcard", "*", {}), ("prefix", "", {})):
            with self.assertRaises(UntranslatableError, msg=(kind, value, more)):
                self._q(kind, value, **more)

    def test_a_clause_of_a_bool_query_keeps_its_nested_form(self):
        body = translate_to_solr_json_dsl({"query": {"bool": {"must": [{"prefix": {"message": {"value": "s"}}}, {"term": {"a": "b"}}]}}}, strict=True)
        self.assertEqual('+(_query_:"{!prefix f=message}s") +(a:b)', body["query"])


class TestCalendarIntervalToSolrGap(unittest.TestCase):
    def test_known_intervals(self):
        self.assertEqual("+1DAY", _calendar_interval_to_solr_gap("day"))
        self.assertEqual("+1MONTH", _calendar_interval_to_solr_gap("month"))
        self.assertEqual("+1YEAR", _calendar_interval_to_solr_gap("year"))
        self.assertEqual("+1HOUR", _calendar_interval_to_solr_gap("hour"))
        self.assertEqual("+7DAYS", _calendar_interval_to_solr_gap("week"))
        self.assertEqual("+3MONTHS", _calendar_interval_to_solr_gap("quarter"))

    def test_names_are_case_insensitive(self):
        self.assertEqual("+1MONTH", _calendar_interval_to_solr_gap("MONTH"))

    def test_single_unit_abbreviations_are_case_sensitive(self):
        """OpenSearch reads 1M as a month and 1m as a minute; both occur in real workloads."""
        self.assertEqual("+1MONTH", _calendar_interval_to_solr_gap("1M"))
        self.assertEqual("+1MINUTE", _calendar_interval_to_solr_gap("1m"))

    def test_not_a_calendar_interval(self):
        self.assertIsNone(_calendar_interval_to_solr_gap("fortnight"))
        self.assertIsNone(_calendar_interval_to_solr_gap("60d"))


class TestFixedIntervalToSolrGap(unittest.TestCase):
    def test_every_unit_opensearch_accepts(self):
        self.assertEqual("+2699999MILLI", _fixed_interval_to_solr_gap("2699999ms"))
        self.assertEqual("+30SECOND", _fixed_interval_to_solr_gap("30s"))
        self.assertEqual("+90MINUTE", _fixed_interval_to_solr_gap("90m"))
        self.assertEqual("+3HOUR", _fixed_interval_to_solr_gap("3h"))
        self.assertEqual("+60DAY", _fixed_interval_to_solr_gap("60d"))
        self.assertEqual("+2000DAY", _fixed_interval_to_solr_gap("2000d"))

    def test_not_a_fixed_interval(self):
        self.assertIsNone(_fixed_interval_to_solr_gap("month"))
        self.assertIsNone(_fixed_interval_to_solr_gap("1M"))
        self.assertIsNone(_fixed_interval_to_solr_gap("60"))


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


class TestSearchBodiesWithoutAQuery(unittest.TestCase):
    def _convert(self, body):
        op = {"name": "country_agg", "operation-type": "search", "body": body}
        _convert_operation(op, [], [], "", "")
        return op["body"]

    def test_aggs_only_body_is_translated(self):
        body = self._convert({"size": 0, "aggs": {"by_country": {"terms": {"field": "country_code.raw"},
                                                                  "aggs": {"total": {"sum": {"field": "population"}}}}}})
        self.assertEqual("*:*", body["query"])
        self.assertEqual(0, body["limit"])
        self.assertEqual({"type": "terms", "field": "country_code_raw", "facet": {"total": "sum(population)"}},
                         body["facet"]["by_country"])

    def test_size_only_body_is_translated(self):
        self.assertEqual({"query": "*:*", "limit": 5}, self._convert({"size": 5}))

    def test_body_that_already_holds_a_solr_query_string_is_left_alone(self):
        body = {"query": "country_code:NL", "limit": 5}
        self.assertEqual(body, self._convert(dict(body)))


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


class TestMultiValuedFieldsOfAWorkload(unittest.TestCase):
    """big5's `tags` is an array in every document: its schema field must take one."""

    def _schema(self, collection):
        from solrorbit.conversion.workload_converter import _generate_configset
        with tempfile.TemporaryDirectory() as out:
            _generate_configset(collection, {"tags": {"type": "keyword"}, "other": {"type": "keyword"}}, out)
            with open(os.path.join(out, "configsets", collection, "schema.xml")) as f:
                return f.read()

    def test_tags_of_big5_is_multivalued(self):
        schema = self._schema("big5")
        self.assertRegex(schema, r'<field name="tags" [^>]*multiValued="true"')
        self.assertNotRegex(schema, r'<field name="other" [^>]*multiValued')

    def test_another_collection_is_left_alone(self):
        self.assertNotIn("multiValued", self._schema("geonames").split("<uniqueKey>")[0].split("Workload fields")[1])


class TestMergeWaitConversion(unittest.TestCase):
    """Tests for OpenSearch's index-stats merge wait becoming Solr's wait-for-merges."""

    def _osb_merge_wait(self):
        return {
            "name": "wait-until-merges-finish",
            "operation-type": "index-stats",
            "index": "_all",
            "condition": {"path": "_all.total.merges.current", "expected-value": 0},
            "retry-until-success": True,
            "include-in-reporting": False,
        }

    def test_converted_operation_is_the_solr_operation(self):
        op = self._osb_merge_wait()
        _convert_merge_wait(op)
        self.assertEqual({
            "name": "wait-until-merges-finish",
            "operation-type": "wait-for-merges",
            "retry-wait-period": 2.0,
            "max-wait-seconds": 600,
            "include-in-reporting": False,
        }, op)

    def test_convert_operation_leaves_other_index_stats_alone(self):
        op = {"name": "index-stats", "operation-type": "index-stats"}
        _convert_operation(op, [], [], "", "")
        self.assertEqual("index-stats", op["operation-type"])

    def test_convert_operation_leaves_another_condition_path_alone(self):
        op = self._osb_merge_wait()
        op["condition"]["path"] = "_all.total.docs.count"
        _convert_operation(op, [], [], "", "")
        self.assertEqual("index-stats", op["operation-type"])

    def test_text_conversion_of_a_jinja_fragment(self):
        raw = """{
    "operation": {
        "operation-type": "force-merge",
        "request-timeout": {{ request_timeout | default(60) | tojson }}
    }
},
{
    "name": "wait-until-merges-finish",
    "operation": {
        "operation-type": "index-stats",
        "index": "_all",
        "condition": {
            "path": "_all.total.merges.current",
            "expected-value": 0
        },
        "retry-until-success": true,
        "include-in-reporting": false
    }
}"""
        converted = _convert_merge_wait_text(raw)
        self.assertNotIn("index-stats", converted)
        self.assertIn('"operation-type": "wait-for-merges"', converted)
        self.assertIn('"retry-wait-period": 2.0', converted)
        self.assertIn('"max-wait-seconds": 600', converted)
        self.assertIn("{{ request_timeout | default(60) | tojson }}", converted)

    def test_text_conversion_follows_the_fragment_indentation(self):
        template = """{{
{i}"name": "wait-until-merges-finish",
{i}"operation": {{
{i}{i}"operation-type": "index-stats",
{i}{i}"index": "_all",
{i}{i}"condition": {{
{i}{i}{i}"path": "_all.total.merges.current",
{i}{i}{i}"expected-value": 0
{i}{i}}},
{i}{i}"include-in-reporting": false
{i}}}
}}"""
        for indent in ("    ", "  "):
            with self.subTest(indent=len(indent)):
                converted = _convert_merge_wait_text(template.format(i=indent))
                self.assertIn(f'\n{indent * 2}"operation-type": "wait-for-merges",', converted)
                self.assertIn(f"\n{indent}}}\n}}", converted)

    def test_text_conversion_leaves_another_condition_alone(self):
        raw = """{
    "operation": {
        "operation-type": "index-stats",
        "index": "_all",
        "condition": {
            "path": "_all.total.docs.count",
            "expected-value": 0
        }
    }
}"""
        self.assertEqual(raw, _convert_merge_wait_text(raw))

    def test_a_condition_on_the_distribution_version_takes_the_branch_of_the_newest_opensearch(self):
        """big5 writes date_histogram as `interval` or `calendar_interval` by version; with the block in, the fragment is not JSON."""
        from solrorbit.conversion.workload_converter import _resolve_version_conditions
        version = "distribution_version.split('.') | map('int') | list"
        text = ('{"field": "@timestamp",\n'
                '{% if ' + version + ' < "6.0.0".split(\'.\') | map(\'int\') | list or ' + version
                + ' >= "7.0.0".split(\'.\') | map(\'int\') | list %}\n"calendar_interval": "hour"\n'
                '{% else %}\n"interval": "hour"\n{% endif %}}')
        resolved = _resolve_version_conditions(text)
        self.assertEqual({"field": "@timestamp", "calendar_interval": "hour"}, json.loads(resolved))

    def test_a_block_that_is_not_about_the_version_or_holds_another_block_is_left_alone(self):
        from solrorbit.conversion.workload_converter import _resolve_version_conditions
        for text in ("{% if use_zstd %}a{% else %}b{% endif %}",
                     "{% if distribution_version == '1' %}{% if x %}a{% endif %}{% endif %}"):
            self.assertEqual(text, _resolve_version_conditions(text))

    def test_a_fragment_in_a_folder_of_test_procedures_is_converted_and_written(self):
        """A schedule that benchmark.collect names from test_procedures/common/ was dropped, so the procedure that
        collects it kept a comma and the workload did not load."""
        with tempfile.TemporaryDirectory() as src, tempfile.TemporaryDirectory() as dst:
            os.makedirs(os.path.join(src, "test_procedures", "common"))
            os.makedirs(os.path.join(src, "operations", "more"))
            with open(os.path.join(src, "workload.json"), "w") as f:
                f.write('{"indices": [], "operations": [{{ benchmark.collect(parts="operations/*.json") }}],\n'
                        ' "test_procedures": [{{ benchmark.collect(parts="test_procedures/*.json") }}]}')
            with open(os.path.join(src, "operations", "default.json"), "w") as f:
                f.write('{"name": "a", "operation-type": "search", "body": {"query": {"match_all": {}}}}')
            with open(os.path.join(src, "operations", "more", "extra.json"), "w") as f:
                f.write('{"name": "b", "operation-type": "refresh"}')
            with open(os.path.join(src, "test_procedures", "default.json"), "w") as f:
                f.write('{"name": "p", "schedule": [{{ benchmark.collect(parts="common/schedule.json") }}]}')
            with open(os.path.join(src, "test_procedures", "common", "schedule.json"), "w") as f:
                f.write('{"operation": "a", "clients": 1},\n{"operation": "refresh"}')
            convert_opensearch_workload(src, dst)
            with open(os.path.join(dst, "test_procedures", "common", "schedule.json")) as f:
                schedule = f.read()
            self.assertIn('"operation": "a"', schedule)
            self.assertTrue(os.path.isfile(os.path.join(dst, "operations", "more", "extra.json")))

    def test_conversion_of_an_external_fragment_end_to_end(self):
        """The merge wait reaches the output even from a fragment Jinja2 keeps unparseable."""
        fragment = """{
    "operation": {
        "operation-type": "force-merge",
        "request-timeout": {{ request_timeout | default(60) | tojson }}{%- if max_num_segments is defined %},
        "max-num-segments": {{ max_num_segments | tojson }}
        {%- endif %}
    }
},
{
    "name": "wait-until-merges-finish",
    "operation": {
        "operation-type": "index-stats",
        "index": "_all",
        "condition": {
            "path": "_all.total.merges.current",
            "expected-value": 0
        },
        "retry-until-success": true,
        "include-in-reporting": false
    }
}"""
        with tempfile.TemporaryDirectory() as tmpdir, tempfile.TemporaryDirectory() as dst:
            shared = os.path.join(tmpdir, "common_operations")
            os.makedirs(shared)
            with open(os.path.join(shared, "merge_everything.json"), "w") as f:
                f.write(fragment)

            src = os.path.join(tmpdir, "my_workload")
            os.makedirs(os.path.join(src, "test_procedures"))
            with open(os.path.join(src, "workload.json"), "w") as f:
                json.dump({"indices": [], "challenges": []}, f)
            with open(os.path.join(src, "test_procedures", "default.json"), "w") as f:
                f.write('{\n  "name": "default",\n  "schedule": [\n'
                        '    {{ benchmark.collect(parts="../../common_operations/merge_everything.json") }}\n'
                        "  ]\n}")

            convert_opensearch_workload(src, dst)

            with open(os.path.join(dst, "common_operations", "merge_everything.json")) as f:
                out = f.read()
            self.assertNotIn("index-stats", out)
            self.assertIn('"operation-type": "wait-for-merges"', out)
            self.assertIn('"max-wait-seconds": 600', out)
            self.assertNotIn("max-num-segments", out)
            self.assertIn('"max-segments": {{ max_num_segments | tojson }}', out)

    def test_create_index_settings_are_dropped(self):
        """create-collection's runner never reads OpenSearch index settings."""
        issues = []
        op = {"operation-type": "create-index", "settings": {"index.codec": "best_compression", "index.refresh_interval": "30s"}}
        _convert_operation(op, issues, [], "", "")
        self.assertEqual({"operation-type": "create-collection"}, op)
        self.assertEqual(1, len(issues))

    def test_create_index_without_settings_is_left_alone(self):
        issues = []
        op = {"operation-type": "create-index"}
        _convert_operation(op, issues, [], "", "")
        self.assertEqual({"operation-type": "create-collection"}, op)
        self.assertEqual([], issues)

    def test_conversion_end_to_end(self):
        with tempfile.TemporaryDirectory() as src, tempfile.TemporaryDirectory() as dst:
            with open(os.path.join(src, "workload.json"), "w") as f:
                json.dump({
                    "indices": [],
                    "challenges": [
                        {
                            "name": "default",
                            "schedule": [{"operation": self._osb_merge_wait()}],
                        }
                    ],
                }, f)
            convert_opensearch_workload(src, dst)
            with open(os.path.join(dst, "workload.json")) as f:
                out = json.load(f)
            op = out["challenges"][0]["schedule"][0]["operation"]
            self.assertEqual("wait-for-merges", op["operation-type"])
            self.assertEqual(600, op["max-wait-seconds"])
            self.assertNotIn("condition", op)


if __name__ == "__main__":
    unittest.main()


class TestFunctionScore(unittest.TestCase):
    """function_score with one function over match_all becomes a Solr function query; each row was compared per document."""

    @staticmethod
    def _q(fs):
        return translate_to_solr_json_dsl({"query": {"function_score": fs}})["query"]

    def test_field_value_factor_modifiers(self):
        x = "product(population,1.2)"
        expected = {"none": x, "log": f"log({x})", "log1p": f"log(sum({x},1))", "log2p": f"log(sum({x},2))",
                    "ln": f"ln({x})", "ln1p": f"ln(sum({x},1))", "ln2p": f"ln(sum({x},2))",
                    "square": f"pow({x},2)", "sqrt": f"sqrt({x})", "reciprocal": f"recip({x},1,1,0)"}
        for modifier, expr in expected.items():
            fvf = {"field": "population", "factor": 1.2, "modifier": modifier}
            self.assertEqual("{!func}" + expr, self._q({"query": {"match_all": {}}, "field_value_factor": fvf}), modifier)

    def test_a_factor_of_one_is_the_field(self):
        self.assertEqual("{!func}ln(population)", self._q({"field_value_factor": {"field": "population", "modifier": "ln"}}))

    def test_geo_gauss_without_offset(self):
        self.assertEqual("{!func}exp(div(product(-1,pow(geodist(location,52.37,4.8951),2)),108573.62047581296))",
                         self._q({"query": {"match_all": {}},
                                  "gauss": {"location": {"origin": "52.37, 4.8951", "scale": "500km", "offset": "0km", "decay": 0.1}}}))

    def test_geo_decays_with_offset(self):
        params = {"location": {"origin": {"lat": 52.37, "lon": 4.8951}, "scale": "500km", "offset": "50km", "decay": 0.1}}
        d = "max(sub(geodist(location,52.37,4.8951),50),0)"
        self.assertEqual("{!func}exp(div(product(-1,pow(%s,2)),%r))" % (d, -250000 / math.log(0.1)), self._q({"gauss": params}))
        self.assertEqual("{!func}exp(product(%r,%s))" % (math.log(0.1) / 500, d), self._q({"exp": params}))
        self.assertEqual("{!func}max(div(sub(%r,%s),%r),0)" % (500 / 0.9, d, 500 / 0.9), self._q({"linear": params}))

    def test_distance_units_and_a_lon_lat_array(self):
        q = self._q({"gauss": {"location": {"origin": [4.8951, 52.37], "scale": "500000m", "decay": 0.5}}})
        self.assertIn("geodist(location,52.37,4.8951)", q)
        self.assertIn(repr(-250000 / math.log(0.5)), q)
        self.assertIn(repr(-(1.609344 ** 2) / math.log(0.5)), self._q({"gauss": {"location": {"origin": "1, 2", "scale": "1mi", "decay": 0.5}}}))

    def test_what_was_not_measured_is_not_translated(self):
        for fs in ({"query": {"match": {"name": "x"}}, "field_value_factor": {"field": "f"}},
                   {"functions": [{"field_value_factor": {"field": "f"}}]},
                   {"field_value_factor": {"field": "f", "missing": 1}},
                   {"field_value_factor": {"field": "f"}, "weight": 2},
                   {"gauss": {"price": {"origin": 10, "scale": 5}}}):
            self.assertEqual("*:*", self._q(fs), fs)

class TestOperationsInUnparsedProcedures(unittest.TestCase):
    """Operations written inline in a procedure that Jinja2 keeps from being parsed as JSON."""

    PROCEDURE = """{
  "name": "p",
  "schedule": [
    {% with x=1 %}
    {
      "operation": {
        "operation-type": "put-settings",
        "body": {"transient": {"t": "{{t | default(-1)}}"}}
      }
    },
    {% endwith %}
    {
      "operation": {
        "operation-type": "create-index",
        "settings": {{index_settings | default({}) | tojson}}
      }
    },
    {
      "name": "check-cluster-health",
      "operation": {"operation-type": "cluster-health", "index": "c", "retry-until-success": true}
    },
    {
      "operation": {
        "operation-type": "bulk",
        "bulk-size": {{bulk_size | default(10000)}}
      },
      "clients": 8
    },
    {
      "operation": {
        "operation-type": "force-merge",
{%- if n is defined %}
        "max-num-segments": {{ n | tojson }},
{%- endif %}
        "request-timeout": 7200
      }
    }
  ]
}"""

    def test_each_operation_is_converted_and_an_unsupported_task_removed(self):
        skipped = []
        out = _convert_operations_text(self.PROCEDURE, [], skipped)
        self.assertNotIn("put-settings", out)
        self.assertIn('"operation-type": "create-collection"', out)
        self.assertNotIn("index_settings", out)
        self.assertIn('"operation-type": "cluster-health"', out)
        self.assertIn('"collection": "c"', out)
        self.assertIn('"operation-type": "bulk-index"', out)
        self.assertIn('"bulk-size": {{bulk_size | default(10000)}}', out)
        self.assertIn('"operation-type": "optimize"', out)
        self.assertIn('"max-segments": {{ n | tojson }}', out)
        self.assertNotIn('"operation-type": "force-merge"', out)
        self.assertEqual(["put-settings"], skipped)

    def test_the_result_renders_to_valid_json(self):
        import jinja2
        out = _convert_operations_text(self.PROCEDURE, [], [])
        procedure = json.loads(jinja2.Template(out).render())
        self.assertEqual(["create-collection", "cluster-health", "bulk-index", "optimize"],
                         [t["operation"]["operation-type"] for t in procedure["schedule"]])

    def test_removing_the_last_task_takes_the_comma_before_it(self):
        text = '{"schedule": [\n  {"operation": {"operation-type": "bulk"}},\n  {"operation": {"operation-type": "put-settings"}}\n]}'
        out = _convert_operations_text(text, [], [])
        self.assertEqual([{"operation": {"operation-type": "bulk-index"}}], json.loads(out)["schedule"])


class TestSetupStepsForm(unittest.TestCase):
    """Setup steps written the way solr-orbit-workloads writes them."""

    def _convert_with_setup_steps(self, indices, index_body):
        """A workload whose procedure deletes, creates and refreshes through shared fragments, as the OpenSearch Benchmark workloads do."""
        with tempfile.TemporaryDirectory() as tmpdir, tempfile.TemporaryDirectory() as dst:
            shared = os.path.join(tmpdir, "common_operations")
            os.makedirs(shared)
            with open(os.path.join(shared, "delete_index.json"), "w") as f:
                f.write('{\n    "operation": "delete-index"\n}')
            with open(os.path.join(shared, "create_index.json"), "w") as f:
                f.write('{\n    "operation": {\n        "operation-type": "create-index",\n'
                        '        "settings": {{index_settings | default(default_index_settings | default({})) | tojson}}\n    }\n}')
            src = os.path.join(tmpdir, "w")
            os.makedirs(os.path.join(src, "test_procedures"))
            with open(os.path.join(src, "index.json"), "w") as f:
                f.write(index_body)
            with open(os.path.join(src, "workload.json"), "w") as f:
                json.dump({"indices": [{"name": n, "body": "index.json"} for n in indices], "challenges": []}, f)
            with open(os.path.join(src, "test_procedures", "default.json"), "w") as f:
                f.write('{\n  "name": "default",\n  "schedule": [\n'
                        '    {{ benchmark.collect(parts="../../common_operations/delete_index.json") }},\n'
                        '    {% with default_index_settings={} %}\n'
                        '    {{ benchmark.collect(parts="../../common_operations/create_index.json") }},\n'
                        '    {% endwith %}\n'
                        '    {"name": "refresh-after-index", "operation": "refresh"}\n  ]\n}')
            result = convert_opensearch_workload(src, dst)
            out = {}
            for rel in ("common_operations/delete_index.json", "common_operations/create_index.json", "test_procedures/default.json"):
                with open(os.path.join(dst, rel)) as f:
                    out[rel] = f.read()
            return out, result["issues"]

    def test_setup_steps_name_the_collection_as_solr_orbit_workloads_does(self):
        out, issues = self._convert_with_setup_steps(
            ["c"], '{"settings": {"index.number_of_shards": {{number_of_shards | default(5)}}, '
                   '"index.number_of_replicas": {{number_of_replicas | default(1)}}}}')
        delete = json.loads(out["common_operations/delete_index.json"])["operation"]
        self.assertEqual({"operation-type": "delete-collection", "collection": "c", "delete-configset": True, "ignore-missing": True}, delete)
        create = out["common_operations/create_index.json"]
        self.assertIn('"collection": "c"', create)
        self.assertIn('"configset-path": "configsets/c"', create)
        self.assertIn('"num-shards": {{ num_shards | default(1) }}', create)
        self.assertIn('"replication-factor": {{ replication_factor | default(2) }}', create)
        self.assertNotIn("settings", create)
        self.assertIn('"operation": {"operation-type": "commit", "collection": "c"}', out["test_procedures/default.json"])
        self.assertTrue(any("defaults number_of_shards to 5" in i for i in issues), issues)

    def test_no_replicas_upstream_is_a_replication_factor_of_one(self):
        out, issues = self._convert_with_setup_steps(
            ["c"], '{"settings": {"index.number_of_shards": 1, "index.number_of_replicas": 0}}')
        self.assertIn('"replication-factor": {{ replication_factor | default(1) }}', out["common_operations/create_index.json"])
        self.assertFalse(any("number_of_shards" in i for i in issues), issues)

    def test_every_token_restore_writes_a_raw_expression_unquoted(self):
        from solrorbit.conversion.workload_converter import _jinja_restore, _raw
        self.assertEqual('{"n": {{ x | default(1) }}}', _jinja_restore(json.dumps({"n": _raw("{{ x | default(1) }}")}), []))


    def test_the_task_named_after_a_refresh_is_named_after_a_commit(self):
        out, _ = self._convert_with_setup_steps(["c"], '{"settings": {}}')
        self.assertIn('"name": "commit-after-index"', out["test_procedures/default.json"])

    def test_a_task_is_renamed_because_its_operation_is_a_refresh(self):
        from solrorbit.conversion.workload_converter import _setup_in_place, _setup_text
        steps = [{"name": "refresh-after-index", "operation": {"operation-type": "refresh", "collection": "c"}},
                 {"name": "refresh-after-merge", "operation": "refresh"},
                 {"name": "refresh-after-index", "operation": "force-merge"}]
        for text in (json.dumps(steps), json.dumps(steps, separators=(",", ":"))):
            out = _setup_text(text)
            self.assertIn('commit-after-index', out)
            self.assertEqual(1, out.count("refresh-after-index"), out)
            self.assertNotIn('"operation-type": "refresh"', out.replace('":"', '": "'))
        _setup_in_place(steps)
        self.assertEqual(["commit-after-index", "commit-after-merge", "refresh-after-index"], [t["name"] for t in steps])
        self.assertEqual("commit", steps[0]["operation"]["operation-type"])
        self.assertEqual("force-merge", steps[2]["operation"])

    def test_a_refresh_in_a_collected_part_is_a_commit_and_its_task_is_named_after_one(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            src, dst = os.path.join(tmpdir, "w"), os.path.join(tmpdir, "out")
            os.makedirs(src)
            # the shared steps sit next to the workload directory, as solr-orbit-workloads and upstream keep them
            os.makedirs(os.path.join(tmpdir, "common_operations"))
            with open(os.path.join(src, "workload.json"), "w") as f:
                json.dump({"indices": [{"name": "c"}], "challenges": []}, f)
            os.makedirs(os.path.join(src, "test_procedures"))
            with open(os.path.join(src, "test_procedures", "default.json"), "w") as f:
                f.write('{\n  "name": "default",\n  "schedule": [\n'
                        '    {{ benchmark.collect(parts="../../common_operations/append.json") }}\n  ]\n}')
            with open(os.path.join(tmpdir, "common_operations", "append.json"), "w") as f:
                f.write('{"name": "refresh-after-index", "operation": {"operation-type": "refresh", "index": "c"}},\n'
                        '{"name": "refresh-after-merge", "operation": "refresh"}')
            convert_opensearch_workload(src, dst)
            with open(os.path.join(dst, "common_operations", "append.json")) as f:
                out = f.read()
        self.assertNotIn("refresh", out)
        self.assertIn("commit-after-index", out)
        self.assertIn("commit-after-merge", out)

    def test_with_several_collections_each_gets_its_own_delete_and_create_step(self):
        out, _ = self._convert_with_setup_steps(["a", "b"], '{"settings": {}}')
        deletes = json.loads("[" + out["common_operations/delete_index.json"] + "]")
        self.assertEqual(
            [{"name": "delete-collection-" + c,
              "operation": {"operation-type": "delete-collection", "collection": c, "delete-configset": True,
                            "ignore-missing": True}} for c in ("a", "b")], deletes)
        creates = out["common_operations/create_index.json"]
        for c in ("a", "b"):
            self.assertIn('"collection": "%s"' % c, creates)
            self.assertIn('"configset-path": "configsets/%s"' % c, creates)
        self.assertEqual(2, creates.count('"operation-type": "create-collection"'))
        self.assertIn('"name": "create-collection-b"', creates)
        self.assertEqual(2, creates.count('"num-shards": {{ num_shards | default(1) }}'))

    def test_with_several_collections_a_bare_refresh_is_a_commit_of_each(self):
        out, _ = self._convert_with_setup_steps(["a", "b"], '{"settings": {}}')
        procedure = out["test_procedures/default.json"]
        for c in ("a", "b"):
            self.assertIn('"name": "commit-after-index-%s"' % c, procedure)
            self.assertIn('{"operation-type": "commit", "collection": "%s"}' % c, procedure)


class TestRenamedProcedures(unittest.TestCase):
    def _rename(self, files):
        from solrorbit.conversion.workload_converter import _rename_test_procedures
        with tempfile.TemporaryDirectory() as out:
            for name, text in files.items():
                with open(os.path.join(out, name), "w", encoding="utf-8") as f:
                    f.write(text)
            _rename_test_procedures(out, {"significant-text": "relatedness"})
            return {name: open(os.path.join(out, name), encoding="utf-8").read() for name in files}

    def test_a_procedure_is_renamed_and_an_operation_with_the_same_name_is_not(self):
        written = self._rename({
            "default.json": '[{"name": "significant-text", "schedule": [{"operation": "significant-text"}]}]',
            "operations.json": '{"name": "significant-text", "operation-type": "search"}',
            "corpus.json": '{"corpora": [{"name": "significant-text"}]}'})
        self.assertIn('"name": "relatedness"', written["default.json"])
        self.assertIn('{"operation": "significant-text"}', written["default.json"])
        self.assertEqual('{"name": "significant-text", "operation-type": "search"}', written["operations.json"])
        self.assertEqual('{"corpora": [{"name": "significant-text"}]}', written["corpus.json"])

class TestSearchAfter(unittest.TestCase):
    """search_after becomes a cursorMark built from the values, on a sort ending with the uniqueKey."""

    def setUp(self):
        from solrorbit.conversion import workload_converter as wc
        self.wc = wc
        wc._field_types.clear()
        wc._excluded_operations.clear()
        wc._setup.update(collection="c")
        for field, kind in (("geonameid", "plong"), ("population", "plong"), ("name", "string"), ("n", "pint"), ("ts", "pdate")):
            wc._field_types[("c", field)] = kind

    def _op(self, body):
        op = {"name": "after", "operation-type": "search", "body": body}
        issues = []
        _convert_operation(op, issues, [], "", "")
        return op, issues

    def test_ascending_and_descending_marks(self):
        op, _ = self._op({"track_total_hits": False, "query": {"match_all": {}}, "sort": [{"geonameid": "asc"}], "search_after": [5000000]})
        self.assertEqual({"query": "*:*", "sort": "geonameid asc,id asc", "params": {"minExactCount": 1, "cursorMark": "AoJwtIkTIX4="}}, op["body"])
        op, _ = self._op({"query": {"match_all": {}}, "sort": [{"geonameid": "desc"}], "search_after": [5000000]})
        self.assertEqual({"query": "*:*", "sort": "geonameid desc,id desc", "params": {"cursorMark": "AoJwtIkTIA=="}}, op["body"])

    def test_the_encoding_of_small_and_large_values(self):
        self.assertEqual("AoJgIX4=", self.wc._cursor_mark([0, "~"]))
        self.assertEqual("AoJwpOgDIX4=", self.wc._cursor_mark([1000000, "~"]))

    def test_what_was_not_measured_leaves_the_operation_out_with_the_reason(self):
        for body in ({"query": {"match_all": {}}, "sort": [{"name": "asc"}], "search_after": ["x"]},
                     {"query": {"match_all": {}}, "sort": [{"n": "asc"}], "search_after": [1]},
                     {"query": {"match_all": {}}, "sort": [{"population": "asc"}], "search_after": [-1]},
                     {"query": {"match_all": {}}, "sort": [{"population": "asc"}], "search_after": [1, 2]}):
            self.wc._excluded_operations.clear()
            op = {"name": "after", "operation-type": "search", "body": body}
            skipped = []
            kept = _convert_operation(op, [], skipped, "", "")
            self.assertFalse(kept, body)
            self.assertIn("search_after", self.wc._excluded_operations["after"], body)
            self.assertEqual(1, len(skipped), body)

    def test_a_bare_sort_field_gets_its_direction(self):
        op, _ = self._op({"query": {"match_all": {}}, "sort": ["geonameid"], "search_after": [5]})
        self.assertEqual("geonameid asc,id asc", op["body"]["sort"])
        op, _ = self._op({"query": {"match_all": {}}, "sort": [{"geonameid": {"order": "DESC"}}], "search_after": [5]})
        self.assertEqual("geonameid desc,id desc", op["body"]["sort"])

    def test_the_type_of_a_field_is_the_one_of_the_operations_own_collection(self):
        self.wc._field_types[("other", "geonameid")] = "pint"
        op = {"name": "after", "operation-type": "search", "index": "other",
              "body": {"query": {"match_all": {}}, "sort": [{"geonameid": "asc"}], "search_after": [5]}}
        skipped = []
        self.assertFalse(_convert_operation(op, [], skipped, "", ""))
        self.assertEqual(1, len(skipped))

    def test_a_sort_that_sets_missing_or_mode_is_not_turned_into_a_cursor(self):
        for spec in ({"order": "asc", "missing": "_first"}, {"order": "desc", "mode": "max"}):
            self.wc._excluded_operations.clear()
            op = {"name": "after", "operation-type": "search",
                  "body": {"query": {"match_all": {}}, "sort": [{"population": spec}], "search_after": [1]}}
            skipped = []
            self.assertFalse(_convert_operation(op, [], skipped, "", ""), spec)
            self.assertEqual(1, len(skipped), spec)

    def test_a_paged_operation_with_a_search_after_is_left_out(self):
        op = {"name": "paged-after", "operation-type": "paginated-search",
              "body": {"query": {"match_all": {}}, "sort": [{"geonameid": "asc"}], "search_after": [5]}}
        skipped = []
        self.assertFalse(_convert_operation(op, [], skipped, "", ""))
        self.assertIn("search_after", self.wc._excluded_operations["paged-after"])

    def test_a_date_sort_carries_the_instant_in_milliseconds(self):
        op, _ = self._op({"query": {"match_all": {}}, "sort": [{"ts": "asc"}], "search_after": ["2023-01-01T23:59:58.000Z"]})
        self.assertEqual("ts asc,id asc", op["body"]["sort"])
        self.assertEqual(self.wc._cursor_mark([1672617598000, "~"]), op["body"]["params"]["cursorMark"])
        op, _ = self._op({"query": {"match_all": {}}, "sort": [{"ts": "desc"}], "search_after": [1672617598000]})
        self.assertEqual(self.wc._cursor_mark([1672617598000, ""]), op["body"]["params"]["cursorMark"])

    def test_an_operation_whose_collection_is_a_template_uses_the_workloads_collection(self):
        op = {"name": "after", "operation-type": "search", "index": "__J_3__",
              "body": {"query": {"match_all": {}}, "sort": [{"ts": "desc"}], "search_after": ["2023-01-01T23:59:58.000Z"]}}
        self.assertTrue(_convert_operation(op, [], [], "", ""))
        self.assertIn("cursorMark", op["body"]["params"])

    def test_milliseconds_and_the_fraction_of_a_second_of_an_instant(self):
        self.assertEqual(1672531200123, self.wc._cursor_value("pdate", "2023-01-01T00:00:00.123Z"))
        self.assertEqual(1672531200100, self.wc._cursor_value("pdate", "2023-01-01T00:00:00.1Z"))
        self.assertEqual(1672531200000, self.wc._cursor_value("pdate", "2023-01-01T00:00:00Z"))

    def test_a_date_that_cannot_be_built_leaves_the_operation_out(self):
        for value in ("2023-01-01T00:00:00", "2023-02-30T00:00:00Z", "1969-12-31T23:59:59Z", "yesterday"):
            self.wc._excluded_operations.clear()
            op = {"name": "after", "operation-type": "search", "body": {"query": {"match_all": {}}, "sort": [{"ts": "asc"}], "search_after": [value]}}
            self.assertFalse(_convert_operation(op, [], [], "", ""), value)
            self.assertIn("search_after", self.wc._excluded_operations["after"], value)

    def test_a_list_of_collections_takes_the_field_types_of_its_first_known_collection(self):
        self.wc._field_types[("c2", "ts")] = "pdate"
        self.wc._setup.update(collection=None)  # as for a workload with several collections
        op = {"name": "after", "operation-type": "search", "collection": "c,c2",
              "body": {"query": {"match_all": {}}, "sort": [{"ts": "desc"}], "search_after": ["2023-01-01T23:59:58.000Z"]}}
        self.assertTrue(_convert_operation(op, [], [], "", ""))
        self.assertIn("cursorMark", op["body"]["params"])

    def test_a_date_with_no_time_is_midnight_utc(self):
        """OpenSearch reads `1998-06-10` in `strict_date_optional_time` as that day at 00:00 UTC (http_logs' mark)."""
        self.assertEqual(897436800000, self.wc._cursor_value("pdate", "1998-06-10"))
        op, _ = self._op({"query": {"match_all": {}}, "sort": [{"ts": "desc"}], "search_after": ["1998-06-10"]})
        self.assertEqual(self.wc._cursor_mark([897436800000, ""]), op["body"]["params"]["cursorMark"])

    def test_a_date_with_no_time_that_does_not_exist_or_has_no_zone_after_a_time_is_not_built(self):
        self.assertIsNone(self.wc._cursor_value("pdate", "1998-02-30"))
        self.assertIsNone(self.wc._cursor_value("pdate", "1998-06-10T12:00:00"))


class TestScrollConversion(unittest.TestCase):
    """A search with pages, OpenSearch Benchmark's scroll, becomes a paginated-search that pages with a cursor."""

    def _op(self, **extra):
        op = dict({"name": "scroll", "operation-type": "search", "pages": 25, "results-per-page": 1000,
                   "body": {"query": {"match_all": {}}}}, **extra)
        _convert_operation(op, [], [], "", "")
        return op

    def test_a_scroll_over_match_all(self):
        self.assertEqual({"name": "cursor_pagination", "operation-type": "paginated-search", "pages": 25, "results-per-page": 1000,
                          "q": "*:*", "sort": "id asc"}, self._op())

    def test_no_fl_so_whole_documents_come_back(self):
        self.assertNotIn("fl", self._op())

    def test_upstream_sort_and_filters_are_kept_with_the_key_last(self):
        op = self._op(body={"query": {"bool": {"filter": [{"range": {"population": {"gte": 5}}}]}}, "sort": [{"population": "desc"}]})
        self.assertEqual("population desc,id asc", op["sort"])
        self.assertEqual(["population:[5 TO *]"], op["fq"])

    def test_a_sort_already_ending_with_the_key_is_left_alone(self):
        self.assertEqual("id desc", self._op(body={"query": {"match_all": {}}, "sort": [{"id": "desc"}]})["sort"])

    def test_the_doc_sort_is_dropped_because_a_cursor_cannot_use_index_order(self):
        for sort in (["_doc"], [{"_doc": "asc"}], "_doc", {"_doc": {"order": "asc"}}):
            self.assertEqual("id asc", self._op(body={"query": {"match_all": {}}, "sort": sort})["sort"], sort)

    def test_the_other_clauses_of_a_sort_with_doc_are_kept(self):
        op = self._op(body={"query": {"match_all": {}}, "sort": [{"population": "desc"}, "_doc"]})
        self.assertEqual("population desc,id asc", op["sort"])

    def test_a_raw_request_to_the_search_path_is_a_search_with_a_translated_body(self):
        op = {"name": "s", "operation-type": "raw-request", "path": "/_search", "method": "POST",
              "body": {"size": 0, "query": {"term": {"AdvEngineID": {"value": 3}}}}}
        issues = []
        _convert_operation(op, issues, [], "", "")
        self.assertEqual("search", op["operation-type"])
        self.assertNotIn("path", op)
        self.assertNotIn("method", op)
        self.assertEqual("AdvEngineID:3", op["body"]["query"])
        self.assertEqual([], issues)

    def test_a_raw_request_to_another_path_stays_a_raw_request(self):
        op = {"name": "h", "operation-type": "raw-request", "path": "/_cluster/health", "method": "GET"}
        _convert_operation(op, [], [], "", "")
        self.assertEqual("raw-request", op["operation-type"])
        self.assertEqual("/_cluster/health", op["path"])

    def test_a_search_without_pages_is_not_a_scroll(self):
        op = {"name": "s", "operation-type": "search", "body": {"query": {"match_all": {}}}}
        _convert_operation(op, [], [], "", "")
        self.assertEqual("search", op["operation-type"])


class TestInertKeys(unittest.TestCase):
    def _drop(self, text):
        from solrorbit.conversion import workload_converter as wc
        out = tempfile.mkdtemp()
        with open(os.path.join(out, "w.json"), "w", encoding="utf-8") as f:
            f.write(text)
        wc._drop_inert_keys(out)
        with open(os.path.join(out, "w.json"), encoding="utf-8") as f:
            return f.read()

    def test_a_comment_key_is_removed_wherever_it_stands(self):
        first = self._drop('{"#COMMENT": "note", "a": 1, "b": 2}')
        last = self._drop('{"a": 1, "b": 2, "#COMMENT": "note"}')
        self.assertEqual({"a": 1, "b": 2}, json.loads(first))
        self.assertEqual({"a": 1, "b": 2}, json.loads(last))

    def test_the_top_level_data_url_is_removed(self):
        self.assertEqual({"version": 2, "corpora": []},
                         json.loads(self._drop('{"version": 2, "data-url": "https://example.org/c", "corpora": []}')))

    def test_text_without_one_is_untouched(self):
        text = '{"a": "#COMMENT is not a key here", "b": 2}'
        self.assertEqual(text, self._drop(text))


class TestDescriptions(unittest.TestCase):
    def test_a_description_says_solr_and_nothing_else_changes(self):
        from solrorbit.conversion import workload_converter as wc
        out = tempfile.mkdtemp()
        text = ('{"description": "queries OpenSearch while indexing, \\"OpenSearch\\" twice", '
                '"name": "OpenSearch stays", "other": "OpenSearchy"}')
        with open(os.path.join(out, "w.json"), "w", encoding="utf-8") as f:
            f.write(text)
        wc._name_solr_in_descriptions(out)
        with open(os.path.join(out, "w.json"), encoding="utf-8") as f:
            read = json.load(f)
        self.assertEqual('queries Solr while indexing, "Solr" twice', read["description"])
        self.assertEqual("OpenSearch stays", read["name"])
        self.assertEqual("OpenSearchy", read["other"])

    def test_a_converted_workload_has_no_data_url_and_says_solr(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            src, dst = os.path.join(tmpdir, "w"), os.path.join(tmpdir, "out")
            os.makedirs(os.path.join(src, "test_procedures"))
            with open(os.path.join(src, "workload.json"), "w") as f:
                json.dump({"indices": [], "challenges": [], "data-url": "https://example.org/c"}, f)
            with open(os.path.join(src, "test_procedures", "default.json"), "w") as f:
                f.write('{"name": "default", "description": "queries OpenSearch", "schedule": []}')
            convert_opensearch_workload(src, dst)
            with open(os.path.join(dst, "test_procedures", "default.json")) as f:
                self.assertIn("queries Solr", f.read())
            with open(os.path.join(dst, "workload.json")) as f:
                self.assertNotIn("data-url", f.read())

class TestWorkloadsParts(unittest.TestCase):
    """The cluster-health and force-merge parts of a converted workload are written for Solr."""

    def _write(self, files):
        from solrorbit.conversion import workload_converter as wc
        out = tempfile.mkdtemp()
        os.makedirs(os.path.join(out, "common_operations"))
        for name, text in files.items():
            with open(os.path.join(out, "common_operations", name), "w", encoding="utf-8") as f:
                f.write(text)
        issues = []
        wc._write_workloads_parts(out, issues)
        read = {}
        for name in files:
            with open(os.path.join(out, "common_operations", name), encoding="utf-8") as f:
                read[name] = f.read()
        return read, issues

    def test_the_converted_upstream_parts_are_replaced(self):
        read, issues = self._write({
            "check_cluster_health.json": '{"name": "check-cluster-health", "operation": {"operation-type": "cluster-health"}}',
            "force_merge.json": '{"operation": {"operation-type": "optimize"}}, {"operation": {"operation-type": "wait-for-merges"}}'})
        self.assertIn("action=CLUSTERSTATUS", read["check_cluster_health.json"])
        self.assertNotIn("cluster-health", read["check_cluster_health.json"].replace("check-cluster-health", ""))
        self.assertNotIn("wait-for-merges", read["force_merge.json"])
        self.assertIn("{% if max_segments is defined %}", read["force_merge.json"])
        # the part upstream gives the force-merge a request timeout of its own
        self.assertIn('"request-timeout": {{ request_timeout | default(60) | tojson }}', read["force_merge.json"])
        self.assertEqual(2, len(issues))

    def test_a_conversion_writes_them(self):
        with tempfile.TemporaryDirectory() as tmpdir, tempfile.TemporaryDirectory() as dst:
            shared = os.path.join(tmpdir, "common_operations")
            os.makedirs(shared)
            with open(os.path.join(shared, "check_cluster_health.json"), "w") as f:
                f.write('{"name": "check-cluster-health", "operation": {"operation-type": "cluster-health", "index": "{{ index_name }}"}}')
            with open(os.path.join(shared, "force_merge.json"), "w") as f:
                f.write('{"operation": {"operation-type": "force-merge"}},\n'
                        '{"name": "wait-until-merges-finish", "operation": {"operation-type": "index-stats", "index": "_all", '
                        '"condition": {"path": "_all.total.merges.current", "expected-value": 0}, "retry-until-success": true}}')
            src = os.path.join(tmpdir, "w")
            os.makedirs(os.path.join(src, "test_procedures"))
            with open(os.path.join(src, "workload.json"), "w") as f:
                json.dump({"indices": [], "challenges": []}, f)
            with open(os.path.join(src, "test_procedures", "default.json"), "w") as f:
                f.write('{"name": "default", "schedule": [\n'
                        '{{ benchmark.collect(parts="../../common_operations/check_cluster_health.json") }},\n'
                        '{{ benchmark.collect(parts="../../common_operations/force_merge.json") }}\n]}')
            convert_opensearch_workload(src, dst)
            with open(os.path.join(dst, "common_operations", "check_cluster_health.json")) as f:
                self.assertIn("action=CLUSTERSTATUS", f.read())
            with open(os.path.join(dst, "common_operations", "force_merge.json")) as f:
                self.assertNotIn("wait-for-merges", f.read())

    def test_a_part_that_is_not_the_converted_upstream_one_is_left_alone(self):
        text = '{"name": "mine", "operation": {"operation-type": "raw-request", "method": "GET", "path": "/x"}}'
        read, issues = self._write({"check_cluster_health.json": text, "force_merge.json": text})
        self.assertEqual({"check_cluster_health.json": text, "force_merge.json": text}, read)
        self.assertEqual([], issues)

    def test_a_workload_without_shared_parts_is_left_alone(self):
        from solrorbit.conversion import workload_converter as wc
        out = tempfile.mkdtemp()
        wc._write_workloads_parts(out, [])
        self.assertEqual([], os.listdir(out))


class TestWorkloadsTasks(unittest.TestCase):
    """The same steps written inline in a procedure."""

    PROCEDURE = """[{
  "name": "default",
  "schedule": [
    {"name": "check-cluster-health", "operation": {"operation-type": "cluster-health", "collection": "{{ index_name }}"}},
    {"operation": {"operation-type": "optimize", "request-timeout": {{ request_timeout | default(60) | tojson }}}},
    {"name": "refresh-after-force-merge", "operation": {"operation-type": "commit", "collection": "geonames"}},
    {"name": "wait-until-merges-finish", "operation": {"operation-type": "wait-for-merges"}},
    {"name": "keep", "operation": {"operation-type": "search"}}
  ]
}]"""

    def _convert(self, text):
        from solrorbit.conversion import workload_converter as wc
        out = tempfile.mkdtemp()
        os.makedirs(os.path.join(out, "test_procedures"))
        with open(os.path.join(out, "test_procedures", "default.json"), "w", encoding="utf-8") as f:
            f.write(text)
        issues = []
        wc._write_workloads_tasks(out, issues)
        with open(os.path.join(out, "test_procedures", "default.json"), encoding="utf-8") as f:
            return f.read(), issues

    def test_the_health_check_and_the_optimize_are_written_for_solr_and_the_steps_after_it_are_left_out(self):
        text, issues = self._convert(self.PROCEDURE)
        self.assertIn("action=CLUSTERSTATUS", text)
        self.assertNotIn('"cluster-health"', text.replace("check-cluster-health", ""))
        self.assertIn('{"operation-type": "optimize", "request-timeout": {{ request_timeout | default(60) | tojson }}'
                      '{% if max_segments is defined %}', text)
        self.assertNotIn("refresh-after-force-merge", text)
        self.assertNotIn("wait-until-merges-finish", text)
        self.assertIn('"name": "keep"', text)
        self.assertEqual(4, len(issues))

    def test_the_collection_an_inline_force_merge_names_is_kept(self):
        text, _ = self._convert(self.PROCEDURE.replace(
            '{"operation-type": "optimize", "request-timeout"', '{"operation-type": "optimize", "collection": "osm", "request-timeout"'))
        self.assertIn('{"operation-type": "optimize", "collection": "osm", "request-timeout"', text)

    def test_the_request_timeout_of_a_force_merge_is_kept_as_it_is_written(self):
        text, _ = self._convert(self.PROCEDURE.replace('{{ request_timeout | default(60) | tojson }}', "7200"))
        self.assertIn('{"operation-type": "optimize", "request-timeout": 7200{% if max_segments is defined %}', text)

    def test_a_force_merge_named_by_its_type_is_an_optimize_with_the_request_timeout_of_the_shared_part(self):
        # noaa and vectorsearch write {"operation": "force-merge"} and define no operation of that name: solr-orbit has no runner for it
        text, issues = self._convert('[{"name": "p", "schedule": [\n  {"operation": "force-merge", "clients": 1},\n'
                                     '  {"operation": "match_all", "clients": 1}\n]}]')
        self.assertIn('"operation": {"operation-type": "optimize", "request-timeout": {{ request_timeout | default(60) | tojson }}'
                      '{% if max_segments is defined %}, "max-segments": {{ max_segments }}{% endif %}},\n    "clients": 1'.replace("\n    ", " "), text)
        self.assertNotIn('"force-merge"', text)
        self.assertIn('"operation": "match_all"', text)
        self.assertEqual(1, len(issues))

    def test_an_optimize_a_workload_wrote_itself_without_a_request_timeout_is_left_as_it_is(self):
        text, _ = self._convert(self.PROCEDURE.replace(', "request-timeout": {{ request_timeout | default(60) | tojson }}', ""))
        self.assertIn('{"operation-type": "optimize"}', text)
        self.assertNotIn("request-timeout", text)

    def test_the_task_after_a_force_merge_is_left_out_under_the_name_the_rename_gives_it(self):
        text, issues = self._convert(self.PROCEDURE.replace("refresh-after-force-merge", "commit-after-force-merge"))
        self.assertNotIn("commit-after-force-merge", text)
        self.assertNotIn("wait-until-merges-finish", text)
        self.assertEqual(4, len(issues))

    def test_a_whole_conversion_leaves_out_the_task_after_the_force_merge(self):
        src, dst = tempfile.mkdtemp(), tempfile.mkdtemp()
        with open(os.path.join(src, "workload.json"), "w") as f:
            json.dump({"indices": [{"name": "c"}], "operations": [], "challenges": []}, f)
        os.makedirs(os.path.join(src, "test_procedures"))
        with open(os.path.join(src, "test_procedures", "default.json"), "w") as f:
            f.write('{"name": "default", "schedule": [\n'
                    '  {"operation": {"operation-type": "force-merge", "request-timeout": {{ request_timeout | default(60) }}}},\n'
                    '  {"name": "refresh-after-force-merge", "operation": "refresh"},\n'
                    '  {"name": "keep", "operation": {"operation-type": "search"}}\n]}')
        convert_opensearch_workload(src, dst)
        with open(os.path.join(dst, "test_procedures", "default.json")) as f:
            out = f.read()
        self.assertNotIn("after-force-merge", out)
        self.assertIn('"name": "keep"', out)

    def test_a_procedure_with_none_of_them_is_untouched(self):
        text = '[{"name": "p", "schedule": [{"name": "keep", "operation": {"operation-type": "search"}}]}]'
        converted, issues = self._convert(text)
        self.assertEqual(text, converted)
        self.assertEqual([], issues)


    def test_vectorsearch_keeps_the_procedures_whose_parameter_source_and_scheduler_it_carries(self):
        # corpus-search and the random-vector procedures need parameter sources and shaped-search a scheduler, all registered by the workload of Solr; train-test is not carried
        root = tempfile.mkdtemp()
        src, dst = os.path.join(root, "vectorsearch"), tempfile.mkdtemp()
        os.makedirs(os.path.join(src, "test_procedures"))
        with open(os.path.join(src, "workload.json"), "w") as f:
            json.dump({"indices": [{"name": "c"}], "operations": [], "challenges": []}, f)
        with open(os.path.join(src, "test_procedures", "default.json"), "w") as f:
            f.write('[{"name": "corpus-search", "schedule": [{"operation": {"name": "q", "operation-type": "vector-search"}}]},\n'
                    ' {"name": "shaped-search", "schedule": [{"operation": {"name": "s", "operation-type": "vector-search"}, "schedule": "shape"}]},\n'
                    ' {"name": "random-vector-index-only", "schedule": [{"operation": {"name": "r", "operation-type": "bulk", '
                    '"param-source": "random-vector-bulk-param-source"}}]},\n'
                    ' {"name": "random-vector-search-only", "schedule": [{"operation": {"name": "q", "operation-type": "search", '
                    '"param-source": "random-vector-search-param-source"}}]},\n'
                    ' {"name": "train-test", "schedule": [{"operation": {"name": "t", "operation-type": "train-knn-model"}}]}]')
        convert_opensearch_workload(src, dst)
        with open(os.path.join(dst, "test_procedures", "default.json")) as f:
            out = f.read()
        self.assertIn('"name": "corpus-search"', out)
        self.assertIn('"name": "shaped-search"', out)
        self.assertIn('"schedule": "shape"', out)
        self.assertIn('"name": "random-vector-index-only"', out)
        self.assertIn('"name": "random-vector-search-only"', out)
        self.assertNotIn("train-test", out)


class TestVectorsearchCollections(unittest.TestCase):
    """Several collections declared by templates: each keeps its own config set whatever name the conversion is given, the unused
    ones are cut, and the faiss tasks of the combined-engine procedure go while its lucene tasks stay."""

    INDEX = ('{"settings": {"index": {"knn": true}}, "mappings": {"properties": {"v": {"type": "knn_vector", "dimension": 4, '
             '"method": {"name": "hnsw", "space_type": "l2", "engine": "lucene"%s}}}}}')

    def _convert(self, params):
        root = tempfile.mkdtemp()
        src, dst = os.path.join(root, "vectorsearch"), tempfile.mkdtemp()
        os.makedirs(os.path.join(src, "indices"))
        os.makedirs(os.path.join(src, "test_procedures"))
        with open(os.path.join(src, "indices", "plain.json"), "w") as f:
            f.write(self.INDEX % "")
        with open(os.path.join(src, "indices", "quantized.json"), "w") as f:
            f.write(self.INDEX % ', "parameters": {"encoder": {"name": "sq", "parameters": {"bits": 1}}}')
        with open(os.path.join(src, "workload.json"), "w") as f:
            f.write('''{% import "benchmark.helpers" as benchmark with context %}
{"version": 2, "description": "d",
  "indices": [
    {"name": "{{ target_index_name | default('target_index') }}", "body": "{{ target_index_body }}"},
    {"name": "{{ faiss_fp32_index_name | default('faiss_fp32_index') }}", "body": "indices/plain.json"},
    {"name": "{{ lucene_sq_index_name | default('lucene_sq_index') }}", "body": "indices/quantized.json"}
  ],
  "operations": [],
  "test_procedures": [{"name": "combined-engine-test", "schedule": [
    {"operation": {"name": "delete-index-faiss-fp32", "operation-type": "delete-index", "index": "faiss_fp32_index"}},
    {"operation": {"name": "delete-index-lucene-sq", "operation-type": "delete-index", "index": "lucene_sq_index"}}]}]}''')
        convert_opensearch_workload(src, dst, params)
        with open(os.path.join(dst, "workload.json")) as f:
            workload = f.read()
        return dst, workload

    def test_each_collection_keeps_its_own_config_set_under_given_names(self):
        params = {"target_index_name": "mine", "target_index_body": "indices/plain.json", "lucene_sq_index_name": "sq"}
        dst, workload = self._convert(params)
        self.assertIn('"configset-path": "configsets/mine"', workload)
        self.assertIn('"configset-path": "configsets/sq"', workload)
        self.assertNotIn("faiss_fp32_index", workload)
        self.assertNotIn('"body"', workload)
        with open(os.path.join(dst, "configsets", "sq", "schema.xml")) as f:
            self.assertIn("BinaryQuantizedDenseVectorField", f.read())
        with open(os.path.join(dst, "configsets", "mine", "schema.xml")) as f:
            self.assertNotIn("Quantized", f.read())

    def test_the_faiss_tasks_go_and_the_lucene_tasks_stay(self):
        params = {"target_index_name": "mine", "target_index_body": "indices/plain.json"}
        _, workload = self._convert(params)
        self.assertNotIn("delete-index-faiss-fp32", workload)
        self.assertIn("delete-index-lucene-sq", workload)
        self.assertIn('"name": "combined-engine-test"', workload)


class TestVectorsearchEfSearch(unittest.TestCase):
    """OpenSearch's ``hnsw_ef_search`` reaches every vector-search operation as ``ef_search``, which a search by parent needs for its breadth."""

    PROCEDURE = """[
  {"name": "default", "schedule": [
    {"operation": {"name": "plain", "operation-type": "vector-search", "index": "t", "k": 5}, "clients": 1},
    {"operation": {"name": "own", "operation-type": "vector-search", "index": "t", "k": 5, "ef_search": 7}, "clients": 1}
  ]}
]"""

    def _convert(self, params):
        with tempfile.TemporaryDirectory() as tmpdir, tempfile.TemporaryDirectory() as dst:
            src = os.path.join(tmpdir, "w")
            os.makedirs(os.path.join(src, "test_procedures"))
            with open(os.path.join(src, "workload.json"), "w") as f:
                json.dump({"indices": [], "challenges": []}, f)
            with open(os.path.join(src, "test_procedures", "default.json"), "w") as f:
                f.write(self.PROCEDURE)
            convert_opensearch_workload(src, dst, params)
            with open(os.path.join(dst, "test_procedures", "default.json")) as f:
                return f.read()

    def test_a_vector_search_takes_hnsw_ef_search_when_it_is_given(self):
        text = self._convert({"hnsw_ef_search": 100})
        self.assertEqual(text.count("{% if hnsw_ef_search is defined %}"), 1)
        self.assertIn('{% if hnsw_ef_search is defined %}"ef_search": {{ hnsw_ef_search }}, {% endif %}', text)

    def test_an_operation_that_names_ef_search_is_left_as_it_is(self):
        text = self._convert({"hnsw_ef_search": 100})
        self.assertIn('"ef_search": 7', text)
        self.assertEqual(text.count('"ef_search"'), 2)


class TestVectorsearchRandomSearchBody(unittest.TestCase):
    """A random-vector-search whose request body only names the fields a hit returns keeps its search, since the {!knn} query returns its own."""

    def _convert(self, body, source="random-vector-search-param-source"):
        procedure = json.dumps([{"name": "default", "schedule": [
            {"operation": {"name": "random-vector-search", "operation-type": "search", "param-source": source,
                           "k": 5, "body": body, "index_name": "t"}, "clients": 1}]}])
        with tempfile.TemporaryDirectory() as tmpdir, tempfile.TemporaryDirectory() as dst:
            src = os.path.join(tmpdir, "w")
            os.makedirs(os.path.join(src, "test_procedures"))
            with open(os.path.join(src, "workload.json"), "w") as f:
                json.dump({"indices": [], "challenges": []}, f)
            with open(os.path.join(src, "test_procedures", "default.json"), "w") as f:
                f.write(procedure)
            convert_opensearch_workload(src, dst, {})
            with open(os.path.join(dst, "test_procedures", "default.json")) as f:
                return f.read()

    def test_field_selectors_do_not_remove_the_search(self):
        text = self._convert({"docvalue_fields": ["_id"], "stored_fields": "_none_", "_source": False})
        self.assertIn("random-vector-search", text)
        self.assertNotIn("docvalue_fields", text)

    def test_a_body_with_another_key_still_removes_the_search(self):
        text = self._convert({"docvalue_fields": ["_id"], "post_filter": {"term": {"a": 1}}})
        self.assertNotIn("random-vector-search", text)

    def test_another_param_source_keeps_the_rule_that_an_untranslated_key_removes_the_operation(self):
        text = self._convert({"docvalue_fields": ["_id"], "stored_fields": "_none_"}, source="some-other-source")
        self.assertNotIn("some-other-source", text)


class TestVectorsearchBackup(unittest.TestCase):
    """vectorsearch backs a collection up and restores it by the Collections API; the register and wait steps go, and another workload still leaves snapshots out."""

    PROCEDURES = """[
  {"name": "snapshot-create", "default": false, "schedule": [
    {"operation": {"name": "register-snapshot-repository", "operation-type": "create-snapshot-repository", "repository": "r",
                   "body": {"type": "s3", "settings": {{ snapshot_repository_settings | default({}) | tojson }}}}},
    {"operation": {"name": "create-snapshot", "operation-type": "create-snapshot", "repository": "r", "snapshot": "{{ snapshot_name }}",
                   "wait-for-completion": false, "body": {"indices": "{{ target_index_name | default('t') }}", "include_global_state": false}}},
    {"operation": {"name": "wait-for-snapshot", "operation-type": "wait-for-snapshot-create", "repository": "r", "snapshot": "{{ snapshot_name }}"}}]},
  {"name": "snapshot-restore", "default": true, "schedule": [
    {"operation": {"name": "restore-snapshot", "operation-type": "restore-snapshot", "repository": "r", "snapshot": "{{ snapshot_name }}",
                   "body": {"indices": "{{ target_index_name | default('t') }}"}}},
    {"operation": {"name": "wait-for-restore-recovery", "operation-type": "wait-for-recovery", "index": "{{ target_index_name | default('t') }}"}}]}
]"""

    def _convert(self, folder):
        root = tempfile.mkdtemp()
        src, dst = os.path.join(root, folder), tempfile.mkdtemp()
        os.makedirs(os.path.join(src, "test_procedures"))
        with open(os.path.join(src, "workload.json"), "w") as f:
            json.dump({"indices": [], "challenges": []}, f)
        with open(os.path.join(src, "test_procedures", "default.json"), "w") as f:
            f.write(self.PROCEDURES)
        convert_opensearch_workload(src, dst, {"snapshot_name": "s"})
        with open(os.path.join(dst, "test_procedures", "default.json")) as f:
            return f.read()

    def test_the_backup_and_the_restore_are_kept_and_the_register_and_wait_steps_go(self):
        text = self._convert("vectorsearch")
        self.assertIn('"operation-type": "backup-collection"', text)
        self.assertIn('"operation-type": "restore-collection"', text)
        self.assertIn('"backup-name": "{{ snapshot_name }}"', text)
        # a workload run without the parameter must still load: Jinja2 raises on an attribute of an undefined name
        self.assertIn('"location": "{{ (snapshot_repository_settings | default({})).location }}"', text)
        import jinja2
        rendered = jinja2.Environment().from_string(text).render()
        self.assertIn('"location": ""', rendered)
        for gone in ("create-snapshot-repository", "wait-for-snapshot-create", "wait-for-recovery", "register-snapshot-repository"):
            self.assertNotIn(gone, text)

    def test_another_workload_still_leaves_snapshots_out(self):
        text = self._convert("geonames")
        self.assertNotIn("backup-collection", text)
        self.assertNotIn("restore-collection", text)


class TestMetricsOperationNames(unittest.TestCase):
    """index-stats and node-stats become collection-metrics and node-metrics, with their parameters, wherever they are named."""

    PROCEDURES = """[
  {
    "name": "default",
    "schedule": [
      {
        "operation": "index-stats",
        "iterations": {{ index_stats_iterations or iterations | default(1000) | tojson }},
        "clients": {{ index_stats_search_clients or search_clients | default(1) }}
      },
      {
        "operation": "node-stats",
        "iterations": {{ node_stats_iterations or iterations | default(1000) | tojson }}
      },
      {
        "name": "named",
        "operation": {"operation-type": "index-stats", "index": "geonames"}
      }
    ]
  }
]"""

    def _convert(self):
        with tempfile.TemporaryDirectory() as tmpdir, tempfile.TemporaryDirectory() as dst:
            src = os.path.join(tmpdir, "w")
            os.makedirs(os.path.join(src, "test_procedures"))
            with open(os.path.join(src, "workload.json"), "w") as f:
                json.dump({"indices": [], "challenges": []}, f)
            with open(os.path.join(src, "test_procedures", "default.json"), "w") as f:
                f.write(self.PROCEDURES)
            convert_opensearch_workload(src, dst)
            with open(os.path.join(dst, "test_procedures", "default.json")) as f:
                return f.read()

    def test_the_bare_names_and_the_operation_types_are_renamed(self):
        out = self._convert()
        self.assertIn('"operation": "collection-metrics"', out)
        self.assertIn('"operation": "node-metrics"', out)
        self.assertIn('"operation-type": "collection-metrics"', out)
        self.assertNotIn("index-stats", out)
        self.assertNotIn("node-stats", out)

    def test_the_parameters_are_renamed_with_them(self):
        out = self._convert()
        self.assertIn("collection_metrics_iterations", out)
        self.assertIn("collection_metrics_search_clients", out)
        self.assertIn("node_metrics_iterations", out)
        self.assertNotIn("index_stats", out)
        self.assertNotIn("node_stats", out)

    def test_a_merge_wait_is_still_a_wait_for_merges(self):
        op = {"name": "wait-until-merges-finish", "operation-type": "index-stats", "index": "_all",
              "condition": {"path": "_all.total.merges.current", "expected-value": 0}}
        _convert_operation(op, [], [], "", "")
        self.assertEqual("wait-for-merges", op["operation-type"])
class TestExcludedOperations(unittest.TestCase):
    """An operation the translator cannot carry is left out and reported, never emitted as a stub."""

    def setUp(self):
        _excluded_operations.clear()

    def _op(self, name, body):
        op = {"name": name, "operation-type": "search", "body": body}
        skipped = []
        return op, _convert_operation(op, [], skipped, "", ""), skipped

    def test_a_search_with_pages_and_an_untranslatable_query_is_left_out_not_run_as_a_match_all(self):
        op = {"name": "paged", "operation-type": "search", "pages": 3, "results-per-page": 10,
              "body": {"query": {"script_score": {"query": {"match_all": {}}, "script": {}}}}}
        skipped = []
        kept = _convert_operation(op, [], skipped, "", "")
        self.assertFalse(kept)
        self.assertIn("script_score", _excluded_operations["paged"])
        self.assertEqual(1, len(skipped))

    def test_an_operation_whose_body_file_cannot_be_translated_is_left_out(self):
        with tempfile.TemporaryDirectory() as src, tempfile.TemporaryDirectory() as out:
            with open(os.path.join(src, "q.json"), "w") as f:
                json.dump({"query": {"script_score": {"query": {"match_all": {}}, "script": {}}}}, f)
            op = {"name": "from-file", "operation-type": "search", "body-params": {"body": "q.json"}}
            skipped = []
            kept = _convert_operation(op, [], skipped, src, out)
            self.assertFalse(kept)
            self.assertIn("q.json", _excluded_operations["from-file"])
            self.assertFalse(os.path.exists(os.path.join(out, "q.json")))

    def test_an_untranslatable_query_leaves_the_operation_out_with_its_reason(self):
        _, kept, skipped = self._op("scripted", {"query": {"script_score": {"query": {"match_all": {}}, "script": {}}}})
        self.assertFalse(kept)
        self.assertIn("scripted", _excluded_operations)
        self.assertIn("script_score", _excluded_operations["scripted"])
        self.assertEqual(["scripted (not translated: %s)" % _excluded_operations["scripted"][len("not translated: "):]], skipped)

    def test_an_unsupported_aggregation_leaves_the_operation_out(self):
        _, kept, _ = self._op("sampled", {"size": 0, "aggs": {"s": {"sampler": {"shard_size": 100}}}})
        self.assertFalse(kept)
        self.assertIn("sampler", _excluded_operations["sampled"])

    def test_a_translatable_operation_is_kept_and_translated(self):
        op, kept, skipped = self._op("all", {"query": {"match_all": {}}})
        self.assertTrue(kept)
        self.assertEqual({}, _excluded_operations)
        self.assertEqual([], skipped)
        self.assertEqual("*:*", op["body"]["query"])

    def test_an_operation_type_with_no_solr_counterpart_is_left_out_with_a_reason(self):
        op = {"name": "polling-ingest", "operation-type": "produce-stream-message"}
        self.assertFalse(_convert_operation(op, [], [], "", ""))
        self.assertIn("produce-stream-message", _excluded_operations["polling-ingest"])


class TestRemoveExcludedTasks(unittest.TestCase):
    PROCEDURES = """[
    {
      "name": "default",
      "schedule": [
        {
          "operation": "keep-first",
          "iterations": {{ keep_first_iterations or iterations | default(10) | tojson }}
        },
        {
          "operation": "gone",
          "iterations": {{ gone_iterations or iterations | default(10) | tojson }}
        },
        {
          "parallel": {
            "tasks": [
              {"operation": "keep-second"},
              {"operation": "gone"}
            ]
          }
        }
      ]
    },
    {
      "name": "only-for-gone",
      "schedule": [
        {"operation": "gone"},
        {"operation": "keep-third"}
      ]
    }
]"""

    def setUp(self):
        _excluded_operations.clear()
        _excluded_operations["gone"] = "no Solr translation"

    def _run(self, files, workload="w"):
        with tempfile.TemporaryDirectory() as out:
            os.makedirs(os.path.join(out, "test_procedures"))
            for name, text in files.items():
                with open(os.path.join(out, "test_procedures", name), "w", encoding="utf-8") as f:
                    f.write(text)
            issues = []
            _remove_excluded_tasks(out, workload, issues)
            result = {}
            for name in files:
                path = os.path.join(out, "test_procedures", name)
                result[name] = open(path, encoding="utf-8").read() if os.path.exists(path) else None
            return result, issues

    def test_tasks_of_a_skipped_operation_are_removed_wherever_they_stand(self):
        result, issues = self._run({"default.json": self.PROCEDURES})
        text = result["default.json"]
        self.assertNotIn('"gone"', text)
        for kept in ("keep-first", "keep-second", "keep-third"):
            self.assertIn('"%s"' % kept, text)
        self.assertEqual(3, len([i for i in issues if "task of 'gone'" in i]))
        self.assertEqual(3, len(issues))
        # what is left is still a comma-correct list: Jinja2 expressions aside, it parses
        rendered = text.replace("{{ keep_first_iterations or iterations | default(10) | tojson }}", "10")
        self.assertEqual(["default", "only-for-gone"], [p["name"] for p in json.loads(rendered)])

    def test_a_listed_procedure_is_removed_for_its_workload_only(self):
        from solrorbit.conversion import workload_converter as wc
        wc._EXCLUDED_PROCEDURES[("w", "only-for-gone")] = "reason"
        try:
            result, issues = self._run({"default.json": self.PROCEDURES})
            self.assertNotIn("only-for-gone", result["default.json"])
            self.assertTrue(any("procedure 'only-for-gone': reason" in i for i in issues))
            other, _ = self._run({"default.json": self.PROCEDURES}, workload="other")
            self.assertIn("only-for-gone", other["default.json"])
        finally:
            del wc._EXCLUDED_PROCEDURES[("w", "only-for-gone")]

    def test_a_file_that_held_only_a_removed_procedure_is_deleted(self):
        from solrorbit.conversion import workload_converter as wc
        wc._EXCLUDED_PROCEDURES[("w", "alone")] = "reason"
        try:
            result, _ = self._run({"alone.json": '{\n  "name": "alone",\n  "schedule": [ {"operation": "x"} ]\n}\n'})
            self.assertIsNone(result["alone.json"])
        finally:
            del wc._EXCLUDED_PROCEDURES[("w", "alone")]

    def test_nothing_is_touched_when_nothing_was_skipped(self):
        _excluded_operations.clear()
        result, issues = self._run({"default.json": self.PROCEDURES})
        self.assertEqual(self.PROCEDURES, result["default.json"])
        self.assertEqual([], issues)


class TestTrailingCommas(unittest.TestCase):
    def test_a_comma_before_the_closing_bracket_goes_and_the_others_stay(self):
        from solrorbit.conversion.workload_converter import _without_trailing_commas
        text = '{"schedule": [\n {% with a=1 %}\n {{ benchmark.collect(parts="x.json") }},\n {% endwith %}\n ], "n": [1, 2], "s": "a,]"}'
        self.assertEqual('{"schedule": [\n {% with a=1 %}\n {{ benchmark.collect(parts="x.json") }}\n {% endwith %}\n ], "n": [1, 2], "s": "a,]"}',
                         _without_trailing_commas(text))

    def test_a_comma_before_an_expression_is_not_a_trailing_comma(self):
        from solrorbit.conversion.workload_converter import _without_trailing_commas
        text = '[{"a": 1},\n {{ benchmark.collect(parts="x.json") }}\n ]'
        self.assertEqual(text, _without_trailing_commas(text))

    def test_a_procedure_left_with_only_its_setup_stays_loadable(self):
        with tempfile.TemporaryDirectory() as out:
            os.makedirs(os.path.join(out, "test_procedures"))
            path = os.path.join(out, "test_procedures", "default.json")
            with open(path, "w", encoding="utf-8") as f:
                f.write('[{"name": "p", "schedule": [\n {{ benchmark.collect(parts="setup.json") }},\n'
                        ' {"operation": "gone"}\n ]}]')
            _excluded_operations.clear()
            _excluded_operations["gone"] = "no Solr translation"
            _remove_excluded_tasks(out, "w", [])
            with open(path, encoding="utf-8") as f:
                self.assertEqual('[{"name": "p", "schedule": [\n {{ benchmark.collect(parts="setup.json") }}\n ]}]', f.read())


class TestSnapshotBranch(unittest.TestCase):
    SETUP = ('{% if use_snapshot %}\n  {% with a=1 %}\n    {{ benchmark.collect(parts="restore_snapshot.json") }}\n  {% endwith %}\n'
             '{% else %}\n  {{ benchmark.collect(parts="create_index.json") }},\n  {{ benchmark.collect(parts="index_append.json") }}\n{% endif %}')

    def test_only_the_indexing_path_is_kept_and_the_restore_part_is_deleted(self):
        from solrorbit.conversion import workload_converter as wc
        out = tempfile.mkdtemp()
        os.makedirs(os.path.join(out, "common_operations"))
        for name, text in (("workload_setup.json", self.SETUP), ("restore_snapshot.json", "{}"), ("other.json", "{% if x %}a{% endif %}")):
            with open(os.path.join(out, "common_operations", name), "w", encoding="utf-8") as f:
                f.write(text)
        issues = []
        wc._drop_snapshot_branch(out, issues)
        with open(os.path.join(out, "common_operations", "workload_setup.json"), encoding="utf-8") as f:
            kept = f.read()
        self.assertEqual('{{ benchmark.collect(parts="create_index.json") }},\n  {{ benchmark.collect(parts="index_append.json") }}', kept)
        self.assertEqual(["other.json", "workload_setup.json"], sorted(os.listdir(os.path.join(out, "common_operations"))))
        self.assertEqual(1, len(issues))

    def test_an_if_inside_the_snapshot_branch_does_not_end_it_early(self):
        from solrorbit.conversion.workload_converter import _without_snapshot_branch
        text = "{% if use_snapshot %}{% if x %}A{% else %}B{% endif %}restore{% else %}index{% endif %}"
        self.assertEqual(("index", 1), _without_snapshot_branch(text))

    def test_a_block_without_an_else_does_not_swallow_the_next_if(self):
        from solrorbit.conversion.workload_converter import _without_snapshot_branch
        text = '{"a": 1}, {% if use_snapshot %}{"r": 1},{% endif %}{% if y %}{"b": 2}{% else %}{"c": 3}{% endif %}'
        self.assertEqual(('{"a": 1}, {% if y %}{"b": 2}{% else %}{"c": 3}{% endif %}', 1), _without_snapshot_branch(text))

    def test_the_negated_condition_keeps_its_if_branch(self):
        from solrorbit.conversion.workload_converter import _without_snapshot_branch
        self.assertEqual(("index", 1), _without_snapshot_branch("{% if not use_snapshot %}index{% else %}restore{% endif %}"))

    def test_a_block_with_an_elif_is_left_as_it_is(self):
        from solrorbit.conversion.workload_converter import _without_snapshot_branch
        text = "{% if use_snapshot %}a{% elif z %}b{% else %}c{% endif %}"
        self.assertEqual((text, 0), _without_snapshot_branch(text))

    def test_a_procedure_is_left_out_by_the_workloads_collection_not_by_the_name_of_its_folder(self):
        for folder in ("geonames", "geo-copy"):
            with tempfile.TemporaryDirectory() as parent, tempfile.TemporaryDirectory() as dst:
                src = os.path.join(parent, folder)
                os.makedirs(src)
                with open(os.path.join(src, "index.json"), "w") as f:
                    json.dump({"mappings": {"properties": {"name": {"type": "keyword"}}}}, f)
                with open(os.path.join(src, "workload.json"), "w") as f:
                    json.dump({"indices": [{"name": "geonames", "body": "index.json"}], "operations": [],
                               "challenges": [{"name": "append-fast-with-conflicts", "schedule": [{"operation": "x"}]},
                                              {"name": "append-no-conflicts", "schedule": [{"operation": "x"}]}]}, f)
                convert_opensearch_workload(src, dst)
                with open(os.path.join(dst, "workload.json")) as f:
                    written = f.read()
                self.assertNotIn("append-fast-with-conflicts", written, folder)
                self.assertIn("append-no-conflicts", written, folder)

    def test_a_workload_without_shared_parts_is_left_alone(self):
        from solrorbit.conversion import workload_converter as wc
        out = tempfile.mkdtemp()
        wc._drop_snapshot_branch(out, [])
        self.assertEqual([], os.listdir(out))

    def test_the_snapshot_operations_give_the_node_setting_reason(self):
        from solrorbit.conversion import workload_converter as wc
        wc._excluded_operations.clear()
        skipped = []
        for op_type in ("create-snapshot", "restore-snapshot", "delete-snapshot", "create-snapshot-repository"):
            _convert_operation({"name": op_type, "operation-type": op_type}, [], skipped, "", "")
        self.assertEqual(4, len(skipped))
        self.assertTrue(all(wc._excluded_operations[n].startswith("snapshots need a repository") for n in skipped))

    def test_converted_md_gives_each_reason_once_with_the_operations_it_covers(self):
        from solrorbit.conversion import workload_converter as wc
        wc._excluded_operations.clear()
        wc._skip_reasons.clear()
        skipped = []
        for name in ("a", "b", "c", "d"):
            _convert_operation({"name": name, "operation-type": "create-data-stream"}, [], skipped, "", "")
        for _ in range(2):
            _convert_operation({"operation-type": "delete-data-stream"}, [], skipped, "", "")
        _convert_operation({"name": "x", "operation-type": "create-snapshot"}, [], skipped, "", "")
        out = tempfile.mkdtemp()
        wc._write_converted_marker(out, "src", skipped, [])
        with open(os.path.join(out, "CONVERTED.md")) as f:
            why = f.read().split("### Why they were left out")[1]
        self.assertEqual(1, why.count("operation type 'create-data-stream' has no Solr counterpart"))
        self.assertIn("`a`, `b`, `c` and 1 more", why)
        self.assertIn("operation type 'delete-data-stream' has no Solr counterpart: `delete-data-stream`\n", why)
        self.assertIn("snapshots need a repository", why)

    def test_an_operations_file_left_empty_is_deleted_and_one_with_operations_is_kept(self):
        from solrorbit.conversion import workload_converter as wc
        out = tempfile.mkdtemp()
        os.makedirs(os.path.join(out, "operations"))
        for name, text in (("snapshot.json", "\n"), ("default.json", '{"name": "a"}')):
            with open(os.path.join(out, "operations", name), "w", encoding="utf-8") as f:
                f.write(text)
        wc._remove_empty_operation_files(out)
        self.assertEqual(["default.json"], os.listdir(os.path.join(out, "operations")))


class TestReasonsForWhatIsLeftOut(unittest.TestCase):
    BODY = {"size": 0, "query": {"range": {"dropoff_datetime": {"gte": "2015-01-01 00:00:00", "lt": "2016-01-01 00:00:00",
                                                                "format": "yyyy-MM-dd HH:mm:ss"}}},
            "aggs": {"a": {"auto_date_histogram": {"field": "dropoff_datetime", "buckets": 12}}}}

    def setUp(self):
        from solrorbit.conversion import workload_converter as wc
        wc._excluded_operations.clear()

    def test_auto_date_histogram_is_left_out_with_its_reason(self):
        from solrorbit.conversion import workload_converter as wc
        op, skipped = {"name": "auto", "operation-type": "search", "body": json.loads(json.dumps(self.BODY))}, []
        _convert_operation(op, [], skipped, "", "")
        self.assertEqual(["auto (auto_date_histogram)"], skipped)
        self.assertTrue(wc._excluded_operations["auto"].startswith("auto_date_histogram picks its bucket interval from the matched data"))

    def test_a_search_with_a_date_histogram_is_kept(self):
        body = json.loads(json.dumps(self.BODY))
        body["aggs"] = {"a": {"date_histogram": {"field": "dropoff_datetime", "calendar_interval": "month"}}}
        op, skipped = {"name": "kept", "operation-type": "search", "body": body}, []
        _convert_operation(op, [], skipped, "", "")
        self.assertEqual([], skipped)

    def test_put_settings_says_what_the_setting_was_for(self):
        from solrorbit.conversion import workload_converter as wc
        _convert_operation({"name": "set-timeout", "operation-type": "put-settings"}, [], [], "", "")
        self.assertIn("search.default_search_timeout", wc._excluded_operations["set-timeout"])
        self.assertIn("timeAllowed", wc._excluded_operations["set-timeout"])




class TestFastWithConflictsIsLeftOut(unittest.TestCase):
    PROCEDURES = """[
  {"name": "append-no-conflicts-index-only", "schedule": [{"operation": "index-append"}]},
  {"name": "append-fast-with-conflicts", "schedule": [{"operation": "index-append"}]}
]"""

    def test_the_procedure_is_removed_from_geonames_with_its_reason_and_the_other_is_kept(self):
        from solrorbit.conversion import workload_converter as wc
        wc._excluded_operations.clear()
        out = tempfile.mkdtemp()
        os.makedirs(os.path.join(out, "test_procedures"))
        path = os.path.join(out, "test_procedures", "default.json")
        with open(path, "w", encoding="utf-8") as f:
            f.write(self.PROCEDURES)
        issues = []
        _remove_excluded_tasks(out, "geonames", issues)
        with open(path, encoding="utf-8") as f:
            text = f.read()
        self.assertNotIn("append-fast-with-conflicts", text)
        self.assertIn("append-no-conflicts-index-only", text)
        self.assertTrue(any("append-fast-with-conflicts" in i and "Solr does not read" in i for i in issues))

    def test_another_workload_keeps_a_procedure_of_that_name(self):
        out = tempfile.mkdtemp()
        os.makedirs(os.path.join(out, "test_procedures"))
        path = os.path.join(out, "test_procedures", "default.json")
        with open(path, "w", encoding="utf-8") as f:
            f.write(self.PROCEDURES)
        _remove_excluded_tasks(out, "another", [])
        with open(path, encoding="utf-8") as f:
            self.assertIn("append-fast-with-conflicts", f.read())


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
        self.assertEqual({"type": "terms", "field": "f", "limit": 3},
                         self._strict({"aggs": {"a": {"terms": {"field": "f", "size": 3}}}})["facet"]["a"])

    def test_an_aggregation_with_no_field_is_refused_where_it_used_to_be_dropped(self):
        from solrorbit.conversion.query import UntranslatableError
        for agg in ({"terms": {"script": "x"}}, {"avg": {"script": "x"}}, {"date_histogram": {"calendar_interval": "day"}}):
            with self.assertRaises(UntranslatableError, msg=str(agg)):
                self._strict({"aggs": {"a": agg}})


class TestInlineOperationsAreLeftOutToo(unittest.TestCase):
    """An untranslatable operation written inside a procedure is left out with its task, like one in operations/."""

    PREFIX = {"operation-type": "search", "index": "i", "body": {"query": {"fuzzy": {"title": "x"}}}}   # a query with no Solr translation

    def setUp(self):
        _excluded_operations.clear()

    def _convert(self, files, workload):
        with tempfile.TemporaryDirectory() as src, tempfile.TemporaryDirectory() as dst:
            with open(os.path.join(src, "index.json"), "w") as f:
                json.dump({"mappings": {"properties": {"title": {"type": "keyword"}}}}, f)
            with open(os.path.join(src, "workload.json"), "w") as f:
                json.dump(workload, f)
            for name, text in files.items():
                os.makedirs(os.path.dirname(os.path.join(src, name)), exist_ok=True)
                with open(os.path.join(src, name), "w") as f:
                    f.write(text)
            convert_opensearch_workload(src, dst)
            out = {}
            for root, _, entries in os.walk(dst):
                for entry in entries:
                    if entry.endswith((".json", ".md")):
                        with open(os.path.join(root, entry)) as f:
                            out[os.path.relpath(os.path.join(root, entry), dst)] = f.read()
            return out

    def test_in_a_procedure_file(self):
        procedures = json.dumps([{"name": "keep", "schedule": [{"operation": "match-all"}, {"operation": dict(self.PREFIX)}]},
                                 {"name": "only-prefix", "schedule": [{"operation": dict(self.PREFIX)}]}])
        out = self._convert({"test_procedures/p.json": procedures},
                            {"indices": [{"name": "i", "body": "index.json"}], "operations": [], "test_procedures": []})
        written = json.loads(out["test_procedures/p.json"])
        self.assertEqual(["keep"], [p["name"] for p in written])
        self.assertEqual([{"operation": "match-all"}], written[0]["schedule"])
        self.assertIn("only-prefix", out["CONVERTED.md"])

    def test_in_a_procedure_written_in_workload_json_and_inside_a_parallel_task(self):
        workload = {"indices": [{"name": "i", "body": "index.json"}], "operations": [],
                    "test_procedures": [{"name": "p", "schedule": [
                        {"parallel": {"tasks": [{"operation": dict(self.PREFIX)}]}},
                        {"operation": dict(self.PREFIX)}, {"operation": "match-all"}]}]}
        out = self._convert({}, workload)
        self.assertEqual([{"operation": "match-all"}], json.loads(out["workload.json"])["test_procedures"][0]["schedule"])

    def test_an_inline_operation_with_no_name_does_not_take_a_task_named_after_its_type_with_it(self):
        procedures = json.dumps([{"name": "p", "schedule": [{"operation": "search"}, {"operation": dict(self.PREFIX)}]}])
        operations = json.dumps([{"name": "search", "operation-type": "search", "body": {"query": {"match_all": {}}}}])
        out = self._convert({"test_procedures/p.json": procedures, "operations/o.json": operations},
                            {"indices": [{"name": "i", "body": "index.json"}], "operations": [], "test_procedures": []})
        self.assertEqual([{"operation": "search"}], json.loads(out["test_procedures/p.json"])[0]["schedule"])


class TestEmptySchedules(unittest.TestCase):
    def test_a_procedure_and_a_parallel_with_no_task_left_go(self):
        from solrorbit.conversion.workload_converter import _without_empty_schedules
        text = ('[{"name": "a", "schedule": []},\n {"name": "b", "schedule": [{"parallel": {"tasks": []}}, {"operation": "x"}]},\n'
                ' {"name": "c", "schedule": [{"operation": "y"}]}]')
        written, taken = _without_empty_schedules(text)
        self.assertEqual([{"name": "b", "schedule": [{"operation": "x"}]}, {"name": "c", "schedule": [{"operation": "y"}]}],
                         json.loads(written))
        self.assertEqual(["a parallel task with no task left", "procedure 'a' with no task left"], sorted(taken))

    def test_a_procedure_whose_tasks_were_all_left_out_by_name_is_taken_out_with_them(self):
        with tempfile.TemporaryDirectory() as out:
            os.makedirs(os.path.join(out, "test_procedures"))
            path = os.path.join(out, "test_procedures", "p.json")
            with open(path, "w") as f:
                f.write('[{"name": "only", "schedule": [{"operation": "gone"}]}, {"name": "kept", "schedule": [{"operation": "ok"}]}]')
            _excluded_operations.clear()
            _excluded_operations["gone"] = "no Solr translation"
            issues = []
            _remove_excluded_tasks(out, "w", issues)
            with open(path) as f:
                self.assertEqual(["kept"], [p["name"] for p in json.load(f)])
            self.assertTrue(any("only" in i for i in issues))


    def test_a_task_that_names_an_operation_type_with_no_counterpart_is_cut_and_listed_with_its_reason(self):
        with tempfile.TemporaryDirectory() as out:
            os.makedirs(os.path.join(out, "test_procedures"))
            path = os.path.join(out, "test_procedures", "p.json")
            with open(path, "w") as f:
                f.write('[{"name": "p", "schedule": [{"operation": "deploy-ml-model"}, {"operation": "match-all"}]}]')
            _excluded_operations.clear()
            issues, skipped = [], []
            _remove_excluded_tasks(out, "w", issues, skipped)
            with open(path) as f:
                self.assertEqual([{"operation": "match-all"}], json.load(f)[0]["schedule"])
            self.assertEqual(["deploy-ml-model"], skipped)
            self.assertTrue(any("deploy-ml-model" in i for i in issues), issues)

    def test_a_left_out_operation_written_inside_its_task_takes_the_task_with_it(self):
        # Jinja2 control tags inside the definition keep the fragment from being parsed, so it is cut as text
        fragment = (
            '{\n  "operation": {\n    "name": "gone",\n    "operation-type": "search"\n    {% if x is defined %}\n    ,"y": 1\n'
            '    {% endif %}\n  },\n  "clients": 1\n},\n{\n  "operation": "kept",\n  "clients": 1\n}')
        with tempfile.TemporaryDirectory() as out:
            os.makedirs(os.path.join(out, "test_procedures"))
            path = os.path.join(out, "test_procedures", "f.json")
            with open(path, "w") as f:
                f.write(fragment)
            _excluded_operations.clear()
            _excluded_operations["gone"] = "no Solr translation"
            _remove_excluded_tasks(out, "w", [])
            with open(path) as f:
                left = f.read()
        self.assertNotIn('"gone"', left)
        self.assertEqual([{"operation": "kept", "clients": 1}], json.loads("[" + left.strip().strip(",") + "]"))

    def test_a_task_named_like_a_supported_type_is_kept(self):
        with tempfile.TemporaryDirectory() as out:
            os.makedirs(os.path.join(out, "test_procedures"))
            path = os.path.join(out, "test_procedures", "p.json")
            with open(path, "w") as f:
                f.write('[{"name": "p", "schedule": [{"operation": "search"}, {"operation": "match-all"}]}]')
            _excluded_operations.clear()
            _remove_excluded_tasks(out, "w", [], [])
            with open(path) as f:
                self.assertEqual(2, len(json.load(f)[0]["schedule"]))


class TestVectorWorkloadWithSchedulesInFragments(unittest.TestCase):
    """A workload whose collections are named by templates and whose steps sit in fragments of test_procedures/common."""

    WORKLOAD = (
        '{% import "benchmark.helpers" as benchmark with context %}\n'
        '{"version": 2, "description": "d",\n'
        ' "indices": [{"name": "{{ target_index_name | default(\'target_index\') }}", "body": "{{ target_index_body }}"},\n'
        '             {"name": "{{ other_index_name | default(\'other_index\') }}", "body": "{{ other_index_body }}"}],\n'
        ' "operations": [{{ benchmark.collect(parts="operations/*.json") }}],\n'
        ' "test_procedures": [{{ benchmark.collect(parts="test_procedures/*.json") }}]}\n')
    OPERATIONS = ('{"name": "force-merge", "operation-type": "force-merge", "mode": "polling", '
                  '"index": "{{ target_index_name | default(\'target_index\') }}", "max-num-segments": 1}')
    PROCEDURES = ('{"name": "load", "default": true, "schedule": [{{ benchmark.collect(parts="common/load.json") }}]},\n'
                  '{"name": "other", "default": false, "schedule": [{{ benchmark.collect(parts="common/other.json") }}]}')
    LOAD = ('{"operation": {"name": "drop", "operation-type": "delete-index", "only-if-exists": true, '
            '"index": "{{ target_index_name | default(\'target_index\') }}"}},\n'
            '{"operation": {"name": "make", "operation-type": "create-index", '
            '"index": "{{ target_index_name | default(\'target_index\') }}"}},\n'
            '{"name": "merge", "operation": "force-merge"}')
    OTHER = '{"name": "train", "operation": "train-knn-model"}'
    INDEX = ('{"mappings": {"properties": {"v": {"type": "knn_vector", "dimension": 4, '
             '"method": {"name": "hnsw", "space_type": "innerproduct", "engine": "lucene"}}}}}')

    def _convert(self):
        src, dst = tempfile.mkdtemp(), os.path.join(tempfile.mkdtemp(), "out")
        for name, text in (("workload.json", self.WORKLOAD), ("operations/default.json", self.OPERATIONS),
                           ("test_procedures/default.json", self.PROCEDURES), ("test_procedures/common/load.json", self.LOAD),
                           ("test_procedures/common/other.json", self.OTHER), ("indices/a.json", self.INDEX)):
            os.makedirs(os.path.dirname(os.path.join(src, name)), exist_ok=True)
            with open(os.path.join(src, name), "w", encoding="utf-8") as f:
                f.write(text)
        convert_opensearch_workload(src, dst, {"target_index_body": "indices/a.json"})
        return dst

    def _text(self, dst, name):
        with open(os.path.join(dst, name), encoding="utf-8") as f:
            return f.read()

    def test_a_collection_named_by_a_template_gets_its_config_set(self):
        workload = self._text(self._convert(), "workload.json")
        self.assertIn('"configset-path": "configsets/target_index"', workload)
        self.assertNotIn("target_index_body", workload)

    def test_the_setup_steps_of_a_fragment_become_collection_steps_of_the_templated_collection(self):
        load = self._text(self._convert(), "test_procedures/common/load.json")
        self.assertIn('"operation-type": "delete-collection"', load)
        self.assertIn('"operation-type": "create-collection"', load)
        self.assertEqual(2, load.count("\"collection\": \"{{ target_index_name | default('target_index') }}\""))
        self.assertIn('"configset-path": "configsets/target_index"', load)
        self.assertNotIn("delete-index", load)

    def test_a_task_that_names_a_defined_operation_keeps_the_name(self):
        load = self._text(self._convert(), "test_procedures/common/load.json")
        self.assertIn('"operation": "force-merge"', load)
        self.assertNotIn('"operation": "optimize"', load)

    def test_a_fragment_only_a_dropped_procedure_collected_goes_though_a_glob_names_the_folder_above(self):
        from solrorbit.conversion.workload_converter import _remove_orphaned_fragments
        with tempfile.TemporaryDirectory() as out:
            procedures = os.path.join(out, "test_procedures")
            os.makedirs(os.path.join(procedures, "common"))
            for name, text in (("workload.json", '{{ benchmark.collect(parts="test_procedures/*.json") }}'),
                               ("test_procedures/default.json", "[]"), ("test_procedures/common/gone.json", "[]")):
                with open(os.path.join(out, name), "w") as f:
                    f.write(text)
            _remove_orphaned_fragments(out, [(procedures, "common/gone.json")], [])
            self.assertFalse(os.path.exists(os.path.join(procedures, "common", "gone.json")))
            self.assertTrue(os.path.exists(os.path.join(procedures, "default.json")))

    def test_a_fragment_is_not_kept_by_a_glob_that_names_only_the_folder_above(self):
        from solrorbit.conversion.workload_converter import _same_path_by_glob
        self.assertFalse(_same_path_by_glob("/o/test_procedures/common/x.json", "/o/test_procedures/*.json"))
        self.assertTrue(_same_path_by_glob("/o/test_procedures/x.json", "/o/test_procedures/*.json"))


class TestFieldTypes(unittest.TestCase):
    def test_the_type_of_each_field_is_known_per_collection_after_the_config_sets_are_written(self):
        from solrorbit.conversion import workload_converter as wc
        with tempfile.TemporaryDirectory() as src, tempfile.TemporaryDirectory() as dst:
            with open(os.path.join(src, "a.json"), "w") as f:
                json.dump({"mappings": {"properties": {"n": {"type": "long"}}}}, f)
            with open(os.path.join(src, "b.json"), "w") as f:
                json.dump({"mappings": {"properties": {"n": {"type": "integer"}}}}, f)
            with open(os.path.join(src, "workload.json"), "w") as f:
                json.dump({"indices": [{"name": "a", "body": "a.json"}, {"name": "b", "body": "b.json"}], "operations": [],
                           "challenges": []}, f)
            convert_opensearch_workload(src, dst)
        self.assertEqual("plong", wc._field_types[("a", "n")])
        self.assertEqual("pint", wc._field_types[("b", "n")])


class TestAParameterOfAPivotInAProcedureFile(unittest.TestCase):
    def test_the_page_size_parameter_reaches_the_task_that_starts_the_transform(self):
        # the create and the start of a transform are read apart, each with the tokens of its own text
        from solrorbit.conversion import workload_converter as wc
        wc._transforms.clear()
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
        converted = wc._convert_operations_text(text, [], [])
        self.assertIn("update(out,batchSize={{max_page_search_size | default(500)}},", converted)
        self.assertNotIn("__J_", converted)
        wc._transforms.clear()


class TestTasksCutFromTheTextOfAProcedure(unittest.TestCase):
    def test_the_comma_before_the_closing_bracket_goes_when_the_last_tasks_do(self):
        from solrorbit.conversion.workload_converter import _convert_operations_text, _without_trailing_commas
        _excluded_operations.clear()
        text = ('{"name": "t", "schedule": [\n {% with a=1 %}\n {{ benchmark.collect(parts="setup.json") }},\n {% endwith %}\n'
                ' {"name": "x", "operation": {"operation-type": "create-transform", "id": "t"}}\n ]}')
        converted = _convert_operations_text(text, [], [])
        self.assertNotIn("create-transform", converted)
        self.assertEqual(converted, _without_trailing_commas(converted))   # nothing is left to remove
        self.assertNotRegex(converted, r",\s*(\{%[^%]*%\}\s*)*\]")




class TestSchemaName(unittest.TestCase):
    def test_a_generated_config_set_names_its_schema_after_the_collection(self):
        with tempfile.TemporaryDirectory() as out:
            path = _generate_configset("geonames", {"name": {"type": "keyword"}}, out)
            with open(os.path.join(path, "schema.xml"), encoding="utf-8") as f:
                self.assertIn('<schema name="geonames" version="1.6">', f.read())


class TestIndexSort(unittest.TestCase):
    SCHEMA = ('<schema name="w" version="1.6">\n'
              '  <fieldType name="pdate" class="solr.DatePointField" docValues="true" />\n'
              '  <fieldType name="text_general" class="solr.TextField" />\n'
              '  <field name="country_code_raw" type="string" indexed="true" stored="true" docValues="true" />\n'
              '  <field name="admin1_code_raw" type="string" indexed="true" stored="true" docValues="true" />\n'
              '  <field name="pickup_datetime" type="pdate" indexed="true" stored="true" />\n'
              '  <field name="name" type="text_general" indexed="true" stored="true" />\n</schema>\n')
    SOLRCONFIG = "<config>\n  <indexConfig>\n    <lockType>native</lockType>\n  </indexConfig>\n</config>\n"
    PROCEDURES = ('[{"name": "sorted", "schedule": [\n'
                  '  {% with default_index_settings={\n    "index.sort.field": ["country_code.raw", "admin1_code.raw"],\n'
                  '    "index.sort.order": ["asc", "desc"]\n  }, index_name="w" %}\n  {{ x }}\n  {% endwith %}\n]},\n'
                  ' {"name": "dated", "schedule": [\n  {% with default_index_settings={"index.sort.field": "pickup_datetime", '
                  '"index.sort.order": "desc", "index.refresh_interval": "30s"} %}\n  {{ y }}\n  {% endwith %}\n]}]\n')

    def setUp(self):
        from solrorbit.conversion import workload_converter as wc
        self.wc = wc
        wc._setup["collection"] = "w"
        wc._excluded_procedures.clear()

    def tearDown(self):
        self.wc._setup["collection"] = None
        self.wc._setup["sorted"] = False
        self.wc._excluded_procedures.clear()

    def _convert(self, procedures=None, schema=None):
        out = tempfile.mkdtemp()
        self.addCleanup(__import__("shutil").rmtree, out)
        os.makedirs(os.path.join(out, "configsets", "w"))
        os.makedirs(os.path.join(out, "test_procedures"))
        with open(os.path.join(out, "configsets", "w", "schema.xml"), "w", encoding="utf-8") as f:
            f.write(schema or self.SCHEMA)
        with open(os.path.join(out, "configsets", "w", "solrconfig.xml"), "w", encoding="utf-8") as f:
            f.write(self.SOLRCONFIG)
        with open(os.path.join(out, "test_procedures", "default.json"), "w", encoding="utf-8") as f:
            f.write(procedures or self.PROCEDURES)
        issues = []
        _sort_indexes(out, issues)
        with open(os.path.join(out, "test_procedures", "default.json"), encoding="utf-8") as f:
            return out, f.read(), issues

    def test_a_sorted_procedure_gets_a_config_set_with_the_sorting_merge_policy(self):
        out, text, issues = self._convert()
        with open(os.path.join(out, "configsets", "w_sorted", "solrconfig.xml"), encoding="utf-8") as f:
            config = f.read()
        self.assertIn('<str name="sort">country_code_raw asc,admin1_code_raw desc</str>', config)
        self.assertIn("SortingMergePolicyFactory", config)
        self.assertIn('{% endwith %}', text)
        self.assertIn('}, index_name="w", configset_path="configsets/w_sorted", configset_name="w_sorted" %}', text)
        self.assertEqual(2, len([i for i in issues if i.startswith("config set")]))

    def test_a_delete_step_before_the_sorted_block_names_the_same_config_set(self):
        procedure = ('{"name": "p", "schedule": [\n'
                     '{{ benchmark.collect(parts="../common_operations/delete_index.json") }},\n'
                     '{% with default_index_settings={"index.sort.field": "country_code.raw", "index.sort.order": "asc"}, index_name="w" %}\n'
                     '{{ benchmark.collect(parts="../common_operations/create_index.json") }}\n{% endwith %}\n]}')
        _, text, _ = self._convert(procedure)
        self.assertIn('{% with configset_name="w_sorted" %}{{ benchmark.collect(parts="../common_operations/delete_index.json") }},'
                      '{% endwith %}', text)
        # a procedure that does not sort keeps its delete step as it was
        plain = ('{"name": "p", "schedule": [\n{{ benchmark.collect(parts="../common_operations/delete_index.json") }},\n'
                 '{% with default_index_settings={}, index_name="w" %}\n{% endwith %}\n]}')
        self.assertEqual(plain, self._convert(plain)[1])

    def test_each_distinct_sort_has_its_own_config_set_and_the_base_one_is_untouched(self):
        out, text, _ = self._convert()
        self.assertIn('configset_path="configsets/w_sorted_2", configset_name="w_sorted_2"', text)
        with open(os.path.join(out, "configsets", "w_sorted_2", "solrconfig.xml"), encoding="utf-8") as f:
            self.assertIn('<str name="sort">pickup_datetime desc</str>', f.read())
        with open(os.path.join(out, "configsets", "w", "solrconfig.xml"), encoding="utf-8") as f:
            self.assertNotIn("mergePolicyFactory", f.read())

    def test_the_same_sort_in_two_procedures_shares_one_config_set(self):
        twice = self.PROCEDURES.replace('"index.sort.field": "pickup_datetime", "index.sort.order": "desc"',
                                        '"index.sort.field": ["country_code.raw", "admin1_code.raw"], "index.sort.order": ["asc", "desc"]')
        out, text, _ = self._convert(twice)
        self.assertEqual(["w", "w_sorted"], sorted(os.listdir(os.path.join(out, "configsets"))))
        self.assertEqual(2, text.count('configset_path="configsets/w_sorted", configset_name="w_sorted"'))

    def test_a_field_without_doc_values_is_not_sorted_and_the_report_says_so(self):
        procedures = self.PROCEDURES.replace("country_code.raw", "name")
        out, text, issues = self._convert(procedures)
        self.assertNotIn("w_sorted\"", text.split("dated")[0])
        self.assertTrue(any("was not applied" in i and "name" in i for i in issues))
        self.assertIn("doc values", self.wc._excluded_procedures["sorted"])
        self.assertNotIn("dated", self.wc._excluded_procedures)

    def test_a_procedure_whose_sort_cannot_be_applied_is_left_out_of_the_output(self):
        procedures = self.PROCEDURES.replace("country_code.raw", "name")
        out, _text, issues = self._convert(procedures)
        self.wc._remove_excluded_tasks(out, "w", issues)
        with open(os.path.join(out, "test_procedures", "default.json"), encoding="utf-8") as f:
            written = f.read()
        self.assertNotIn('"name": "sorted"', written)
        self.assertIn('"name": "dated"', written)

    def test_settings_that_are_not_plain_values_leave_the_procedure_out(self):
        procedures = self.PROCEDURES.replace('"index.sort.order": ["asc", "desc"]', "\"index.sort.order\": \"{{ ord | default('desc') }}\"")
        _out, text, issues = self._convert(procedures)
        self.assertIn("sorted", self.wc._excluded_procedures)
        self.assertIn("plain value", self.wc._excluded_procedures["sorted"])
        self.assertNotIn("w_sorted\"", text.split("dated")[0])
        self.wc._excluded_procedures.clear()
        _out, text, issues = self._convert(self.PROCEDURES.replace('"index.sort.field": ["country_code.raw", "admin1_code.raw"]',
                                                                   "\"index.sort.field\": \"{{ f | default('a') }}\""))
        self.assertIn("plain value", self.wc._excluded_procedures["sorted"])

    def test_missing_and_mode_have_no_counterpart_and_leave_the_procedure_out(self):
        for setting in ('"index.sort.missing": ["_first", "_last"]', '"index.sort.mode": "max"'):
            self.wc._excluded_procedures.clear()
            procedures = self.PROCEDURES.replace('"index.sort.order": ["asc", "desc"]', '"index.sort.order": ["asc", "desc"], ' + setting)
            self._convert(procedures)
            self.assertIn("no counterpart", self.wc._excluded_procedures["sorted"], setting)

    def test_without_a_collection_whose_config_set_exists_a_sorted_procedure_is_left_out(self):
        self.wc._setup["collection"] = None
        out = tempfile.mkdtemp()
        self.addCleanup(__import__("shutil").rmtree, out)
        os.makedirs(os.path.join(out, "test_procedures"))
        with open(os.path.join(out, "test_procedures", "default.json"), "w", encoding="utf-8") as f:
            f.write(self.PROCEDURES)
        issues = []
        _sort_indexes(out, issues)
        self.assertEqual({"sorted", "dated"}, set(self.wc._excluded_procedures))
        self.assertIn("no collection whose config set", self.wc._excluded_procedures["sorted"])

    def test_a_sorted_procedure_written_in_workload_json_is_looked_at_too(self):
        out = tempfile.mkdtemp()
        self.addCleanup(__import__("shutil").rmtree, out)
        os.makedirs(os.path.join(out, "configsets", "w"))
        for name, text in (("schema.xml", self.SCHEMA), ("solrconfig.xml", self.SOLRCONFIG)):
            with open(os.path.join(out, "configsets", "w", name), "w", encoding="utf-8") as f:
                f.write(text)
        with open(os.path.join(out, "workload.json"), "w", encoding="utf-8") as f:
            f.write('{"test_procedures": ' + self.PROCEDURES.replace("country_code.raw", "name") + "}")
        _sort_indexes(out, [])
        self.assertEqual({"sorted"}, set(self.wc._excluded_procedures))
        with open(os.path.join(out, "workload.json"), encoding="utf-8") as f:
            self.assertIn("w_sorted", f.read())  # the other procedure, whose sort can be carried, got its config set

    def test_an_order_with_a_closing_brace_in_a_value_is_not_cut_short(self):
        procedures = self.PROCEDURES.replace('"index.sort.order": ["asc", "desc"]', '"index.sort.order": ["asc", "desc"], "x": "}"')
        out, text, _issues = self._convert(procedures)
        self.assertIn("w_sorted", os.listdir(os.path.join(out, "configsets")))

    def test_a_procedure_without_an_index_sort_is_left_alone(self):
        plain = '[{"name": "p", "schedule": [{% with default_index_settings={"index.refresh_interval": "30s"} %}{{ x }}{% endwith %}]}]'
        out, text, issues = self._convert(plain)
        self.assertEqual(plain, text)
        self.assertEqual(["w"], os.listdir(os.path.join(out, "configsets")))

    def test_the_create_step_reads_the_config_set_from_the_procedure_only_when_the_workload_sorts(self):
        self.wc._setup["sorted"] = True
        self.assertEqual("{{ configset_path | default('configsets/w') }}", _setup_operation("create-index")["configset-path"])
        # the delete step names the same config set, which Solr would otherwise serve from its cache under the old content;
        # the key is written only where the procedure passes configset_name
        for step in ("create-index", "delete-index"):
            self.assertIn("__OPT__configset", _setup_operation(step))
        self.assertEqual('{% if configset_name is defined %}"configset": "{{ configset_name }}",{% endif %}"x": 1',
                         self.wc._unquote_raw('"__OPT__configset": "__RAW__{{ configset_name }}__RAW__", "x": 1'))
        self.wc._setup["sorted"] = False
        self.assertEqual("configsets/w", _setup_operation("create-index")["configset-path"])
        for step in ("create-index", "delete-index"):
            self.assertNotIn("__OPT__configset", _setup_operation(step))

    def test_a_delete_step_kept_as_text_names_the_config_set_only_when_the_procedure_passes_one(self):
        from solrorbit.conversion.workload_converter import _setup_text
        self.wc._setup["sorted"] = True
        text = _setup_text('{"operation": "delete-index"}')
        self.assertIn('{% if configset_name is defined %}"configset": "{{ configset_name }}",{% endif %}"delete-configset": true', text)
        self.assertNotIn("__RAW__", text)
        self.assertNotIn("__OPT__", text)

    def test_a_workload_declares_an_index_sort_when_a_file_says_so(self):
        d = tempfile.mkdtemp()
        self.addCleanup(__import__("shutil").rmtree, d)
        with open(os.path.join(d, "default.json"), "w", encoding="utf-8") as f:
            f.write('{"index.sort.field": "a"}')
        self.assertTrue(_declares_index_sort(d))
        with open(os.path.join(d, "default.json"), "w", encoding="utf-8") as f:
            f.write('{"x": 1}')
        self.assertFalse(_declares_index_sort(d))


class TestIndexSortOfSeveralCollections(unittest.TestCase):
    """A procedure that sorts the index of a workload with several collections: a config set of its own for each, chosen by a suffix."""
    SCHEMA = TestIndexSort.SCHEMA
    SOLRCONFIG = TestIndexSort.SOLRCONFIG
    PROCEDURES = ('[{"name": "sorted", "schedule": [\n'
                  '  {% with default_index_settings={"index.sort.field": "pickup_datetime", "index.sort.order": "desc"}, index_name="a-*" %}\n'
                  '  {{ x }}\n  {% endwith %}\n]},\n'
                  ' {"name": "plain", "schedule": [\n  {% with default_index_settings={}, index_name="a-*" %}\n  {{ y }}\n  {% endwith %}\n]}]\n')

    def setUp(self):
        from solrorbit.conversion import workload_converter as wc
        self.wc = wc
        wc._setup["collection"] = None
        wc._setup["sorted"] = True
        wc._declared_collections[:] = ["a-1", "a-2"]
        wc._excluded_procedures.clear()

    def tearDown(self):
        self.wc._setup["sorted"] = False
        self.wc._declared_collections[:] = []
        self.wc._excluded_procedures.clear()

    def _convert(self, schema=None, solrconfig=None):
        out = tempfile.mkdtemp()
        self.addCleanup(__import__("shutil").rmtree, out)
        for c in ("a-1", "a-2"):
            os.makedirs(os.path.join(out, "configsets", c))
            for name, text in (("schema.xml", schema or self.SCHEMA), ("solrconfig.xml", solrconfig or self.SOLRCONFIG)):
                with open(os.path.join(out, "configsets", c, name), "w", encoding="utf-8") as f:
                    f.write(text)
        os.makedirs(os.path.join(out, "test_procedures"))
        with open(os.path.join(out, "test_procedures", "default.json"), "w", encoding="utf-8") as f:
            f.write(self.PROCEDURES)
        issues = []
        _sort_indexes(out, issues)
        with open(os.path.join(out, "test_procedures", "default.json"), encoding="utf-8") as f:
            return out, f.read(), issues

    def test_each_collection_gets_a_sorted_config_set_and_the_procedure_names_the_suffix(self):
        out, text, _ = self._convert()
        for c in ("a-1", "a-2"):
            with open(os.path.join(out, "configsets", c + "_sorted", "solrconfig.xml"), encoding="utf-8") as f:
                self.assertIn('<str name="sort">pickup_datetime desc</str>', f.read())
        self.assertIn('index_name="a-*", configset_suffix="_sorted" %}', text)
        self.assertEqual(1, text.count("configset_suffix"))  # the plain procedure is left as it was
        self.assertEqual({}, self.wc._excluded_procedures)

    def test_a_sort_field_that_one_collection_does_not_sort_leaves_the_procedure_out(self):
        out = tempfile.mkdtemp()
        self.addCleanup(__import__("shutil").rmtree, out)
        for c, schema in (("a-1", self.SCHEMA), ("a-2", self.SCHEMA.replace('<field name="pickup_datetime" type="pdate" indexed="true" stored="true" />',
                                                                           '<field name="other" type="pdate" />'))):
            os.makedirs(os.path.join(out, "configsets", c))
            for name, text in (("schema.xml", schema), ("solrconfig.xml", self.SOLRCONFIG)):
                with open(os.path.join(out, "configsets", c, name), "w", encoding="utf-8") as f:
                    f.write(text)
        os.makedirs(os.path.join(out, "test_procedures"))
        with open(os.path.join(out, "test_procedures", "default.json"), "w", encoding="utf-8") as f:
            f.write(self.PROCEDURES)
        _sort_indexes(out, [])
        self.assertIn("sorted", self.wc._excluded_procedures)
        self.assertFalse(any(d.endswith("_sorted") for d in os.listdir(os.path.join(out, "configsets"))))

    def test_the_setup_steps_read_the_suffix_for_the_path_and_for_the_config_set_name(self):
        create = self.wc._unquote_raw(json.dumps(_setup_operation("create-index", "a-1")))
        self.assertIn('"configset-path": "configsets/a-1{{ configset_suffix | default(\'\') }}"', create)
        self.assertIn('{% if configset_suffix is defined %}"configset": "a-1{{ configset_suffix }}",{% endif %}', create)
        delete = self.wc._unquote_raw(json.dumps(_setup_operation("delete-index", "a-1")))
        self.assertIn('{% if configset_suffix is defined %}"configset": "a-1{{ configset_suffix }}",{% endif %}', delete)


class TestNestedQueries(unittest.TestCase):
    """A nested field's objects are child documents of one block; a request is about the parents."""

    def tearDown(self):
        set_nested_fields_present(False)
        set_nested_leaf_types({})

    NESTED = {"nested": {"path": "answers", "query": {"range": {"answers.date": {"lte": "2012-04-08T21:15:33.873Z"}}}}}

    def _body(self, nested=None, **extra):
        return dict({"query": {"bool": {"must": [{"match": {"tag": "java"}}, nested or self.NESTED]}}}, **extra)

    def test_a_nested_clause_is_a_block_join_with_the_child_query_passed_by_reference(self):
        out = translate_to_solr_json_dsl(self._body(), strict=True)
        self.assertEqual("+(tag:java) +({!parent which=$pw v=$nq0})", out["query"])
        self.assertEqual("*:* -_nest_path_:*", out["params"]["pw"])
        self.assertEqual('_nest_path_:"/answers" AND (date:[* TO 2012-04-08T21:15:33.873Z])', out["params"]["nq0"])

    def test_a_second_nested_clause_gets_its_own_parameter(self):
        second = {"nested": {"path": "answers", "query": {"term": {"answers.user": "u"}}}}
        out = translate_to_solr_json_dsl({"query": {"bool": {"must": [self.NESTED, second]}}}, strict=True)
        self.assertEqual({"nq0", "nq1", "pw"}, set(out["params"]))
        self.assertIn("user:u", out["params"]["nq1"])

    def test_inner_hits_return_the_matching_children_beside_the_parent(self):
        clause = {"nested": dict(self.NESTED["nested"], inner_hits={"size": 3})}
        out = translate_to_solr_json_dsl(self._body(clause, size=10), strict=True)
        self.assertEqual("*,[child childFilter=$nq0 limit=3]", out["fields"])
        self.assertEqual(10, out["limit"])

    def test_inner_hits_without_a_size_return_three_as_the_original_does(self):
        clause = {"nested": dict(self.NESTED["nested"], inner_hits={})}
        self.assertEqual("*,[child childFilter=$nq0 limit=3]", translate_to_solr_json_dsl(self._body(clause), strict=True)["fields"])

    def test_a_setting_of_the_nested_clause_that_is_not_translated_is_refused_in_strict_mode(self):
        clause = {"nested": dict(self.NESTED["nested"], some_option=1)}
        with self.assertRaises(UntranslatableError):
            translate_to_solr_json_dsl(self._body(clause), strict=True)

    def test_a_workload_with_a_nested_field_limits_every_request_to_the_parents(self):
        set_nested_fields_present(True)
        self.assertEqual(["-_nest_path_:*"], translate_to_solr_json_dsl({"query": {"match_all": {}}})["filter"])

    def test_a_workload_without_one_adds_no_filter(self):
        self.assertNotIn("filter", translate_to_solr_json_dsl({"query": {"match_all": {}}}))

    def test_the_sort_by_the_latest_child_value_descending_is_childfield(self):
        sort = [{"answers.date": {"mode": "max", "order": "desc", "nested": {"path": "answers"}}}]
        out = translate_to_solr_json_dsl({"query": {"match": {"tag": "java"}}, "sort": sort}, strict=True)
        self.assertEqual("childfield(date,$bjq) desc", out["sort"])
        self.assertEqual("{!parent which=$pw score=max v='_nest_path_:\"/answers\"'}", out["params"]["bjq"])

    def test_the_default_mode_of_each_order_is_the_one_childfield_has(self):
        for order, mode_free in (("desc", "desc"), ("asc", "asc")):
            sort = [{"answers.date": {"order": order, "nested": {"path": "answers"}}}]
            out = translate_to_solr_json_dsl({"query": {"match_all": {}}, "sort": sort}, strict=True)
            self.assertEqual(("exists(query($hc)) desc, " if order == "asc" else "") + "childfield(date,$bjq) " + mode_free, out["sort"])

    def test_a_mode_that_childfield_cannot_do_is_refused_in_strict_mode_and_dropped_otherwise(self):
        for mode, order in (("avg", "desc"), ("max", "asc"), ("min", "desc")):
            sort = [{"answers.date": {"mode": mode, "order": order, "nested": {"path": "answers"}}}]
            with self.assertRaises(UntranslatableError):
                translate_to_solr_json_dsl({"query": {"match_all": {}}, "sort": sort}, strict=True)
            self.assertNotIn("sort", translate_to_solr_json_dsl({"query": {"match_all": {}}, "sort": sort}))

    def _scored_sort(self, mode, order, leaf_types=None):
        set_nested_leaf_types({"date": "pdate"} if leaf_types is None else leaf_types)
        sort = [{"answers.date": {"mode": mode, "order": order, "nested": {"path": "answers"}}}]
        return translate_to_solr_json_dsl({"query": {"match": {"tag": "java"}}, "sort": sort}, strict=True)

    def test_the_other_modes_of_a_date_leaf_are_a_sort_by_the_block_join_score(self):
        # (mode, order) -> (block join score mode, the extreme of the children is the opposite one for a descending sort)
        for mode, order, score, direction in (("max", "asc", "max", "asc"), ("avg", "asc", "avg", "asc"), ("sum", "asc", "total", "asc"),
                                              ("sum", "desc", "total", "desc"), ("min", "desc", "max", "asc"), ("avg", "desc", "avg", "asc")):
            out = self._scored_sort(mode, order)
            self.assertEqual(("exists(query($hc)) desc, " if direction == "asc" else "") + "query($bjq) " + direction, out["sort"], (mode, order))
            self.assertEqual("{!parent which=$pw score=%s v=$cq}" % score, out["params"]["bjq"], (mode, order))

    def test_a_descending_sort_scores_the_distance_back_from_the_end_and_an_ascending_one_from_the_start(self):
        self.assertIn("ms({{ nested_sort_end | default('2100-01-01T00:00:00Z') }},date)", self._scored_sort("avg", "desc")["params"]["cq"])
        self.assertIn("ms(date,{{ nested_sort_start | default('1970-01-01T00:00:00Z') }})", self._scored_sort("max", "asc")["params"]["cq"])
        self.assertIn("must='{!func}ms(date)'", self._scored_sort("sum", "asc")["params"]["cq"])

    def test_a_score_sort_skips_the_result_cache_and_does_not_shrink_the_hit_count(self):
        out = self._scored_sort("max", "asc")
        self.assertEqual('{!cache=false}tag:java', out["query"])
        self.assertNotIn("{!parent", str(out.get("filter")))

    def test_an_ascending_sort_puts_parents_without_a_child_last_by_a_leading_key(self):
        self.assertEqual("{!parent which=$pw v='_nest_path_:\"/answers\"'}", self._scored_sort("max", "asc")["params"]["hc"])
        set_nested_leaf_types({"date": "pdate"})
        sort = [{"answers.date": {"order": "asc", "nested": {"path": "answers"}}}]
        out = translate_to_solr_json_dsl({"query": {"match_all": {}}, "sort": sort}, strict=True)
        self.assertEqual("exists(query($hc)) desc, childfield(date,$bjq) asc", out["sort"])
        sort = [{"answers.date": {"order": "desc", "nested": {"path": "answers"}}}]
        out = translate_to_solr_json_dsl({"query": {"match_all": {}}, "sort": sort}, strict=True)
        self.assertEqual("childfield(date,$bjq) desc", out["sort"])

    def test_a_mode_with_no_form_stays_refused(self):
        for mode, order, types in (("median", "asc", None), ("avg", "asc", {"views": "plong"}), ("avg", "asc", {})):
            with self.assertRaises(UntranslatableError, msg=(mode, order, types)):
                self._scored_sort(mode, order, types)

    def test_a_nested_aggregation_counts_the_children_of_the_matched_parents(self):
        body = {"size": 0, "aggs": {"answers": {"nested": {"path": "answers"}, "aggs": {
            "by_user": {"terms": {"field": "answers.user", "size": 5}}}}}}
        out = translate_to_solr_json_dsl(body, strict=True)
        facet = out["facet"]["answers"]
        self.assertEqual({"type": "query", "q": '_nest_path_:"/answers"', "domain": {"blockChildren": "*:* -_nest_path_:*"}},
                         {k: facet[k] for k in ("type", "q", "domain")})
        self.assertEqual("user", facet["facet"]["by_user"]["field"])

    def test_a_nested_aggregation_without_sub_aggregations_is_refused(self):
        with self.assertRaises(UntranslatableError):
            translate_to_solr_json_dsl({"aggs": {"answers": {"nested": {"path": "answers"}}}}, strict=True)

    def test_converting_a_workload_whose_mapping_is_nested_limits_its_requests_to_the_parents(self):
        with tempfile.TemporaryDirectory() as src, tempfile.TemporaryDirectory() as dst:
            with open(os.path.join(src, "workload.json"), "w") as f:
                json.dump({"indices": [{"name": "q", "body": "index.json"}], "corpora": [], "operations": [
                    {"name": "all", "operation-type": "search", "body": {"query": {"match_all": {}}}}]}, f)
            with open(os.path.join(src, "index.json"), "w") as f:
                json.dump({"mappings": {"properties": {"tag": {"type": "keyword"},
                           "answers": {"type": "nested", "properties": {"date": {"type": "date"}}}}}}, f)
            convert_opensearch_workload(src, dst)
            with open(os.path.join(dst, "workload.json")) as f:
                body = json.load(f)["operations"][0]["body"]
            self.assertEqual(["-_nest_path_:*"], body["filter"])
            with open(os.path.join(dst, "configsets", "q", "schema.xml")) as f:
                self.assertIn('name="_nest_path_"', f.read())
            with open(os.path.join(dst, "configsets", "q", "solrconfig.xml")) as f:
                self.assertNotIn("dots-to-underscores", f.read())  # a nested field is not an object to flatten


class TestTermsTransformBecomesAStreamingExpression(unittest.TestCase):
    """A terms pivot becomes: delete the target collection, create it, run `update(select(rollup(search)))`."""

    def _convert(self):
        src, dst = tempfile.mkdtemp(), tempfile.mkdtemp()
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
        src, dst = tempfile.mkdtemp(), tempfile.mkdtemp()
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


class TestGeoPointFields(unittest.TestCase):
    """A bulk operation names the geo_point fields: the corpus writes a point `[lon, lat]`, which Solr refuses in `location_rpt`."""

    def _bulk_op(self, properties):
        src, dst = tempfile.mkdtemp(), tempfile.mkdtemp()
        with open(os.path.join(src, "logs.json"), "w") as f:
            json.dump({"mappings": {"properties": properties}}, f)
        with open(os.path.join(src, "workload.json"), "w") as f:
            json.dump({
                "indices": [{"name": "logs", "body": "logs.json"}],
                "operations": [{"name": "index-append", "operation-type": "bulk", "bulk-size": 5000}],
                "test_procedures": [{"name": "default", "schedule": [{"operation": "index-append"}]}],
            }, f)
        convert_opensearch_workload(src, dst)
        with open(os.path.join(dst, "workload.json")) as f:
            return {op["name"]: op for op in json.load(f)["operations"]}["index-append"]

    def test_a_top_level_geo_point_is_named(self):
        op = self._bulk_op({"location": {"type": "geo_point"}, "host": {"type": "keyword"}})
        self.assertEqual(["location"], op["geo-point-fields"])

    def test_a_geo_point_inside_an_object_is_named_by_its_own_name(self):
        op = self._bulk_op({"geoip": {"properties": {"country_name": {"type": "keyword"}, "location": {"type": "geo_point"}}}})
        self.assertEqual(["location"], op["geo-point-fields"])

    def test_a_mapping_without_a_geo_point_adds_nothing(self):
        self.assertNotIn("geo-point-fields", self._bulk_op({"host": {"type": "keyword"}}))


class TestRangeFields(unittest.TestCase):
    """A `double_range` field is two bounds. OpenSearch's range query on it asks for the stored range to INTERSECT the query's."""

    MAPPING = {"TRANGE": {"type": "double_range"}, "TMAX": {"type": "float"}, "station": {"properties": {"id": {"type": "keyword"}}}}
    OPERATIONS = [{"name": "narrow", "operation-type": "search", "index": "w",
                   "body": {"query": {"range": {"TRANGE": {"gte": -20, "lte": -10}}}}},
                  {"name": "open", "operation-type": "search", "index": "w",
                   "body": {"query": {"range": {"TRANGE": {"gt": 0}}}}},
                  {"name": "plain", "operation-type": "search", "index": "w",
                   "body": {"query": {"range": {"TMAX": {"gte": 0, "lt": 30}}}}}]

    def _convert(self):
        src, dst = tempfile.mkdtemp(), tempfile.mkdtemp()
        with open(os.path.join(src, "w.json"), "w") as f:
            json.dump({"mappings": {"properties": self.MAPPING}}, f)
        with open(os.path.join(src, "workload.json"), "w") as f:
            json.dump({"indices": [{"name": "w", "body": "w.json"}], "operations": self.OPERATIONS,
                       "test_procedures": [{"name": "d", "schedule": [{"operation": o["name"]} for o in self.OPERATIONS]}]}, f)
        convert_opensearch_workload(src, dst)
        with open(os.path.join(dst, "workload.json")) as f:
            ops = {op["name"]: op for op in json.load(f)["operations"]}
        with open(os.path.join(dst, "configsets", "w", "schema.xml")) as f:
            return ops, f.read()

    def test_the_schema_has_the_two_bounds_and_no_field_of_the_range_itself(self):
        _ops, schema = self._convert()
        self.assertIn('<field name="TRANGE_gte" type="pdouble"', schema)
        self.assertIn('<field name="TRANGE_lte" type="pdouble"', schema)
        self.assertNotIn('name="TRANGE"', schema)

    def test_a_query_on_a_range_field_asks_for_the_stored_range_to_intersect(self):
        ops, _schema = self._convert()
        self.assertEqual("(TRANGE_gte:[* TO -10] AND TRANGE_lte:[-20 TO *])", ops["narrow"]["body"]["query"])

    def test_a_bound_written_gt_is_strict_on_the_other_side_of_the_stored_range(self):
        ops, _schema = self._convert()
        self.assertEqual("(TRANGE_gte:[* TO *] AND TRANGE_lte:{0 TO *])", ops["open"]["body"]["query"])

    def test_a_range_on_an_ordinary_field_is_unchanged(self):
        ops, _schema = self._convert()
        self.assertEqual("TMAX:[0 TO 30}", ops["plain"]["body"]["query"])

    def test_a_workload_without_a_range_field_does_not_inherit_the_names_of_the_one_before(self):
        self._convert()
        self.MAPPING = {"TRANGE": {"type": "float"}}
        ops, _schema = self._convert()
        self.assertEqual("TRANGE:[-20 TO -10]", ops["narrow"]["body"]["query"])


class TestZonelessDateFields(unittest.TestCase):
    """A bulk operation names the date fields whose values may carry no zone: a Solr date field refuses `2014-06-21T00:00:00`."""

    def _bulk_op(self, properties):
        src, dst = tempfile.mkdtemp(), tempfile.mkdtemp()
        with open(os.path.join(src, "w.json"), "w") as f:
            json.dump({"mappings": {"properties": properties}}, f)
        with open(os.path.join(src, "workload.json"), "w") as f:
            json.dump({
                "indices": [{"name": "w", "body": "w.json"}],
                "operations": [{"name": "index-append", "operation-type": "bulk", "bulk-size": 5000}],
                "test_procedures": [{"name": "default", "schedule": [{"operation": "index-append"}]}],
            }, f)
        convert_opensearch_workload(src, dst)
        with open(os.path.join(dst, "workload.json")) as f:
            return {op["name"]: op for op in json.load(f)["operations"]}["index-append"]

    def test_a_date_with_no_format_is_named_whatever_the_workload(self):
        op = self._bulk_op({"date": {"type": "date"}, "station": {"properties": {"since": {"type": "date"}, "id": {"type": "keyword"}}}})
        self.assertEqual(["date", "since"], op["zoneless-date-fields"])

    def test_a_date_with_a_format_of_its_own_is_left_to_it(self):
        op = self._bulk_op({"a": {"type": "date", "format": "epoch_second"}, "b": {"type": "date", "format": "yyyy-MM-dd HH:mm:ss"},
                            "c": {"type": "date", "format": "strict_date_optional_time"}})
        self.assertEqual(["c"], op["zoneless-date-fields"])

    def test_a_list_of_formats_that_reads_a_day_and_a_time_without_a_zone_is_named(self):
        # clickbench: EventDate holds "2013-07-15" and EventTime "2013-07-15 04:20:55", both read as UTC by the list
        listed = "yyyy-MM-dd HH:mm:ss||strict_date_optional_time||epoch_millis"
        op = self._bulk_op({"EventDate": {"type": "date", "format": listed}, "other": {"type": "date", "format": "yyyy-MM-dd HH:mm:ss||epoch_millis"},
                            "plain": {"type": "date", "format": "yyyy-MM-dd HH:mm:ss"}})
        self.assertEqual(["EventDate"], op["zoneless-date-fields"])

    def test_a_mapping_without_a_date_adds_nothing(self):
        self.assertNotIn("zoneless-date-fields", self._bulk_op({"host": {"type": "keyword"}}))

    def test_the_integer_fields_that_coerce_are_named(self):
        # clickbench: FlashMinor2 is a short and holds "800.94"; OpenSearch stores 800, a Solr integer field refuses the batch
        op = self._bulk_op({"a": {"type": "short"}, "b": {"type": "long"}, "c": {"type": "integer", "coerce": False},
                            "d": {"type": "double"}, "o": {"type": "object", "properties": {"n": {"type": "byte"}}}})
        self.assertEqual(["a", "b", "n"], op["coerce-integer-fields"])

    def test_a_mapping_without_an_integer_adds_no_coercion(self):
        self.assertNotIn("coerce-integer-fields", self._bulk_op({"host": {"type": "keyword"}}))


class TestEpochDateFields(unittest.TestCase):
    """A bulk operation names the date fields whose corpus values are epoch numbers: `pdate` takes ISO-8601 only."""

    @staticmethod
    def _index(**fields):
        return json.dumps({"mappings": {"properties": {
            name: {"type": "date", "format": fmt} if fmt else {"type": "keyword"} for name, fmt in fields.items()}}})

    def _convert(self, indices):
        """indices: {collection: index.json text}. Returns (the bulk operation, the conversion issues)."""
        src, dst = tempfile.mkdtemp(), tempfile.mkdtemp()
        for name, text in indices.items():
            with open(os.path.join(src, f"{name}.json"), "w") as f:
                f.write(text)
        with open(os.path.join(src, "workload.json"), "w") as f:
            json.dump({
                "indices": [{"name": name, "body": f"{name}.json"} for name in indices],
                "operations": [{"name": "index-append", "operation-type": "bulk", "bulk-size": 5000},
                               {"name": "q", "operation-type": "search", "body": {"query": {"match_all": {}}}}],
                "test_procedures": [{"name": "default", "schedule": [{"operation": "index-append"}, {"operation": "q"}]}],
            }, f)
        result = convert_opensearch_workload(src, dst)
        with open(os.path.join(dst, "workload.json")) as f:
            operations = {op["name"]: op for op in json.load(f)["operations"]}
        return operations, result["issues"]

    def test_the_first_epoch_format_of_a_date_field_is_written_on_the_bulk_operation(self):
        ops, _ = self._convert({"logs": self._index(ts="strict_date_optional_time||epoch_second")})
        self.assertEqual({"ts": "epoch_second"}, ops["index-append"]["epoch-date-fields"])

    def test_epoch_millis_after_a_pattern_is_found_too(self):
        ops, _ = self._convert({"hits": self._index(
            ts="yyyy-MM-dd HH:mm:ss||strict_date_optional_time||epoch_millis")})
        self.assertEqual({"ts": "epoch_millis"}, ops["index-append"]["epoch-date-fields"])

    def test_collections_with_the_same_mapping_give_one_entry(self):
        same = self._index(ts="strict_date_optional_time||epoch_second")
        ops, _ = self._convert({"logs-1": same, "logs-2": same})
        self.assertEqual({"ts": "epoch_second"}, ops["index-append"]["epoch-date-fields"])

    def test_a_date_without_an_epoch_format_and_a_keyword_add_nothing(self):
        ops, _ = self._convert({"logs": self._index(ts="strict_date_optional_time", host=None)})
        self.assertNotIn("epoch-date-fields", ops["index-append"])

    def test_two_units_for_one_field_name_write_nothing_and_say_so(self):
        ops, issues = self._convert({"a": self._index(ts="epoch_second"), "b": self._index(ts="epoch_millis")})
        self.assertNotIn("epoch-date-fields", ops["index-append"])
        self.assertTrue(any("'ts'" in issue and "epoch" in issue for issue in issues), issues)

    def test_only_the_bulk_operation_carries_it(self):
        ops, _ = self._convert({"logs": self._index(ts="epoch_second")})
        self.assertNotIn("epoch-date-fields", ops["q"])




class TestConfigsetPathOfAJinjaBody(unittest.TestCase):
    """An index whose ``body`` is a template variable (``"{{ index_body }}"``) still gets the config set of its collection."""

    def test_each_collection_names_its_configset(self):
        src, dst = tempfile.mkdtemp(), tempfile.mkdtemp()
        with open(os.path.join(src, "index.json"), "w") as f:
            f.write('{"mappings": {"properties": {"f": {"type": "keyword"}}}}')
        with open(os.path.join(src, "workload.json"), "w") as f:
            f.write('{% set index_body = "index.json" %}\n{\n"indices": [\n'
                    '  {"name": "a", "body": "{{ index_body }}"},\n  {"name": "b", "body": "{{ index_body }}"}],\n'
                    ' "schedule": []}')
        convert_opensearch_workload(src, dst)
        with open(os.path.join(dst, "workload.json")) as f:
            out = f.read()
        self.assertIn('{"name": "a", "configset-path": "configsets/a"}', out)
        self.assertIn('{"name": "b", "configset-path": "configsets/b"}', out)


class TestBareStepsOverSeveralCollections(unittest.TestCase):
    """A commit, optimize or wait-for-merges that names no collection acts on one of them in Solr: one task for each."""

    def setUp(self):
        convert_module._declared_collections[:] = ["a", "b"]

    def tearDown(self):
        convert_module._declared_collections[:] = []

    def test_a_named_commit_is_one_task_per_collection(self):
        out = convert_module._per_collection_tasks('[{"name": "commit-after-index", "operation": "commit"}]')
        tasks = json.loads(out)
        self.assertEqual(["commit-after-index-a", "commit-after-index-b"], [t["name"] for t in tasks])
        self.assertEqual([{"operation-type": "commit", "collection": c} for c in ("a", "b")], [t["operation"] for t in tasks])

    def test_an_optimize_with_a_template_condition_and_no_name_gets_one(self):
        text = '{"operation": {"operation-type": "optimize"{% if m is defined %}, "max-segments": {{ m }}{% endif %}}}'
        out = convert_module._per_collection_tasks(text)
        self.assertEqual(2, out.count("{% if m is defined %}"))
        self.assertIn('"name": "optimize-a"', out)
        self.assertIn('"operation-type": "optimize", "collection": "b"', out)

    def test_wait_for_merges_keeps_its_other_keys(self):
        text = ('{"name": "wait", "operation": {"operation-type": "wait-for-merges", "retry-wait-period": 2.0, '
                '"include-in-reporting": false}}')
        tasks = json.loads("[" + convert_module._per_collection_tasks(text) + "]")
        self.assertEqual({"operation-type": "wait-for-merges", "collection": "b", "retry-wait-period": 2.0,
                          "include-in-reporting": False}, tasks[1]["operation"])

    def test_a_step_that_names_its_collection_and_other_operations_are_left_alone(self):
        text = ('[{"name": "x", "operation": {"operation-type": "commit", "collection": "a"}}, '
                '{"name": "q", "operation": "match-all"}]')
        self.assertEqual(text, convert_module._per_collection_tasks(text))

    def test_one_collection_changes_nothing(self):
        convert_module._declared_collections[:] = ["a"]
        text = '[{"name": "c", "operation": "commit"}]'
        self.assertEqual(text, convert_module._per_collection_tasks(text))


class TestHttpLogsProceduresWithoutASolrCounterpart(unittest.TestCase):
    """http_logs' gRPC and ingest-pipeline procedures exist for something Solr has no counterpart of: they are left out."""

    def test_the_three_procedures_are_removed_and_the_others_kept(self):
        out = tempfile.mkdtemp()
        os.makedirs(os.path.join(out, "test_procedures"))
        path = os.path.join(out, "test_procedures", "default.json")
        names = ["append-no-conflicts", "grpc-append-no-conflicts-index-only", "append-index-only-with-ingest-pipeline",
                 "append-no-conflicts-index-reindex-only", "update"]
        with open(path, "w") as f:
            f.write("[" + ",\n".join('{"name": "%s", "schedule": [{"operation": "match-all"}]}' % n for n in names) + "]")
        issues = []
        convert_module._remove_excluded_tasks(out, "http_logs", issues)
        with open(path) as f:
            kept = [p["name"] for p in json.loads(f.read())]
        self.assertEqual(["append-no-conflicts", "update"], kept)
        self.assertEqual(3, sum(1 for i in issues if i.startswith("removed procedure")), issues)


class TestCollectionOnlyAReindexFilled(unittest.TestCase):
    """http_logs declares ``reindexed-logs`` for the reindex alone; with the reindex left out nothing loads it, and an empty
    collection would still be created, committed, merged and given a sorted config set in every procedure."""

    def _convert(self, name):
        src = os.path.join(tempfile.mkdtemp(), name)
        os.makedirs(src)
        self.addCleanup(__import__("shutil").rmtree, os.path.dirname(src))
        with open(os.path.join(src, "workload.json"), "w") as f:
            f.write(json.dumps({
                "indices": [{"name": "logs-a"}, {"name": "reindexed-logs"}, {"name": "logs-b"}],
                "corpora": [{"name": "c", "documents": [{"target-index": "logs-a", "source-file": "a.json", "document-count": 1}]}],
                "schedule": [],
            }, indent=2))
        dst = tempfile.mkdtemp()
        self.addCleanup(__import__("shutil").rmtree, dst)
        result = convert_opensearch_workload(src, dst)
        with open(os.path.join(dst, "workload.json")) as f:
            return json.loads(f.read()), result, dst

    def test_the_collection_is_not_declared_and_gets_no_config_set(self):
        out, result, dst = self._convert("http_logs")
        self.assertEqual(["logs-a", "logs-b"], [c["name"] for c in out["collections"]])
        self.assertFalse(os.path.exists(os.path.join(dst, "configsets", "reindexed-logs")))
        self.assertTrue(any("reindexed-logs" in i and "reindex" in i for i in result["issues"]), result["issues"])

    def test_another_workload_keeps_a_collection_of_that_name(self):
        out, _, _ = self._convert("something_else")
        self.assertEqual(["logs-a", "reindexed-logs", "logs-b"], [c["name"] for c in out["collections"]])


class TestParametersOfLeftOutFeatures(unittest.TestCase):
    """http_logs reads ``generated_corpus`` and ``ingest_pipeline`` only for features that are left out (a corpus that upstream's
    expand script generates, and the ingest pipelines); the branches that test them name files the workload does not ship."""

    WORKLOAD = """{
  "indices": [{"name": "logs-a"}],
  "corpora": [
    {%- if generated_corpus is defined %}
    {"name": "gen", "documents": [{{ benchmark.collect(parts="gen-docs-*.json") }}]}
    {%- elif ingest_pipeline is defined and ingest_pipeline == "grok" %}
    {"name": "unparsed", "documents": [{"target-index": "logs-a", "source-file": "u.json", "document-count": 1}]}
    {%- else %}
    {"name": "plain", "documents": [{"target-index": "logs-a", "source-file": "a.json", "document-count": 1,
       {% if use_zstd %}"x": 1{% else %}"x": 2{% endif %}}]}
    {%- endif %}
  ],
  "schedule": []
}
"""

    def _convert(self, name):
        src = os.path.join(tempfile.mkdtemp(), name)
        os.makedirs(src)
        self.addCleanup(__import__("shutil").rmtree, os.path.dirname(src))
        with open(os.path.join(src, "workload.json"), "w") as f:
            f.write(self.WORKLOAD)
        dst = tempfile.mkdtemp()
        self.addCleanup(__import__("shutil").rmtree, dst)
        result = convert_opensearch_workload(src, dst)
        with open(os.path.join(dst, "workload.json")) as f:
            return f.read(), result

    def test_the_branches_are_dropped_and_the_plain_one_kept_with_the_condition_inside_it(self):
        text, result = self._convert("http_logs")
        self.assertNotIn("generated_corpus", text)
        self.assertNotIn("ingest_pipeline", text)
        self.assertNotIn("unparsed", text)
        self.assertIn('"name": "plain"', text)
        self.assertIn("{% if use_zstd %}", text)  # a condition of the kept branch is not ours to remove
        self.assertTrue(any("generated_corpus" in i for i in result["issues"]), result["issues"])

    def test_a_branch_that_tests_anything_else_is_left_as_it_is(self):
        text, cut = convert_module._without_branches_of(
            "{% if generated_corpus is defined %}a{% elif other %}b{% else %}c{% endif %}", ("generated_corpus",))
        self.assertEqual(([], "{% if generated_corpus is defined %}a{% elif other %}b{% else %}c{% endif %}"), (cut, text))


class TestBulkThroughAPipeline(unittest.TestCase):
    """A bulk that names an ingest pipeline would index as a plain bulk on Solr, which has no pipeline of that name to apply."""

    def test_the_operation_is_left_out_and_a_plain_bulk_kept(self):
        issues, skipped = [], []
        piped = {"name": "index-with-pipeline", "operation-type": "bulk", "bulk-size": 5000, "pipeline": "p"}
        plain = {"name": "index-append", "operation-type": "bulk", "bulk-size": 5000}
        self.assertFalse(convert_module._convert_operation(piped, issues, skipped, "", ""))
        self.assertTrue(convert_module._convert_operation(plain, issues, skipped, "", ""))
        self.assertEqual(["index-with-pipeline"], skipped)
        self.assertIn("ingest pipeline", convert_module._excluded_operations["index-with-pipeline"])
        convert_module._excluded_operations.clear()


class TestProcedureThatNamesASearchPipeline(unittest.TestCase):
    """A task that passes a search pipeline names something no step of the converted workload creates: Solr ignores the unknown
    request parameter, so the procedure would run, report no error and measure the plain search under a pipeline's name."""

    PIPELINED = ('{"name": "pipelined", "schedule": [{"name": "m", "operation": "match-all", '
                 '"request-params": {"search-pipeline": "p"}}]}')
    PLAIN = '{"name": "plain", "schedule": [{"operation": "match-all"}]}'

    def _kept(self, path_in_output, text):
        out = tempfile.mkdtemp()
        self.addCleanup(__import__("shutil").rmtree, out)
        path = os.path.join(out, path_in_output)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "w") as f:
            f.write(text)
        issues = []
        convert_module._remove_excluded_tasks(out, "any_workload", issues)
        with open(path) as f:
            return json.loads(f.read()), issues

    def test_the_procedure_is_left_out_with_the_reason_and_the_other_is_kept(self):
        kept, issues = self._kept("test_procedures/default.json", "[" + self.PIPELINED + "," + self.PLAIN + "]")
        self.assertEqual(["plain"], [p["name"] for p in kept])
        self.assertTrue(any("pipelined" in i and "search pipeline" in i for i in issues), issues)

    def test_a_workload_that_holds_its_procedures_is_not_cut_as_a_whole(self):
        kept, _ = self._kept("workload.json", '{"name": "w", "test_procedures": [' + self.PIPELINED + "," + self.PLAIN + "]}")
        self.assertEqual(["plain"], [p["name"] for p in kept["test_procedures"]])


class TestCorpusTargetCollection(unittest.TestCase):
    """The loader reads ``target-collection`` in a corpus; a workload of several collections cannot load without it."""

    def _convert(self, workload_text):
        src, dst = tempfile.mkdtemp(), tempfile.mkdtemp()
        with open(os.path.join(src, "workload.json"), "w") as f:
            f.write(workload_text)
        convert_opensearch_workload(src, dst)
        with open(os.path.join(dst, "workload.json")) as f:
            return f.read()

    def test_target_index_of_each_document_file_becomes_target_collection(self):
        out = self._convert(json.dumps({
            "indices": [{"name": "a"}, {"name": "b"}],
            "corpora": [{"name": "c", "documents": [
                {"target-index": "a", "source-file": "a.json", "document-count": 1},
                {"target-index": "b", "source-file": "b.json", "document-count": 1}]}],
            "schedule": [],
        }))
        self.assertNotIn("target-index", out)
        self.assertEqual(
            [d["target-collection"] for d in json.loads(out)["corpora"][0]["documents"]], ["a", "b"])

    def test_a_field_that_is_named_like_the_key_is_left_alone(self):
        out = self._convert(json.dumps({
            "indices": [{"name": "a"}],
            "corpora": [{"name": "c", "documents": [{"source-file": "a.json", "document-count": 1}]}],
            "schedule": [],
            "meta": "target-index",
        }))
        self.assertIn('"meta": "target-index"', out)


class TestIndexPatternTarget(unittest.TestCase):
    """Solr has no wildcard collection name (`/solr/logs-*/query` is a 404), so a pattern is spelt out."""

    COLLECTIONS = ["logs-1", "logs-2", "reindexed-logs"]

    def _convert(self, operations):
        """Returns (the converted operations by name, the conversion result)."""
        src, dst = tempfile.mkdtemp(), tempfile.mkdtemp()
        with open(os.path.join(src, "workload.json"), "w") as f:
            json.dump({
                "indices": [{"name": name} for name in self.COLLECTIONS],
                "operations": operations,
                "test_procedures": [{"name": "default", "schedule": [{"operation": op["name"]} for op in operations]}],
            }, f)
        result = convert_opensearch_workload(src, dst)
        with open(os.path.join(dst, "workload.json")) as f:
            return {op["name"]: op for op in json.load(f)["operations"]}, result

    @staticmethod
    def _search(name, index):
        return {"name": name, "operation-type": "search", "index": index, "body": {"query": {"match_all": {}}}}

    def test_a_pattern_becomes_the_declared_collections_it_matches_in_declaration_order(self):
        ops, _ = self._convert([self._search("q", "logs-*")])
        self.assertEqual("logs-1,logs-2", ops["q"]["collection"])

    def test_a_pattern_matching_one_collection_names_that_collection(self):
        ops, _ = self._convert([self._search("q", "re*")])
        self.assertEqual("reindexed-logs", ops["q"]["collection"])

    def test_a_literal_name_and_a_target_without_a_pattern_are_unchanged(self):
        ops, _ = self._convert([self._search("a", "logs-1"), self._search("b", "logs-1,logs-2")])
        self.assertEqual("logs-1", ops["a"]["collection"])
        self.assertEqual("logs-1,logs-2", ops["b"]["collection"])

    def test_a_scroll_over_a_pattern_is_spelt_out_too(self):
        op = self._search("s", "logs-*")
        op.update({"pages": 2, "results-per-page": 10})
        ops, _ = self._convert([op])
        self.assertEqual("logs-1,logs-2", ops["s"]["collection"])

    def test_a_pattern_that_matches_no_declared_collection_leaves_the_operation_out_and_says_why(self):
        ops, result = self._convert([self._search("q", "nothing-*"), self._search("kept", "logs-1")])
        self.assertNotIn("q", ops)
        self.assertIn("kept", ops)
        self.assertIn("q", result["skipped"])
        self.assertIn("nothing-*", convert_module._excluded_operations["q"])

    def test_an_operation_that_writes_gets_the_first_match_and_the_rest_are_named(self):
        ops, result = self._convert([{"name": "merge", "operation-type": "force-merge", "index": "logs-*"}])
        self.assertEqual("logs-1", ops["merge"]["collection"])
        self.assertTrue(any("merge" in issue and "logs-2" in issue for issue in result["issues"]), result["issues"])


class TestJinjaInsideLiteralsAndLoops(unittest.TestCase):
    """An expression inside a string literal, and a for block that writes array elements, must not keep a fragment from parsing."""

    RANGE = ('{"name": "q", "operation-type": "search", "body": {"query": {"match": {"title": '
             '"{{ prefix | default(\'a\') }}-{{ n }} tail"}}}}')
    LOOP = ('{"name": "r", "operation-type": "search", "body": {"query": {"bool": {"must": [\n'
            '{% for i in range(1, 4) %}{"term": {"f{{i}}": "v"}}{% if not loop.last %},{% endif %}\n{% endfor %}\n]}}}}')

    def test_an_expression_inside_a_string_literal_parses_and_is_written_back_unchanged(self):
        parsed, tokens = _parse_jinja_fragment(self.RANGE)
        self.assertEqual("search", parsed["operation-type"])
        self.assertIn('"title": "{{ prefix | default(\'a\') }}-{{ n }} tail"', _serialise_jinja_fragment(parsed, tokens))

    def test_a_for_block_inside_an_array_parses_and_is_written_back_unchanged(self):
        parsed, tokens = _parse_jinja_fragment(self.LOOP)
        self.assertEqual(1, len(parsed["body"]["query"]["bool"]["must"]))
        out = _serialise_jinja_fragment(parsed, tokens)
        self.assertIn("{% for i in range(1, 4) %}", out)
        self.assertIn("{% endfor %}", out)

    def test_both_render_to_what_they_rendered_to_before_the_conversion(self):
        import jinja2
        env = jinja2.Environment()
        for text in (self.RANGE, self.LOOP):
            parsed, tokens = _parse_jinja_fragment(text)
            self.assertEqual(json.loads(env.from_string(text).render(n=3)),
                             json.loads(env.from_string(_serialise_jinja_fragment(parsed, tokens)).render(n=3)))

    def test_a_workload_with_both_is_converted_and_not_copied_as_it_was(self):
        with tempfile.TemporaryDirectory() as src, tempfile.TemporaryDirectory() as dst:
            with open(os.path.join(src, "index.json"), "w") as f:
                json.dump({"mappings": {"properties": {"title": {"type": "text"}}}}, f)
            os.makedirs(os.path.join(src, "operations"))
            with open(os.path.join(src, "operations", "default.json"), "w") as f:
                f.write(self.RANGE + ",\n" + self.LOOP)
            with open(os.path.join(src, "workload.json"), "w") as f:
                f.write('{"version": 2, "indices": [{"name": "logs", "body": "index.json"}], "corpora": [], '
                        '"operations": [{% import "benchmark.helpers" as benchmark with context %}{{ benchmark.collect(parts="operations/*.json") }}]}')
            result = convert_opensearch_workload(src, os.path.join(dst, "out"))
            with open(os.path.join(dst, "out", "operations", "default.json")) as f:
                text = f.read()
        self.assertFalse([i for i in result["issues"] if "cannot parse" in i], result["issues"])
        self.assertNotIn('"match": {', text)
        self.assertIn("{{ prefix | default('a') }}", text)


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
        src, dst = tempfile.mkdtemp(), tempfile.mkdtemp()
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
        src, dst = tempfile.mkdtemp(), tempfile.mkdtemp()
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
        src, dst = tempfile.mkdtemp(), tempfile.mkdtemp()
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

    def _facets(self, last, terms_extra=None):
        terms = dict({"field": "station.id", "size": 10}, **(terms_extra or {}))
        op = {"name": "o", "operation-type": "search", "index": "w",
              "body": {"size": 0, "aggs": {"station": {"terms": terms, "aggs": {"last": last}}}}}
        src, dst = tempfile.mkdtemp(), tempfile.mkdtemp()
        with open(os.path.join(src, "w.json"), "w") as f:
            json.dump({"mappings": {"properties": self.MAPPING}}, f)
        with open(os.path.join(src, "workload.json"), "w") as f:
            json.dump({"indices": [{"name": "w", "body": "w.json"}], "operations": [op],
                       "test_procedures": [{"name": "d", "schedule": [{"operation": "o"}]}]}, f)
        convert_opensearch_workload(src, dst)
        with open(os.path.join(dst, "workload.json")) as f:
            ops = {o["name"]: o for o in json.load(f)["operations"]}
        return ops["o"]["body"]["facet"]["station"] if "o" in ops else None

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

    def test_a_terms_ordered_by_a_sub_aggregation_is_left_out(self):
        self.assertIsNone(self._facets({"top_metrics": {"sort": {"date": "desc"}, "metrics": {"field": "TMAX"}}},
                                       {"order": {"last.TMAX": "desc"}}))

    def test_collect_mode_is_dropped_and_an_unknown_execution_hint_is_left_out(self):
        facet = self._facets({"max": {"field": "TMAX"}}, {"collect_mode": "depth_first"})
        self.assertNotIn("collect_mode", facet)
        self.assertIsNone(self._facets({"max": {"field": "TMAX"}}, {"execution_hint": "bogus"}))


class TestExecutionHintOnSignificantTerms(unittest.TestCase):
    def test_the_hint_becomes_the_facet_method_and_an_unknown_one_is_refused(self):
        facets = _convert_aggregations_to_facets({"c": {"significant_terms": {"field": "station.country", "execution_hint": "map"}}})
        self.assertEqual("dvhash", facets["c"]["method"])
        facets = _convert_aggregations_to_facets({"c": {"significant_terms": {"field": "station.country", "execution_hint": "global_ordinals"}}})
        self.assertEqual("dv", facets["c"]["method"])
        with self.assertRaises(ValueError):
            _convert_aggregations_to_facets({"c": {"significant_terms": {"field": "station.country", "execution_hint": "bogus"}}})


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
                            "TAVG_histogram_start": "-100", "TAVG_histogram_end": "2730"})
        facets = _convert_aggregations_to_facets(self.AGGS)
        self.assertEqual("{{ date_range_start | default('1997-05-19T00:00:00Z') }}", facets["w"]["start"])
        self.assertEqual("{{ TAVG_histogram_end | default('2730') }}", facets["t"]["end"])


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


class TestGeoBoundingBoxAndGrids(unittest.TestCase):
    """A box and the two grids of noaa: the box reads a LatLonPointSpatialField that the converter adds beside the point field."""

    MAPPING = {"date": {"type": "date"}, "station": {"properties": {"location": {"type": "geo_point"}}}}
    BOX = {"geo_bounding_box": {"station.location": {"top_left": "c", "bottom_right": "9"}}}
    OPERATIONS = [
        {"name": "box", "operation-type": "search", "index": "w", "body": {"size": 0, "query": BOX}},
        {"name": "tiles", "operation-type": "search", "index": "w", "body": {"size": 0, "query": BOX, "aggs": {"date": {
            "date_histogram": {"field": "date", "calendar_interval": "1w"},
            "aggs": {"location": {"geotile_grid": {"field": "station.location", "precision": 2}}}}}}},
        {"name": "cells", "operation-type": "search", "index": "w", "body": {"size": 0, "aggs": {"location": {
            "geohash_grid": {"field": "station.location", "precision": 2}}}}},
        {"name": "deep", "operation-type": "search", "index": "w", "body": {"size": 0, "aggs": {"location": {
            "geotile_grid": {"field": "station.location", "precision": 9}}}}},
    ]

    def _convert(self, operations=None):
        operations = operations or self.OPERATIONS
        src, dst = tempfile.mkdtemp(), tempfile.mkdtemp()
        with open(os.path.join(src, "w.json"), "w") as f:
            json.dump({"mappings": {"properties": self.MAPPING}}, f)
        with open(os.path.join(src, "workload.json"), "w") as f:
            json.dump({"indices": [{"name": "w", "body": "w.json"}], "operations": operations,
                       "test_procedures": [{"name": "d", "schedule": [{"operation": o["name"]} for o in operations]}]}, f)
        convert_opensearch_workload(src, dst)
        with open(os.path.join(dst, "workload.json")) as f:
            ops = {op["name"]: op for op in json.load(f)["operations"]}
        with open(os.path.join(dst, "configsets", "w", "schema.xml")) as f:
            return ops, f.read()

    def test_a_box_given_by_two_geohash_cells_is_the_range_between_their_corners(self):
        ops, _schema = self._convert()
        self.assertEqual("station_location_ll:[0,-135 TO 90,-90]", ops["box"]["body"]["query"])

    def test_the_schema_has_a_lat_lon_field_filled_from_the_point_field(self):
        _ops, schema = self._convert()
        self.assertIn('<fieldType name="location_ll" class="solr.LatLonPointSpatialField" docValues="true" />', schema)
        self.assertIn('<field name="station_location_ll" type="location_ll"', schema)
        self.assertIn('<copyField source="station_location" dest="station_location_ll" />', schema)
        self.assertIn('<field name="station_location" type="location_rpt"', schema)

    def test_a_workload_with_no_box_or_tiles_gets_no_lat_lon_field(self):
        _ops, schema = self._convert([{"name": "plain", "operation-type": "search", "index": "w", "body": {"query": {"match_all": {}}}}])
        self.assertNotIn("location_ll", schema)

    def test_a_tile_grid_is_one_query_facet_per_tile_of_the_zoom(self):
        ops, _schema = self._convert()
        tiles = {k: v for k, v in ops["tiles"]["body"]["facet"]["date"]["facet"].items() if k.startswith("location_")}
        self.assertEqual(16, len(tiles))
        self.assertEqual("{!field f=station_location_ll}Intersects(ENVELOPE(-180,-90.000000001,85.0511287798,66.5132604441))", tiles["location_2/0/0"]["q"])
        # half-open as OpenSearch's tiles are (west included, east not; south not, north included), but the last column and row keep their edge
        self.assertEqual("{!field f=station_location_ll}Intersects(ENVELOPE(90,180,-66.5132604431,-85.0511287798))", tiles["location_2/3/3"]["q"])

    def test_a_geohash_grid_is_a_heatmap_at_the_precision_as_its_grid_level(self):
        ops, _schema = self._convert()
        self.assertEqual({"type": "heatmap", "field": "station_location", "gridLevel": 2, "format": "ints2D"},
                         ops["cells"]["body"]["facet"]["location"])

    def test_a_tile_grid_deeper_than_four_zooms_is_left_out(self):
        ops, _schema = self._convert()
        self.assertNotIn("deep", ops)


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


class TestWildcardAsExplainWritesIt(unittest.TestCase):
    """`{"wildcard": {"URL": {"wildcard": "*google*", "boost": 1.0}}}`: the pattern under the key `wildcard`, and the default boost."""

    def _q(self, node):
        return translate_to_solr_json_dsl({"size": 0, "query": node}, strict=True)["query"]

    def test_the_pattern_may_be_named_wildcard_and_a_boost_of_one_says_nothing(self):
        plain = self._q({"wildcard": {"URL": {"value": "*google*"}}})
        self.assertEqual(plain, self._q({"wildcard": {"URL": {"wildcard": "*google*", "boost": 1.0}}}))
        self.assertEqual(self._q({"prefix": {"t": {"value": "ab"}}}), self._q({"prefix": {"t": {"prefix": "ab", "boost": 1.0}}}))

    def test_another_boost_two_patterns_or_another_setting_are_refused(self):
        from solrorbit.conversion.query import UntranslatableError
        for spec in ({"wildcard": "*a*", "boost": 2.0}, {"wildcard": "*a*", "value": "*b*"}, {"wildcard": "*a*", "case_insensitive": True},
                     {"regexp": "a.*"}):
            with self.assertRaises(UntranslatableError, msg=str(spec)):
                self._q({"wildcard": {"URL": spec}})

    def test_a_composite_date_histogram_that_states_its_defaults_is_the_date_histogram(self):
        def facet(source):
            return translate_to_solr_json_dsl({"size": 0, "query": {"match_all": {}}, "aggregations": {
                "a": {"composite": {"size": 1010, "sources": [{"M": {"date_histogram": source}}]}}}}, strict=True)["facet"]
        self.assertEqual(facet({"field": "t", "fixed_interval": "1m"}),
                         facet({"field": "t", "fixed_interval": "1m", "missing_bucket": False, "order": "asc"}))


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
        from solrorbit.conversion.query import UntranslatableError
        for bounds in ({"gte": 1, "time_zone": "+01:00"}, {"from": 1, "gte": 2}, {"gte": 1, "boost": 2.0}):
            with self.assertRaises(UntranslatableError, msg=bounds):
                self._q(bounds)


class TestAWholeNumberWrittenWithADecimalPoint(unittest.TestCase):
    """`terms: {"TraficSourceID": [-1.0, 6.0]}` is what the explain writes for an integer field; `-1.0` is not an integer in Solr."""

    def test_terms_and_term_values_that_are_whole_numbers_lose_the_point(self):
        q = lambda n: translate_to_solr_json_dsl({"size": 0, "query": n}, strict=True)["query"]
        self.assertEqual(q({"terms": {"T": [-1.0, 6.0]}}), q({"terms": {"T": [-1, 6]}}))
        self.assertEqual(q({"term": {"T": 6.0}}), q({"term": {"T": 6}}))
        self.assertIn("2.5", q({"term": {"T": 2.5}}))


class TestAnEmptyTerm(unittest.TestCase):
    """`{"term": {"URL": ""}}` under a must_not (the explain's "not empty"): `-(URL:)` is a syntax error in Solr; `URL:""` matches the empty string."""

    def test_an_empty_value_is_written_as_an_empty_phrase(self):
        q = translate_to_solr_json_dsl({"size": 0, "query": {"bool": {"must": [{"exists": {"field": "URL"}}], "must_not": [{"term": {"URL": ""}}]}}}, strict=True)["query"]
        self.assertIn('URL:""', q)
        self.assertNotIn("URL:)", q)


class TestMetadataCountNegationAndUnanalysedFields(unittest.TestCase):
    """What clickbench's explain-written bodies need beyond the forms above."""

    def test_value_count_over_a_metadata_field_counts_documents(self):
        # clickbench counts the values of _index, which every document has once. Solr has no such field.
        result = _convert_aggregations_to_facets({"c": {"value_count": {"field": "_index"}}})
        self.assertEqual("countvals(id)", result["c"])

    def test_a_bool_with_only_must_not_nested_in_must_keeps_every_document_it_does_not_exclude(self):
        # Lucene reads a group made of one prohibited clause as matching nothing, so +(-(x)) selects no
        # document where OpenSearch selects all but x. Solr rewrites only a pure-negative query at the top.
        body = {"query": {"bool": {"must": [{"term": {"a": "1"}}, {"bool": {"must_not": [{"term": {"b": "2"}}]}}]}}}
        self.assertEqual("+(a:1) +(*:* -(b:2))", translate_to_solr_json_dsl(body)["query"])

    @staticmethod
    def _q(kind, value):
        return translate_to_solr_json_dsl({"query": {kind: {"message": {"value": value}}}}, strict=True)["query"]

    def test_an_upper_case_wildcard_or_regexp_on_a_field_stored_as_written_is_translated(self):
        # a keyword field is a Solr string field, whose terms the Lucene syntax does not lower-case
        self.addCleanup(set_unanalysed_fields, ())
        set_unanalysed_fields({"message"})
        self.assertEqual("message:*Google*", self._q("wildcard", "*Google*"))
        self.assertEqual("message:/[A-Z].*/", self._q("regexp", "[A-Z].*"))

    def test_the_field_must_be_the_one_stored_as_written(self):
        self.addCleanup(set_unanalysed_fields, ())
        set_unanalysed_fields({"other"})
        with self.assertRaises(UntranslatableError):
            self._q("wildcard", "*Google*")


class TestAnInlineTaskAndTheDefaultProcedure(unittest.TestCase):
    """clickbench: the PPL procedure is the upstream default, and its schedule is one inline put-settings that carries no name."""

    FILES = {
        "default.json": """{
  "name": "ppl", "default": true,
  "schedule": [ {{ benchmark.collect(parts="ppl/schedule.json") }} ]
},
{
  "name": "dsl", "default": false,
  "schedule": [ {"operation": "search"} ]
}""",
        "ppl/schedule.json": """{
    "operation": {
      "operation-type": "put-settings",
      "body": {"transient": {"x": "{{legacy | default("false")}}"}}
    }
  }""",
    }

    def _run(self):
        from solrorbit.conversion import workload_converter as wc
        wc._excluded_operations.clear()
        wc._excluded_operations["gone"] = "no Solr translation"
        out = tempfile.mkdtemp()
        for name, text in self.FILES.items():
            path = os.path.join(out, "test_procedures", name)
            os.makedirs(os.path.dirname(path), exist_ok=True)
            with open(path, "w", encoding="utf-8") as f:
                f.write(text)
        issues = []
        _remove_excluded_tasks(out, "w", issues)
        return out, issues

    def test_an_inline_task_of_a_type_with_no_counterpart_is_cut_and_the_procedure_that_only_had_it_goes(self):
        out, issues = self._run()
        with open(os.path.join(out, "test_procedures", "default.json"), encoding="utf-8") as f:
            text = f.read()
        self.assertNotIn('"name": "ppl"', text)
        self.assertIn('"name": "dsl"', text)
        self.assertFalse(os.path.exists(os.path.join(out, "test_procedures", "ppl", "schedule.json")))
        self.assertTrue(any("inline task of type 'put-settings'" in i for i in issues), issues)

    def test_the_first_procedure_left_is_the_default_when_the_default_was_cut(self):
        out, issues = self._run()
        with open(os.path.join(out, "test_procedures", "default.json"), encoding="utf-8") as f:
            self.assertIn('"default": true', f.read())
        self.assertTrue(any("'dsl' is the default" in i for i in issues), issues)


class TestHybridQuery(unittest.TestCase):
    """A hybrid query and the search pipeline that combines it become a request of Solr's combiner."""

    HYBRID = {"size": 20, "query": {"hybrid": {"queries": [
        {"match": {"text": {"query": "science projects?"}}},
        {"neural": {"passage_embedding": {"query_text": "science projects?", "model_id": "", "k": 20}}}]}}}
    RRF = {"phase_results_processors": [{"score-ranker-processor": {"combination": {"technique": "rrf", "rank_constant": 40}}}]}
    MIN_MAX = {"phase_results_processors": [{"normalization-processor": {"normalization": {"technique": "min_max"},
                                                                          "combination": {"technique": "arithmetic_mean"}}}]}

    def test_the_rrf_pipeline_is_the_combiner_with_the_window_of_the_size(self):
        body = translate_to_solr_json_dsl(dict(self.HYBRID, search_pipeline=self.RRF), strict=True)
        self.assertEqual(body["params"], {"combiner": True, "combiner.algorithm": "rrf", "combiner.rrf.k": 40,
                                          "combiner.query": ["q0", "q1"], "shards.rows": 20})
        self.assertEqual(body["limit"], 20)
        self.assertEqual(body["queries"]["q0"], {"lucene": {"query": "text:(science projects\\?)"}})
        self.assertEqual(body["queries"]["q1"], "{!knn_text_to_vector model=text-to-vector f=passage_embedding topK=20}science projects?")
        self.assertNotIn("query", body)

    def test_the_pipeline_a_request_names_is_the_one_the_workload_created(self):
        set_search_pipelines({"p": self.RRF})
        try:
            body = translate_to_solr_json_dsl(self.HYBRID, strict=True, search_pipeline="p")
            self.assertEqual(body["params"]["combiner.rrf.k"], 40)
            with self.assertRaises(UntranslatableError):
                translate_to_solr_json_dsl(self.HYBRID, strict=True, search_pipeline="other")
        finally:
            set_search_pipelines({})

    def test_a_normalisation_pipeline_is_not_translated(self):
        with self.assertRaises(UntranslatableError) as caught:
            translate_to_solr_json_dsl(dict(self.HYBRID, search_pipeline=self.MIN_MAX), strict=True)
        self.assertIn("normalization-processor", str(caught.exception))

    def test_a_query_with_an_option_is_not_translated(self):
        body = json.loads(json.dumps(self.HYBRID))
        body["query"]["hybrid"]["queries"][0]["match"]["text"]["analyzer"] = "keyword"
        with self.assertRaises(UntranslatableError):
            translate_to_solr_json_dsl(dict(body, search_pipeline=self.RRF), strict=True)

    def test_fuzziness_slop_and_boost_are_carried(self):
        body = json.loads(json.dumps(self.HYBRID))
        body["query"]["hybrid"]["queries"][:1] = [
            {"match_phrase": {"text": {"query": "best science", "boost": 3.0, "slop": 2}}},
            {"match": {"text": {"query": "best sciense projcts of", "operator": "or", "fuzziness": "AUTO", "boost": 2.0}}}]
        translated = translate_to_solr_json_dsl(dict(body, search_pipeline=self.RRF), strict=True)
        self.assertEqual(translated["queries"]["q0"], {"lucene": {"query": 'text:"best science"~2^3.0'}})
        self.assertEqual(translated["queries"]["q1"], {"lucene": {"query": "text:(best~1 sciense~2 projcts~2 of)^2.0"}})

    def test_a_hybrid_query_with_no_pipeline_is_not_translated(self):
        with self.assertRaises(UntranslatableError):
            translate_to_solr_json_dsl(self.HYBRID, strict=True)

    def test_the_config_set_of_a_workload_with_a_hybrid_query_runs_the_combiner(self):
        config = convert_module._minimal_solrconfig(combiner=True)
        self.assertIn('<searchComponent class="solr.CombinedQueryComponent" name="combined_query"/>', config)
        self.assertIn('name="/query" class="solr.CombinedQuerySearchHandler"', config)
        self.assertIn('name="/query" class="solr.SearchHandler"', convert_module._minimal_solrconfig())

    def test_the_default_procedure_of_a_workload_that_names_none_is_the_preferred_one(self):
        src, dst = tempfile.mkdtemp(), os.path.join(tempfile.mkdtemp(), "neural_search")
        src = os.path.join(src, "neural_search")
        os.makedirs(os.path.join(src, "test_procedures"))
        with open(os.path.join(src, "workload.json"), "w", encoding="utf-8") as f:
            f.write('{% import "benchmark.helpers" as benchmark with context %}\n{"version": 2, "indices": [], "corpora": [],\n'
                    ' "operations": [{"name": "o", "operation-type": "search", "index": "i", "body": {"query": {"match_all": {}}}}],\n'
                    ' "test_procedures": [{{ benchmark.collect(parts="test_procedures/*.json") }}]}\n')
        for name in ("a_hybrid", "b_semantic"):
            with open(os.path.join(src, "test_procedures", name + ".json"), "w", encoding="utf-8") as f:
                procedure = {"a_hybrid": "hybrid-search", "b_semantic": "semantic-search"}[name]
                f.write('{"name": "%s", "default": false, "schedule": [{"operation": "o"}]}' % procedure)
        convert_opensearch_workload(src, dst)
        with open(os.path.join(dst, "test_procedures", "b_semantic.json"), encoding="utf-8") as f:
            self.assertIn('"default": true', f.read())
        with open(os.path.join(dst, "test_procedures", "a_hybrid.json"), encoding="utf-8") as f:
            self.assertIn('"default": false', f.read())


class TestVectorsearchIndexSettings(unittest.TestCase):
    """The index-settings procedure puts Solr's own keys to the Config API of the collection, as a set-property command."""

    def test_the_put_to_settings_becomes_a_config_api_set_property(self):
        task = {"operation": {"name": "put-index-settings", "operation-type": "raw-request", "method": "PUT",
                              "path": "/{{ target_index_name | default('target_index') }}/_settings",
                              "body": "BODY"}}
        procedure = json.dumps([{"name": "index-settings", "default": False, "schedule": [task]}]).replace(
            '"BODY"', "{{ index_settings | default({}) | tojson }}")
        with tempfile.TemporaryDirectory() as tmpdir, tempfile.TemporaryDirectory() as dst:
            src = os.path.join(tmpdir, "vectorsearch")
            os.makedirs(os.path.join(src, "test_procedures"))
            with open(os.path.join(src, "workload.json"), "w") as f:
                json.dump({"indices": [], "challenges": []}, f)
            with open(os.path.join(src, "test_procedures", "default.json"), "w") as f:
                f.write(procedure)
            convert_opensearch_workload(src, dst, {})
            with open(os.path.join(dst, "test_procedures", "default.json")) as f:
                text = f.read()
        self.assertIn('"method": "POST"', text)
        self.assertIn("/solr/{{ target_index_name | default('target_index') }}/config", text)
        self.assertIn('"set-property": {{ index_settings | default({}) | tojson }}', text)
        self.assertNotIn("_settings\"", text)
        self.assertNotIn("PUT index_settings", text)


class TestVectorsearchFilterPercentageLoop(unittest.TestCase):
    """A loop over a parameter of the run stays a loop in the fragment, and the comma that joined it to a left-out task goes."""

    FRAGMENT = (
        '{"name": "warmup-indices", "operation": "warmup-indices", "index": "t"}\n'
        '{%- for pct in filter_percentages | default([]) %},\n'
        '{"operation": {"name": "prod-queries-{{ pct }}", "operation-type": "vector-search", "index": "t", "k": 5, '
        '"filter_body": {"term": {"filter{{ pct }}": "true"}}, "filter_percentage": "{{ pct }}"}, "clients": 1}\n'
        '{%- endfor %}\n')

    def _convert(self, params):
        with tempfile.TemporaryDirectory() as tmpdir, tempfile.TemporaryDirectory() as dst:
            src = os.path.join(tmpdir, "vectorsearch")
            os.makedirs(os.path.join(src, "test_procedures", "common"))
            with open(os.path.join(src, "workload.json"), "w") as f:
                json.dump({"indices": [], "operations": [{"name": "warmup-indices", "operation-type": "warmup-indices"}], "challenges": []}, f)
            with open(os.path.join(src, "test_procedures", "common", "sweep.json"), "w") as f:
                f.write(self.FRAGMENT)
            with open(os.path.join(src, "test_procedures", "default.json"), "w") as f:
                f.write(json.dumps([{"name": "sweep", "default": False, "schedule": ["BENCH"]}]).replace(
                    '"BENCH"', '{{ benchmark.collect(parts="common/sweep.json") }}'))
            convert_opensearch_workload(src, dst, params)
            with open(os.path.join(dst, "test_procedures", "common", "sweep.json")) as f:
                return f.read()

    def test_the_loop_is_kept_for_the_run(self):
        text = self._convert({"filter_percentages": ["1pct", "10pct"], "k": 5})
        self.assertIn("for pct in filter_percentages", text)
        self.assertEqual(text.count("prod-queries-"), 1)
        self.assertNotIn("raw", text)

    def test_the_comma_before_the_loop_goes_with_the_task_that_was_left_out(self):
        with tempfile.TemporaryDirectory() as out:
            os.makedirs(os.path.join(out, "test_procedures", "common"))
            path = os.path.join(out, "test_procedures", "common", "sweep.json")
            with open(path, "w") as f:
                f.write("\n{%- for pct in filter_percentages | default([]) %},\n{\"operation\": {}}\n{%- endfor %}\n")
            convert_module._open_loop_comma(out)
            with open(path) as f:
                text = f.read()
        self.assertEqual(text.split("%}")[0] + "%}", "\n{%- for pct in filter_percentages | default([]) %}")
        self.assertTrue(text.split("\n", 1)[1].startswith("{%- for pct in filter_percentages | default([]) %}{% if not loop.first %},{% endif %}"))
        # a loop that follows a task in the same fragment keeps its comma
        with tempfile.TemporaryDirectory() as out:
            os.makedirs(os.path.join(out, "test_procedures"))
            path = os.path.join(out, "test_procedures", "p.json")
            keep = '{"a": 1}\n{%- for pct in x %},\n{"b": 2}\n{%- endfor %}\n'
            with open(path, "w") as f:
                f.write(keep)
            convert_module._open_loop_comma(out)
            with open(path) as f:
                self.assertEqual(f.read(), keep)

    def test_a_procedure_collects_the_loop_only_when_there_is_a_list(self):
        with tempfile.TemporaryDirectory() as out:
            os.makedirs(os.path.join(out, "test_procedures", "common"))
            with open(os.path.join(out, "test_procedures", "common", "sweep.json"), "w") as f:
                f.write("\n{%- for pct in filter_percentages | default([]) %},\n{\"operation\": {}}\n{%- endfor %}\n")
            path = os.path.join(out, "test_procedures", "default.json")
            with open(path, "w") as f:
                f.write('[{"name": "a", "schedule": [{{ benchmark.collect(parts="common/other.json") }},\n'
                        '  {{ benchmark.collect(parts="common/sweep.json") }}]},\n'
                        ' {"name": "b", "schedule": [{{ benchmark.collect(parts="common/sweep.json") }}]}]')
            convert_module._open_loop_comma(out)
            with open(path) as f:
                text = f.read()
        self.assertIn('{% if filter_percentages %},\n  {{ benchmark.collect(parts="common/sweep.json") }}{% endif %}]', text)
        self.assertIn('"schedule": [{% if filter_percentages %}{{ benchmark.collect(parts="common/sweep.json") }}{% endif %}]', text)
        self.assertIn('{{ benchmark.collect(parts="common/other.json") }}', text)

    def test_a_procedure_with_nothing_but_the_loop_is_dropped_with_no_list(self):
        with tempfile.TemporaryDirectory() as out:
            os.makedirs(os.path.join(out, "test_procedures", "common"))
            with open(os.path.join(out, "test_procedures", "common", "sweep.json"), "w") as f:
                f.write("\n{%- for pct in filter_percentages | default([]) %},\n{\"operation\": {}}\n{%- endfor %}\n")
            path = os.path.join(out, "test_procedures", "default.json")
            with open(path, "w") as f:
                f.write('[{"name": "only", "schedule": [\n  {{ benchmark.collect(parts="common/sweep.json") }}\n  ]},\n {"name": "next", "schedule": [{"operation": "x"}]}]')
            convert_module._open_loop_comma(out)
            with open(path) as f:
                text = f.read()
        self.assertTrue(text.startswith('[{% if filter_percentages %}{"name": "only"'), text)
        self.assertIn('{% endif %}\n {"name": "next"', text)
