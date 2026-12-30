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

"""Unit tests of the converter: setup parts."""

import json
import jinja2
import os
import re
import tempfile
import unittest
from solrorbit.conversion import expressions as expressions_module
from solrorbit.conversion import leave_out as leave_out_module
from solrorbit.conversion import parts as parts_module
from solrorbit.conversion import renames as renames_module
from solrorbit.conversion import setup_steps as setup_steps_module
from solrorbit.conversion import state as state_module
from solrorbit.conversion import renames
from solrorbit.conversion.leave_out import remove_excluded_tasks
from solrorbit.conversion.operations import (
    _convert_merge_wait,
    _convert_merge_wait_text,
    convert_operations_text,
    convert_operation,
)
from solrorbit.conversion.state import excluded_operations
from solrorbit.conversion.workload_converter import (
    convert_opensearch_workload,
)
# the fixtures of this module, which pytest and unittest find by name
from .support import setUpModule, tearDownModule  # noqa: F401
from .support import temp_dir, _PREFIX_EXPRESSION


class TestRenameReachesOnlyReferences(unittest.TestCase):
    def _rename(self, files, renames):
        from solrorbit.conversion.renames import rename_operation_references
        with tempfile.TemporaryDirectory() as tmp:
            for name, text in files.items():
                with open(os.path.join(tmp, name), "w") as f:
                    f.write(text)
            rename_operation_references(tmp, renames)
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
        from solrorbit.conversion.setup_steps import setup_in_place
        tasks = [{"operation": "refresh", "index": "a"}, {"operation": {"operation-type": "refresh", "index": "b"}}]
        setup_in_place(tasks)
        self.assertEqual({"operation": "commit", "collection": "a"}, tasks[0])
        self.assertEqual({"operation": {"operation-type": "commit", "collection": "b"}}, tasks[1])
    def test_a_create_index_written_out_in_a_procedure_becomes_the_create_collection_step(self):
        saved = dict(state_module.conversion_setup)
        state_module.conversion_setup.update(collection="w", shards=1, replicas=0, sorted=False)
        try:
            tasks = [{"operation": {"operation-type": "create-index", "settings": "__J_0__"}},
                     {"operation": {"operation-type": "create-index", "index": "other", "settings": {"index.codec": "x"}}},
                     {"operation": {"operation-type": "create-index", "mappings": {}}}]
            setup_steps_module.setup_in_place(tasks)
            self.assertEqual("create-collection", tasks[0]["operation"]["operation-type"])
            self.assertEqual("w", tasks[0]["operation"]["collection"])
            self.assertNotIn("settings", tasks[0]["operation"])
            self.assertEqual("other", tasks[1]["operation"]["collection"])
            self.assertEqual("create-index", tasks[2]["operation"]["operation-type"])  # an option it cannot carry is left for the conversion to refuse
        finally:
            state_module.conversion_setup.clear()
            state_module.conversion_setup.update(saved)


    def test_a_cluster_health_task_in_a_folder_of_parts_is_written_as_the_cluster_state_read_under_its_own_name(self):
        import tempfile
        with tempfile.TemporaryDirectory() as out:
            folder = os.path.join(out, "test_procedures", "common")
            os.makedirs(folder)
            part = os.path.join(folder, "create.json")
            with open(part, "w", encoding="utf-8") as f:
                f.write('{"name": "check-cluster-health-before-index-creation", "operation": {"operation-type": "cluster-health", '
                        '"index": "w", "request-params": {"wait_for_status": "{{cluster_health | default(\'green\')}}"}}}')
            issues = []
            parts_module.write_workloads_tasks(out, issues)
            written = open(part, encoding="utf-8").read()
            self.assertIn('"name": "check-cluster-health-before-index-creation"', written)
            self.assertIn('"operation-type": "raw-request"', written)
            self.assertNotIn("cluster-health\"", written.replace("check-cluster-health-before-index-creation", ""))


    def test_a_parameter_file_that_sets_a_switch_solr_does_not_have_is_left_out(self):
        import tempfile
        with tempfile.TemporaryDirectory() as out:
            folder = os.path.join(out, "params")
            os.makedirs(folder)
            for name, content in (("with_switch.json", '{"number_of_shards": 6, "concurrent_segment_search_enabled": "true"}'),
                                  ("plain.json", '{"search_clients": 8}'), ("not_json.json", "{")):
                with open(os.path.join(folder, name), "w", encoding="utf-8") as f:
                    f.write(content)
            skipped = []
            leave_out_module.leave_out_parameter_files_without_counterpart(out, skipped)
            self.assertEqual(["not_json.json", "plain.json"], sorted(os.listdir(folder)))
            self.assertEqual(1, len(skipped))
            self.assertIn("params/with_switch.json", skipped[0])
            self.assertIn("concurrent_segment_search_enabled", skipped[0])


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


class TestAWorkloadWhoseEveryProcedureIsLeftOutKeepsTheLoad(unittest.TestCase):
    def _workload(self, src, second_procedure=False):
        os.makedirs(os.path.join(src, "test_procedures", "ppl"))
        os.makedirs(os.path.join(src, "common_operations"))
        with open(os.path.join(src, "common_operations", "setup.json"), "w") as f:
            f.write('{"operation": "load"}')
        with open(os.path.join(src, "workload.json"), "w") as f:
            f.write('{"version": 2, "indices": [], "operations": [{"name": "load", "operation-type": "search", "body": {"query": {"match_all": {}}}},'
                    '{"name": "ppl-a", "operation-type": "raw-request", "path": "/_plugins/_ppl", "method": "POST", "body": {"query": "source = c | eval y = 1"}}],'
                    ' "test_procedures": [{{ benchmark.collect(parts="test_procedures/*.json") }}]}')
        text = ('{"name": "ppl-only", "description": "Loads the corpus and runs PPL queries", "default": true, "schedule": ['
                '{% with a=1 %} {{ benchmark.collect(parts="../common_operations/setup.json") }}, {% endwith %}'
                ' {{ benchmark.collect(parts="ppl/ppl-schedule.json") }}]}')
        if second_procedure:
            text += ',\n{"name": "load-only", "schedule": [{"operation": "load"}]}'
        with open(os.path.join(src, "test_procedures", "default.json"), "w") as f:
            f.write(text)
        with open(os.path.join(src, "test_procedures", "ppl", "ppl-schedule.json"), "w") as f:
            f.write('{"operation": "ppl-a"}')

    def test_the_procedure_stays_with_its_load_and_says_its_tasks_are_gone(self):
        with tempfile.TemporaryDirectory() as src, tempfile.TemporaryDirectory() as dst:
            self._workload(src)
            result = convert_opensearch_workload(src, dst)
            with open(os.path.join(dst, "test_procedures", "default.json")) as f:
                text = f.read()
            procedure = json.loads(re.sub(r"\{%.*?%\}", "", re.sub(r"\{\{.*?\}\}", "{}", text)))
            self.assertEqual("ppl-only", procedure["name"])
            self.assertTrue(procedure["default"])
            self.assertEqual([{}], procedure["schedule"])
            self.assertTrue(procedure["description"].startswith("Loads the corpus and runs PPL queries. Tasks that run an operation left out"))
            self.assertNotIn("ppl-schedule.json", text)
            self.assertFalse(os.path.exists(os.path.join(dst, "test_procedures", "ppl")))
            self.assertTrue(any("ppl/ppl-schedule.json" in i and "keep other tasks" in i for i in result["issues"]), result["issues"])

    def test_with_another_procedure_left_it_goes_as_before(self):
        with tempfile.TemporaryDirectory() as src, tempfile.TemporaryDirectory() as dst:
            self._workload(src, second_procedure=True)
            convert_opensearch_workload(src, dst)
            with open(os.path.join(dst, "test_procedures", "default.json")) as f:
                text = f.read()
            self.assertNotIn("ppl-only", text)
            self.assertIn('"name": "load-only"', text)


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
        convert_operation(op, [], [], "", "")
        self.assertEqual("index-stats", op["operation-type"])

    def test_convert_operation_leaves_another_condition_path_alone(self):
        op = self._osb_merge_wait()
        op["condition"]["path"] = "_all.total.docs.count"
        convert_operation(op, [], [], "", "")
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
        from solrorbit.conversion.jinja_text import resolve_version_conditions
        version = "distribution_version.split('.') | map('int') | list"
        text = ('{"field": "@timestamp",\n'
                '{% if ' + version + ' < "6.0.0".split(\'.\') | map(\'int\') | list or ' + version
                + ' >= "7.0.0".split(\'.\') | map(\'int\') | list %}\n"calendar_interval": "hour"\n'
                '{% else %}\n"interval": "hour"\n{% endif %}}')
        resolved = resolve_version_conditions(text)
        self.assertEqual({"field": "@timestamp", "calendar_interval": "hour"}, json.loads(resolved))

    def test_a_block_that_is_not_about_the_version_or_holds_another_block_is_left_alone(self):
        from solrorbit.conversion.jinja_text import resolve_version_conditions
        for text in ("{% if use_zstd %}a{% else %}b{% endif %}",
                     "{% if distribution_version == '1' %}{% if x %}a{% endif %}{% endif %}"):
            self.assertEqual(text, resolve_version_conditions(text))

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
        convert_operation(op, issues, [], "", "")
        self.assertEqual({"operation-type": "create-collection"}, op)
        self.assertEqual(1, len(issues))

    def test_create_index_without_settings_is_left_alone(self):
        issues = []
        op = {"operation-type": "create-index"}
        convert_operation(op, issues, [], "", "")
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
        out = convert_operations_text(self.PROCEDURE, [], skipped)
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
        out = convert_operations_text(self.PROCEDURE, [], [])
        procedure = json.loads(jinja2.Template(out).render())
        self.assertEqual(["create-collection", "cluster-health", "bulk-index", "optimize"],
                         [t["operation"]["operation-type"] for t in procedure["schedule"]])

    def test_removing_the_last_task_takes_the_comma_before_it(self):
        text = '{"schedule": [\n  {"operation": {"operation-type": "bulk"}},\n  {"operation": {"operation-type": "put-settings"}}\n]}'
        out = convert_operations_text(text, [], [])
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
            for rel in ("common_operations/delete_collection.json", "common_operations/create_collection.json", "test_procedures/default.json"):
                with open(os.path.join(dst, rel)) as f:
                    out[rel] = f.read()
            return out, result["issues"]

    def test_setup_steps_name_the_collection_as_solr_orbit_workloads_does(self):
        out, issues = self._convert_with_setup_steps(
            ["c"], '{"settings": {"index.number_of_shards": {{number_of_shards | default(5)}}, '
                   '"index.number_of_replicas": {{number_of_replicas | default(1)}}}}')
        delete = json.loads(out["common_operations/delete_collection.json"])["operation"]
        self.assertEqual({"operation-type": "delete-collection", "collection": "{{ collection_name | default('c') }}",
                          "delete-configset": True, "ignore-missing": True}, delete)
        create = out["common_operations/create_collection.json"]
        self.assertIn('"collection": "{{ collection_name | default(\'c\') }}"', create)
        self.assertIn('"configset-path": "configsets/c"', create)
        self.assertIn('"num-shards": {{ num_shards | default(1) }}', create)
        self.assertIn('"replication-factor": {{ replication_factor | default(2) }}', create)
        self.assertNotIn("settings", create)
        self.assertIn('"operation": {"operation-type": "commit", "collection": "{{ collection_name | default(\'c\') }}"}', out["test_procedures/default.json"])
        self.assertTrue(any("defaults number_of_shards to 5" in i for i in issues), issues)

    def test_no_replicas_upstream_is_a_replication_factor_of_one(self):
        out, issues = self._convert_with_setup_steps(
            ["c"], '{"settings": {"index.number_of_shards": 1, "index.number_of_replicas": 0}}')
        self.assertIn('"replication-factor": {{ replication_factor | default(1) }}', out["common_operations/create_collection.json"])
        self.assertFalse(any("number_of_shards" in i for i in issues), issues)

    def test_every_token_restore_writes_a_raw_expression_unquoted(self):
        from solrorbit.conversion.jinja_text import jinja_restore, jinja_raw
        self.assertEqual('{"n": {{ x | default(1) }}}', jinja_restore(json.dumps({"n": jinja_raw("{{ x | default(1) }}")}), []))


    def test_the_task_named_after_a_refresh_is_named_after_a_commit(self):
        out, _ = self._convert_with_setup_steps(["c"], '{"settings": {}}')
        self.assertIn('"name": "commit-after-index"', out["test_procedures/default.json"])

    def test_a_task_is_renamed_because_its_operation_is_a_refresh(self):
        from solrorbit.conversion.setup_steps import setup_in_place, setup_text
        steps = [{"name": "refresh-after-index", "operation": {"operation-type": "refresh", "collection": "c"}},
                 {"name": "refresh-after-merge", "operation": "refresh"},
                 {"name": "refresh-after-index", "operation": "force-merge"}]
        for text in (json.dumps(steps), json.dumps(steps, separators=(",", ":"))):
            out = setup_text(text)
            self.assertIn('commit-after-index', out)
            self.assertEqual(1, out.count("refresh-after-index"), out)
            self.assertNotIn('"operation-type": "refresh"', out.replace('":"', '": "'))
        setup_in_place(steps)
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
        deletes = json.loads("[" + out["common_operations/delete_collection.json"] + "]")
        self.assertEqual(
            [{"name": "delete-collection-" + c,
              "operation": {"operation-type": "delete-collection", "collection": c, "delete-configset": True,
                            "ignore-missing": True}} for c in ("a", "b")], deletes)
        creates = out["common_operations/create_collection.json"]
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
        from solrorbit.conversion.renames import rename_test_procedures
        with tempfile.TemporaryDirectory() as out:
            for name, text in files.items():
                with open(os.path.join(out, name), "w", encoding="utf-8") as f:
                    f.write(text)
            rename_test_procedures(out, {"significant-text": "relatedness"})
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


class TestWorkloadsParts(unittest.TestCase):
    """The cluster-health and force-merge parts of a converted workload are written for Solr."""

    def _write(self, files):
        out = temp_dir()
        os.makedirs(os.path.join(out, "common_operations"))
        for name, text in files.items():
            with open(os.path.join(out, "common_operations", name), "w", encoding="utf-8") as f:
                f.write(text)
        issues = []
        parts_module.write_workloads_parts(out, issues)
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
            with open(os.path.join(dst, "common_operations", "optimize.json")) as f:
                self.assertNotIn("wait-for-merges", f.read())

    def test_a_part_that_is_not_the_converted_upstream_one_is_left_alone(self):
        text = '{"name": "mine", "operation": {"operation-type": "raw-request", "method": "GET", "path": "/x"}}'
        read, issues = self._write({"check_cluster_health.json": text, "force_merge.json": text})
        self.assertEqual({"check_cluster_health.json": text, "force_merge.json": text}, read)
        self.assertEqual([], issues)

    def test_a_workload_without_shared_parts_is_left_alone(self):
        out = temp_dir()
        parts_module.write_workloads_parts(out, [])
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
        out = temp_dir()
        os.makedirs(os.path.join(out, "test_procedures"))
        with open(os.path.join(out, "test_procedures", "default.json"), "w", encoding="utf-8") as f:
            f.write(text)
        issues = []
        parts_module.write_workloads_tasks(out, issues)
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
        src, dst = temp_dir(), temp_dir()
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

    def test_a_whole_conversion_gives_the_optimize_the_longer_timeout(self):
        src, dst = temp_dir(), temp_dir()
        with open(os.path.join(src, "workload.json"), "w") as f:
            json.dump({"indices": [{"name": "c"}], "operations": [], "challenges": []}, f)
        os.makedirs(os.path.join(src, "test_procedures"))
        with open(os.path.join(src, "test_procedures", "default.json"), "w") as f:
            f.write('{"name": "default", "schedule": [\n'
                    '  {"operation": {"operation-type": "force-merge", "request-timeout": {{ request_timeout | default(60) }}}}\n]}')
        convert_opensearch_workload(src, dst)
        with open(os.path.join(dst, "test_procedures", "default.json")) as f:
            self.assertIn("{{ optimize_timeout | default(request_timeout | default(600)) | tojson }}", f.read())

    def test_a_procedure_with_none_of_them_is_untouched(self):
        text = '[{"name": "p", "schedule": [{"name": "keep", "operation": {"operation-type": "search"}}]}]'
        converted, issues = self._convert(text)
        self.assertEqual(text, converted)
        self.assertEqual([], issues)


    def test_vectorsearch_keeps_the_procedures_whose_parameter_source_and_scheduler_it_carries(self):
        # corpus-search and the random-vector procedures need parameter sources and shaped-search a scheduler, all registered by the workload of Solr; train-test is not carried
        root = temp_dir()
        src, dst = os.path.join(root, "vectorsearch"), temp_dir()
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


class TestVariantsAndOptimizeTimeout(unittest.TestCase):
    def setUp(self):
        from solrorbit.conversion import workload_converter as wc
        self.wc = wc
        self.out = temp_dir()
        self.addCleanup(__import__("shutil").rmtree, self.out)

    def tearDown(self):
        state_module.conversion_setup["collection"] = None
        state_module.expression_functions.clear()
        state_module.declared_collections.clear()

    def _write(self, path, text):
        full = os.path.join(self.out, path)
        os.makedirs(os.path.dirname(full), exist_ok=True)
        with open(full, "w", encoding="utf-8") as f:
            f.write(text)

    def _read(self, path):
        with open(os.path.join(self.out, path), encoding="utf-8") as f:
            return f.read()

    def test_the_variants_of_the_config_set_register_the_expression_functions(self):
        for name in ("w", "w_sorted", "w_fast", "w_fast_2", "w_other"):
            self._write(f"configsets/{name}/solrconfig.xml", "<config>\n</config>\n")
            self._write(f"configsets/{name}/schema.xml", "<schema>\n  <!-- Unique Key -->\n</schema>\n")
        state_module.conversion_setup["collection"] = "w"
        state_module.expression_functions["custom_func_x"] = ("abs($1)", ["a"])
        expressions_module.add_expressions_to_configset(self.out)
        for name in ("w", "w_sorted", "w_fast", "w_fast_2"):
            self.assertIn('name="custom_func_x"', self._read(f"configsets/{name}/solrconfig.xml"), name)
        # a config set of another collection that only starts alike is not a variant
        self.assertNotIn("custom_func_x", self._read("configsets/w_other/solrconfig.xml"))

    def test_the_source_of_a_streaming_expression_takes_the_collection_name(self):
        self._write("test_procedures/default.json", '{"expression": "update(t,select(search(w,q=\\"*:*\\"),search(w2,q=1)))"}')
        state_module.declared_collections.append("w")
        renames_module.parameterise_collection_name(self.out)
        text = self._read("test_procedures/default.json")
        self.assertIn("search({{ collection_name | default('w') }},q=", text)
        self.assertIn("search(w2,", text)

    def test_an_optimize_with_the_default_of_60_seconds_gets_600_and_a_longer_one_keeps_its_number(self):
        self._write("common_operations/optimize.json", parts_module._OPTIMIZE_PART)
        self._write("operations/default.json",
                    '{"operation-type": "optimize", "request-timeout": 7200}\n'
                    '{"operation-type": "search", "request-timeout": {{ request_timeout | default(60) | tojson }}}\n')
        parts_module.lengthen_optimize_timeout(self.out)
        self.assertIn("{{ optimize_timeout | default(request_timeout | default(600)) | tojson }}",
                      self._read("common_operations/optimize.json"))
        operations = self._read("operations/default.json")
        self.assertIn('"operation-type": "optimize", "request-timeout": {{ optimize_timeout | default(request_timeout | default(7200)) | tojson }}',
                      operations)
        # the timeout of another operation is not the optimize's
        self.assertIn('"operation-type": "search", "request-timeout": {{ request_timeout | default(60) | tojson }}', operations)

    def test_every_spelling_of_an_optimize_timeout_ends_in_one_parameter_chain(self):
        chain = "{{ optimize_timeout | default(request_timeout | default(%s)) | tojson }}"
        self._write("operations/default.json",
                    '{"operation-type": "optimize", "collection": "c", "request-timeout": 7200, "max-segments": 1}\n'
                    '{"operation-type": "optimize", "request-timeout": {{ request_timeout | default(7200) | tojson }}}\n'
                    '{"operation-type": "optimize", "request-timeout": {{ request_timeout | default(60) }}}\n'
                    '{"operation-type": "optimize", "request-timeout": {{ target_index_force_merge_timeout | default(7200) }},\n'
                    '"x": 1}\n'
                    '{"operation-type": "optimize", "request-timeout": 3600}\n')
        parts_module.lengthen_optimize_timeout(self.out)
        lines = self._read("operations/default.json").split("\n")
        self.assertIn('"request-timeout": ' + chain % 7200 + ', "max-segments": 1}', lines[0])
        self.assertIn('"request-timeout": ' + chain % 7200 + "}", lines[1])
        self.assertIn('"request-timeout": ' + chain % 600 + "}", lines[2])
        self.assertIn('"request-timeout": {{ optimize_timeout | default(target_index_force_merge_timeout | default(request_timeout | default(7200))) '
                      '| tojson }},', lines[3])
        self.assertIn('"request-timeout": ' + chain % 3600 + "}", lines[5])

    def test_the_rewrite_of_an_optimize_timeout_is_done_once(self):
        source = ('{"operation-type": "optimize", "request-timeout": 7200}\n'
                  '{"operation-type": "optimize", "request-timeout": {{ request_timeout | default(60) }}}\n'
                  '{"operation-type": "optimize", "request-timeout": {{ target_index_force_merge_timeout | default(7200) }}}\n')
        self._write("operations/default.json", source)
        parts_module.lengthen_optimize_timeout(self.out)
        once = self._read("operations/default.json")
        # the first run rewrote all three (a literal is not left as it was) and put one chain in each, not a chain in a chain
        self.assertNotEqual(source, once)
        self.assertEqual(3, once.count("optimize_timeout | default("))
        self.assertEqual(3, once.count("request_timeout | default("))
        parts_module.lengthen_optimize_timeout(self.out)
        self.assertEqual(once, self._read("operations/default.json"))

    def test_a_timeout_that_is_not_an_optimizes_is_left_as_it_is(self):
        text = ('{"operation-type": "search", "request-timeout": 1800}\n'
                '{"operation-type": "streaming-expression", "request-timeout": {{ transform_timeout | default(1800) | tojson }}}\n')
        self._write("operations/default.json", text)
        parts_module.lengthen_optimize_timeout(self.out)
        self.assertEqual(text, self._read("operations/default.json"))


class TestTasksCutFromTheTextOfAProcedure(unittest.TestCase):
    def test_the_comma_before_the_closing_bracket_goes_when_the_last_tasks_do(self):
        from solrorbit.conversion.jinja_text import without_trailing_commas
        from solrorbit.conversion.operations import convert_operations_text
        excluded_operations.clear()
        text = ('{"name": "t", "schedule": [\n {% with a=1 %}\n {{ benchmark.collect(parts="setup.json") }},\n {% endwith %}\n'
                ' {"name": "x", "operation": {"operation-type": "create-transform", "id": "t"}}\n ]}')
        converted = convert_operations_text(text, [], [])
        self.assertNotIn("create-transform", converted)
        self.assertEqual(converted, without_trailing_commas(converted))   # nothing is left to remove
        self.assertNotRegex(converted, r",\s*(\{%[^%]*%\}\s*)*\]")


class TestBareStepsOverSeveralCollections(unittest.TestCase):
    """A commit, optimize or wait-for-merges that names no collection acts on one of them in Solr: one task for each."""

    def setUp(self):
        state_module.declared_collections[:] = ["a", "b"]

    def tearDown(self):
        state_module.declared_collections[:] = []

    def test_a_named_commit_is_one_task_per_collection(self):
        out = setup_steps_module._per_collection_tasks('[{"name": "commit-after-index", "operation": "commit"}]')
        tasks = json.loads(out)
        self.assertEqual(["commit-after-index-a", "commit-after-index-b"], [t["name"] for t in tasks])
        self.assertEqual([{"operation-type": "commit", "collection": c} for c in ("a", "b")], [t["operation"] for t in tasks])

    def test_an_optimize_with_a_template_condition_and_no_name_gets_one(self):
        text = '{"operation": {"operation-type": "optimize"{% if m is defined %}, "max-segments": {{ m }}{% endif %}}}'
        out = setup_steps_module._per_collection_tasks(text)
        self.assertEqual(2, out.count("{% if m is defined %}"))
        self.assertIn('"name": "optimize-a"', out)
        self.assertIn('"operation-type": "optimize", "collection": "b"', out)

    def test_wait_for_merges_keeps_its_other_keys(self):
        text = ('{"name": "wait", "operation": {"operation-type": "wait-for-merges", "retry-wait-period": 2.0, '
                '"include-in-reporting": false}}')
        tasks = json.loads("[" + setup_steps_module._per_collection_tasks(text) + "]")
        self.assertEqual({"operation-type": "wait-for-merges", "collection": "b", "retry-wait-period": 2.0,
                          "include-in-reporting": False}, tasks[1]["operation"])

    def test_a_step_that_names_its_collection_and_other_operations_are_left_alone(self):
        text = ('[{"name": "x", "operation": {"operation-type": "commit", "collection": "a"}}, '
                '{"name": "q", "operation": "match-all"}]')
        self.assertEqual(text, setup_steps_module._per_collection_tasks(text))

    def test_one_collection_changes_nothing(self):
        state_module.declared_collections[:] = ["a"]
        text = '[{"name": "c", "operation": "commit"}]'
        self.assertEqual(text, setup_steps_module._per_collection_tasks(text))


class TestCollectionOnlyAReindexFilled(unittest.TestCase):
    """http_logs declares ``reindexed-logs`` for the reindex alone; only the procedure of the reindex creates it, otherwise an empty
    collection would be created, committed, merged and given a sorted config set in every procedure."""

    def _convert(self, name):
        src = os.path.join(temp_dir(), name)
        os.makedirs(src)
        self.addCleanup(__import__("shutil").rmtree, os.path.dirname(src))
        with open(os.path.join(src, "workload.json"), "w") as f:
            f.write(json.dumps({
                "indices": [{"name": "logs-a"}, {"name": "reindexed-logs"}, {"name": "logs-b"}],
                "corpora": [{"name": "c", "documents": [{"target-index": "logs-a", "source-file": "a.json", "document-count": 1}]}],
                "schedule": [],
            }, indent=2))
        dst = temp_dir()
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


class TestCorpusTargetCollection(unittest.TestCase):
    """The loader reads ``target-collection`` in a corpus; a workload of several collections cannot load without it."""

    def _convert(self, workload_text):
        src, dst = temp_dir(), temp_dir()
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
        state_module.excluded_operations.clear()
        state_module.excluded_operations["gone"] = "no Solr translation"
        out = temp_dir()
        for name, text in self.FILES.items():
            path = os.path.join(out, "test_procedures", name)
            os.makedirs(os.path.dirname(path), exist_ok=True)
            with open(path, "w", encoding="utf-8") as f:
                f.write(text)
        issues = []
        remove_excluded_tasks(out, "w", issues)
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


class TestProceduresThatRunSqlNeedTheModule(unittest.TestCase):
    OPERATIONS = ('{"name": "q1", "operation-type": "raw-request", "path": "/_plugins/_ppl", "method": "POST", '
                  '"body": {"query": "source = c | stats count()"}},\n'
                  '{"name": "s1", "operation-type": "search", "body": {"query": {"match_all": {}}}}')
    PROCEDURES = ('{"name": "ppl", "description": "Runs PPL.", "default": true, "schedule": [{"operation": "q1"}]},\n'
                  '{"name": "dsl", "description": "Runs DSL.", "default": false, "schedule": [{"operation": "s1"}]}')

    def _convert(self, procedures=None):
        src, dst = temp_dir(), os.path.join(temp_dir(), "out")
        os.makedirs(os.path.join(src, "operations"))
        os.makedirs(os.path.join(src, "test_procedures"))
        files = {"workload.json": '{"version": 2, "description": "t", "indices": [{"name": "c"}], '
                                  '"operations": [{{ benchmark.collect(parts="operations/*.json") }}], '
                                  '"test_procedures": [{{ benchmark.collect(parts="test_procedures/*.json") }}]}',
                 "operations/o.json": self.OPERATIONS, "test_procedures/p.json": procedures or self.PROCEDURES}
        for name, text in files.items():
            with open(os.path.join(src, name), "w", encoding="utf-8") as f:
                f.write(text)
        result = convert_opensearch_workload(src, dst)
        with open(os.path.join(dst, "test_procedures", "p.json"), encoding="utf-8") as f:
            return f.read(), result

    def test_the_procedure_with_a_statement_is_not_the_default_and_says_what_it_needs(self):
        text, result = self._convert()
        sql_block = text[text.index('"name": "sql"'):text.index('"name": "dsl"')]
        self.assertIn("module sql", sql_block)
        self.assertIn('"default": false', sql_block)
        self.assertTrue(any("needs the module sql" in i for i in result["issues"]), result["issues"])

    def test_a_procedure_without_one_becomes_the_default(self):
        text, _ = self._convert()
        dsl_block = text[text.index('"name": "dsl"'):]
        self.assertIn('"default": true', dsl_block)
        self.assertNotIn("module sql", dsl_block)


class TestProcedureLeftOutForCalcite(unittest.TestCase):
    def test_big5_has_no_calcite_disabled_procedure_and_says_why(self):
        src, dst = os.path.join(temp_dir(), "big5"), os.path.join(temp_dir(), "out")
        os.makedirs(os.path.join(src, "operations"))
        os.makedirs(os.path.join(src, "test_procedures"))
        files = {"workload.json": '{"version": 2, "description": "t", "indices": [{"name": "c"}], '
                                  '"operations": [{{ benchmark.collect(parts="operations/*.json") }}], '
                                  '"test_procedures": [{{ benchmark.collect(parts="test_procedures/*.json") }}]}',
                 "operations/o.json": '{"name": "ppl-count", "operation-type": "raw-request", "path": "/_plugins/_ppl", '
                                      '"method": "POST", "body": {"query": "source = c | stats count()"}}',
                 "test_procedures/p.json": '{"name": "ppl", "default": true, "schedule": [{"operation": "ppl-count"}]},\n'
                                           '{"name": "ppl-calcite-disabled", "schedule": [{"operation": "ppl-count"}]}'}
        for name, text in files.items():
            with open(os.path.join(src, name), "w", encoding="utf-8") as f:
                f.write(text)
        convert_opensearch_workload(src, dst)
        with open(os.path.join(dst, "test_procedures", "p.json"), encoding="utf-8") as f:
            text = f.read()
        self.assertNotIn("calcite", text)
        self.assertIn('"name": "sql"', text)
        with open(os.path.join(dst, "CONVERTED.md"), encoding="utf-8") as f:
            marker = f.read()
        self.assertIn("removed procedure 'ppl-calcite-disabled'", marker)
        self.assertNotIn("procedure 'ppl-calcite-disabled' runs statements", marker)


class TestPplProcedureDescriptionsInSolrWords(unittest.TestCase):
    def test_the_description_does_not_ask_for_the_opensearch_plugin(self):
        src, dst = temp_dir(), os.path.join(temp_dir(), "out")
        os.makedirs(os.path.join(src, "operations"))
        os.makedirs(os.path.join(src, "test_procedures"))
        files = {"workload.json": '{"version": 2, "description": "t", "indices": [{"name": "c"}], '
                                  '"operations": [{{ benchmark.collect(parts="operations/*.json") }}], '
                                  '"test_procedures": [{{ benchmark.collect(parts="test_procedures/*.json") }}]}',
                 "operations/o.json": '{"name": "ppl-count", "operation-type": "raw-request", "path": "/_plugins/_ppl", '
                                      '"method": "POST", "body": {"query": "source = c | stats count()"}}',
                 "test_procedures/p.json": '{"name": "ppl", "description": "Indexes it and runs PPL (Piped Processing Language) queries. '
                                           'Requires the SQL plugin to be installed.", "default": true, "schedule": [{"operation": "ppl-count"}]}'}
        for name, text in files.items():
            with open(os.path.join(src, name), "w", encoding="utf-8") as f:
                f.write(text)
        convert_opensearch_workload(src, dst)
        with open(os.path.join(dst, "test_procedures", "p.json"), encoding="utf-8") as f:
            text = f.read()
        self.assertNotIn("SQL plugin", text)
        self.assertNotIn("Piped Processing", text)
        self.assertIn("written as Solr requests", text)

    def test_the_description_that_names_opensearch_ppl_queries_is_reworded_too(self):
        src, dst = temp_dir(), os.path.join(temp_dir(), "out")
        os.makedirs(os.path.join(src, "operations"))
        os.makedirs(os.path.join(src, "test_procedures"))
        files = {"workload.json": '{"version": 2, "description": "t", "indices": [{"name": "c"}], '
                                  '"operations": [{{ benchmark.collect(parts="operations/*.json") }}], '
                                  '"test_procedures": [{{ benchmark.collect(parts="test_procedures/*.json") }}]}',
                 "operations/o.json": '{"name": "ppl-count", "operation-type": "raw-request", "path": "/_plugins/_ppl", '
                                      '"method": "POST", "body": {"query": "source = c | stats count()"}}',
                 "test_procedures/p.json": '{"name": "ppl", "description": "Indexes it and runs OpenSearch PPL queries to benchmark it.", '
                                           '"default": true, "schedule": [{"operation": "ppl-count"}]}'}
        for name, text in files.items():
            with open(os.path.join(src, name), "w", encoding="utf-8") as f:
                f.write(text)
        convert_opensearch_workload(src, dst)
        with open(os.path.join(dst, "test_procedures", "p.json"), encoding="utf-8") as f:
            text = f.read()
        self.assertNotIn("OpenSearch PPL", text)
        self.assertIn("written as Solr requests", text)


class TestCollectionNameParameterInTheSetup(unittest.TestCase):
    def _convert(self, names):
        """A workload whose procedure deletes and creates through shared fragments inside a with-block that pins index_name, as the originals do."""
        with tempfile.TemporaryDirectory() as tmpdir, tempfile.TemporaryDirectory() as dst:
            shared = os.path.join(tmpdir, "common_operations")
            os.makedirs(shared)
            with open(os.path.join(shared, "delete_index.json"), "w") as f:
                f.write('{\n    "operation": "delete-index"\n}')
            with open(os.path.join(shared, "create_index.json"), "w") as f:
                f.write('{\n    "operation": {\n        "operation-type": "create-index"\n    }\n}')
            src = os.path.join(tmpdir, "w")
            os.makedirs(os.path.join(src, "test_procedures"))
            with open(os.path.join(src, "index.json"), "w") as f:
                f.write('{"settings": {}}')
            with open(os.path.join(src, "workload.json"), "w") as f:
                json.dump({"indices": [{"name": n, "body": "index.json"} for n in names], "corpora": [{"name": names[0], "documents": []}], "challenges": []}, f)
            with open(os.path.join(src, "test_procedures", "default.json"), "w") as f:
                f.write('{\n  "name": "default",\n  "schedule": [\n'
                        '    {% with default_index_settings={}, index_name="' + names[0] + '" %}\n'
                        '    {{ benchmark.collect(parts="../../common_operations/delete_index.json") }},\n'
                        '    {{ benchmark.collect(parts="../../common_operations/create_index.json") }}\n'
                        '    {% endwith %}\n  ]\n}')
            convert_opensearch_workload(src, dst)
            out = {}
            for rel in ("common_operations/delete_collection.json", "common_operations/create_collection.json", "test_procedures/default.json", "workload.json"):
                path = os.path.join(dst, rel)
                if os.path.isfile(path):
                    with open(path) as f:
                        out[rel] = f.read()
            return out

    def test_one_collection_is_renamed_by_the_parameter_in_the_setup_and_the_with_block(self):
        out = self._convert(["c"])
        self.assertIn('"collection": "{{ collection_name | default(\'c\') }}"', out["common_operations/delete_collection.json"])
        self.assertIn('"collection": "{{ collection_name | default(\'c\') }}"', out["common_operations/create_collection.json"])
        self.assertIn("collection_name=(collection_name | default('c'))", out["test_procedures/default.json"])

    def test_the_collections_entry_of_workload_json_takes_the_parameter_and_a_corpus_of_the_same_name_does_not(self):
        out = self._convert(["c"])
        text = out["workload.json"]
        block = re.search(r'"collections"\s*:\s*\[(.*?)\]', text, re.S).group(1)
        self.assertIn("{{ collection_name | default('c') }}", block)
        corpora = re.search(r'"corpora"\s*:\s*\[(.*?)\]', text, re.S).group(1)
        self.assertIn('"name": "c"', corpora)
        self.assertNotIn("collection_name", corpora)

    def test_the_rendered_setup_names_the_old_name_without_the_parameter_and_the_new_one_with_it(self):
        out = self._convert(["c"])
        env = jinja2.Environment()
        create = out["common_operations/create_collection.json"]
        self.assertIn('"collection": "c"', env.from_string(create).render())
        self.assertIn('"collection": "x"', env.from_string(create).render(collection_name="x"))
        opening = re.search(r"\{% with [^%]*%\}", out["test_procedures/default.json"]).group(0)
        probe = opening + "{{ collection_name }}{% endwith %}"
        self.assertEqual("c", env.from_string(probe).render())
        self.assertEqual("x", env.from_string(probe).render(collection_name="x"))

    def test_a_config_set_named_after_a_variant_of_the_collection_follows_the_collection(self):
        with tempfile.TemporaryDirectory() as src, tempfile.TemporaryDirectory() as dst:
            os.makedirs(os.path.join(src, "test_procedures"))
            with open(os.path.join(src, "index.json"), "w") as f:
                f.write('{"settings": {}}')
            with open(os.path.join(src, "workload.json"), "w") as f:
                json.dump({"indices": [{"name": "c", "body": "index.json"}], "challenges": []}, f)
            with open(os.path.join(src, "test_procedures", "default.json"), "w") as f:
                f.write('{"name": "p", "schedule": [{% with collection_name="c", configset_name="c_fast", configset_path="configsets/c_fast" %}'
                        '{% endwith %}]}')
            convert_opensearch_workload(src, dst)
            with open(os.path.join(dst, "test_procedures", "default.json")) as f:
                text = f.read()
        opening = re.search(r"\{% with [^%]*%\}", text).group(0)
        env = jinja2.Environment()
        probe = opening + "{{ collection_name }}/{{ configset_name }}/{{ configset_path }}{% endwith %}"
        self.assertEqual("c/c_fast/configsets/c_fast", env.from_string(probe).render())
        self.assertEqual("x/x_fast/configsets/c_fast", env.from_string(probe).render(collection_name="x"))

    def test_several_collections_are_not_renamed_by_one_name(self):
        out = self._convert(["a", "b"])
        self.assertNotIn("collection_name | default('a')", "".join(out.values()))

    def test_several_collections_take_a_prefix_in_the_setup_and_the_default_is_empty(self):
        renames._PREFIX = _PREFIX_EXPRESSION
        self.addCleanup(setattr, renames, "_PREFIX", "")
        out = self._convert(["a", "b"])
        env = jinja2.Environment()
        create = out["common_operations/create_collection.json"]
        without = env.from_string(create).render()
        with_prefix = env.from_string(create).render(collection_prefix="p_")
        for name in ("a", "b"):
            self.assertIn('"collection": "%s"' % name, without)
            self.assertIn('"collection": "p_%s"' % name, with_prefix)
            self.assertNotIn('"collection": "%s"' % name, with_prefix)
        self.assertIn('"configset-path"', with_prefix)
        self.assertNotIn("p_configsets", with_prefix)
