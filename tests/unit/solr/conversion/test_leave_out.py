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

"""Unit tests of the converter: leave out."""

import json
import jinja2
import os
import tempfile
import unittest
from solrorbit.conversion import jinja_text as jinja_text_module
from solrorbit.conversion import leave_out as leave_out_module
from solrorbit.conversion import report as report_module
from solrorbit.conversion import state as state_module
from solrorbit.conversion import tables as tables_module
from solrorbit.conversion import expressions
from unittest import mock
from solrorbit.conversion import workload_converter as convert_module
from solrorbit.conversion.index_settings import declares_index_sort, sort_indexes
from solrorbit.conversion.jinja_text import parse_jinja_fragment, serialise_jinja_fragment
from solrorbit.conversion.leave_out import remove_excluded_tasks
from solrorbit.conversion.operations import (
    convert_operation,
)
from solrorbit.conversion.setup_steps import setup_operation
from solrorbit.conversion.state import excluded_operations
from solrorbit.conversion.workload_converter import (
    convert_opensearch_workload,
)
from solrorbit.conversion.query import (
    translate_to_solr_json_dsl,
)
# the fixtures of this module, which pytest and unittest find by name
from .support import setUpModule, tearDownModule  # noqa: F401
from .support import temp_dir


class TestPluginAndGrpcOperationsAreLeftOut(unittest.TestCase):
    def _convert(self, op):
        state_module.excluded_operations.clear()
        skipped = []
        kept = convert_operation(op, [], skipped, "", "")
        return kept, skipped, state_module.excluded_operations

    def test_a_flush_of_every_index_is_left_out_with_the_reason(self):
        kept, skipped, excluded = self._convert({"name": "flush-all", "operation-type": "raw-request", "path": "/_flush?force=true",
                                                 "method": "POST"})
        self.assertFalse(kept)
        self.assertEqual(1, len(skipped))
        self.assertIn("/_flush", excluded["flush-all"])

    def test_a_flush_of_one_index_is_left_out_since_the_commit_after_indexing_does_it(self):
        kept, _, excluded = self._convert({"name": "flush-index", "operation-type": "raw-request", "path": "/elb_logs/_flush", "method": "POST"})
        self.assertFalse(kept)
        self.assertIn("commit", excluded["flush-index"])

    def test_a_ppl_request_is_left_out_with_the_reason(self):
        kept, skipped, excluded = self._convert({"name": "ppl-term", "operation-type": "raw-request", "path": "/_plugins/_ppl",
                                                 "method": "POST", "body": {"query": "source = x | eval y = 1 | head 10"}})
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


class TestFilesOfLeftOutOperationsAreNotCopied(unittest.TestCase):
    """What only an operation that is left out uses (its definition, its query files, the procedure and the fragments that run it) is not written."""

    def _convert(self):
        base, dst = temp_dir(), temp_dir()
        src = os.path.join(base, "wl")
        for sub in ("operations", "test_procedures/ppl", "test_procedures/grpc", "queries/ppl", "../common_operations"):
            os.makedirs(os.path.join(src, *sub.split("/")))
        files = {
            "workload.json": '{"version": 2, "indices": [], "operations": [{{ benchmark.collect(parts="operations/*.json") }}],'
                             ' "test_procedures": [{{ benchmark.collect(parts="test_procedures/*.json") }}]}',
            # the {% if %} inside a string keeps the file from being parsed as JSON, so it is converted as text
            "operations/ppl.json": '{"name": "ppl-a", "operation-type": "raw-request", "path": "/_plugins/_ppl", "method": "POST",'
                                   ' "body": {"query": "source = c | eval y = 1 {% if x %}| head 1{% endif %}"}}',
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
        base = temp_dir()
        out = os.path.join(base, "out")
        os.makedirs(os.path.join(out, "test_procedures"))
        outside = os.path.join(base, "keep.json")
        with open(outside, "w") as f:
            f.write("{}")
        issues = []
        # a procedure that was dropped collected "../../keep.json", which from out/test_procedures is a file outside the output
        leave_out_module._remove_orphaned_fragments(out, [(os.path.join(out, "test_procedures"), "../../keep.json")], issues)
        self.assertTrue(os.path.exists(outside))
        self.assertEqual([], issues)

    def test_a_fragment_that_a_fragment_inside_the_output_points_outside_with_is_not_removed(self):
        base = temp_dir()
        out = os.path.join(base, "out")
        os.makedirs(os.path.join(out, "common_operations"))
        outside = os.path.join(base, "keep.json")
        with open(outside, "w") as f:
            f.write("{}")
        inner = os.path.join(out, "common_operations", "setup.json")
        with open(inner, "w") as f:
            f.write('{{ benchmark.collect(parts="../../keep.json") }}')
        issues = []
        leave_out_module._remove_orphaned_fragments(out, [(os.path.join(out, "test_procedures"), "../common_operations/setup.json")], issues)
        self.assertTrue(os.path.exists(outside))
        self.assertFalse(os.path.exists(inner))     # the fragment inside the output is still removed

    def test_a_link_in_the_output_is_not_followed(self):
        out, other = temp_dir(), temp_dir()
        target = os.path.join(other, "t.json")
        with open(target, "w") as f:
            f.write("{}")
        link = os.path.join(out, "l.json")
        os.symlink(target, link)
        real = os.path.join(out, "r.json")
        with open(real, "w") as f:
            f.write("{}")
        self.assertFalse(leave_out_module._fragment_inside(out, link))
        self.assertFalse(leave_out_module._fragment_inside(out, target))
        self.assertTrue(leave_out_module._fragment_inside(out, real))


class TestExcludedOperations(unittest.TestCase):
    """An operation the translator cannot carry is left out and reported, never emitted as a stub."""

    def setUp(self):
        excluded_operations.clear()

    def _op(self, name, body):
        op = {"name": name, "operation-type": "search", "body": body}
        skipped = []
        return op, convert_operation(op, [], skipped, "", ""), skipped

    def test_a_search_with_pages_and_an_untranslatable_query_is_left_out_not_run_as_a_match_all(self):
        op = {"name": "paged", "operation-type": "search", "pages": 3, "results-per-page": 10,
              "body": {"query": {"script_score": {"query": {"match_all": {}}, "script": {}}}}}
        skipped = []
        kept = convert_operation(op, [], skipped, "", "")
        self.assertFalse(kept)
        self.assertIn("script_score", excluded_operations["paged"])
        self.assertEqual(1, len(skipped))

    def test_an_operation_whose_body_file_cannot_be_translated_is_left_out(self):
        with tempfile.TemporaryDirectory() as src, tempfile.TemporaryDirectory() as out:
            with open(os.path.join(src, "q.json"), "w") as f:
                json.dump({"query": {"script_score": {"query": {"match_all": {}}, "script": {}}}}, f)
            op = {"name": "from-file", "operation-type": "search", "body-params": {"body": "q.json"}}
            skipped = []
            kept = convert_operation(op, [], skipped, src, out)
            self.assertFalse(kept)
            self.assertIn("q.json", excluded_operations["from-file"])
            self.assertFalse(os.path.exists(os.path.join(out, "q.json")))

    def test_an_untranslatable_query_leaves_the_operation_out_with_its_reason(self):
        _, kept, skipped = self._op("scripted", {"query": {"script_score": {"query": {"match_all": {}}, "script": {}}}})
        self.assertFalse(kept)
        self.assertIn("scripted", excluded_operations)
        self.assertIn("script_score", excluded_operations["scripted"])
        self.assertEqual(["scripted (not translated: %s)" % excluded_operations["scripted"][len("not translated: "):]], skipped)

    def test_an_unsupported_aggregation_leaves_the_operation_out(self):
        _, kept, _ = self._op("sampled", {"size": 0, "aggs": {"s": {"sampler": {"shard_size": 100}}}})
        self.assertFalse(kept)
        self.assertIn("sampler", excluded_operations["sampled"])

    def test_a_translatable_operation_is_kept_and_translated(self):
        op, kept, skipped = self._op("all", {"query": {"match_all": {}}})
        self.assertTrue(kept)
        self.assertEqual({}, excluded_operations)
        self.assertEqual([], skipped)
        self.assertEqual("*:*", op["body"]["query"])

    def test_an_operation_type_with_no_solr_counterpart_is_left_out_with_a_reason(self):
        op = {"name": "polling-ingest", "operation-type": "produce-stream-message"}
        self.assertFalse(convert_operation(op, [], [], "", ""))
        self.assertIn("produce-stream-message", excluded_operations["polling-ingest"])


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
        excluded_operations.clear()
        excluded_operations["gone"] = "no Solr translation"

    def _run(self, files, workload="w"):
        with tempfile.TemporaryDirectory() as out:
            os.makedirs(os.path.join(out, "test_procedures"))
            for name, text in files.items():
                with open(os.path.join(out, "test_procedures", name), "w", encoding="utf-8") as f:
                    f.write(text)
            issues = []
            remove_excluded_tasks(out, workload, issues)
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
        tables_module.EXCLUDED_PROCEDURES[("w", "only-for-gone")] = "reason"
        try:
            result, issues = self._run({"default.json": self.PROCEDURES})
            self.assertNotIn("only-for-gone", result["default.json"])
            self.assertTrue(any("procedure 'only-for-gone': reason" in i for i in issues))
            other, _ = self._run({"default.json": self.PROCEDURES}, workload="other")
            self.assertIn("only-for-gone", other["default.json"])
        finally:
            del tables_module.EXCLUDED_PROCEDURES[("w", "only-for-gone")]

    def test_a_file_that_held_only_a_removed_procedure_is_deleted(self):
        tables_module.EXCLUDED_PROCEDURES[("w", "alone")] = "reason"
        try:
            result, _ = self._run({"alone.json": '{\n  "name": "alone",\n  "schedule": [ {"operation": "x"} ]\n}\n'})
            self.assertIsNone(result["alone.json"])
        finally:
            del tables_module.EXCLUDED_PROCEDURES[("w", "alone")]

    def test_nothing_is_touched_when_nothing_was_skipped(self):
        excluded_operations.clear()
        result, issues = self._run({"default.json": self.PROCEDURES})
        self.assertEqual(self.PROCEDURES, result["default.json"])
        self.assertEqual([], issues)


class TestSnapshotBranch(unittest.TestCase):
    SETUP = ('{% if use_snapshot %}\n  {% with a=1 %}\n    {{ benchmark.collect(parts="restore_snapshot.json") }}\n  {% endwith %}\n'
             '{% else %}\n  {{ benchmark.collect(parts="create_index.json") }},\n  {{ benchmark.collect(parts="index_append.json") }}\n{% endif %}')

    def test_only_the_indexing_path_is_kept_and_the_restore_part_is_deleted(self):
        out = temp_dir()
        os.makedirs(os.path.join(out, "common_operations"))
        for name, text in (("workload_setup.json", self.SETUP), ("restore_snapshot.json", "{}"), ("other.json", "{% if x %}a{% endif %}")):
            with open(os.path.join(out, "common_operations", name), "w", encoding="utf-8") as f:
                f.write(text)
        issues = []
        leave_out_module.drop_snapshot_branch(out, issues)
        with open(os.path.join(out, "common_operations", "workload_setup.json"), encoding="utf-8") as f:
            kept = f.read()
        self.assertEqual('{{ benchmark.collect(parts="create_index.json") }},\n  {{ benchmark.collect(parts="index_append.json") }}', kept)
        self.assertEqual(["other.json", "workload_setup.json"], sorted(os.listdir(os.path.join(out, "common_operations"))))
        self.assertEqual(1, len(issues))

    def test_an_if_inside_the_snapshot_branch_does_not_end_it_early(self):
        from solrorbit.conversion.leave_out import _without_snapshot_branch
        text = "{% if use_snapshot %}{% if x %}A{% else %}B{% endif %}restore{% else %}index{% endif %}"
        self.assertEqual(("index", 1), _without_snapshot_branch(text))

    def test_a_block_without_an_else_does_not_swallow_the_next_if(self):
        from solrorbit.conversion.leave_out import _without_snapshot_branch
        text = '{"a": 1}, {% if use_snapshot %}{"r": 1},{% endif %}{% if y %}{"b": 2}{% else %}{"c": 3}{% endif %}'
        self.assertEqual(('{"a": 1}, {% if y %}{"b": 2}{% else %}{"c": 3}{% endif %}', 1), _without_snapshot_branch(text))

    def test_the_negated_condition_keeps_its_if_branch(self):
        from solrorbit.conversion.leave_out import _without_snapshot_branch
        self.assertEqual(("index", 1), _without_snapshot_branch("{% if not use_snapshot %}index{% else %}restore{% endif %}"))

    def test_a_block_with_an_elif_keeps_the_elif_as_its_first_branch(self):
        from solrorbit.conversion.leave_out import _without_snapshot_branch
        text = "{% if use_snapshot %}a{% elif z %}b{% else %}c{% endif %}"
        self.assertEqual(("{% if z %}b{% else %}c{% endif %}", 1), _without_snapshot_branch(text))
        # a block whose first branch is not dead, with a dead one after it, is left as it is
        other = "{% if z %}a{% elif use_snapshot %}b{% endif %}"
        self.assertEqual((other, 0), _without_snapshot_branch(other))

    def test_a_procedure_is_left_out_by_the_workloads_collection_not_by_the_name_of_its_folder(self):
        for folder in ("geonames", "geo-copy"):
            with tempfile.TemporaryDirectory() as parent, tempfile.TemporaryDirectory() as dst:
                src = os.path.join(parent, folder)
                os.makedirs(src)
                with open(os.path.join(src, "index.json"), "w") as f:
                    json.dump({"mappings": {"properties": {"name": {"type": "keyword"}}}}, f)
                with open(os.path.join(src, "workload.json"), "w") as f:
                    json.dump({"indices": [{"name": "geonames", "body": "index.json"}], "operations": [],
                               "challenges": [{"name": "polling-ingest-index-only", "schedule": [{"operation": "x"}]},
                                              {"name": "append-no-conflicts", "schedule": [{"operation": "x"}]}]}, f)
                convert_opensearch_workload(src, dst)
                with open(os.path.join(dst, "workload.json")) as f:
                    written = f.read()
                self.assertNotIn("polling-ingest-index-only", written, folder)
                self.assertIn("append-no-conflicts", written, folder)

    def test_a_workload_without_shared_parts_is_left_alone(self):
        out = temp_dir()
        leave_out_module.drop_snapshot_branch(out, [])
        self.assertEqual([], os.listdir(out))

    def test_the_snapshot_operations_give_the_node_setting_reason(self):
        state_module.excluded_operations.clear()
        skipped = []
        for op_type in ("create-snapshot", "restore-snapshot", "delete-snapshot", "create-snapshot-repository"):
            convert_operation({"name": op_type, "operation-type": op_type}, [], skipped, "", "")
        self.assertEqual(4, len(skipped))
        self.assertTrue(all(state_module.excluded_operations[n].startswith("snapshots need a repository") for n in skipped))

    def test_converted_md_gives_each_reason_once_with_the_operations_it_covers(self):
        state_module.excluded_operations.clear()
        state_module.skip_reasons.clear()
        skipped = []
        for name in ("a", "b", "c", "d"):
            convert_operation({"name": name, "operation-type": "create-data-stream"}, [], skipped, "", "")
        for _ in range(2):
            convert_operation({"operation-type": "delete-data-stream"}, [], skipped, "", "")
        convert_operation({"name": "x", "operation-type": "create-snapshot"}, [], skipped, "", "")
        out = temp_dir()
        report_module.write_converted_marker(out, "src", skipped, [])
        with open(os.path.join(out, "CONVERTED.md")) as f:
            why = f.read().split("### Why they were left out")[1]
        self.assertEqual(1, why.count("operation type 'create-data-stream' has no Solr counterpart"))
        self.assertIn("`a`, `b`, `c` and 1 more", why)
        self.assertIn("operation type 'delete-data-stream' has no Solr counterpart: `delete-data-stream`\n", why)
        self.assertIn("snapshots need a repository", why)

    def test_the_reason_of_an_operation_left_out_under_a_label_with_a_note_reaches_converted_md(self):
        state_module.excluded_operations.clear()
        state_module.skip_reasons.clear()
        skipped = []
        body = {"size": 0, "aggs": {"a": {"auto_date_histogram": {"field": "t", "buckets": 12}}}}
        for name in ("range-auto-1", "range-auto-2"):
            convert_operation({"name": name, "operation-type": "search", "body": body}, [], skipped, "", "")
        # the same operations come once more, as the other procedure files are read
        skipped = skipped + skipped
        out = temp_dir()
        report_module.write_converted_marker(out, "src", skipped, [])
        with open(os.path.join(out, "CONVERTED.md")) as f:
            text = f.read()
        self.assertEqual(1, text.count("- `range-auto-1 (auto_date_histogram)`"))
        self.assertEqual(1, text.count("- `range-auto-2 (auto_date_histogram)`"))
        why = text.split("### Why they were left out")[1]
        self.assertEqual(1, why.count(state_module.skip_reasons["range-auto-1 (auto_date_histogram)"]))
        self.assertIn("`range-auto-1 (auto_date_histogram)`, `range-auto-2 (auto_date_histogram)`", why)

    def test_a_label_that_gives_its_reason_is_not_given_it_a_second_time(self):
        # one label puts the reason in brackets, the other after a colon: the report writes a reason unless the label already holds it,
        # whatever the label looks like (a rule that skipped every label with brackets would still list the second)
        for label in ("q (not translated: no counterpart)", "q: not translated: no counterpart"):
            state_module.excluded_operations.clear()
            state_module.skip_reasons.clear()
            state_module.exclude({"name": "q"}, "not translated: no counterpart", [], label=label)
            out = temp_dir()
            report_module.write_converted_marker(out, "src", [label], [])
            with open(os.path.join(out, "CONVERTED.md")) as f:
                self.assertNotIn("### Why they were left out", f.read(), label)

    def test_an_operations_file_left_empty_is_deleted_and_one_with_operations_is_kept(self):
        out = temp_dir()
        os.makedirs(os.path.join(out, "operations"))
        for name, text in (("snapshot.json", "\n"), ("default.json", '{"name": "a"}')):
            with open(os.path.join(out, "operations", name), "w", encoding="utf-8") as f:
                f.write(text)
        leave_out_module.remove_empty_operation_files(out)
        self.assertEqual(["default.json"], os.listdir(os.path.join(out, "operations")))


class TestReasonsForWhatIsLeftOut(unittest.TestCase):
    BODY = {"size": 0, "query": {"range": {"dropoff_datetime": {"gte": "2015-01-01 00:00:00", "lt": "2016-01-01 00:00:00",
                                                                "format": "yyyy-MM-dd HH:mm:ss"}}},
            "aggs": {"a": {"auto_date_histogram": {"field": "dropoff_datetime", "buckets": 12}}}}

    def setUp(self):
        state_module.excluded_operations.clear()

    def test_auto_date_histogram_is_left_out_with_its_reason(self):
        op, skipped = {"name": "auto", "operation-type": "search", "body": json.loads(json.dumps(self.BODY))}, []
        convert_operation(op, [], skipped, "", "")
        self.assertEqual(["auto (auto_date_histogram)"], skipped)
        self.assertTrue(state_module.excluded_operations["auto"].startswith("auto_date_histogram picks its bucket interval from the matched data"))

    def test_a_search_with_a_date_histogram_is_kept(self):
        body = json.loads(json.dumps(self.BODY))
        body["aggs"] = {"a": {"date_histogram": {"field": "dropoff_datetime", "calendar_interval": "month"}}}
        op, skipped = {"name": "kept", "operation-type": "search", "body": body}, []
        convert_operation(op, [], skipped, "", "")
        self.assertEqual([], skipped)

    def test_put_settings_says_what_the_setting_was_for(self):
        convert_operation({"name": "set-timeout", "operation-type": "put-settings"}, [], [], "", "")
        self.assertIn("search.default_search_timeout", state_module.excluded_operations["set-timeout"])
        self.assertIn("timeAllowed", state_module.excluded_operations["set-timeout"])


class TestParameterFilesOfWhatIsLeftOut(unittest.TestCase):
    def test_only_the_files_of_what_is_left_out_go(self):
        src, out = temp_dir(), temp_dir()
        for root, procedures in ((src, ["default", "multimodal_search", "sparse_search"]), (out, ["default"])):
            os.makedirs(os.path.join(root, "test_procedures"))
            for name in procedures:
                open(os.path.join(root, "test_procedures", name + ".json"), "w").close()
        params = {
            "aoss/a.json": {"target_index_body": "indices/lucene-index.json"},
            "faiss.json": {"target_index_body": "indices/faiss-index.json"},
            "train/t.json": {"train_index_body": "indices/nmslib-index.json"},
            "semantic.json": {"index_body": "indices/semanticfield/quora_semantic_field.json"},
            "nested/n.json": {"default_ingest_pipeline": "nlp-default-ingest-pipeline-sparse-embedding"},
            "multimodal_search.json": {"index_body": "indices/abo.json"},
            "lucene.json": {"target_index_body": "indices/lucene-index.json"},
            "combined.json": {"faiss_fp32_index_body": "indices/faiss-index.json", "lucene_fp32_index_body": "indices/lucene-index.json"},
        }
        for rel, data in params.items():
            path = os.path.join(out, "params", rel)
            os.makedirs(os.path.dirname(path), exist_ok=True)
            with open(path, "w", encoding="utf-8") as f:
                json.dump(data, f)
        open(os.path.join(out, "raw_data_prep_script.zip"), "w").close()
        skipped = []
        leave_out_module.leave_out_parameter_files_of_what_is_left_out(out, src, skipped)
        left = sorted(os.path.relpath(os.path.join(r, f), os.path.join(out, "params"))
                      for r, _d, files in os.walk(os.path.join(out, "params")) for f in files)
        self.assertEqual(["combined.json", "lucene.json"], left)
        self.assertFalse(os.path.exists(os.path.join(out, "params", "aoss")))
        self.assertFalse(os.path.exists(os.path.join(out, "raw_data_prep_script.zip")))
        self.assertEqual(7, len(skipped))

    def test_a_file_for_another_vector_field_than_the_converted_one_goes(self):
        src, out = temp_dir(), temp_dir()
        given = {"target_index_dimension": 128, "target_index_space_type": "l2"}
        os.makedirs(os.path.join(out, "params"))
        for name, data in {"same.json": given, "wider.json": dict(given, target_index_dimension=768),
                           "quantized.json": dict(given, compression_level="32x"),
                           "filtered.json": dict(given, target_dataset_filter_attributes=["color"]),
                           "no-vector.json": {"query_k": 10}}.items():
            with open(os.path.join(out, "params", name), "w", encoding="utf-8") as f:
                json.dump(data, f)
        leave_out_module.leave_out_parameter_files_of_what_is_left_out(out, src, [], given)
        self.assertEqual(["no-vector.json", "same.json"], sorted(os.listdir(os.path.join(out, "params"))))


class TestInlineOperationsAreLeftOutToo(unittest.TestCase):
    """An untranslatable operation written inside a procedure is left out with its task, like one in operations/."""

    PREFIX = {"operation-type": "search", "index": "i", "body": {"query": {"fuzzy": {"title": "x"}}}}   # a query with no Solr translation

    def setUp(self):
        excluded_operations.clear()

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
        from solrorbit.conversion.jinja_text import _without_empty_schedules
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
            excluded_operations.clear()
            excluded_operations["gone"] = "no Solr translation"
            issues = []
            remove_excluded_tasks(out, "w", issues)
            with open(path) as f:
                self.assertEqual(["kept"], [p["name"] for p in json.load(f)])
            self.assertTrue(any("only" in i for i in issues))


    def test_a_task_that_names_an_operation_type_with_no_counterpart_is_cut_and_listed_with_its_reason(self):
        with tempfile.TemporaryDirectory() as out:
            os.makedirs(os.path.join(out, "test_procedures"))
            path = os.path.join(out, "test_procedures", "p.json")
            with open(path, "w") as f:
                f.write('[{"name": "p", "schedule": [{"operation": "deploy-ml-model"}, {"operation": "match-all"}]}]')
            excluded_operations.clear()
            issues, skipped = [], []
            remove_excluded_tasks(out, "w", issues, skipped)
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
            excluded_operations.clear()
            excluded_operations["gone"] = "no Solr translation"
            remove_excluded_tasks(out, "w", [])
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
            excluded_operations.clear()
            remove_excluded_tasks(out, "w", [], [])
            with open(path) as f:
                self.assertEqual(2, len(json.load(f)[0]["schedule"]))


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
        state_module.conversion_setup["collection"] = "w"
        state_module.excluded_procedures.clear()

    def tearDown(self):
        state_module.conversion_setup["collection"] = None
        state_module.conversion_setup["sorted"] = False
        state_module.excluded_procedures.clear()

    def _convert(self, procedures=None, schema=None):
        out = temp_dir()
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
        sort_indexes(out, issues)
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
        self.assertIn("doc values", state_module.excluded_procedures["sorted"])
        self.assertNotIn("dated", state_module.excluded_procedures)

    def test_a_procedure_whose_sort_cannot_be_applied_is_left_out_of_the_output(self):
        procedures = self.PROCEDURES.replace("country_code.raw", "name")
        out, _text, issues = self._convert(procedures)
        leave_out_module.remove_excluded_tasks(out, "w", issues)
        with open(os.path.join(out, "test_procedures", "default.json"), encoding="utf-8") as f:
            written = f.read()
        self.assertNotIn('"name": "sorted"', written)
        self.assertIn('"name": "dated"', written)

    def test_settings_that_are_not_plain_values_leave_the_procedure_out(self):
        procedures = self.PROCEDURES.replace('"index.sort.order": ["asc", "desc"]', "\"index.sort.order\": \"{{ ord | default('desc') }}\"")
        _out, text, issues = self._convert(procedures)
        self.assertIn("sorted", state_module.excluded_procedures)
        self.assertIn("plain value", state_module.excluded_procedures["sorted"])
        self.assertNotIn("w_sorted\"", text.split("dated")[0])
        state_module.excluded_procedures.clear()
        _out, text, issues = self._convert(self.PROCEDURES.replace('"index.sort.field": ["country_code.raw", "admin1_code.raw"]',
                                                                   "\"index.sort.field\": \"{{ f | default('a') }}\""))
        self.assertIn("plain value", state_module.excluded_procedures["sorted"])

    def test_missing_and_mode_have_no_counterpart_and_leave_the_procedure_out(self):
        for setting in ('"index.sort.missing": ["_first", "_last"]', '"index.sort.mode": "max"'):
            state_module.excluded_procedures.clear()
            procedures = self.PROCEDURES.replace('"index.sort.order": ["asc", "desc"]', '"index.sort.order": ["asc", "desc"], ' + setting)
            self._convert(procedures)
            self.assertIn("no counterpart", state_module.excluded_procedures["sorted"], setting)

    def test_without_a_collection_whose_config_set_exists_a_sorted_procedure_is_left_out(self):
        state_module.conversion_setup["collection"] = None
        out = temp_dir()
        self.addCleanup(__import__("shutil").rmtree, out)
        os.makedirs(os.path.join(out, "test_procedures"))
        with open(os.path.join(out, "test_procedures", "default.json"), "w", encoding="utf-8") as f:
            f.write(self.PROCEDURES)
        issues = []
        sort_indexes(out, issues)
        self.assertEqual({"sorted", "dated"}, set(state_module.excluded_procedures))
        self.assertIn("no collection whose config set", state_module.excluded_procedures["sorted"])

    def test_a_sorted_procedure_written_in_workload_json_is_looked_at_too(self):
        out = temp_dir()
        self.addCleanup(__import__("shutil").rmtree, out)
        os.makedirs(os.path.join(out, "configsets", "w"))
        for name, text in (("schema.xml", self.SCHEMA), ("solrconfig.xml", self.SOLRCONFIG)):
            with open(os.path.join(out, "configsets", "w", name), "w", encoding="utf-8") as f:
                f.write(text)
        with open(os.path.join(out, "workload.json"), "w", encoding="utf-8") as f:
            f.write('{"test_procedures": ' + self.PROCEDURES.replace("country_code.raw", "name") + "}")
        sort_indexes(out, [])
        self.assertEqual({"sorted"}, set(state_module.excluded_procedures))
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
        state_module.conversion_setup["sorted"] = True
        self.assertEqual("{{ configset_path | default('configsets/w') }}", setup_operation("create-index")["configset-path"])
        # the delete step names the same config set, which Solr would otherwise serve from its cache under the old content;
        # the key is written only where the procedure passes configset_name
        for step in ("create-index", "delete-index"):
            self.assertIn("__OPT__configset", setup_operation(step))
        self.assertEqual('{% if configset_name is defined %}"configset": "{{ configset_name }}",{% endif %}"x": 1',
                         jinja_text_module.unquote_raw('"__OPT__configset": "__RAW__{{ configset_name }}__RAW__", "x": 1'))
        state_module.conversion_setup["sorted"] = False
        self.assertEqual("configsets/w", setup_operation("create-index")["configset-path"])
        for step in ("create-index", "delete-index"):
            self.assertNotIn("__OPT__configset", setup_operation(step))

    def test_a_delete_step_kept_as_text_names_the_config_set_only_when_the_procedure_passes_one(self):
        from solrorbit.conversion.setup_steps import setup_text
        state_module.conversion_setup["sorted"] = True
        text = setup_text('{"operation": "delete-index"}')
        self.assertIn('{% if configset_name is defined %}"configset": "{{ configset_name }}",{% endif %}"delete-configset": true', text)
        self.assertNotIn("__RAW__", text)
        self.assertNotIn("__OPT__", text)

    def test_a_workload_declares_an_index_sort_when_a_file_says_so(self):
        d = temp_dir()
        self.addCleanup(__import__("shutil").rmtree, d)
        with open(os.path.join(d, "default.json"), "w", encoding="utf-8") as f:
            f.write('{"index.sort.field": "a"}')
        self.assertTrue(declares_index_sort(d))
        with open(os.path.join(d, "default.json"), "w", encoding="utf-8") as f:
            f.write('{"x": 1}')
        self.assertFalse(declares_index_sort(d))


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
        state_module.conversion_setup["collection"] = None
        state_module.conversion_setup["sorted"] = True
        state_module.declared_collections[:] = ["a-1", "a-2"]
        state_module.excluded_procedures.clear()

    def tearDown(self):
        state_module.conversion_setup["sorted"] = False
        state_module.declared_collections[:] = []
        state_module.excluded_procedures.clear()

    def _convert(self, schema=None, solrconfig=None):
        out = temp_dir()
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
        sort_indexes(out, issues)
        with open(os.path.join(out, "test_procedures", "default.json"), encoding="utf-8") as f:
            return out, f.read(), issues

    def test_each_collection_gets_a_sorted_config_set_and_the_procedure_names_the_suffix(self):
        out, text, _ = self._convert()
        for c in ("a-1", "a-2"):
            with open(os.path.join(out, "configsets", c + "_sorted", "solrconfig.xml"), encoding="utf-8") as f:
                self.assertIn('<str name="sort">pickup_datetime desc</str>', f.read())
        self.assertIn('index_name="a-*", configset_suffix="_sorted" %}', text)
        self.assertEqual(1, text.count("configset_suffix"))  # the plain procedure is left as it was
        self.assertEqual({}, state_module.excluded_procedures)

    def test_a_sort_field_that_one_collection_does_not_sort_leaves_the_procedure_out(self):
        out = temp_dir()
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
        sort_indexes(out, [])
        self.assertIn("sorted", state_module.excluded_procedures)
        self.assertFalse(any(d.endswith("_sorted") for d in os.listdir(os.path.join(out, "configsets"))))

    def test_the_setup_steps_read_the_suffix_for_the_path_and_for_the_config_set_name(self):
        create = jinja_text_module.unquote_raw(json.dumps(setup_operation("create-index", "a-1")))
        self.assertIn('"configset-path": "configsets/a-1{{ configset_suffix | default(\'\') }}"', create)
        self.assertIn('{% if configset_suffix is defined %}"configset": "a-1{{ configset_suffix }}",{% endif %}', create)
        delete = jinja_text_module.unquote_raw(json.dumps(setup_operation("delete-index", "a-1")))
        self.assertIn('{% if configset_suffix is defined %}"configset": "a-1{{ configset_suffix }}",{% endif %}', delete)


class TestHttpLogsProceduresWithoutASolrCounterpart(unittest.TestCase):
    """http_logs' gRPC procedure exists for something Solr has no counterpart of: it is left out. The ingest-pipeline procedure is kept:
    its pipelines are update chains of the config set, and so is the reindex one: a streaming expression does the copy."""

    def test_the_grpc_procedure_is_removed_and_the_others_kept(self):
        out = temp_dir()
        os.makedirs(os.path.join(out, "test_procedures"))
        path = os.path.join(out, "test_procedures", "default.json")
        names = ["append-no-conflicts", "grpc-append-no-conflicts-index-only", "append-index-only-with-ingest-pipeline",
                 "append-no-conflicts-index-reindex-only", "update"]
        with open(path, "w") as f:
            f.write("[" + ",\n".join('{"name": "%s", "schedule": [{"operation": "match-all"}]}' % n for n in names) + "]")
        issues = []
        leave_out_module.remove_excluded_tasks(out, "http_logs", issues)
        with open(path) as f:
            kept = [p["name"] for p in json.loads(f.read())]
        self.assertEqual(["append-no-conflicts", "append-index-only-with-ingest-pipeline", "append-no-conflicts-index-reindex-only", "update"], kept)
        self.assertEqual(1, sum(1 for i in issues if i.startswith("removed procedure")), issues)


class TestProcedureThatNamesASearchPipeline(unittest.TestCase):
    """A task that passes a search pipeline names something no step of the converted workload creates: Solr ignores the unknown
    request parameter, so the procedure would run, report no error and measure the plain search under a pipeline's name."""

    PIPELINED = ('{"name": "pipelined", "schedule": [{"name": "m", "operation": "match-all", '
                 '"request-params": {"search-pipeline": "p"}}]}')
    PLAIN = '{"name": "plain", "schedule": [{"operation": "match-all"}]}'

    def _kept(self, path_in_output, text):
        out = temp_dir()
        self.addCleanup(__import__("shutil").rmtree, out)
        path = os.path.join(out, path_in_output)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "w") as f:
            f.write(text)
        issues = []
        leave_out_module.remove_excluded_tasks(out, "any_workload", issues)
        with open(path) as f:
            return json.loads(f.read()), issues

    def test_the_procedure_is_left_out_with_the_reason_and_the_other_is_kept(self):
        kept, issues = self._kept("test_procedures/default.json", "[" + self.PIPELINED + "," + self.PLAIN + "]")
        self.assertEqual(["plain"], [p["name"] for p in kept])
        self.assertTrue(any("pipelined" in i and "search pipeline" in i for i in issues), issues)

    def test_a_workload_that_holds_its_procedures_is_not_cut_as_a_whole(self):
        kept, _ = self._kept("workload.json", '{"name": "w", "test_procedures": [' + self.PIPELINED + "," + self.PLAIN + "]}")
        self.assertEqual(["plain"], [p["name"] for p in kept["test_procedures"]])


class TestJinjaInsideLiteralsAndLoops(unittest.TestCase):
    """An expression inside a string literal, and a for block that writes array elements, must not keep a fragment from parsing."""

    RANGE = ('{"name": "q", "operation-type": "search", "body": {"query": {"match": {"title": '
             '"{{ prefix | default(\'a\') }}-{{ n }} tail"}}}}')
    LOOP = ('{"name": "r", "operation-type": "search", "body": {"query": {"bool": {"must": [\n'
            '{% for i in range(1, 4) %}{"term": {"f{{i}}": "v"}}{% if not loop.last %},{% endif %}\n{% endfor %}\n]}}}}')

    def test_an_expression_inside_a_string_literal_parses_and_is_written_back_unchanged(self):
        parsed, tokens = parse_jinja_fragment(self.RANGE)
        self.assertEqual("search", parsed["operation-type"])
        self.assertIn('"title": "{{ prefix | default(\'a\') }}-{{ n }} tail"', serialise_jinja_fragment(parsed, tokens))

    def test_a_for_block_inside_an_array_parses_and_is_written_back_unchanged(self):
        parsed, tokens = parse_jinja_fragment(self.LOOP)
        self.assertEqual(1, len(parsed["body"]["query"]["bool"]["must"]))
        out = serialise_jinja_fragment(parsed, tokens)
        self.assertIn("{% for i in range(1, 4) %}", out)
        self.assertIn("{% endfor %}", out)

    def test_both_render_to_what_they_rendered_to_before_the_conversion(self):
        env = jinja2.Environment()
        for text in (self.RANGE, self.LOOP):
            parsed, tokens = parse_jinja_fragment(text)
            self.assertEqual(json.loads(env.from_string(text).render(n=3)),
                             json.loads(env.from_string(serialise_jinja_fragment(parsed, tokens)).render(n=3)))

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


class TestAnEmptyTerm(unittest.TestCase):
    """`{"term": {"URL": ""}}` under a must_not (the explain's "not empty"): `-(URL:)` is a syntax error in Solr; `URL:""` matches the empty string."""

    def test_an_empty_value_is_written_as_an_empty_phrase(self):
        q = translate_to_solr_json_dsl({"size": 0, "query": {"bool": {"must": [{"exists": {"field": "URL"}}], "must_not": [{"term": {"URL": ""}}]}}}, strict=True)["query"]
        self.assertIn('URL:""', q)
        self.assertNotIn("URL:)", q)


class TestPostProcessingOfUnusualWorkloads(unittest.TestCase):
    def _write(self, root, name, text):
        path = os.path.join(root, name)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "w", encoding="utf-8") as f:
            f.write(text)
        return path

    def test_a_timeout_setting_with_several_collections_is_reported_not_crashed_on(self):
        with tempfile.TemporaryDirectory() as tmp:
            text = ('{"name": "p", "schedule": [{"name": "c", "operation": {"operation-type": "create-collection"}}, {"operation": "q"}],'
                    ' "search.default_search_timeout": "{{ t }}"}')
            self._write(tmp, "src/test_procedures/default.json", text)
            self._write(tmp, "out/test_procedures/default.json", text)
            issues = []
            convert_module._apply_default_search_timeout(os.path.join(tmp, "src"), os.path.join(tmp, "out"), None, issues)
        self.assertIn("several collections", issues[0])

    def test_parameter_files_of_a_renamed_ppl_procedure_are_kept(self):
        with tempfile.TemporaryDirectory() as tmp:
            self._write(tmp, "src/test_procedures/ppl.json", "{}")
            self._write(tmp, "out/test_procedures/sql.json", "{}")
            kept = self._write(tmp, "out/params/ppl-small.json", '{"a": 1}')
            leave_out_module.leave_out_parameter_files_of_what_is_left_out(os.path.join(tmp, "out"), os.path.join(tmp, "src"), [])
            self.assertTrue(os.path.isfile(kept))

    def test_every_variant_of_the_config_set_gets_the_expressions(self):
        with tempfile.TemporaryDirectory() as tmp:
            for name in ("c", "c_sorted", "c_sorted_2", "c_fast_3", "c_geoip", "other"):
                os.makedirs(os.path.join(tmp, "configsets", name))
            seen = []
            with mock.patch.dict(expressions.expression_functions, {"x": None}), \
                    mock.patch.dict(expressions.conversion_setup, {"collection": "c"}), \
                    mock.patch.object(expressions, "_add_expressions_to", lambda conf: seen.append(os.path.basename(conf))):
                expressions.add_expressions_to_configset(tmp)
        self.assertEqual(["c", "c_fast_3", "c_geoip", "c_sorted", "c_sorted_2"], seen)

    def test_a_procedure_in_a_subfolder_that_collects_sql_is_marked(self):
        with tempfile.TemporaryDirectory() as tmp:
            self._write(tmp, "test_procedures/sub/p.json", '{"name": "p", "default": true, "schedule": [{{ benchmark.collect(parts="s.json") }}]}')
            self._write(tmp, "test_procedures/sub/s.json", '{"operation": "q1"}')
            issues = []
            with mock.patch.object(convert_module, "sql_operations", {"q1"}):
                convert_module._mark_sql_procedures(tmp, issues)
            with open(os.path.join(tmp, "test_procedures/sub/p.json"), encoding="utf-8") as f:
                text = f.read()
        self.assertIn('"default": false', text)


class TestNothingIsLeftOverFromAStoppedConversion(unittest.TestCase):
    def test_a_note_of_the_last_conversion_is_not_reported_by_the_next(self):
        from solrorbit.conversion import query as query_module
        query_module.TRANSLATION_NOTES.add("a note of a conversion that stopped halfway")
        with tempfile.TemporaryDirectory() as tmp:
            source = os.path.join(tmp, "w")
            os.makedirs(source)
            with open(os.path.join(source, "workload.json"), "w", encoding="utf-8") as f:
                json.dump({"indices": [], "operations": [], "test_procedures": []}, f)
            result = convert_module.convert_opensearch_workload(source, os.path.join(tmp, "out"))
        self.assertFalse([i for i in result["issues"] if "stopped halfway" in i])
