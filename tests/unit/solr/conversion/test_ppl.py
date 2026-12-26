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

"""Unit tests of the converter: ppl."""

import json
import os
import re
import unittest
from solrorbit.conversion.workload_converter import (
    convert_opensearch_workload,
)
# the fixtures of this module, which pytest and unittest find by name
from .support import setUpModule, tearDownModule  # noqa: F401
from .support import temp_dir


class TestReindexAsAStreamingExpression(unittest.TestCase):
    """OpenSearch's reindex of several indexes into one is a streaming expression here: REINDEXCOLLECTION takes one source and creates and
    locks its own target."""

    REINDEX = {"name": "reindex", "operation": {"operation-type": "reindex", "request_timeout": 7200,
                                                "body": {"source": {"index": "logs-*"}, "dest": {"index": "reindexed-logs"}}}}

    def _convert(self, reindex=None):
        src = os.path.join(temp_dir(), "http_logs")
        os.makedirs(src)
        self.addCleanup(__import__("shutil").rmtree, os.path.dirname(src))
        with open(os.path.join(src, "index.json"), "w") as f:
            f.write(json.dumps({"mappings": {"properties": {"@timestamp": {"type": "date"}, "clientip": {"type": "ip"},
                                                              "request": {"type": "text", "fields": {"raw": {"type": "keyword", "ignore_above": 256}}},
                                                              "status": {"type": "integer"}}}}))
        with open(os.path.join(src, "workload.json"), "w") as f:
            f.write(json.dumps({
                "indices": [{"name": n, "body": "index.json"} for n in ("logs-a", "reindexed-logs", "logs-b")],
                "corpora": [{"name": "c", "documents": [{"target-index": "logs-a", "source-file": "a.json", "document-count": 1}]}],
                "test_procedures": [{"name": "p", "default": True, "schedule": [reindex or self.REINDEX]}],
            }, indent=2))
        dst = temp_dir()
        self.addCleanup(__import__("shutil").rmtree, dst)
        result = convert_opensearch_workload(src, dst)
        with open(os.path.join(dst, "workload.json")) as f:
            # the shard and replica counts are template values; the rest of the file is JSON
            return re.sub(r"\{\{ (?:num_shards|replication_factor) \| default\(1\) \}\}", "1", f.read()), result

    def test_the_task_copies_the_export_of_each_source_in_turn_into_the_destination(self):
        text, result = self._convert()
        out = json.loads(text)
        schedule = out["test_procedures"][0]["schedule"]
        self.assertEqual(["delete-collection-reindexed-logs", "create-collection-reindexed-logs", "reindex"], [s["name"] for s in schedule])
        self.assertEqual("configsets/logs-a", schedule[1]["operation"]["configset-path"])
        # the collection is not declared, so the config set is named here: the param source has nothing to read it from
        self.assertEqual("{{ collection_prefix | default('') }}reindexed-logs", schedule[1]["operation"]["configset"])
        task = schedule[-1]["operation"]
        self.assertEqual("streaming-expression", task["operation-type"])
        self.assertEqual(7200, task["request-timeout"])
        expr = task["expression"]
        # one source at a time: two sources read side by side end at the idle timeout
        self.assertTrue(expr.startswith("list(commit("), expr)
        self.assertNotIn("merge(", expr)
        self.assertEqual(2, expr.count("update({{ collection_prefix | default('') }}reindexed-logs"))
        self.assertIn("select(search({{ collection_prefix | default('') }}logs-a,", expr)
        self.assertIn("select(search({{ collection_prefix | default('') }}logs-b,", expr)
        self.assertNotIn("search({{ collection_prefix | default('') }}reindexed-logs", expr)
        self.assertIn("update({{ collection_prefix | default('') }}reindexed-logs", expr)
        self.assertIn('includeStoredFields="true"', expr)

    def test_a_name_that_starts_with_an_at_sign_ends_the_list_and_a_copy_target_is_not_read(self):
        text, _ = self._convert()
        expr = json.loads(text)["test_procedures"][0]["schedule"][-1]["operation"]["expression"]
        fl = re.search(r'fl="([^"]*)"', expr).group(1).split(",")
        self.assertEqual("id", fl[0])
        self.assertEqual("@timestamp", fl[-1])
        self.assertNotIn("request_raw", fl)
        self.assertIn("select(search(", expr)
        self.assertNotIn('"@timestamp" as', expr)

    def test_a_reindex_with_options_is_left_out_with_a_reason(self):
        op = json.loads(json.dumps(self.REINDEX))
        op["operation"]["body"]["script"] = {"source": "ctx._source.x = 1"}
        text, result = self._convert(op)
        self.assertNotIn("streaming-expression", text)
        self.assertTrue(any("plain copy" in i or "reindex" in i for i in result["skipped"] + result["issues"]), result)


class TestPplOperationsAreNamedAfterTheSolrHandler(unittest.TestCase):
    OPERATIONS = ('{"name": "ppl-count", "operation-type": "raw-request", "path": "/_plugins/_ppl", "method": "POST", '
                  '"body": {"query": "source = c | stats count()"}},\n'
                  '{"name": "ppl-every-field", "operation-type": "raw-request", "path": "/_plugins/_ppl", "method": "POST", '
                  '"body": {"query": "source = c | where x = 1 | head 5"}},\n'
                  '{"name": "q7", "operation-type": "raw-request", "path": "/_plugins/_ppl", "method": "POST", '
                  '"body": {"query": "source = c | stats count()"}}')
    PROCEDURES = ('{"name": "p", "default": true, "schedule": [{"operation": "ppl-count"}, {"operation": "ppl-every-field"}, '
                  '{"operation": "q7"}]}')

    def _convert(self):
        src, dst = temp_dir(), os.path.join(temp_dir(), "out")
        os.makedirs(os.path.join(src, "operations"))
        os.makedirs(os.path.join(src, "test_procedures"))
        files = {"workload.json": '{"version": 2, "description": "t", "indices": [{"name": "c"}], '
                                  '"operations": [{{ benchmark.collect(parts="operations/*.json") }}], '
                                  '"test_procedures": [{{ benchmark.collect(parts="test_procedures/*.json") }}]}',
                 "operations/o.json": self.OPERATIONS, "test_procedures/p.json": self.PROCEDURES}
        for name, text in files.items():
            with open(os.path.join(src, name), "w", encoding="utf-8") as f:
                f.write(text)
        convert_opensearch_workload(src, dst)
        with open(os.path.join(dst, "operations", "o.json"), encoding="utf-8") as f:
            operations = f.read()
        with open(os.path.join(dst, "test_procedures", "p.json"), encoding="utf-8") as f:
            return operations, f.read()

    def test_the_name_is_the_handler_that_runs_it_and_the_schedule_follows(self):
        operations, procedures = self._convert()
        for name in ("sql-count", "select-every-field", "sql-q7"):
            self.assertIn('"name": "%s"' % name, operations)
            self.assertIn('"operation": "%s"' % name, procedures)
        self.assertNotIn("ppl-", operations)
        self.assertNotIn("ppl-", procedures)


class TestPplFilesAndFoldersAreNamedSql(unittest.TestCase):
    def _convert(self):
        src, dst = temp_dir(), os.path.join(temp_dir(), "out")
        for sub in ("operations", "test_procedures/ppl"):
            os.makedirs(os.path.join(src, sub))
        files = {"workload.json": '{"version": 2, "description": "t", "indices": [{"name": "c"}], '
                                  '"operations": [{{ benchmark.collect(parts="operations/*.json") }}], '
                                  '"test_procedures": [{{ benchmark.collect(parts="test_procedures/*.json") }}]}',
                 "operations/ppl.json": '{"name": "ppl-count", "operation-type": "raw-request", "path": "/_plugins/_ppl", '
                                        '"method": "POST", "body": {"query": "source = c | stats count()"}}',
                 "test_procedures/ppl/ppl-schedule.json": '{"operation": "ppl-count"}',
                 "test_procedures/p.json": '{"name": "ppl", "default": true, "schedule": [{{ benchmark.collect(parts="ppl/ppl-schedule.json") }}]}'}
        for name, text in files.items():
            with open(os.path.join(src, name), "w", encoding="utf-8") as f:
                f.write(text)
        convert_opensearch_workload(src, dst)
        return dst

    def test_the_files_the_folder_the_procedure_and_the_path_that_names_them(self):
        dst = self._convert()
        self.assertTrue(os.path.isfile(os.path.join(dst, "operations", "sql.json")))
        self.assertTrue(os.path.isfile(os.path.join(dst, "test_procedures", "sql", "sql-schedule.json")))
        self.assertFalse(os.path.exists(os.path.join(dst, "test_procedures", "ppl")))
        with open(os.path.join(dst, "test_procedures", "p.json"), encoding="utf-8") as f:
            text = f.read()
        self.assertIn('"name": "sql"', text)
        self.assertIn('parts="sql/sql-schedule.json"', text)
