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

"""Unit tests of the converter: close-index and open-index are left out with a reason, not carried over to a run that has no runner for them."""

import os
import tempfile
import unittest

from solrorbit.conversion.workload_converter import convert_opensearch_workload

WORKLOAD = (
    '{% import "benchmark.helpers" as benchmark with context %}\n'
    '{"version": 2, "indices": [{"name": "t", "body": "indices/t.json"}],\n'
    ' "corpora": [{"name": "c", "documents": [{"source-file": "d.json.bz2", "document-count": 1, "uncompressed-bytes": 1}]}],\n'
    ' "operations": [{{ benchmark.collect(parts="operations/*.json") }}],\n'
    ' "test_procedures": [{"name": "p", "schedule": [{"operation": "index-append"}, {"operation": "close"}, {"operation": "open"},'
    ' {"operation": "match-all"}]}]}\n')
OPERATIONS = (
    '{"name": "index-append", "operation-type": "bulk", "indices": ["t"], "corpora": "c"},\n'
    '{"name": "close", "operation-type": "close-index", "index": "t"},\n'
    '{"name": "open", "operation-type": "open-index", "index": "t"},\n'
    '{"name": "match-all", "operation-type": "search", "index": "t", "body": {"query": {"match_all": {}}}}\n')
INDEX = '{"settings": {}, "mappings": {"properties": {"x": {"type": "keyword"}}}}'


class TestCloseAndOpenIndex(unittest.TestCase):

    def _convert(self):
        src, dst = tempfile.mkdtemp(), os.path.join(tempfile.mkdtemp(), "out")
        os.makedirs(os.path.join(src, "operations"))
        os.makedirs(os.path.join(src, "indices"))
        for name, text in (("workload.json", WORKLOAD), ("operations/default.json", OPERATIONS), ("indices/t.json", INDEX)):
            with open(os.path.join(src, name), "w", encoding="utf-8") as f:
                f.write(text)
        convert_opensearch_workload(src, dst, {})
        return dst

    def _read(self, dst, name):
        with open(os.path.join(dst, name), encoding="utf-8") as f:
            return f.read()

    def test_neither_operation_nor_its_task_reaches_the_converted_workload(self):
        dst = self._convert()
        for name in ("workload.json", "operations/default.json"):
            text = self._read(dst, name)
            self.assertNotIn("close-index", text)
            self.assertNotIn("open-index", text)
            self.assertNotIn('"operation": "close"', text)
            self.assertNotIn('"operation": "open"', text)
        self.assertIn("match-all", self._read(dst, "workload.json"))

    def test_the_report_names_both_operations_with_the_reason(self):
        report = self._read(self._convert(), "CONVERTED.md")
        self.assertIn("no closed state", report)
        self.assertIn("close", report)
        self.assertIn("open", report)


if __name__ == "__main__":
    unittest.main()
