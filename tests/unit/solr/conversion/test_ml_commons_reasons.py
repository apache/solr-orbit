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

"""Unit tests of the converter: every ML Commons operation that is left out gives its own reason, not the generic text."""

import os
import tempfile
import unittest

from solrorbit.conversion.tables import OP_REASONS
from solrorbit.conversion.workload_converter import convert_opensearch_workload

ML_OPS = ("register-ml-model", "deploy-ml-model", "delete-ml-model",
          "register-remote-ml-model", "create-ml-connector", "delete-ml-connector")

WORKLOAD = (
    '{% import "benchmark.helpers" as benchmark with context %}\n'
    '{"version": 2, "indices": [{"name": "t", "body": "indices/t.json"}],\n'
    ' "corpora": [{"name": "c", "documents": [{"source-file": "d.json.bz2", "document-count": 1, "uncompressed-bytes": 1}]}],\n'
    ' "operations": [{{ benchmark.collect(parts="operations/*.json") }}],\n'
    ' "test_procedures": [{"name": "p", "schedule": [{"operation": "index-append"}, '
    + ", ".join('{"operation": "%s"}' % op for op in ML_OPS) + ', {"operation": "match-all"}]}]}\n')
OPERATIONS = (
    '{"name": "index-append", "operation-type": "bulk", "indices": ["t"], "corpora": "c"},\n'
    + "".join('{"name": "%s", "operation-type": "%s"},\n' % (op, op) for op in ML_OPS)
    + '{"name": "match-all", "operation-type": "search", "index": "t", "body": {"query": {"match_all": {}}}}\n')
INDEX = '{"settings": {}, "mappings": {"properties": {"x": {"type": "keyword"}}}}'


class TestMlCommonsReasons(unittest.TestCase):

    def test_each_operation_has_a_reason_of_its_own(self):
        for op in ML_OPS:
            self.assertIn(op, OP_REASONS)
        self.assertEqual(len(ML_OPS), len({OP_REASONS[op] for op in ML_OPS}))

    def test_the_report_gives_no_generic_text_for_any_of_them(self):
        src, dst = tempfile.mkdtemp(), os.path.join(tempfile.mkdtemp(), "out")
        os.makedirs(os.path.join(src, "operations"))
        os.makedirs(os.path.join(src, "indices"))
        for name, text in (("workload.json", WORKLOAD), ("operations/default.json", OPERATIONS), ("indices/t.json", INDEX)):
            with open(os.path.join(src, name), "w", encoding="utf-8") as f:
                f.write(text)
        convert_opensearch_workload(src, dst, {})
        with open(os.path.join(dst, "CONVERTED.md"), encoding="utf-8") as f:
            report = f.read()
        for op in ML_OPS:
            self.assertIn(op, report)
            self.assertNotIn("operation type '%s' has no Solr counterpart" % op, report)
            self.assertIn(OP_REASONS[op], report)
