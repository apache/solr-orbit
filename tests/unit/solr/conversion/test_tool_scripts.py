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

"""Unit tests of the converter: a copied script of tools/ that names a left-out operation is reported."""

import os
import tempfile
import unittest

from solrorbit.conversion.workload_converter import convert_opensearch_workload

from .test_close_open_index import INDEX, OPERATIONS, WORKLOAD


class TestToolScriptsNamingLeftOutOperations(unittest.TestCase):

    def _report(self, scripts):
        src, dst = tempfile.mkdtemp(), os.path.join(tempfile.mkdtemp(), "out")
        for folder in ("operations", "indices", "tools"):
            os.makedirs(os.path.join(src, folder))
        files = [("workload.json", WORKLOAD), ("operations/default.json", OPERATIONS), ("indices/t.json", INDEX)]
        files += [("tools/" + name, text) for name, text in scripts.items()]
        for name, text in files:
            with open(os.path.join(src, name), "w", encoding="utf-8") as f:
                f.write(text)
        convert_opensearch_workload(src, dst, {})
        with open(os.path.join(dst, "CONVERTED.md"), encoding="utf-8") as f:
            return f.read()

    def test_a_script_that_requires_a_left_out_operation_is_named_with_it(self):
        report = self._report({"validate.py": 'for required in ("index-append", "close"):\n    pass\n', "other.py": "print('hello')\n"})
        self.assertIn("tools/validate.py is copied from the original unchanged and names `close`", report)
        self.assertNotIn("tools/other.py", report)

    def test_a_script_that_names_only_what_is_kept_is_not_reported(self):
        report = self._report({"validate.py": 'for required in ("index-append",):\n    pass\n'})
        self.assertNotIn("tools/validate.py", report)

    def test_a_word_that_only_contains_the_name_is_not_a_mention(self):
        report = self._report({"validate.py": 'x = "disclose"\n'})
        self.assertNotIn("tools/validate.py", report)
