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

"""Unit tests of the converter: files and report."""

import os
import tempfile
import unittest
from solrorbit.conversion import files as files_module
# the fixtures of this module, which pytest and unittest find by name
from .support import setUpModule, tearDownModule  # noqa: F401


class TestOsbNamedSolrOrbitInCopiedPython(unittest.TestCase):
    """A copied Python file says Solr Orbit where its comments and docstrings said OSB; its code is not touched."""

    SOURCE = ('"""Load shapes for one OSB task."""\n'
              'OSB = "OSB"\n'
              'OSB_HOME = 1\n'
              '\n'
              'class S:\n'
              '    """OSB hands no index to a scheduler."""\n'
              '    def f(self):\n'
              '        # OSB injects the parameter source here\n'
              '        label = "OSB"  # OSB, the old name\n'
              '        return label\n')

    def _copy(self, text):
        with tempfile.TemporaryDirectory() as tmp:
            src, dst = os.path.join(tmp, "a.py"), os.path.join(tmp, "b.py")
            with open(src, "w") as f:
                f.write(text)
            files_module._copy_python_with_licence(src, dst)
            with open(dst) as f:
                return f.read()

    def test_comments_and_docstrings_are_renamed(self):
        out = self._copy(self.SOURCE)
        self.assertIn('"""Load shapes for one Solr Orbit task."""', out)
        self.assertIn('"""Solr Orbit hands no index to a scheduler."""', out)
        self.assertIn("# Solr Orbit injects the parameter source here", out)
        self.assertIn("# Solr Orbit, the old name", out)

    def test_code_is_not_touched(self):
        out = self._copy(self.SOURCE)
        self.assertIn('OSB = "OSB"', out)
        self.assertIn("OSB_HOME = 1", out)
        self.assertIn('label = "OSB"', out)

    def test_a_file_with_a_licence_header_is_renamed_too_and_a_file_with_nothing_to_rename_is_left_to_the_plain_copy(self):
        licensed = "# Licensed to the Apache Software Foundation\n# OSB header note\nx = 1\n"
        self.assertIn("# Solr Orbit header note", self._copy(licensed))
        with tempfile.TemporaryDirectory() as tmp:
            src, dst = os.path.join(tmp, "a.py"), os.path.join(tmp, "b.py")
            with open(src, "w") as f:
                f.write("# Licensed to the Apache Software Foundation\nx = 1\n")
            self.assertFalse(files_module._copy_python_with_licence(src, dst))

    def test_a_file_that_does_not_parse_is_copied_as_it_was(self):
        broken = "def f(:\n    # OSB\n"
        self.assertEqual(broken, files_module._name_solr_orbit_in_python(broken))


class TestTemplatedIndexBodyIsNotCopied(unittest.TestCase):
    """An OpenSearch index body written as a Jinja template is still an index body: Solr reads the config set, not this file."""

    TEMPLATED_BODY = ('{%- if number_of_shards is defined %}\n'
                      '{"settings": {"index": {"number_of_shards": {{ number_of_shards }}}}, "mappings": {"properties": {}}}\n'
                      '{%- else %}\n'
                      '{"settings": {"index": {"number_of_shards": 1}}, "mappings": {"properties": {}}}\n'
                      '{%- endif %}\n')
    TEMPLATED_OTHER = '{%- if x is defined %}{"size": {{ x }}}{%- else %}{"size": 1}{%- endif %}\n'

    def _copy(self, files):
        with tempfile.TemporaryDirectory() as src, tempfile.TemporaryDirectory() as out:
            os.makedirs(os.path.join(src, "indices"))
            for name, text in files.items():
                with open(os.path.join(src, name), "w") as f:
                    f.write(text)
            files_module.copy_auxiliary_files(src, out)
            return {os.path.relpath(os.path.join(r, n), out) for r, _, ns in os.walk(out) for n in ns}

    def test_a_templated_index_body_is_not_copied(self):
        copied = self._copy({"indices/faiss.json": self.TEMPLATED_BODY})
        self.assertNotIn(os.path.join("indices", "faiss.json"), copied)

    def test_a_templated_file_that_is_not_an_index_body_is_copied(self):
        copied = self._copy({"indices/other.json": self.TEMPLATED_OTHER})
        self.assertIn(os.path.join("indices", "other.json"), copied)

    def test_a_template_that_cannot_render_is_copied(self):
        copied = self._copy({"indices/broken.json": "{% if %}{"})
        self.assertIn(os.path.join("indices", "broken.json"), copied)

    def test_a_template_that_reaches_into_python_is_copied_and_runs_nothing(self):
        text = '{{ self.__init__.__globals__ }}{"settings": {}}'
        copied = self._copy({"indices/hostile.json": text})
        self.assertIn(os.path.join("indices", "hostile.json"), copied)
