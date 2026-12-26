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

"""Unit tests of the converter: templates."""

import json
import jinja2
import os
import unittest
from solrorbit.conversion import jinja_text as jinja_text_module
from solrorbit.conversion.workload_converter import (
    convert_opensearch_workload,
)
# the fixtures of this module, which pytest and unittest find by name
from .support import setUpModule, tearDownModule  # noqa: F401
from .support import temp_dir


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
        src = os.path.join(temp_dir(), name)
        os.makedirs(src)
        self.addCleanup(__import__("shutil").rmtree, os.path.dirname(src))
        with open(os.path.join(src, "workload.json"), "w") as f:
            f.write(self.WORKLOAD)
        dst = temp_dir()
        self.addCleanup(__import__("shutil").rmtree, dst)
        result = convert_opensearch_workload(src, dst)
        with open(os.path.join(dst, "workload.json")) as f:
            return f.read(), result

    def test_the_branches_are_dropped_and_the_plain_one_kept_with_the_condition_inside_it(self):
        text, result = self._convert("http_logs")
        self.assertNotIn("generated_corpus", text)
        self.assertIn("ingest_pipeline", text)  # the unparsed corpus is the one the grok chain reads, so its branch stays
        self.assertIn('"name": "unparsed"', text)
        self.assertIn('"name": "plain"', text)
        self.assertTrue(text.index("{%- if ingest_pipeline") < text.index('"name": "unparsed"'), text)
        self.assertIn("{% if use_zstd %}", text)  # a condition of the kept branch is not ours to remove
        self.assertTrue(any("generated_corpus" in i for i in result["issues"]), result["issues"])

    def test_a_branch_that_tests_anything_else_is_kept_and_the_dead_ones_before_it_cut(self):
        text, cut = jinja_text_module.without_branches_of(
            "{% if generated_corpus is defined %}a{% elif other %}b{% else %}c{% endif %}", ("generated_corpus",))
        self.assertEqual((["generated_corpus"], "{% if other %}b{% else %}c{% endif %}"), (cut, text))


class TestConditionalMembersAreKept(unittest.TestCase):
    """An `{% if %}` block between the members of an object stays in the output and the object around it is still converted."""

    def _convert(self, text, data_change):
        data, tokens = jinja_text_module.parse_jinja_fragment(text, wrap_array=True, members=True)
        data_change(data[0])
        return jinja_text_module.serialise_jinja_fragment(data, tokens, wrap_array=True)

    def _render(self, text, **params):
        return json.loads(jinja2.Environment().from_string(text).render(**params))

    def test_a_block_whose_commas_trail_stands_first_in_its_object(self):
        source = ('{"name": "q", {% if a is defined %}"k": {{ a }},{% elif b is defined %}"max_distance": {{ b }},{% endif %} '
                  '"index": "i"}')
        out = self._convert(source, lambda op: op.__setitem__("collection", op.pop("index")))
        self.assertEqual({"name": "q", "collection": "i"}, self._render(out))
        self.assertEqual({"name": "q", "collection": "i", "k": 5}, self._render(out, a=5))
        self.assertEqual({"name": "q", "collection": "i", "max_distance": 2}, self._render(out, b=2))

    def test_a_block_whose_commas_lead_stands_last_in_its_object(self):
        source = '{"name": "q"{% if a is defined %}, "p": {{ a }}{% endif %}, "index": "i"}'
        out = self._convert(source, lambda op: op.__setitem__("collection", op.pop("index")))
        self.assertEqual({"name": "q", "collection": "i"}, self._render(out))
        self.assertEqual({"name": "q", "collection": "i", "p": 1}, self._render(out, a=1))

    def test_a_block_that_is_not_object_members_is_one_token_as_before(self):
        source = '{"name": "q", "size": {% if a %}1{% else %}2{% endif %}}'
        out = self._convert(source, lambda op: None)
        self.assertNotIn("__J", out)
        self.assertEqual({"name": "q", "size": 2}, self._render(out))
