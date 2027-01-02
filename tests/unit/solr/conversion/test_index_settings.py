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

"""Unit tests of the converter: index settings."""

import os
import tempfile
import unittest
from solrorbit.conversion import index_settings as index_settings_module
from solrorbit.conversion import state as state_module
from solrorbit.conversion import tables as tables_module
# the fixtures of this module, which pytest and unittest find by name
from .support import setUpModule, tearDownModule  # noqa: F401
from .support import temp_dir


class TestFastIndexSettings(unittest.TestCase):
    SOLRCONFIG = ("<config>\n  <updateHandler class=\"solr.DirectUpdateHandler2\">\n    <autoCommit>\n"
                  "      <maxTime>${solr.autoCommit.maxTime:15000}</maxTime>\n      <openSearcher>false</openSearcher>\n"
                  "    </autoCommit>\n    <autoSoftCommit>\n      <maxTime>${solr.autoSoftCommit.maxTime:-1}</maxTime>\n"
                  "    </autoSoftCommit>\n  </updateHandler>\n</config>\n")
    PROCEDURES = ('[{"name": "fast", "schedule": [\n'
                  '  {% with default_index_settings={\n    "index.refresh_interval": "30s",\n'
                  '    "index.number_of_shards": number_of_shards | default(6),\n    "index.translog.flush_threshold_size": "4g"\n'
                  '  }, index_name="w" %}\n  {{ x }}\n  {% endwith %}\n]},\n'
                  ' {"name": "plain", "schedule": [\n  {% with default_index_settings={}, index_name="w" %}\n  {{ y }}\n  {% endwith %}\n]}]\n')

    def setUp(self):
        from solrorbit.conversion import workload_converter as wc
        self.wc = wc
        state_module.conversion_setup["collection"] = "w"
        state_module.excluded_procedures.clear()

    def tearDown(self):
        state_module.conversion_setup["collection"] = None
        state_module.conversion_setup["sorted"] = False
        state_module.excluded_procedures.clear()

    def _convert(self, procedures=None, solrconfig=None, collection=True):
        out = temp_dir()
        self.addCleanup(__import__("shutil").rmtree, out)
        os.makedirs(os.path.join(out, "configsets", "w"))
        os.makedirs(os.path.join(out, "test_procedures"))
        with open(os.path.join(out, "configsets", "w", "solrconfig.xml"), "w", encoding="utf-8") as f:
            f.write(solrconfig or self.SOLRCONFIG)
        with open(os.path.join(out, "test_procedures", "default.json"), "w", encoding="utf-8") as f:
            f.write(procedures or self.PROCEDURES)
        if not collection:
            state_module.conversion_setup["collection"] = None
        issues = []
        index_settings_module.fast_indexes(out, issues)
        with open(os.path.join(out, "test_procedures", "default.json"), encoding="utf-8") as f:
            return out, f.read(), issues

    def test_the_intervals_become_a_config_set_and_the_shards_a_parameter(self):
        out, text, issues = self._convert()
        with open(os.path.join(out, "configsets", "w_fast", "solrconfig.xml"), encoding="utf-8") as f:
            config = f.read()
        self.assertIn("<maxTime>30000</maxTime>", config)
        self.assertIn("<maxSize>4g</maxSize>", config)
        self.assertNotIn("${solr.autoSoftCommit.maxTime:-1}", config)
        self.assertIn('}, index_name="w", configset_path="configsets/w_fast", configset_name="w_fast", '
                      "num_shards=num_shards | default(6) %}", text)
        self.assertTrue(any(i.startswith("config set w_fast") and "30000 ms" in i and "4g" in i for i in issues))

    def test_the_base_config_set_and_a_procedure_without_the_settings_are_untouched(self):
        out, text, _ = self._convert()
        with open(os.path.join(out, "configsets", "w", "solrconfig.xml"), encoding="utf-8") as f:
            self.assertEqual(self.SOLRCONFIG, f.read())
        self.assertIn('{% with default_index_settings={}, index_name="w" %}', text)

    def test_a_refresh_interval_of_minus_one_changes_no_commit_interval(self):
        procedures = self.PROCEDURES.replace('"30s"', '"-1"')
        out, _, _ = self._convert(procedures)
        with open(os.path.join(out, "configsets", "w_fast", "solrconfig.xml"), encoding="utf-8") as f:
            self.assertIn("${solr.autoSoftCommit.maxTime:-1}", f.read())

    def test_units_of_the_interval(self):
        from solrorbit.conversion.index_settings import _interval_millis
        self.assertEqual(30000, _interval_millis("30s"))
        self.assertEqual(500, _interval_millis("500ms"))
        self.assertEqual(120000, _interval_millis("2m"))
        self.assertEqual(-1, _interval_millis("-1"))
        self.assertIsNone(_interval_millis("{{ x }}"))

    def test_a_value_that_is_not_plain_leaves_the_procedure_out_with_the_reason(self):
        procedures = self.PROCEDURES.replace('"30s"', '"{{ interval }}"')
        _, text, issues = self._convert(procedures)
        self.assertNotIn("w_fast", text)
        self.assertIn("fast", state_module.excluded_procedures)
        self.assertNotIn("plain", state_module.excluded_procedures)
        self.assertTrue(any("left out" in i and "not a plain time value" in i for i in issues))

    def test_a_config_set_without_the_commit_settings_leaves_the_procedure_out(self):
        _, _, issues = self._convert(solrconfig="<config><updateHandler/></config>")
        self.assertIn("fast", state_module.excluded_procedures)
        self.assertTrue(any("no soft commit interval" in i for i in issues))

    def test_several_collections_leave_the_procedure_out(self):
        self._convert(collection=False)
        self.assertIn("fast", state_module.excluded_procedures)

    def test_another_index_setting_in_the_block_is_reported_and_the_procedure_is_kept(self):
        procedures = self.PROCEDURES.replace('"index.refresh_interval": "30s",', '"index.codec": "best_compression",\n    "index.refresh_interval": "30s",')
        _, text, issues = self._convert(procedures)
        self.assertIn("w_fast", text)
        self.assertNotIn("fast", state_module.excluded_procedures)
        self.assertTrue(any("index.codec" in i and "not carried" in i for i in issues))

    def test_a_block_that_sorts_is_left_to_the_sort(self):
        procedures = self.PROCEDURES.replace('"index.refresh_interval": "30s",', '"index.sort.field": "a",\n    "index.refresh_interval": "30s",')
        out, text, issues = self._convert(procedures)
        self.assertNotIn("w_fast", text)
        self.assertFalse(os.path.exists(os.path.join(out, "configsets", "w_fast")))
        self.assertTrue(any("next to an index sort" in i for i in issues))

    def test_a_delete_step_before_the_block_names_the_same_config_set(self):
        procedure = ('{"name": "p", "schedule": [\n{{ benchmark.collect(parts="../common_operations/delete_index.json") }},\n'
                     '{% with default_index_settings={"index.refresh_interval": "30s"}, index_name="w" %}\n{{ z }}\n{% endwith %}\n]}')
        _, text, _ = self._convert(procedure)
        self.assertIn('{% with configset_name="w_fast" %}{{ benchmark.collect(parts="../common_operations/delete_index.json") }},'
                      "{% endwith %}", text)

    LITERAL_DELETE = ('{\n    "operation": {"operation-type": "delete-collection", "collection": "w", {% if configset_name is defined %}'
                      '"configset": "{{ configset_name }}",{% endif %}"delete-configset": true, "ignore-missing": true}\n  }')

    def test_a_literal_delete_step_further_up_names_the_same_config_set(self):
        procedures = self.PROCEDURES.replace('[\n  {% with default_index_settings={\n',
                                             '[\n  ' + self.LITERAL_DELETE + ',\n  {"operation": "deploy-ml-model"},\n'
                                             '  {% with default_index_settings={\n', 1)
        _out, text, _issues = self._convert(procedures)
        self.assertIn('{% with configset_name="w_fast" %}' + self.LITERAL_DELETE + "{% endwith %},", text)

    def test_the_delete_step_of_another_procedure_is_not_given_the_name(self):
        procedures = self.PROCEDURES.replace('"schedule": [\n', '"schedule": [\n  ' + self.LITERAL_DELETE + ',\n', 1)
        procedures = '[{"name": "other", "schedule": [\n  ' + self.LITERAL_DELETE + '\n]},\n ' + procedures[1:]
        _out, text, _issues = self._convert(procedures)
        self.assertEqual(1, text.count('{% with configset_name="w_fast" %}'))
        self.assertTrue(text.startswith('[{"name": "other", "schedule": [\n  ' + self.LITERAL_DELETE))

    def test_the_workload_is_flagged_so_that_the_setup_steps_name_the_config_set(self):
        from solrorbit.conversion.index_settings import declares_fast_settings
        with tempfile.TemporaryDirectory() as d:
            with open(os.path.join(d, "default.json"), "w") as f:
                f.write(self.PROCEDURES)
            self.assertTrue(declares_fast_settings(d))
        with tempfile.TemporaryDirectory() as d:
            with open(os.path.join(d, "index.json"), "w") as f:
                f.write('{"settings": {"index.refresh_interval": "5s"}}')
            self.assertFalse(declares_fast_settings(d))

    def test_the_procedure_is_no_longer_left_out_of_geonames(self):
        self.assertNotIn(("geonames", "append-fast-with-conflicts"), tables_module.EXCLUDED_PROCEDURES)
