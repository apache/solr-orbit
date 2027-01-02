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
"""Unit tests for solrorbit/conversion/ingest.py: the update chain that stands for an ingest pipeline of a workload."""

import os
import re
import tempfile
import unittest

from solrorbit.conversion import configset as configset_module
from solrorbit.conversion import leave_out as leave_out_module
from solrorbit.conversion import mappings as mappings_module
from solrorbit.conversion import operations as operations_module
from solrorbit.conversion import state as state_module
from solrorbit.conversion import workload_converter as convert_module
from solrorbit.conversion.ingest import UnsupportedPipeline, expand_grok, handler_name, pipeline_chain, uses_geoip

LINE_PATTERN = (r'%{IPORHOST:clientip} %{HTTPDUSER} %{USER} \[%{TIMESTAMP_ISO8601:@timestamp}\] "(?:%{WORD} %{NOTSPACE:request}'
                r'(?: HTTP/%{NUMBER})?|%{DATA})" %{NUMBER:status} (?:%{NUMBER:size}|-)')
LINE = '40.135.0.0 - - [1998-04-30T14:30:17-05:00] "GET /images/hm_bg.jpg HTTP/1.0" 200 24736'


def _python(regex):
    # the expanded expression is a Java one: an atomic group is the only construct Python's re does not read
    return re.compile(regex.replace("(?>", "(?:"))


class TestExpandGrok(unittest.TestCase):
    def test_only_the_named_patterns_capture_and_in_the_order_of_their_groups(self):
        regex, names = expand_grok(LINE_PATTERN)
        self.assertEqual(["clientip", "@timestamp", "request", "status", "size"], names)
        compiled = _python(regex)
        self.assertEqual(5, compiled.groups)
        found = compiled.search(LINE)
        self.assertEqual(("40.135.0.0", "1998-04-30T14:30:17-05:00", "/images/hm_bg.jpg", "200", "24736"), found.groups())

    def test_a_line_the_pattern_does_not_match_gives_no_group(self):
        self.assertIsNone(_python(expand_grok(LINE_PATTERN)[0]).search("not a log line"))

    def test_a_pattern_the_table_does_not_hold_is_refused_with_its_name(self):
        with self.assertRaisesRegex(UnsupportedPipeline, "NOSUCH"):
            expand_grok("%{NOSUCH:x}")

    def test_a_capture_named_twice_is_refused(self):
        with self.assertRaisesRegex(UnsupportedPipeline, "named twice"):
            expand_grok("%{WORD:a} %{WORD:a}")

    def test_a_group_of_a_literal_part_does_not_capture(self):
        regex, names = expand_grok(r"(?:a|b)(c) %{WORD:w}")
        self.assertEqual(["w"], names)
        self.assertEqual(1, _python(regex).groups)


class TestPipelineChain(unittest.TestCase):
    GROK = {"processors": [{"grok": {"field": "message", "patterns": [LINE_PATTERN]}}]}

    def test_a_grok_pipeline_clones_cuts_drops_and_parses_the_date(self):
        xml = pipeline_chain("p-grok", self.GROK, {"@timestamp": "pdate"})
        self.assertEqual(5, xml.count("CloneFieldUpdateProcessorFactory"))
        self.assertEqual(5, xml.count("RegexReplaceProcessorFactory"))
        self.assertEqual(1, xml.count("RemoveBlankFieldUpdateProcessorFactory"))
        self.assertEqual(1, xml.count("ParseDateFieldUpdateProcessorFactory"))
        self.assertIn('<str name="replacement">$5</str>', xml)
        self.assertIn('name="/update/p-grok"', xml)
        self.assertIn("<updateRequestProcessorChain name=\"p-grok\">", xml)
        self.assertLess(xml.index("RegexReplaceProcessorFactory"), xml.index("RemoveBlankField"))
        self.assertLess(xml.index("RemoveBlankField"), xml.index("ParseDateField"))

    def test_no_date_is_parsed_when_the_capture_is_not_a_date_field(self):
        self.assertNotIn("ParseDateField", pipeline_chain("p", self.GROK, {"@timestamp": "string"}))

    def test_the_expression_is_xml_escaped(self):
        xml = pipeline_chain("p", {"processors": [{"grok": {"field": "m", "patterns": ["%{WORD:w}<x>"]}}]}, {})
        self.assertIn("&lt;x&gt;", xml)

    def test_the_baseline_matches_no_field(self):
        body = {"processors": [{"uppercase": {"field": "doesnotexist", "ignore_missing": True}}]}
        xml = pipeline_chain("base", body, {}, known_fields={"message"})
        self.assertIn('IgnoreFieldUpdateProcessorFactory"><str name="fieldName">doesnotexist', xml)

    def test_an_uppercase_of_a_field_of_the_schema_is_refused(self):
        body = {"processors": [{"uppercase": {"field": "message", "ignore_missing": True}}]}
        with self.assertRaisesRegex(UnsupportedPipeline, "upper-cases"):
            pipeline_chain("p", body, {}, known_fields={"message"})

    def test_options_patterns_and_processors_without_a_counterpart_are_refused_with_the_reason(self):
        cases = [
            ({"grok": {"field": "m", "patterns": ["%{WORD:a}"], "ignore_missing": True}}, "options"),
            ({"grok": {"field": "m", "patterns": ["%{WORD:a}", "%{WORD:b}"]}}, "more than one pattern"),
            ({"grok": {"field": "m", "patterns": ["%{WORD}"]}}, "no capture"),
            ({"geoip": {"field": "clientip", "target_field": "x"}}, "options"),
            ({"geoip": {"field": "clientip", "properties": ["city_name"]}}, "other properties"),
            ({"set": {"field": "a", "value": 1}}, "'set' processor"),
        ]
        for processor, reason in cases:
            with self.assertRaisesRegex(UnsupportedPipeline, reason):
                pipeline_chain("p", {"processors": [processor]}, {})

    def test_geoip_is_the_class_of_the_workload_with_the_database_of_the_user(self):
        body = {"processors": [{"geoip": {"field": "clientip", "properties": ["city_name", "country_name", "location"]}}]}
        xml = pipeline_chain("g", body, {})
        self.assertIn('<processor class="org.solrorbit.geoip.GeoIpUpdateProcessorFactory">', xml)
        self.assertIn("${geoip.database:/opt/geoip/GeoLite2-City.mmdb}", xml)
        self.assertIn('<str name="fieldName">clientip</str>', xml)
        self.assertTrue(uses_geoip(body))
        self.assertFalse(uses_geoip(self.GROK))

    def test_a_refusal_of_a_known_kind_is_specific_and_an_unknown_processor_is_not(self):
        with self.assertRaises(UnsupportedPipeline) as known:
            pipeline_chain("p", {"processors": [{"geoip": {"field": "a", "target_field": "x"}}]}, {})
        with self.assertRaises(UnsupportedPipeline) as other:
            pipeline_chain("p", {"processors": [{"text_embedding": {}}]}, {})
        self.assertTrue(known.exception.specific)
        self.assertFalse(other.exception.specific)

    def test_the_handler_name_keeps_only_safe_characters(self):
        self.assertEqual("update/a_b-c.d", handler_name("a b-c.d"))


class TestBulkThroughAChain(unittest.TestCase):
    def setUp(self):
        self.addCleanup(state_module.ingest_chains.clear)
        self.addCleanup(state_module.ingest_refused.clear)
        self.addCleanup(state_module.excluded_operations.clear)

    def test_collecting_sorts_the_pipelines(self):
        mappings_module.collect_ingest_pipelines({"x": [
            {"operation-type": "put-pipeline", "id": "ok", "body": {"processors": [{"grok": {"field": "m", "patterns": ["%{WORD:a}"]}}]}},
            {"operation-type": "put-pipeline", "id": "geo", "body": {"processors": [{"geoip": {"field": "ip", "target_field": "x"}}]}},
            {"operation-type": "put-pipeline", "id": "embed", "body": {"processors": [{"text_embedding": {"field_map": {"a": "b"}}}]}}]})
        self.assertEqual({"ok"}, set(state_module.ingest_chains))
        self.assertEqual({"geo"}, set(state_module.ingest_refused))

    def test_a_bulk_of_a_pipeline_with_a_chain_is_indexed_by_its_handler(self):
        state_module.ingest_chains["p"] = {}
        op = {"name": "idx", "operation-type": "bulk", "bulk-size": 10, "pipeline": "p"}
        self.assertTrue(operations_module.convert_operation(op, [], [], "", ""))
        self.assertEqual("update/p", op["update-handler"])
        self.assertNotIn("pipeline", op)

    def test_a_bulk_of_a_pipeline_without_a_chain_is_left_out_with_the_reason(self):
        state_module.ingest_refused["g"] = "its geoip processor has options"
        skipped = []
        op = {"name": "idx-g", "operation-type": "bulk", "bulk-size": 10, "pipeline": "g"}
        self.assertFalse(operations_module.convert_operation(op, [], skipped, "", ""))
        self.assertIn("geoip processor has options", state_module.excluded_operations["idx-g"])


class TestTaskOfATemplatedOperationName(unittest.TestCase):
    def test_the_task_is_cut_when_the_operation_its_default_names_is_left_out(self):
        out = tempfile.mkdtemp()
        os.makedirs(os.path.join(out, "test_procedures"))
        path = os.path.join(out, "test_procedures", "default.json")
        text = ('[{"name": "proc", "schedule": [\n'
                '{"operation": "create-x-{{ p | default(\'base\') }}-pipeline"},\n'
                '{"operation": "index-{{ p | default(\'base\') }}-pipeline"}]}]')
        with open(path, "w") as f:
            f.write(text)
        self.addCleanup(state_module.excluded_operations.clear)
        state_module.excluded_operations["create-x-base-pipeline"] = "reason"
        leave_out_module.remove_excluded_tasks(out, "w", [])
        with open(path) as f:
            kept = f.read()
        self.assertNotIn("create-x-", kept)
        self.assertIn("index-{{ p | default('base') }}-pipeline", kept)


class TestGeoipConfigSets(unittest.TestCase):
    """A chain that names the class of the workload loads only on a node that has it, and a config set that does not load fails the creation
    of the collection: those chains are in config sets of their own, which the procedure takes when the pipeline is chosen."""

    def setUp(self):
        self.addCleanup(state_module.geoip_operations.clear)

    def test_the_procedure_takes_the_variant_for_the_value_that_names_the_geoip_operation(self):
        state_module.geoip_operations.add("index-with-ingest-geoip-pipeline")
        out = tempfile.mkdtemp()
        os.makedirs(os.path.join(out, "test_procedures"))
        path = os.path.join(out, "test_procedures", "default.json")
        with open(path, "w") as f:
            f.write('[{"name": "p", "schedule": [\n{{ benchmark.collect(parts="../common_operations/delete_collection.json") }},\n'
                    '{{ benchmark.collect(parts="../common_operations/create_collection.json") }},\n'
                    '{"operation": "index-with-ingest-{{ingest_pipeline | default(\'baseline\')}}-pipeline"}]}]')
        convert_module._take_geoip_configsets(out)
        with open(path) as f:
            text = f.read()
        one = ('{% if ingest_pipeline is defined and (ingest_pipeline == "geoip") %}{% with configset_suffix="_geoip" %}'
               '{{ benchmark.collect(parts="../common_operations/@@_collection.json") }}{% endwith %}{% else %}'
               '{{ benchmark.collect(parts="../common_operations/@@_collection.json") }}{% endif %}')
        self.assertIn(one.replace("@@", "delete"), text)
        self.assertIn(one.replace("@@", "create"), text)

    def test_a_procedure_without_a_templated_geoip_operation_is_left_as_it_is(self):
        state_module.geoip_operations.add("index-with-ingest-geoip-pipeline")
        out = tempfile.mkdtemp()
        os.makedirs(os.path.join(out, "test_procedures"))
        path = os.path.join(out, "test_procedures", "default.json")
        text = ('[{"name": "p", "schedule": [\n{{ benchmark.collect(parts="../common_operations/create_collection.json") }},\n'
                '{"operation": "index-with-ingest-{{ingest_pipeline | default(\'baseline\')}}-other"}]}]')
        with open(path, "w") as f:
            f.write(text)
        convert_module._take_geoip_configsets(out)
        with open(path) as f:
            self.assertEqual(text, f.read())

    def test_the_geoip_chain_is_only_in_the_variant_of_the_config_set(self):
        pipelines = {"g": {"processors": [{"geoip": {"field": "clientip"}}]},
                     "b": {"processors": [{"uppercase": {"field": "nothing", "ignore_missing": True}}]}}
        self.addCleanup(state_module.ingest_chains.clear)
        state_module.ingest_chains.update(pipelines)
        out = tempfile.mkdtemp()
        configset_module._generate_configset("c", {"clientip": {"type": "keyword"}}, out)
        with open(os.path.join(out, "configsets", "c", "solrconfig.xml")) as f:
            plain = f.read()
        with open(os.path.join(out, "configsets", "c_geoip", "solrconfig.xml")) as f:
            variant = f.read()
        self.assertNotIn("GeoIpUpdateProcessorFactory", plain)
        self.assertNotIn("/update/g", plain)
        self.assertIn('name="/update/b"', plain)
        self.assertIn("GeoIpUpdateProcessorFactory", variant)
        self.assertIn('name="/update/b"', variant)
        self.assertTrue(os.path.isfile(os.path.join(out, "configsets", "c_geoip", "schema.xml")))
