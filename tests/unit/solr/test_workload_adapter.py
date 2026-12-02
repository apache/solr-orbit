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

"""Unit tests for solrorbit/conversion/adapter.py and the strict mode of the query translator."""

import os
import tempfile
import types
import unittest

from solrorbit.conversion import adapter
from solrorbit.conversion.query import UntranslatableError, translate_to_solr_json_dsl
from solrorbit.conversion.workload_converter import _ADAPTER_MARKER, _adapt_workload_py

OPENSEARCH_BODY = {"query": {"terms": {"name.raw": ["a", "b,c"]}}}
SOLR_BODY = {"query": "*:*", "filter": ["{!terms f=name_raw separator='|'}a|b,c"]}


def _workload(*names):
    return types.SimpleNamespace(collections=[types.SimpleNamespace(name=n) for n in names])


class _Registry:
    def __init__(self):
        self.sources = {}
        self.runners = {}

    def register_param_source(self, name, source):
        self.sources[name] = source

    def register_runner(self, name, runner):
        self.runners[name] = runner


class TestStrictTranslation(unittest.TestCase):
    def test_an_untranslatable_query_raises_in_strict_mode_and_falls_back_otherwise(self):
        body = {"query": {"hybrid": {"queries": []}}}
        with self.assertRaises(UntranslatableError):
            translate_to_solr_json_dsl(body, strict=True)
        self.assertEqual("*:*", translate_to_solr_json_dsl(body)["query"])

    def test_an_unsupported_aggregation_raises_in_strict_mode_and_is_dropped_otherwise(self):
        body = {"size": 0, "aggs": {"s": {"sampler": {"shard_size": 100}}}}
        with self.assertRaises(UntranslatableError):
            translate_to_solr_json_dsl(body, strict=True)
        self.assertNotIn("facet", translate_to_solr_json_dsl(body))

    def test_strict_mode_does_not_leak_into_the_next_call(self):
        translate_to_solr_json_dsl({"query": {"match_all": {}}}, strict=True)
        self.assertEqual("*:*", translate_to_solr_json_dsl({"query": {"hybrid": {}}})["query"])


class TestTranslateParams(unittest.TestCase):
    def test_the_body_is_translated_and_the_workloads_only_collection_is_named(self):
        out = adapter.translate_params({"body": OPENSEARCH_BODY, "index": None}, _workload("geonames"))
        self.assertEqual(SOLR_BODY, out["body"])
        self.assertEqual("geonames", out["collection"])

    def test_a_named_index_or_collection_is_kept(self):
        self.assertNotIn("collection", adapter.translate_params({"body": OPENSEARCH_BODY, "index": "x"}, _workload("g")))
        out = adapter.translate_params({"body": OPENSEARCH_BODY, "collection": "mine"}, _workload("g"))
        self.assertEqual("mine", out["collection"])

    def test_with_several_collections_none_is_chosen(self):
        self.assertNotIn("collection", adapter.translate_params({"body": OPENSEARCH_BODY, "index": None}, _workload("a", "b")))

    def test_params_that_are_not_an_opensearch_search_body_are_untouched(self):
        for params in ({"body": "already a string"}, {"body": [{"index": {}}]}, {"body": {"query": "*:*"}}, {"size": 3}, None):
            self.assertEqual(params, adapter.translate_params(params, _workload("g")))

    def test_a_form_with_no_translation_raises(self):
        with self.assertRaises(UntranslatableError):
            adapter.translate_params({"body": {"query": {"hybrid": {}}}}, _workload("g"))


class TestWrapRegister(unittest.TestCase):
    def test_a_class_source_translates_what_params_returns(self):
        class Source:
            def __init__(self, workload, params, **kwargs):
                self.seen = (workload, params)

            def partition(self, index, total):
                return self

            def params(self):
                return {"body": OPENSEARCH_BODY, "index": None}

        registry = _Registry()
        adapter.wrap_register(lambda r: r.register_param_source("s", Source))(registry)
        source = registry.sources["s"](_workload("geonames"), {"p": 1})
        self.assertEqual(SOLR_BODY, source.params()["body"])
        self.assertEqual("geonames", source.params()["collection"])
        self.assertEqual((source.seen[0], {"p": 1}), source.seen)
        self.assertIs(source, source.partition(0, 1))
        self.assertTrue(isinstance(source, Source))

    def test_a_function_source_translates_what_it_returns(self):
        def source(workload, params, **kwargs):
            return {"body": OPENSEARCH_BODY, "index": None}

        registry = _Registry()
        adapter.wrap_register(lambda r: r.register_param_source("f", source))(registry)
        wrapped = registry.sources["f"]
        self.assertTrue(callable(wrapped) and not isinstance(wrapped, type))
        self.assertEqual(SOLR_BODY, wrapped(_workload("g"), {})["body"])

    def test_other_registrations_pass_through(self):
        def runner():
            pass

        registry = _Registry()
        adapter.wrap_register(lambda r: r.register_runner("r", runner))(registry)
        self.assertIs(runner, registry.runners["r"])


class TestAdaptWorkloadPy(unittest.TestCase):
    def _adapted(self, text):
        with tempfile.TemporaryDirectory() as out:
            path = os.path.join(out, "workload.py")
            with open(path, "w", encoding="utf-8") as f:
                f.write(text)
            _adapt_workload_py(out)
            _adapt_workload_py(out)
            with open(path, encoding="utf-8") as f:
                return f.read()

    def test_a_workload_that_registers_param_sources_gets_the_wrapper_once(self):
        text = "def register(registry):\n    registry.register_param_source('a', object)\n"
        adapted = self._adapted(text)
        self.assertTrue(adapted.startswith(text))
        self.assertEqual(1, adapted.count(_ADAPTER_MARKER))
        self.assertTrue(adapted.rstrip().endswith("register = _wrap_register(register)"))

    def test_other_workloads_are_left_as_they_were(self):
        for text in ("def register(registry):\n    registry.register_runner('r', f)\n",
                     "def register(registry):\n    registry.register_standard_value_source('o', 'f', g)\n"):
            self.assertEqual(text, self._adapted(text))

    def test_without_a_workload_py_nothing_is_written(self):
        with tempfile.TemporaryDirectory() as out:
            _adapt_workload_py(out)
            self.assertEqual([], os.listdir(out))
