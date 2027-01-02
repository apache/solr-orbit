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

"""Unit tests of the converter: expressions."""

import json
import os
import tempfile
import unittest
from solrorbit.conversion import expressions as expressions_module
from solrorbit.conversion import operations as operations_module
from solrorbit.conversion import state as state_module
from solrorbit.conversion.expressions import _lucene_expression
from solrorbit.conversion.workload_converter import (
    convert_opensearch_workload,
)
# the fixtures of this module, which pytest and unittest find by name
from .support import setUpModule, tearDownModule  # noqa: F401


class TestLuceneExpressions(unittest.TestCase):
    """OpenSearch's lang "expression" becomes a function registered in the converted config set."""

    UPSTREAM = "abs(ln(abs(doc['population']) + 1) + doc['location'].lon + doc['location'].lat) * _score"

    def setUp(self):
        state_module.expression_functions.clear()
        state_module.expression_geo_fields.clear()

    def test_document_references_become_positional_arguments(self):
        self.assertEqual(("abs(ln(abs($1) + 1) + $2 + $3)", ["population", "location_lon", "location_lat"], ["location"]),
                         _lucene_expression(self.UPSTREAM))
        self.assertEqual(("$1 * 2 + $1 + $2", ["a", "b"], []), _lucene_expression("doc['a'].value * 2 + doc[\"a\"] + doc['b']"))

    def test_what_a_solr_expression_cannot_hold_is_not_translated(self):
        for source in ("Math.log(doc['a'])", "params.x * doc['a']", "_score + doc['a']", "foo(doc['a'])", "1 + 2"):
            self.assertIsNone(_lucene_expression(source), source)

    def _convert(self, operations, mappings):
        with tempfile.TemporaryDirectory() as src, tempfile.TemporaryDirectory() as dst:
            with open(os.path.join(src, "index.json"), "w") as f:
                json.dump({"mappings": {"properties": mappings}}, f)
            with open(os.path.join(src, "workload.json"), "w") as f:
                json.dump({"indices": [{"name": "c", "body": "index.json"}], "operations": operations, "challenges": []}, f)
            convert_opensearch_workload(src, dst)
            out = {}
            for rel in ("workload.json", "configsets/c/solrconfig.xml", "configsets/c/schema.xml"):
                with open(os.path.join(dst, rel)) as f:
                    out[rel] = f.read()
            return out

    def test_the_operation_calls_a_function_the_config_set_registers(self):
        op = {"name": "my-expression", "operation-type": "search", "body": {"query": {"function_score": {
            "query": {"match_all": {}}, "functions": [{"script_score": {"script": {"source": self.UPSTREAM, "lang": "expression"}}}]}}}}
        out = self._convert([op], {"population": {"type": "long"}, "location": {"type": "geo_point"}})
        body = next(o for o in json.loads(out["workload.json"])["operations"] if o["name"] == "my-expression")["body"]
        self.assertEqual({"query": "{!func}custom_func_my_expression(population,location_lon,location_lat)"}, body)
        solrconfig = out["configsets/c/solrconfig.xml"]
        self.assertIn('<valueSourceParser name="custom_func_my_expression" class="solr.ExpressionValueSourceParser">', solrconfig)
        self.assertIn('<str name="expression">abs(ln(abs($1) + 1) + $2 + $3)</str>', solrconfig)
        self.assertIn('<str name="source">location</str><str name="dest">location_lat</str>', solrconfig)
        self.assertIn('<updateRequestProcessorChain name="geo-split" default="true">', solrconfig)
        self.assertIn('<field name="location_lon" type="pdouble" indexed="false" stored="false" docValues="true" />', out["configsets/c/schema.xml"])

    def test_an_expression_with_a_comparison_leaves_the_config_set_well_formed(self):
        import xml.etree.ElementTree as ET
        source = "doc['population'].value < 1000 && doc['population'].value > 10 ? 1 : 2"
        op = {"name": "my-expression", "operation-type": "search", "body": {"query": {"function_score": {
            "query": {"match_all": {}}, "functions": [{"script_score": {"script": {"source": source, "lang": "expression"}}}]}}}}
        out = self._convert([op], {"population": {"type": "long"}})
        ET.fromstring(out["configsets/c/solrconfig.xml"])
        self.assertIn('<str name="expression">$1 &lt; 1000 &amp;&amp; $1 &gt; 10 ? 1 : 2</str>', out["configsets/c/solrconfig.xml"])

    def test_a_method_call_or_a_java_literal_is_not_expression_syntax(self):
        for source in ("doc['a'].get(1)", "doc['a'].value.intValue()", "doc['a'].size()", "doc['a'] * 10L", "doc['a'] * 1.5f"):
            self.assertIsNone(_lucene_expression(source), source)
        self.assertIsNotNone(_lucene_expression("doc['a'] * 1.5 + 10"))

    def test_over_a_scoring_query_the_inner_score_is_an_argument(self):
        state_module.conversion_setup["collection"] = "c"
        inner = {"range": {"population": {"gte": 1000}}}
        fs = {"function_score": {"query": inner, "boost_mode": "sum",
                                 "functions": [{"script_score": {"script": {"source": self.UPSTREAM, "lang": "expression"}}}]}}
        parts = expressions_module.expression_query("e", fs)
        self.assertEqual("{!func}sum(query($qq),custom_func_e(query($qq),population,location_lon,location_lat))", parts["query"])
        self.assertEqual(["{!query v=$qq}"], parts["filter"])
        self.assertEqual({"qq": "population:[1000 TO *]"}, parts["params"])
        self.assertEqual(("abs(ln(abs($2) + 1) + $3 + $4) * $1", ["query($qq)", "population", "location_lon", "location_lat"]), state_module.expression_functions["custom_func_e"])

    def test_each_boost_mode_combines_the_scores_as_opensearch_does(self):
        state_module.conversion_setup["collection"] = "c"
        expected = {"multiply": "product(query($qq),{f})", "replace": "{f}", "sum": "sum(query($qq),{f})",
                    "avg": "div(sum(query($qq),{f}),2)", "max": "max(query($qq),{f})", "min": "min(query($qq),{f})"}
        for mode, form in expected.items():
            fs = {"function_score": {"query": {"range": {"population": {"gte": 1}}}, "boost_mode": mode,
                                     "functions": [{"script_score": {"script": {"source": "doc['a'] * _score", "lang": "expression"}}}]}}
            self.assertEqual("{!func}" + form.format(f="custom_func_m(query($qq),a)"), expressions_module.expression_query("m", fs)["query"], mode)

    def test_an_inner_query_the_converter_cannot_translate_is_refused(self):
        state_module.conversion_setup["collection"] = "c"
        fs = {"function_score": {"query": {"constant_score": {"filter": {"match_all": {}}}},
                                 "functions": [{"script_score": {"script": {"source": "doc['a'] * _score", "lang": "expression"}}}]}}
        with self.assertRaises(ValueError):
            expressions_module.expression_query("x", fs)

    def _search(self, name, body):
        state_module.conversion_setup["collection"] = "c"
        state_module.excluded_operations.clear()
        op = {"name": name, "operation-type": "search", "body": body}
        skipped = []
        return op, operations_module.convert_operation(op, [], skipped, "", ""), skipped

    def _score_query(self, inner, boost_mode=None):
        fs = {"query": inner, "functions": [{"script_score": {"script": {"source": "doc['a'] * _score", "lang": "expression"}}}]}
        if boost_mode:
            fs["boost_mode"] = boost_mode
        return {"function_score": fs}

    def test_a_clause_of_the_inner_query_that_would_be_dropped_leaves_the_operation_out(self):
        inner = {"bool": {"must": [{"match": {"t": "a"}}, {"more_like_this": {"fields": ["t"], "like": "b"}}]}}
        _, kept, skipped = self._search("scored", {"query": self._score_query(inner)})
        self.assertFalse(kept)
        self.assertEqual(1, len(skipped))

    def test_an_aggregation_beside_the_expression_is_not_dropped_silently(self):
        body = {"query": self._score_query({"match_all": {}}), "size": 0, "aggs": {"x": {"geo_bounds": {"field": "a"}}}}
        _, kept, _skipped = self._search("scored-aggs", body)
        self.assertFalse(kept)

    def test_boost_mode_applies_over_match_all_too(self):
        for mode, form in (("multiply", "{!func}custom_func_m(a)"), ("replace", "{!func}custom_func_m(a)"),
                           ("sum", "{!func}sum(1,custom_func_m(a))"), ("max", "{!func}max(1,custom_func_m(a))")):
            op, kept, _ = self._search("m", {"query": self._score_query({"match_all": {}}, mode)})
            self.assertTrue(kept, mode)
            self.assertEqual(form, op["body"]["query"], mode)

    def test_two_operations_whose_names_spell_alike_keep_their_own_expressions(self):
        state_module.expression_functions.clear()
        first, _, _ = self._search("a-b", {"query": {"function_score": {"query": {"match_all": {}}, "functions": [
            {"script_score": {"script": {"source": "doc['a'] + 1", "lang": "expression"}}}]}}})
        second, _, _ = self._search("a_b", {"query": {"function_score": {"query": {"match_all": {}}, "functions": [
            {"script_score": {"script": {"source": "doc['a'] + 2", "lang": "expression"}}}]}}})
        self.assertNotEqual(first["body"]["query"], second["body"]["query"])
        self.assertEqual({"custom_func_a_b": ("$1 + 1", ["a"]), "custom_func_a_b_2": ("$1 + 2", ["a"])}, state_module.expression_functions)

    def test_without_expressions_the_config_set_is_unchanged(self):
        op = {"name": "s", "operation-type": "search", "body": {"query": {"match_all": {}}}}
        out = self._convert([op], {"location": {"type": "geo_point"}})
        self.assertNotIn("valueSourceParser", out["configsets/c/solrconfig.xml"])
        self.assertNotIn("geo-split", out["configsets/c/solrconfig.xml"])
        self.assertNotIn("location_lat", out["configsets/c/schema.xml"])


class TestExpressionsAreWrittenEscaped(unittest.TestCase):
    def test_the_expression_and_the_geo_field_names_are_escaped_in_the_config_set(self):
        import xml.etree.ElementTree as ET
        state_module.expression_functions.clear()
        state_module.expression_geo_fields.clear()
        state_module.conversion_setup["collection"] = "c"
        state_module.expression_functions["custom_func_x"] = ("$1 < 3 && $2 > 1", ["a", "b"])
        state_module.expression_geo_fields.append("g&h")
        with tempfile.TemporaryDirectory() as out:
            conf = os.path.join(out, "configsets", "c")
            os.makedirs(conf)
            with open(os.path.join(conf, "solrconfig.xml"), "w") as f:
                f.write("<config></config>")
            with open(os.path.join(conf, "schema.xml"), "w") as f:
                f.write("<schema></schema>")
            expressions_module.add_expressions_to_configset(out)
            with open(os.path.join(conf, "solrconfig.xml")) as f:
                text = f.read()
        ET.fromstring(text)
        self.assertIn("$1 &lt; 3 &amp;&amp; $2 &gt; 1", text)
        self.assertIn("g&amp;h", text)
        state_module.expression_functions.clear()
        state_module.expression_geo_fields.clear()
