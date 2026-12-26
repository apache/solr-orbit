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

"""Unit tests of the converter: queries."""

import json
import jinja2
import math
import os
import tempfile
import unittest
from solrorbit.conversion import state as state_module
from solrorbit.conversion import nested
from unittest import mock
from solrorbit.conversion import workload_converter as convert_module
from solrorbit.conversion.operations import (
    convert_operation,
    _sampled_search,
)
from solrorbit.conversion.workload_converter import (
    convert_opensearch_workload,
)
from solrorbit.conversion.query import (
    UntranslatableError,
    set_nested_fields_present,
    set_nested_leaf_types,
    set_search_pipelines,
    translate_to_solr_json_dsl,
    _convert_aggregations_to_facets,
    _calendar_interval_to_solr_gap,
    _fixed_interval_to_solr_gap,
)
# the fixtures of this module, which pytest and unittest find by name
from .support import setUpModule, tearDownModule  # noqa: F401
from .support import temp_dir


class TestPreFilterTwinIsLeftOut(unittest.TestCase):
    def _kept(self, name, **change):
        op = {"name": name, "operation-type": "search", "body": {"query": {"match_all": {}}}}
        op.update(change)
        with mock.patch.dict(state_module.excluded_operations), mock.patch.dict(state_module.skip_reasons):
            return convert_operation(op, [], [], "", "")

    def test_the_twin_that_turns_the_pre_filter_off_is_left_out(self):
        self.assertFalse(self._kept("sort_no_can_match_shortcut", **{"request-params": {"pre_filter_shard_size": 100000}}))

    def test_the_other_twin_stays(self):
        self.assertTrue(self._kept("sort_can_match_shortcut"))


class TestQueryString(unittest.TestCase):
    def test_a_query_string_keeps_its_text_and_searches_every_field_for_a_bare_term(self):
        body = translate_to_solr_json_dsl({"query": {"query_string": {"query": "message: monkey jackal bear"}}})
        self.assertEqual("(message: monkey jackal bear)", body["query"])
        self.assertEqual("_text_", body["params"]["df"])

    def test_a_query_string_inside_a_bool_is_one_required_clause(self):
        body = translate_to_solr_json_dsl({"query": {"bool": {"must": [
            {"term": {"process.name": "kernel"}},
            {"query_string": {"query": "message: monkey jackal bear"}}]}}})
        self.assertEqual("+(process_name:kernel) +((message: monkey jackal bear))", body["query"])
        self.assertEqual("_text_", body["params"]["df"])

    def test_a_request_without_a_query_string_gets_no_default_field(self):
        self.assertNotIn("params", translate_to_solr_json_dsl({"query": {"match": {"message": "monkey"}}}))

    def test_a_match_of_several_words_puts_all_of_them_on_its_field(self):
        body = translate_to_solr_json_dsl({"query": {"match": {"text": {"query": "What are some projects?"}}}}, strict=True)
        self.assertEqual("text:(What are some projects\\?)", body["query"])
        self.assertNotIn("params", body)

    def test_a_match_of_several_words_next_to_a_neural_query_in_a_bool_keeps_its_grouping(self):
        body = translate_to_solr_json_dsl({"query": {"bool": {"should": [
            {"match": {"text": {"query": "best science projects"}}},
            {"neural": {"passage_embedding": {"query_text": "best science projects", "model_id": "m", "k": 10}}}]}}}, strict=True)
        self.assertTrue(body["query"].startswith("(text:(best science projects) _query_:"), body["query"])

    def test_a_match_of_one_word_is_written_as_before(self):
        self.assertEqual("message:monkey", translate_to_solr_json_dsl({"query": {"match": {"message": "monkey"}}})["query"])

    def test_a_setting_that_changes_the_answer_is_not_translated(self):
        for conf in ({"query": "a b", "default_operator": "AND"}, {"query": "a", "fields": ["message"]},
                     {"query": "agent.name:x"}, {"query": "a", "default_field": "message"}):
            with self.assertLogs("solrorbit.conversion.query", level="WARNING"):
                self.assertEqual("*:*", translate_to_solr_json_dsl({"query": {"query_string": conf}})["query"])


class TestCollapse(unittest.TestCase):
    def test_collapse_becomes_grouping_on_the_field(self):
        body = translate_to_solr_json_dsl({"query": {"match_all": {}}, "collapse": {"field": "host.name"}, "size": 10})
        self.assertEqual({"group": "true", "group.field": "host_name"}, body["params"])
        self.assertEqual(10, body["limit"])

    def test_a_request_without_collapse_is_not_grouped(self):
        self.assertNotIn("params", translate_to_solr_json_dsl({"query": {"match_all": {}}}))

    def test_a_collapse_with_inner_hits_is_not_translated_and_says_so(self):
        with self.assertLogs("solrorbit.conversion.query", level="WARNING"):
            body = translate_to_solr_json_dsl({"query": {"match_all": {}}, "collapse": {"field": "f", "inner_hits": {"name": "x"}}})
        self.assertNotIn("params", body)

    def test_in_strict_mode_a_collapse_with_inner_hits_leaves_the_operation_out(self):
        from solrorbit.conversion.query import UntranslatableError
        with self.assertRaises(UntranslatableError):
            translate_to_solr_json_dsl({"query": {"match_all": {}}, "collapse": {"field": "f", "inner_hits": {"name": "x"}}}, strict=True)


class TestFilterGlobalAndPostFilter(unittest.TestCase):
    def test_a_filter_aggregation_is_a_query_facet_with_its_sub_aggregations(self):
        body = translate_to_solr_json_dsl({"size": 0, "aggs": {"a": {"filter": {"term": {"cloud.region": "us-east-1"}},
                                                                    "aggs": {"m": {"avg": {"field": "metrics.size"}}}}}})
        self.assertEqual({"type": "query", "q": "cloud_region:us\\-east\\-1", "facet": {"m": "avg(metrics_size)"}}, body["facet"]["a"])

    def test_filters_become_one_query_facet_per_name(self):
        body = translate_to_solr_json_dsl({"size": 0, "aggs": {"a": {"filters": {"filters": {
            "east": {"term": {"cloud.region": "us-east-1"}}, "west": {"term": {"cloud.region": "us-west-2"}}}}}}})
        self.assertEqual({"a_east": {"type": "query", "q": "cloud_region:us\\-east\\-1"},
                          "a_west": {"type": "query", "q": "cloud_region:us\\-west\\-2"}}, body["facet"])

    def test_anonymous_filters_and_other_bucket_are_not_translated(self):
        for conf in ({"filters": [{"term": {"a": "b"}}]}, {"filters": {"x": {"term": {"a": "b"}}}, "other_bucket": True}):
            with self.assertLogs("solrorbit.conversion.query", level="WARNING"):
                self.assertNotIn("facet", translate_to_solr_json_dsl({"aggs": {"a": {"filters": conf}}}))

    def test_a_global_aggregation_leaves_the_query_and_its_filters_through_a_tag(self):
        body = translate_to_solr_json_dsl({"query": {"bool": {"must": {"match": {"message": "monkey"}}, "filter": {"term": {"process.name": "kernel"}}}},
                                           "aggs": {"all": {"global": {}, "aggs": {"t": {"avg": {"field": "metrics.size"}}}}}})
        self.assertTrue(body["query"].startswith("{!tag=q}"))
        self.assertEqual(["{!tag=q}process_name:kernel"], body["filter"])
        self.assertEqual({"type": "query", "q": "*:*", "domain": {"excludeTags": ["q", "pf"]}, "facet": {"t": "avg(metrics_size)"}}, body["facet"]["all"])

    def test_a_request_without_global_is_not_tagged(self):
        body = translate_to_solr_json_dsl({"query": {"match": {"message": "monkey"}}, "aggs": {"t": {"avg": {"field": "metrics.size"}}}})
        self.assertEqual("message:monkey", body["query"])

    def test_a_post_filter_narrows_the_hits_and_not_the_aggregations(self):
        body = translate_to_solr_json_dsl({"query": {"match": {"message": "monkey"}}, "post_filter": {"term": {"cloud.region": "sa-east-1"}},
                                           "aggs": {"by": {"terms": {"field": "cloud.region"}}, "m": {"avg": {"field": "metrics.size"}}}})
        self.assertEqual(["{!tag=pf}cloud_region:sa\\-east\\-1"], body["filter"])
        self.assertEqual({"excludeTags": ["pf"]}, body["facet"]["by"]["domain"])
        self.assertEqual({"type": "query", "q": "*:*", "domain": {"excludeTags": ["pf"]}, "facet": {"value": "avg(metrics_size)"}}, body["facet"]["m"])

    def test_a_post_filter_without_aggregations_is_just_a_tagged_filter(self):
        body = translate_to_solr_json_dsl({"query": {"match_all": {}}, "post_filter": {"term": {"a": "b"}}})
        self.assertEqual(["{!tag=pf}a:b"], body["filter"])
        self.assertNotIn("facet", body)


class TestSpanIntervalsMinScoreAdjacency(unittest.TestCase):
    NEAR = {"span_near": {"clauses": [{"span_term": {"message": "monkey"}}, {"span_term": {"message": "jackal"}}], "slop": 10, "in_order": False}}

    def test_span_near_is_an_xmlparser_clause_in_a_nested_query(self):
        body = translate_to_solr_json_dsl({"query": self.NEAR})
        self.assertEqual("_query_:\"{!xmlparser}<SpanNear slop='10' inOrder='false'><SpanTerm fieldName='message'>monkey</SpanTerm>"
                         "<SpanTerm fieldName='message'>jackal</SpanTerm></SpanNear>\"", body["query"])

    def test_in_order_defaults_to_true_and_nested_span_near_is_carried(self):
        inner = {"span_near": {"clauses": [{"span_term": {"a": "x"}}, {"span_term": {"a": "y"}}], "slop": 0}}
        body = translate_to_solr_json_dsl({"query": {"span_near": {"clauses": [inner, {"span_term": {"a": "z"}}], "slop": 2}}})
        self.assertIn("<SpanNear slop='2' inOrder='true'><SpanNear slop='0' inOrder='true'>", body["query"])

    def test_a_span_clause_that_is_not_carried_is_not_translated(self):
        for node in ({"span_near": {"clauses": [{"span_term": {"a": "x"}}, {"span_first": {}}], "slop": 1}},
                     {"span_near": {"clauses": [{"span_term": {"a": "x"}}, {"span_term": {"a": "y"}}], "slop": -1}},
                     {"span_near": {"clauses": [{"span_term": {"a": "x"}}], "slop": 1}},
                     {"span_near": {"clauses": [{"span_term": {"a": "x"}}, {"span_term": {"a": "y"}}], "slop": 1, "boost": 2}}):
            with self.assertLogs("solrorbit.conversion.query", level="WARNING"):
                self.assertEqual("*:*", translate_to_solr_json_dsl({"query": node})["query"], node)

    def test_intervals_keeps_its_json_in_a_nested_query_with_the_field_as_df(self):
        spec = {"all_of": {"ordered": True, "intervals": [{"match": {"query": "monkey"}}, {"match": {"query": "rabbit"}}]}}
        body = translate_to_solr_json_dsl({"query": {"intervals": {"message": spec}}})
        self.assertTrue(body["query"].startswith('_query_:"{!intervals df=message}{\\"all_of\\":{\\"ordered\\":true,'), body["query"])

    def test_an_intervals_rule_that_was_not_compared_is_not_translated(self):
        for spec in ({"prefix": {"prefix": "mon"}}, {"any_of": {"intervals": [{"match": {"query": "a"}}]}},
                     {"match": {"query": "a", "analyzer": "keyword"}}, {"all_of": {"intervals": [{"match": {"query": "a"}}], "filter": {}}}):
            with self.assertLogs("solrorbit.conversion.query", level="WARNING"):
                self.assertEqual("*:*", translate_to_solr_json_dsl({"query": {"intervals": {"message": spec}}})["query"], spec)

    def test_min_score_is_a_filter_on_the_score_of_the_query(self):
        body = translate_to_solr_json_dsl({"min_score": 0.5, "query": {"match": {"message": "monkey"}}})
        self.assertEqual(["{!frange l=0.5}query($q)"], body["filter"])

    def test_a_request_without_min_score_gets_no_score_filter(self):
        self.assertNotIn("filter", translate_to_solr_json_dsl({"query": {"match": {"message": "monkey"}}}))

    def test_adjacency_matrix_is_one_facet_per_filter_and_one_per_sorted_pair(self):
        filters = {"west": {"term": {"cloud.region": "us-west-2"}}, "east": {"term": {"cloud.region": "us-east-1"}},
                   "kernel": {"term": {"process.name": "kernel"}}}
        facets = translate_to_solr_json_dsl({"size": 0, "aggs": {"a": {"adjacency_matrix": {"filters": filters}}}})["facet"]
        self.assertEqual(["a_east", "a_east&kernel", "a_east&west", "a_kernel", "a_kernel&west", "a_west"], sorted(facets))
        self.assertEqual("(cloud_region:us\\-east\\-1) AND (process_name:kernel)", facets["a_east&kernel"]["q"])

    def test_adjacency_matrix_with_a_separator_or_one_filter_is_not_translated(self):
        for conf in ({"filters": {"a": {"term": {"x": "y"}}, "b": {"term": {"x": "z"}}}, "separator": "|"}, {"filters": {"a": {"term": {"x": "y"}}}}):
            with self.assertLogs("solrorbit.conversion.query", level="WARNING"):
                self.assertNotIn("facet", translate_to_solr_json_dsl({"aggs": {"a": {"adjacency_matrix": conf}}}))


class TestSearchBodiesNothingNamesAreNotCopied(unittest.TestCase):
    def _convert(self, extra):
        src, dst = temp_dir(), temp_dir()
        os.makedirs(os.path.join(src, "queries"))
        with open(os.path.join(src, "workload.json"), "w") as f:
            f.write('{"version": 2, "indices": [], "operations": [{"name": "match-all", "operation-type": "search",'
                    ' "body": {"query": {"match_all": {}}}}], "test_procedures": [{"name": "p", "schedule": [{"operation": "match-all"}]}]}')
        for rel, text in {"queries/unused.json": '{"query": {"term": {"a": "b"}}}', "queries/used.json": '{"query": {"term": {"a": "c"}}}',
                          "queries/data.json": '{"rows": [1, 2]}', **extra}.items():
            with open(os.path.join(src, rel), "w") as f:
                f.write(text)
        convert_opensearch_workload(src, dst)
        return dst

    def test_a_search_body_that_nothing_names_is_left_behind(self):
        dst = self._convert({"params.py": "# no mention of a query file here\n"})
        self.assertFalse(os.path.exists(os.path.join(dst, "queries", "unused.json")))

    def test_one_a_param_source_names_is_copied(self):
        dst = self._convert({"params.py": "path = 'queries/used.json'\n"})
        self.assertTrue(os.path.exists(os.path.join(dst, "queries", "used.json")))
        self.assertFalse(os.path.exists(os.path.join(dst, "queries", "unused.json")))

    def test_a_json_file_that_is_not_a_search_body_is_copied(self):
        dst = self._convert({})
        self.assertTrue(os.path.exists(os.path.join(dst, "queries", "data.json")))


    def test_an_opensearch_index_body_is_left_behind_because_the_config_set_replaces_it(self):
        dst = self._convert({"queries/index-body.json": '{"settings": {"index": {"knn": true}}, "mappings": {"properties": {"a": {"type": "keyword"}}}}'})
        self.assertFalse(os.path.exists(os.path.join(dst, "queries", "index-body.json")))
        self.assertTrue(os.path.exists(os.path.join(dst, "queries", "data.json")))


    def test_a_python_file_without_a_licence_header_gets_the_apache_header_and_one_with_a_header_is_copied_as_it_is(self):
        dst = self._convert({"plain.py": "import os\n", "headed.py": "# SPDX-License-Identifier: Apache-2.0\nimport os\n"})
        with open(os.path.join(dst, "plain.py")) as f:
            plain = f.read()
        self.assertTrue(plain.startswith("# Licensed to the Apache Software Foundation (ASF)"))
        self.assertTrue(plain.endswith("# limitations under the License.\n\nimport os\n"))
        with open(os.path.join(dst, "headed.py")) as f:
            self.assertEqual("# SPDX-License-Identifier: Apache-2.0\nimport os\n", f.read())


class TestNeuralQuery(unittest.TestCase):
    """A neural query ends in Lucene's KnnFloatVectorQuery over the embedding of the text in both engines: Solr's knn_text_to_vector parser."""

    @staticmethod
    def _q(spec, **kw):
        return translate_to_solr_json_dsl({"query": {"neural": {"passage_embedding": spec}}}, strict=True, **kw)["query"]

    def test_a_neural_query_is_the_text_to_vector_parser_on_the_field(self):
        self.assertEqual(
            '_query_:"{!knn_text_to_vector model=text-to-vector f=passage_embedding topK=10}rapid tests"',
            self._q({"query_text": "rapid tests", "model_id": "", "k": 10}))

    def test_a_quote_in_the_text_stays_inside_the_clause(self):
        self.assertIn('}say \\"rapid\\" tests"', self._q({"query_text": 'say "rapid" tests', "model_id": "", "k": 3}))

    def test_a_parameter_for_k_is_carried_as_it_is(self):
        self.assertIn("topK=__J_0__}", self._q({"query_text": "t", "model_id": "", "k": "__J_0__"}))

    def test_an_option_that_is_not_carried_leaves_the_query_untranslated(self):
        for extra in ({"filter": {"term": {"a": 1}}}, {"min_score": 0.5}, {"max_distance": 3}, {"method_parameters": {"ef_search": 5}}):
            with self.assertRaises(UntranslatableError, msg=str(extra)):
                self._q(dict({"query_text": "t", "model_id": "", "k": 5}, **extra))

    def test_a_query_without_text_or_k_is_not_translated(self):
        for spec in ({"model_id": "", "k": 5}, {"query_text": "t", "model_id": ""}, {"query_text": "", "k": 5}):
            with self.assertRaises(UntranslatableError, msg=str(spec)):
                self._q(spec)

    def test_outside_strict_mode_a_neural_query_is_not_match_all(self):
        self.assertNotEqual("*:*", translate_to_solr_json_dsl(
            {"query": {"neural": {"v": {"query_text": "t", "model_id": "", "k": 5}}}})["query"])


class TestPrefixWildcardAndRegexp(unittest.TestCase):
    """prefix, wildcard and regexp end in Lucene's PrefixQuery, WildcardQuery and RegexpQuery over the terms of the field in both engines."""

    @staticmethod
    def _q(kind, value, **more):
        return translate_to_solr_json_dsl({"size": 0, "track_total_hits": True, "query": {kind: {"message": dict({"value": value}, **more)}}},
                                          strict=True)["query"]

    def test_a_prefix_is_the_prefix_parser_which_does_not_analyse_the_value(self):
        self.assertEqual('_query_:"{!prefix f=message}s"', self._q("prefix", "s"))

    def test_a_prefix_with_an_upper_case_letter_is_carried_as_it_is(self):
        self.assertEqual('_query_:"{!prefix f=message}S"', self._q("prefix", "S"))

    def test_a_wildcard_and_a_regexp_are_written_in_the_lucene_syntax(self):
        self.assertEqual("message:s*a*", self._q("wildcard", "s*a*"))
        self.assertEqual("message:m?nkey", self._q("wildcard", "m?nkey"))
        self.assertEqual("message:/s.*/", self._q("regexp", "s.*"))

    def test_the_other_characters_of_a_wildcard_are_escaped_and_a_slash_of_a_regexp_is(self):
        self.assertEqual("message:ip\\-1*", self._q("wildcard", "ip-1*"))
        self.assertEqual("message:/a\\/b.*/", self._q("regexp", "a/b.*"))

    def test_a_field_name_is_normalised_like_the_other_queries(self):
        body = translate_to_solr_json_dsl({"query": {"wildcard": {"log.file.path": {"value": "/var/log/*"}}}}, strict=True)
        self.assertEqual("log_file_path:\\/var\\/log\\/*", body["query"])

    def test_an_upper_case_wildcard_or_regexp_is_not_translated_because_solr_lower_cases_it(self):
        # measured on 116,000,000 documents: OpenSearch 0 for "S*" and "[A-Z].*", Solr's Lucene syntax 97,207,923 and 116,000,000
        for kind, value in (("wildcard", "S*"), ("regexp", "[A-Z].*"), ("regexp", "\\D+")):
            with self.assertRaises(UntranslatableError, msg=value):
                self._q(kind, value)

    def test_settings_that_are_not_carried_and_values_that_cannot_be_written_are_not_translated(self):
        for kind, value, more in (("prefix", "s", {"case_insensitive": True}), ("wildcard", "s*", {"rewrite": "scoring_boolean"}),
                                  ("regexp", "s.*", {"flags": "ALL"}), ("regexp", "s.*", {"max_determinized_states": 100}),
                                  ("wildcard", "a b*", {}), ("wildcard", "a\\*b", {}), ("wildcard", "*", {}), ("prefix", "", {})):
            with self.assertRaises(UntranslatableError, msg=(kind, value, more)):
                self._q(kind, value, **more)

    def test_a_clause_of_a_bool_query_keeps_its_nested_form(self):
        body = translate_to_solr_json_dsl({"query": {"bool": {"must": [{"prefix": {"message": {"value": "s"}}}, {"term": {"a": "b"}}]}}}, strict=True)
        self.assertEqual('+(_query_:"{!prefix f=message}s") +(a:b)', body["query"])


class TestCalendarIntervalToSolrGap(unittest.TestCase):
    def test_known_intervals(self):
        self.assertEqual("+1DAY", _calendar_interval_to_solr_gap("day"))
        self.assertEqual("+1MONTH", _calendar_interval_to_solr_gap("month"))
        self.assertEqual("+1YEAR", _calendar_interval_to_solr_gap("year"))
        self.assertEqual("+1HOUR", _calendar_interval_to_solr_gap("hour"))
        self.assertEqual("+7DAYS", _calendar_interval_to_solr_gap("week"))
        self.assertEqual("+3MONTHS", _calendar_interval_to_solr_gap("quarter"))

    def test_names_are_case_insensitive(self):
        self.assertEqual("+1MONTH", _calendar_interval_to_solr_gap("MONTH"))

    def test_single_unit_abbreviations_are_case_sensitive(self):
        """OpenSearch reads 1M as a month and 1m as a minute; both occur in real workloads."""
        self.assertEqual("+1MONTH", _calendar_interval_to_solr_gap("1M"))
        self.assertEqual("+1MINUTE", _calendar_interval_to_solr_gap("1m"))

    def test_not_a_calendar_interval(self):
        self.assertIsNone(_calendar_interval_to_solr_gap("fortnight"))
        self.assertIsNone(_calendar_interval_to_solr_gap("60d"))


class TestFixedIntervalToSolrGap(unittest.TestCase):
    def test_every_unit_opensearch_accepts(self):
        self.assertEqual("+2699999MILLI", _fixed_interval_to_solr_gap("2699999ms"))
        self.assertEqual("+30SECOND", _fixed_interval_to_solr_gap("30s"))
        self.assertEqual("+90MINUTE", _fixed_interval_to_solr_gap("90m"))
        self.assertEqual("+3HOUR", _fixed_interval_to_solr_gap("3h"))
        self.assertEqual("+60DAY", _fixed_interval_to_solr_gap("60d"))
        self.assertEqual("+2000DAY", _fixed_interval_to_solr_gap("2000d"))

    def test_not_a_fixed_interval(self):
        self.assertIsNone(_fixed_interval_to_solr_gap("month"))
        self.assertIsNone(_fixed_interval_to_solr_gap("1M"))
        self.assertIsNone(_fixed_interval_to_solr_gap("60"))


class TestSearchBodiesWithoutAQuery(unittest.TestCase):
    def _convert(self, body):
        op = {"name": "country_agg", "operation-type": "search", "body": body}
        convert_operation(op, [], [], "", "")
        return op["body"]

    def test_aggs_only_body_is_translated(self):
        body = self._convert({"size": 0, "aggs": {"by_country": {"terms": {"field": "country_code.raw"},
                                                                  "aggs": {"total": {"sum": {"field": "population"}}}}}})
        self.assertEqual("*:*", body["query"])
        self.assertEqual(0, body["limit"])
        self.assertEqual({"type": "terms", "field": "country_code_raw", "overrequest": 15, "facet": {"total": "sum(population)"}},
                         body["facet"]["by_country"])

    def test_size_only_body_is_translated(self):
        self.assertEqual({"query": "*:*", "limit": 5}, self._convert({"size": 5}))

    def test_body_that_already_holds_a_solr_query_string_is_left_alone(self):
        body = {"query": "country_code:NL", "limit": 5}
        self.assertEqual(body, self._convert(dict(body)))


class TestFunctionScore(unittest.TestCase):
    """function_score with one function over match_all becomes a Solr function query; each row was compared per document."""

    @staticmethod
    def _q(fs):
        return translate_to_solr_json_dsl({"query": {"function_score": fs}})["query"]

    def test_field_value_factor_modifiers(self):
        x = "product(population,1.2)"
        expected = {"none": x, "log": f"log({x})", "log1p": f"log(sum({x},1))", "log2p": f"log(sum({x},2))",
                    "ln": f"ln({x})", "ln1p": f"ln(sum({x},1))", "ln2p": f"ln(sum({x},2))",
                    "square": f"pow({x},2)", "sqrt": f"sqrt({x})", "reciprocal": f"recip({x},1,1,0)"}
        for modifier, expr in expected.items():
            fvf = {"field": "population", "factor": 1.2, "modifier": modifier}
            self.assertEqual("{!func}" + expr, self._q({"query": {"match_all": {}}, "field_value_factor": fvf}), modifier)

    def test_a_factor_of_one_is_the_field(self):
        self.assertEqual("{!func}ln(population)", self._q({"field_value_factor": {"field": "population", "modifier": "ln"}}))

    def test_geo_gauss_without_offset(self):
        self.assertEqual("{!func}exp(div(product(-1,pow(geodist(location,52.37,4.8951),2)),108573.62047581296))",
                         self._q({"query": {"match_all": {}},
                                  "gauss": {"location": {"origin": "52.37, 4.8951", "scale": "500km", "offset": "0km", "decay": 0.1}}}))

    def test_geo_decays_with_offset(self):
        params = {"location": {"origin": {"lat": 52.37, "lon": 4.8951}, "scale": "500km", "offset": "50km", "decay": 0.1}}
        d = "max(sub(geodist(location,52.37,4.8951),50),0)"
        self.assertEqual("{!func}exp(div(product(-1,pow(%s,2)),%r))" % (d, -250000 / math.log(0.1)), self._q({"gauss": params}))
        self.assertEqual("{!func}exp(product(%r,%s))" % (math.log(0.1) / 500, d), self._q({"exp": params}))
        self.assertEqual("{!func}max(div(sub(%r,%s),%r),0)" % (500 / 0.9, d, 500 / 0.9), self._q({"linear": params}))

    def test_distance_units_and_a_lon_lat_array(self):
        q = self._q({"gauss": {"location": {"origin": [4.8951, 52.37], "scale": "500000m", "decay": 0.5}}})
        self.assertIn("geodist(location,52.37,4.8951)", q)
        self.assertIn(repr(-250000 / math.log(0.5)), q)
        self.assertIn(repr(-(1.609344 ** 2) / math.log(0.5)), self._q({"gauss": {"location": {"origin": "1, 2", "scale": "1mi", "decay": 0.5}}}))

    def test_what_was_not_measured_is_not_translated(self):
        for fs in ({"query": {"match": {"name": "x"}}, "field_value_factor": {"field": "f"}},
                   {"functions": [{"field_value_factor": {"field": "f"}}]},
                   {"field_value_factor": {"field": "f", "missing": 1}},
                   {"field_value_factor": {"field": "f"}, "weight": 2},
                   {"gauss": {"price": {"origin": 10, "scale": 5}}}):
            self.assertEqual("*:*", self._q(fs), fs)


class TestScrollConversion(unittest.TestCase):
    """A search with pages, OpenSearch Benchmark's scroll, becomes a paginated-search that pages with a cursor."""

    def _op(self, **extra):
        op = dict({"name": "scroll", "operation-type": "search", "pages": 25, "results-per-page": 1000,
                   "body": {"query": {"match_all": {}}}}, **extra)
        convert_operation(op, [], [], "", "")
        return op

    def test_a_scroll_over_match_all(self):
        self.assertEqual({"name": "cursor_pagination", "operation-type": "paginated-search", "pages": 25, "results-per-page": 1000,
                          "q": "*:*", "sort": "id asc"}, self._op())

    def test_no_fl_so_whole_documents_come_back(self):
        self.assertNotIn("fl", self._op())

    def test_upstream_sort_and_filters_are_kept_with_the_key_last(self):
        op = self._op(body={"query": {"bool": {"filter": [{"range": {"population": {"gte": 5}}}]}}, "sort": [{"population": "desc"}]})
        self.assertEqual("population desc,id asc", op["sort"])
        self.assertEqual(["population:[5 TO *]"], op["fq"])

    def test_a_sort_already_ending_with_the_key_is_left_alone(self):
        self.assertEqual("id desc", self._op(body={"query": {"match_all": {}}, "sort": [{"id": "desc"}]})["sort"])

    def test_the_doc_sort_is_dropped_because_a_cursor_cannot_use_index_order(self):
        for sort in (["_doc"], [{"_doc": "asc"}], "_doc", {"_doc": {"order": "asc"}}):
            self.assertEqual("id asc", self._op(body={"query": {"match_all": {}}, "sort": sort})["sort"], sort)

    def test_the_other_clauses_of_a_sort_with_doc_are_kept(self):
        op = self._op(body={"query": {"match_all": {}}, "sort": [{"population": "desc"}, "_doc"]})
        self.assertEqual("population desc,id asc", op["sort"])

    def test_a_raw_request_to_the_search_path_is_a_search_with_a_translated_body(self):
        op = {"name": "s", "operation-type": "raw-request", "path": "/_search", "method": "POST",
              "body": {"size": 0, "query": {"term": {"AdvEngineID": {"value": 3}}}}}
        issues = []
        convert_operation(op, issues, [], "", "")
        self.assertEqual("search", op["operation-type"])
        self.assertNotIn("path", op)
        self.assertNotIn("method", op)
        self.assertEqual("AdvEngineID:3", op["body"]["query"])
        self.assertEqual([], issues)

    def test_a_raw_request_to_another_path_stays_a_raw_request(self):
        op = {"name": "h", "operation-type": "raw-request", "path": "/_cluster/health", "method": "GET"}
        convert_operation(op, [], [], "", "")
        self.assertEqual("raw-request", op["operation-type"])
        self.assertEqual("/_cluster/health", op["path"])

    def test_a_search_without_pages_is_not_a_scroll(self):
        op = {"name": "s", "operation-type": "search", "body": {"query": {"match_all": {}}}}
        convert_operation(op, [], [], "", "")
        self.assertEqual("search", op["operation-type"])


class TestVectorsearchCollections(unittest.TestCase):
    """Several collections declared by templates: each keeps its own config set whatever name the conversion is given, the unused
    ones are cut, and the faiss tasks of the combined-engine procedure go while its lucene tasks stay."""

    INDEX = ('{"settings": {"index": {"knn": true}}, "mappings": {"properties": {"v": {"type": "knn_vector", "dimension": 4, '
             '"method": {"name": "hnsw", "space_type": "l2", "engine": "lucene"%s}}}}}')

    def _convert(self, params):
        root = temp_dir()
        src, dst = os.path.join(root, "vectorsearch"), temp_dir()
        os.makedirs(os.path.join(src, "indices"))
        os.makedirs(os.path.join(src, "test_procedures"))
        with open(os.path.join(src, "indices", "plain.json"), "w") as f:
            f.write(self.INDEX % "")
        with open(os.path.join(src, "indices", "quantized.json"), "w") as f:
            f.write(self.INDEX % ', "parameters": {"encoder": {"name": "sq", "parameters": {"bits": 1}}}')
        with open(os.path.join(src, "workload.json"), "w") as f:
            f.write('''{% import "benchmark.helpers" as benchmark with context %}
{"version": 2, "description": "d",
  "indices": [
    {"name": "{{ target_index_name | default('target_index') }}", "body": "{{ target_index_body }}"},
    {"name": "{{ faiss_fp32_index_name | default('faiss_fp32_index') }}", "body": "indices/plain.json"},
    {"name": "{{ lucene_sq_index_name | default('lucene_sq_index') }}", "body": "indices/quantized.json"}
  ],
  "operations": [],
  "test_procedures": [{"name": "combined-engine-test", "schedule": [
    {"operation": {"name": "delete-index-faiss-fp32", "operation-type": "delete-index", "index": "faiss_fp32_index"}},
    {"operation": {"name": "delete-index-lucene-sq", "operation-type": "delete-index", "index": "lucene_sq_index"}}]}]}''')
        convert_opensearch_workload(src, dst, params)
        with open(os.path.join(dst, "workload.json")) as f:
            workload = f.read()
        return dst, workload

    def test_each_collection_keeps_its_own_config_set_under_given_names(self):
        params = {"target_index_name": "mine", "target_index_body": "indices/plain.json", "lucene_sq_index_name": "sq"}
        dst, workload = self._convert(params)
        self.assertIn('"configset-path": "configsets/mine"', workload)
        self.assertIn('"configset-path": "configsets/sq"', workload)
        self.assertNotIn("faiss_fp32_index", workload)
        self.assertNotIn('"body"', workload)
        with open(os.path.join(dst, "configsets", "sq", "schema.xml")) as f:
            self.assertIn("BinaryQuantizedDenseVectorField", f.read())
        with open(os.path.join(dst, "configsets", "mine", "schema.xml")) as f:
            self.assertNotIn("Quantized", f.read())

    def test_the_faiss_tasks_go_and_the_lucene_tasks_stay(self):
        params = {"target_index_name": "mine", "target_index_body": "indices/plain.json"}
        _, workload = self._convert(params)
        self.assertNotIn("delete-index-faiss-fp32", workload)
        self.assertIn("delete-index-lucene-sq", workload)
        self.assertIn('"name": "combined-engine-test"', workload)


class TestVectorsearchEfSearch(unittest.TestCase):
    """OpenSearch's ``hnsw_ef_search`` reaches every vector-search operation as ``ef_search``, which a search by parent needs for its breadth."""

    PROCEDURE = """[
  {"name": "default", "schedule": [
    {"operation": {"name": "plain", "operation-type": "vector-search", "index": "t", "k": 5}, "clients": 1},
    {"operation": {"name": "own", "operation-type": "vector-search", "index": "t", "k": 5, "ef_search": 7}, "clients": 1}
  ]}
]"""

    def _convert(self, params):
        with tempfile.TemporaryDirectory() as tmpdir, tempfile.TemporaryDirectory() as dst:
            src = os.path.join(tmpdir, "w")
            os.makedirs(os.path.join(src, "test_procedures"))
            with open(os.path.join(src, "workload.json"), "w") as f:
                json.dump({"indices": [], "challenges": []}, f)
            with open(os.path.join(src, "test_procedures", "default.json"), "w") as f:
                f.write(self.PROCEDURE)
            convert_opensearch_workload(src, dst, params)
            with open(os.path.join(dst, "test_procedures", "default.json")) as f:
                return f.read()

    def test_a_vector_search_takes_hnsw_ef_search_when_it_is_given(self):
        text = self._convert({"hnsw_ef_search": 100})
        self.assertEqual(text.count("{% if hnsw_ef_search is defined %}"), 1)
        self.assertIn('{% if hnsw_ef_search is defined %}"ef_search": {{ hnsw_ef_search }}, {% endif %}', text)

    def test_an_operation_that_names_ef_search_is_left_as_it_is(self):
        text = self._convert({"hnsw_ef_search": 100})
        self.assertIn('"ef_search": 7', text)
        self.assertEqual(text.count('"ef_search"'), 2)


class TestVectorsearchRandomSearchBody(unittest.TestCase):
    """A random-vector-search whose request body only names the fields a hit returns keeps its search, since the {!knn} query returns its own."""

    def _convert(self, body, source="random-vector-search-param-source"):
        procedure = json.dumps([{"name": "default", "schedule": [
            {"operation": {"name": "random-vector-search", "operation-type": "search", "param-source": source,
                           "k": 5, "body": body, "index_name": "t"}, "clients": 1}]}])
        with tempfile.TemporaryDirectory() as tmpdir, tempfile.TemporaryDirectory() as dst:
            src = os.path.join(tmpdir, "w")
            os.makedirs(os.path.join(src, "test_procedures"))
            with open(os.path.join(src, "workload.json"), "w") as f:
                json.dump({"indices": [], "challenges": []}, f)
            with open(os.path.join(src, "test_procedures", "default.json"), "w") as f:
                f.write(procedure)
            convert_opensearch_workload(src, dst, {})
            with open(os.path.join(dst, "test_procedures", "default.json")) as f:
                return f.read()

    def test_field_selectors_do_not_remove_the_search(self):
        text = self._convert({"docvalue_fields": ["_id"], "stored_fields": "_none_", "_source": False})
        self.assertIn("random-vector-search", text)
        self.assertNotIn("docvalue_fields", text)

    def test_a_body_with_another_key_still_removes_the_search(self):
        text = self._convert({"docvalue_fields": ["_id"], "post_filter": {"term": {"a": 1}}})
        self.assertNotIn("random-vector-search", text)

    def test_another_param_source_keeps_the_rule_that_an_untranslated_key_removes_the_operation(self):
        text = self._convert({"docvalue_fields": ["_id"], "stored_fields": "_none_"}, source="some-other-source")
        self.assertNotIn("some-other-source", text)


class TestVectorsearchBackup(unittest.TestCase):
    """vectorsearch backs a collection up and restores it by the Collections API; the register and wait steps go, and another workload still leaves snapshots out."""

    PROCEDURES = """[
  {"name": "snapshot-create", "default": false, "schedule": [
    {"operation": {"name": "register-snapshot-repository", "operation-type": "create-snapshot-repository", "repository": "r",
                   "body": {"type": "s3", "settings": {{ snapshot_repository_settings | default({}) | tojson }}}}},
    {"operation": {"name": "create-snapshot", "operation-type": "create-snapshot", "repository": "r", "snapshot": "{{ snapshot_name }}",
                   "wait-for-completion": false, "body": {"indices": "{{ target_index_name | default('t') }}", "include_global_state": false}}},
    {"operation": {"name": "wait-for-snapshot", "operation-type": "wait-for-snapshot-create", "repository": "r", "snapshot": "{{ snapshot_name }}"}}]},
  {"name": "snapshot-restore", "default": true, "schedule": [
    {"operation": {"name": "restore-snapshot", "operation-type": "restore-snapshot", "repository": "r", "snapshot": "{{ snapshot_name }}",
                   "body": {"indices": "{{ target_index_name | default('t') }}"}}},
    {"operation": {"name": "wait-for-restore-recovery", "operation-type": "wait-for-recovery", "index": "{{ target_index_name | default('t') }}"}}]}
]"""

    def _convert(self, folder):
        root = temp_dir()
        src, dst = os.path.join(root, folder), temp_dir()
        os.makedirs(os.path.join(src, "test_procedures"))
        with open(os.path.join(src, "workload.json"), "w") as f:
            json.dump({"indices": [], "challenges": []}, f)
        with open(os.path.join(src, "test_procedures", "default.json"), "w") as f:
            f.write(self.PROCEDURES)
        convert_opensearch_workload(src, dst, {"snapshot_name": "s"})
        with open(os.path.join(dst, "test_procedures", "default.json")) as f:
            return f.read()

    def test_the_backup_and_the_restore_are_kept_and_the_register_and_wait_steps_go(self):
        text = self._convert("vectorsearch")
        self.assertIn('"operation-type": "backup-collection"', text)
        self.assertIn('"operation-type": "restore-collection"', text)
        self.assertIn('"backup-name": "{{ snapshot_name }}"', text)
        # a workload run without the parameter must still load: Jinja2 raises on an attribute of an undefined name
        self.assertIn('"location": "{{ (snapshot_repository_settings | default({})).location }}"', text)
        import jinja2
        rendered = jinja2.Environment().from_string(text).render()
        self.assertIn('"location": ""', rendered)
        for gone in ("create-snapshot-repository", "wait-for-snapshot-create", "wait-for-recovery", "register-snapshot-repository"):
            self.assertNotIn(gone, text)

    def test_another_workload_still_leaves_snapshots_out(self):
        text = self._convert("geonames")
        self.assertNotIn("backup-collection", text)
        self.assertNotIn("restore-collection", text)


class TestVectorWorkloadWithSchedulesInFragments(unittest.TestCase):
    """A workload whose collections are named by templates and whose steps sit in fragments of test_procedures/common."""

    WORKLOAD = (
        '{% import "benchmark.helpers" as benchmark with context %}\n'
        '{"version": 2, "description": "d",\n'
        ' "indices": [{"name": "{{ target_index_name | default(\'target_index\') }}", "body": "{{ target_index_body }}"},\n'
        '             {"name": "{{ other_index_name | default(\'other_index\') }}", "body": "{{ other_index_body }}"}],\n'
        ' "operations": [{{ benchmark.collect(parts="operations/*.json") }}],\n'
        ' "test_procedures": [{{ benchmark.collect(parts="test_procedures/*.json") }}]}\n')
    OPERATIONS = ('{"name": "force-merge", "operation-type": "force-merge", "mode": "polling", '
                  '"index": "{{ target_index_name | default(\'target_index\') }}", "max-num-segments": 1}')
    PROCEDURES = ('{"name": "load", "default": true, "schedule": [{{ benchmark.collect(parts="common/load.json") }}]},\n'
                  '{"name": "other", "default": false, "schedule": [{{ benchmark.collect(parts="common/other.json") }}]}')
    LOAD = ('{"operation": {"name": "drop", "operation-type": "delete-index", "only-if-exists": true, '
            '"index": "{{ target_index_name | default(\'target_index\') }}"}},\n'
            '{"operation": {"name": "make", "operation-type": "create-index", '
            '"index": "{{ target_index_name | default(\'target_index\') }}"}},\n'
            '{"name": "merge", "operation": "force-merge"}')
    OTHER = '{"name": "train", "operation": "train-knn-model"}'
    INDEX = ('{"mappings": {"properties": {"v": {"type": "knn_vector", "dimension": 4, '
             '"method": {"name": "hnsw", "space_type": "innerproduct", "engine": "lucene"}}}}}')

    def _convert(self):
        src, dst = temp_dir(), os.path.join(temp_dir(), "out")
        for name, text in (("workload.json", self.WORKLOAD), ("operations/default.json", self.OPERATIONS),
                           ("test_procedures/default.json", self.PROCEDURES), ("test_procedures/common/load.json", self.LOAD),
                           ("test_procedures/common/other.json", self.OTHER), ("indices/a.json", self.INDEX)):
            os.makedirs(os.path.dirname(os.path.join(src, name)), exist_ok=True)
            with open(os.path.join(src, name), "w", encoding="utf-8") as f:
                f.write(text)
        convert_opensearch_workload(src, dst, {"target_index_body": "indices/a.json"})
        return dst

    def _text(self, dst, name):
        with open(os.path.join(dst, name), encoding="utf-8") as f:
            return f.read()

    def test_a_collection_named_by_a_template_gets_its_config_set(self):
        workload = self._text(self._convert(), "workload.json")
        self.assertIn('"configset-path": "configsets/target_index"', workload)
        self.assertNotIn("target_index_body", workload)

    def test_the_setup_steps_of_a_fragment_become_collection_steps_of_the_templated_collection(self):
        load = self._text(self._convert(), "test_procedures/common/load.json")
        self.assertIn('"operation-type": "delete-collection"', load)
        self.assertIn('"operation-type": "create-collection"', load)
        self.assertEqual(2, load.count("\"collection\": \"{{ target_index_name | default('target_index') }}\""))
        self.assertIn('"configset-path": "configsets/target_index"', load)
        self.assertNotIn("delete-index", load)

    def test_a_task_that_names_a_defined_operation_keeps_the_name(self):
        load = self._text(self._convert(), "test_procedures/common/load.json")
        self.assertIn('"operation": "force-merge"', load)
        self.assertNotIn('"operation": "optimize"', load)

    def test_a_fragment_only_a_dropped_procedure_collected_goes_though_a_glob_names_the_folder_above(self):
        from solrorbit.conversion.leave_out import _remove_orphaned_fragments
        with tempfile.TemporaryDirectory() as out:
            procedures = os.path.join(out, "test_procedures")
            os.makedirs(os.path.join(procedures, "common"))
            for name, text in (("workload.json", '{{ benchmark.collect(parts="test_procedures/*.json") }}'),
                               ("test_procedures/default.json", "[]"), ("test_procedures/common/gone.json", "[]")):
                with open(os.path.join(out, name), "w") as f:
                    f.write(text)
            _remove_orphaned_fragments(out, [(procedures, "common/gone.json")], [])
            self.assertFalse(os.path.exists(os.path.join(procedures, "common", "gone.json")))
            self.assertTrue(os.path.exists(os.path.join(procedures, "default.json")))

    def test_a_fragment_is_not_kept_by_a_glob_that_names_only_the_folder_above(self):
        from solrorbit.conversion.leave_out import _same_path_by_glob
        self.assertFalse(_same_path_by_glob("/o/test_procedures/common/x.json", "/o/test_procedures/*.json"))
        self.assertTrue(_same_path_by_glob("/o/test_procedures/x.json", "/o/test_procedures/*.json"))


class TestNestedQueries(unittest.TestCase):
    """A nested field's objects are child documents of one block; a request is about the parents."""

    def tearDown(self):
        set_nested_fields_present(False)
        set_nested_leaf_types({})

    NESTED = {"nested": {"path": "answers", "query": {"range": {"answers.date": {"lte": "2012-04-08T21:15:33.873Z"}}}}}

    def _body(self, nested=None, **extra):
        return dict({"query": {"bool": {"must": [{"match": {"tag": "java"}}, nested or self.NESTED]}}}, **extra)

    def test_a_nested_clause_is_a_block_join_with_the_child_query_passed_by_reference(self):
        out = translate_to_solr_json_dsl(self._body(), strict=True)
        self.assertEqual("+(tag:java) +({!parent which=$pw v=$nq0})", out["query"])
        self.assertEqual("*:* -_nest_path_:*", out["params"]["pw"])
        self.assertEqual('_nest_path_:"/answers" AND (date:[* TO 2012-04-08T21:15:33.873Z])', out["params"]["nq0"])

    def test_a_second_nested_clause_gets_its_own_parameter(self):
        second = {"nested": {"path": "answers", "query": {"term": {"answers.user": "u"}}}}
        out = translate_to_solr_json_dsl({"query": {"bool": {"must": [self.NESTED, second]}}}, strict=True)
        self.assertEqual({"nq0", "nq1", "pw"}, set(out["params"]))
        self.assertIn("user:u", out["params"]["nq1"])

    def test_inner_hits_return_the_matching_children_beside_the_parent(self):
        clause = {"nested": dict(self.NESTED["nested"], inner_hits={"size": 3})}
        out = translate_to_solr_json_dsl(self._body(clause, size=10), strict=True)
        self.assertEqual("*,[child childFilter=$nq0 limit=3]", out["fields"])
        self.assertEqual(10, out["limit"])

    def test_inner_hits_without_a_size_return_three_as_the_original_does(self):
        clause = {"nested": dict(self.NESTED["nested"], inner_hits={})}
        self.assertEqual("*,[child childFilter=$nq0 limit=3]", translate_to_solr_json_dsl(self._body(clause), strict=True)["fields"])

    def test_a_setting_of_the_nested_clause_that_is_not_translated_is_refused_in_strict_mode(self):
        clause = {"nested": dict(self.NESTED["nested"], some_option=1)}
        with self.assertRaises(UntranslatableError):
            translate_to_solr_json_dsl(self._body(clause), strict=True)

    def test_a_workload_with_a_nested_field_limits_every_request_to_the_parents(self):
        set_nested_fields_present(True)
        self.assertEqual(["-_nest_path_:*"], translate_to_solr_json_dsl({"query": {"match_all": {}}})["filter"])

    def test_a_workload_without_one_adds_no_filter(self):
        self.assertNotIn("filter", translate_to_solr_json_dsl({"query": {"match_all": {}}}))

    def test_the_sort_by_the_latest_child_value_descending_is_childfield(self):
        sort = [{"answers.date": {"mode": "max", "order": "desc", "nested": {"path": "answers"}}}]
        out = translate_to_solr_json_dsl({"query": {"match": {"tag": "java"}}, "sort": sort}, strict=True)
        self.assertEqual("childfield(date,$bjq) desc", out["sort"])
        self.assertEqual("{!parent which=$pw score=max v='_nest_path_:\"/answers\"'}", out["params"]["bjq"])

    def test_the_default_mode_of_each_order_is_the_one_childfield_has(self):
        for order, mode_free in (("desc", "desc"), ("asc", "asc")):
            sort = [{"answers.date": {"order": order, "nested": {"path": "answers"}}}]
            out = translate_to_solr_json_dsl({"query": {"match_all": {}}, "sort": sort}, strict=True)
            self.assertEqual(("exists(query($hc)) desc, " if order == "asc" else "") + "childfield(date,$bjq) " + mode_free, out["sort"])

    def test_a_mode_that_childfield_cannot_do_is_refused_in_strict_mode_and_dropped_otherwise(self):
        for mode, order in (("avg", "desc"), ("max", "asc"), ("min", "desc")):
            sort = [{"answers.date": {"mode": mode, "order": order, "nested": {"path": "answers"}}}]
            with self.assertRaises(UntranslatableError):
                translate_to_solr_json_dsl({"query": {"match_all": {}}, "sort": sort}, strict=True)
            self.assertNotIn("sort", translate_to_solr_json_dsl({"query": {"match_all": {}}, "sort": sort}))

    def _scored_sort(self, mode, order, leaf_types=None):
        set_nested_leaf_types({"date": "pdate"} if leaf_types is None else leaf_types)
        sort = [{"answers.date": {"mode": mode, "order": order, "nested": {"path": "answers"}}}]
        return translate_to_solr_json_dsl({"query": {"match": {"tag": "java"}}, "sort": sort}, strict=True)

    def test_the_other_modes_of_a_date_leaf_are_a_sort_by_the_block_join_score(self):
        # (mode, order) -> (block join score mode, the extreme of the children is the opposite one for a descending sort)
        for mode, order, score, direction in (("max", "asc", "max", "asc"), ("avg", "asc", "avg", "asc"), ("sum", "asc", "total", "asc"),
                                              ("sum", "desc", "total", "desc"), ("min", "desc", "max", "asc"), ("avg", "desc", "avg", "asc")):
            out = self._scored_sort(mode, order)
            self.assertEqual(("exists(query($hc)) desc, " if direction == "asc" else "") + "query($bjq) " + direction, out["sort"], (mode, order))
            self.assertEqual("{!parent which=$pw score=%s v=$cq}" % score, out["params"]["bjq"], (mode, order))

    def test_a_descending_sort_scores_the_distance_back_from_the_end_and_an_ascending_one_from_the_start(self):
        self.assertIn("ms({{ nested_sort_end | default('2100-01-01T00:00:00Z') }},date)", self._scored_sort("avg", "desc")["params"]["cq"])
        self.assertIn("ms(date,{{ nested_sort_start | default('1970-01-01T00:00:00Z') }})", self._scored_sort("max", "asc")["params"]["cq"])
        self.assertIn("must='{!func}ms(date)'", self._scored_sort("sum", "asc")["params"]["cq"])

    def test_a_score_sort_skips_the_result_cache_and_does_not_shrink_the_hit_count(self):
        out = self._scored_sort("max", "asc")
        self.assertEqual('{!cache=false}tag:java', out["query"])
        self.assertNotIn("{!parent", str(out.get("filter")))

    def test_an_ascending_sort_puts_parents_without_a_child_last_by_a_leading_key(self):
        self.assertEqual("{!parent which=$pw v='_nest_path_:\"/answers\"'}", self._scored_sort("max", "asc")["params"]["hc"])
        set_nested_leaf_types({"date": "pdate"})
        sort = [{"answers.date": {"order": "asc", "nested": {"path": "answers"}}}]
        out = translate_to_solr_json_dsl({"query": {"match_all": {}}, "sort": sort}, strict=True)
        self.assertEqual("exists(query($hc)) desc, childfield(date,$bjq) asc", out["sort"])
        sort = [{"answers.date": {"order": "desc", "nested": {"path": "answers"}}}]
        out = translate_to_solr_json_dsl({"query": {"match_all": {}}, "sort": sort}, strict=True)
        self.assertEqual("childfield(date,$bjq) desc", out["sort"])

    def test_a_mode_with_no_form_stays_refused(self):
        for mode, order, types in (("median", "asc", None), ("avg", "asc", {"views": "plong"}), ("avg", "asc", {})):
            with self.assertRaises(UntranslatableError, msg=(mode, order, types)):
                self._scored_sort(mode, order, types)

    def test_a_nested_aggregation_counts_the_children_of_the_matched_parents(self):
        body = {"size": 0, "aggs": {"answers": {"nested": {"path": "answers"}, "aggs": {
            "by_user": {"terms": {"field": "answers.user", "size": 5}}}}}}
        out = translate_to_solr_json_dsl(body, strict=True)
        facet = out["facet"]["answers"]
        self.assertEqual({"type": "query", "q": '_nest_path_:"/answers"', "domain": {"blockChildren": "*:* -_nest_path_:*"}},
                         {k: facet[k] for k in ("type", "q", "domain")})
        self.assertEqual("user", facet["facet"]["by_user"]["field"])

    def test_a_nested_aggregation_without_sub_aggregations_is_refused(self):
        with self.assertRaises(UntranslatableError):
            translate_to_solr_json_dsl({"aggs": {"answers": {"nested": {"path": "answers"}}}}, strict=True)

    def test_converting_a_workload_whose_mapping_is_nested_limits_its_requests_to_the_parents(self):
        with tempfile.TemporaryDirectory() as src, tempfile.TemporaryDirectory() as dst:
            with open(os.path.join(src, "workload.json"), "w") as f:
                json.dump({"indices": [{"name": "q", "body": "index.json"}], "corpora": [], "operations": [
                    {"name": "all", "operation-type": "search", "body": {"query": {"match_all": {}}}}]}, f)
            with open(os.path.join(src, "index.json"), "w") as f:
                json.dump({"mappings": {"properties": {"tag": {"type": "keyword"},
                           "answers": {"type": "nested", "properties": {"date": {"type": "date"}}}}}}, f)
            convert_opensearch_workload(src, dst)
            with open(os.path.join(dst, "workload.json")) as f:
                body = json.load(f)["operations"][0]["body"]
            self.assertEqual(["-_nest_path_:*"], body["filter"])
            with open(os.path.join(dst, "configsets", "q", "schema.xml")) as f:
                self.assertIn('name="_nest_path_"', f.read())
            with open(os.path.join(dst, "configsets", "q", "solrconfig.xml")) as f:
                self.assertNotIn("dots-to-underscores", f.read())  # a nested field is not an object to flatten


class TestTopHitsWithoutASortInABucket(unittest.TestCase):
    """A top_hits with no sort in a terms bucket: the documents come by score, and over a match_all every document scores the same."""

    def _facet(self, top_hits, query=None):
        return _convert_aggregations_to_facets({"by": {"terms": {"field": "status", "size": 5}, "aggs": {"docs": {"top_hits": top_hits}}}}, query)

    def test_over_no_query_it_is_the_first_ids_of_the_bucket_by_the_index(self):
        for query in (None, {"match_all": {}}):
            facet = self._facet({"size": 3}, query)
            self.assertEqual({"type": "terms", "field": "id", "method": "stream", "limit": 3, "sort": "index asc"}, facet["by"]["facet"]["docs"])

    def test_the_size_defaults_to_three_as_in_opensearch(self):
        self.assertEqual(3, self._facet({}, None)["by"]["facet"]["docs"]["limit"])

    def _left_out(self, top_hits, query):
        with self.assertLogs("solrorbit.conversion.query", level="WARNING"):
            facet = self._facet(top_hits, query)
        self.assertNotIn("docs", facet["by"].get("facet", {}))

    def test_a_query_that_scores_documents_differently_is_left_out(self):
        self._left_out({"size": 3}, {"match": {"request": "french images"}})

    def test_a_bad_size_or_a_setting_is_left_out(self):
        for conf in ({"size": 0}, {"size": "3"}, {"size": 3, "_source": ["a"]}):
            self._left_out(conf, None)


class TestTopHitsWithoutASortOfTheWholeRequest(unittest.TestCase):
    """A top_hits with no sort that is not inside a bucket is the first documents of the request by score: a limit and nothing else."""

    def _translate(self, top_hits, **extra):
        from solrorbit.conversion.query import translate_to_solr_json_dsl
        body = {"query": {"match": {"request": "french images"}}, "aggs": {"top_docs": {"top_hits": top_hits}}}
        body.update(extra)
        return translate_to_solr_json_dsl(body)

    def test_it_is_a_limit_without_a_sort_or_a_facet(self):
        result = self._translate({"size": 3})
        self.assertEqual(3, result["limit"])
        self.assertNotIn("sort", result)
        self.assertNotIn("facet", result)
        self.assertNotIn("fields", result)

    def test_a_size_that_is_not_a_positive_integer_is_refused(self):
        for size in (0, -1, "3", True):
            with self.assertRaises(Exception, msg=repr(size)):
                self._translate({"size": size})

    def test_another_setting_is_still_refused(self):
        with self.assertRaises(Exception):
            self._translate({"size": 3, "highlight": {}})

    def test_hits_of_the_request_beside_it_are_refused(self):
        with self.assertRaises(Exception):
            self._translate({"size": 3}, size=10)


class TestWildcardAsExplainWritesIt(unittest.TestCase):
    """`{"wildcard": {"URL": {"wildcard": "*google*", "boost": 1.0}}}`: the pattern under the key `wildcard`, and the default boost."""

    def _q(self, node):
        return translate_to_solr_json_dsl({"size": 0, "query": node}, strict=True)["query"]

    def test_the_pattern_may_be_named_wildcard_and_a_boost_of_one_says_nothing(self):
        plain = self._q({"wildcard": {"URL": {"value": "*google*"}}})
        self.assertEqual(plain, self._q({"wildcard": {"URL": {"wildcard": "*google*", "boost": 1.0}}}))
        self.assertEqual(self._q({"prefix": {"t": {"value": "ab"}}}), self._q({"prefix": {"t": {"prefix": "ab", "boost": 1.0}}}))

    def test_another_boost_two_patterns_or_another_setting_are_refused(self):
        from solrorbit.conversion.query import UntranslatableError
        for spec in ({"wildcard": "*a*", "boost": 2.0}, {"wildcard": "*a*", "value": "*b*"}, {"wildcard": "*a*", "case_insensitive": True},
                     {"regexp": "a.*"}):
            with self.assertRaises(UntranslatableError, msg=str(spec)):
                self._q({"wildcard": {"URL": spec}})

    def test_a_composite_date_histogram_that_states_its_defaults_is_the_date_histogram(self):
        def facet(source):
            return translate_to_solr_json_dsl({"size": 0, "query": {"match_all": {}}, "aggregations": {
                "a": {"composite": {"size": 1010, "sources": [{"M": {"date_histogram": source}}]}}}}, strict=True)["facet"]
        self.assertEqual(facet({"field": "t", "fixed_interval": "1m"}),
                         facet({"field": "t", "fixed_interval": "1m", "missing_bucket": False, "order": "asc"}))


class TestVectorsearchIndexSettings(unittest.TestCase):
    """The index-settings procedure puts Solr's own keys to the Config API of the collection, as a set-property command."""

    def test_the_put_to_settings_becomes_a_config_api_set_property(self):
        task = {"operation": {"name": "put-index-settings", "operation-type": "raw-request", "method": "PUT",
                              "path": "/{{ target_index_name | default('target_index') }}/_settings",
                              "body": "BODY"}}
        procedure = json.dumps([{"name": "index-settings", "default": False, "schedule": [task]}]).replace(
            '"BODY"', "{{ index_settings | default({}) | tojson }}")
        with tempfile.TemporaryDirectory() as tmpdir, tempfile.TemporaryDirectory() as dst:
            src = os.path.join(tmpdir, "vectorsearch")
            os.makedirs(os.path.join(src, "test_procedures"))
            with open(os.path.join(src, "workload.json"), "w") as f:
                json.dump({"indices": [], "challenges": []}, f)
            with open(os.path.join(src, "test_procedures", "default.json"), "w") as f:
                f.write(procedure)
            convert_opensearch_workload(src, dst, {})
            with open(os.path.join(dst, "test_procedures", "default.json")) as f:
                text = f.read()
        self.assertIn('"method": "POST"', text)
        self.assertIn("/solr/{{ target_index_name | default('target_index') }}/config", text)
        self.assertIn('"set-property": {{ index_settings | default({}) | tojson }}', text)
        self.assertNotIn("_settings\"", text)
        self.assertNotIn("PUT index_settings", text)


class TestVectorsearchFilterPercentageLoop(unittest.TestCase):
    """A loop over a parameter of the run stays a loop in the fragment, and the comma that joined it to a left-out task goes."""

    FRAGMENT = (
        '{"name": "warmup-indices", "operation": "warmup-indices", "index": "t"}\n'
        '{%- for pct in filter_percentages | default([]) %},\n'
        '{"operation": {"name": "prod-queries-{{ pct }}", "operation-type": "vector-search", "index": "t", "k": 5, '
        '"filter_body": {"term": {"filter{{ pct }}": "true"}}, "filter_percentage": "{{ pct }}"}, "clients": 1}\n'
        '{%- endfor %}\n')

    def _convert(self, params):
        with tempfile.TemporaryDirectory() as tmpdir, tempfile.TemporaryDirectory() as dst:
            src = os.path.join(tmpdir, "vectorsearch")
            os.makedirs(os.path.join(src, "test_procedures", "common"))
            with open(os.path.join(src, "workload.json"), "w") as f:
                json.dump({"indices": [], "operations": [{"name": "warmup-indices", "operation-type": "warmup-indices"}], "challenges": []}, f)
            with open(os.path.join(src, "test_procedures", "common", "sweep.json"), "w") as f:
                f.write(self.FRAGMENT)
            with open(os.path.join(src, "test_procedures", "default.json"), "w") as f:
                f.write(json.dumps([{"name": "sweep", "default": False, "schedule": ["BENCH"]}]).replace(
                    '"BENCH"', '{{ benchmark.collect(parts="common/sweep.json") }}'))
            convert_opensearch_workload(src, dst, params)
            with open(os.path.join(dst, "test_procedures", "common", "sweep.json")) as f:
                return f.read()

    def test_the_loop_is_kept_for_the_run(self):
        text = self._convert({"filter_percentages": ["1pct", "10pct"], "k": 5})
        self.assertIn("for pct in filter_percentages", text)
        self.assertEqual(text.count("prod-queries-"), 1)
        self.assertNotIn("raw", text)

    def test_the_comma_before_the_loop_goes_with_the_task_that_was_left_out(self):
        with tempfile.TemporaryDirectory() as out:
            os.makedirs(os.path.join(out, "test_procedures", "common"))
            path = os.path.join(out, "test_procedures", "common", "sweep.json")
            with open(path, "w") as f:
                f.write("\n{%- for pct in filter_percentages | default([]) %},\n{\"operation\": {}}\n{%- endfor %}\n")
            convert_module._open_loop_comma(out)
            with open(path) as f:
                text = f.read()
        self.assertEqual(text.split("%}")[0] + "%}", "\n{%- for pct in filter_percentages | default([]) %}")
        self.assertTrue(text.split("\n", 1)[1].startswith("{%- for pct in filter_percentages | default([]) %}{% if not loop.first %},{% endif %}"))
        # a loop that follows a task in the same fragment keeps its comma
        with tempfile.TemporaryDirectory() as out:
            os.makedirs(os.path.join(out, "test_procedures"))
            path = os.path.join(out, "test_procedures", "p.json")
            keep = '{"a": 1}\n{%- for pct in x %},\n{"b": 2}\n{%- endfor %}\n'
            with open(path, "w") as f:
                f.write(keep)
            convert_module._open_loop_comma(out)
            with open(path) as f:
                self.assertEqual(f.read(), keep)

    def test_a_procedure_collects_the_loop_only_when_there_is_a_list(self):
        with tempfile.TemporaryDirectory() as out:
            os.makedirs(os.path.join(out, "test_procedures", "common"))
            with open(os.path.join(out, "test_procedures", "common", "sweep.json"), "w") as f:
                f.write("\n{%- for pct in filter_percentages | default([]) %},\n{\"operation\": {}}\n{%- endfor %}\n")
            path = os.path.join(out, "test_procedures", "default.json")
            with open(path, "w") as f:
                f.write('[{"name": "a", "schedule": [{{ benchmark.collect(parts="common/other.json") }},\n'
                        '  {{ benchmark.collect(parts="common/sweep.json") }}]},\n'
                        ' {"name": "b", "schedule": [{{ benchmark.collect(parts="common/sweep.json") }}]}]')
            convert_module._open_loop_comma(out)
            with open(path) as f:
                text = f.read()
        self.assertIn('{% if filter_percentages %},\n  {{ benchmark.collect(parts="common/sweep.json") }}{% endif %}]', text)
        self.assertIn('"schedule": [{% if filter_percentages %}{{ benchmark.collect(parts="common/sweep.json") }}{% endif %}]', text)
        self.assertIn('{{ benchmark.collect(parts="common/other.json") }}', text)

    def test_a_procedure_with_nothing_but_the_loop_is_dropped_with_no_list(self):
        with tempfile.TemporaryDirectory() as out:
            os.makedirs(os.path.join(out, "test_procedures", "common"))
            with open(os.path.join(out, "test_procedures", "common", "sweep.json"), "w") as f:
                f.write("\n{%- for pct in filter_percentages | default([]) %},\n{\"operation\": {}}\n{%- endfor %}\n")
            path = os.path.join(out, "test_procedures", "default.json")
            with open(path, "w") as f:
                f.write('[{"name": "only", "schedule": [\n  {{ benchmark.collect(parts="common/sweep.json") }}\n  ]},\n {"name": "next", "schedule": [{"operation": "x"}]}]')
            convert_module._open_loop_comma(out)
            with open(path) as f:
                text = f.read()
        self.assertTrue(text.startswith('[{% if filter_percentages %}{"name": "only"'), text)
        self.assertIn('{% endif %}\n {"name": "next"', text)


class TestGeoShapeQuery(unittest.TestCase):
    """The two geo_shape operations of geopointshape: an envelope and a polygon, the default relation, on a field Solr reads as RPT."""

    MAPPING = {"location": {"type": "geo_shape"}}
    ENVELOPE = {"geo_shape": {"location": {"shape": {"type": "envelope", "coordinates": [[-0.1, 61.0], [15.0, 48.0]]}}}}
    POLYGON = {"geo_shape": {"location": {"shape": {"type": "polygon", "coordinates": [[[-0.1, 49.0], [5.0, 48.0], [15.0, 49.0], [-0.1, 49.0]]]}}}}

    def _convert(self, operations):
        src, dst = temp_dir(), temp_dir()
        with open(os.path.join(src, "w.json"), "w") as f:
            json.dump({"mappings": {"properties": self.MAPPING}}, f)
        with open(os.path.join(src, "workload.json"), "w") as f:
            json.dump({"indices": [{"name": "w", "body": "w.json"}],
                       "operations": [{"name": n, "operation-type": "search", "index": "w", "body": {"query": q}} for n, q in operations.items()],
                       "test_procedures": [{"name": "d", "schedule": [{"operation": n} for n in operations]}]}, f)
        convert_opensearch_workload(src, dst)
        with open(os.path.join(dst, "workload.json")) as f:
            ops = {op["name"]: op for op in json.load(f)["operations"]}
        with open(os.path.join(dst, "configsets", "w", "schema.xml")) as f:
            return ops, f.read()

    def test_an_envelope_is_the_box_with_its_corners_in_the_order_solr_reads_them(self):
        # OpenSearch: [[west, north], [east, south]]; Solr: ENVELOPE(west, east, north, south)
        ops, _schema = self._convert({"box": self.ENVELOPE})
        self.assertEqual("{!field f=location}Intersects(ENVELOPE(-0.1,15,61,48)) distErrPct=0", ops["box"]["body"]["query"])

    def test_a_polygon_is_one_ring_in_longitude_latitude_order(self):
        ops, _schema = self._convert({"poly": self.POLYGON})
        self.assertEqual("{!field f=location}Intersects(POLYGON((-0.1 49,5 48,15 49,-0.1 49))) distErrPct=0", ops["poly"]["body"]["query"])

    def test_a_shape_field_is_a_prefix_tree_field(self):
        _ops, schema = self._convert({"box": self.ENVELOPE})
        self.assertIn('<field name="location" type="location_rpt"', schema)

    def test_only_a_polygon_makes_the_field_type_read_shapes_with_jts(self):
        _ops, with_polygon = self._convert({"poly": self.POLYGON})
        _ops, envelope_only = self._convert({"box": self.ENVELOPE})
        self.assertIn('spatialContextFactory="JTS"', with_polygon)
        self.assertIn('validationRule="repairBuffer0"', with_polygon)  # OpenSearch indexes a self-intersecting polygon; Solr refuses the whole batch by default
        self.assertNotIn("JTS", envelope_only)

    def test_a_relation_a_hole_or_another_shape_type_is_left_out(self):
        with_hole = {"geo_shape": {"location": {"shape": {"type": "polygon", "coordinates": [[[0, 0], [9, 0], [9, 9], [0, 0]], [[1, 1], [2, 1], [2, 2], [1, 1]]]}}}}
        within = {"geo_shape": {"location": {"shape": {"type": "envelope", "coordinates": [[0, 9], [9, 0]]}, "relation": "within"}}}
        circle = {"geo_shape": {"location": {"shape": {"type": "circle", "coordinates": [0, 0], "radius": "1km"}}}}
        ops, _schema = self._convert({"plain": {"match_all": {}}, "hole": with_hole, "within": within, "circle": circle})
        self.assertEqual(["plain"], list(ops))


class TestSampledSearch(unittest.TestCase):
    @staticmethod
    def _body(sampler=None, query=None, aggs=None):
        return {"size": 0, "query": query or {"match": {"alternatenames": "street"}},
                "aggs": aggs or {"s": {"sampler": sampler if sampler is not None else {"shard_size": 100},
                                       "aggs": {"sig": {"significant_text": {"field": "alternatenames"}}}}}}

    def test_a_sampler_around_significant_text_becomes_a_sample_and_the_facets(self):
        sample, facets = _sampled_search(self._body())
        self.assertEqual({"query": "alternatenames:street", "size": 100}, sample)
        self.assertEqual(0, facets["limit"])
        self.assertEqual("relatedness desc", facets["facet"]["sig"]["sort"])
        self.assertEqual({"fore": "*:*", "back": "*:*"}, facets["params"])  # the sample replaces both at run time

    def test_the_default_shard_size_is_the_one_opensearch_uses(self):
        self.assertEqual(100, _sampled_search(self._body(sampler={}))[0]["size"])
        self.assertEqual(7, _sampled_search(self._body(sampler={"shard_size": 7}))[0]["size"])

    def test_the_sample_is_shard_size_documents_per_shard_of_the_source_index(self):
        with unittest.mock.patch.dict(state_module.conversion_setup, {"source_shards": 5}):
            self.assertEqual(500, _sampled_search(self._body())[0]["size"])

    def test_significant_text_leaves_out_a_term_of_fewer_than_three_documents_unless_stated(self):
        self.assertEqual(3, _sampled_search(self._body())[1]["facet"]["sig"]["mincount"])
        stated = {"s": {"sampler": {}, "aggs": {"sig": {"significant_text": {"field": "alternatenames", "min_doc_count": 1}}}}}
        self.assertEqual(1, _sampled_search(self._body(aggs=stated))[1]["facet"]["sig"]["mincount"])

    def test_the_query_filters_pick_the_sample(self):
        query = {"bool": {"must": [{"match": {"alternatenames": "street"}}], "filter": [{"term": {"feature_class": "S"}}]}}
        sample, facets = _sampled_search(self._body(query=query))
        self.assertEqual(["feature_class:S"], sample["filter"])
        self.assertNotIn("filter", facets)

    def test_a_terms_filter_stays_exact_when_a_value_contains_the_separator(self):
        from solrorbit.conversion.query import translate_to_solr_json_dsl
        body = {"query": {"bool": {"filter": [{"terms": {"name": ["a,b", "c"]}}]}}}
        self.assertEqual(["{!terms f=name separator='|'}a,b|c"], translate_to_solr_json_dsl(body)["filter"])

    def test_a_key_that_narrows_the_hits_leaves_the_operation_out(self):
        with self.assertRaises(ValueError):
            _sampled_search(dict(self._body(), post_filter={"term": {"a": "b"}}))

    def test_other_shapes_are_not_taken_for_a_sampled_search(self):
        self.assertIsNone(_sampled_search({"query": {"match_all": {}}}))
        self.assertIsNone(_sampled_search(self._body(sampler={"shard_size": 100, "max_docs_per_value": 2})))
        self.assertIsNone(_sampled_search(self._body(aggs={"s": {"sampler": {}}})))
        two_samplers = self._body(aggs={"s": {"sampler": {}, "aggs": {"a": {"terms": {"field": "x"}}}},
                                        "t": {"sampler": {}, "aggs": {"b": {"terms": {"field": "y"}}}}})
        self.assertIsNone(_sampled_search(two_samplers))

    def test_an_aggregation_next_to_the_sampler_needs_a_hybrid_query(self):
        # outside the sample it counts over the whole result, which a plain query's facet cannot say once the sample replaces the domain
        beside = self._body(aggs={"s": {"sampler": {}, "aggs": {"a": {"terms": {"field": "x"}}}}, "t": {"terms": {"field": "y"}}})
        with self.assertRaises(ValueError):
            _sampled_search(beside)

    HYBRID = {"hybrid": {"queries": [{"match_phrase": {"text": {"query": "a b", "slop": 2}}},
                                     {"neural": {"emb": {"query_text": "a b", "model_id": "", "k": 5}}}]}}
    PIPELINE = {"phase_results_processors": [{"score-ranker-processor": {"combination": {"technique": "rrf", "rank_constant": 60}}}]}

    def _hybrid(self):
        aggs = {"sample": {"sampler": {"shard_size": 50}, "aggs": {"t": {"terms": {"field": "text", "size": 3}}}},
                "f": {"filters": {"filters": {"one": {"match": {"text": "stock"}}}}}}
        return {"size": 10, "_source": {"excludes": ["emb"]}, "query": self.HYBRID, "aggs": aggs}

    def test_a_hybrid_query_picks_the_sample_and_the_filters_count_over_its_union(self):
        sample, facets = _sampled_search(self._hybrid(), self.PIPELINE)
        self.assertEqual(50, sample["size"])
        self.assertEqual(["q0", "q1"], list(sample["request"]["queries"]))
        self.assertEqual(["q0", "q1"], sample["request"]["params"]["combiner.query"])
        self.assertNotIn("limit", sample["request"])
        self.assertNotIn("shards.rows", sample["request"]["params"])  # the runner sets it to the sample size
        self.assertEqual(0, facets["limit"])
        self.assertEqual({"type": "terms", "field": "text", "limit": 3, "overrequest": 11}, facets["facet"]["t"])
        self.assertEqual({"query": "{!bool should=$d0 should=$d1}"}, facets["facet"]["f_one"]["domain"])
        self.assertEqual("{!lucene}" + sample["request"]["queries"]["q0"]["lucene"]["query"], facets["params"]["d0"])
        self.assertEqual(sample["request"]["queries"]["q1"], facets["params"]["d1"])
        self.assertNotIn("domain", facets["facet"]["t"])  # the sampled one counts over the sample

    def test_a_hybrid_sample_without_a_beside_aggregation_has_no_domain(self):
        body = self._hybrid()
        del body["aggs"]["f"]
        _sample, facets = _sampled_search(body, self.PIPELINE)
        self.assertEqual(["t"], list(facets["facet"]))
        self.assertNotIn("params", facets)

    def test_the_hybrid_operation_is_converted_and_drops_the_pipeline_name(self):
        op = {"name": "h", "operation-type": "search", "body": self._hybrid(), "request-params": {"search_pipeline": "p"}}
        set_search_pipelines({"p": self.PIPELINE})
        try:
            skipped = []
            self.assertTrue(convert_operation(op, [], skipped, "", ""))
        finally:
            set_search_pipelines({})
        self.assertEqual("sampled-search", op["operation-type"])
        self.assertNotIn("request-params", op)
        self.assertEqual([], skipped)

    def test_the_operation_is_converted_and_not_left_out(self):
        op = {"name": "sampled", "operation-type": "search", "body": self._body()}
        skipped = []
        self.assertTrue(convert_operation(op, [], skipped, "", ""))
        self.assertEqual("sampled-search", op["operation-type"])
        self.assertEqual({"query": "alternatenames:street", "size": 100}, op["sample"])
        self.assertEqual([], skipped)


class TestAddNestedChunks(unittest.TestCase):
    _FILES = {
        "workload.json": '{"collections": [{"name": "c", "configset-path": "configsets/quora-dense-embedding"}]}',
        "common_operations/create_collection.json":
            '{"operation-type": "create-collection", "configset-path": "configsets/quora-dense-embedding"}',
        "operations/default.json":
            '[{"name": "index-append", "update-handler": "update/json/docs", "bulk-size": 100},\n'
            ' {"name": "match-all", "operation-type": "search", "body": {"query": "*:*"}}]',
        "operations/semantic_search.json":
            '{"body": {\n  "query": "_query_:\\"{!knn_text_to_vector model=text-to-vector f=passage_embedding topK={{ k }}}what\\""}}',
        "configsets/quora-dense-embedding/schema.xml":
            '<schema name="quora-dense-embedding">\n  <field name="passage_embedding" type="v" />\n</schema>',
        "configsets/quora-dense-embedding/solrconfig.xml":
            '<config><str name="inputField">text</str><str name="outputField">passage_embedding</str></config>',
    }

    def _convert(self, tmp):
        source, output = os.path.join(tmp, "neural_search"), os.path.join(tmp, "out")
        os.makedirs(os.path.join(source, "params", "nested"))
        with open(os.path.join(source, "params", "nested", "nested_semantic_search.json"), "w", encoding="utf-8") as f:
            f.write("{}")
        for name, text in self._FILES.items():
            path = os.path.join(output, name)
            os.makedirs(os.path.dirname(path), exist_ok=True)
            with open(path, "w", encoding="utf-8") as f:
                f.write(text)
        issues = []
        with mock.patch.object(nested, "source_workload", ["neural_search"]):
            nested.add_nested_chunks(source, output, issues)
        return output, issues

    def _render(self, output, name, **params):
        with open(os.path.join(output, name), encoding="utf-8") as f:
            return json.loads(jinja2.Template(f.read()).render(**params))

    def test_nested_run_creates_and_searches_the_chunk_collection(self):
        with tempfile.TemporaryDirectory() as tmp:
            output, issues = self._convert(tmp)
            self.assertEqual(1, len(issues))
            create = self._render(output, "common_operations/create_collection.json", nested=True)
            workload = self._render(output, "workload.json", nested=True)
            index, match_all = self._render(output, "operations/default.json", nested=True)
            search = self._render(output, "operations/semantic_search.json", nested=True, k=10)["body"]
            with open(os.path.join(output, "configsets/quora-nested-dense-embedding/schema.xml"), encoding="utf-8") as f:
                schema = f.read()
        self.assertEqual("configsets/quora-nested-dense-embedding", create["configset-path"])
        self.assertEqual("configsets/quora-nested-dense-embedding", workload["collections"][0]["configset-path"])
        self.assertEqual({"source": "text", "field": "passage_chunks", "input": "passage_chunk"}, index["child-chunk"])
        self.assertEqual("*:* -_nest_path_:*", match_all["body"]["filter"])
        self.assertIn("childrenOf='*:* -_nest_path_:*'}what", search["params"]["knnq"])
        self.assertIn('name="_nest_path_"', schema)

    def test_flat_run_is_unchanged(self):
        with tempfile.TemporaryDirectory() as tmp:
            output, _ = self._convert(tmp)
            for name in ("workload.json", "common_operations/create_collection.json", "operations/default.json",
                         "operations/semantic_search.json"):
                flat = jinja2.Template(self._FILES[name]).render(k=10)
                self.assertEqual(json.loads(flat), self._render(output, name, k=10), name)
