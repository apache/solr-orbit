# SPDX-License-Identifier: Apache-2.0
#
# The OpenSearch Contributors require contributions made to
# this file be licensed under the Apache-2.0 license or a
# compatible open source license.
import json
import os
import tempfile
import unittest
from unittest import mock
from urllib.parse import unquote_plus

from solrorbit.conversion import operations as operations_module
from solrorbit.conversion import operations, renames, ppl, ppl_join

CATALOG = {
    "orders": {"collection": "{{ prefix | default('') }}orders", "rows": 1000,
               "fields": {"o_orderkey": "long", "o_custkey": "long", "o_orderdate": "date", "o_total": "double", "o_comment": "text"}},
    "customer": {"collection": "{{ prefix | default('') }}customer", "rows": 100,
                 "fields": {"c_custkey": "long", "c_name": "string", "c_phone": "string", "c_nationkey": "long"}},
    "nation": {"collection": "{{ prefix | default('') }}nation", "rows": 25, "fields": {"n_nationkey": "long", "n_name": "string"}},
}


def expr(query):
    return ppl_join.to_stream(query, CATALOG)[0]


class TestJoins(unittest.TestCase):
    QUERY = ("source = customer | join ON c_custkey = o_custkey orders | join ON c_nationkey = n_nationkey nation "
             "| where n_name = 'PERU' and o_orderdate >= date('1994-01-01') and o_orderdate < date_add(date('1994-01-01'), interval 3 month) "
             "| stats sum(o_total * (1 - .06 + 0.01)) as revenue by c_name | sort - revenue | head 5")

    def test_the_largest_collection_is_the_stream_and_each_other_one_is_held_after_it(self):
        out = expr(self.QUERY)
        self.assertIn('hashJoin(hashJoin(search({{ prefix | default(\'\') }}orders, q="o_orderdate:[\\"1994-01-01T00:00:00Z\\" TO *] AND '
                      'o_orderdate:[* TO \\"1994-04-01T00:00:00Z\\"}"', out)
        # no join inside a held side
        self.assertNotIn("hashed=sort(hashJoin", out)
        self.assertIn('hashed=sort(search({{ prefix | default(\'\') }}nation, q="n_name:\\"PERU\\""', out)

    def test_a_held_side_is_sorted_by_the_keys_it_is_joined_on(self):
        self.assertIn('by="c_custkey asc"), on="o_custkey=c_custkey")', expr(self.QUERY))

    def test_aggregates_of_expressions_are_computed_per_row_and_named_as_in_ppl(self):
        out = expr(self.QUERY)
        self.assertIn("mult(o_total,0.95) as x", out)  # the numbers are folded in decimal
        self.assertIn('hashRollup(', out)
        self.assertIn("as revenue", out)
        self.assertTrue(out.startswith("top(n=5, sort("))

    def test_the_path_keeps_the_jinja_of_the_collection_names(self):
        path = ppl_join.request(self.QUERY, CATALOG)
        self.assertTrue(path.startswith("/solr/{{ prefix | default('') }}orders/stream?expr="), path[:80])
        self.assertIn("{{ prefix | default('') }}customer", path)
        self.assertNotIn("JJC", unquote_plus(path))

    def test_a_text_field_is_read_from_the_stored_fields(self):
        out = expr("source = orders | join ON o_custkey = c_custkey customer | where like(o_comment, '%a%b%') | fields o_orderkey, o_comment")
        self.assertIn('includeStoredFields="true"', out)
        self.assertIn("valueAt(o_comment,0) as o_comment", out)
        self.assertIn('matches(o_comment,".*a.*b.*")', out)

    def test_or_is_written_in_pairs(self):
        out = expr("source = orders | join ON o_custkey = c_custkey customer | where o_total > 1 or c_name = 'a' or c_name = 'b' | fields c_name")
        self.assertIn('or(gt(o_total,1),or(eq(c_name,"a"),eq(c_name,"b")))', out)


class TestCatalog(unittest.TestCase):
    def test_several_collections_are_named_with_the_prefix_that_is_added_to_them_later(self):
        workload = {"indices": [{"name": "orders"}, {"name": "nation"}],
                    "corpora": [{"documents": [{"target-index": "orders", "document-count": 7}]}]}
        with tempfile.TemporaryDirectory() as out, mock.patch.object(operations, "declared_collections", ["orders", "nation"]), \
                mock.patch.object(renames, "_PREFIX", "{{ prefix }}"):
            with open(os.path.join(out, "workload.json"), "w", encoding="utf-8") as f:
                json.dump({"collections": [{"name": "orders"}, {"name": "nation"}]}, f)
            catalog = operations.catalog_of_collections(workload, out)
        self.assertEqual({"collection": "{{ prefix }}orders", "rows": 7}, catalog["orders"])


class TestSubqueries(unittest.TestCase):
    def test_in_is_a_join_with_the_distinct_values(self):
        out = expr("source = customer | where c_custkey in [ source = orders | where o_total > 5 | fields o_custkey ] | fields c_name")
        self.assertIn('over="o_custkey", count(*)', out)
        self.assertIn('on="c_custkey=k', out)

    def test_not_exists_keeps_the_rows_with_no_match(self):
        out = expr("source = customer | where not exists [ source = orders | where o_custkey = c_custkey ] | fields c_name")
        self.assertIn("outerHashJoin(", out)
        self.assertIn("isNull(", out)

    def test_exists_with_a_field_that_differs_reads_the_smallest_and_the_largest(self):
        out = expr("source = orders as a | where exists [ source = orders as b | where b.o_orderkey = a.o_orderkey and b.o_custkey != a.o_custkey ] "
                   "| fields a.o_orderkey")
        self.assertIn("min(o_custkey)", out)
        self.assertIn("max(o_custkey)", out)

    def test_a_correlated_scalar_is_grouped_by_the_correlated_field(self):
        out = expr("source = customer | join ON c_custkey = o_custkey orders | where o_total < "
                   "[ source = orders | where o_custkey = c_custkey | stats avg(o_total) as a | eval half = 0.5 * a | fields half ] "
                   "| stats count() as n")
        self.assertIn("avg(o_total)", out)
        self.assertIn('over="o_custkey"', out)
        self.assertIn("mult(0.5,", out)
        self.assertIn("lt(o_total,v", out)


class TestWhatIsNotReadIsRefused(unittest.TestCase):
    def test_refusals(self):
        for query in ("source = missing | fields a",
                      "source = orders | dedup o_custkey",
                      "source = orders | join ON o_custkey = c_custkey customer",
                      "source = orders | join ON o_total > c_nationkey customer | fields o_total",
                      "source = orders | stats percentile(o_total, 99)",
                      "source = orders | join ON o_custkey = c_custkey customer | fields o_total | head 3",
                      "source = orders | where regexp_replace(o_comment, 'a', 'b') = 'c' | fields o_total"):
            with self.assertRaises(ppl_join.PplJoinUntranslatable, msg=query):
                expr(query)


class TestGroupsByTheHostOfAUrl(unittest.TestCase):
    QUERY = (r"source = hits | Referer != '' | eval k = regexp_replace(Referer, '^https?://(?:www\.)?([^/]+)/.*$', '\1') "
             r"| stats avg(length(Referer)) as l, count() as c, min(Referer) by k | where c > 100000 | sort - l | head 25")

    def test_the_smallest_value_of_each_host_is_joined_to_the_metrics_of_the_large_hosts(self):
        path, note = ppl.request(self.QUERY)
        out = unquote_plus(path)
        self.assertTrue(path.startswith("/solr/{{ collection_name | default('hits') }}/stream?expr="), path[:80])
        self.assertIn('unique(sort(select(search({{ collection_name | default(\'hits\') }}, q="Referer:?*"', out)
        self.assertIn('by="k asc, Referer asc"), over="k"), hashed=sort(having(', out)
        self.assertIn("gt(count(*),100000)", out)
        self.assertIn('k, avg(length_of) as l, count(*) as c, Referer as min_Referer), sort="l desc")', out)
        self.assertIn("www.", out)
        self.assertIn("min_field", note)

    def test_another_regular_expression_is_refused(self):
        with self.assertRaises(ppl.PplUntranslatable):
            ppl.request(self.QUERY.replace("([^/]+)/.*$", "([^.]+)[.].*$"))


class TestAHeldQueryString(unittest.TestCase):
    def test_the_escapes_of_json_are_read(self):
        self.assertEqual(r"x = regexp_replace(a, '\.', '\1')", operations_module._json_string(r"x = regexp_replace(a, '\\.', '\\1')"))
        self.assertEqual("a\nb", operations_module._json_string("a\nb"))
