# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements. See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License. You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
import unittest
import urllib.parse

from urllib.parse import unquote_plus

from solrorbit.conversion import ppl


def sql(query, integers=()):
    return ppl.to_sql(query, integers)[0].replace("JJ_COLLECTION", "T")


class TestPplToSql(unittest.TestCase):
    """The statements are the ones the clickbench workload for Solr runs, which were compared with the answers of OpenSearch."""

    def test_a_count_with_a_filter(self):
        self.assertEqual("SELECT COUNT(*) FROM T WHERE AdvEngineID <> 0", sql("source = T | where AdvEngineID!=0 | stats count()"))

    def test_a_grouping_aliases_its_count_and_sorts_by_it(self):
        self.assertEqual("SELECT UserID, COUNT(*) AS c FROM T GROUP BY UserID ORDER BY c DESC LIMIT 10",
                         sql("source = T | stats count() by UserID | sort - `count()` | head 10"))

    def test_a_grouping_without_head_returns_every_group(self):
        self.assertNotIn("LIMIT", sql("source = T | where AdvEngineID!=0 | stats count() by AdvEngineID | sort - `count()`"))

    def test_the_empty_string_is_not_indexed(self):
        self.assertEqual("SELECT SearchPhrase, COUNT(*) AS c FROM T WHERE SearchPhrase <> '' GROUP BY SearchPhrase ORDER BY c DESC LIMIT 10",
                         sql("source = T | where SearchPhrase != '' | stats count() as c by SearchPhrase | sort - c | head 10"))

    def test_a_like_with_letters_is_not_written_as_sql_because_ppl_ignores_case_and_sql_like_does_not(self):
        with self.assertRaises(ppl.PplNeedsStream):
            sql("source = T | where like(Title, '%Google%') | stats count() as c by SearchPhrase | sort - c | head 10")
        with self.assertRaises(ppl.PplNeedsStream):
            sql("source = T | where not like(URL, '%.google.%') | stats count() as c by SearchPhrase | sort - c | head 10")

    def test_a_regular_expression_keeps_one_backslash_in_a_streaming_expression(self):
        """The expression parser turns \\" into a quote and leaves a backslash as it is, so a doubled one reaches Lucene doubled
        and ``URL:/.*\\.google.*/`` then asks for a backslash in the URL."""
        path, _ = ppl.request("source = T | where not like(URL, '%.a-b%') | stats count() as c, dc(UserID) by SearchPhrase | sort - c | head 10")
        self.assertIn("/stream?", path)
        self.assertIn("URL:/.*\\.[aA]\\-[bB].*/", unquote_plus(path))
        self.assertNotIn("\\\\", unquote_plus(path))

    def test_regex_match_is_a_lucene_regular_expression_over_the_whole_value(self):
        path, _ = ppl.request("source = T | where regex_match(url_path, '[.](env|git|php)([.]|$)') | stats count() as c")
        self.assertIn('stats(', unquote_plus(path))
        self.assertIn("url_path:/.*[.](env|git|php)([.].*)?/", unquote_plus(path))

    def test_a_regex_match_that_means_something_else_in_lucene_is_refused(self):
        for pattern in ("\\d+", "a^b", "(?i)x", "a@b"):
            with self.assertRaises(ppl.PplUntranslatable):
                ppl.request("source = T | where regex_match(f, '%s') | stats count() as c" % pattern)

    def test_sums_of_a_field_plus_a_number_are_one_sum_and_a_count(self):
        path, _ = ppl.request("source = T | stats sum(b) as s0, sum(b + 2) as s2, sum(b - 3) as s3")
        expr = unquote_plus(path)
        self.assertIn('q="b:*", sum(b), count(*)', expr)
        self.assertIn("sum(b) as s0, add(sum(b),mult(2,count(*))) as s2, add(sum(b),mult(-3,count(*))) as s3", expr)

    def test_an_average_in_a_rollup_divides_by_the_documents_that_have_the_field(self):
        path, _ = ppl.request("source = T | eval r = if(s >= 400, 1, 0) | stats count() as c, sum(r) as sr, avg(b) as ab by t, ip "
                              "| sort - c | head 10")
        expr = unquote_plus(path)
        self.assertIn("coalesce(b,0) as b_value, if(isNull(b),0,1) as b_present", expr)
        self.assertIn('div(sum(b_value),if(gt(sum(b_present),0),sum(b_present),1)),"null") as ab', expr)
        self.assertNotIn("avg(", expr)

    def test_an_eval_of_arithmetic_is_computed_per_document_and_null_adds_nothing(self):
        path, _ = ppl.request("source = T | eval tb = a + b | stats sum(tb) as s, avg(tb) as m by k | sort - s")
        expr = unquote_plus(path)
        self.assertIn("if(or(isNull(a),isNull(b)),0,add(coalesce(a,0),coalesce(b,0))) as tb", expr)
        self.assertIn("if(or(isNull(a),isNull(b)),0,1) as tb_present", expr)
        self.assertIn('fl="k,a,b"', expr)

    def test_a_grouping_by_the_minute_of_a_date(self):
        path, _ = ppl.request("source = T | eval m = minute(`@timestamp`) | stats count() as c by id, m | sort - c | head 10")
        expr = unquote_plus(path)
        self.assertIn("floor(mod(div(epoch(@timestamp),60000),60)) as m", expr)
        self.assertIn('q="@timestamp:*"', expr)
        self.assertIn('over="id,m"', expr)

    def test_a_division_by_a_field_is_refused(self):
        with self.assertRaises(ppl.PplUntranslatable):
            ppl.request("source = T | eval r = a / b | stats sum(r) as s by k | sort - s")

    def test_dedup_keeps_the_first_document_of_each_key_in_the_order_of_the_sort(self):
        path, _ = ppl.request("source = T | where isnotnull(m) | sort - `@timestamp`, id | dedup m, code "
                              "| fields m, code, `@timestamp`, id | sort m, code")
        expr = unquote_plus(path)
        self.assertIn('q="m:* AND m:* AND code:*"', expr)
        self.assertIn('sort="m asc,code asc,@timestamp desc,id asc"', expr)
        self.assertIn('over="m,code"), by="m asc,code asc")', expr)

    def test_dedup_with_an_option_is_refused(self):
        with self.assertRaises(ppl.PplUntranslatable):
            ppl.request("source = T | dedup 2 a | fields a")

    def test_an_eval_after_stats_without_a_group_is_computed_over_one_rollup(self):
        path, _ = ppl.request("source = T | eval e = if(code > 499, 1, 0) | stats count() as total, sum(e) as errors "
                              "| eval pct = round(errors * 100.0 / total, 4)")
        expr = unquote_plus(path)
        self.assertIn('val(1) as all_rows), over="all_rows", count(*), sum(e)', expr)
        self.assertIn("count(*) as total, sum(e) as errors", expr)
        self.assertIn('precision(if(eq(count(*),0),"null",div(mult(sum(e),100.0),if(eq(count(*),0),1,count(*)))),4) as pct', expr)

    def test_an_eval_after_stats_that_reads_an_unknown_name_is_refused(self):
        with self.assertRaises(ppl.PplUntranslatable):
            ppl.request("source = T | stats sum(a) as s by k | eval x = s / other | sort - s")

    def test_percentiles_by_a_time_span_are_a_timeseries_over_the_window_of_the_workload(self):
        path, _ = ppl.request("source = T | stats percentile(x, 99) as p by span(@timestamp, 5m) as b | sort - b",
                              window=("{{ date_range_start | default('a') }}", "{{ date_range_end | default('b') }}"))
        self.assertIn("{{ date_range_start | default('a') }}%2FDAY", path)
        expr = unquote_plus(path)
        self.assertIn('gap="+5MINUTE"', expr)
        self.assertIn('per(x,99), count(*)), gt(count(*),0)), by="@timestamp desc")', expr)

    def _counted(self, query, window=("{{ date_range_start | default('a') }}", "{{ date_range_end | default('b') }}")):
        path, _ = ppl.request(query, set(), {"@timestamp"}, {"@timestamp"}, window)
        return unquote_plus(path)

    def test_a_count_by_a_time_span_is_a_timeseries_over_the_range_of_the_query(self):
        expr = self._counted("source = T | where `@timestamp` >= '2022-12-30 05:00:00' and `@timestamp` < '2023-01-07 12:00:00' "
                             "| stats count() by span(`@timestamp`, 1d)")
        self.assertIn('start="2022-12-30T00:00:00Z", end="2023-01-07T12:00:00Z", gap="+1DAY"', expr)
        self.assertIn('count(*)), gt(count(*),0))', expr)
        self.assertNotIn("/export", expr)

    def test_a_count_by_a_time_span_without_a_range_takes_the_window_of_the_workload(self):
        expr = self._counted("source = T | stats count() by span(`@timestamp`, 1h)")
        self.assertIn('''start="{{ date_range_start | default('a') }}/DAY", end="{{ date_range_end | default('b') }}", gap="+1HOUR"''', expr)

    def test_a_count_by_a_time_span_reads_the_documents_where_a_timeseries_could_leave_rows_out(self):
        # no known window, one bound only, or a choice between conditions: the window of the data is not known
        for query, window in (("stats count() by span(`@timestamp`, 1h)", ("REPLACE_WITH_START", "REPLACE_WITH_END")),
                              ("where `@timestamp` >= '2023-01-01 00:00:00' | stats count() by span(`@timestamp`, 1h)", None),
                              ("where code = 1 or `@timestamp` >= '2023-01-01 00:00:00' and `@timestamp` < '2023-01-02 00:00:00' "
                               "| stats count() by span(`@timestamp`, 1h)", None),
                              ("stats count() by span(`@timestamp`, 7h)", None)):
            expr = self._counted("source = T | " + query, window) if window else self._counted("source = T | " + query)
            self.assertNotIn("timeseries(", expr, query)

    def test_a_timechart_is_a_grouping_by_the_span_and_the_field(self):
        path, _ = ppl.request("source = T | timechart span=1h count() by code")
        self.assertIn('over="span,code"', unquote_plus(path))

    def test_a_timechart_folds_the_series_beyond_the_tenth_into_other(self):
        path, _ = ppl.request("source = T | timechart span=1h count() by code")
        expr = unquote_plus(path)
        self.assertIn('bucketSorts="count(*) desc", bucketSizeLimit=10', expr)
        self.assertIn('if(isNull(kept),if(eq(code,"NULL"),"NULL","OTHER"),code) as code', expr)
        self.assertIn("sum(series_count) as count", expr)
        self.assertIn("adds the rest up as OTHER", ppl.request("source = T | timechart span=1h count() by code")[1])

    def test_a_percentile_grouping_keeps_the_group_of_documents_without_an_optional_key(self):
        query = ("source = T | where t > 0 | eval err = if(s >= 500, 1, 0) | stats count() as c, percentile(t, 99) as p, "
                 "sum(err) as e by agent, url | where c >= 10 | sort - p | head 25")
        ppl.set_optional_keys(("agent",))
        self.addCleanup(ppl.set_optional_keys, ())
        expr = unquote_plus(ppl.request(query)[0])
        self.assertIn('-agent:*", buckets="url"', expr)
        self.assertIn('if(isNull(agent),"NULL",agent) as agent', expr)
        self.assertIn('merge(sort(', expr)
        self.assertIn("lacks one of agent is grouped under NULL", ppl.request(query)[1])
        ppl.set_optional_keys(())
        self.assertNotIn("merge(", unquote_plus(ppl.request(query)[0]))

    def test_a_negative_number_is_escaped_in_a_lucene_query(self):
        path, _ = ppl.request("source = T | where x != -1 and y in (-2, 3) | stats percentile(z, 50) as p by k")
        self.assertIn("(x:* -x:\\-1)", unquote_plus(path))
        self.assertIn("y:(\\-2 OR 3)", unquote_plus(path))

    def test_a_condition_after_stats_filters_the_groups(self):
        path, _ = ppl.request("source = T | stats count() as c by a | where c > 10 | sort - c | head 5")
        expr = unquote_plus(path)
        self.assertIn("/stream?", path)
        self.assertNotIn("c:{10", expr)
        self.assertIn('having(rollup(', expr)
        self.assertIn('gt(count(*),10)), sort="count(*) desc")', expr)

    def test_the_average_length_of_a_string_with_a_condition_on_the_count(self):
        path, _ = ppl.request("source = T | where u != '' | stats avg(length(u)) as l, count() as c by k | where c > 100 "
                              "| sort - l | head 25", {"k"}, {"k"})
        expr = unquote_plus(path)
        self.assertIn('if(isNull(u),0,sub(length(split(coalesce(u,"-"),"")),1)) as u_length', expr)
        self.assertIn("gt(c,100)", expr)
        self.assertIn('sort="l desc"', expr)

    def test_several_assignments_in_one_eval_make_group_keys(self):
        path, _ = ppl.request("source = T | eval `ip - 1` = ip - 1, `ip - 2` = ip - 2 | stats count() as c by ip, `ip - 1`, `ip - 2` "
                              "| sort - c | head 10", {"ip"}, {"ip"})
        expr = unquote_plus(path)
        self.assertIn("as ip_1, if(isNull(ip),0,sub(coalesce(ip,0),2)) as ip_2", expr)
        self.assertIn('over="ip,ip_1,ip_2"', expr)

    def test_a_constant_and_the_minute_of_a_date_are_group_keys(self):
        path, _ = ppl.request("source = T | eval k = 1 | stats count() as c by k, URL | sort - c | head 10")
        self.assertIn('val(1) as k), over="k,URL"', unquote_plus(path))
        path, _ = ppl.request("source = T | eval m = extract(minute from t) | stats count() as c by u, m | sort - c | head 10")
        self.assertIn("floor(mod(div(epoch(t),60000),60)) as m", unquote_plus(path))

    def test_sums_without_names_are_named_after_the_field_and_the_number(self):
        path, _ = ppl.request("source = T | stats sum(w), sum(w+1)")
        self.assertIn("sum(w) as s0, add(sum(w),mult(1,count(*))) as s1", unquote_plus(path))

    def test_a_like_without_letters_is_a_sql_like(self):
        self.assertEqual("SELECT SearchPhrase, COUNT(*) AS c FROM T WHERE Code LIKE '%12_4%' GROUP BY SearchPhrase ORDER BY c DESC LIMIT 10",
                         sql("source = T | where like(Code, '%12_4%') | stats count() as c by SearchPhrase | sort - c | head 10"))

    def test_distinct_count_in_sql(self):
        self.assertEqual("SELECT SearchPhrase, COUNT(*) AS c, COUNT(DISTINCT UserID) FROM T WHERE SearchPhrase IS NOT NULL GROUP BY SearchPhrase ORDER BY c DESC LIMIT 10",
                         sql("source = T | stats count() as c, dc(UserID) by SearchPhrase | sort - c | head 10"))

    def test_avg_of_an_integer_field_is_cast(self):
        self.assertEqual("SELECT AVG(CAST(ResolutionWidth AS DOUBLE)) FROM T", sql("source = T | stats avg(ResolutionWidth)", {"ResolutionWidth"}))
        self.assertEqual("SELECT AVG(UserID) FROM T", sql("source = T | stats avg(UserID)", {"ResolutionWidth"}))

    def test_head_from_is_an_offset(self):
        self.assertTrue(sql("source = T | stats count() as p by URL | sort - p | head 10 from 1000").endswith("OFFSET 1000 FETCH NEXT 10 ROWS ONLY"))

    def test_a_timestamp_is_written_as_solr_reads_a_date(self):
        self.assertIn("'2023-01-01T00:00:00Z'", sql("source = T | where `@timestamp` >= '2023-01-01 00:00:00' | fields id | head 1"))

    def test_the_collection_template_is_kept_and_named_collection_name(self):
        collection, _ = ppl.statement("source = {{index_name | default('clickbench')}} | stats count()")
        self.assertEqual("{{collection_name | default('clickbench')}}", collection)
        path = ppl.path("source = {{index_name | default('clickbench')}} | stats count()")
        self.assertEqual("/solr/{{collection_name | default('clickbench')}}/sql?stmt=SELECT+COUNT%28%2A%29+FROM+{{collection_name | default('clickbench')}}", path)

    def test_what_has_no_form_is_refused_with_the_reason(self):
        for query, word in (("source = T | eval k = 1 | stats count() by k", "eval"),
                            ("source = T | stats avg(length(URL)) by CounterID", "avg(length(URL))"),
                            ("source = T | stats count() by span(EventTime, 1M)", "fixed width"),
                            ("source = T | join a b", "join")):
            with self.assertRaises(ppl.PplUntranslatable) as caught:
                sql(query)
            self.assertIn(word, str(caught.exception))


class TestStatementsTheHandlerNeedsSpecially(unittest.TestCase):
    def test_a_grouping_by_two_fields_runs_in_map_reduce_mode(self):
        path, _ = ppl.request("source = T | stats count() by UserID, SearchPhrase | head 10")
        self.assertTrue(path.endswith("&aggregationMode=map_reduce"))
        path, _ = ppl.request("source = T | stats count() by UserID | head 10")
        self.assertNotIn("aggregationMode", path)

    def test_a_sort_on_a_count_and_a_field_runs_in_map_reduce_mode(self):
        path, _ = ppl.request("source = T | stats count() as p by URL | sort - p, URL | head 10")
        self.assertTrue(path.endswith("&aggregationMode=map_reduce"))

    def test_a_map_reduce_grouping_without_head_has_a_limit_since_the_handler_returns_100_rows_without_one(self):
        path, _ = ppl.request("source = T | stats count() as count by a, b, c | sort - count")
        self.assertIn("aggregationMode=map_reduce", path)
        self.assertIn("LIMIT+100000", path)
        path, _ = ppl.request("source = T | stats count() by a | sort - c")
        self.assertNotIn("LIMIT", path)

    def test_a_group_key_of_an_integer_type_keeps_the_facet_mode(self):
        path, _ = ppl.request("source = T | stats count() by SearchEngineID, SearchPhrase | head 10", {"SearchEngineID"})
        self.assertNotIn("aggregationMode", path)

    def test_a_grouped_distinct_count_without_where_gets_one(self):
        self.assertEqual("SELECT RegionID, COUNT(DISTINCT UserID) AS u FROM T WHERE RegionID IS NOT NULL GROUP BY RegionID ORDER BY u DESC LIMIT 10",
                         sql("source = T | stats dc(UserID) as u by RegionID | sort -u | head 10"))
        self.assertNotIn("IS NOT NULL", sql("source = T | stats dc(UserID) as u"))

    def test_an_offset_on_a_grouping_carries_the_note_about_the_defect(self):
        _, note = ppl.request("source = T | stats count() as p by URL | sort - p | head 10 from 1000")
        self.assertIn("drops OFFSET", note)
        self.assertIsNone(ppl.request("source = T | fields id | head 10 from 5")[1])


class TestWhatIsNotReadIsNotDropped(unittest.TestCase):
    def test_a_template_condition_held_in_the_query_is_refused_and_not_left_out_of_the_statement(self):
        for query in ("source = c {% if x %}| head 1{% endif %}", "source = c __J_0__ | head 1"):
            with self.assertRaises(ppl.PplUntranslatable) as caught:
                sql(query)
            self.assertIn("Jinja2", str(caught.exception))


class TestSelectionsAndAliases(unittest.TestCase):
    def test_every_field_is_refused(self):
        with self.assertRaises(ppl.PplUntranslatable) as caught:
            sql("source = T | head 10")
        self.assertIn("name the fields", str(caught.exception))

    def test_a_reserved_alias_is_quoted_in_the_sort_too(self):
        self.assertEqual("SELECT client_ip, COUNT(*) AS `count` FROM T GROUP BY client_ip ORDER BY `count` DESC",
                         sql("source = T | stats count() as count by client_ip | sort - count"))


class TestFieldsNamedWithAnAt(unittest.TestCase):
    def test_such_a_field_in_a_selection_sort_or_aggregate_is_refused(self):
        for query in ("source = T | fields `@timestamp` | head 5",
                      "source = T | where a = 1 | sort `@timestamp`, trace_id | fields request_url | head 5",
                      "source = T | stats min(`@timestamp`) as first by client_ip"):
            with self.assertRaises(ppl.PplUntranslatable) as caught:
                sql(query)
            self.assertIn("starts with @", str(caught.exception))

    def test_in_a_filter_only_it_is_kept(self):
        self.assertEqual("SELECT COUNT(*) FROM T WHERE `@timestamp` >= '2023-01-01T00:00:00Z'",
                         sql("source = T | where `@timestamp` >= '2023-01-01 00:00:00' | stats count()"))


class TestNoModeRunsIt(unittest.TestCase):
    def test_an_integer_key_with_a_sort_on_several_keys_is_refused(self):
        with self.assertRaises(ppl.PplUntranslatable):
            ppl.to_sql("source = T | stats count() as c by elb_status_code, type | sort - c, type", {"elb_status_code"})
        ppl.to_sql("source = T | stats count() as c by elb_status_code, type | sort - c", {"elb_status_code"})


class TestStatementsTheSqlHandlerCannotRunBecomeStreamingExpressions(unittest.TestCase):
    def _expr(self, query, integers=(), numeric=None, dates=()):
        path, note = ppl.request(query, set(integers), numeric, set(dates))
        self.assertIn("/stream?expr=", path)
        return urllib.parse.unquote_plus(path.split("expr=", 1)[1]), path, note

    def test_a_selection_with_a_field_named_with_an_at_sign_puts_that_field_last_in_fl(self):
        expr, path, note = self._expr("source = T | where like(agent, '%Safari%') | sort `@timestamp`, id | head 10 | fields url")
        self.assertIn('fl="url,id,@timestamp"', expr)
        self.assertIn('sort="@timestamp asc,id asc"', expr)
        self.assertIn('qt="/export"', expr)
        self.assertIn('q="agent:/.*[sS][aA][fF][aA][rR][iI].*/"', expr)
        self.assertTrue(expr.startswith("top(n=10, search("))
        self.assertIn("{{ collection_name | default('T') }}", path)
        self.assertIn("streaming expression", note)

    def test_a_grouped_like_with_a_distinct_count_goes_to_a_facet_with_count_dist(self):
        expr, _, _ = self._expr("source = T | where like(Title, '%Google%') | stats count() as c, dc(UserID) by SearchPhrase | sort - c | head 10")
        self.assertTrue(expr.startswith("facet("))
        self.assertIn("countDist(UserID)", expr)
        self.assertNotIn("DISTINCT", expr)
        self.assertIn('q="Title:/.*[gG][oO][oO][gG][lL][eE].*/', expr)

    def test_a_count_without_a_group_key_is_a_stats_source(self):
        expr, _, _ = self._expr("source = T | where like(URL, '%google%') | stats count()")
        self.assertEqual('stats(T, q="URL:/.*[gG][oO][oO][gG][lL][eE].*/", count(*))'.replace("T,", "{{ collection_name | default('T') }},"), expr)

    def test_a_percentile_or_a_date_without_a_group_key_is_still_refused(self):
        with self.assertRaises(ppl.PplUntranslatable):
            ppl.to_stream("source = T | where like(a, '%x%') | stats avg(b)")
        with self.assertRaises(ppl.PplUntranslatable):
            ppl.to_stream("source = T | where like(a, '%x%') | stats min(d)", date_fields={"d"})

    def test_two_fields_named_with_an_at_sign_cannot_both_be_last(self):
        with self.assertRaises(ppl.PplUntranslatable):
            ppl.request("source = T | sort `@timestamp`, `@x` | head 10 | fields a")

    def test_a_grouping_by_integer_keys_sorts_by_the_count_only_and_says_which_keys_it_left_out(self):
        expr, _, note = self._expr("source = T | stats count() as c by a, b | sort - c, a, b", integers={"a"}, numeric={"a"})
        self.assertIn('by="count(*) desc,b asc"', expr)
        self.assertIn('rollup(search(', expr)
        self.assertIn("numeric group keys a", note)
        self.assertNotIn("a asc", expr.split("by=")[1])

    def test_grouped_fields_are_read_in_the_order_of_every_key_one_group_at_a_time(self):
        expr, _, _ = self._expr("source = T | stats count() as c by a, b | sort - c, a, b | head 5", integers={"a"}, numeric={"a"})
        self.assertIn('sort="a asc,b asc", qt="/export"', expr)
        self.assertTrue(expr.startswith("top(n=5, rollup("), expr)

    def test_a_numeric_key_that_some_documents_lack_keeps_the_groups_in_memory(self):
        # /export sorts a missing number as 0, so the two groups would interleave
        ppl.set_optional_keys(("a",))
        self.addCleanup(ppl.set_optional_keys, ())
        expr, _, _ = self._expr("source = T | stats count() as c by a, b | sort - c, a, b", integers={"a"}, numeric={"a"})
        self.assertIn("hashRollup(", expr)
        self.assertNotIn('sort="a asc,b asc"', expr)

    def test_a_sort_on_numeric_keys_alone_is_refused(self):
        with self.assertRaises(ppl.PplUntranslatable):
            ppl.request("source = T | stats count() by a, b | sort a, b", {"a", "b"}, {"a", "b"})

    def test_min_and_max_of_a_date_field_go_through_epoch(self):
        expr, _, _ = self._expr("source = T | where `@timestamp` > '2026-01-01 00:00:00' | stats min(`@timestamp`) as f, count() as n by a, b | sort - n | head 5",
                                integers={"b"}, numeric={"b"}, dates={"@timestamp"})
        self.assertIn("select(search(", expr)
        self.assertIn("epoch(@timestamp) as ts_timestamp", expr)
        self.assertIn("min(ts_timestamp)", expr)
        self.assertIn("q=\"@timestamp:{2026-01-01T00:00:00Z TO *]\"", expr)

    def test_a_head_with_an_offset_returns_the_rows_up_to_the_page(self):
        path, note = ppl.request("source = T | eval d = u | stats count() as c by a, d | sort - c, a, d | head 5 from 10", {"a"}, {"a"})
        expr = unquote_plus(path)
        self.assertIn("top(n=15, ", expr)
        # a missing numeric key sorts first, as PPL's null does, and the key itself is not rewritten: an evaluator makes it a double
        self.assertIn('sort="count(*) desc,a_set asc,a asc,d asc"', expr)
        self.assertIn("if(isNull(a),0,1) as a_set", expr)
        self.assertIn('over="a,d,a_set"', expr)
        self.assertNotIn("coalesce(a", expr)
        self.assertIn("u as d", expr)
        self.assertIn("last 5", note)

    def test_a_case_may_give_a_field_and_an_else(self):
        path, _ = ppl.request("source = T | eval s = case(e = 0 and v > 2, r else '') | stats count() as c by s | sort - c, s | head 10")
        expr = unquote_plus(path)
        # a document without a field of a condition takes the else value, as in PPL
        self.assertIn('if(and(eq(coalesce(e,1),0),gt(coalesce(v,2),2)),r,"") as s', expr)
        self.assertIn('fl="e,v,r"', expr)
        self.assertNotIn("e:*", expr)

    def test_a_rex_of_the_text_after_the_last_delimiter_is_a_split(self):
        path, _ = ppl.request('''source = T | where isnotnull(p) | rex field=p "[.](?<ext>[A-Za-z0-9]+)$" | where isnotnull(ext) and ext != '' '''
                              '''| stats count() as c by ext | sort - c, ext | head 10''')
        expr = unquote_plus(path)
        self.assertIn('valueAt(rev(split(p,"[.]")),0) as ext', expr)
        self.assertIn("p:/.*[.][A-Za-z0-9]+/", expr)
        self.assertIn('over="ext"', expr)

    def test_another_rex_is_refused(self):
        for query in ('source = T | rex field=p "(?<a>[0-9]+)-x" | where isnotnull(a) | stats count() by a',
                      'source = T | rex field=p "[.](?<a>[a-z.]+)$" | where isnotnull(a) | stats count() by a',
                      'source = T | rex field=p "[.](?<a>[a-z]+)$" | stats count() by a'):
            with self.assertRaises(ppl.PplUntranslatable):
                ppl.request(query)

    def test_a_percentile_next_to_a_sum_of_a_flag_joins_a_filtered_count(self):
        path, note = ppl.request("source = T | eval err = if(s >= 500, 1, 0) | stats count() as n, percentile(t, 99) as p, sum(err) as e by a, b "
                                 "| where n >= 10 | sort - p | head 25")
        expr = unquote_plus(path)
        self.assertIn('sort(facet({{', expr) if "{{" in expr else self.assertIn("sort(facet(T, ", expr)
        self.assertIn('q="s:[500 TO *]"', expr)
        self.assertIn("leftOuterJoin(", expr)
        self.assertIn('on="a,b"', expr)
        self.assertIn("count(*) as n, per(t,99) as p, coalesce(e,0) as e", expr)
        self.assertIn("gteq(n,10)", expr)
        self.assertIn('top(n=25, sort(having(', expr)
        self.assertIn("PPL aliases", note)

    def test_a_percentile_next_to_another_eval_is_still_refused(self):
        with self.assertRaises(ppl.PplUntranslatable):
            ppl.request("source = T | eval w = if(s >= 500, 2, 0) | stats percentile(t, 99) as p, sum(w) as e by a | sort - p | head 5")

    def test_a_date_without_a_time_is_its_midnight(self):
        expr, _, _ = self._expr("source = T | where d >= '2013-07-01' and d <= '2013-07-31' and s = '2013-07-01' | eval e = s | stats count() as c by e | sort - c | head 3",
                                dates={"d"})
        self.assertIn("d:[2013-07-01T00:00:00Z TO *] AND d:[* TO 2013-07-31T00:00:00Z]", expr)
        self.assertIn('s:\\"2013-07-01\\"', expr)  # not a date field: the value stays as written

    def test_conditions_in_the_query_syntax(self):
        expr, _, _ = self._expr("source = T | where x >= 3 and (y = 'p q' or y in ('r','s')) and not z = 'w' and u != '' | sort `@timestamp` | head 3 | fields a")
        self.assertIn('q="(x:[3 TO *] AND (y:\\"p q\\" OR y:(\\"r\\" OR \\"s\\")) AND (z:* -z:\\"w\\") AND u:?*)"', expr)


class TestIsNotNullAndASelectionOfEveryField(unittest.TestCase):
    def test_isnotnull_is_is_not_null_in_a_statement(self):
        path, _ = ppl.request("source = T | where isnotnull(url_path) | stats count() as c by a, url_path | head 10")
        self.assertIn("WHERE+url_path+IS+NOT+NULL", path)

    def test_isnull_is_is_null_in_a_statement(self):
        path, _ = ppl.request("source = T | where isnull(url_path) | stats count() as c by a | head 10")
        self.assertIn("url_path+IS+NULL", path)

    def test_a_selection_of_every_field_is_written_for_the_select_handler(self):
        path, note = ppl.request("source = T | where `@timestamp` >= '2026-09-23 00:00:00' | sort - `@timestamp`, id | head 1000")
        decoded = urllib.parse.unquote_plus(path)
        self.assertIn("/select?", path)
        self.assertIn("q=@timestamp:[2026-09-23T00:00:00Z TO *]", decoded)
        self.assertIn("sort=@timestamp desc,id asc", decoded)
        self.assertIn("rows=1000", decoded)
        self.assertTrue(decoded.endswith("&fl=*"))
        self.assertIn("select handler", note)

    def test_a_selection_of_every_field_with_an_offset_starts_at_it(self):
        path, _ = ppl.request("source = T | sort a | head 10 from 20")
        self.assertIn("rows=10", path)
        self.assertIn("start=20", path)

    def test_a_selection_of_every_field_without_a_head_has_a_bounded_rows(self):
        path, _ = ppl.request("source = T | where x = 1")
        self.assertIn("rows=%d" % ppl.SELECT_ROWS, path)


class TestSpan(unittest.TestCase):
    def _expr(self, query):
        path, note = ppl.request(query, {"code"}, {"code", "@timestamp"}, {"@timestamp"})
        self.assertIn("/stream?expr=", path)
        return urllib.parse.unquote_plus(path.split("expr=", 1)[1]), note

    def test_a_span_is_the_start_of_the_bucket_in_milliseconds(self):
        expr, _ = self._expr("source = T | where code >= 500 | stats count() as n by code, span(`@timestamp`, 5m)")
        self.assertIn("mult(floor(div(epoch(@timestamp),300000)),300000) as span", expr)
        self.assertIn('over="code,span"', expr)
        self.assertIn('q="(code:[500 TO *]) AND @timestamp:*"', expr)

    def test_a_span_with_a_name_is_named_and_can_be_sorted_on(self):
        expr, _ = self._expr("source = T | stats count() by code, span(@timestamp, 1h) as bin | sort - bin")
        self.assertIn(" as bin", expr)
        self.assertIn('by="bin desc"', expr)

    def test_a_grouping_by_a_span_alone_sorts_the_export_by_the_field(self):
        expr, _ = self._expr("source = T | stats count() by span(`@timestamp`, 1d)")
        self.assertIn('sort="@timestamp asc"', expr)
        self.assertNotIn("sort(", expr)

    def test_a_span_that_is_not_a_fixed_width_is_refused(self):
        for unit in ("1M", "1w", "1y"):
            with self.assertRaises(ppl.PplUntranslatable):
                ppl.request("source = T | stats count() by span(`@timestamp`, %s)" % unit, set(), {"@timestamp"}, {"@timestamp"})


class TestPercentileAndEval(unittest.TestCase):
    def _expr(self, query):
        path, note = ppl.request(query, set(), {"@timestamp", "code"}, {"@timestamp"})
        self.assertIn("/stream?expr=", path)
        return urllib.parse.unquote_plus(path.split("expr=", 1)[1]), note

    def test_a_percentile_is_a_facet_metric_and_the_note_says_it_is_an_estimate(self):
        expr, note = self._expr("source = T | where lat > 0 | stats count() as n, avg(lat) as a, percentile(lat, 99) as p by ip | sort - a")
        self.assertTrue(expr.startswith("facet("))
        self.assertIn('buckets="ip"', expr)
        self.assertIn('bucketSorts="avg(lat) desc"', expr)
        self.assertIn("bucketSizeLimit=-1", expr)
        self.assertIn("per(lat,99)", expr)
        self.assertIn("t-digest", note)

    def test_percentile_approx_takes_the_same_form(self):
        expr, _ = self._expr("source = T | stats percentile_approx(lat, 95) as p, count() as c by code | sort code | head 5")
        self.assertIn("per(lat,95)", expr)
        self.assertIn("bucketSizeLimit=5", expr)

    def test_a_percentile_by_a_span_without_a_known_window_is_written_with_markers_to_fill_in(self):
        path, _ = ppl.request("source = T | stats percentile(lat, 50) as p by span(`@timestamp`, 5m)", set(), {"@timestamp"}, {"@timestamp"})
        self.assertIn("REPLACE_WITH_START", path)
        self.assertIn("REPLACE_WITH_END", path)

    def test_an_if_eval_summed_in_a_grouping_is_a_computed_column(self):
        expr, _ = self._expr("source = T | eval bad = if(code >= 400, 1, 0) | stats count() as n, sum(bad) as e by span(`@timestamp`, 1h) as hour | sort hour")
        self.assertIn("if(isNull(code),0,if(gteq(coalesce(code,400),400),1,0)) as bad", expr)
        self.assertIn("sum(bad)", expr)
        self.assertIn('fl="code,@timestamp"', expr)

    def test_an_eval_after_stats_without_a_group_is_written(self):
        path, _ = ppl.request("source = T | stats count() as n, sum(x) as s | eval r = round(s * 100.0 / n, 4)")
        self.assertIn("count(*) as n, sum(x) as s, precision(", unquote_plus(path))


class TestFormsThatOpenedTheBig5Operations(unittest.TestCase):
    """The forms big5 writes in PPL; each one was run on OpenSearch and on Solr over the same 1330 documents."""

    def test_a_filter_right_after_source_is_a_condition(self):
        path, _ = ppl.request("source = T process.name=kernel | sort - `@timestamp` | head 5")
        decoded = urllib.parse.unquote_plus(path)
        self.assertIn('q=process_name:"kernel"', decoded)
        self.assertIn("rows=5", decoded)

    def test_a_quoted_filter_after_source_keeps_the_value_whole(self):
        path, _ = ppl.request('source = T log.file.path="/var/log/messages/solarshark" | head 3')
        self.assertIn("/var/log/messages/solarshark", urllib.parse.unquote_plus(path))

    def test_bucket_nullable_false_drops_the_empty_key(self):
        path, _ = ppl.request("source = T | stats bucket_nullable = false count() as c by a | sort - c | head 5")
        self.assertIn("a+IS+NOT+NULL", path)

    def test_bucket_nullable_false_drops_each_empty_key_of_several(self):
        path, _ = ppl.request("source = T | stats bucket_nullable = false count() as c by a, b | sort - c | head 5")
        self.assertIn("a+IS+NOT+NULL", path)
        self.assertIn("b+IS+NOT+NULL", path)

    def test_a_query_string_over_fields_is_a_query_of_words(self):
        path, _ = ppl.request("source = T | where query_string(['message'], 'monitor status') | head 10")
        decoded = urllib.parse.unquote_plus(path)
        self.assertIn("/select?", path)
        self.assertIn("message:(monitor OR status)", decoded)

    def test_a_query_string_with_operators_is_refused(self):
        with self.assertRaises(ppl.PplUntranslatable):
            ppl.request("source = T | where query_string(['message'], 'a AND (b OR c)') | head 10")


class TestCaseLabelsAsAGroupKey(unittest.TestCase):
    QUERY = ("source = T | eval b = case(`metrics.size` < 100, 'r1', `metrics.size` >= 100 and `metrics.size` < 1000, 'r2', "
             "`metrics.size` >= 1000, 'r3') | stats count() by b")

    def _expr(self, query=None):
        path, note = ppl.request(query or self.QUERY, {"metrics.size"}, {"metrics.size"}, set())
        return urllib.parse.unquote_plus(path), note

    def test_a_case_is_nested_ifs_with_double_quoted_labels(self):
        expr, _ = self._expr()
        self.assertIn('if(lt(metrics_size,100),"r1",if(and(gteq(metrics_size,100),lt(metrics_size,1000)),"r2",'
                      'if(gteq(metrics_size,1000),"r3","null"))) as b', expr)
        self.assertNotIn("'r1'", expr)

    def test_the_label_is_the_group_key_and_the_field_is_fetched_and_required(self):
        expr, _ = self._expr()
        self.assertIn('over="b"', expr)
        self.assertIn('fl="metrics_size"', expr)
        self.assertIn('q="metrics_size:*"', expr)

    def test_a_case_that_is_not_a_comparison_with_a_number_is_refused(self):
        with self.assertRaises(ppl.PplUntranslatable):
            ppl.request("source = T | eval b = case(a < b, 'x') | stats count() by b", set(), set(), set())

    def test_an_aggregate_of_a_case_is_refused(self):
        with self.assertRaises(ppl.PplUntranslatable):
            ppl.request("source = T | eval b = case(a < 1, 'x') | stats sum(b) as s by c", set(), set(), set())


class TestBinsIsTheAutoDateHistogram(unittest.TestCase):
    def test_bin_with_bins_is_refused_with_the_reason_of_the_dsl_operations(self):
        with self.assertRaises(ppl.PplUntranslatable) as caught:
            ppl.request("source = T | bin `@timestamp` bins=20 | stats count() by `@timestamp`", set(), set(), {"@timestamp"})
        self.assertIn("auto_date_histogram", str(caught.exception))

    def test_another_unknown_command_keeps_its_own_message(self):
        with self.assertRaises(ppl.PplUntranslatable) as caught:
            ppl.request("source = T | rare a", set(), set(), set())
        self.assertIn("'rare'", str(caught.exception))
