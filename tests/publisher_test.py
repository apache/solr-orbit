# SPDX-License-Identifier: Apache-2.0
#
# Modifications by Apache Solr contributors; see git log for details.
# Licensed under the Apache License, Version 2.0.
#
# The OpenSearch Contributors require contributions made to
# this file be licensed under the Apache-2.0 license or a
# compatible open source license.
# Modifications Copyright OpenSearch Contributors. See
# GitHub history for details.
# Licensed to Elasticsearch B.V. under one or more contributor
# license agreements. See the NOTICE file distributed with
# this work for additional information regarding copyright
# ownership. Elasticsearch B.V. licenses this file to you under
# the Apache License, Version 2.0 (the "License"); you may
# not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#	http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

from unittest import TestCase
from unittest.mock import Mock, patch

from solrorbit import publisher

# pylint: disable=protected-access
class FormatterTests(TestCase):
    def setUp(self):
        self.empty_header = ["Header"]
        self.empty_data = []

        self.metrics_header = ["Metric", "Task", "Baseline", "Contender", "Diff", "Unit"]
        self.metrics_data = [
            ["Min Throughput", "index", "17300", "18000", "700", "ops/s"],
            ["Median Throughput", "index", "17500", "18500", "1000", "ops/s"],
            ["Max Throughput", "index", "17700", "19000", "1300", "ops/s"]
        ]
        self.numbers_align = "right"

    def test_formats_as_markdown(self):
        formatted = publisher.format_as_markdown(self.empty_header, self.empty_data, self.numbers_align)
        # 1 header line, 1 separation line + 0 data lines
        self.assertEqual(1 + 1 + 0, len(formatted.splitlines()))

        formatted = publisher.format_as_markdown(self.metrics_header, self.metrics_data, self.numbers_align)
        # 1 header line, 1 separation line + 3 data lines
        self.assertEqual(1 + 1 + 3, len(formatted.splitlines()))

    def test_formats_as_csv(self):
        formatted = publisher.format_as_csv(self.empty_header, self.empty_data)
        # 1 header line, no separation line + 0 data lines
        self.assertEqual(1 + 0, len(formatted.splitlines()))

        formatted = publisher.format_as_csv(self.metrics_header, self.metrics_data)
        # 1 header line, no separation line + 3 data lines
        self.assertEqual(1 + 3, len(formatted.splitlines()))

    @patch('solrorbit.publisher.convert.to_bool')
    def test_publish_throughput_handles_different_metrics(self, mock_to_bool):
        config = Mock()

        # Configure mock to return appropriate values for different calls
        def config_opts_side_effect(*args, **kwargs):
            if args[0] == "reporting":
                if args[1] == "output.processingtime":
                    return False
                elif args[1] == "percentiles":
                    return None
            return Mock()

        config.opts.side_effect = config_opts_side_effect

        comparison_publisher = publisher.ComparisonPublisher(config)

        # Mock for regular test run
        regular_stats = Mock()
        regular_stats.metrics.return_value = {
            "throughput": {
                "min": 100,
                "max": 200,
                "mean": 150,
                "median": 160,
                "unit": "ops/s"
            }
        }

        # Mock for aggregated test run
        aggregated_stats = Mock()
        aggregated_stats.metrics.return_value = {
            "throughput": {
                "overall_min": 95,
                "overall_max": 205,
                "min": 100,
                "max": 200,
                "mean": 150,
                "median": 160,
                "unit": "ops/s"
            }
        }

        # Test with regular stats
        result_regular = comparison_publisher._publish_throughput(regular_stats, regular_stats, "test_task")
        self.assertEqual(len(result_regular), 4)
        self.assertEqual(result_regular[0][2], 100)  # baseline min
        self.assertEqual(result_regular[3][3], 200)  # contender max

        # Test with aggregated stats
        result_aggregated = comparison_publisher._publish_throughput(aggregated_stats, aggregated_stats, "test_task")
        self.assertEqual(len(result_aggregated), 4)
        self.assertEqual(result_aggregated[0][2], 95)  # baseline overall_min
        self.assertEqual(result_aggregated[3][3], 205)  # contender overall_max


class SolrResultRowsTests(TestCase):
    """The rows that describe the Solr node and its index, in the summary and in the comparison of two runs."""

    OPENSEARCH_ROWS = ("shard", "ML processing", "Transform", "Heap used for", "merge time", "refresh time")

    def _stats(self, **values):
        from solrorbit import metrics
        return metrics.GlobalStats(values)

    def _summary_publisher(self, stats, show="available"):
        def opts(section, key, mandatory=True, default_value=None):
            return {("reporting", "values"): show, ("reporting", "output.path"): None, ("reporting", "format"): "markdown",
                    ("node", "benchmark.cwd"): "."}.get((section, key), default_value)
        config = Mock()
        config.opts.side_effect = opts
        return publisher.SummaryResultsPublisher(stats, config)

    def _comparison_publisher(self):
        def opts(section, key, mandatory=True, default_value=None):
            return {("reporting", "output.processingtime"): False}.get((section, key), default_value)
        config = Mock()
        config.opts.side_effect = opts
        return publisher.ComparisonPublisher(config)

    def test_summary_rows_of_a_run_with_telemetry(self):
        p = self._summary_publisher(self._stats(
            heap_used_median=2 * 1024 ** 2, heap_used_max=3 * 1024 ** 2, young_gc_time=1500, young_gc_count=3, old_gc_time=0,
            old_gc_count=0, num_docs=1000, num_deleted_docs=2, store_size=1024 ** 3,
            translog_size=1024 ** 2, segment_count=5))
        stats = p.results

        rows = {r[0]: (r[2], r[3]) for r in (p._publish_heap(stats) + p._publish_gc_metrics(stats)
                                              + p._publish_disk_usage(stats) + p._publish_segment_counts(stats))}

        self.assertEqual((2, "MB"), rows["Median heap used"])
        self.assertEqual((3, "MB"), rows["Max heap used"])
        self.assertEqual((1.5, "s"), rows["Total Young Gen GC time"])
        self.assertEqual((1000, "docs"), rows["Number of documents"])
        self.assertEqual((2, "docs"), rows["Deleted documents"])
        self.assertEqual((1.0, "GB"), rows["Store size"])
        self.assertEqual((5, ""), rows["Segment count"])

    def test_summary_without_telemetry_has_no_row_and_never_a_row_of_opensearch_statistics(self):
        # a run without telemetry has no values; the rows of OpenSearch's statistics are not in the table at all
        p = self._summary_publisher(self._stats(), show="available")
        rows = (p._publish_heap(p.results) + p._publish_gc_metrics(p.results)
                + p._publish_disk_usage(p.results) + p._publish_segment_counts(p.results))
        self.assertEqual([], rows)

        p_all = self._summary_publisher(self._stats(), show="all")
        names = [r[0] for r in (p_all._publish_heap(p_all.results)
                                + p_all._publish_gc_metrics(p_all.results) + p_all._publish_disk_usage(p_all.results)
                                + p_all._publish_segment_counts(p_all.results))]
        self.assertTrue(names)
        for opensearch_row in self.OPENSEARCH_ROWS:
            self.assertFalse([n for n in names if opensearch_row.lower() in n.lower()], opensearch_row)

    def test_comparison_rows(self):
        p = self._comparison_publisher()
        baseline = self._stats(store_size=1024 ** 3, heap_used_max=100 * 1024 ** 2, num_docs=1000)
        contender = self._stats(store_size=2 * 1024 ** 3, heap_used_max=50 * 1024 ** 2, num_docs=1000)

        rows = {r[0]: r for r in (p._publish_heap(baseline, contender)
                                  + p._publish_disk_usage(baseline, contender))}

        self.assertEqual({"Max heap used", "Number of documents", "Store size"}, set(rows))
        # a bigger index is worse, a smaller heap is better: the diff is marked by direction
        self.assertIn("Store size", rows)
        self.assertEqual(1.0, rows["Store size"][2])
        self.assertEqual(2.0, rows["Store size"][3])

    def test_the_whole_comparison_table_is_built(self):
        p = self._comparison_publisher()
        stats = self._stats(store_size=1024 ** 3, segment_count=3, num_docs=10, heap_used_max=1024 ** 2, young_gc_count=1)
        contender = self._stats(store_size=2 * 1024 ** 3, segment_count=5, num_docs=10, heap_used_max=1024 ** 2, young_gc_count=2)
        stats.tasks = contender.tasks = lambda: []

        table = p._metrics_table(stats, contender, plain=True)

        self.assertIn("Segment count", [row[0] for row in table])
        self.assertIn("Store size", [row[0] for row in table])

    def test_the_whole_summary_table_is_built(self):
        stats = self._stats(store_size=1024 ** 3, segment_count=3, num_docs=10, heap_used_max=1024 ** 2, young_gc_count=1)
        p = self._summary_publisher(stats)
        self.assertEqual([], p.results.op_metrics)
        names = []
        with patch.object(publisher.SummaryResultsPublisher, "write_results",
                          side_effect=lambda metrics_table: names.extend(row[0] for row in metrics_table)):
            p.publish()

        self.assertIn("Segment count", names)
        self.assertIn("Store size", names)


class WarningsTests(TestCase):
    """The summary is published by an actor process, which prints only what is forced when the output is redirected."""

    @patch("solrorbit.publisher.console.warn")
    def test_warnings_of_failed_requests_are_printed_without_a_terminal(self, warn):
        config = Mock()
        config.opts.side_effect = lambda section, key, mandatory=True, default_value=None: {
            ("reporting", "values"): "available", ("reporting", "output.path"): None, ("reporting", "format"): "markdown",
            ("node", "benchmark.cwd"): "."}.get((section, key), default_value)
        stats = Mock()
        stats.op_metrics = [{"task": "search", "operation": "search", "error_rate": 1.0,
                             "throughput": {"median": None}, "latency": {}, "service_time": {}, "processing_time": {}}]
        stats.correctness_metrics, stats.profile_metrics = [], []
        summary = publisher.SummaryResultsPublisher(stats, config)
        with patch.object(summary, "write_results"), patch.multiple(
                summary, **{name: Mock(return_value=[]) for name in dir(summary)
                            if name.startswith("_publish_") and name != "_publish_best_client_settings"}):
            summary.publish()

        self.assertTrue(warn.call_args_list)
        for call in warn.call_args_list:
            self.assertTrue(call.kwargs["force"])
