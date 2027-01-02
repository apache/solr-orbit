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

"""Unit tests of the converter: renames."""

import json
import jinja2
import os
import tempfile
import unittest
from solrorbit.conversion import renames as renames_module
from solrorbit.conversion import state as state_module
from solrorbit.conversion import workload_converter
from unittest import mock
from solrorbit.conversion import workload_converter as convert_module
from solrorbit.conversion.operations import (
    convert_operation,
)
from solrorbit.conversion.workload_converter import (
    convert_opensearch_workload,
)
# the fixtures of this module, which pytest and unittest find by name
from .support import setUpModule, tearDownModule  # noqa: F401
from .support import temp_dir


class TestIndexNameParameter(unittest.TestCase):
    def _convert(self, files):
        with tempfile.TemporaryDirectory() as src, tempfile.TemporaryDirectory() as dst:
            with open(os.path.join(src, "workload.json"), "w") as f:
                json.dump({"indices": [], "operations": [], "test_procedures": []}, f)
            for name, text in files.items():
                with open(os.path.join(src, name), "w") as f:
                    f.write(text)
            result = convert_opensearch_workload(src, dst)
            out = {}
            for name in files:
                with open(os.path.join(dst, name)) as f:
                    out[name] = f.read()
            with open(os.path.join(dst, "CONVERTED.md")) as f:
                out["CONVERTED.md"] = f.read()
            return out, result

    def test_the_parameter_is_renamed_in_json_and_markdown(self):
        out, _ = self._convert({"setup.json": '{% with index_name="big5" %}{"collection": "{{ index_name | default(\'big5\') }}"}{% endwith %}',
                                "README.md": "* `index_name` (default: big5)"})
        self.assertEqual('{% with collection_name="big5" %}{"collection": "{{ collection_name | default(\'big5\') }}"}{% endwith %}', out["setup.json"])
        self.assertEqual("* `collection_name` (default: big5)", out["README.md"])
        self.assertIn("renamed collection_name", out["CONVERTED.md"])

    def test_a_longer_name_that_contains_it_is_left_alone(self):
        out, _ = self._convert({"setup.json": '{"a": "{{ my_index_name }}", "b": "{{ index_name_prefix }}", "c": "{{ index_name }}"}'})
        self.assertEqual('{"a": "{{ my_index_name }}", "b": "{{ index_name_prefix }}", "c": "{{ collection_name }}"}', out["setup.json"])

    def test_a_python_file_that_mentions_it_is_reported_and_not_rewritten(self):
        out, _ = self._convert({"workload.py": "def f(params):\n    return params['index_name']\n"})
        self.assertTrue(out["workload.py"].endswith("\ndef f(params):\n    return params['index_name']\n"))
        self.assertIn("params['index_name']", out["workload.py"])
        self.assertIn("workload.py mentions index_name", out["CONVERTED.md"])


class TestTheIndexBodyThatIsATemplate(unittest.TestCase):
    """An index whose body file is named by a template still gets the path of its config set: without it nothing uploads the config set."""

    def _convert(self, body):
        src, dst = temp_dir(), temp_dir()
        with open(os.path.join(src, "index.json"), "w") as f:
            json.dump({"mappings": {"properties": {"a": {"type": "keyword"}}}}, f)
        os.makedirs(os.path.join(src, "test_procedures"))
        with open(os.path.join(src, "test_procedures", "default.json"), "w") as f:
            f.write('{"name": "p", "default": true, "schedule": []}')
        with open(os.path.join(src, "workload.json"), "w") as f:      # benchmark.collect, as in big5, makes the conversion work on the text
            f.write('{"version": 2, "indices": [{"name": "c", "body": "%s"}], "operations": [],'
                    ' "test_procedures": [{{ benchmark.collect(parts="test_procedures/*.json") }}]}' % body)
        convert_opensearch_workload(src, dst)
        with open(os.path.join(dst, "workload.json")) as f:
            return f.read()

    def test_a_plain_file_name_becomes_the_config_set_path(self):
        self.assertIn('"configset-path": "configsets/c"', self._convert("index.json"))

    def test_a_template_that_names_the_file_becomes_the_config_set_path_too(self):
        text = self._convert("{{ index_body | default('index.json') }}")
        self.assertIn('"configset-path": "configsets/c"', text)
        self.assertNotIn("index_body", text)


class TestWorkloadDrivenByParameters(unittest.TestCase):
    """A workload that names its index, the body of it and the branch of its query by parameters is converted with the parameters of a run."""

    WORKLOAD = (
        '{% import "benchmark.helpers" as benchmark with context %}\n'
        '{"version": 2, "indices": [{"name": "{{ index_name }}", "body": "{{ index_body }}"}],\n'
        ' "corpora": [{"name": "c", "documents": [{"source-file": "d.json.bz2", "document-count": 1, "uncompressed-bytes": 1}]}],\n'
        ' "operations": [{{ benchmark.collect(parts="operations/*.json") }}],\n'
        ' "test_procedures": [{"name": "p", "schedule": [{"operation": "index-append"}, {"operation": "semantic-search"}]}]}\n')
    OPERATIONS = (
        '{"name": "index-append", "operation-type": "bulk", "indices": ["{{ index_name }}"], "corpora": "c"},\n'
        '{"name": "pipeline", "operation-type": "put-pipeline", "id": "{{ pipeline | default(\'nlp\') }}",\n'
        ' "body": {"processors": [{"text_embedding": {"model_id": "", "field_map": {"text": "passage_embedding"}}}]}},\n'
        '{"name": "register", "operation-type": "register-ml-model", "model-name": "m"},\n'
        '{"name": "semantic-search", "operation-type": "search", "index": "{{ index_name }}", "body": {"query": {\n'
        ' {%- if nested is defined and nested == true %}"match_all": {}\n'
        ' {% else %}"neural": {"passage_embedding": {\n'
        '  {%- if k is defined and k %}"k": {{ k }},\n'
        '  {%- elif min_score is defined and min_score %}"min_score": {{ min_score }},\n'
        '  {%- endif %}\n'
        '  "query_text": "tests", "model_id": ""}}\n'
        ' {% endif %}}}}\n')
    INDEX = ('{"settings": {"default_pipeline": "{{ pipeline | default(\'nlp\') }}"}, "mappings": {"properties": {'
             '"text": {"type": "text"}, "passage_embedding": {"type": "knn_vector", "dimension": {{ dimensions | default(8) }}, '
             '"method": {"name": "hnsw", "space_type": "l2", "engine": "lucene"}}}}}')
    PARAMS = {"index_name": "docs", "index_body": "indices/docs.json", "k": 50}

    def _convert(self, params):
        src, dst = temp_dir(), os.path.join(temp_dir(), "out")
        os.makedirs(os.path.join(src, "operations"))
        os.makedirs(os.path.join(src, "indices"))
        for name, text in (("workload.json", self.WORKLOAD), ("operations/default.json", self.OPERATIONS), ("indices/docs.json", self.INDEX)):
            with open(os.path.join(src, name), "w", encoding="utf-8") as f:
                f.write(text)
        result = convert_opensearch_workload(src, dst, params)
        return dst, result

    def _text(self, dst, name):
        with open(os.path.join(dst, name), encoding="utf-8") as f:
            return f.read()

    def test_the_parameters_name_the_index_and_the_configset_follows(self):
        dst, _ = self._convert(self.PARAMS)
        self.assertTrue(os.path.isfile(os.path.join(dst, "configsets", "docs", "schema.xml")))
        workload = self._text(dst, "workload.json")
        self.assertIn('"configset-path": "configsets/docs"', workload)
        self.assertNotIn("index_body", workload)

    def test_the_branch_of_the_query_the_parameters_take_is_the_one_translated(self):
        dst, result = self._convert(self.PARAMS)
        operations = self._text(dst, "operations/default.json")
        self.assertIn("{!knn_text_to_vector model=text-to-vector f=passage_embedding topK={{ k }}}tests", operations)
        self.assertNotIn("min_score", operations)
        self.assertTrue(any("decided by the parameters" in issue for issue in result["issues"]))

    def test_the_embedding_chain_follows(self):
        dst, _ = self._convert(self.PARAMS)
        self.assertIn("knn_text_to_vector", self._text(dst, "configsets/docs/solrconfig.xml"))

    def test_the_one_collection_of_a_list_is_named_as_a_string(self):
        dst, _ = self._convert(self.PARAMS)
        operations = self._text(dst, "operations/default.json")
        self.assertNotIn('"collection": [', operations)
        self.assertIn('"collection": "{{ collection_name }}"', operations)

    def test_a_parameter_nothing_reads_is_left_out_of_the_parameter_files(self):
        src_params = dict(self.PARAMS, default_ingest_pipeline="nlp", index_knn=True)
        src, dst = temp_dir(), os.path.join(temp_dir(), "out")
        os.makedirs(os.path.join(src, "operations"))
        os.makedirs(os.path.join(src, "indices"))
        os.makedirs(os.path.join(src, "params"))
        for name, text in (("workload.json", self.WORKLOAD), ("operations/default.json", self.OPERATIONS), ("indices/docs.json", self.INDEX),
                           ("params/run.json", json.dumps(src_params))):
            with open(os.path.join(src, name), "w", encoding="utf-8") as f:
                f.write(text)
        result = convert_opensearch_workload(src, dst, self.PARAMS)
        with open(os.path.join(dst, "params", "run.json"), encoding="utf-8") as f:
            kept = json.load(f)
        self.assertEqual({"collection_name", "k"}, set(kept))
        self.assertTrue(any("index_knn" in issue and "left out" in issue for issue in result["issues"]))

    def test_without_parameters_nothing_is_decided_for_the_workload(self):
        # the search of this file is in OpenSearch DSL and its Jinja2 conditions are undecided: the conversion stops and names the remedy
        with self.assertRaises(ValueError) as caught:
            self._convert(None)
        self.assertIn("--workload-params", str(caught.exception))


class TestInertKeys(unittest.TestCase):
    def _drop(self, text):
        out = temp_dir()
        with open(os.path.join(out, "w.json"), "w", encoding="utf-8") as f:
            f.write(text)
        renames_module.drop_inert_keys(out)
        with open(os.path.join(out, "w.json"), encoding="utf-8") as f:
            return f.read()

    def test_a_comment_key_is_removed_wherever_it_stands(self):
        first = self._drop('{"#COMMENT": "note", "a": 1, "b": 2}')
        last = self._drop('{"a": 1, "b": 2, "#COMMENT": "note"}')
        self.assertEqual({"a": 1, "b": 2}, json.loads(first))
        self.assertEqual({"a": 1, "b": 2}, json.loads(last))

    def test_the_top_level_data_url_is_removed(self):
        self.assertEqual({"version": 2, "corpora": []},
                         json.loads(self._drop('{"version": 2, "data-url": "https://example.org/c", "corpora": []}')))

    def test_text_without_one_is_untouched(self):
        text = '{"a": "#COMMENT is not a key here", "b": 2}'
        self.assertEqual(text, self._drop(text))


class TestDescriptions(unittest.TestCase):
    def test_a_description_says_solr_and_nothing_else_changes(self):
        out = temp_dir()
        text = ('{"description": "queries OpenSearch while indexing, \\"OpenSearch\\" twice", '
                '"name": "OpenSearch stays", "other": "OpenSearchy"}')
        with open(os.path.join(out, "w.json"), "w", encoding="utf-8") as f:
            f.write(text)
        renames_module.name_solr_in_descriptions(out)
        with open(os.path.join(out, "w.json"), encoding="utf-8") as f:
            read = json.load(f)
        self.assertEqual('queries Solr while indexing, "Solr" twice', read["description"])
        self.assertEqual("OpenSearch stays", read["name"])
        self.assertEqual("OpenSearchy", read["other"])

    def test_a_description_keeps_opensearch_before_a_feature_solr_does_not_have(self):
        out = temp_dir()
        text = ('{"description": "TPC-H run as PPL queries against the OpenSearch analytics engine"}')
        with open(os.path.join(out, "w.json"), "w", encoding="utf-8") as f:
            f.write(text)
        with open(os.path.join(out, "p.json"), "w", encoding="utf-8") as f:
            f.write('{"description": "OpenSearch PPL queries on OpenSearch default settings"}')
        renames_module.name_solr_in_descriptions(out)
        with open(os.path.join(out, "w.json"), encoding="utf-8") as f:
            self.assertEqual("TPC-H run as PPL queries against the OpenSearch analytics engine", json.load(f)["description"])
        with open(os.path.join(out, "p.json"), encoding="utf-8") as f:
            self.assertEqual("OpenSearch PPL queries on Solr default settings", json.load(f)["description"])

    def test_a_description_that_solr_does_not_hold_is_replaced_for_its_workload_only(self):
        text = '{"description": "PPL queries against the OpenSearch analytics engine", "x": {"description": "kept"}}'
        previous = state_module.source_workload[0]
        try:
            for name, expected in (("tpch_sf_100", renames_module._WORKLOAD_DESCRIPTIONS["tpch_sf_100"]),
                                   ("other", "PPL queries against the OpenSearch analytics engine")):
                out = temp_dir()
                with open(os.path.join(out, "workload.json"), "w", encoding="utf-8") as f:
                    f.write(text)
                state_module.source_workload[0] = name
                renames_module.describe_workload(out)
                with open(os.path.join(out, "workload.json"), encoding="utf-8") as f:
                    read = json.load(f)
                self.assertEqual(expected, read["description"])
                self.assertEqual("kept", read["x"]["description"])
        finally:
            state_module.source_workload[0] = previous

    def test_a_converted_workload_has_no_data_url_and_says_solr(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            src, dst = os.path.join(tmpdir, "w"), os.path.join(tmpdir, "out")
            os.makedirs(os.path.join(src, "test_procedures"))
            with open(os.path.join(src, "workload.json"), "w") as f:
                json.dump({"indices": [], "challenges": [], "data-url": "https://example.org/c"}, f)
            with open(os.path.join(src, "test_procedures", "default.json"), "w") as f:
                f.write('{"name": "default", "description": "queries OpenSearch", "schedule": []}')
            convert_opensearch_workload(src, dst)
            with open(os.path.join(dst, "test_procedures", "default.json")) as f:
                self.assertIn("queries Solr", f.read())
            with open(os.path.join(dst, "workload.json")) as f:
                self.assertNotIn("data-url", f.read())


class TestMetricsOperationNames(unittest.TestCase):
    """index-stats and node-stats become collection-metrics and node-metrics, with their parameters, wherever they are named."""

    PROCEDURES = """[
  {
    "name": "default",
    "schedule": [
      {
        "operation": "index-stats",
        "iterations": {{ index_stats_iterations or iterations | default(1000) | tojson }},
        "clients": {{ index_stats_search_clients or search_clients | default(1) }}
      },
      {
        "operation": "node-stats",
        "iterations": {{ node_stats_iterations or iterations | default(1000) | tojson }}
      },
      {
        "name": "named",
        "operation": {"operation-type": "index-stats", "index": "geonames"}
      }
    ]
  }
]"""

    def _convert(self):
        with tempfile.TemporaryDirectory() as tmpdir, tempfile.TemporaryDirectory() as dst:
            src = os.path.join(tmpdir, "w")
            os.makedirs(os.path.join(src, "test_procedures"))
            with open(os.path.join(src, "workload.json"), "w") as f:
                json.dump({"indices": [], "challenges": []}, f)
            with open(os.path.join(src, "test_procedures", "default.json"), "w") as f:
                f.write(self.PROCEDURES)
            convert_opensearch_workload(src, dst)
            with open(os.path.join(dst, "test_procedures", "default.json")) as f:
                return f.read()

    def test_the_bare_names_and_the_operation_types_are_renamed(self):
        out = self._convert()
        self.assertIn('"operation": "collection-metrics"', out)
        self.assertIn('"operation": "node-metrics"', out)
        self.assertIn('"operation-type": "collection-metrics"', out)
        self.assertNotIn("index-stats", out)
        self.assertNotIn("node-stats", out)

    def test_the_parameters_are_renamed_with_them(self):
        out = self._convert()
        self.assertIn("collection_metrics_iterations", out)
        self.assertIn("collection_metrics_search_clients", out)
        self.assertIn("node_metrics_iterations", out)
        self.assertNotIn("index_stats", out)
        self.assertNotIn("node_stats", out)

    def test_a_merge_wait_is_still_a_wait_for_merges(self):
        op = {"name": "wait-until-merges-finish", "operation-type": "index-stats", "index": "_all",
              "condition": {"path": "_all.total.merges.current", "expected-value": 0}}
        convert_operation(op, [], [], "", "")
        self.assertEqual("wait-for-merges", op["operation-type"])


class TestIndexPatternTarget(unittest.TestCase):
    """Solr has no wildcard collection name (`/solr/logs-*/query` is a 404), so a pattern is spelt out."""

    COLLECTIONS = ["logs-1", "logs-2", "reindexed-logs"]

    def _convert(self, operations):
        """Returns (the converted operations by name, the conversion result)."""
        src, dst = temp_dir(), temp_dir()
        with open(os.path.join(src, "workload.json"), "w") as f:
            json.dump({
                "indices": [{"name": name} for name in self.COLLECTIONS],
                "operations": operations,
                "test_procedures": [{"name": "default", "schedule": [{"operation": op["name"]} for op in operations]}],
            }, f)
        result = convert_opensearch_workload(src, dst)
        with open(os.path.join(dst, "workload.json")) as f:
            return {op["name"]: op for op in json.load(f)["operations"]}, result

    @staticmethod
    def _search(name, index):
        return {"name": name, "operation-type": "search", "index": index, "body": {"query": {"match_all": {}}}}

    def test_a_pattern_becomes_the_declared_collections_it_matches_in_declaration_order(self):
        ops, _ = self._convert([self._search("q", "logs-*")])
        self.assertEqual("logs-1,logs-2", ops["q"]["collection"])

    def test_a_pattern_matching_one_collection_names_that_collection(self):
        ops, _ = self._convert([self._search("q", "re*")])
        self.assertEqual("reindexed-logs", ops["q"]["collection"])

    def test_a_literal_name_and_a_target_without_a_pattern_are_unchanged(self):
        ops, _ = self._convert([self._search("a", "logs-1"), self._search("b", "logs-1,logs-2")])
        self.assertEqual("logs-1", ops["a"]["collection"])
        self.assertEqual("logs-1,logs-2", ops["b"]["collection"])

    def test_a_scroll_over_a_pattern_is_spelt_out_too(self):
        op = self._search("s", "logs-*")
        op.update({"pages": 2, "results-per-page": 10})
        ops, _ = self._convert([op])
        self.assertEqual("logs-1,logs-2", ops["s"]["collection"])

    def test_a_pattern_that_matches_no_declared_collection_leaves_the_operation_out_and_says_why(self):
        ops, result = self._convert([self._search("q", "nothing-*"), self._search("kept", "logs-1")])
        self.assertNotIn("q", ops)
        self.assertIn("kept", ops)
        self.assertIn("q", result["skipped"])
        self.assertIn("nothing-*", state_module.excluded_operations["q"])

    def test_an_operation_that_writes_gets_the_first_match_and_the_rest_are_named(self):
        ops, result = self._convert([{"name": "merge", "operation-type": "force-merge", "index": "logs-*"}])
        self.assertEqual("logs-1", ops["merge"]["collection"])
        self.assertTrue(any("merge" in issue and "logs-2" in issue for issue in result["issues"]), result["issues"])


class TestModelUploadFollowsTheCollectionName(unittest.TestCase):
    """The upload of the embedding model and the reload after it name the collection: with collection_name set they must name the same one."""

    def _parameterise(self, text):
        saved = state_module.declared_collections
        state_module.declared_collections[:] = ["quora"]
        self.addCleanup(setattr, convert_module, "declared_collections", saved)
        with tempfile.TemporaryDirectory() as out:
            with open(os.path.join(out, "p.json"), "w") as f:
                f.write(text)
            renames_module.parameterise_collection_name(out)
            with open(os.path.join(out, "p.json")) as f:
                return f.read()

    def test_the_model_store_path_and_the_reload_take_collection_name(self):
        text = ('{"path": "/solr/quora/schema/text-to-vector-model-store"}, '
                '{"path": "/solr/admin/collections?action=RELOAD&name=quora&wt=json"}')
        out = self._parameterise(text)
        self.assertIn("/solr/{{ collection_name | default('quora') }}/schema/text-to-vector-model-store", out)
        self.assertIn("action=RELOAD&name={{ collection_name | default('quora') }}&wt=json", out)

    def test_another_collection_of_the_same_prefix_is_left_alone(self):
        text = '{"path": "/solr/quora2/schema/text-to-vector-model-store"}'
        self.assertEqual(text, self._parameterise(text))


class TestIndexBodyParameterIsDropped(unittest.TestCase):
    """target_index_body names an OpenSearch index body that is not copied and that no Python file reads."""

    def _run(self, files):
        with tempfile.TemporaryDirectory() as out:
            for name, text in files.items():
                with open(os.path.join(out, name), "w") as f:
                    f.write(text)
            renames_module.drop_index_body_parameter(out)
            result = {}
            for name in files:
                with open(os.path.join(out, name)) as f:
                    result[name] = f.read()
            return result

    def test_removed_from_a_parameter_file_in_the_middle_and_at_the_end(self):
        out = self._run({"a.json": '{\n  "x": 1,\n  "target_index_body": "indices/a.json",\n  "y": 2\n}\n',
                         "b.json": '{\n  "x": 1,\n  "target_index_body": "indices/a.json"\n}\n'.replace('1,\n', '1\n,\n')})
        self.assertEqual(json.loads(out["a.json"]), {"x": 1, "y": 2})
        self.assertNotIn("target_index_body", out["b.json"])

    def test_removed_from_a_schedule_with_and_without_its_if_block(self):
        text = ('{\n  "k": 1,\n  "target_index_body": "{{ target_index_body }}",\n  {% if target_index_body is defined %}\n'
                '  "target_index_body": "{{ target_index_body }}",\n  {% endif %}\n  "field": "f"\n}\n')
        out = self._run({"s.json": text})["s.json"]
        self.assertNotIn("target_index_body", out)
        self.assertIn('"k": 1', out)
        self.assertIn('"field": "f"', out)
        self.assertNotIn("{%", out)

    def test_other_parameters_are_kept(self):
        text = '{\n  "train_index_body": "x",\n  "target_index_name": "t"\n}\n'
        self.assertEqual(self._run({"p.json": text})["p.json"], text)


class TestConditionsSurviveAConversionWithParameters(unittest.TestCase):
    def test_a_conditional_member_stays_and_the_operation_is_converted(self):
        with tempfile.TemporaryDirectory() as src, tempfile.TemporaryDirectory() as out:
            os.makedirs(os.path.join(src, "operations"))
            with open(os.path.join(src, "operations", "o.json"), "w", encoding="utf-8") as f:
                f.write('{"name": "r", "operation-type": "refresh", {% if t is defined %}"request-timeout": {{ t }},{% endif %} '
                        '"index": "i"}')
            issues = []
            with mock.patch.dict(state_module.source_variables, {"other": 1}, clear=True):
                workload_converter._process_collected_files(src, out, issues, [])
            with open(os.path.join(out, "operations", "o.json"), encoding="utf-8") as f:
                text = f.read()
        self.assertEqual([], issues)
        self.assertEqual({"name": "r", "operation-type": "commit", "collection": "i", "request-timeout": 9},
                         json.loads(jinja2.Environment().from_string(text).render(t=9)))


class TestConfigSetVariantOfASharedIndexName(unittest.TestCase):
    """A config set variant of a collection that another workload declares too is named after the workload, and still follows the collection."""

    def test_the_variant_named_after_the_workload_follows_a_renamed_collection(self):
        state_module.declared_collections[:] = ["weather-data-2016"]
        state_module.source_workload[0] = "noaa"
        try:
            out = temp_dir()
            path = os.path.join(out, "procedure.json")
            with open(path, "w") as f:
                f.write('{% with collection_name="weather-data-2016", configset_name="noaa-weather-data-2016_sorted" %}{% endwith %}')
            renames_module.parameterise_collection_name(out)
            with open(path) as f:
                text = f.read()
        finally:
            state_module.declared_collections[:] = []
        probe = text.replace("{% endwith %}", "{{ collection_name }}/{{ configset_name }}{% endwith %}")
        env = jinja2.Environment()
        self.assertEqual("weather-data-2016/noaa-weather-data-2016_sorted", env.from_string(probe).render())
        self.assertEqual("x/x_sorted", env.from_string(probe).render(collection_name="x"))
