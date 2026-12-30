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

"""Unit tests of the converter: config sets."""

import json
import os
import re
import tempfile
import unittest
from solrorbit.conversion import configset as configset_module
from solrorbit.conversion import mappings as mappings_module
from solrorbit.conversion import state as state_module
from unittest import mock
from solrorbit.conversion import workload_converter as convert_module
from solrorbit.conversion.configset import _generate_configset, _range_processors
from solrorbit.conversion.schema import generate_schema_xml, translate_opensearch_mapping
from solrorbit.conversion.workload_converter import (
    convert_opensearch_workload,
)
from solrorbit.conversion.query import (
    UntranslatableError,
    set_search_pipelines,
    set_unanalysed_fields,
    take_translation_notes,
    translate_to_solr_json_dsl,
    _convert_aggregations_to_facets,
)
# the fixtures of this module, which pytest and unittest find by name
from .support import setUpModule, tearDownModule  # noqa: F401
from .support import temp_dir


class TestEmbeddingChain(unittest.TestCase):
    """OpenSearch's text_embedding ingest pipeline, used by default by an index, is an update chain of the config set in Solr."""

    PIPELINE = {"name": "create-ingest-pipeline", "operation-type": "put-pipeline", "id": "nlp",
                "body": {"processors": [{"text_embedding": {"model_id": "", "field_map": {"text": "passage_embedding"}}}]}}

    def _pairs(self, settings, operation=None):
        from solrorbit.conversion.mappings import embedding_fields
        return embedding_fields({"operations": [operation or self.PIPELINE]}, {"settings": settings})

    def test_the_pipeline_an_index_uses_by_default_gives_its_field_map(self):
        self.assertEqual([("text", "passage_embedding")], self._pairs({"default_pipeline": "nlp"}))
        self.assertEqual([("text", "passage_embedding")], self._pairs({"index.default_pipeline": "nlp"}))

    def test_an_index_with_no_default_pipeline_or_another_one_gives_nothing(self):
        self.assertEqual([], self._pairs({}))
        self.assertEqual([], self._pairs({"default_pipeline": "other"}))

    def test_a_pipeline_with_a_processor_that_is_not_an_embedding_is_not_carried_at_all(self):
        mixed = dict(self.PIPELINE, body={"processors": self.PIPELINE["body"]["processors"] + [{"grok": {"field": "m", "patterns": ["x"]}}]})
        self.assertEqual([], self._pairs({"default_pipeline": "nlp"}, mixed))

    def test_the_config_set_has_the_chain_as_default_and_the_parser(self):
        from solrorbit.conversion.configset import _minimal_solrconfig
        config = _minimal_solrconfig(embeddings=[("text", "passage_embedding")])
        self.assertIn('<updateRequestProcessorChain name="text-to-vector" default="true">', config)
        self.assertIn('<str name="inputField">text</str>', config)
        self.assertIn('<str name="outputField">passage_embedding</str>', config)
        self.assertIn('<str name="model">text-to-vector</str>', config)
        self.assertIn('name="knn_text_to_vector"', config)
        self.assertEqual(1, config.count('default="true"'))

    def test_a_workload_that_also_flattens_objects_has_one_default_chain_with_both(self):
        from solrorbit.conversion.configset import _minimal_solrconfig
        config = _minimal_solrconfig(flatten_documents=True, embeddings=[("text", "passage_embedding")])
        self.assertEqual(1, config.count('default="true"'))
        self.assertLess(config.index("FieldNameMutatingUpdateProcessorFactory"), config.index("TextToVectorUpdateProcessorFactory"))

    def test_without_an_embedding_the_config_set_is_what_it_was(self):
        from solrorbit.conversion.configset import _minimal_solrconfig
        self.assertNotIn("TextToVector", _minimal_solrconfig())
        self.assertNotIn("knn_text_to_vector", _minimal_solrconfig(flatten_documents=True))


class TestEmbeddingModelUpload(unittest.TestCase):
    """The model OpenSearch registers by a task is a model-store entry of the collection in Solr, and the collection is reloaded to see it."""

    OPERATIONS = '[\n  {\n    "name": "index-append",\n    "operation-type": "bulk-index",\n    "bulk-size": 100\n  }\n]\n'
    PROCEDURE = ('{\n  "name": "default",\n  "schedule": [\n'
                 '    {"operation": "delete-collection"},\n'
                 '    {\n      "operation": "index-append",\n      "clients": 1\n    }\n  ]\n}\n')

    def _output(self):
        out = temp_dir()
        os.makedirs(os.path.join(out, "operations"))
        os.makedirs(os.path.join(out, "test_procedures"))
        with open(os.path.join(out, "operations", "default.json"), "w", encoding="utf-8") as f:
            f.write(self.OPERATIONS)
        with open(os.path.join(out, "test_procedures", "default.json"), "w", encoding="utf-8") as f:
            f.write(self.PROCEDURE)
        return out

    def _run(self, registered):
        from solrorbit.conversion import workload_converter as wc
        out, issues = self._output(), []
        with mock.patch.object(convert_module, "registers_embedding_model", [True] if registered else []), \
                mock.patch.dict(state_module.conversion_setup, {"collection": "treccovid"}):
            wc._add_model_upload(out, issues)
        with open(os.path.join(out, "test_procedures", "default.json"), encoding="utf-8") as f:
            return f.read(), issues

    def test_the_upload_and_the_reload_come_before_the_first_indexing_task(self):
        text, issues = self._run(True)
        self.assertLess(text.index("delete-collection"), text.index("upload-text-to-vector-model"))
        self.assertLess(text.index("upload-text-to-vector-model"), text.index("reload-collection-with-the-model"))
        self.assertLess(text.index("reload-collection-with-the-model"), text.index('"operation": "index-append"'))
        self.assertIn("/solr/treccovid/schema/text-to-vector-model-store", text)
        self.assertIn("action=RELOAD&name=treccovid", text)
        self.assertIn("embedding_base_url", issues[0])
        self.assertIsInstance(json.loads(re.sub(r"\{\{[^}]*\}\}", "x", text)), dict)

    def test_an_indexing_task_in_a_file_the_procedures_share_gets_the_upload_before_it(self):
        from solrorbit.conversion import workload_converter as wc
        out = self._output()
        os.makedirs(os.path.join(out, "common_operations"))
        shared = os.path.join(out, "common_operations", "index_append.json")
        with open(shared, "w", encoding="utf-8") as f:
            f.write('{\n    "operation": "index-append",\n    "clients": 1\n  }')
        with mock.patch.object(convert_module, "registers_embedding_model", [True]), mock.patch.dict(state_module.conversion_setup, {"collection": "treccovid"}):
            wc._add_model_upload(out, [])
        with open(shared, encoding="utf-8") as f:
            text = f.read()
        self.assertLess(text.index("upload-text-to-vector-model"), text.index('"operation": "index-append"'))

    def test_a_workload_that_registered_no_model_is_left_alone(self):
        text, issues = self._run(False)
        self.assertEqual(self.PROCEDURE, text)
        self.assertEqual([], issues)


class TestEmbeddingChainAmongSeveralPipelines(unittest.TestCase):
    """neural_search keeps a dense, a sparse and a multimodal pipeline under one id: the chain is the one the translation carries."""

    def test_the_first_pipeline_that_is_all_embeddings_is_the_one_carried(self):
        from solrorbit.conversion.mappings import embedding_fields
        other = {"operation-type": "put-pipeline", "id": "nlp",
                 "body": {"processors": [{"sparse_encoding": {"model_id": "", "field_map": {"text": "passage_embedding"}}}]}}
        dense = {"operation-type": "put-pipeline", "id": "nlp",
                 "body": {"processors": [{"text_embedding": {"model_id": "", "field_map": {"text": "passage_embedding"}}}]}}
        self.assertEqual([("text", "passage_embedding")],
                         embedding_fields({"operations": [other, dense]}, {"settings": {"default_pipeline": "nlp"}}))
        self.assertEqual([], embedding_fields({"operations": [other]}, {"settings": {"default_pipeline": "nlp"}}))


class TestUnmappedDocumentFields(unittest.TestCase):
    """treccovid_semantic_search: the documents carry title and a metadata object the index body does not map."""

    def _convert(self, workload):
        src, dst = temp_dir(), os.path.join(temp_dir(), "out")
        root = os.path.join(src, workload)
        os.makedirs(root)
        with open(os.path.join(root, "workload.json"), "w") as f:
            json.dump({"version": 2, "indices": [{"name": "treccovid", "body": "index.json"}], "operations": [], "test_procedures": []}, f)
        with open(os.path.join(root, "index.json"), "w") as f:
            json.dump({"mappings": {"properties": {"id": {"type": "text"}, "text": {"type": "text"}}}}, f)
        convert_opensearch_workload(root, dst)
        with open(os.path.join(dst, "configsets", "treccovid", "schema.xml")) as f:
            return f.read()

    def test_the_schema_names_the_fields_the_documents_carry(self):
        schema = self._convert("treccovid_semantic_search")
        for name in ("title", "metadata_url", "metadata_pubmed_id"):
            self.assertIn(f'<field name="{name}" type="text_general"', schema)
        self.assertIn('<field name="_id" type="string"', schema)

    def test_another_workload_gets_no_such_field(self):
        schema = self._convert("another")
        self.assertNotIn('name="title"', schema)
        self.assertNotIn("metadata_url", schema)


class TestWorkloadsThatDeclareTheSameIndexName(unittest.TestCase):
    """noaa and noaa_semantic_search both declare `weather-data-2016`, with different mappings. Solr serves a collection from the config it
    loaded under the name of its config set, so a second workload that names its config set the same cannot follow the first on one node:
    its collection comes up without the request handlers of its own config set (SOLR-18632)."""

    def _convert(self, workload, index, share_parts=False):
        src, dst = temp_dir(), os.path.join(temp_dir(), workload)
        root = os.path.join(src, workload)
        os.makedirs(root)
        with open(os.path.join(root, "workload.json"), "w") as f:
            json.dump({"version": 2, "indices": [{"name": index, "body": "index.json"}],
                       "operations": [{"name": "match-all", "operation-type": "search", "body": {"query": {"match_all": {}}}}],
                       "test_procedures": [{"name": "p", "default": True, "schedule": [
                           {"operation": {"operation-type": "delete-index"}},
                           {"operation": {"operation-type": "create-index"}},
                           {"operation": "match-all", "clients": 1, "iterations": 1}]}]}, f)
        with open(os.path.join(root, "index.json"), "w") as f:
            json.dump({"mappings": {"properties": {"id": {"type": "text"}}}}, f)
        convert_opensearch_workload(root, dst, share_parts=share_parts)
        return dst

    @staticmethod
    def _text(folder, name):
        with open(os.path.join(folder, name)) as f:
            return f.read()

    def test_each_workload_has_a_config_set_named_after_itself(self):
        for workload in ("noaa", "noaa_semantic_search"):
            folder = self._convert(workload, "weather-data-2016")
            self.assertEqual([f"{workload}-weather-data-2016"], os.listdir(os.path.join(folder, "configsets")))

    def test_the_collection_keeps_the_name_the_index_has_upstream(self):
        folder = self._convert("noaa", "weather-data-2016")
        self.assertIn("default('weather-data-2016')", self._text(folder, "workload.json"))

    def test_the_setup_steps_and_the_entry_of_the_collection_name_the_config_set_of_the_folder(self):
        text = self._text(self._convert("noaa_semantic_search", "weather-data-2016"), "workload.json")
        name = "noaa_semantic_search-weather-data-2016"
        self.assertEqual(3, text.count(f'"configset": "{name}"'))  # delete, create, the entry of the collection
        self.assertEqual(2, text.count(f'"configset-path": "configsets/{name}"'))

    def test_an_index_name_that_no_other_workload_declares_keeps_the_collections_name(self):
        folder = self._convert("treccovid_semantic_search", "treccovid")
        self.assertEqual(["treccovid"], os.listdir(os.path.join(folder, "configsets")))
        text = self._text(folder, "workload.json")
        self.assertNotIn('"configset":', text)
        self.assertIn('"configset-path": "configsets/treccovid"', text)


class TestMultiValuedFieldsOfAWorkload(unittest.TestCase):
    """big5's `tags` is an array in every document: its schema field must take one."""

    def _schema(self, collection):
        from solrorbit.conversion.configset import _generate_configset
        with tempfile.TemporaryDirectory() as out:
            _generate_configset(collection, {"tags": {"type": "keyword"}, "other": {"type": "keyword"}}, out)
            with open(os.path.join(out, "configsets", collection, "schema.xml")) as f:
                return f.read()

    def test_tags_of_big5_is_multivalued(self):
        schema = self._schema("big5")
        self.assertRegex(schema, r'<field name="tags" [^>]*multiValued="true"')
        self.assertNotRegex(schema, r'<field name="other" [^>]*multiValued')

    def test_tags_of_so_is_multivalued(self):
        schema = self._schema("so")
        self.assertRegex(schema, r'<field name="tags" [^>]*multiValued="true"')
        self.assertNotRegex(schema, r'<field name="other" [^>]*multiValued')

    def test_another_collection_is_left_alone(self):
        self.assertNotIn("multiValued", self._schema("geonames").split("<uniqueKey>")[0].split("Workload fields")[1])


class TestFieldTypes(unittest.TestCase):
    def test_the_type_of_each_field_is_known_per_collection_after_the_config_sets_are_written(self):
        with tempfile.TemporaryDirectory() as src, tempfile.TemporaryDirectory() as dst:
            with open(os.path.join(src, "a.json"), "w") as f:
                json.dump({"mappings": {"properties": {"n": {"type": "long"}}}}, f)
            with open(os.path.join(src, "b.json"), "w") as f:
                json.dump({"mappings": {"properties": {"n": {"type": "integer"}}}}, f)
            with open(os.path.join(src, "workload.json"), "w") as f:
                json.dump({"indices": [{"name": "a", "body": "a.json"}, {"name": "b", "body": "b.json"}], "operations": [],
                           "challenges": []}, f)
            convert_opensearch_workload(src, dst)
        self.assertEqual("plong", state_module.solr_field_types[("a", "n")])
        self.assertEqual("pint", state_module.solr_field_types[("b", "n")])


class TestSchemaName(unittest.TestCase):
    def test_a_generated_config_set_names_its_schema_after_the_collection(self):
        with tempfile.TemporaryDirectory() as out:
            path = _generate_configset("geonames", {"name": {"type": "keyword"}}, out)
            with open(os.path.join(path, "schema.xml"), encoding="utf-8") as f:
                self.assertIn('<schema name="geonames" version="1.6">', f.read())


class TestGeoPointFields(unittest.TestCase):
    """A bulk operation names the geo_point fields: the corpus writes a point `[lon, lat]`, which Solr refuses in `location_rpt`."""

    def _bulk_op(self, properties):
        src, dst = temp_dir(), temp_dir()
        with open(os.path.join(src, "logs.json"), "w") as f:
            json.dump({"mappings": {"properties": properties}}, f)
        with open(os.path.join(src, "workload.json"), "w") as f:
            json.dump({
                "indices": [{"name": "logs", "body": "logs.json"}],
                "operations": [{"name": "index-append", "operation-type": "bulk", "bulk-size": 5000}],
                "test_procedures": [{"name": "default", "schedule": [{"operation": "index-append"}]}],
            }, f)
        convert_opensearch_workload(src, dst)
        with open(os.path.join(dst, "workload.json")) as f:
            return {op["name"]: op for op in json.load(f)["operations"]}["index-append"]

    def test_a_top_level_geo_point_is_named(self):
        op = self._bulk_op({"location": {"type": "geo_point"}, "host": {"type": "keyword"}})
        self.assertEqual(["location"], op["geo-point-fields"])

    def test_a_geo_point_inside_an_object_is_named_by_its_own_name(self):
        op = self._bulk_op({"geoip": {"properties": {"country_name": {"type": "keyword"}, "location": {"type": "geo_point"}}}})
        self.assertEqual(["location"], op["geo-point-fields"])

    def test_a_mapping_without_a_geo_point_adds_nothing(self):
        self.assertNotIn("geo-point-fields", self._bulk_op({"host": {"type": "keyword"}}))


class TestRangeFields(unittest.TestCase):
    """A `double_range` field is Solr's DoubleRangeField. OpenSearch's range query on it asks for the stored range to INTERSECT the query's."""

    MAPPING = {"TRANGE": {"type": "double_range"}, "TMAX": {"type": "float"}, "station": {"properties": {"id": {"type": "keyword"}}}}
    OPERATIONS = [{"name": "narrow", "operation-type": "search", "index": "w",
                   "body": {"query": {"range": {"TRANGE": {"gte": -20, "lte": -10}}}}},
                  {"name": "open", "operation-type": "search", "index": "w",
                   "body": {"query": {"range": {"TRANGE": {"gt": 0}}}}},
                  {"name": "plain", "operation-type": "search", "index": "w",
                   "body": {"query": {"range": {"TMAX": {"gte": 0, "lt": 30}}}}}]

    def _convert(self):
        src, dst = temp_dir(), temp_dir()
        with open(os.path.join(src, "w.json"), "w") as f:
            json.dump({"mappings": {"properties": self.MAPPING}}, f)
        with open(os.path.join(src, "workload.json"), "w") as f:
            json.dump({"indices": [{"name": "w", "body": "w.json"}], "operations": self.OPERATIONS,
                       "test_procedures": [{"name": "d", "schedule": [{"operation": o["name"]} for o in self.OPERATIONS]}]}, f)
        convert_opensearch_workload(src, dst)
        with open(os.path.join(dst, "workload.json")) as f:
            ops = {op["name"]: op for op in json.load(f)["operations"]}
        with open(os.path.join(dst, "configsets", "w", "schema.xml")) as f:
            return ops, f.read()

    def test_the_schema_has_one_range_field(self):
        _ops, schema = self._convert()
        self.assertIn('<fieldType name="drange" class="solr.DoubleRangeField" numDimensions="1" />', schema)
        self.assertIn('<field name="TRANGE" type="drange"', schema)
        self.assertNotIn('name="TRANGE_gte"', schema)

    def test_the_update_chain_writes_the_lower_bound_first(self):
        chain = _range_processors(["TRANGE"])
        self.assertLess(chain.index("TRANGE_gte</str>"), chain.index("TRANGE_lte</str>"))

    def test_a_query_on_a_range_field_asks_for_the_stored_range_to_intersect(self):
        ops, _schema = self._convert()
        self.assertEqual('_query_:"{!numericRange criteria=intersects field=TRANGE}[-20 TO -10]"', ops["narrow"]["body"]["query"])

    def test_a_bound_written_gt_is_the_next_number_and_an_open_end_is_the_widest(self):
        ops, _schema = self._convert()
        self.assertEqual('_query_:"{!numericRange criteria=intersects field=TRANGE}[5e-324 TO 1.7976931348623157e+308]"',
                         ops["open"]["body"]["query"])

    def test_a_range_that_holds_no_number_matches_nothing(self):
        self.OPERATIONS = [{"name": "narrow", "operation-type": "search", "index": "w",
                            "body": {"query": {"range": {"TRANGE": {"gte": -10, "lt": -10}}}}}]
        ops, _schema = self._convert()
        self.assertEqual("(-*:*)", ops["narrow"]["body"]["query"])

    def test_a_range_on_an_ordinary_field_is_unchanged(self):
        ops, _schema = self._convert()
        self.assertEqual("TMAX:[0 TO 30}", ops["plain"]["body"]["query"])

    def test_a_workload_without_a_range_field_does_not_inherit_the_names_of_the_one_before(self):
        self._convert()
        self.MAPPING = {"TRANGE": {"type": "float"}}
        ops, _schema = self._convert()
        self.assertEqual("TRANGE:[-20 TO -10]", ops["narrow"]["body"]["query"])


class TestDisabledCaches(unittest.TestCase):
    """A cache that the index body turns off is not declared in the config set."""

    def _solrconfig(self, settings):
        src, dst = temp_dir(), temp_dir()
        with open(os.path.join(src, "w.json"), "w") as f:
            json.dump({"settings": settings, "mappings": {"properties": {"f": {"type": "keyword"}}}}, f)
        with open(os.path.join(src, "workload.json"), "w") as f:
            json.dump({"indices": [{"name": "w", "body": "w.json"}], "operations": [], "test_procedures": []}, f)
        convert_opensearch_workload(src, dst)
        with open(os.path.join(dst, "configsets", "w", "solrconfig.xml")) as f:
            return f.read()

    def test_both_caches_off(self):
        config = self._solrconfig({"index.queries.cache.enabled": False, "index": {"requests": {"cache": {"enable": "false"}}}})
        for cache in ("filterCache", "queryResultCache", "documentCache"):
            self.assertNotIn(cache, config)

    def test_a_setting_that_is_unsaid_or_on_keeps_its_cache(self):
        config = self._solrconfig({"index.queries.cache.enabled": True})
        for cache in ("filterCache", "queryResultCache", "documentCache"):
            self.assertIn(cache, config)

    def test_each_setting_answers_for_its_own_cache(self):
        config = self._solrconfig({"index.requests.cache.enable": False})
        self.assertIn("filterCache", config)
        self.assertNotIn("queryResultCache", config)


class TestSwitchedOffStructures(unittest.TestCase):
    """What a mapping switches off (index, doc values, norms) the schema leaves out too."""

    def test_the_schema_leaves_them_out(self):
        fields, copies = translate_opensearch_mapping({
            "message": {"type": "keyword", "index": False, "doc_values": False},
            "request": {"type": "text", "norms": False, "fields": {"raw": {"type": "keyword", "index": False}}},
            "body": {"type": "match_only_text"},
            "title": {"type": "text"}})
        schema = generate_schema_xml(fields, copy_fields=copies)
        self.assertIn('<field name="message" type="string" indexed="false" stored="true" docValues="false" />', schema)
        self.assertIn('<field name="request" type="text_general" indexed="true" stored="true" omitNorms="true" />', schema)
        self.assertIn('<field name="request_raw" type="string" indexed="false"', schema)
        self.assertIn('omitNorms="true"', schema.split('name="body"')[1].split("/>")[0])
        self.assertNotIn('omitNorms', schema.split('name="title"')[1].split("/>")[0])


class TestZonelessDateFields(unittest.TestCase):
    """A bulk operation names the date fields whose values may carry no zone: a Solr date field refuses `2014-06-21T00:00:00`."""

    def _bulk_op(self, properties):
        src, dst = temp_dir(), temp_dir()
        with open(os.path.join(src, "w.json"), "w") as f:
            json.dump({"mappings": {"properties": properties}}, f)
        with open(os.path.join(src, "workload.json"), "w") as f:
            json.dump({
                "indices": [{"name": "w", "body": "w.json"}],
                "operations": [{"name": "index-append", "operation-type": "bulk", "bulk-size": 5000}],
                "test_procedures": [{"name": "default", "schedule": [{"operation": "index-append"}]}],
            }, f)
        convert_opensearch_workload(src, dst)
        with open(os.path.join(dst, "workload.json")) as f:
            return {op["name"]: op for op in json.load(f)["operations"]}["index-append"]

    def test_a_date_with_no_format_is_named_whatever_the_workload(self):
        op = self._bulk_op({"date": {"type": "date"}, "station": {"properties": {"since": {"type": "date"}, "id": {"type": "keyword"}}}})
        self.assertEqual(["date", "since"], op["zoneless-date-fields"])

    def test_a_date_with_a_format_of_its_own_is_left_to_it(self):
        op = self._bulk_op({"a": {"type": "date", "format": "epoch_second"}, "b": {"type": "date", "format": "dd/MM/yyyy"},
                            "c": {"type": "date", "format": "strict_date_optional_time"}})
        self.assertEqual(["c"], op["zoneless-date-fields"])

    def test_a_list_of_formats_that_reads_a_day_and_a_time_without_a_zone_is_named(self):
        # clickbench: EventDate holds "2013-07-15" and EventTime "2013-07-15 04:20:55", both read as UTC by the list
        listed = "yyyy-MM-dd HH:mm:ss||strict_date_optional_time||epoch_millis"
        op = self._bulk_op({"EventDate": {"type": "date", "format": listed}, "other": {"type": "date", "format": "yyyy-MM-dd HH:mm:ss||epoch_millis"},
                            "plain": {"type": "date", "format": "yyyy-MM-dd HH:mm:ss"}})
        self.assertEqual(["EventDate", "other", "plain"], op["zoneless-date-fields"])

    def test_a_mapping_without_a_date_adds_nothing(self):
        self.assertNotIn("zoneless-date-fields", self._bulk_op({"host": {"type": "keyword"}}))

    def test_the_integer_fields_that_coerce_are_named(self):
        # clickbench: FlashMinor2 is a short and holds "800.94"; OpenSearch stores 800, a Solr integer field refuses the batch
        op = self._bulk_op({"a": {"type": "short"}, "b": {"type": "long"}, "c": {"type": "integer", "coerce": False},
                            "d": {"type": "double"}, "o": {"type": "object", "properties": {"n": {"type": "byte"}}}})
        self.assertEqual(["a", "b", "n"], op["coerce-integer-fields"])

    def test_a_mapping_without_an_integer_adds_no_coercion(self):
        self.assertNotIn("coerce-integer-fields", self._bulk_op({"host": {"type": "keyword"}}))

    def test_bulk_names_the_string_fields(self):
        op = self._bulk_op({"phrase": {"type": "keyword"}, "title": {"type": "text"}, "size": {"type": "integer"}})
        self.assertEqual(["phrase", "title"], op["empty-string-fields"])


class TestEpochDateFields(unittest.TestCase):
    """A bulk operation names the date fields whose corpus values are epoch numbers: `pdate` takes ISO-8601 only."""

    @staticmethod
    def _index(**fields):
        return json.dumps({"mappings": {"properties": {
            name: {"type": "date", "format": fmt} if fmt else {"type": "keyword"} for name, fmt in fields.items()}}})

    def _convert(self, indices):
        """indices: {collection: index.json text}. Returns (the bulk operation, the conversion issues)."""
        src, dst = temp_dir(), temp_dir()
        for name, text in indices.items():
            with open(os.path.join(src, f"{name}.json"), "w") as f:
                f.write(text)
        with open(os.path.join(src, "workload.json"), "w") as f:
            json.dump({
                "indices": [{"name": name, "body": f"{name}.json"} for name in indices],
                "operations": [{"name": "index-append", "operation-type": "bulk", "bulk-size": 5000},
                               {"name": "q", "operation-type": "search", "body": {"query": {"match_all": {}}}}],
                "test_procedures": [{"name": "default", "schedule": [{"operation": "index-append"}, {"operation": "q"}]}],
            }, f)
        result = convert_opensearch_workload(src, dst)
        with open(os.path.join(dst, "workload.json")) as f:
            operations = {op["name"]: op for op in json.load(f)["operations"]}
        return operations, result["issues"]

    def test_the_first_epoch_format_of_a_date_field_is_written_on_the_bulk_operation(self):
        ops, _ = self._convert({"logs": self._index(ts="strict_date_optional_time||epoch_second")})
        self.assertEqual({"ts": "epoch_second"}, ops["index-append"]["epoch-date-fields"])

    def test_epoch_millis_after_a_pattern_is_found_too(self):
        ops, _ = self._convert({"hits": self._index(
            ts="yyyy-MM-dd HH:mm:ss||strict_date_optional_time||epoch_millis")})
        self.assertEqual({"ts": "epoch_millis"}, ops["index-append"]["epoch-date-fields"])

    def test_collections_with_the_same_mapping_give_one_entry(self):
        same = self._index(ts="strict_date_optional_time||epoch_second")
        ops, _ = self._convert({"logs-1": same, "logs-2": same})
        self.assertEqual({"ts": "epoch_second"}, ops["index-append"]["epoch-date-fields"])

    def test_a_date_without_an_epoch_format_and_a_keyword_add_nothing(self):
        ops, _ = self._convert({"logs": self._index(ts="strict_date_optional_time", host=None)})
        self.assertNotIn("epoch-date-fields", ops["index-append"])

    def test_two_units_for_one_field_name_write_nothing_and_say_so(self):
        ops, issues = self._convert({"a": self._index(ts="epoch_second"), "b": self._index(ts="epoch_millis")})
        self.assertNotIn("epoch-date-fields", ops["index-append"])
        self.assertTrue(any("'ts'" in issue and "epoch" in issue for issue in issues), issues)

    def test_only_the_bulk_operation_carries_it(self):
        ops, _ = self._convert({"logs": self._index(ts="epoch_second")})
        self.assertNotIn("epoch-date-fields", ops["q"])


class TestConfigsetPathOfAJinjaBody(unittest.TestCase):
    """An index whose ``body`` is a template variable (``"{{ index_body }}"``) still gets the config set of its collection."""

    def test_each_collection_names_its_configset(self):
        src, dst = temp_dir(), temp_dir()
        with open(os.path.join(src, "index.json"), "w") as f:
            f.write('{"mappings": {"properties": {"f": {"type": "keyword"}}}}')
        with open(os.path.join(src, "workload.json"), "w") as f:
            f.write('{% set index_body = "index.json" %}\n{\n"indices": [\n'
                    '  {"name": "a", "body": "{{ index_body }}"},\n  {"name": "b", "body": "{{ index_body }}"}],\n'
                    ' "schedule": []}')
        convert_opensearch_workload(src, dst)
        with open(os.path.join(dst, "workload.json")) as f:
            out = f.read()
        self.assertIn('{"name": "a", "configset-path": "configsets/a"}', out)
        self.assertIn('{"name": "b", "configset-path": "configsets/b"}', out)


class TestGeoBoundingBoxAndGrids(unittest.TestCase):
    """A box and the two grids of noaa: the box reads a LatLonPointSpatialField that the converter adds beside the point field."""

    MAPPING = {"date": {"type": "date"}, "station": {"properties": {"location": {"type": "geo_point"}}}}
    BOX = {"geo_bounding_box": {"station.location": {"top_left": "c", "bottom_right": "9"}}}
    OPERATIONS = [
        {"name": "box", "operation-type": "search", "index": "w", "body": {"size": 0, "query": BOX}},
        {"name": "tiles", "operation-type": "search", "index": "w", "body": {"size": 0, "query": BOX, "aggs": {"date": {
            "date_histogram": {"field": "date", "calendar_interval": "1w"},
            "aggs": {"location": {"geotile_grid": {"field": "station.location", "precision": 2}}}}}}},
        {"name": "cells", "operation-type": "search", "index": "w", "body": {"size": 0, "aggs": {"location": {
            "geohash_grid": {"field": "station.location", "precision": 2}}}}},
        {"name": "deep", "operation-type": "search", "index": "w", "body": {"size": 0, "aggs": {"location": {
            "geotile_grid": {"field": "station.location", "precision": 9}}}}},
    ]

    def _convert(self, operations=None):
        operations = operations or self.OPERATIONS
        src, dst = temp_dir(), temp_dir()
        with open(os.path.join(src, "w.json"), "w") as f:
            json.dump({"mappings": {"properties": self.MAPPING}}, f)
        with open(os.path.join(src, "workload.json"), "w") as f:
            json.dump({"indices": [{"name": "w", "body": "w.json"}], "operations": operations,
                       "test_procedures": [{"name": "d", "schedule": [{"operation": o["name"]} for o in operations]}]}, f)
        convert_opensearch_workload(src, dst)
        with open(os.path.join(dst, "workload.json")) as f:
            ops = {op["name"]: op for op in json.load(f)["operations"]}
        with open(os.path.join(dst, "configsets", "w", "schema.xml")) as f:
            return ops, f.read()

    def test_a_box_given_by_two_geohash_cells_is_the_range_between_their_corners(self):
        ops, _schema = self._convert()
        self.assertEqual("station_location_ll:[0,-135 TO 90,-90]", ops["box"]["body"]["query"])

    def test_the_schema_has_a_lat_lon_field_filled_from_the_point_field(self):
        _ops, schema = self._convert()
        self.assertIn('<fieldType name="location_ll" class="solr.LatLonPointSpatialField" docValues="true" />', schema)
        self.assertIn('<field name="station_location_ll" type="location_ll"', schema)
        self.assertIn('<copyField source="station_location" dest="station_location_ll" />', schema)
        self.assertIn('<field name="station_location" type="location_rpt"', schema)

    def test_a_workload_with_no_box_or_tiles_gets_no_lat_lon_field(self):
        _ops, schema = self._convert([{"name": "plain", "operation-type": "search", "index": "w", "body": {"query": {"match_all": {}}}}])
        self.assertNotIn('name="station_location_ll"', schema)

    def test_a_tile_grid_is_one_query_facet_per_tile_of_the_zoom(self):
        ops, _schema = self._convert()
        tiles = {k: v for k, v in ops["tiles"]["body"]["facet"]["date"]["facet"].items() if k.startswith("location_")}
        self.assertEqual(16, len(tiles))
        self.assertEqual("{!field f=station_location_ll}Intersects(ENVELOPE(-180,-90.000000001,85.0511287798,66.5132604441))", tiles["location_2/0/0"]["q"])
        # half-open as OpenSearch's tiles are (west included, east not; south not, north included), but the last column and row keep their edge
        self.assertEqual("{!field f=station_location_ll}Intersects(ENVELOPE(90,180,-66.5132604431,-85.0511287798))", tiles["location_2/3/3"]["q"])

    def test_a_geohash_grid_is_a_heatmap_at_the_precision_as_its_grid_level(self):
        ops, _schema = self._convert()
        self.assertEqual({"type": "heatmap", "field": "station_location", "gridLevel": 2, "format": "ints2D"},
                         ops["cells"]["body"]["facet"]["location"])

    def test_a_tile_grid_deeper_than_four_zooms_is_left_out(self):
        ops, _schema = self._convert()
        self.assertNotIn("deep", ops)


class TestMetadataCountNegationAndUnanalysedFields(unittest.TestCase):
    """What clickbench's explain-written bodies need beyond the forms above."""

    def test_value_count_over_a_metadata_field_counts_documents(self):
        # clickbench counts the values of _index, which every document has once. Solr has no such field.
        result = _convert_aggregations_to_facets({"c": {"value_count": {"field": "_index"}}})
        self.assertEqual("countvals(id)", result["c"])

    def test_a_bool_with_only_must_not_nested_in_must_keeps_every_document_it_does_not_exclude(self):
        # Lucene reads a group made of one prohibited clause as matching nothing, so +(-(x)) selects no
        # document where OpenSearch selects all but x. Solr rewrites only a pure-negative query at the top.
        body = {"query": {"bool": {"must": [{"term": {"a": "1"}}, {"bool": {"must_not": [{"term": {"b": "2"}}]}}]}}}
        self.assertEqual("+(a:1) +(*:* -(b:2))", translate_to_solr_json_dsl(body)["query"])

    @staticmethod
    def _q(kind, value):
        return translate_to_solr_json_dsl({"query": {kind: {"message": {"value": value}}}}, strict=True)["query"]

    def test_an_upper_case_wildcard_or_regexp_on_a_field_stored_as_written_is_translated(self):
        # a keyword field is a Solr string field, whose terms the Lucene syntax does not lower-case
        self.addCleanup(set_unanalysed_fields, ())
        set_unanalysed_fields({"message"})
        self.assertEqual("message:*Google*", self._q("wildcard", "*Google*"))
        self.assertEqual("message:/[A-Z].*/", self._q("regexp", "[A-Z].*"))

    def test_the_field_must_be_the_one_stored_as_written(self):
        self.addCleanup(set_unanalysed_fields, ())
        set_unanalysed_fields({"other"})
        with self.assertRaises(UntranslatableError):
            self._q("wildcard", "*Google*")


class TestHybridQuery(unittest.TestCase):
    """A hybrid query and the search pipeline that combines it become a request of Solr's combiner."""

    HYBRID = {"size": 20, "query": {"hybrid": {"queries": [
        {"match": {"text": {"query": "science projects?"}}},
        {"neural": {"passage_embedding": {"query_text": "science projects?", "model_id": "", "k": 20}}}]}}}
    RRF = {"phase_results_processors": [{"score-ranker-processor": {"combination": {"technique": "rrf", "rank_constant": 40}}}]}
    MIN_MAX = {"phase_results_processors": [{"normalization-processor": {"normalization": {"technique": "min_max"},
                                                                          "combination": {"technique": "arithmetic_mean"}}}]}

    def test_the_rrf_pipeline_is_the_combiner_with_the_window_of_the_size(self):
        body = translate_to_solr_json_dsl(dict(self.HYBRID, search_pipeline=self.RRF), strict=True)
        self.assertEqual(body["params"], {"combiner": True, "combiner.algorithm": "rrf", "combiner.rrf.k": 40,
                                          "combiner.query": ["q0", "q1"], "shards.rows": 20})
        self.assertEqual(body["limit"], 20)
        self.assertEqual(body["queries"]["q0"], {"lucene": {"query": "text:(science projects\\?)"}})
        self.assertEqual(body["queries"]["q1"], "{!knn_text_to_vector model=text-to-vector f=passage_embedding topK=20}science projects?")
        self.assertNotIn("query", body)

    def test_the_pipeline_a_request_names_is_the_one_the_workload_created(self):
        set_search_pipelines({"p": self.RRF})
        try:
            body = translate_to_solr_json_dsl(self.HYBRID, strict=True, search_pipeline="p")
            self.assertEqual(body["params"]["combiner.rrf.k"], 40)
            with self.assertRaises(UntranslatableError):
                translate_to_solr_json_dsl(self.HYBRID, strict=True, search_pipeline="other")
        finally:
            set_search_pipelines({})

    def test_an_l2_normalisation_pipeline_is_not_translated(self):
        l2 = {"phase_results_processors": [{"normalization-processor": {"normalization": {"technique": "l2"},
                                                                         "combination": {"technique": "arithmetic_mean"}}}]}
        with self.assertRaises(UntranslatableError) as caught:
            translate_to_solr_json_dsl(dict(self.HYBRID, search_pipeline=l2), strict=True)
        self.assertIn("normalization-processor", str(caught.exception))

    def test_a_query_with_an_option_is_not_translated(self):
        body = json.loads(json.dumps(self.HYBRID))
        body["query"]["hybrid"]["queries"][0]["match"]["text"]["analyzer"] = "keyword"
        with self.assertRaises(UntranslatableError):
            translate_to_solr_json_dsl(dict(body, search_pipeline=self.RRF), strict=True)

    WEATHER = [{"term": {"station.country_code": "JA"}},
               {"range": {"temperature": {"gte": 0, "lte": 30}}},
               {"range": {"date": {"gte": "2016-06-04", "format": "yyyy-MM-dd"}}}]

    def test_term_and_range_queries_are_sub_queries_of_the_combiner(self):
        body = translate_to_solr_json_dsl({"size": 100, "query": {"hybrid": {"queries": self.WEATHER}}, "search_pipeline": self.RRF}, strict=True)
        self.assertEqual(body["queries"], {"q0": {"lucene": {"query": "station_country_code:JA"}},
                                           "q1": {"lucene": {"query": "temperature:[0 TO 30]"}},
                                           "q2": {"lucene": {"query": "date:[2016-06-04T00:00:00Z TO *]"}}})
        self.assertEqual(body["params"]["combiner.query"], ["q0", "q1", "q2"])

    def test_a_hybrid_query_with_one_query_is_translated(self):
        body = translate_to_solr_json_dsl({"size": 10, "query": {"hybrid": {"queries": self.WEATHER[:1]}}, "search_pipeline": self.RRF}, strict=True)
        self.assertEqual(body["params"]["combiner.query"], ["q0"])
        with self.assertRaises(UntranslatableError):
            translate_to_solr_json_dsl({"size": 10, "query": {"hybrid": {"queries": []}}, "search_pipeline": self.RRF}, strict=True)
        with self.assertRaises(UntranslatableError):
            translate_to_solr_json_dsl({"size": 10, "query": {"hybrid": {"queries": self.WEATHER * 2}}, "search_pipeline": self.RRF}, strict=True)

    def test_a_term_or_range_with_an_option_is_not_translated(self):
        for node in ({"term": {"station.country_code": {"value": "JA", "boost": 2.0}}},
                     {"range": {"temperature": {"gte": 0, "relation": "within"}}}):
            with self.assertRaises(UntranslatableError):
                translate_to_solr_json_dsl({"size": 10, "query": {"hybrid": {"queries": [node]}}, "search_pipeline": self.RRF}, strict=True)

    def test_a_min_max_pipeline_is_written_as_rrf_and_says_so(self):
        take_translation_notes()
        body = translate_to_solr_json_dsl(dict(self.HYBRID, search_pipeline=self.MIN_MAX), strict=True)
        self.assertEqual(body["params"]["combiner.algorithm"], "rrf")
        self.assertEqual(body["params"]["combiner.rrf.k"], 60)
        self.assertTrue(any("min_max" in note and "rrf" in note for note in take_translation_notes()))

    def test_a_normalization_processor_with_weights_or_l2_is_not_translated(self):
        for processor in ({"normalization": {"technique": "l2"}, "combination": {"technique": "arithmetic_mean"}},
                          {"normalization": {"technique": "min_max"},
                           "combination": {"technique": "arithmetic_mean", "parameters": {"weights": [0.3, 0.7]}}},
                          {"normalization": {"technique": "min_max"}, "combination": {"technique": "geometric_mean"}}):
            with self.assertRaises(UntranslatableError):
                translate_to_solr_json_dsl(dict(self.HYBRID, search_pipeline={"phase_results_processors": [{"normalization-processor": processor}]}),
                                           strict=True)

    def test_a_sort_next_to_a_hybrid_query_is_carried(self):
        body = translate_to_solr_json_dsl({"size": 100, "query": {"hybrid": {"queries": self.WEATHER}}, "search_pipeline": self.RRF,
                                           "sort": [{"PRCP": {"order": "desc"}}, {"date": {"order": "asc"}}]}, strict=True)
        self.assertEqual(body["sort"], "PRCP desc, date asc")

    def test_a_hybrid_query_sorted_by_score_is_not_translated(self):
        for sort in ([{"_score": {"order": "asc"}}], [{"_score": {"order": "desc"}}], [{"_score": "asc"}, {"date": "asc"}]):
            with self.assertRaises(UntranslatableError):
                translate_to_solr_json_dsl({"size": 10, "query": {"hybrid": {"queries": self.WEATHER}}, "search_pipeline": self.RRF, "sort": sort},
                                           strict=True)

    def _with_aggs(self, aggs):
        return {"size": 100, "query": {"hybrid": {"queries": self.WEATHER}}, "search_pipeline": self.RRF, "aggs": aggs}

    def test_metrics_and_a_terms_with_metrics_next_to_a_hybrid_query_are_facets(self):
        take_translation_notes()
        body = translate_to_solr_json_dsl(self._with_aggs({"max_temp": {"max": {"field": "TMAX"}}, "avg_temp": {"avg": {"field": "TAVG"}}}), strict=True)
        self.assertEqual(set(body["facet"]), {"max_temp", "avg_temp"})
        body = translate_to_solr_json_dsl(self._with_aggs({"station": {"terms": {"field": "station.id", "size": 500},
                                                                       "aggs": {"tmin": {"min": {"field": "TMIN"}}}}}), strict=True)
        self.assertEqual(body["facet"]["station"]["type"], "terms")
        self.assertEqual(body["facet"]["station"]["limit"], 500)
        self.assertEqual(body["facet"]["station"]["facet"], {"tmin": "min(TMIN)"})
        self.assertTrue(any("subset that depends on the size" in note for note in take_translation_notes()))

    def test_a_range_with_significant_terms_is_a_facet_whose_foreground_is_the_union_of_the_queries(self):
        aggs = {"tmax": {"range": {"field": "TMAX", "ranges": [{"to": -10}, {"from": -10, "to": 0}, {"from": 30}]},
                         "aggs": {"date": {"significant_terms": {"field": "date"}}}}}
        body = translate_to_solr_json_dsl(self._with_aggs(aggs), strict=True)
        facet = body["facet"]["tmax"]
        self.assertEqual(facet["type"], "range")
        self.assertEqual(facet["facet"]["date"]["sort"], "relatedness desc")
        self.assertEqual(facet["facet"]["date"]["facet"]["relatedness"], "relatedness($fore,$back)")
        union = " OR ".join("(%s)" % q["lucene"]["query"] for q in body["queries"].values())
        self.assertEqual(body["params"]["fore"], union)
        self.assertEqual(body["params"]["back"], "*:*")
        self.assertIn("station_country_code:JA", body["params"]["fore"])

    def test_no_foreground_is_set_when_no_aggregation_asks_for_relatedness(self):
        body = translate_to_solr_json_dsl(self._with_aggs({"m": {"max": {"field": "TMAX"}}}), strict=True)
        self.assertNotIn("fore", body["params"])

    def test_a_date_histogram_with_a_geohash_grid_is_a_range_facet_with_a_heatmap(self):
        aggs = {"date": {"date_histogram": {"field": "date", "calendar_interval": "1M"},
                         "aggs": {"location": {"geohash_grid": {"field": "station.location", "precision": 2}}}}}
        body = translate_to_solr_json_dsl(self._with_aggs(aggs), strict=True)
        facet = body["facet"]["date"]
        self.assertEqual((facet["type"], facet["gap"]), ("range", "+1MONTH"))
        self.assertEqual(facet["facet"]["location"]["type"], "heatmap")
        self.assertEqual(facet["facet"]["location"]["gridLevel"], 2)

    def test_other_aggregations_next_to_a_hybrid_query_are_not_translated(self):
        for aggs in ({"s": {"stats": {"field": "TMAX"}}},
                     {"c": {"cardinality": {"field": "station.id"}}},
                     {"g": {"geotile_grid": {"field": "station.location", "precision": 2}}},
                     {"g": {"geohash_grid": {"field": "station.location"}}},
                     {"m": {"max": {"field": "TMAX"}, "aggs": {"x": {"min": {"field": "TMIN"}}}}},
                     {"t": {"terms": {"field": "station.id"}, "aggs": {"c": {"cardinality": {"field": "x"}}}}}):
            with self.assertRaises(UntranslatableError):
                translate_to_solr_json_dsl(self._with_aggs(aggs), strict=True)

    def test_fuzziness_slop_and_boost_are_carried(self):
        body = json.loads(json.dumps(self.HYBRID))
        body["query"]["hybrid"]["queries"][:1] = [
            {"match_phrase": {"text": {"query": "best science", "boost": 3.0, "slop": 2}}},
            {"match": {"text": {"query": "best sciense projcts of", "operator": "or", "fuzziness": "AUTO", "boost": 2.0}}}]
        translated = translate_to_solr_json_dsl(dict(body, search_pipeline=self.RRF), strict=True)
        self.assertEqual(translated["queries"]["q0"], {"lucene": {"query": 'text:"best science"~2^3.0'}})
        self.assertEqual(translated["queries"]["q1"], {"lucene": {"query": "text:(best~1 sciense~2 projcts~2 of)^2.0"}})

    def test_a_hybrid_query_with_no_pipeline_is_not_translated(self):
        with self.assertRaises(UntranslatableError):
            translate_to_solr_json_dsl(self.HYBRID, strict=True)

    def test_the_config_set_of_a_workload_with_a_hybrid_query_runs_the_combiner(self):
        config = configset_module._minimal_solrconfig(combiner=True)
        self.assertIn('<searchComponent class="solr.CombinedQueryComponent" name="combined_query"/>', config)
        self.assertIn('name="/combined" class="solr.CombinedQuerySearchHandler"', config)
        self.assertIn('name="/query" class="solr.SearchHandler"', config)
        self.assertIn('name="/query" class="solr.SearchHandler"', configset_module._minimal_solrconfig())

    def test_the_default_procedure_of_a_workload_that_names_none_is_the_preferred_one(self):
        src, dst = temp_dir(), os.path.join(temp_dir(), "neural_search")
        src = os.path.join(src, "neural_search")
        os.makedirs(os.path.join(src, "test_procedures"))
        with open(os.path.join(src, "workload.json"), "w", encoding="utf-8") as f:
            f.write('{% import "benchmark.helpers" as benchmark with context %}\n{"version": 2, "indices": [], "corpora": [],\n'
                    ' "operations": [{"name": "o", "operation-type": "search", "index": "i", "body": {"query": {"match_all": {}}}}],\n'
                    ' "test_procedures": [{{ benchmark.collect(parts="test_procedures/*.json") }}]}\n')
        for name in ("a_hybrid", "b_semantic"):
            with open(os.path.join(src, "test_procedures", name + ".json"), "w", encoding="utf-8") as f:
                procedure = {"a_hybrid": "hybrid-search", "b_semantic": "semantic-search"}[name]
                f.write('{"name": "%s", "default": false, "schedule": [{"operation": "o"}]}' % procedure)
        convert_opensearch_workload(src, dst)
        with open(os.path.join(dst, "test_procedures", "b_semantic.json"), encoding="utf-8") as f:
            self.assertIn('"default": true', f.read())
        with open(os.path.join(dst, "test_procedures", "a_hybrid.json"), encoding="utf-8") as f:
            self.assertIn('"default": false', f.read())


class TestGeoDistanceAndPolygon(unittest.TestCase):
    """geo_distance (query and aggregation) and geo_polygon of geopoint: the first two read a LatLonPointSpatialField, the third needs JTS."""

    MAPPING = {"location": {"type": "geo_point"}}
    POLYGON = {"geo_polygon": {"location": {"points": [[-0.1, 49.0], [5.0, 48.0], [15.0, 49.0], [-0.1, 49.0]]}}}
    DISTANCE = {"geo_distance": {"distance": "200km", "location": [7.0, 55.0]}}
    RANGES = {"geo_distance": {"field": "location", "origin": "55.0, 7.0", "unit": "km", "ranges": [{"from": 200, "to": 400}]}}

    def _convert(self, operations):
        src, dst = temp_dir(), temp_dir()
        with open(os.path.join(src, "w.json"), "w") as f:
            json.dump({"mappings": {"properties": self.MAPPING}}, f)
        with open(os.path.join(src, "workload.json"), "w") as f:
            json.dump({"indices": [{"name": "w", "body": "w.json"}],
                       "operations": [{"name": n, "operation-type": "search", "index": "w", "body": b} for n, b in operations.items()],
                       "test_procedures": [{"name": "d", "schedule": [{"operation": n} for n in operations]}]}, f)
        convert_opensearch_workload(src, dst)
        with open(os.path.join(dst, "workload.json")) as f:
            ops = {op["name"]: op for op in json.load(f)["operations"]}
        with open(os.path.join(dst, "configsets", "w", "schema.xml")) as f:
            self.schema = f.read()
        with open(os.path.join(dst, "CONVERTED.md")) as f:
            self.converted_md = f.read()
        return ops, self.schema

    def test_a_distance_is_a_geofilt_in_kilometres_on_the_point_field_itself(self):
        ops, schema = self._convert({"near": {"query": self.DISTANCE}})
        self.assertEqual("{!geofilt sfield=location pt=55,7 d=200}", ops["near"]["body"]["query"])
        self.assertIn('<field name="location" type="location_ll"', schema)
        self.assertNotIn('name="location_ll" type', schema)

    def test_a_distance_is_read_in_the_unit_opensearch_reads_it(self):
        from solrorbit.conversion.query import _kilometres
        self.assertEqual(200.0, _kilometres("200km"))
        self.assertEqual(0.5, _kilometres(500))            # no unit: metres
        self.assertAlmostEqual(16.09344, _kilometres("10mi"))
        self.assertAlmostEqual(1.852, _kilometres("1 NM"))
        with self.assertRaises(UntranslatableError):
            _kilometres("5 parsecs")

    def test_an_origin_may_be_a_string_an_object_or_an_array(self):
        from solrorbit.conversion.query import _lat_lon
        self.assertEqual((55.0, 7.0), _lat_lon("55.0, 7.0", "o"))
        self.assertEqual((55.0, 7.0), _lat_lon({"lat": 55, "lon": 7}, "o"))
        self.assertEqual((55.0, 7.0), _lat_lon([7.0, 55.0], "o"))     # an array is [lon, lat]
        with self.assertRaises(UntranslatableError):
            _lat_lon("u1h", "o")                                       # a geohash

    def test_a_distance_with_a_setting_that_is_not_translated_is_left_out(self):
        ops, _schema = self._convert({"plain": {"query": {"match_all": {}}},
                                      "planar": {"query": {"geo_distance": dict(self.DISTANCE["geo_distance"], distance_type="plane")}}})
        self.assertNotIn("planar", ops)

    def test_a_polygon_is_intersects_with_no_error_allowed_and_a_closed_ring(self):
        ops, _schema = self._convert({"poly": {"query": self.POLYGON}})
        self.assertEqual("{!field f=location}Intersects(POLYGON((-0.1 49,5 48,15 49,-0.1 49))) distErrPct=0", ops["poly"]["body"]["query"])
        open_ring = {"geo_polygon": {"location": {"points": [[0, 0], [10, 0], [10, 10]]}}}
        ops, _schema = self._convert({"poly": {"query": open_ring}})
        self.assertEqual("{!field f=location}Intersects(POLYGON((0 0,10 0,10 10,0 0))) distErrPct=0", ops["poly"]["body"]["query"])

    def test_beside_a_polygon_or_a_geohash_grid_the_distance_reads_a_companion_of_the_prefix_tree_field(self):
        grid = {"size": 0, "aggs": {"g": {"geohash_grid": {"field": "location", "precision": 2}}}}
        for other in ({"query": self.POLYGON}, grid):
            ops, schema = self._convert({"other": other, "near": {"query": self.DISTANCE}})
            self.assertEqual("{!geofilt sfield=location_ll pt=55,7 d=200}", ops["near"]["body"]["query"])
            self.assertIn('<field name="location" type="location_rpt"', schema)
            self.assertIn('<field name="location_ll" type="location_ll"', schema)

    def test_only_a_workload_with_a_polygon_reads_shapes_with_jts(self):
        _ops, with_polygon = self._convert({"poly": {"query": self.POLYGON}})
        _ops, without = self._convert({"near": {"query": self.DISTANCE}})
        self.assertIn('spatialContextFactory="JTS"', with_polygon)
        self.assertIn('validationRule="repairBuffer0"', with_polygon)  # OpenSearch indexes a self-intersecting polygon; Solr refuses the whole batch by default
        self.assertNotIn("JTS", without)

    def test_a_polygon_says_where_the_jar_goes(self):
        self._convert({"poly": {"query": self.POLYGON}})
        self.assertIn("/opt/solr/server/lib/ext/", self.converted_md)

    def test_a_distance_range_is_one_query_facet_that_includes_from_and_leaves_out_to(self):
        ops, schema = self._convert({"ring": {"size": 0, "query": {"match_all": {}}, "aggs": {"g": self.RANGES}}})
        self.assertEqual({"type": "query", "q": "{!frange l=200 u=400 incl=true incu=false}geodist(location,55,7)"},
                         ops["ring"]["body"]["facet"]["g_200.0-400.0"])
        self.assertIn('<field name="location" type="location_ll"', schema)
        self.assertNotIn('name="location_ll" type', schema)

    def test_a_distance_range_in_miles_is_written_in_kilometres_and_may_have_no_end(self):
        miles = {"geo_distance": {"field": "location", "origin": [7.0, 55.0], "unit": "mi", "ranges": [{"to": 10}, {"from": 10}]}}
        ops, _schema = self._convert({"ring": {"size": 0, "query": {"match_all": {}}, "aggs": {"g": miles}}})
        facets = ops["ring"]["body"]["facet"]
        self.assertEqual("{!frange u=16.09344 incl=true incu=false}geodist(location,55,7)", facets["g_*-10.0"]["q"])
        self.assertEqual("{!frange l=16.09344 incl=true incu=false}geodist(location,55,7)", facets["g_10.0-*"]["q"])

    def test_a_distance_range_from_a_geohash_origin_is_left_out(self):
        bad = {"geo_distance": dict(self.RANGES["geo_distance"], origin="u1h")}
        ops, _schema = self._convert({"plain": {"query": {"match_all": {}}}, "ring": {"size": 0, "query": {"match_all": {}}, "aggs": {"g": bad}}})
        self.assertNotIn("ring", ops)
        self.assertIn("plain", ops)

    def test_a_sort_by_distance_is_geodist_on_the_lat_lon_field_in_either_order(self):
        for order in ("asc", "desc"):
            clause = {"_geo_distance": {"location": [7.0, 55.0], "order": order, "unit": "km"}}
            ops, schema = self._convert({"nearest": {"size": 10, "query": {"match_all": {}}, "sort": [clause]}})
            self.assertEqual("geodist(location,55,7) %s" % order, ops["nearest"]["body"]["sort"])
            self.assertIn('<field name="location" type="location_ll"', schema)
        self.assertNotIn('name="location_ll" type', schema)

    def test_a_sort_by_distance_defaults_to_ascending_and_reads_any_origin_form(self):
        for origin in ("55.0, 7.0", {"lat": 55, "lon": 7}, [7.0, 55.0]):
            ops, _schema = self._convert({"nearest": {"size": 10, "query": {"match_all": {}}, "sort": [{"_geo_distance": {"location": origin}}]}})
            self.assertEqual("geodist(location,55,7) asc", ops["nearest"]["body"]["sort"])

    def test_a_sort_by_distance_goes_beside_the_other_sorts(self):
        sort = [{"_geo_distance": {"location": [7.0, 55.0], "order": "asc"}}, {"_score": "desc"}]
        ops, _schema = self._convert({"nearest": {"size": 10, "query": {"match_all": {}}, "sort": sort}})
        self.assertEqual("geodist(location,55,7) asc, score desc", ops["nearest"]["body"]["sort"])

    def test_a_sort_by_distance_with_a_setting_that_is_not_translated_is_left_out(self):
        for extra in ({"distance_type": "plane"}, {"mode": "max"}, {"ignore_unmapped": True}, {"order": "up"}):
            clause = {"_geo_distance": dict({"location": [7.0, 55.0]}, **extra)}
            ops, _schema = self._convert({"plain": {"query": {"match_all": {}}}, "nearest": {"size": 10, "query": {"match_all": {}}, "sort": [clause]}})
            self.assertNotIn("nearest", ops, extra)
            self.assertIn("plain", ops)

    def test_a_sort_by_distance_from_a_geohash_origin_is_left_out(self):
        ops, _schema = self._convert({"plain": {"query": {"match_all": {}}},
                                      "nearest": {"size": 10, "query": {"match_all": {}}, "sort": [{"_geo_distance": {"location": "u1h"}}]}})
        self.assertNotIn("nearest", ops)


class TestTemplatedFileSeesTheOpenSearchVersion(unittest.TestCase):
    """A workload file that reads ``distribution_version`` was rendered without it, so a condition on the version fell into its
    else branch, the one written for the oldest OpenSearch."""

    TEMPLATE = ('{% if distribution_version.split(".") | map("int") | list >= [2, 0, 0] %}'
                '{"interval": "calendar_interval"}{% else %}{"interval": "interval"}{% endif %}')

    def _load(self, params):
        saved = dict(state_module.source_variables)
        state_module.source_variables.clear()
        state_module.source_variables.update(params)
        try:
            with tempfile.TemporaryDirectory() as src:
                path = os.path.join(src, "workload.json")
                with open(path, "w") as f:
                    f.write(self.TEMPLATE)
                return mappings_module.load_workload_json(path)
        finally:
            state_module.source_variables.clear()
            state_module.source_variables.update(saved)

    def test_a_condition_on_the_version_takes_the_branch_of_the_newest_opensearch(self):
        self.assertEqual({"interval": "calendar_interval"}, self._load({}))

    def test_a_version_given_as_a_workload_parameter_wins(self):
        self.assertEqual({"interval": "interval"}, self._load({"distribution_version": "1.3.0"}))


class TestSortedProcedureOfASharedIndexName(unittest.TestCase):
    """A workload with a sorted procedure and an index name that another workload declares: a procedure that passes no config set keeps the workload's."""

    def _step(self, op_type):
        from solrorbit.conversion.setup_steps import setup_operation
        with mock.patch.dict(state_module.conversion_setup, {"collection": "weather-data-2016", "sorted": True}), \
                mock.patch.object(state_module, "source_workload", ["noaa"]):
            return setup_operation(op_type)

    def test_the_steps_name_the_config_set_of_the_workload_unless_the_procedure_passes_another(self):
        import jinja2
        for op_type in ("delete-index", "create-index"):
            step = self._step(op_type)
            self.assertEqual("{{ configset_name | default('noaa-weather-data-2016') }}", step["configset"])
            env = jinja2.Environment()
            self.assertEqual("noaa-weather-data-2016", env.from_string(step["configset"]).render())
            self.assertEqual("noaa-weather-data-2016_sorted", env.from_string(step["configset"]).render(configset_name="noaa-weather-data-2016_sorted"))
