# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

import json
import os
import re

import pytest

from solrorbit import exceptions
from solrorbit.benchmark import create_arg_parser
from solrorbit.synthetic_data_generator import helpers
from solrorbit.synthetic_data_generator.solr_schema import mappings_from_solr_schema
from solrorbit.synthetic_data_generator.strategies.mapping_strategy import MappingConverter

GEONAMES = os.path.join(os.path.dirname(__file__), "data", "solr_schema_geonames.json")


def _properties(schema):
    return mappings_from_solr_schema(schema)["mappings"]["properties"]


def _schema(fields, field_types, **extra):
    return {"schema": {"fields": fields, "fieldTypes": field_types, **extra}}


def _documents(schema, count):
    generators = MappingConverter(seed=7).transform_mapping_to_generators(mappings_from_solr_schema(schema))
    return [MappingConverter.generate_synthetic_document(generators) for _ in range(count)]


class TestSchemaOfAGeonamesCollection:
    """The response of the Schema API for a collection of the geonames workload."""

    def setup_method(self):
        self.properties = helpers.load_solr_schema(GEONAMES)["mappings"]["properties"]

    def test_fields_solr_fills_itself_or_copies_into_are_left_out(self):
        for name in ("_version_", "_root_", "_text_", "name_raw", "country_code_raw"):
            assert name not in self.properties

    def test_the_unique_key_gets_a_value_no_other_document_has(self):
        assert self.properties["id"] == {"type": "unique_id"}
        ids = [d["id"] for d in _documents(json.load(open(GEONAMES)), 500)]
        assert len(set(ids)) == 500

    def test_field_types_map_by_their_class(self):
        assert self.properties["geonameid"]["type"] == "long"
        assert self.properties["elevation"]["type"] == "integer"
        assert self.properties["location_lat"]["type"] == "double"
        assert self.properties["name"]["type"] == "text"
        assert self.properties["location"]["type"] == "location"

    def test_a_point_is_written_as_solr_reads_it(self):
        for document in _documents(json.load(open(GEONAMES)), 20):
            assert re.fullmatch(r"-?\d+\.\d{6},-?\d+\.\d{6}", document["location"]), document["location"]

    def test_values_have_the_python_type_json_needs(self):
        document = _documents(json.load(open(GEONAMES)), 1)[0]
        assert isinstance(document["geonameid"], int) and isinstance(document["location_lat"], float)
        assert isinstance(document["name"], str)  # copied into the single valued name_raw


class TestSkippedFields:
    def test_no_value_is_generated_for_a_skipped_field(self):
        mappings = helpers.load_solr_schema(GEONAMES)
        generators = MappingConverter(mapping_generation_values={"skip_fields": ["location_lat", "location_lon"]}, seed=3) \
            .transform_mapping_to_generators(mappings)
        document = MappingConverter.generate_synthetic_document(generators)
        assert "location_lat" not in document and "location_lon" not in document and "location" in document

    def test_the_config_names_the_fields_to_skip(self):
        from solrorbit.synthetic_data_generator.models import MappingGenerationValuesConfig
        assert MappingGenerationValuesConfig(skip_fields=["a_b.c"]).skip_fields == ["a_b.c"]
        with pytest.raises(ValueError):
            MappingGenerationValuesConfig(skip_fields=["no good"])


class TestOtherSchemas:
    def test_the_schema_object_is_accepted_as_create_workload_writes_it(self):
        wrapped = json.load(open(GEONAMES))
        assert mappings_from_solr_schema(wrapped["schema"]) == mappings_from_solr_schema(wrapped)

    def test_a_multi_valued_field_is_a_list(self):
        schema = _schema([{"name": "tags", "type": "string", "multiValued": True}],
                         [{"name": "string", "class": "solr.StrField"}])
        documents = _documents(schema, 30)
        assert all(isinstance(d["tags"], list) and 1 <= len(d["tags"]) <= 3 for d in documents)

    def test_a_field_copied_into_a_single_valued_field_holds_one_value(self):
        schema = _schema([{"name": "title", "type": "text"}, {"name": "title_raw", "type": "string"},
                          {"name": "body", "type": "text"}],
                         [{"name": "string", "class": "solr.StrField"},
                          {"name": "text", "class": "solr.TextField", "multiValued": True}],
                         copyFields=[{"source": "title", "dest": "title_raw"}])
        documents = _documents(schema, 30)
        assert all(isinstance(d["title"], str) for d in documents)
        assert all(isinstance(d["body"], list) for d in documents)

    def test_a_date_is_a_full_instant_in_utc(self):
        schema = _schema([{"name": "created", "type": "pdate"}], [{"name": "pdate", "class": "solr.DatePointField"}])
        assert re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z", _documents(schema, 1)[0]["created"])

    def test_the_shipped_config_leaves_a_solr_date_a_full_instant(self):
        import yaml
        with open(os.path.join(os.path.dirname(helpers.__file__), "..", "resources", "sdg-config.yml"), encoding="utf-8") as f:
            shipped = yaml.safe_load(f)
        schema = _schema([{"name": "created", "type": "pdate"}], [{"name": "pdate", "class": "solr.DatePointField"}])
        generators = MappingConverter(mapping_generation_values=shipped["MappingGenerationValues"], seed=7).transform_mapping_to_generators(
            mappings_from_solr_schema(schema))
        value = MappingConverter.generate_synthetic_document(generators)["created"]
        assert re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z", value), value

    def test_a_dense_vector_has_the_dimension_the_type_declares(self):
        schema = _schema([{"name": "vec", "type": "knn"}],
                         [{"name": "knn", "class": "solr.DenseVectorField", "vectorDimension": 4, "similarityFunction": "cosine"}])
        assert len(_documents(schema, 1)[0]["vec"]) == 4

    def test_a_numeric_unique_key_gets_unique_integers_the_type_can_hold(self):
        for solr_class, limit in (("LongPointField", 2 ** 63), ("IntPointField", 2 ** 31), ("DoublePointField", 2 ** 53),
                                  ("FloatPointField", 2 ** 24)):
            schema = _schema([{"name": "id", "type": "t"}], [{"name": "t", "class": "solr." + solr_class}], uniqueKey="id")
            ids = [d["id"] for d in _documents(schema, 300)]
            assert all(isinstance(i, int) and 0 <= i < limit for i in ids), solr_class
            assert len(set(ids)) > 290, solr_class  # a float key holds 24 bits, so a few collisions are possible

    def test_a_unique_key_is_never_a_list(self):
        schema = _schema([{"name": "id", "type": "string"}], [{"name": "string", "class": "solr.StrField", "multiValued": True}],
                         uniqueKey="id")
        assert all(isinstance(d["id"], str) for d in _documents(schema, 10))

    def test_a_unique_key_that_cannot_be_generated_is_named_in_the_error(self):
        schema = _schema([{"name": "id", "type": "binary"}, {"name": "title", "type": "string"}],
                         [{"name": "binary", "class": "solr.BinaryField"}, {"name": "string", "class": "solr.StrField"}],
                         uniqueKey="id")
        with pytest.raises(exceptions.MappingsError, match=r"uniqueKey field \[id\]"):
            mappings_from_solr_schema(schema)

    def test_a_field_of_a_type_the_generator_does_not_know_is_left_out(self):
        schema = _schema([{"name": "blob", "type": "binary"}, {"name": "title", "type": "string"}],
                         [{"name": "binary", "class": "solr.BinaryField"}, {"name": "string", "class": "solr.StrField"}])
        assert list(_properties(schema)) == ["title"]

    def test_a_schema_without_fields_is_refused(self):
        for document in ({}, {"schema": {"name": "x"}}, {"mappings": {"properties": {}}}, []):
            with pytest.raises(exceptions.MappingsError):
                mappings_from_solr_schema(document)

    def test_a_schema_with_nothing_to_generate_is_refused(self):
        schema = _schema([{"name": "_version_", "type": "plong"}], [{"name": "plong", "class": "solr.LongPointField"}])
        with pytest.raises(exceptions.MappingsError):
            mappings_from_solr_schema(schema)


class TestCommandLine:
    def _parse(self, *args):
        return create_arg_parser().parse_args(["generate-data", "--total-size", "1", "--collection-name", "x", *args])

    def test_a_solr_schema_is_an_input(self):
        arguments = self._parse("--solr-schema", "schema.json")
        assert arguments.solr_schema == "schema.json" and arguments.opensearch_mappings is None

    def test_it_excludes_the_other_inputs(self):
        for other in (["--opensearch-mappings", "m.json"], ["--custom-module", "m.py"]):
            with pytest.raises(SystemExit):
                self._parse("--solr-schema", "schema.json", *other)



class TestSchemasTheGeneratorCannotFullyServe:
    def test_a_required_field_of_an_unknown_type_is_refused(self):
        schema = _schema([{"name": "id", "type": "string"}, {"name": "price", "type": "money", "required": True}],
                         [{"name": "string", "class": "solr.StrField"}, {"name": "money", "class": "solr.CurrencyFieldType"}],
                         uniqueKey="id")
        with pytest.raises(exceptions.MappingsError, match="price"):
            mappings_from_solr_schema(schema)

    def test_an_optional_field_of_an_unknown_type_is_left_out(self):
        schema = _schema([{"name": "id", "type": "string"}, {"name": "price", "type": "money"}],
                         [{"name": "string", "class": "solr.StrField"}, {"name": "money", "class": "solr.CurrencyFieldType"}],
                         uniqueKey="id")
        assert list(mappings_from_solr_schema(schema)["mappings"]["properties"]) == ["id"]

    def test_a_unique_key_the_generator_cannot_serve_is_refused(self):
        schema = _schema([{"name": "id", "type": "money"}, {"name": "t", "type": "string"}],
                         [{"name": "string", "class": "solr.StrField"}, {"name": "money", "class": "solr.CurrencyFieldType"}],
                         uniqueKey="id")
        with pytest.raises(exceptions.MappingsError, match="uniqueKey"):
            mappings_from_solr_schema(schema)

    def test_a_class_written_with_its_package_is_the_class(self):
        schema = _schema([{"name": "id", "type": "string"}, {"name": "n", "type": "full"}],
                         [{"name": "string", "class": "solr.StrField"}, {"name": "full", "class": "org.apache.solr.schema.StrField"}],
                         uniqueKey="id")
        assert set(mappings_from_solr_schema(schema)["mappings"]["properties"]) == {"id", "n"}
