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

"""Unit tests for solrorbit/conversion/schema.py"""

import unittest

from solrorbit.conversion.schema import (
    translate_opensearch_mapping,
    generate_schema_xml,
)


class TestTranslateOpenSearchMapping(unittest.TestCase):
    """Test OpenSearch to Solr mapping translation."""

    def test_simple_field_translation(self):
        """Test basic field type translation without multi-fields."""
        properties = {
            "title": {"type": "text"},
            "count": {"type": "integer"},
            "price": {"type": "double"},
        }

        field_defs, copy_fields = translate_opensearch_mapping(properties)

        # Check field definitions
        self.assertEqual("text_general", field_defs["title"]["type"])
        self.assertEqual("pint", field_defs["count"]["type"])
        self.assertEqual("pdouble", field_defs["price"]["type"])

        # No copy fields for simple fields
        self.assertEqual(0, len(copy_fields))

    def test_geo_point_becomes_location_rpt(self):
        field_defs, _copy_fields = translate_opensearch_mapping({"location": {"type": "geo_point"}})
        self.assertEqual("location_rpt", field_defs["location"]["type"])

    def test_geo_shape_is_the_point_type_by_default_and_the_geometry_type_when_asked(self):
        from solrorbit.conversion.schema import generate_schema_xml, set_shape_field_type
        mapping = {"shape": {"type": "geo_shape"}, "location": {"type": "geo_point"}}
        try:
            field_defs, _ = translate_opensearch_mapping(mapping)
            self.assertEqual("location_rpt", field_defs["shape"]["type"])
            self.assertNotIn("location_rptg", generate_schema_xml(field_defs))
            set_shape_field_type("rptg")
            field_defs, _ = translate_opensearch_mapping(mapping)
            self.assertEqual("location_rptg", field_defs["shape"]["type"])
            self.assertEqual("location_rpt", field_defs["location"]["type"])  # a point keeps the prefix-tree type
            xml = generate_schema_xml(field_defs)
            self.assertIn('<fieldType name="location_rptg" class="solr.RptWithGeometrySpatialField" spatialContextFactory="JTS"', xml)
            self.assertIn('<field name="shape" type="location_rptg"', xml)
            self.assertIn('validationRule="repairBuffer0"', xml)
            with self.assertRaises(ValueError):
                set_shape_field_type("geo3d")
        finally:
            set_shape_field_type("rpt")

    def test_half_float_becomes_pdouble(self):
        field_defs, _copy_fields = translate_opensearch_mapping({"tip_amount": {"type": "half_float"}})
        self.assertEqual("pdouble", field_defs["tip_amount"]["type"])

    def test_knn_vector_becomes_dense_vector_field(self):
        field_defs, _copy_fields = translate_opensearch_mapping({
            "passage_embedding": {
                "type": "knn_vector",
                "dimension": 768,
                "method": {"name": "hnsw", "space_type": "l2", "parameters": {"m": 16, "ef_construction": 100}},
            },
        })
        self.assertEqual("knn_vector_768_euclidean", field_defs["passage_embedding"]["type"])
        self.assertEqual(
            {
                "class": "solr.DenseVectorField",
                "vectorDimension": 768,
                "similarityFunction": "euclidean",
                "knnAlgorithm": "hnsw",
                "hnswMaxConnections": 16,
                "hnswBeamWidth": 100,
            },
            field_defs["passage_embedding"]["fieldType"],
        )

    def test_knn_vector_space_types_map_to_similarity_functions(self):
        for space, similarity in (("l2", "euclidean"), ("cosinesimil", "cosine"), ("innerproduct", "maximum_inner_product")):
            field_defs, _ = translate_opensearch_mapping(
                {"v": {"type": "knn_vector", "dimension": 4, "method": {"space_type": space}}})
            self.assertEqual(similarity, field_defs["v"]["fieldType"]["similarityFunction"], space)

    def test_knn_vector_without_a_matching_solr_form_keeps_the_fallback(self):
        for config in ({"type": "knn_vector"},
                       {"type": "knn_vector", "dimension": 4, "method": {"space_type": "hamming"}}):
            field_defs, _ = translate_opensearch_mapping({"v": config})
            self.assertEqual("string", field_defs["v"]["type"])
            self.assertNotIn("fieldType", field_defs["v"])

    def test_knn_vector_encoders_pick_the_quantized_field_types(self):
        method = lambda encoder=None: {"space_type": "l2", "parameters": ({"encoder": encoder} if encoder else {})}
        cases = (
            ({"method": method({"name": "sq", "parameters": {"bits": 7}})}, "solr.ScalarQuantizedDenseVectorField", 7, "hnsw"),
            ({"method": method({"name": "sq", "parameters": {"bits": 4}})}, "solr.ScalarQuantizedDenseVectorField", 4, "hnsw"),
            ({"method": method({"name": "sq", "parameters": {"bits": 2}})}, "solr.ScalarQuantizedDenseVectorField", 2, "hnsw"),
            ({"method": method({"name": "sq", "parameters": {"bits": 1}})}, "solr.BinaryQuantizedDenseVectorField", None, "hnsw"),
            ({"method": method(), "compression_level": "16x"}, "solr.ScalarQuantizedDenseVectorField", 2, "hnsw"),
            ({"method": method(), "compression_level": "4x"}, "solr.ScalarQuantizedDenseVectorField", 7, "hnsw"),
            ({"method": method(), "compression_level": "8x"}, "solr.ScalarQuantizedDenseVectorField", 4, "hnsw"),
            ({"method": method(), "mode": "on_disk"}, "solr.BinaryQuantizedDenseVectorField", None, "hnsw"),
            ({"method": method({"name": "flat"}), "mode": "on_disk"}, "solr.DenseVectorField", None, "flat"),
        )
        for config, field_class, bits, algorithm in cases:
            with self.subTest(config=config):
                field_defs, _ = translate_opensearch_mapping({"v": {"type": "knn_vector", "dimension": 4, **config}})
                definition = field_defs["v"]["fieldType"]
                self.assertEqual(field_class, definition["class"])
                self.assertEqual(bits, definition.get("bits"))
                self.assertEqual(algorithm, definition["knnAlgorithm"])

    def test_knn_vector_with_a_form_solr_lacks_keeps_the_fallback(self):
        for config in ({"method": {"space_type": "l2", "parameters": {"encoder": {"name": "sq", "parameters": {"bits": 3}}}}},
                       {"method": {"space_type": "l2"}, "compression_level": "64x"},
                       {"method": {"space_type": "l2"}, "data_type": "byte"},
                       {"method": {"space_type": "l2", "engine": "faiss"}},
                       {"method": {"space_type": "l2", "engine": "nmslib"}}):
            with self.subTest(config=config):
                field_defs, _ = translate_opensearch_mapping({"v": {"type": "knn_vector", "dimension": 4, **config}})
                self.assertEqual("string", field_defs["v"]["type"])

    def test_quantized_and_flat_types_do_not_share_a_type_name(self):
        names = set()
        for extra in ({}, {"compression_level": "4x"}, {"compression_level": "8x"}, {"compression_level": "16x"}, {"compression_level": "32x"}):
            field_defs, _ = translate_opensearch_mapping(
                {"v": {"type": "knn_vector", "dimension": 4, "method": {"space_type": "l2"}, **extra}})
            names.add(field_defs["v"]["type"])
        self.assertEqual(5, len(names))

    def test_schema_declares_each_dense_vector_type_once(self):
        mapping = {"type": "knn_vector", "dimension": 8, "method": {"space_type": "l2"}}
        field_defs, copy_fields = translate_opensearch_mapping({"a": dict(mapping), "b": dict(mapping)})
        schema_xml = generate_schema_xml(field_defs, copy_fields=copy_fields)
        self.assertEqual(1, schema_xml.count('<fieldType name="knn_vector_8_euclidean"'))
        self.assertIn('class="solr.DenseVectorField" vectorDimension="8" similarityFunction="euclidean"', schema_xml)
        self.assertIn('<field name="a" type="knn_vector_8_euclidean"', schema_xml)
        self.assertIn('<field name="b" type="knn_vector_8_euclidean"', schema_xml)

    def test_names_with_xml_markup_leave_the_schema_well_formed(self):
        from xml.etree import ElementTree
        field_defs = {'a&b': {"type": "string"}, 'c"d': {"type": "string"}, "e<f": {"type": "string"}}
        schema_xml = generate_schema_xml(field_defs, copy_fields=[('a&b', 'c"d')], unique_key="i<d")
        root = ElementTree.fromstring(schema_xml)
        self.assertEqual({'a&b', 'c"d', "e<f", "i<d"}, {f.get("name") for f in root.iter("field")} - {"_version_", "_root_", "_text_"})
        self.assertEqual([('a&b', 'c"d')], [(c.get("source"), c.get("dest")) for c in root.iter("copyField") if c.get("source") != "*"])
        self.assertEqual("i<d", root.find("uniqueKey").text)

    def test_keyword_field_has_docvalues(self):
        """Test that keyword fields get docValues=True."""
        properties = {
            "country_code": {"type": "keyword"},
        }

        field_defs, _copy_fields = translate_opensearch_mapping(properties)

        self.assertEqual("string", field_defs["country_code"]["type"])
        self.assertTrue(field_defs["country_code"]["docValues"])

    def test_multi_field_with_raw_suffix(self):
        """Test multi-field with .raw sub-field creates separate field and copyField."""
        properties = {
            "country_code": {
                "type": "text",
                "fields": {
                    "raw": {"type": "keyword"}
                }
            }
        }

        field_defs, copy_fields = translate_opensearch_mapping(properties)

        # Main field should be text_general
        self.assertEqual("text_general", field_defs["country_code"]["type"])

        # Sub-field should be created with underscore naming
        self.assertIn("country_code_raw", field_defs)
        self.assertEqual("string", field_defs["country_code_raw"]["type"])
        self.assertTrue(field_defs["country_code_raw"]["docValues"])

        # Should have one copyField directive
        self.assertEqual(1, len(copy_fields))
        self.assertEqual(("country_code", "country_code_raw"), copy_fields[0])

    def test_multi_field_with_keyword_suffix(self):
        """Test multi-field with .keyword sub-field."""
        properties = {
            "name": {
                "type": "text",
                "fields": {
                    "keyword": {"type": "keyword"}
                }
            }
        }

        field_defs, copy_fields = translate_opensearch_mapping(properties)

        # Sub-field should be created
        self.assertIn("name_keyword", field_defs)
        self.assertEqual("string", field_defs["name_keyword"]["type"])
        self.assertTrue(field_defs["name_keyword"]["docValues"])

        # Should have copyField directive
        self.assertEqual(1, len(copy_fields))
        self.assertEqual(("name", "name_keyword"), copy_fields[0])

    def test_multi_field_with_multiple_subfields(self):
        """Test field with multiple sub-fields."""
        properties = {
            "title": {
                "type": "text",
                "fields": {
                    "raw": {"type": "keyword"},
                    "sort": {"type": "keyword"}
                }
            }
        }

        field_defs, copy_fields = translate_opensearch_mapping(properties)

        # Main field
        self.assertEqual("text_general", field_defs["title"]["type"])

        # Both sub-fields should be created
        self.assertIn("title_raw", field_defs)
        self.assertIn("title_sort", field_defs)

        # Should have two copyField directives
        self.assertEqual(2, len(copy_fields))
        self.assertIn(("title", "title_raw"), copy_fields)
        self.assertIn(("title", "title_sort"), copy_fields)


class TestObjectMappings(unittest.TestCase):
    """An object is not a field; its leaves are (big5 declares agent, aws, cloud and the rest this way)."""

    MAPPING = {
        "@timestamp": {"type": "date"},
        "aws": {"properties": {"cloudwatch": {"properties": {"log_stream": {"type": "keyword", "ignore_above": 1024}}}}},
        "agent": {"type": "object", "properties": {"id": {"type": "keyword"}}},
        "log.file.path": {"type": "keyword"},
        "host": {"type": "object"},
        "message": {"type": "match_only_text"},
    }

    def test_the_leaves_of_an_object_are_fields_named_by_their_path(self):
        fields, _ = translate_opensearch_mapping(self.MAPPING)
        self.assertEqual("string", fields["aws_cloudwatch_log_stream"]["type"])
        self.assertTrue(fields["aws_cloudwatch_log_stream"]["docValues"])
        self.assertEqual("string", fields["agent_id"]["type"])
        self.assertEqual("string", fields["log_file_path"]["type"])

    def test_the_object_itself_is_not_a_field(self):
        fields, _ = translate_opensearch_mapping(self.MAPPING)
        for name in ("aws", "aws_cloudwatch", "agent"):
            self.assertNotIn(name, fields)

    def test_an_object_without_properties_is_one_dynamic_field(self):
        fields, _ = translate_opensearch_mapping(self.MAPPING)
        self.assertTrue(fields["host_*"]["dynamic"])
        self.assertNotIn("host", fields)
        schema = generate_schema_xml(fields)
        self.assertIn('<dynamicField name="host_*" type="string"', schema)
        self.assertNotIn('<field name="host_*"', schema)

    def test_match_only_text_is_analysed_text(self):
        fields, _ = translate_opensearch_mapping(self.MAPPING)
        self.assertEqual("text_general", fields["message"]["type"])

    def test_a_multi_field_inside_an_object_keeps_its_path(self):
        fields, copies = translate_opensearch_mapping(
            {"geo": {"properties": {"name": {"type": "text", "fields": {"raw": {"type": "keyword"}}}}}})
        self.assertIn("geo_name_raw", fields)
        self.assertIn(("geo_name", "geo_name_raw"), copies)


class TestMultiValuedFields(unittest.TestCase):
    """A mapping never says that a field holds arrays; the fields that do are named by the caller."""

    MAPPING = {"tags": {"type": "keyword"}, "process": {"properties": {"name": {"type": "keyword"}}}}

    def test_only_the_named_field_is_multivalued(self):
        fields, _ = translate_opensearch_mapping(self.MAPPING, multi_valued=("tags",))
        self.assertTrue(fields["tags"]["multiValued"])
        self.assertNotIn("multiValued", fields["process_name"])

    def test_the_name_is_the_flattened_name_of_a_leaf(self):
        fields, _ = translate_opensearch_mapping(self.MAPPING, multi_valued=("process_name",))
        self.assertTrue(fields["process_name"]["multiValued"])
        self.assertNotIn("multiValued", fields["tags"])

    def test_the_schema_says_so(self):
        fields, _ = translate_opensearch_mapping(self.MAPPING, multi_valued=("tags",))
        schema = generate_schema_xml(fields)
        self.assertRegex(schema, r'<field name="tags" [^>]*multiValued="true"')
        self.assertNotRegex(schema, r'<field name="process_name" [^>]*multiValued')


class TestGenerateSchemaXML(unittest.TestCase):
    """Test schema.xml generation."""

    def test_the_schema_is_named_after_the_collection_when_one_is_given(self):
        fields = {"title": {"type": "text_general", "indexed": True, "stored": True}}
        self.assertIn('<schema name="geonames" version="1.6">', generate_schema_xml(fields, name="geonames"))
        self.assertIn('<schema name="auto-generated" version="1.6">', generate_schema_xml(fields))

    def test_a_name_with_xml_characters_leaves_the_schema_well_formed(self):
        import xml.etree.ElementTree as ET
        fields = {"title": {"type": "text_general", "indexed": True, "stored": True}}
        root = ET.fromstring(generate_schema_xml(fields, name='a&b"c'))
        self.assertEqual('a&b"c', root.get("name"))

    def test_simple_schema_generation(self):
        """Test basic schema generation without multi-fields."""
        field_defs = {
            "title": {"type": "text_general", "indexed": True, "stored": True},
            "count": {"type": "pint", "indexed": True, "stored": True},
        }

        schema_xml = generate_schema_xml(field_defs)

        # Check that fields are present
        self.assertIn('<field name="title" type="text_general"', schema_xml)
        self.assertIn('<field name="count" type="pint"', schema_xml)

        # Check required SolrCloud fields
        self.assertIn('<field name="id"', schema_xml)
        self.assertIn('<field name="_version_"', schema_xml)

    def test_schema_with_copyfields(self):
        """Test schema generation with copyField directives."""
        field_defs = {
            "country_code": {"type": "text_general", "indexed": True, "stored": True},
            "country_code_raw": {"type": "string", "indexed": True, "stored": True, "docValues": True},
        }
        copy_fields = [("country_code", "country_code_raw")]

        schema_xml = generate_schema_xml(field_defs, copy_fields=copy_fields)

        # Check that both fields are present
        self.assertIn('<field name="country_code" type="text_general"', schema_xml)
        self.assertIn('<field name="country_code_raw" type="string"', schema_xml)

        # Check that copyField directive is present
        self.assertIn('<copyField source="country_code" dest="country_code_raw"', schema_xml)

    def test_schema_with_multiple_copyfields(self):
        """Test schema generation with multiple copyField directives."""
        field_defs = {
            "title": {"type": "text_general", "indexed": True, "stored": True},
            "title_raw": {"type": "string", "indexed": True, "stored": True, "docValues": True},
            "title_sort": {"type": "string", "indexed": True, "stored": True, "docValues": True},
        }
        copy_fields = [
            ("title", "title_raw"),
            ("title", "title_sort"),
        ]

        schema_xml = generate_schema_xml(field_defs, copy_fields=copy_fields)

        # Check that all copyField directives are present
        self.assertIn('<copyField source="title" dest="title_raw"', schema_xml)
        self.assertIn('<copyField source="title" dest="title_sort"', schema_xml)

    def test_docvalues_attribute_in_schema(self):
        """Test that docValues attribute is properly rendered."""
        field_defs = {
            "name_keyword": {"type": "string", "indexed": True, "stored": True, "docValues": True},
        }

        schema_xml = generate_schema_xml(field_defs)

        self.assertIn('docValues="true"', schema_xml)


if __name__ == "__main__":
    unittest.main()


class TestDocumentsWithoutAValueSortLast(unittest.TestCase):
    """OpenSearch sorts a document that has no value last in both directions; Solr does the same for a type that says sortMissingLast
    (measured on Solr 10.1.0 with a point type: a document without a value comes last, ascending and descending)."""

    def test_every_type_that_can_be_sorted_says_sort_missing_last(self):
        import re
        xml = generate_schema_xml({"n": {"type": "pint", "indexed": True, "stored": True}})
        for name in ("string", "boolean", "pint", "plong", "pfloat", "pdouble", "pdate"):
            line = re.search(r'<fieldType name="%s"[^>]*>' % name, xml).group(0)
            self.assertIn('sortMissingLast="true"', line, name)

    def test_a_text_type_does_not(self):
        import re
        xml = generate_schema_xml({"t": {"type": "text_general", "indexed": True, "stored": True}})
        self.assertNotIn("sortMissingLast", re.search(r'<fieldType name="text_general"[^>]*>', xml).group(0))


class TestNestedField(unittest.TestCase):
    """A nested field's objects are child documents, which Solr names by the leaf: `answers.date` is the child's `date`."""

    MAPPING = {"user": {"type": "keyword"}, "tag": {"type": "keyword"},
               "answers": {"type": "nested", "properties": {"user": {"type": "keyword"}, "date": {"type": "date"}}}}

    def test_the_leaves_are_fields_under_their_own_names_and_the_path_is_marked(self):
        fields, _ = translate_opensearch_mapping(self.MAPPING)
        self.assertEqual("pdate", fields["date"]["type"])
        self.assertEqual("string", fields["user"]["type"])
        self.assertEqual("_nest_path_", fields["_nest_path_"]["type"])
        self.assertNotIn("answers_date", fields)

    def test_the_name_of_the_nested_field_holds_nothing(self):
        # a question with no answer has `"answers": []`, which Solr reads as a field of that name
        fields, _ = translate_opensearch_mapping(self.MAPPING)
        self.assertEqual({"type": "ignored", "indexed": False, "stored": False, "multiValued": True}, fields["answers"])

    def test_the_schema_declares_the_types_that_the_fields_name(self):
        fields, _ = translate_opensearch_mapping(self.MAPPING)
        xml = generate_schema_xml(fields)
        self.assertIn('<fieldType name="_nest_path_" class="solr.NestPathField" />', xml)
        self.assertIn('<fieldType name="ignored"', xml)

    def test_a_schema_without_a_nested_field_declares_neither(self):
        fields, _ = translate_opensearch_mapping({"user": {"type": "keyword"}})
        xml = generate_schema_xml(fields)
        self.assertNotIn("_nest_path_", xml)
        self.assertNotIn('name="ignored"', xml)

    def test_a_leaf_that_the_parent_declares_differently_is_refused(self):
        mapping = {"date": {"type": "keyword"}, "answers": {"type": "nested", "properties": {"date": {"type": "date"}}}}
        with self.assertRaises(ValueError):
            translate_opensearch_mapping(mapping)

    def test_a_leaf_that_the_parent_declares_the_same_way_is_one_field(self):
        fields, _ = translate_opensearch_mapping(self.MAPPING)
        self.assertEqual(1, [name for name in fields].count("user"))


class TestLicenceHeaderOfTheGeneratedFiles(unittest.TestCase):
    """The workloads repository is an Apache Software Foundation project: schema.xml and solrconfig.xml carry the full header."""

    def test_the_schema_and_the_solrconfig_carry_the_apache_licence_header(self):
        import os
        import xml.etree.ElementTree as ET
        from solrorbit.conversion.schema import create_configset_from_schema, cleanup_configset
        schema = generate_schema_xml({"title": {"type": "text_general"}})
        path = create_configset_from_schema(schema, "licence_header_probe")
        try:
            for name in ("schema.xml", "solrconfig.xml"):
                text = open(os.path.join(path, name), encoding="utf-8").read()
                self.assertIn("Licensed to the Apache Software Foundation (ASF) under one or more", text, name)
                self.assertIn("limitations under the License.", text, name)
                self.assertLess(text.index("Licensed to the Apache"), text.index("<schema" if name == "schema.xml" else "<config"), name)
                ET.fromstring(text.encode("utf-8"))
            self.assertNotIn("AUTO-GENERATED", schema)
        finally:
            cleanup_configset(path)

