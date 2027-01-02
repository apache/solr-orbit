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

"""
OpenSearch Mappings to Solr Schema Translation

IMPORTANT: This module is ONLY used when converting OpenSearch workloads.
Native Solr workloads should not use this module - they provide their own
schema.xml files in configsets.

This translator handles basic field type mappings and multi-field patterns.
For production benchmarks, always create proper Solr configsets with schema.xml
tailored to your use case.

Translation Limitations:
- Not all OpenSearch types have direct Solr equivalents
- Complex features (nested objects) are not fully supported
- Analyzer configurations are simplified
- Date formats may need manual adjustment

Multi-Field Handling:
OpenSearch workloads often use multi-field patterns where a text field has
keyword sub-fields for exact matching:

  OpenSearch mapping:
    "country_code": {
      "type": "text",
      "fields": {
        "raw": {"type": "keyword"}
      }
    }

  Generated Solr schema:
    <field name="country_code" type="text_general" ... />
    <field name="country_code_raw" type="string" docValues="true" ... />
    <copyField source="country_code" dest="country_code_raw" />

Field names are converted using underscore convention (country_code.raw → country_code_raw).
Query translation automatically handles this mapping so workloads work transparently.

Supported sub-field patterns: .raw, .keyword, .sort (all mapped to underscore equivalents).
"""

import logging
import os
import tempfile
import shutil
from typing import Dict, Any, Optional
from xml.sax.saxutils import escape, quoteattr
from .textfiles import write_text

from .state import conversion_setup

logger = logging.getLogger(__name__)


# OpenSearch type → Solr type mapping
# Note: This is a best-effort mapping for common cases
OPENSEARCH_TO_SOLR_TYPES = {
    # Numeric types
    "scaled_float": "pdouble",      # Note: loses scaling_factor precision control
    "half_float": "pdouble",        # Solr has no half-precision type
    "float": "pfloat",
    "double": "pdouble",
    "byte": "pint",
    "short": "pint",
    "integer": "pint",
    "long": "plong",

    # String types
    "keyword": "string",            # Exact match, no analysis
    "text": "text_general",         # Analyzed text
    # match_only_text is analysed text like text, kept without the data scoring needs; as a string the
    # whole value would be one term and a search for a word in it would find nothing
    "match_only_text": "text_general",

    # Other types
    "boolean": "boolean",
    "date": "pdate",
    "binary": "binary",

    # Spatial
    "geo_point": "location_rpt",    # where no polygon or geohash grid needs it: location_ll (LatLonPointSpatialField)
    "geo_shape": "location_rpt",    # a shape given as WKT; the query side reads polygons with JTS when the workload has one
}

# The field type a ``geo_shape`` field is written as. ``rpt``: the prefix-tree type of a point, whose grid cells answer with a
# superset for a line or a polygon (detail follows ``distErrPct`` x the shape's own size). ``rptg``: the same grid, with the geometry
# kept in doc values and checked, so the answer is exact; it reads that geometry through Spatial4j's JTS codec, which a JTS newer
# than 1.18.0 does not match (Spatial4j 0.8, the version Solr 10 ships, implements ``InStream.read`` as ``void``).
SHAPE_FIELD_TYPES = {"rpt": "location_rpt", "rptg": "location_rptg"}
shape_type = SHAPE_FIELD_TYPES["rpt"]



ASF_PY_LICENSE = """# Licensed to the Apache Software Foundation (ASF) under one or more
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
"""

ASF_XML_LICENSE = """<!--
  Licensed to the Apache Software Foundation (ASF) under one or more
  contributor license agreements. See the NOTICE file distributed with
  this work for additional information regarding copyright ownership.
  The ASF licenses this file to You under the Apache License, Version 2.0
  (the "License"); you may not use this file except in compliance with
  the License. You may obtain a copy of the License at

      http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
-->"""

def set_shape_field_type(name: str) -> None:
    """Choose the field type of every ``geo_shape`` field: a key of ``SHAPE_FIELD_TYPES``."""
    global shape_type
    if name not in SHAPE_FIELD_TYPES:
        raise ValueError(f"shape field type must be one of {sorted(SHAPE_FIELD_TYPES)}, not {name!r}")
    shape_type = SHAPE_FIELD_TYPES[name]


def _xml_attr(value) -> str:
    """``value`` as the inside of a double-quoted XML attribute: a name with ``&``, ``<`` or ``"`` must not end the attribute or the file."""
    return escape(str(value), {'"': "&quot;"})


def _xml_text(value) -> str:
    """``value`` as XML character data."""
    return escape(str(value))


# The field Solr fills with the path of a child document (`/answers#0`), and the type that does it.
NEST_PATH_FIELD = "_nest_path_"
# The type of a field that holds nothing: the name of a nested field, whose objects are children.
IGNORED_TYPE = "ignored"


# A numeric range field is Solr's range field type of the same number kind: one field, indexed as the Lucene range that OpenSearch
# indexes. Solr reads a value as ``[low TO high]``; the update chain of the config set writes it from a document's two bounds.
NATIVE_RANGE_FIELD_TYPES = {
    "integer_range": ("irange", "solr.IntRangeField"),
    "long_range": ("lrange", "solr.LongRangeField"),
    "float_range": ("frange", "solr.FloatRangeField"),
    "double_range": ("drange", "solr.DoubleRangeField"),
}
# A date range is flattened by the document handler into ``<field>_gte`` and ``<field>_lte``, two dates.
RANGE_FIELD_TYPES = {
    "date_range": "pdate",
}


def _switch_off_structures(solr_field: Dict[str, Any], mapping: Dict[str, Any]) -> None:
    """Leave out of a field the index, doc values and norms that its mapping switches off; ``match_only_text`` has no norms."""
    if mapping.get("index") is False:
        solr_field["indexed"] = False
    if mapping.get("doc_values") is False:
        solr_field["docValues"] = False
    if mapping.get("norms") is False or mapping.get("type") == "match_only_text":
        solr_field["omitNorms"] = True


def range_field_names(properties: Dict[str, Any], _path_prefix: str = "") -> Dict[str, str]:
    """The range fields of a mapping and their types, named as the schema spells them (an object's leaves are named by their path)."""
    found = {}
    for field_name, field_config in properties.items():
        if not isinstance(field_config, dict):
            continue
        name = f"{_path_prefix}{str(field_name).replace('.', '_')}"
        kind = field_config.get("type")
        if kind in NATIVE_RANGE_FIELD_TYPES or kind in RANGE_FIELD_TYPES:
            found[name] = kind
        elif isinstance(field_config.get("properties"), dict):
            found.update(range_field_names(field_config["properties"], f"{name}_"))
    return found




# OpenSearch k-NN space types that Lucene's HNSW also scores. The others (l1, linf, hamming) have no
# DenseVectorField similarity function, so such a field stays unsupported rather than being scored differently.
# innerproduct is the maximum inner product of Lucene, which scores vectors of any length; Solr's dot_product is
# Lucene's DOT_PRODUCT, which its Reference Guide restricts to vectors of unit length (the guide lists only
# euclidean, dot_product and cosine, but DenseVectorField reads the name with VectorSimilarityFunction.valueOf).
_KNN_SPACE_TO_SIMILARITY = {
    "l2": "euclidean",
    "cosinesimil": "cosine",
    "innerproduct": "maximum_inner_product",
}

# The bits of OpenSearch's Lucene "sq" encoder that Solr stores as well: 7, 4 and 2 bits by ScalarQuantizedDenseVectorField,
# 1 bit by BinaryQuantizedDenseVectorField. (Solr 10.1.0 documents 4 and 7; the field passes `bits` to Lucene 10.4.0's
# ScalarEncoding, which has a 2 bit form, and a schema with bits="2" was loaded, indexed and searched on 10.1.0.)
_KNN_COMPRESSION_BITS = {"4x": 7, "8x": 4, "16x": 2, "32x": 1}


def _dense_vector_type(field_name: str, field_config: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """
    Translate a ``knn_vector`` mapping to the definition of a ``solr.DenseVectorField`` field type.

    Returns None when Solr has no equivalent (no ``dimension``, or a space type Lucene does not score),
    so the caller keeps its fall-back and warning.
    """
    dimension = field_config.get("dimension")
    method = field_config.get("method") or {}
    space = method.get("space_type", "l2")
    similarity = _KNN_SPACE_TO_SIMILARITY.get(space)
    if not isinstance(dimension, int) or similarity is None:
        logger.warning(
            f"Field '{field_name}' is a knn_vector with dimension {dimension!r} and space_type {space!r}, "
            f"which DenseVectorField cannot score the same way"
        )
        return None

    if method.get("engine") in ("faiss", "nmslib"):
        logger.warning(
            f"Field '{field_name}' is a knn_vector of the {method['engine']} engine, a native library of the OpenSearch k-NN "
            f"plugin; Solr's vectors are Lucene's, which only the lucene engine of OpenSearch shares"
        )
        return None
    parameters = method.get("parameters") or {}
    encoder = parameters.get("encoder") or {}
    bits = (encoder.get("parameters") or {}).get("bits") if encoder.get("name") == "sq" else None
    if bits is None and encoder.get("name") != "flat":
        # on_disk mode without a level compresses 32 times
        level = field_config.get("compression_level") or ("32x" if field_config.get("mode") == "on_disk" else None)
        bits = _KNN_COMPRESSION_BITS.get(str(level))
    level_known = bits is not None or not field_config.get("compression_level") or encoder.get("name") == "flat"
    if bits not in (None, 1, 2, 4, 7) or not level_known or field_config.get("data_type", "float") != "float":
        logger.warning(
            f"Field '{field_name}' is a knn_vector with {bits!r} bit quantization and data_type "
            f"{field_config.get('data_type', 'float')!r}, which has no Solr field type"
        )
        return None

    definition = {
        "class": {None: "solr.DenseVectorField", 1: "solr.BinaryQuantizedDenseVectorField"}.get(
            bits, "solr.ScalarQuantizedDenseVectorField"),
        "vectorDimension": dimension,
        "similarityFunction": similarity,
        "knnAlgorithm": "flat" if encoder.get("name") == "flat" else "hnsw",
    }
    if bits in (2, 4, 7):
        definition["bits"] = bits
    if "m" in parameters:
        definition["hnswMaxConnections"] = parameters["m"]
    if "ef_construction" in parameters:
        definition["hnswBeamWidth"] = parameters["ef_construction"]
    return definition


def _dense_vector_type_name(definition: Dict[str, Any]) -> str:
    kind = {"solr.DenseVectorField": "", "solr.BinaryQuantizedDenseVectorField": "_binary"}.get(
        definition["class"], f"_sq{definition.get('bits')}")
    flat = "_flat" if definition["knnAlgorithm"] == "flat" else ""
    return f"knn_vector_{definition['vectorDimension']}_{definition['similarityFunction']}{kind}{flat}"


def translate_opensearch_mapping(properties: Dict[str, Any], _path_prefix: str = "",
                                 multi_valued=()) -> tuple[Dict[str, Dict[str, Any]], list[tuple[str, str]]]:
    """
    Translate OpenSearch field mappings to Solr field definitions.

    An object (an entry with its own ``properties``) is not a field: its leaves are, named by their path with
    underscores (``aws`` > ``cloudwatch`` > ``log_stream`` is ``aws_cloudwatch_log_stream``), as a document flattened
    the same way names them. An object with no ``properties`` takes any sub-field in OpenSearch; Solr needs a
    declaration, so one dynamic field (``host_*``) stands for it.

    Args:
        properties: The "properties" dict from OpenSearch index.json mappings
        _path_prefix: The path of the object being translated, for the recursion
        multi_valued: Names (flattened, as they appear in the schema) of fields whose documents carry arrays. A mapping
            never says so, since every OpenSearch field may hold several values; Solr refuses a second value in a
            field that is not ``multiValued``, and cannot sort on one that is, so only a named field is declared.

    Returns:
        Tuple of (field_defs, copy_fields) where:
        - field_defs: Dict of field_name → solr_field_config
        - copy_fields: List of (source, dest) tuples for copyField directives

    Raises:
        ValueError: If a field type cannot be translated
    """
    solr_fields = {}
    copy_fields = []

    for field_name, field_config in properties.items():
        os_type = field_config.get("type")
        field_name = f"{_path_prefix}{str(field_name).replace('.', '_')}"

        if os_type in ("object", None) and isinstance(field_config.get("properties"), dict):
            leaf_fields, leaf_copies = translate_opensearch_mapping(field_config["properties"], f"{field_name}_", multi_valued)
            solr_fields.update(leaf_fields)
            copy_fields.extend(leaf_copies)
            continue

        if os_type == "nested" and isinstance(field_config.get("properties"), dict):
            # A nested field's objects are child documents, and Solr names a child's field by its leaf (`date`, not
            # `answers.date`) in the one namespace of the collection, so the leaves are declared under their own
            # names and `_nest_path_` marks which documents are children. Two fields of that name with different
            # definitions cannot share a Solr field, and the schema would be wrong for one of them.
            leaf_fields, leaf_copies = translate_opensearch_mapping(field_config["properties"], "", multi_valued)
            for leaf, leaf_def in leaf_fields.items():
                if leaf in solr_fields and solr_fields[leaf] != leaf_def:
                    raise ValueError(f"Nested field '{field_name}' has a leaf '{leaf}' that the document declares "
                                     f"differently: both would be one Solr field")
            solr_fields.update(leaf_fields)
            copy_fields.extend(leaf_copies)
            solr_fields[NEST_PATH_FIELD] = {"type": NEST_PATH_FIELD, "indexed": True, "stored": True}
            # A question with no answers carries `"answers": []`, which Solr reads as a field of that name with no value and refuses
            # when the schema has none. Its objects are children, so the field itself holds nothing.
            solr_fields[field_name] = {"type": IGNORED_TYPE, "indexed": False, "stored": False, "multiValued": True}
            continue

        if os_type == "object":
            solr_fields[f"{field_name}_*"] = {"type": "string", "indexed": True, "stored": True, "docValues": True,
                                              "dynamic": True}
            continue

        if not os_type:
            logger.warning(f"Field '{field_name}' has no type, skipping")
            continue

        if os_type in NATIVE_RANGE_FIELD_TYPES:
            type_name, type_class = NATIVE_RANGE_FIELD_TYPES[os_type]
            solr_fields[field_name] = {"type": type_name, "fieldType": {"class": type_class, "numDimensions": "1"},
                                       "indexed": True, "stored": True}
            continue

        if os_type in RANGE_FIELD_TYPES:
            for bound in ("gte", "lte"):
                solr_fields[f"{field_name}_{bound}"] = {"type": RANGE_FIELD_TYPES[os_type], "indexed": True, "stored": True}
            continue

        # Translate main field
        solr_type = OPENSEARCH_TO_SOLR_TYPES.get(os_type)
        vector_type = _dense_vector_type(field_name, field_config) if os_type == "knn_vector" else None
        if vector_type:
            solr_type = _dense_vector_type_name(vector_type)
        if os_type == "geo_shape":
            solr_type = shape_type
        # a point that no polygon and no geohash grid asks for is Lucene's LatLonPoint with doc values, as OpenSearch's geo_point is
        if os_type == "geo_point" and not conversion_setup["geo_rpt"]:
            solr_type = "location_ll"
        if not solr_type:
            logger.warning(
                f"Field '{field_name}' has unsupported type '{os_type}', "
                f"falling back to 'string'"
            )
            solr_type = "string"

        # Build Solr field config
        solr_field = {
            "type": solr_type,
            "indexed": True,
            "stored": True,
        }

        if vector_type:
            solr_field["fieldType"] = vector_type

        # Add docValues for keyword fields (efficient for sorting/faceting)
        if os_type == "keyword":
            solr_field["docValues"] = True

        # Handle date format
        if os_type == "date":
            # OpenSearch: "format": "yyyy-MM-dd HH:mm:ss"
            # Solr: Uses ISO8601 by default, custom formats need DatePointField config
            os_format = field_config.get("format")
            if os_format and os_format != "strict_date_optional_time||epoch_millis":
                logger.warning(
                    f"Field '{field_name}' has custom date format '{os_format}'. "
                    f"Solr will use ISO8601 format. Manual schema adjustment may be needed."
                )

        if field_name in multi_valued:
            solr_field["multiValued"] = True

        _switch_off_structures(solr_field, field_config)
        solr_fields[field_name] = solr_field

        # Handle multi-fields (OpenSearch sub-fields like .raw, .keyword, .sort)
        # Example: {"country_code": {"type": "text", "fields": {"raw": {"type": "keyword"}}}}
        multi_fields = field_config.get("fields", {})
        for sub_field_name, sub_field_config in multi_fields.items():
            sub_type = sub_field_config.get("type")
            if not sub_type:
                continue

            # Create Solr field name using underscore convention
            # OpenSearch: country_code.raw → Solr: country_code_raw
            solr_sub_field_name = f"{field_name}_{sub_field_name}"

            # Translate sub-field type
            sub_solr_type = OPENSEARCH_TO_SOLR_TYPES.get(sub_type, "string")

            # Build sub-field config
            # an OpenSearch sub-field is no part of the document a request gets back: not stored, and not returned by fl=*
            sub_field_def = {
                "type": sub_solr_type,
                "indexed": True,
                "stored": False,
                "useDocValuesAsStored": False,
            }

            # Keyword sub-fields (for exact matching, sorting) need docValues
            if sub_type == "keyword":
                sub_field_def["docValues"] = True

            _switch_off_structures(sub_field_def, sub_field_config)
            solr_fields[solr_sub_field_name] = sub_field_def

            # Add copyField directive from main field to sub-field
            copy_fields.append((field_name, solr_sub_field_name))

            logger.info(
                f"Multi-field detected: {field_name}.{sub_field_name} → "
                f"{solr_sub_field_name} (type: {sub_solr_type})"
            )

    return solr_fields, copy_fields


def generate_schema_xml(field_defs: Dict[str, Dict[str, Any]],
                        copy_fields: Optional[list[tuple[str, str]]] = None,
                        unique_key: str = "id",
                        name: str = "auto-generated") -> str:
    """
    Generate a Solr schema.xml from field definitions.

    Args:
        field_defs: Field definitions from translate_opensearch_mapping()
        copy_fields: List of (source, dest) tuples for copyField directives
        unique_key: Name of the unique key field (default: "id")
        name: Name of the schema (the collection's name, as a hand-written schema names it)

    Returns:
        Complete schema.xml content as string
    """
    if copy_fields is None:
        copy_fields = []

    # Build field definitions XML
    fields_xml = []

    # Add required fields for SolrCloud
    fields_xml.append('  <!-- Required fields for SolrCloud -->')
    fields_xml.append(f'  <field name="{_xml_attr(unique_key)}" type="string" indexed="true" stored="true" required="true" />')
    fields_xml.append('  <field name="_version_" type="plong" indexed="true" stored="false" docValues="true" />')
    # only a document with children needs the root field; with it Solr indexes the id of every document a second time
    if NEST_PATH_FIELD in field_defs:
        fields_xml.append('  <field name="_root_" type="string" indexed="true" stored="false" docValues="false" />')
    fields_xml.append('  <field name="_text_" type="text_general" indexed="true" stored="false" multiValued="true" />')
    fields_xml.append('')
    fields_xml.append('  <!-- Workload fields (auto-generated from OpenSearch mappings) -->')

    # Field types that fields bring with them: dense vectors, one per distinct dimension and similarity function, and ranges
    vector_types_xml, range_types_xml = [], []
    emitted = set()
    for field_config in field_defs.values():
        definition = field_config.get("fieldType")
        if not definition:
            continue
        type_name = field_config["type"]
        if type_name in emitted:
            continue
        emitted.add(type_name)
        attrs = " ".join(f'{_xml_attr(key)}="{_xml_attr(value)}"' for key, value in definition.items())
        section = range_types_xml if (type_name, definition["class"]) in NATIVE_RANGE_FIELD_TYPES.values() else vector_types_xml
        section.append(f'  <fieldType name="{_xml_attr(type_name)}" {attrs} />')

    # Add workload fields
    for field_name, field_config in field_defs.items():
        # Skip if it's the unique key (already added)
        if field_name == unique_key:
            continue

        field_type = field_config["type"]
        indexed = str(field_config.get("indexed", True)).lower()
        stored = str(field_config.get("stored", True)).lower()
        doc_values = field_config.get("docValues")

        attrs = [
            f'name="{_xml_attr(field_name)}"',
            f'type="{_xml_attr(field_type)}"',
            f'indexed="{indexed}"',
            f'stored="{stored}"',
        ]

        if doc_values is not None:
            attrs.append(f'docValues="{str(doc_values).lower()}"')

        if field_config.get("useDocValuesAsStored") is False:
            attrs.append('useDocValuesAsStored="false"')

        if field_config.get("omitNorms"):
            attrs.append('omitNorms="true"')

        if field_config.get("multiValued"):
            attrs.append('multiValued="true"')

        element = "dynamicField" if field_config.get("dynamic") else "field"
        fields_xml.append(f'  <{element} {" ".join(attrs)} />')

    # Build copyField directives XML
    copy_fields_xml = []
    if copy_fields:
        copy_fields_xml.append('')
        copy_fields_xml.append('  <!-- Multi-field copyField directives (OpenSearch → Solr translation) -->')
        for source, dest in copy_fields:
            copy_fields_xml.append(f'  <copyField source="{_xml_attr(source)}" dest="{_xml_attr(dest)}" />')

    # The type of the field Solr writes a child document's path into, only when a mapping has a nested field
    nest_path_type_xml = ""
    if NEST_PATH_FIELD in field_defs:
        nest_path_type_xml = (f'  <!-- Path of a child document: marks a nested field\'s objects, which Solr indexes as documents -->\n'
                              f'  <fieldType name="{NEST_PATH_FIELD}" class="solr.NestPathField" />\n\n')

    if any(config.get("type") == IGNORED_TYPE for config in field_defs.values()):
        nest_path_type_xml += (f'  <!-- A field that keeps nothing: the name of a nested field, whose objects are children -->\n'
                               f'  <fieldType name="{IGNORED_TYPE}" class="solr.StrField" indexed="false" stored="false" '
                               f'docValues="false" multiValued="true" />\n\n')

    range_section = "\n".join(["  <!-- Ranges (from the range field types) -->"] + range_types_xml + ["", ""]) if range_types_xml else ""

    # Complete schema XML
    rptg_xml = ""
    if any(config["type"] == SHAPE_FIELD_TYPES["rptg"] for config in field_defs.values()):
        # The geometry is kept in doc values and checked, so the grid is only for speed: the type's own default distErrPct is 0.15.
        rptg_xml = ('\n  <!-- Spatial: a shape, checked against its stored geometry; needs JTS 1.18.0 or older with Spatial4j 0.8 -->\n'
                    '  <fieldType name="location_rptg" class="solr.RptWithGeometrySpatialField" spatialContextFactory="JTS" validationRule="repairBuffer0"\n'
                    '             geo="true" maxDistErr="0.001" distanceUnits="kilometers" />\n')

    schema_xml = f"""<?xml version="1.0" encoding="UTF-8" ?>
{ASF_XML_LICENSE}
<!-- The schema of the collection, translated from the OpenSearch mapping of the workload by solr-orbit convert-workload. -->
<schema name={quoteattr(name)} version="1.6">
  <!-- Field Types -->

  <!-- String: exact match, no tokenization -->
  <fieldType name="string" class="solr.StrField" sortMissingLast="true" docValues="true" />

  <!-- Boolean -->
  <fieldType name="boolean" class="solr.BoolField" sortMissingLast="true" />

{nest_path_type_xml}  <!-- Binary -->
  <fieldType name="binary" class="solr.BinaryField" />

  <!-- Point-based numeric types (for range queries, sorting). A document without a value sorts last in both directions, as OpenSearch
       sorts it by default (missing: _last); without sortMissingLast Solr treats it as 0 and puts it first in an ascending sort -->
  <fieldType name="pint" class="solr.IntPointField" sortMissingLast="true" docValues="true" />
  <fieldType name="plong" class="solr.LongPointField" sortMissingLast="true" docValues="true" />
  <fieldType name="pfloat" class="solr.FloatPointField" sortMissingLast="true" docValues="true" />
  <fieldType name="pdouble" class="solr.DoublePointField" sortMissingLast="true" docValues="true" />
  <fieldType name="pdate" class="solr.DatePointField" sortMissingLast="true" docValues="true" />

  <!-- Text: analyzed for full-text search -->
  <fieldType name="text_general" class="solr.TextField" positionIncrementGap="100" multiValued="true">
    <analyzer type="index">
      <tokenizer class="solr.StandardTokenizerFactory" />
      <filter class="solr.StopFilterFactory" words="stopwords.txt" ignoreCase="true" />
      <filter class="solr.LowerCaseFilterFactory" />
    </analyzer>
    <analyzer type="query">
      <tokenizer class="solr.StandardTokenizerFactory" />
      <filter class="solr.StopFilterFactory" words="stopwords.txt" ignoreCase="true" />
      <filter class="solr.SynonymGraphFilterFactory" expand="true" ignoreCase="true" synonyms="synonyms.txt" />
      <filter class="solr.LowerCaseFilterFactory" />
    </analyzer>
  </fieldType>

  <!-- Spatial: lat/lon point -->
  <fieldType name="location_rpt" class="solr.SpatialRecursivePrefixTreeFieldType"
             geo="true" distErrPct="0.025" maxDistErr="0.001" distanceUnits="kilometers" />
{rptg_xml}

{chr(10).join(["  <!-- Dense vector (from knn_vector) -->"] + vector_types_xml + [""]) if vector_types_xml else ""}{range_section}  <!-- Fields -->
{chr(10).join(fields_xml)}

  <!-- Unique Key -->
  <uniqueKey>{_xml_text(unique_key)}</uniqueKey>

  <!-- Copy Fields for Multi-Field Support -->
{chr(10).join(copy_fields_xml)}

  <!-- Copy field for default search -->
  <copyField source="*" dest="_text_" />
</schema>
"""

    return schema_xml


def create_configset_from_schema(schema_xml: str,
                                 configset_name: Optional[str] = None) -> str:
    """
    Create a temporary Solr configset directory with the generated schema.

    IMPORTANT: Files are created at the root level (not under conf/) because
    when uploaded to ZooKeeper via the configset API, Solr expects files
    directly under /configs/{name}/, not /configs/{name}/conf/.

    Args:
        schema_xml: Complete schema.xml content
        configset_name: Optional name for the configset (used in directory name)

    Returns:
        Path to the configset directory (e.g., /tmp/solr-configset-XXXXX/)

    Note:
        Caller is responsible for cleaning up the temporary directory after use.
    """
    # Create temporary directory
    prefix = f"solr-configset-{configset_name}-" if configset_name else "solr-configset-"
    configset_dir = tempfile.mkdtemp(prefix=prefix)

    # Write schema.xml at root level (NOT under conf/)
    schema_path = os.path.join(configset_dir, "schema.xml")
    write_text(schema_path, schema_xml)

    # Create minimal solrconfig.xml
    # This is a bare-bones config that works for basic indexing/searching
    solrconfig_xml = """<?xml version="1.0" encoding="UTF-8" ?>
@@LICENSE@@
<config>
  <luceneMatchVersion>9.0</luceneMatchVersion>

  <dataDir>${solr.data.dir:}</dataDir>

  <directoryFactory name="DirectoryFactory"
                    class="${solr.directoryFactory:solr.NRTCachingDirectoryFactory}"/>

  <codecFactory class="solr.SchemaCodecFactory"/>

  <schemaFactory class="ClassicIndexSchemaFactory"/>

  <indexConfig>
    <lockType>${solr.lock.type:native}</lockType>
  </indexConfig>

  <updateHandler class="solr.DirectUpdateHandler2">
    <updateLog>
      <str name="dir">${solr.ulog.dir:}</str>
    </updateLog>
    <autoCommit>
      <maxTime>${solr.autoCommit.maxTime:15000}</maxTime>
      <openSearcher>false</openSearcher>
    </autoCommit>
    <autoSoftCommit>
      <maxTime>${solr.autoSoftCommit.maxTime:-1}</maxTime>
    </autoSoftCommit>
  </updateHandler>

  <query>
    <filterCache size="512"
                 initialSize="512"
                 autowarmCount="0"/>
    <queryResultCache size="512"
                      initialSize="512"
                      autowarmCount="0"/>
    <documentCache size="512"
                   initialSize="512"
                   autowarmCount="0"/>
    <cache name="perSegFilter"
           class="solr.CaffeineCache"
           size="10"
           initialSize="0"
           autowarmCount="10"
           regenerator="solr.NoOpRegenerator" />
    <enableLazyFieldLoading>true</enableLazyFieldLoading>
    <queryResultWindowSize>20</queryResultWindowSize>
    <queryResultMaxDocsCached>200</queryResultMaxDocsCached>
    <useColdSearcher>false</useColdSearcher>
  </query>

  <requestDispatcher>
    <requestParsers enableRemoteStreaming="true"
                    multipartUploadLimitInKB="-1"
                    formdataUploadLimitInKB="-1"
                    addHttpRequestToContext="false"/>
    <httpCaching never304="true" />
  </requestDispatcher>

  <requestHandler name="/select" class="solr.SearchHandler">
    <lst name="defaults">
      <str name="echoParams">explicit</str>
      <int name="rows">10</int>
    </lst>
  </requestHandler>

  <requestHandler name="/query" class="solr.SearchHandler">
    <lst name="defaults">
      <str name="echoParams">explicit</str>
      <str name="wt">json</str>
      <str name="indent">true</str>
    </lst>
  </requestHandler>

  <requestHandler name="/update" class="solr.UpdateRequestHandler" />

  <requestHandler name="/admin/ping" class="solr.PingRequestHandler">
    <lst name="invariants">
      <str name="q">solrpingquery</str>
    </lst>
    <lst name="defaults">
      <str name="echoParams">all</str>
    </lst>
  </requestHandler>
</config>
""".replace("@@LICENSE@@", ASF_XML_LICENSE)

    # Write solrconfig.xml at root level
    solrconfig_path = os.path.join(configset_dir, "solrconfig.xml")
    write_text(solrconfig_path, solrconfig_xml)

    # Create empty stopwords.txt and synonyms.txt at root level (required by text_general)
    stopwords_path = os.path.join(configset_dir, "stopwords.txt")
    with open(stopwords_path, "w", encoding="utf-8") as f:
        f.write("# Auto-generated empty stopwords file\n")

    synonyms_path = os.path.join(configset_dir, "synonyms.txt")
    with open(synonyms_path, "w", encoding="utf-8") as f:
        f.write("# Auto-generated empty synonyms file\n")

    logger.info(f"Created temporary configset at: {configset_dir}")
    return configset_dir


def cleanup_configset(configset_path: str) -> None:
    """
    Remove a temporary configset directory.

    Args:
        configset_path: Path to the configset directory to remove
    """
    try:
        if os.path.exists(configset_path):
            shutil.rmtree(configset_path)
            logger.info(f"Cleaned up temporary configset: {configset_path}")
    except Exception as e:
        logger.warning(f"Failed to clean up configset at {configset_path}: {e}")
