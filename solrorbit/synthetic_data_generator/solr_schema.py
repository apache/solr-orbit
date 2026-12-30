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

"""
Reads a Solr schema, as the Schema API returns it or as ``create-workload`` writes it, and describes
its fields in the form the mapping strategy generates documents from.
"""

import logging

from solrorbit import exceptions
from solrorbit.utils import console

logger = logging.getLogger(__name__)

# Fields Solr fills itself, or that only exist to hold a copy of other fields.
_FIELDS_SOLR_MANAGES = {"_version_", "_root_", "_nest_path_", "_nest_parent_", "_text_"}

# field type class (without the "solr." prefix) -> the generator that produces values for it
_GENERATOR_BY_CLASS = {
    "StrField": "keyword",
    "UUIDField": "unique_id",
    "TextField": "text",
    "SortableTextField": "text",
    "BoolField": "boolean",
    "IntPointField": "integer",
    "TrieIntField": "integer",
    "LongPointField": "long",
    "TrieLongField": "long",
    "FloatPointField": "float",
    "TrieFloatField": "float",
    "DoublePointField": "double",
    "TrieDoubleField": "double",
    "DatePointField": "date",
    "TrieDateField": "date",
    "DateRangeField": "date",
    "LatLonPointSpatialField": "location",
    "LatLonType": "location",
    "SpatialRecursivePrefixTreeFieldType": "location",
    "DenseVectorField": "knn_vector",
}

# bits of a random whole number the uniqueKey field of that type can hold: below 2^31 for an int, 2^53 and 2^24 are
# where a double and a float stop representing every integer
_UNIQUE_KEY_BITS = {"integer": 30, "long": 62, "float": 24, "double": 52}

# Solr accepts a date only as a full ISO 8601 instant in UTC
_SOLR_DATE_FORMAT = "yyyy-mm-dd'T'HH:mm:ssZ"


def mappings_from_solr_schema(schema_document):
    """
    :param schema_document: the response of the Schema API (``{"schema": {...}}``) or its ``schema`` object.
    :return: ``{"mappings": {"properties": {field name: field definition}}}``, for the fields a document needs.
    """
    schema = schema_document.get("schema", schema_document) if isinstance(schema_document, dict) else None
    if not schema or "fields" not in schema or "fieldTypes" not in schema:
        raise exceptions.MappingsError(
            "The Solr schema provided is invalid. Please ensure it includes 'fieldTypes' and 'fields', "
            "as returned by GET /solr/<collection>/schema or written by create-workload.")

    class_of_type = {t["name"]: str(t.get("class", "")).rsplit(".", 1)[-1] for t in schema["fieldTypes"]}
    type_definitions = {t["name"]: t for t in schema["fieldTypes"]}
    copy_targets = {c["dest"] for c in schema.get("copyFields", [])}
    unique_key = schema.get("uniqueKey")

    def is_multi_valued(field):
        return bool(field.get("multiValued") or type_definitions.get(field.get("type"), {}).get("multiValued"))

    # Solr refuses a document that gives several values to a field copied into a field that holds one
    fields_by_name = {f["name"]: f for f in schema["fields"]}
    single_valued_sources = {c["source"] for c in schema.get("copyFields", [])
                             if c["dest"] in fields_by_name and not is_multi_valued(fields_by_name[c["dest"]])}

    properties = {}
    skipped = []
    required_without_generator = []
    for field in schema["fields"]:
        name = field["name"]
        if name in _FIELDS_SOLR_MANAGES or name in copy_targets:
            continue
        type_name = field.get("type")
        generator = _GENERATOR_BY_CLASS.get(class_of_type.get(type_name, ""))
        if generator is None:
            skipped.append(f"{name} ({class_of_type.get(type_name) or type_name})")
            if field.get("required") and "default" not in field:
                required_without_generator.append(skipped[-1])
            continue

        definition = {"type": generator}
        if name == unique_key:
            definition = {"type": "unique_id"}
            if generator in _UNIQUE_KEY_BITS:
                definition["bits"] = _UNIQUE_KEY_BITS[generator]
        elif generator == "date":
            definition["format"] = _SOLR_DATE_FORMAT
        elif generator == "knn_vector":
            dimension = type_definitions[type_name].get("vectorDimension")
            if dimension:
                definition["dimension"] = int(dimension)
        if is_multi_valued(field) and name not in single_valued_sources and name != unique_key:
            definition["multi_valued"] = True
        properties[name] = definition

    if unique_key and unique_key not in properties:
        raise exceptions.MappingsError(
            f"The uniqueKey field [{unique_key}] is not a field a value can be generated for, and Solr refuses every document without one.")
    if required_without_generator:
        raise exceptions.MappingsError(
            "Fields that Solr requires have a type the generator does not know, so every generated document would be refused: "
            + ", ".join(required_without_generator))
    if skipped:
        console.warn("No data is generated for these fields, whose types the generator does not know: " + ", ".join(skipped))
    if schema.get("dynamicFields"):
        logger.info("The schema has dynamic fields; documents carry the declared fields only.")
    if not properties:
        raise exceptions.MappingsError("The Solr schema provided has no field a document can be generated for.")
    return {"mappings": {"properties": properties}}
