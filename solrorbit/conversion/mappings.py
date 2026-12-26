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

"""What a workload's index mappings and ingest pipelines say about its fields: which hold dates, points, integers, strings or nested objects, and which are embedded."""

import json
import os
from .field import normalize_field_name
from .ingest import UnsupportedPipeline, pipeline_chain
from .state import ingest_chains, ingest_refused, source_variables
from .jinja_text import OPENSEARCH_VERSION
from .textfiles import read_text


def load_workload_json(workload_path: str) -> dict:
    """
    Load workload.json, rendering Jinja2 templates if necessary.

    OSB workload files often start with ``{% import "benchmark.helpers" ... %}``
    which is invalid JSON.  We try plain JSON first; if that fails with a
    JSONDecodeError we fall back to rendering the template (with empty vars).
    """
    raw = read_text(workload_path)

    # Fast path: pure JSON (no template directives)
    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        pass

    # Template path: render Jinja2 then parse JSON
    try:
        from solrorbit.workload.loader import render_template_from_file
        # the version a `{% if distribution_version ... %}` of the workload reads is the one the conversion compares with
        rendered = render_template_from_file(workload_path, template_vars={"distribution_version": OPENSEARCH_VERSION, **source_variables})
        return json.loads(rendered)
    except Exception as exc:
        raise ValueError(
            f"Cannot parse workload file '{workload_path}' as JSON or Jinja2 template: {exc}"
        ) from exc


_EPOCH_UNITS = ("epoch_second", "epoch_millis")


def mapping_has_objects(properties: dict) -> bool:
    """Whether a mapping has an object: an entry with its own properties, or of type object. A nested field is not one: its
    objects are child documents, which Solr's /update indexes as they stand, and flattening them would lose the blocks."""
    return any(isinstance(config, dict) and config.get("type") != "nested"
               and (config.get("type") == "object" or isinstance(config.get("properties"), dict))
               for config in properties.values())


def has_nested(properties: dict) -> bool:
    """Whether a mapping has a nested field, at any depth."""
    return any(isinstance(config, dict) and (config.get("type") == "nested" or has_nested(config.get("properties") or {}))
               for config in properties.values())


def _index_mappings(rendered_workload: dict, source_dir: str):
    """The ``mappings.properties`` of each index whose body file can be read. One that cannot is reported by
    ``generate_configsets_from_indices``."""
    for index in rendered_workload.get("indices", []):
        body_file = index.get("body")
        body_abs = os.path.join(source_dir, body_file) if body_file else None
        if not body_abs or not os.path.isfile(body_abs):
            continue
        try:
            yield load_workload_json(body_abs).get("mappings", {}).get("properties", {})
        except Exception:
            continue


def collect_epoch_date_fields(rendered_workload: dict, source_dir: str, issues: list) -> dict:
    """Date fields of the workload's index mappings that read an epoch number, with the unit.

    A field's format is a ``||``-separated list tried in order, so the first epoch unit in it is the one a
    number is read as. Only top-level fields are looked at. A field name that two collections give different
    units is left out and reported: the bulk operation cannot tell which collection a document goes to.
    """
    found, conflicting = {}, set()
    for properties in _index_mappings(rendered_workload, source_dir):
        for name, config in properties.items():
            if not isinstance(config, dict) or config.get("type") != "date":
                continue
            unit = next((part.strip() for part in str(config.get("format", "")).split("||")
                         if part.strip() in _EPOCH_UNITS), None)
            if unit is None:
                continue
            if found.setdefault(name, unit) != unit:
                conflicting.add(name)
    for name in sorted(conflicting):
        del found[name]
        issues.append(f"bulk-index: date field '{name}' reads epoch_second in one collection and epoch_millis in "
                      f"another, so no epoch unit is written for it; its numbers are sent as they are")
    return found


_ZONELESS_FORMAT_PARTS = {"yyyy-MM-dd HH:mm:ss", "strict_date_optional_time", "date_optional_time", "epoch_millis", "epoch_second"}


def _reads_a_date_without_a_zone(date_format) -> bool:
    """True for a ``date`` mapping that takes a date with no zone as UTC: no ``format``, ``strict_date_optional_time``, or a list of
    formats that names it or ``yyyy-MM-dd HH:mm:ss`` and no format that carries a zone (nyc_taxis and pmc name the latter alone,
    clickbench lists all of them). A ``format`` of another pattern is left to it."""
    if date_format in (None, "strict_date_optional_time", "date_optional_time"):
        return True
    parts = set(str(date_format).split("||"))
    return parts <= _ZONELESS_FORMAT_PARTS and bool(parts & {"yyyy-MM-dd HH:mm:ss", "strict_date_optional_time", "date_optional_time"})


def collect_zoneless_date_fields(rendered_workload: dict, source_dir: str) -> set:
    """Names of the ``date`` fields of the workload's index mappings that take a date without a zone, at any depth of an object.

    A ``date`` mapping with no ``format`` reads ``strict_date_optional_time`` and, as OpenSearch does, a date with no zone as UTC;
    a Solr date field refuses ``2014-06-21T00:00:00``, and so ``2014-06-21 00:00:00`` and ``2014-06-21``. The bulk operation names the fields and the runner writes the zone (UTC)
    into the values that have none. A field with a ``format`` of its own is left to it, so the epoch fields and the formats that
    carry a zone are not touched.
    """
    found = set()

    def walk(properties):
        for name, config in properties.items():
            if not isinstance(config, dict):
                continue
            if config.get("type") == "date" and _reads_a_date_without_a_zone(config.get("format")):
                found.add(name)
            walk(config.get("properties", {}))

    for properties in _index_mappings(rendered_workload, source_dir):
        walk(properties)
    return found


_STRING_TYPES = ("keyword", "text", "match_only_text", "wildcard", "constant_keyword", "search_as_you_type")


def collect_coerced_integer_fields(rendered_workload: dict, source_dir: str) -> set:
    """Names of the ``byte``, ``short``, ``integer`` and ``long`` fields of the workload's index mappings that coerce, at any depth.

    OpenSearch coerces by default: ``"800.94"`` and ``800.94`` in a ``short`` field are stored as ``800``. A Solr integer field
    refuses both and the whole batch with them. The bulk operation names the fields and the runner drops the fraction. A field
    mapped with ``"coerce": false`` is left, because OpenSearch refuses those values too.
    """
    found = set()

    def walk(properties):
        for name, config in properties.items():
            if not isinstance(config, dict):
                continue
            if config.get("type") in ("byte", "short", "integer", "long") and config.get("coerce", True) is not False:
                found.add(name)
            walk(config.get("properties", {}))

    for properties in _index_mappings(rendered_workload, source_dir):
        walk(properties)
    return found


def has_polygon_shape(node) -> bool:
    """Whether a ``geo_shape`` query anywhere in the rendered workload asks with a polygon."""
    if isinstance(node, dict):
        shape = node.get("geo_shape")
        if isinstance(shape, dict) and any(isinstance(v, dict) and isinstance(v.get("shape"), dict)
                                           and str(v["shape"].get("type")).lower() == "polygon" for v in shape.values()):
            return True
        return any(has_polygon_shape(value) for value in node.values())
    if isinstance(node, list):
        return any(has_polygon_shape(value) for value in node)
    return False


def collect_geo_ll_fields(rendered_workload) -> set:
    """Flattened names of the fields a ``geo_bounding_box`` or ``geo_distance`` query, or a ``geotile_grid`` or ``geo_distance`` aggregation, reads, anywhere in the workload."""
    found = set()

    def walk(node):
        if isinstance(node, dict):
            box = node.get("geo_bounding_box")
            if isinstance(box, dict):
                found.update(normalize_field_name(name) for name in box)
            grid = node.get("geotile_grid")
            if isinstance(grid, dict) and isinstance(grid.get("field"), str):
                found.add(normalize_field_name(grid["field"]))
            sort = node.get("sort")
            for clause in (sort if isinstance(sort, list) else [sort]):
                geo_sort = clause.get("_geo_distance") if isinstance(clause, dict) else None
                if isinstance(geo_sort, dict):
                    found.update(normalize_field_name(name) for name in geo_sort
                                 if name not in ("order", "unit", "distance_type", "mode", "validation_method", "ignore_unmapped"))
            distance = node.get("geo_distance")
            if isinstance(distance, dict):
                if isinstance(distance.get("field"), str):
                    found.add(normalize_field_name(distance["field"]))
                else:
                    found.update(normalize_field_name(name) for name in distance
                                 if name not in ("distance", "distance_type", "validation_method", "ignore_unmapped"))
            for value in node.values():
                walk(value)
        elif isinstance(node, list):
            for value in node:
                walk(value)

    walk(rendered_workload)
    return found


def collect_geo_point_fields(rendered_workload: dict, source_dir: str) -> set:
    """Names of the ``geo_point`` fields of the workload's index mappings, at any depth of an object.

    OpenSearch reads a point from the array ``[lon, lat]``; the schema gives Solr a single-valued field that reads ``"lat,lon"``,
    so the bulk operation names the fields and the runner writes the string. A name stands for every collection and every
    depth, as the zone and epoch fields do.
    """
    found = set()

    def walk(properties):
        for name, config in properties.items():
            if not isinstance(config, dict):
                continue
            if config.get("type") == "geo_point":
                found.add(name)
            walk(config.get("properties", {}))

    for properties in _index_mappings(rendered_workload, source_dir):
        walk(properties)
    return found


def collect_string_fields(rendered_workload: dict, source_dir: str) -> set:
    """Top-level names that are a string field in every index mapping that has them.

    OpenSearch keeps an empty string as a value of such a field. A Solr field of another type refuses one, so the bulk operation
    names the string fields and the runner leaves an empty string out of every other field.
    """
    strings, others = set(), set()
    for properties in _index_mappings(rendered_workload, source_dir):
        for name, config in properties.items():
            if isinstance(config, dict):
                (strings if config.get("type") in _STRING_TYPES else others).add(name)
    return strings - others


def collect_ingest_pipelines(rendered_workload: dict):
    """Sort the ingest pipelines the workload creates into the ones that have an update chain and the ones that have none, with the reason."""
    def walk(node):
        if isinstance(node, dict):
            if node.get("operation-type") == "put-pipeline" and node.get("id") and isinstance(node.get("body"), dict):
                try:
                    pipeline_chain(node["id"], node["body"], {})
                    ingest_chains[node["id"]] = node["body"]
                except UnsupportedPipeline as exc:
                    if exc.specific:
                        ingest_refused[node["id"]] = str(exc)
            for value in node.values():
                walk(value)
        elif isinstance(node, list):
            for value in node:
                walk(value)
    walk(rendered_workload)


def embedding_fields(rendered_workload: dict, index_body: dict) -> list:
    """The (input field, output field) pairs of the ingest pipeline an index uses by default, when every processor of it is a text_embedding.

    OpenSearch embeds the field of each pair with a model that runs in the cluster; the Solr counterpart is an update chain of the
    config set that embeds it with the model of the collection's text-to-vector store. A pipeline with any other processor (grok, set,
    remove) has no such counterpart as a whole, so nothing is carried."""
    settings = index_body.get("settings") or {}
    nested = settings.get("index") if isinstance(settings.get("index"), dict) else {}
    pipeline = settings.get("index.default_pipeline") or settings.get("default_pipeline") or nested.get("default_pipeline")
    if not isinstance(pipeline, str) or not pipeline:
        return []
    found = []

    def walk(node):
        if isinstance(node, dict):
            if node.get("operation-type") == "put-pipeline" and node.get("id") == pipeline:
                found.append(node.get("body") or {})
            for value in node.values():
                walk(value)
        elif isinstance(node, list):
            for value in node:
                walk(value)

    walk(rendered_workload)
    # a workload that holds several pipelines under one id (neural_search puts a dense, a sparse and a multimodal one
    # under the default pipeline name, one for each family of its procedures) is served by the one the translation
    # carries: the first whose every processor is a text_embedding
    pairs = []
    for body in found:
        processors = body.get("processors") or []
        if not processors or any(not (isinstance(p, dict) and set(p) == {"text_embedding"}) for p in processors):
            continue
        candidate = []
        for processor in processors:
            field_map = processor["text_embedding"].get("field_map")
            if not isinstance(field_map, dict) or not field_map:
                candidate = []
                break
            candidate.extend((normalize_field_name(source), normalize_field_name(target)) for source, target in field_map.items())
        if candidate:
            pairs = candidate
            break
    return pairs
