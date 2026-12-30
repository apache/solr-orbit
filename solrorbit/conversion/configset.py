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

"""The config sets of the converted collections: schema.xml and solrconfig.xml from the index mappings."""

import logging
import os
import re
import shutil
from xml.sax.saxutils import escape
from .ingest import GEOIP_CONFIGSET_SUFFIX, GEOIP_DATABASE_DEFAULT, GEOIP_DATABASE_PROPERTY, pipeline_chain, uses_geoip
from .mappings import embedding_fields, has_nested, mapping_has_objects, load_workload_json
from .query import (
    GEO_POINT_LATLON_SUFFIX,
    TEXT_TO_VECTOR_MODEL,
    set_nested_fields_present,
    set_nested_leaf_types,
    set_range_fields,
    add_text_fields,
    set_schema_fields,
    set_unanalysed_fields)
from .schema import ASF_XML_LICENSE
from .state import collections_with_objects, configset_name, solr_field_types, geo_ll_fields, hybrid_workload, ingest_chains, conversion_setup
from .textfiles import files_under, read_text, write_text


logger = logging.getLogger(__name__)


_UNMAPPED_DOCUMENT_FIELDS = {
    # random-vector-bulk always sends `partition_id`; upstream maps it only under target_index_partition_metadata, and a config set
    # cannot take a field from a run's parameter
    ("vectorsearch", "target_index"): {"partition_id": {"type": "integer"}},
    ("treccovid_semantic_search", "treccovid"): {
        "_id": {"type": "keyword"},
        "title": {"type": "text"},
        "metadata": {"properties": {"url": {"type": "text"}, "pubmed_id": {"type": "text"}}},
    },
    # neural_search, quora corpus: the same `_id`, `title` and `metadata` in each of 522,931 documents, `metadata` an empty object in all of them;
    # the mapping names only `id`, `text` and `passage_embedding`, and the documents have no `id`, which the JSON docs handler gives them
    ("neural_search", "quora-dense-embedding"): {
        "_id": {"type": "keyword"},
        "title": {"type": "text"},
        "metadata": {"type": "object"},
    },
}


# Fields whose documents carry arrays, by collection. The mapping cannot say so (every OpenSearch field may hold several values)
# and Solr refuses a second value in a field that is not multiValued. big5's `tags` is an array in every document, one element
# in the sample, and no operation sorts on it (Solr cannot sort on a multiValued field). so's `tags` is an array in 264 of the 1,000
# documents of its test corpus, and Solr refuses every document that carries more than one.
_MULTI_VALUED_FIELDS = {"big5": ("tags",), "sonested": ("tag",), "so": ("tags",)}


JSON_DOCS_HANDLER = "update/json/docs"


_FLATTEN_CHAIN = """  <updateRequestProcessorChain name="dots-to-underscores" default="true">
    <processor class="solr.FieldNameMutatingUpdateProcessorFactory">
      <str name="pattern">\\.</str>
      <str name="replacement">_</str>
    </processor>
    <processor class="solr.LogUpdateProcessorFactory"/>
    <processor class="solr.DistributedUpdateProcessorFactory"/>
    <processor class="solr.RunUpdateProcessorFactory"/>
  </updateRequestProcessorChain>
"""


def generate_configsets_from_indices(rendered_workload: dict, source_dir: str, output_dir: str, issues: list):
    """Generate Solr configsets from the rendered workload's indices section."""
    for index in rendered_workload.get("indices", []):
        collection_name = index.get("name", "unknown")
        index_body_path = index.get("body")
        if not index_body_path:
            continue
        body_abs = os.path.join(source_dir, index_body_path)
        if not os.path.isfile(body_abs):
            continue
        try:
            index_body = load_workload_json(body_abs)
            mappings = index_body.get("mappings", {})
            properties = mappings.get("properties", {})
            unmapped = _UNMAPPED_DOCUMENT_FIELDS.get((os.path.basename(os.path.abspath(source_dir)), collection_name), {})
            added = {name: config for name, config in unmapped.items() if name not in properties}
            if properties and added:
                properties = dict(properties, **added)
                issues.append(f"configsets/{configset_name(collection_name)}: the schema also names {', '.join(sorted(added))}, which the documents carry "
                              f"and the index body, as converted, does not map")
            if properties:
                embeddings = embedding_fields(rendered_workload, index_body)
                uncached = _disabled_caches(index_body.get("settings") or {})
                _generate_configset(collection_name, properties, output_dir, embeddings=embeddings, uncached=uncached)
                if uncached:
                    issues.append(f"configsets/{configset_name(collection_name)}: the config set declares no {' or '.join(uncached)}, since the index "
                                  "body turns the cache off by default; a run that sets query_cache_enabled or requests_cache_enabled does not turn it on")
                if embeddings:
                    issues.append(f"configsets/{configset_name(collection_name)}: documents are embedded by the model '{TEXT_TO_VECTOR_MODEL}' of the collection's "
                                  f"text-to-vector store (an update chain, from the ingest pipeline the index uses by default): start Solr with "
                                  f"--solr-modules=language-models and upload that model to /schema/text-to-vector-model-store before indexing")
        except Exception as exc:
            issues.append(f"Could not generate schema for collection '{collection_name}': {exc}")
    for pipeline_id, body in ingest_chains.items():
        if uses_geoip(body):
            issues.append(f"ingest pipeline '{pipeline_id}': its geoip processor is the class org.solrorbit.geoip.GeoIpUpdateProcessorFactory of the "
                          f"workload (source in _tools/geoip), and sits in the config sets named <collection>{GEOIP_CONFIGSET_SUFFIX} that the procedure takes "
                          f"when the pipeline is chosen: the node needs a module that holds its jar and MaxMind's reader (SOLR_MODULES), "
                          f"and the database file, named by -D{GEOIP_DATABASE_PROPERTY} (default {GEOIP_DATABASE_DEFAULT})")


# Solr's caches and the OpenSearch index setting each one answers to
_CACHE_SETTINGS = (("queries.cache.enabled", ("filterCache",)), ("requests.cache.enable", ("queryResultCache", "documentCache")))


def _flat_settings(settings: dict, prefix: str = "") -> dict:
    """The settings of an index body by their dotted names without the leading ``index.``."""
    flat = {}
    for key, value in settings.items():
        name = f"{prefix}{key}"
        if isinstance(value, dict):
            flat.update(_flat_settings(value, f"{name}."))
        else:
            flat[name.removeprefix("index.")] = value
    return flat


def _disabled_caches(settings: dict) -> list:
    """The caches the index body turns off. A setting it leaves unsaid keeps OpenSearch's default, which is on."""
    flat = _flat_settings(settings)
    return [cache for setting, caches in _CACHE_SETTINGS if str(flat.get(setting)).lower() == "false" for cache in caches]


def _generate_configset(collection_name: str, properties: dict, output_dir: str, embeddings=(), uncached=()) -> str:
    """
    Generate a Solr configset directory from OpenSearch field mappings.

    Returns:
        Absolute path to the generated configset directory
        (``<output_dir>/configsets/<configset_name(collection_name)>/``)
    """
    from .schema import NATIVE_RANGE_FIELD_TYPES, translate_opensearch_mapping, generate_schema_xml, range_field_names

    configset_dir = os.path.join(output_dir, "configsets", configset_name(collection_name))
    os.makedirs(configset_dir, exist_ok=True)

    field_defs, copy_fields = translate_opensearch_mapping(properties, multi_valued=_MULTI_VALUED_FIELDS.get(collection_name, ()))
    companions = [name for name, definition in field_defs.items() if definition.get("type") == "location_rpt" and name in geo_ll_fields]
    for name in companions:
        field_defs[name + GEO_POINT_LATLON_SUFFIX] = {"type": "location_ll", "indexed": True, "stored": False, "docValues": True}
        copy_fields.append((name, name + GEO_POINT_LATLON_SUFFIX))
    solr_field_types.update({(collection_name, name): definition.get("type") for name, definition in field_defs.items()})
    # a name counts as unanalysed only when it is a string field in every collection that has it
    set_schema_fields({name for _, name in solr_field_types} | {"id"})
    add_text_fields(name for name, definition in field_defs.items() if str(definition.get("type")).startswith("text_"))
    set_unanalysed_fields({name for _, name in solr_field_types
                           if all(kind == "string" for (_, other), kind in solr_field_types.items() if other == name)})
    if range_field_names(properties):
        from . import query as _query
        set_range_fields({**_query._range_fields, **range_field_names(properties)})
    schema_xml = generate_schema_xml(field_defs, copy_fields=copy_fields, unique_key="id", name=collection_name)
    if conversion_setup["geo_polygon"]:
        schema_xml = schema_xml.replace('class="solr.SpatialRecursivePrefixTreeFieldType"',
                                        'class="solr.SpatialRecursivePrefixTreeFieldType" spatialContextFactory="JTS" validationRule="repairBuffer0"')
    if any(definition.get("type") == "location_ll" for definition in field_defs.values()):
        schema_xml = schema_xml.replace(
            "  <!-- Fields -->",
            '  <!-- Spatial: lat/lon point with doc values -->\n'
            '  <fieldType name="location_ll" class="solr.LatLonPointSpatialField" docValues="true" />\n\n  <!-- Fields -->', 1)

    # Write schema.xml
    write_text(os.path.join(configset_dir, "schema.xml"), schema_xml)

    # Every request of a workload with a nested field must leave the children out of what it counts
    if has_nested(properties):
        set_nested_fields_present(True)
        set_nested_leaf_types({name: definition.get("type") for name, definition in field_defs.items()})

    # Write minimal solrconfig.xml
    native_ranges = sorted(name for name, kind in range_field_names(properties).items() if kind in NATIVE_RANGE_FIELD_TYPES)
    # a document writes a range as an object, {"gte": a, "lte": b}
    has_objects = mapping_has_objects(properties) or bool(range_field_names(properties))
    if has_objects:
        collections_with_objects.add(collection_name)
    solrconfig_xml = _minimal_solrconfig(flatten_documents=has_objects, embeddings=embeddings,
                                         combiner=hybrid_workload[0], range_fields=native_ranges,
                                         uncached=uncached)
    types = {name: definition.get("type") for name, definition in field_defs.items()}
    plain = "".join(pipeline_chain(pid, body, types, field_defs) for pid, body in ingest_chains.items() if not uses_geoip(body))
    with_class = "".join(pipeline_chain(pid, body, types, field_defs) for pid, body in ingest_chains.items() if uses_geoip(body))
    write_text(os.path.join(configset_dir, "solrconfig.xml"), solrconfig_xml.replace("</config>", plain + "</config>") if plain else solrconfig_xml)

    # Write required text analysis resource files
    for aux_file, content in [
        ("stopwords.txt", "# Auto-generated empty stopwords file\n"),
        ("synonyms.txt", "# Auto-generated empty synonyms file\n"),
    ]:
        write_text(os.path.join(configset_dir, aux_file), content)

    if with_class:
        # a chain that names a class of the workload's own does not load on a node without it, and a config set that does not load fails the
        # creation of the collection: the chains go to a config set of their own, which the procedure that needs them names by a suffix
        variant = configset_dir + GEOIP_CONFIGSET_SUFFIX
        shutil.copytree(configset_dir, variant, dirs_exist_ok=True)
        write_text(os.path.join(variant, "solrconfig.xml"), solrconfig_xml.replace("</config>", plain + with_class + "</config>"))

    logger.info("Generated configset for collection '%s' at: %s", collection_name, configset_dir)
    return configset_dir


def drop_unused_catch_all_field(output_dir: str):
    """Take `_text_` and the copy of every field into it out of the schemas when nothing in the workload searches it:
    the copy indexes each document's values a second time, which upstream's index does not do."""
    for root, dirs, files in os.walk(output_dir):
        dirs[:] = [d for d in dirs if d != "configsets"]
        for entry in files:
            if entry.endswith((".json", ".py")):
                with open(os.path.join(root, entry), encoding="utf-8") as f:
                    # `knn_text_to_vector` holds the same letters
                    if re.search(r"(?<![A-Za-z0-9])_text_(?![A-Za-z0-9])", f.read()):
                        return
    for root, _dirs, files in os.walk(os.path.join(output_dir, "configsets")):
        if "schema.xml" not in files:
            continue
        path = os.path.join(root, "schema.xml")
        text = read_text(path)
        text = re.sub(r'[ \t]*<field name="_text_"[^\n]*\n', "", text)
        text = re.sub(r'\n[ \t]*<!-- Copy field for default search -->\n[ \t]*<copyField source="\*" dest="_text_" />', "", text)
        write_text(path, text)


def has_hybrid_query(source_dir: str) -> bool:
    """Whether a file of the workload holds a ``hybrid`` query, which Solr's combiner answers."""
    pattern = re.compile(r'"hybrid"\s*:')
    for file_path in files_under(source_dir):
        root = os.path.dirname(file_path)
        entry = os.path.basename(file_path)
        try:
            with open(os.path.join(root, entry), encoding="utf-8") as f:
                if pattern.search(f.read()):
                    return True
        except (OSError, UnicodeDecodeError):
            continue
    return False


def _range_processors(range_fields) -> str:
    """The processors that write each range field as ``[low TO high]`` from the two bounds the document handler leaves. The bounds
    are cloned one after the other, since a document may name the upper one first. A document with one bound is refused."""
    processors = []
    for field in map(escape, range_fields):
        for bound in ("gte", "lte"):
            processors.append('    <processor class="solr.CloneFieldUpdateProcessorFactory">\n'
                              f'      <str name="source">{field}_{bound}</str>\n      <str name="dest">{field}</str>\n'
                              '    </processor>\n')
        processors.append('    <processor class="solr.ConcatFieldUpdateProcessorFactory">\n'
                          f'      <str name="fieldName">{field}</str>\n      <str name="delimiter"> TO </str>\n'
                          '    </processor>\n'
                          '    <processor class="solr.RegexReplaceProcessorFactory">\n'
                          f'      <str name="fieldName">{field}</str>\n      <str name="pattern">^(.* TO .*)$</str>\n'
                          '      <str name="replacement">[$1]</str>\n      <bool name="literalReplacement">false</bool>\n'
                          '    </processor>\n'
                          '    <processor class="solr.IgnoreFieldUpdateProcessorFactory">\n'
                          f'      <str name="fieldName">{field}_gte</str>\n      <str name="fieldName">{field}_lte</str>\n'
                          '    </processor>\n')
    return "".join(processors)


def _minimal_solrconfig(flatten_documents: bool = False, embeddings=(), combiner: bool = False, range_fields=(),
                        uncached=()) -> str:
    """Return a minimal solrconfig.xml suitable for benchmark workloads.

    With *flatten_documents* the update chain renames the dots that /update/json/docs puts in the names of flattened leaves.
    With *embeddings*, a list of (input field, output field), the default update chain also embeds each input field with the model
    of the collection's text-to-vector store, and the knn_text_to_vector parser is registered."""
    config = _MINIMAL_SOLRCONFIG
    for cache in uncached:
        config = config.replace(f'    <{cache} size="512" initialSize="512" autowarmCount="0"/>\n', "")
    if combiner:
        # a request with `combiner=true` runs each of its queries and merges the lists. Its handler has a path of its own, since with
        # more than one shard it answers a request without the combiner with HTTP 500, so `/query` stays the plain handler
        config = config.replace('<requestHandler name="/query" class="solr.SearchHandler">',
                                '<searchComponent class="solr.CombinedQueryComponent" name="combined_query"/>\n'
                                '  <requestHandler name="/combined" class="solr.CombinedQuerySearchHandler">\n'
                                '    <lst name="defaults">\n      <str name="wt">json</str>\n    </lst>\n'
                                '  </requestHandler>\n'
                                '  <requestHandler name="/query" class="solr.SearchHandler">')
    if conversion_setup["default_timeout"]:
        # the parameter sets that set-default-search-timeout writes
        for handler, params in (("/select", "_SELECT"), ("/query", "_QUERY"), ("/combined", "_QUERY")):
            config = re.sub(r'(<requestHandler name="%s" class="[^"]+")>' % handler, r'\1 useParams="%s">' % params, config)
    if embeddings:
        return config.replace("</config>", _EMBEDDING_PARSER + _embedding_chain(embeddings, flatten_documents, range_fields)
                              + "</config>")
    chain = _FLATTEN_CHAIN.replace('    <processor class="solr.LogUpdateProcessorFactory"/>\n',
                                   _range_processors(range_fields) + '    <processor class="solr.LogUpdateProcessorFactory"/>\n')
    return config.replace("</config>", chain + "</config>") if flatten_documents else config


_EMBEDDING_PARSER = ('  <queryParser name="knn_text_to_vector" class="org.apache.solr.languagemodels.search.TextToVectorQParserPlugin"/>\n')


def _embedding_chain(embeddings, flatten_documents: bool, range_fields=()) -> str:
    """The default update chain of a collection whose documents carry an embedding of a text field (OpenSearch's text_embedding processor)."""
    processors = []
    if flatten_documents:
        processors.append('    <processor class="solr.FieldNameMutatingUpdateProcessorFactory">\n'
                          '      <str name="pattern">\\.</str>\n      <str name="replacement">_</str>\n    </processor>\n')
    processors.append(_range_processors(range_fields))
    for source, target in embeddings:
        processors.append('    <processor class="solr.languagemodels.update.processor.factory.TextToVectorUpdateProcessorFactory">\n'
                          f'      <str name="inputField">{source}</str>\n      <str name="outputField">{target}</str>\n'
                          f'      <str name="model">{TEXT_TO_VECTOR_MODEL}</str>\n    </processor>\n')
    return ('  <updateRequestProcessorChain name="text-to-vector" default="true">\n' + "".join(processors) +
            '    <processor class="solr.LogUpdateProcessorFactory"/>\n'
            '    <processor class="solr.DistributedUpdateProcessorFactory"/>\n'
            '    <processor class="solr.RunUpdateProcessorFactory"/>\n  </updateRequestProcessorChain>\n')


_MINIMAL_SOLRCONFIG = """<?xml version="1.0" encoding="UTF-8" ?>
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
    <filterCache size="512" initialSize="512" autowarmCount="0"/>
    <queryResultCache size="512" initialSize="512" autowarmCount="0"/>
    <documentCache size="512" initialSize="512" autowarmCount="0"/>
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
