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
OpenSearch Workload to Solr Workload Converter

Converts an OpenSearch Benchmark workload directory to a Solr-native workload.

Usage:
    from solrorbit.conversion.workload_converter import convert_opensearch_workload
    result = convert_opensearch_workload("/path/to/osb_workload", "/path/to/solr_workload")

The converter:
  - Renames ``indices`` → ``collections`` and generates schema.xml files from mappings
  - Renames operation types (``tables._OP_MAP``)
  - Translates OpenSearch search bodies to Solr JSON Query DSL
  - Preserves ``corpora`` as-is (dataset files are compatible with both formats)
  - Writes a ``CONVERTED.md`` marker file to prevent double-conversion
  - Returns a summary dict with output_dir, issues, and skipped operations
"""

import functools
import logging
import os
import re
import shutil
import tempfile

from .detector import is_opensearch_workload
from . import ppl
from .ingest import GEOIP_CONFIGSET_SUFFIX
from .query import (
    default_search_field,
    TEXT_TO_VECTOR_MODEL,
    set_bound_defaults,
    set_search_pipelines,
    set_nested_fields_present,
    set_nested_leaf_types,
    set_range_fields,
    reset_text_fields,
    set_schema_fields,
    set_unanalysed_fields,
    take_translation_notes,
)
from .configset import (
    drop_unused_catch_all_field,
    generate_configsets_from_indices,
    has_hybrid_query,
)
from .files import (
    copy_auxiliary_files,
)
from .operations import (
    DEFAULT_TIMEOUT_SETTING,
    LOOP_NOTES,
    METRICS_OPERATIONS,
    catalog_of_collections,
    convert_operation,
    convert_operations_text,
    index_search_field,
    registers_embedding_model,
    rest_loop,
)
from .setup_steps import (
    commit_task_name,
    index_default,
    is_refresh,
    setup_in_place,
    setup_operation,
    setup_per_collection,
    setup_text,
    write_tasks_per_collection,
)
from .leave_out import (
    drop_left_out_branches,
    drop_snapshot_branch,
    drop_unused_parameters,
    leave_out_parameter_files_of_what_is_left_out,
    leave_out_parameter_files_without_counterpart,
    pass_ef_search_to_vector_search,
    remove_empty_operation_files,
    remove_excluded_tasks,
)
from .tables import EXCLUDED_PROCEDURES, INLINE_TASK, OP_MAP, SQL_MODULE_NOTE, UNUSED_COLLECTIONS
from .report import (
    CONVERTED_MARKER,
    tool_scripts_naming_left_out_operations,
    workload_py_todos,
    write_converted_marker,
)
from .parts import (
    add_reindex_target,
    lengthen_optimize_timeout,
    rename_setup_parts,
    write_workloads_parts,
    write_workloads_tasks,
)
from .renames import (
    describe_workload,
    drop_index_body_parameter,
    drop_inert_keys,
    name_solr_in_descriptions,
    parameterise_collection_name,
    rename_corpus_target,
    rename_index_name_parameter,
    rename_operation_references,
    rename_ppl_parts,
    rename_test_procedures,
)
from .nested import (
    add_nested_chunks,
)
from .index_settings import (
    declares_fast_settings,
    declares_index_sort,
    fast_indexes,
    sort_indexes,
)
from .transforms import register_transform
from .expressions import add_expressions_to_configset
from .shared_parts import share_common_parts
from .state import (
    removed_parts,
    jinja_tokens,
    all_indices,
    coerced_integer_fields,
    collection_catalog,
    collections_with_objects,
    declared_collections,
    epoch_date_fields,
    excluded_operations,
    excluded_procedures,
    expression_geo_fields,
    expression_functions,
    solr_field_types,
    geo_ll_fields,
    geo_point_field_names,
    geoip_operations,
    hybrid_workload,
    ingest_chains,
    ingest_refused,
    output_folder,
    reindex_targets,
    renamed_operations,
    search_pipeline_bodies,
    conversion_setup,
    configset_name,
    skip_reasons,
    source_workload,
    sql_operations,
    string_fields,
    source_variables,
    transform_waits,
    registered_transforms,
    unused_collections,
    zoneless_date_fields,
)
from .mappings import (
    collect_coerced_integer_fields,
    collect_epoch_date_fields,
    collect_geo_ll_fields,
    collect_geo_point_fields,
    collect_ingest_pipelines,
    collect_string_fields,
    collect_zoneless_date_fields,
    has_polygon_shape,
    load_workload_json,
)
from .jinja_text import (
    COLLECT_RE,
    cut_spans,
    object_spans,
    parse_jinja_fragment,
    resolve_parameter_conditions,
    resolve_version_conditions,
    serialise_jinja_fragment,
)
from .textfiles import files_under, read_text, write_text
from .query import has_key

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Jinja2 template-preserving helpers
# ---------------------------------------------------------------------------


# The test procedure that runs the significant_text operations is named after the aggregation too.
# PPL is OpenSearch's language: what Solr runs is a statement of its SQL handler (or a streaming expression, or a select request), as the
# operations are named; the procedures that run them are named by the same word
_SOLR_TEST_PROCEDURES = {"significant-text": "relatedness", "ppl": "sql", "ppl-test": "sql-test"}


def detect_workload_format_from_file(workload_dir: str) -> bool:
    """
    Read ``workload.json`` from ``workload_dir`` and detect if it is OpenSearch format.

    Args:
        workload_dir: Path to the workload directory containing ``workload.json``

    Returns:
        True if the workload is OpenSearch format (needs conversion), False if Solr format.

    Raises:
        FileNotFoundError: If workload.json is not found in workload_dir
        ValueError: If workload.json is not valid JSON
    """
    workload_path = os.path.join(workload_dir, "workload.json")
    if not os.path.isfile(workload_path):
        # Check for .json extension variants
        for name in ("workload.json", "workload.yaml"):
            candidate = os.path.join(workload_dir, name)
            if os.path.isfile(candidate):
                workload_path = candidate
                break
        else:
            raise FileNotFoundError(f"No workload.json found in: {workload_dir}")

    workload_dict = load_workload_json(workload_path)
    return is_opensearch_workload(workload_dict)


def is_already_converted(output_dir: str) -> bool:
    """
    Check if the output directory already contains a converted workload.

    Args:
        output_dir: Path to the candidate output directory

    Returns:
        True if ``CONVERTED.md`` exists in ``output_dir`` (already converted)
    """
    return os.path.isfile(os.path.join(output_dir, CONVERTED_MARKER))


def _restoring_geo_setup(convert):
    """``geo_rpt`` belongs to the workload being converted; a translation made outside a conversion keeps the prefix-tree form."""
    @functools.wraps(convert)
    def wrapper(*args, **kwargs):
        try:
            return convert(*args, **kwargs)
        finally:
            conversion_setup["geo_rpt"] = True
    return wrapper


@_restoring_geo_setup
def convert_opensearch_workload(source_dir: str, output_dir: str, workload_params: dict | None = None, shape_field_type: str = "rpt",
                                share_parts: bool = False) -> dict:
    """
    Convert an OpenSearch Benchmark workload into ``output_dir`` (see ``_convert_into``).

    An output folder that already holds files is not converted into: several steps keep what is there, so the result would mix
    two conversions. The workload is converted into an empty folder beside it and copied over, which replaces every file the
    conversion writes and keeps the others.
    """
    target = os.path.abspath(output_dir)
    if not (os.path.isdir(target) and os.listdir(target)):
        return _convert_into(source_dir, output_dir, workload_params, shape_field_type, share_parts)
    parent = os.path.dirname(target)
    with tempfile.TemporaryDirectory(dir=parent, prefix=".converting-") as stage:
        result = _convert_into(source_dir, os.path.join(stage, os.path.basename(target)), workload_params, shape_field_type, share_parts,
                               os.path.join(parent, "common_operations"))
        # the stage holds the output and any shared folder a fragment names beside it. Only contents are moved over: copytree
        # would also give the folders that exist, the parent of the output among them, the permissions of the temporary one
        # an operation may name a file of the output by its path from the root: the temporary folder is taken out of it
        staged = os.path.basename(stage) + os.sep
        for root, _dirs, files in os.walk(stage):
            into = os.path.normpath(os.path.join(parent, os.path.relpath(root, stage)))
            os.makedirs(into, exist_ok=True)
            for name in files:
                with open(os.path.join(root, name), "rb") as source:
                    content = source.read()
                with open(os.path.join(into, name), "wb") as destination:
                    destination.write(content.replace(staged.encode(), b""))
        # a part that an earlier conversion wrote into the output and this one shared is left over there: nothing collects it now
        for relative in removed_parts:
            leftover = os.path.join(target, relative)
            if os.path.isfile(leftover):
                os.remove(leftover)
    result["output_dir"] = target
    result["issues"] = [issue.replace(staged, "") for issue in result["issues"]]
    return result


def _reset_conversion(source_dir, output_dir, workload_params, shape_field_type):
    """Empty what the last conversion left and set what the whole of this one reads. Before every other stage."""
    source_variables.clear()
    source_variables.update(workload_params or {})
    source_workload[0] = os.path.basename(os.path.abspath(source_dir))
    output_folder[0] = output_dir
    from .schema import set_shape_field_type
    set_shape_field_type(shape_field_type)
    renamed_operations.clear()
    renamed_operations.update(METRICS_OPERATIONS)
    sql_operations.clear()
    excluded_operations.clear()
    default_search_field[0] = "_text_"
    search_pipeline_bodies.clear()
    ingest_chains.clear()
    ingest_refused.clear()
    geoip_operations.clear()
    reindex_targets.clear()
    hybrid_workload[0] = has_hybrid_query(source_dir)
    set_search_pipelines({})
    registered_transforms.clear()
    transform_waits.clear()
    skip_reasons.clear()
    solr_field_types.clear()
    collection_catalog.clear()
    excluded_procedures.clear()
    all_indices.clear()
    conversion_setup.update(collection=None, shards=1, replicas=0, source_shards=1,
                  sorted=declares_index_sort(source_dir) or declares_fast_settings(source_dir))
    collections_with_objects.clear()
    set_nested_fields_present(False)
    set_nested_leaf_types({})
    set_range_fields(())
    reset_text_fields()
    set_unanalysed_fields(())
    set_schema_fields(())
    registers_embedding_model.clear()
    set_bound_defaults(_BOUND_DEFAULTS.get(os.path.basename(os.path.abspath(source_dir)), {}))
    ppl.set_optional_keys(_OPTIONAL_GROUP_KEYS.get(os.path.basename(os.path.abspath(source_dir)), ()))
    epoch_date_fields.clear()
    geo_point_field_names.clear()
    geo_ll_fields.clear()
    conversion_setup["geo_polygon"] = False
    conversion_setup["geo_rpt"] = True
    conversion_setup["default_timeout"] = False
    zoneless_date_fields.clear()
    coerced_integer_fields.clear()
    string_fields.clear()
    declared_collections.clear()
    expression_functions.clear()
    expression_geo_fields.clear()
    # read while one fragment or one query is converted; empty them too, for a conversion after one that stopped halfway
    jinja_tokens.clear()
    removed_parts.clear()
    take_translation_notes()


def _read_field_facts(rendered_workload, source_dir, issues):
    """What the mappings, the queries and the ingest pipelines say about the fields. The config sets and the bulk operations
    read it."""
    collect_ingest_pipelines(rendered_workload)
    epoch_date_fields.update(collect_epoch_date_fields(rendered_workload, source_dir, issues))
    geo_point_field_names.update(collect_geo_point_fields(rendered_workload, source_dir))
    geo_ll_fields.update(collect_geo_ll_fields(rendered_workload))
    conversion_setup["geo_polygon"] = has_key(rendered_workload, "geo_polygon") or has_polygon_shape(rendered_workload)
    conversion_setup["geo_rpt"] = has_key(rendered_workload, "geo_polygon") or has_key(rendered_workload, "geohash_grid")
    conversion_setup["default_timeout"] = has_key(rendered_workload, DEFAULT_TIMEOUT_SETTING)
    zoneless_date_fields.update(collect_zoneless_date_fields(rendered_workload, source_dir))
    coerced_integer_fields.update(collect_coerced_integer_fields(rendered_workload, source_dir))
    string_fields.update(collect_string_fields(rendered_workload, source_dir))


def _declare_collections(rendered_workload, source_dir, issues):
    """The collections the workload declares, and the shards, replicas and default search field of a single one."""
    workload_name = os.path.basename(os.path.abspath(source_dir))
    unused = {name: why for (workload, name), why in UNUSED_COLLECTIONS.items() if workload == workload_name}
    for name, why in unused.items():
        if any(index.get("name") == name for index in rendered_workload.get("indices", [])):
            issues.append(f"collection '{name}' is not declared: {why}")
    all_indices[:] = rendered_workload.get("indices", [])
    rendered_workload["indices"] = [i for i in rendered_workload.get("indices", []) if i.get("name") not in unused]
    indices = rendered_workload["indices"]
    unused_collections[:] = list(unused)
    declared_collections.extend(index["name"] for index in indices if index.get("name"))
    if len(indices) == 1 and indices[0].get("name"):
        conversion_setup["collection"] = indices[0]["name"]
        body_file = indices[0].get("body")
        body_path = os.path.join(source_dir, body_file) if body_file else None
        if body_path and os.path.isfile(body_path):
            body_text = read_text(body_path)
            replicas = index_default(body_text, "number_of_replicas")
            if replicas is not None:
                conversion_setup["replicas"] = replicas
            # One shard, as solr-orbit-workloads creates its collections, whatever the OpenSearch default is
            shards = index_default(body_text, "number_of_shards")
            conversion_setup["source_shards"] = shards or 1
            default_search_field[0] = index_search_field(body_text) or "_text_"
            if shards is not None and shards != conversion_setup["shards"]:
                issues.append(f"create-collection: num_shards defaults to {conversion_setup['shards']}, as in solr-orbit-workloads; "
                              f"the OpenSearch Benchmark workload defaults number_of_shards to {shards}")


def _write_converted_files(workload_path, rendered_workload, source_dir, output_dir, issues, skipped):
    """Write the output: config sets, ``workload.json``, operations, procedures and the copied files. Needs the facts and the
    collections."""
    # --- Generate configsets from index mappings ---
    generate_configsets_from_indices(rendered_workload, source_dir, output_dir, issues)

    # --- Write converted workload.json (template-preserving) ---
    _write_converted_workload_json(workload_path, rendered_workload, output_dir, issues, skipped)
    collection_catalog.update(catalog_of_collections(rendered_workload, output_dir))

    # --- Process operations / test_procedures fragment files referenced via benchmark.collect() ---
    _process_collected_files(source_dir, output_dir, issues, skipped)

    # --- Convert challenges / test procedures (inline, if present) ---
    for key in ("challenges", "test_procedures"):
        if isinstance(rendered_workload.get(key), list):
            _convert_procedures(rendered_workload[key], rendered_workload, source_dir, output_dir, issues, skipped)

    # --- Copy auxiliary files (Python param sources, templates, etc.) ---
    # Skip index body files (e.g. index.json) — replaced by generated configsets
    index_body_files = {
        index.get("body")
        for index in rendered_workload.get("indices", [])
        if index.get("body")
    }
    copy_auxiliary_files(source_dir, output_dir, skip_files=index_body_files, issues=issues)

    # --- Follow external benchmark.collect() refs and make the workload self-contained ---
    _process_external_collected_files(source_dir, output_dir, issues, skipped)


def _give_solr_names(source_dir, output_dir, issues):
    """Give the written files Solr's names and setup steps, and make the variants of the config sets for sorted and fast
    procedures. Needs every file written."""
    rename_operation_references(output_dir, renamed_operations)
    _mark_sql_procedures(output_dir, issues)
    write_workloads_parts(output_dir, issues)
    write_workloads_tasks(output_dir, issues)
    add_reindex_target(output_dir, issues)
    drop_inert_keys(output_dir)
    rename_corpus_target(output_dir)
    name_solr_in_descriptions(output_dir)
    describe_workload(output_dir)
    sort_indexes(output_dir, issues, source_dir)
    fast_indexes(output_dir, issues)
    write_tasks_per_collection(output_dir)


def _take_out_left_out(source_dir, output_dir, issues, skipped):
    """Take out the tasks, branches and fragments of what was left out, then rename the procedures. Needs the operations under
    their final names."""
    remove_excluded_tasks(output_dir, conversion_setup["collection"] or os.path.basename(os.path.abspath(source_dir)), issues, skipped,
                           os.path.basename(os.path.abspath(source_dir)))
    _open_loop_comma(output_dir)
    _add_model_upload(output_dir, issues)
    _translate_index_settings(output_dir)
    drop_snapshot_branch(output_dir, issues)
    drop_left_out_branches(output_dir, issues)
    remove_empty_operation_files(output_dir)
    rename_test_procedures(output_dir, _SOLR_TEST_PROCEDURES)
    rename_ppl_parts(output_dir)


def _finish_config_sets(source_dir, output_dir, issues):
    """Complete the config sets and the setup fragments. The nested variant comes last: it is made from the finished flat
    config set and from setup fragments that have their names."""
    # --- Register the expression functions the operations call ---
    add_expressions_to_configset(output_dir)

    rename_setup_parts(output_dir, issues)
    _take_geoip_configsets(output_dir)
    _apply_default_search_timeout(source_dir, output_dir, conversion_setup["collection"], issues)
    lengthen_optimize_timeout(output_dir)
    drop_unused_catch_all_field(output_dir)
    # after the setup fragments have their names and the flat config set is final, both of which the variant is made from
    add_nested_chunks(source_dir, output_dir, issues)


def _write_report(source_dir, output_dir, issues, skipped, workload_params, share_parts, shared_folder):
    """Name the collections, drop the parameter files nothing reads, and write ``CONVERTED.md``. Last, since it reports all the
    rest."""
    # --- Write CONVERTED.md marker ---
    todos = workload_py_todos(output_dir, skipped, issues)
    tool_scripts_naming_left_out_operations(output_dir, skipped, issues)
    issues.extend(take_translation_notes())
    issues.extend(rename_index_name_parameter(output_dir))
    issues.extend(parameterise_collection_name(output_dir))
    leave_out_parameter_files_of_what_is_left_out(output_dir, source_dir, skipped, workload_params)
    drop_index_body_parameter(output_dir)
    leave_out_parameter_files_without_counterpart(output_dir, skipped)
    pass_ef_search_to_vector_search(output_dir)
    if workload_params:
        drop_unused_parameters(output_dir, issues)
    # after the collection names are parameters and before the report: it moves parts the steps before it read and write
    if share_parts:
        share_common_parts(output_dir, issues, shared_folder)
    write_converted_marker(output_dir, source_dir, skipped, issues, todos)


def _convert_into(source_dir: str, output_dir: str, workload_params: dict | None, shape_field_type: str, share_parts: bool = False,
                  shared_folder: str = None) -> dict:
    """
    Convert an OpenSearch Benchmark workload to a Solr-native workload.

    The workload is rendered and read, the config sets are generated from its index mappings, ``workload.json``, the operations and
    the procedures are converted, the passes over the written files give them Solr's names and take out what was left out, and
    ``CONVERTED.md`` is written. ``corpora`` are kept as they are.

    Args:
        source_dir: Path to the source OpenSearch workload directory
        output_dir: Path where the Solr workload will be written (created if absent)
        shape_field_type: ``rpt`` (default) or ``rptg``, the Solr type of a ``geo_shape`` field (see ``schema.SHAPE_FIELD_TYPES``)
        share_parts: write the setup steps every workload takes to ``common_operations/`` beside the output and call them
        shared_folder: the folder to compare the shared parts with, when the output is put together somewhere else first

    Returns:
        Dict with:
          - ``output_dir``: absolute path to the converted workload
          - ``issues``: list of warning strings about approximations or limitations
          - ``skipped``: list of operation names that were removed (unsupported ops)
    """
    _reset_conversion(source_dir, output_dir, workload_params, shape_field_type)
    issues = []
    skipped = []

    workload_path = os.path.join(source_dir, "workload.json")
    if not os.path.isfile(workload_path):
        raise FileNotFoundError(f"workload.json not found in: {source_dir}")

    # Ensure output directory exists
    os.makedirs(output_dir, exist_ok=True)

    # --- Analyse the workload (renders Jinja2 to get the full structure) ---
    rendered_workload = load_workload_json(workload_path)
    # the stages in the order they need one another
    _read_field_facts(rendered_workload, source_dir, issues)
    _declare_collections(rendered_workload, source_dir, issues)
    _write_converted_files(workload_path, rendered_workload, source_dir, output_dir, issues, skipped)
    _give_solr_names(source_dir, output_dir, issues)
    _take_out_left_out(source_dir, output_dir, issues, skipped)
    _finish_config_sets(source_dir, output_dir, issues)
    _write_report(source_dir, output_dir, issues, skipped, workload_params, share_parts, shared_folder)

    logger.info(
        "Workload conversion complete: %s → %s (%d ops, %d skipped, %d issues)",
        source_dir, output_dir, 0, len(skipped), len(issues),
    )

    return {
        "output_dir": os.path.abspath(output_dir),
        "issues": issues,
        "skipped": skipped,
    }


# ---------------------------------------------------------------------------
# Internal helpers
# ---------------------------------------------------------------------------


# Fields that documents of a workload lack, among the documents its PPL statements group (136 rows of the full elb_logs corpus have no
# user_agent): PPL keeps their group, a streaming facet drops it, so the statement gets a second facet for them.
_OPTIONAL_GROUP_KEYS = {"elb_logs": ("user_agent",)}
# The data range of a workload whose histograms are not bounded by their queries. A week of OpenSearch's date_histogram starts on a Monday
# and its fixed intervals count from the epoch, so the start is a Monday that is also a multiple of 2000 days: 1997-05-19. TAVG is in tenths
# of a degree and runs from -129.6 to 3045.3 on the full corpus; its buckets are 10 wide and start at a multiple of 10.
_BOUND_DEFAULTS = {"noaa": {"date_range_start": "1997-05-19T00:00:00Z", "date_range_end": "2017-01-01T00:00:00Z",
                            "TAVG_histogram_start": "-130", "TAVG_histogram_end": "3050"},
                   # the same corpus; its histogram is monthly (calendar_interval 1M), so the first bucket starts on the first of a month
                   "noaa_semantic_search": {"date_range_start": "1997-05-01T00:00:00Z", "date_range_end": "2017-01-01T00:00:00Z"},
                   # Measured on the full corpus of each (big5-histogram-bounds and http_logs notes): the first and last hour that hold a
                   # document, the lowest and highest metrics.size (1000 to 9999) and size (0 to 2891900 plus the last bucket)
                   "big5": {"date_range_start": "2023-01-01T00:00:00Z", "date_range_end": "2023-01-13T02:00:00Z",
                            "metrics_size_histogram_start": "1000", "metrics_size_histogram_end": "10000"},
                   "http_logs": {"date_range_start": "1998-04-30T19:00:00Z", "date_range_end": "1998-06-14T21:00:00Z",
                                 "size_histogram_start": "0", "size_histogram_end": "2891900"},
                   # the first and last day of the hosted corpus's 56,048,585 documents
                   "elb_logs": {"date_range_start": "2026-09-14T00:00:00Z", "date_range_end": "2026-10-10T00:00:00Z"},
                   "nested": {"date_range_start": "2008-07-01T00:00:00Z", "date_range_end": "2016-04-01T00:00:00Z"},
                   # July 2013, the month the hits were collected in; the last EventTime of the test-mode sample is just past its end
                   "clickbench": {"date_range_start": "2013-07-01T00:00:00Z", "date_range_end": "2013-08-02T00:00:00Z"},
                   "pmc": {"date_range_start": "2006-02-01T00:00:00Z", "date_range_end": "2016-05-01T00:00:00Z"}}


# The model an update chain of the config set names (TEXT_TO_VECTOR_MODEL) is a reference to an embedding service, uploaded to the model store of the
# collection, which lives in the collection's config set and so goes with the collection when the procedure deletes it: the upload is a task between the
# creation of the collection and the first task that indexes. The address of the service is the user's. The upload reaches one replica; the others
# read the store when the collection is reloaded, and until then they refuse every document ("the model ... can't be found in the store", measured
# with two replicas), so a reload follows.
_MODEL_UPLOAD_TASK = (
    '{"name": "upload-text-to-vector-model", "operation": {"operation-type": "raw-request", "method": "PUT", '
    '"path": "/solr/%(collection)s/schema/text-to-vector-model-store", "body": {"name": "%(model)s", '
    '"class": "dev.langchain4j.model.openai.OpenAiEmbeddingModel", "params": {'
    '"baseUrl": "{{ embedding_base_url | default(\'http://localhost:8000/v1\') }}", '
    '"apiKey": "{{ embedding_api_key | default(\'none\') }}", '
    '"modelName": "{{ embedding_model_name | default(\'all-mpnet-base-v2\') }}", '
    '"timeout": 120, "maxRetries": 1}}}}, '
    '{"name": "reload-collection-with-the-model", "operation": {"operation-type": "raw-request", "method": "GET", '
    '"path": "/solr/admin/collections?action=RELOAD&name=%(collection)s&wt=json"}}')


# The request of the vectorsearch `index-settings` procedure: OpenSearch's PUT <index>/_settings takes the user's `index_settings`. Solr's request
# for a collection's settings is the Config API, POST /solr/<collection>/config, whose `set-property` command takes Solr's own keys (the
# user's `index_settings` are then Solr's, e.g. {"updateHandler.autoSoftCommit.maxTime": 31000}), and which writes the change to the config set
# the collection shares, so it applies to every collection made from that config set.
_INDEX_SETTINGS_TASK = re.compile(r'("method"\s*:\s*)"PUT"(\s*,\s*"path"\s*:\s*"/)(\{\{.*?\}\})/_settings"(\s*,\s*"body"\s*:\s*)(\{\{.*?\}\})')


def _translate_index_settings(output_dir: str):
    """Turn the PUT of index settings of the procedures into a Config API ``set-property`` request."""
    folder = os.path.join(output_dir, "test_procedures")
    for root, _dirs, files in os.walk(folder) if os.path.isdir(folder) else []:
        for entry in files:
            if not entry.endswith(".json"):
                continue
            path = os.path.join(root, entry)
            text = read_text(path)
            changed = _INDEX_SETTINGS_TASK.sub(
                lambda m: '%s"POST"%ssolr/%s/config"%s{"set-property": %s}' % (m.group(1), m.group(2), m.group(3), m.group(4), m.group(5)), text)
            if changed != text:
                changed = changed.replace(
                    "PUT index_settings to the target index's _settings. Dynamic settings only; static settings need a closed index.",
                    "POST index_settings, with Solr's keys, as a set-property command to the Config API of the target collection. "
                    "The change is written to the config set the collection shares.")
                write_text(path, changed)


# A fragment of tasks that opens with a loop (``{% for pct in ... %},{task}{% endfor %}``) has the comma that joined the loop to the task
# before it. When that task was left out, the fragment starts with the comma; the loop then writes it between its own iterations.
# And a procedure that collects such a fragment has a comma before the collect (or nothing but the collect), so when the list the loop
# runs over is empty the procedure would end in a comma: the collect, with the comma, is written only when there is a list.
_LEADING_LOOP_COMMA = re.compile(r'\A(\s*\{%-?\s*for\b[^%]*?\bin\s+([^%|]*?)(?:\s*\|[^%]*)?%\})\s*,')


_WHOLLY_CONDITIONAL_PROCEDURE = re.compile(
    r'(\{\s*"name"\s*:\s*"[^"]+"(?:(?!\{\s*"name").)*?"schedule"\s*:\s*\[\s*)\{% if ([^%]*?) %\}(\{\{[^}]*\}\})\{% endif %\}(\s*\]\s*\})(\s*,)',
    re.DOTALL)


def _drop_with_list(match):
    head, listed, collect, tail, comma = match.groups()
    return "{% if " + listed + " %}" + head + collect + tail + comma + "{% endif %}"


def _open_loop_comma(output_dir: str):
    folder = os.path.join(output_dir, "test_procedures")
    if not os.path.isdir(folder):
        return
    opened = {}   # path of the fragment, relative to test_procedures/, and the list its loop runs over
    for path in files_under(folder):
        text = read_text(path)
        found = _LEADING_LOOP_COMMA.match(text)
        if found:
            opened[os.path.relpath(path, folder).replace(os.sep, "/")] = found.group(2).strip()
            changed = _LEADING_LOOP_COMMA.sub(lambda m: m.group(1) + "{% if not loop.first %},{% endif %}", text, count=1)
            write_text(path, changed)
    for path in files_under(folder):
        text = read_text(path)
        changed = text
        for part, listed in opened.items():
            call = r'\{\{\s*benchmark\.collect\(\s*parts\s*=\s*"' + re.escape(part) + r'"\s*\)\s*\}\}'
            changed = re.sub(r'(,\s*)?(' + call + ')',
                             lambda m, listed=listed: "{% if " + listed + " %}" + (m.group(1) or "") + m.group(2) + "{% endif %}", changed)
        # a procedure with nothing in its schedule but that collect would have an empty schedule, which a workload may not have: it goes too
        changed = _WHOLLY_CONDITIONAL_PROCEDURE.sub(_drop_with_list, changed)
        if changed != text:
            write_text(path, changed)


def _add_model_upload(output_dir: str, issues: list):
    """Put the upload of the embedding model before the first task of each procedure that indexes, when the workload registered one."""
    collection = conversion_setup["collection"]
    folder = os.path.join(output_dir, "test_procedures")
    if not registers_embedding_model or not collection or not os.path.isdir(folder):
        return
    indexing = set()
    for entry in os.listdir(os.path.join(output_dir, "operations")) if os.path.isdir(os.path.join(output_dir, "operations")) else []:
        text = read_text(os.path.join(output_dir, "operations", entry))
        for start, end in object_spans(text).items():
            found = re.search(r'"name"\s*:\s*"([^"]+)"', text[start:end])
            if found and re.search(r'"operation-type"\s*:\s*"bulk-index"', text[start:end]):
                indexing.add(found.group(1))
    if not indexing:
        return
    task = re.compile(r'"operation"\s*:\s*"(%s)"' % "|".join(re.escape(n) for n in sorted(indexing)))
    # the indexing task sits in a procedure, or in a file the procedures share (neural_search: common_operations/index_append.json)
    files = []
    for top in (folder, os.path.join(output_dir, "common_operations")):
        files.extend(os.path.join(root, entry) for root, _dirs, entries in os.walk(top) for entry in sorted(entries) if entry.endswith(".json"))
    for path in sorted(files):
        entry = os.path.relpath(path, output_dir)
        text = read_text(path)
        first = None
        for start, end in sorted(object_spans(text).items()):
            head = text[start:end]
            head = head[:head.find("{", 1)] if "{" in head[1:] else head
            if task.search(head):
                first = start
                break
        if first is None:
            continue
        line_start = text.rfind("\n", 0, first) + 1
        indent = text[line_start:first]
        upload = _MODEL_UPLOAD_TASK % {"collection": collection, "model": TEXT_TO_VECTOR_MODEL}
        text = text[:first] + upload + ",\n" + indent + text[first:]
        write_text(path, text)
        issues.append(f"{entry}: the upload of the embedding model to the collection's model store is added before the first indexing task; "
                      f"set embedding_base_url to the address of an OpenAI-compatible embedding service (default http://localhost:8000/v1)")


def _rewrite_collection_entries(text: str):
    """The text with each entry of the "collections" array read by its position: an unused one cut, the body of the others replaced by the
    config set of its rendered name; None when the entries of the text are not the entries of the rendered workload.

    Matching an entry by its name fails when the name is a template whose value the conversion was given ("{{ n | default('x') }}" with n set),
    and a body that two entries share would give both the config set of the first."""
    array = re.search(r'"collections"\s*:\s*\[', text)
    if not array or not all_indices:
        return None
    # the array ends at its own "]", skipping strings and template tags
    depth, i, n = 1, array.end(), len(text)
    while i < n and depth:
        c = text[i]
        if c == '"':
            i += 1
            while i < n and text[i] != '"':
                i += 2 if text[i] == "\\" else 1
        elif c == "{" and i + 1 < n and text[i + 1] in "{%#":
            close = {"{": "}}", "%": "%}", "#": "#}"}[text[i + 1]]
            end = text.find(close, i + 2)
            i = n if end == -1 else end + 1
        elif c == "[":
            depth += 1
        elif c == "]":
            depth -= 1
        i += 1
    array_end = i
    spans = object_spans(text)
    entries, last_end = [], array.end()
    for start in sorted(s0 for s0 in spans if array.end() <= s0 < array_end):
        if start >= last_end:
            entries.append((start, spans[start]))
            last_end = spans[start]
    if len(entries) != len(all_indices):
        return None
    cuts, edits = {}, []
    for (start, end), index in zip(entries, all_indices):
        name = index.get("name")
        if name in unused_collections:
            cuts[(start, end)] = f"collection '{name}'"
            continue
        body = re.search(r'"body"\s*:\s*"[^"]*"', text[start:end])
        if name and index.get("body") and body:
            edits.append((start + body.start(), start + body.end(), _configset_entry(name)))
    for a, b, new in sorted(edits, reverse=True):
        text = text[:a] + new + text[b:]
        shift = len(new) - (b - a)
        cuts = {(cs + (shift if cs > a else 0), ce + (shift if cs > a else 0)): why for (cs, ce), why in cuts.items()}
    if cuts:
        text, _ = cut_spans(text, cuts)
    return text


def _configset_entry(collection: str) -> str:
    """The config set of a collection entry of workload.json: its folder, and its name when that is not the collection's."""
    named = configset_name(collection)
    return (f'"configset": "{named}", ' if named != collection else "") + f'"configset-path": "configsets/{named}"'


def _write_converted_workload_json(
    workload_path: str, rendered_workload: dict, output_dir: str, issues: list, skipped: list
):
    """
    Write the converted workload.json to *output_dir*, preserving Jinja2 template syntax.

    Strategy: read the raw file text and apply targeted text replacements rather than
    round-tripping through JSON serialisation (which would strip all Jinja2 directives).
    """
    raw_text = read_text(workload_path)

    # 1. Rename "indices": → "collections":  (top-level key rename)
    #    Use word-boundary to avoid false matches like "field_indices"
    converted_text = re.sub(r'(?m)^(\s*)"indices"\s*:', r'\1"collections":', raw_text)
    by_position = _rewrite_collection_entries(converted_text)
    if by_position is not None:
        converted_text = by_position
    elif unused_collections:
        cuts = {}
        for start, end in object_spans(converted_text).items():
            head = converted_text[start:end]
            head = head[:head.find("{", 1)] if "{" in head[1:] else head
            found = re.search(r'"name"\s*:\s*"([^"]+)"', head)
            if found and found.group(1) in unused_collections and '"operation' not in head:
                cuts[(start, end)] = f"collection '{found.group(1)}'"
        converted_text, _ = cut_spans(converted_text, cuts)

    # 2. Replace "body": "<index_file>" → "configset-path": "configsets/<name>" for each index.
    #    Index specs use "body" as a string file path; operation "body" fields are dicts/objects,
    #    so a string-value match is safe here.
    for index in ([] if by_position is not None else rendered_workload.get("indices", [])):
        name = index.get("name")
        body_file = index.get("body")
        if name and body_file:
            configset_path = _configset_entry(name)
            # the file name is often a template, "{{ index_body | default('index.json') }}": it is the same index entry
            converted_text = re.sub(
                rf'"body"\s*:\s*"(?:{re.escape(body_file)}|\{{\{{[^"]*?{re.escape(body_file)}[^"]*?\}}\}})"',
                configset_path,
                converted_text,
            )
            # a body that names a template variable ("{{ index_body }}") is the same file, once for each index
            # the name too can be a variable of the parameters the conversion was given, when the workload has the one index
            # with several, a name that is a template counts when it holds the rendered name as its default: "{{ n | default('target_index') }}"
            named = (rf'(?:{re.escape(name)}|\{{\{{[^"]*\}}\}})' if len(rendered_workload.get("indices", [])) == 1
                     else rf'(?:{re.escape(name)}|\{{\{{[^"}}]*default\(\s*[\'"]{re.escape(name)}[\'"]\s*\)[^"}}]*\}}\}})')
            converted_text = re.sub(
                rf'("name"\s*:\s*"{named}"\s*,\s*)"body"\s*:\s*"\{{\{{[^"]*\}}\}}"',
                lambda m: m.group(1) + configset_path,
                converted_text,
            )

    # 3. If the workload inlines operations in "challenges" (not via benchmark.collect()),
    #    perform in-text operation-type renames and inline body translations.
    # For workloads using benchmark.collect(), operations are in separate files and
    # will be processed by _process_collected_files().
    uses_collect = "benchmark.collect" in raw_text
    if not uses_collect:
        converted_text = _apply_inline_conversions(converted_text, issues, skipped)

    out_path = os.path.join(output_dir, "workload.json")
    write_text(out_path, converted_text)


def _apply_inline_conversions(text: str, issues: list, skipped: list) -> str:
    """
    Apply operation-type renames and search body translations to inline workload text.

    Used for workloads that embed operations directly in workload.json (no benchmark.collect()).
    """
    try:
        parsed, tokens = parse_jinja_fragment(text)
        # parsed is the full workload dict with placeholder values

        # Rename indices → collections
        if "indices" in parsed:
            parsed["collections"] = parsed.pop("indices")

        # Convert operations (filter out those skipped by _convert_operation)
        parsed["operations"] = [
            op for op in parsed.get("operations", [])
            if not isinstance(op, dict) or convert_operation(op, issues, skipped, "", "")
        ]

        # Convert the schedules of the procedures written in the workload
        for key in ("challenges", "test_procedures"):
            if isinstance(parsed.get(key), list):
                parsed[key] = _convert_procedures(parsed[key], parsed, "", "", issues, skipped)

        return serialise_jinja_fragment(parsed, tokens)
    except Exception as exc:
        issues.append(f"Inline conversion failed, falling back to text-only: {exc}")
        return text


def _convert_task_items(ops_list: list, tokens: list, issues: list, skipped: list, defined=frozenset()):
    """Convert the tasks of a fragment that is a list of schedule tasks, in place: the operation each one names or defines.

    A string that is the name of an operation the workload defines (*defined*) refers to it and is left as it is; any other
    string is an operation type of OpenSearch Benchmark and is renamed."""
    for item in ops_list:
        if not isinstance(item, dict):
            continue
        op = item.get("operation")
        was_refresh = is_refresh(op)
        if isinstance(op, str):
            setup = setup_operation(op)
            if setup:
                item["operation"] = setup
            else:
                new_op = OP_MAP.get(op)
                if new_op and new_op != op and op not in defined:
                    item["operation"] = new_op
        elif isinstance(op, dict):
            held = re.fullmatch(r"__J_(\d+)__", str(op.get("index", "")))
            if op.get("operation-type") in ("delete-index", "create-index") and held and tokens[int(held.group(1))][1]:
                # the collection a setup step names by a template is read as that template, not as its placeholder
                op["index"] = tokens[int(held.group(1))][0]
            convert_operation(op, issues, skipped, "", "")
        if was_refresh and "name" in item:
            item["name"] = commit_task_name(item["name"])


def _holds_opensearch_search(text):
    """Whether *text* (an operations file) defines a search whose body has a ``query`` that is an object, as OpenSearch's DSL writes it."""
    return (re.search(r'"operation-type"\s*:\s*"(?:search|paginated-search|scroll-search)"', text) is not None
            and re.search(r'"body"\s*:\s*\{(?:[^{}]|\{[^{}]*\})*?"query"\s*:\s*\{', text, re.DOTALL) is not None)


def _operation_names_of(text, base_dir, seen=None):
    """The operation names a procedure's text names, in the files it collects too."""
    seen = set() if seen is None else seen
    names = set(re.findall(r'"operation"\s*:\s*"([^"]+)"', text))
    for part in re.findall(r'benchmark\.collect\(\s*parts\s*=\s*"([^"]+)"', text):
        path = os.path.normpath(os.path.join(base_dir, part))
        if path in seen or not os.path.isfile(path):
            continue
        seen.add(path)
        with open(path, encoding="utf-8") as f:
            names |= _operation_names_of(f.read(), os.path.dirname(path), seen)
    return names


def _mark_sql_procedures(output_dir, issues):
    """A procedure that runs a statement of Solr's SQL handler is not the default and says that it needs the module sql.

    Without the module the handler answers an error, so a run of the default procedure would fail on every such task."""
    if not sql_operations:
        return
    root = os.path.join(output_dir, "test_procedures")
    for path in files_under(root):
        folder = os.path.dirname(path)
        text = read_text(path)
        spans = object_spans(text)
        procedures = [(a, b) for a, b in spans.items() if re.search(r'"schedule"\s*:\s*\[', text[a:b])
                      and not any(x < a and b < y and re.search(r'"schedule"\s*:\s*\[', text[x:y]) for x, y in spans.items())]
        edits = []
        for a, b in procedures:
            block = text[a:b]
            if not (_operation_names_of(block, folder) & sql_operations):
                continue
            named = re.search(r'"name"\s*:\s*"([^"]+)"', block)
            if named and (source_workload[0], named.group(1)) in EXCLUDED_PROCEDURES:
                continue  # it is removed with its reason; a note that it needs the module would be about nothing
            new = re.sub(r'("default"\s*:\s*)true', r"\1false", block, count=1)
            if SQL_MODULE_NOTE not in new:
                if re.search(r'"description"\s*:\s*"', new):
                    new = re.sub(r'("description"\s*:\s*"(?:[^"\\]|\\.)*?)"', lambda m: m.group(1) + (" " if m.group(1)[-1:] in ".!?" else ". ") + SQL_MODULE_NOTE + '"',
                                 new, count=1)
                else:
                    new = re.sub(r'("name"\s*:\s*"[^"]*",)', lambda m: m.group(1) + ' "description": "%s",' % SQL_MODULE_NOTE, new, count=1)
            if new != block:
                edits.append((a, b, new))
                name = re.search(r'"name"\s*:\s*"([^"]+)"', block)
                issues.append("procedure '%s' runs statements of Solr's SQL handler: it is not the default and needs the module sql"
                              % (name.group(1) if name else "?"))
        for a, b, new in sorted(edits, reverse=True):
            text = text[:a] + new + text[b:]
        if edits:
            write_text(path, text)


def _process_collected_files(source_dir: str, output_dir: str, issues: list, skipped: list):
    """
    Process JSON fragment files referenced via benchmark.collect() in workload.json.

    Scans ``operations/`` and ``test_procedures/`` sub-directories, parses each JSON
    fragment using Jinja2-placeholder substitution, applies operation conversions, and
    writes the result to the corresponding location in *output_dir*.
    """
    for subdir in ("operations", "test_procedures"):
        src_subdir = os.path.join(source_dir, subdir)
        if not os.path.isdir(src_subdir):
            continue
        dst_subdir = os.path.join(output_dir, subdir)
        os.makedirs(dst_subdir, exist_ok=True)

        # a fragment can sit in a folder of its own (test_procedures/common/schedule.json) and be named by
        # benchmark.collect(parts="common/schedule.json"), so every .json below the folder is converted
        fragments = sorted(os.path.relpath(os.path.join(root, entry), src_subdir)
                           for root, _dirs, entries in os.walk(src_subdir) for entry in entries if entry.endswith(".json"))
        for filename in fragments:
            src_path = os.path.join(src_subdir, filename)
            dst_path = os.path.join(dst_subdir, filename)
            os.makedirs(os.path.dirname(dst_path), exist_ok=True)

            with open(src_path, encoding="utf-8") as f:
                raw = resolve_version_conditions(f.read())

            failure = None
            try:
                ops_list, tokens = parse_jinja_fragment(raw, wrap_array=True)
            except ValueError as exc:
                failure = exc
                decided = resolve_parameter_conditions(raw)
                if decided != raw:
                    # conditional members stay as they are, so the run's parameters still choose them; only what cannot be held
                    # that way is decided by the parameters of the conversion
                    try:
                        ops_list, tokens = parse_jinja_fragment(raw, wrap_array=True, members=True)
                        failure = None
                    except ValueError:
                        try:
                            ops_list, tokens = parse_jinja_fragment(decided, wrap_array=True)
                            raw, failure = decided, None
                            issues.append(f"{subdir}/{filename}: its Jinja2 conditions were decided by the parameters given to the "
                                          f"conversion, so the branches those parameters do not take are not in the output")
                        except ValueError:
                            pass
            if failure is not None:
                converted_ops = convert_operations_text(raw, issues, skipped)
                merges_converted = setup_text(converted_ops) if subdir == "test_procedures" else converted_ops
                if subdir == "operations" and _holds_opensearch_search(merges_converted):
                    # a search body in OpenSearch's DSL under a Solr workload answers 400 when it runs: stop, and say how to get it converted
                    raise ValueError(f"{subdir}/{filename}: cannot parse as JSON fragment ({failure}) and it holds a search whose body is "
                                     f"OpenSearch DSL, which a verbatim copy would ship untranslated; give the conversion the workload "
                                     f"parameters that decide its Jinja2 conditions (--workload-params)")
                how = "copied verbatim" if merges_converted == raw else "converted as text, not as JSON"
                issues.append(f"{subdir}/{filename}: cannot parse as JSON fragment ({failure}); {how}")
                if merges_converted == raw:
                    shutil.copy2(src_path, dst_path)
                else:
                    write_text(dst_path, merges_converted)
                continue

            if subdir == "test_procedures":
                setup_in_place(ops_list)
                ops_list = _convert_procedures(ops_list, {}, source_dir, output_dir, issues, skipped)
                # a fragment of schedule tasks (test_procedures/common/*.json, named by benchmark.collect) holds tasks, not procedures
                # (a task's `schedule` is the name of a scheduler, as in "shape"; a procedure's is a list of tasks)
                if any(isinstance(i, dict) and "operation" in i and not isinstance(i.get("schedule"), list) for i in ops_list):
                    defined = set()
                    ops_dir = os.path.join(source_dir, "operations")
                    for file_path in files_under(ops_dir):
                        root = os.path.dirname(file_path)
                        entry = os.path.basename(file_path)
                        with open(os.path.join(root, entry), encoding="utf-8") as f:
                            defined.update(re.findall(r'"name"\s*:\s*"([^"]+)"', f.read()))
                    _convert_task_items(ops_list, tokens, issues, skipped, defined)

            # Convert each operation in the fragment; filter out skipped ones
            if subdir == "operations":
                ops_list = [
                    op for op in ops_list
                    if not isinstance(op, dict) or convert_operation(op, issues, skipped, source_dir, output_dir)
                ]

            converted_text = serialise_jinja_fragment(ops_list, tokens, wrap_array=True)

            write_text(dst_path, converted_text)


def _convert_task(task, workload, source_dir, output_dir, issues, skipped):
    """
    Convert a single schedule task in-place.

    Renames operation types, translates search bodies, and removes unsupported ops. Returns False when the operation the
    task runs is left out, and the task must go with it.
    """
    if not isinstance(task, dict):
        return True

    op = task.get("operation")
    if isinstance(op, str):
        # Operation reference by name — look it up in workload["operations"]
        op_name = op
        op_def = _find_operation(workload, op_name)
        if op_def:
            convert_operation(op_def, issues, skipped, source_dir, output_dir)
        return True

    if isinstance(op, dict):
        loop = rest_loop(op)
        if loop:
            task["operation"] = loop[0]
            task.update(loop[1])
            if task.get("name") == loop[2][0]:
                task["name"] = loop[2][1]
            issues.append(f"{op.get('method')} {op.get('path')}: written as {LOOP_NOTES[loop[0]['operation-type']]}, "
                          f"{loop[1]['clients']} client every {loop[1]['target-interval']} s")
            return True
        return bool(convert_operation(op, issues, skipped, source_dir, output_dir))
    return True


def _register_transforms_of(tasks):
    """Register the inline ``create-transform`` operations of a schedule, those inside a ``parallel`` task too."""
    for task in tasks:
        if not isinstance(task, dict):
            continue
        parallel = task.get("parallel")
        if isinstance(parallel, dict) and isinstance(parallel.get("tasks"), list):
            _register_transforms_of(parallel["tasks"])
        operation = task.get("operation")
        if isinstance(operation, dict):
            register_transform(operation)


def _convert_schedule(tasks, workload, source_dir, output_dir, issues, skipped):
    """The tasks of a schedule with every inline operation converted: a task whose operation is left out goes, and so does a
    parallel task with nothing left in it."""
    # a delete comes before its create in a procedure, so every create is read first
    _register_transforms_of(tasks)
    kept = []
    for task in tasks:
        parallel = task.get("parallel") if isinstance(task, dict) else None
        if isinstance(parallel, dict) and isinstance(parallel.get("tasks"), list):
            before = len(parallel["tasks"])
            parallel["tasks"] = _convert_schedule(parallel["tasks"], workload, source_dir, output_dir, issues, skipped)
            if before and not parallel["tasks"]:
                issues.append("a parallel task is left out: every task in it was left out")
                continue
        elif not _convert_task(task, workload, source_dir, output_dir, issues, skipped):
            continue
        kept.append(task)
    return kept


def _convert_procedures(procedures, workload, source_dir, output_dir, issues, skipped):
    """The test procedures of a list with their schedules converted; one whose every task was left out is left out too."""
    kept = []
    for procedure in procedures:
        if isinstance(procedure, list):  # a file that is a list of procedures is wrapped once more by the fragment parser
            kept.append(_convert_procedures(procedure, workload, source_dir, output_dir, issues, skipped))
            continue
        schedule = procedure.get("schedule") if isinstance(procedure, dict) else None
        if isinstance(schedule, list):
            procedure["schedule"] = _convert_schedule(schedule, workload, source_dir, output_dir, issues, skipped)
            if schedule and not procedure["schedule"]:
                issues.append(f"procedure '{procedure.get('name', '?')}' is left out: every task of it was left out")
                continue
        kept.append(procedure)
    return kept


def _find_operation(workload, op_name):
    """Find an operation definition by name in workload["operations"]."""
    for op in workload.get("operations", []):
        if isinstance(op, dict) and op.get("name") == op_name:
            return op
    return None


def _take_geoip_configsets(output_dir: str):
    """In a procedure whose templated operation names one of the operations that index through the geoip chain for some value of a
    parameter, delete and create the collections with the config sets of the geoip variant when the parameter has that value (the
    delete names the config set it deletes, so the two steps name the same one)."""
    if not geoip_operations:
        return
    folder = os.path.join(output_dir, "test_procedures")
    collect = re.compile(r'\{\{\s*benchmark\.collect\(parts="[^"]*(?:create|delete)_collection\.json"\)\s*\}\}')
    templated = re.compile(r'"operation"\s*:\s*"([^"{}]*\{\{[^"]*\}\}[^"]*)"')
    tag = re.compile(r"\{\{\s*(\w+)\s*(?:\|[^}]*)?\}\}")
    for root, _dirs, files in os.walk(folder) if os.path.isdir(folder) else []:
        for entry in files:
            if not entry.endswith(".json"):
                continue
            path = os.path.join(root, entry)
            text = read_text(path)
            new_text = text
            for task in templated.finditer(text):
                template = task.group(1)
                parameters = tag.findall(template)
                if len(parameters) != 1:
                    continue
                pieces = tag.split(template)  # [before, parameter, after]
                regex = re.compile(re.escape(pieces[0]) + r'(?P<value>[^"]+?)' + re.escape(pieces[2]))
                values = [m.group("value") for name in geoip_operations if (m := regex.fullmatch(name))]
                at = new_text.find(template)
                start = new_text.rfind('"schedule"', 0, at)
                steps = [m for m in collect.finditer(new_text) if start < m.start() and m.end() <= at]
                if not values or not steps:
                    continue
                condition = f"{parameters[0]} is defined and (" + " or ".join(f'{parameters[0]} == "{value}"' for value in values) + ")"
                for step in reversed(steps):
                    whole = step.group(0)
                    new_text = (new_text[:step.start()] + "{% if " + condition + ' %}{% with configset_suffix="' + GEOIP_CONFIGSET_SUFFIX +
                                '" %}' + whole + "{% endwith %}{% else %}" + whole + "{% endif %}" + new_text[step.end():])
            if new_text != text:
                write_text(path, new_text)


# The value is an OpenSearch time value; timeAllowed takes milliseconds. -1 and 0 set nothing. A value that is no number with one
# of these units is passed on as it is, so that the searches fail on it instead of running without a timeout
_SET_TIMEOUT_TASK = """{%- set search_timeout = PARAMETER | default(-1) | string %}
{%- set timeout_factor = 1 if search_timeout.endswith('ms') else 1000 if search_timeout.endswith('s') else 60000 if search_timeout.endswith('m') else 3600000 if search_timeout.endswith('h') else 1 %}
{%- set timeout_number = search_timeout.rstrip('msh') | float(none) %}
{%- if search_timeout not in ('-1', '0') %}
{%- set time_allowed = search_timeout if timeout_number is none else (timeout_number * timeout_factor) | int %}
{
  "name": "set-default-search-timeout",
  "operation": {
    "operation-type": "raw-request",
    "method": "POST",
    "path": "/solr/{{ collection_name | default('COLLECTION') }}/config/params",
    "body": {"set": {"_SELECT": {"timeAllowed": "{{ time_allowed }}"}, "_QUERY": {"timeAllowed": "{{ time_allowed }}"}}}
  }
},
{%- endif %}"""  # noqa: E501


def _apply_default_search_timeout(source_dir: str, output_dir: str, collection: str, issues: list):
    """Set timeAllowed for the collection in the procedures that set search.default_search_timeout upstream.

    The setting is of the whole cluster and comes before the index is created. timeAllowed is a parameter set of the collection's
    config set, so the task goes after the step that creates the collection, and only when the parameter gives a timeout. The
    put-settings task itself is taken out with the other operations that have no runner.
    """
    collect = re.compile(r'\{\{\s*benchmark\.collect\(parts="[^"]*create_collection\.json"\)\s*\}\}')
    setting = re.compile(r'"%s"\s*:\s*"\{\{\s*(\w+)' % re.escape(DEFAULT_TIMEOUT_SETTING))
    folder = os.path.join(source_dir, "test_procedures")
    for root, _dirs, files in os.walk(folder) if os.path.isdir(folder) else []:
        for entry in sorted(files):
            if not entry.endswith(".json"):
                continue
            relative = os.path.relpath(os.path.join(root, entry), source_dir)
            source = read_text(os.path.join(root, entry))
            wanted = {}  # procedure name -> parameter
            for start, end in object_spans(source).items():
                procedure = re.match(r'\{\s*"name"\s*:\s*"([^"]+)"', source[start:end])
                parameter = setting.search(source, start, end)
                if procedure and '"schedule"' in source[start:end] and parameter:
                    wanted[procedure.group(1)] = parameter.group(1)
            path = os.path.join(output_dir, relative)
            if not wanted or not os.path.isfile(path):
                continue
            text = read_text(path)
            for name, parameter in wanted.items():
                spans = object_spans(text)
                found = [(start, end) for start, end in spans.items()
                         if re.match(r'\{\s*"name"\s*:\s*"%s"' % re.escape(name), text[start:end]) and '"schedule"' in text[start:end]]
                if not found:
                    continue  # the procedure is left out
                start, end = found[0]
                creates = [m.end() for m in collect.finditer(text, start, end)]
                creates += [e for s, e in spans.items() if start < s < end and (task := INLINE_TASK.match(text[s:e]))
                            and task.group(1) == "create-collection"]
                comma = re.compile(r"\s*,").match(text, min(creates)) if creates else None
                if not comma or not collection:
                    why = "no step creates the collection" if collection else "the workload has several collections"
                    issues.append(f"{relative}: {DEFAULT_TIMEOUT_SETTING} of procedure '{name}' is not set: {why}")
                    continue
                block = _SET_TIMEOUT_TASK.replace("PARAMETER", parameter).replace("COLLECTION", collection)
                text = text[:comma.end()] + "\n" + block + text[comma.end():]
                issues.append(f"{relative}: {DEFAULT_TIMEOUT_SETTING} of procedure '{name}' is set as timeAllowed of the collection "
                              f"(/select and /query) after it is created, when {parameter} gives a timeout")
            write_text(path, text)


def _process_external_collected_files(source_dir: str, output_dir: str, issues: list, skipped: list):
    """
    Make the converted workload self-contained by following external benchmark.collect() refs.

    Some workloads (e.g. geonames) reference shared operation fragments outside the workload
    directory via relative paths like ``../../common_operations/workload_setup.json``.
    Those files are not part of ``source_dir`` so they were not converted by
    ``_process_collected_files()``.

    This function:
      1. Scans every JSON file already written to ``output_dir`` for ``benchmark.collect()`` calls.
      2. Resolves each ``parts="..."`` path relative to the corresponding source file.
      3. If the resolved path falls **outside** ``source_dir`` (an "external" ref):
         a. Converts the external file (renames operation types, translates search bodies).
         b. Copies it into ``output_dir``, preserving the sub-directory name relative to
            ``source_dir``'s parent directory (e.g. ``common_operations/``).
         c. Rewrites the ``parts="..."`` value in the output file to the new relative path.
      4. Recurses into each newly created external file to handle nested ``benchmark.collect()``
         calls (e.g. ``workload_setup.json`` itself references ``delete_index.json`` etc.).
    """
    source_abs = os.path.abspath(source_dir)
    output_abs = os.path.abspath(output_dir)
    # Parent of source_dir (e.g. workloads/default/) — used to anchor external file paths
    source_parent = os.path.dirname(source_abs)
    # Guard: don't convert the same external file twice
    converted_dsts: set = set()

    def _ensure_external(ext_abs: str) -> str | None:
        """
        Convert *ext_abs* (an external source file) and write it to the mirrored location
        inside *output_abs*.  Returns the absolute destination path, or None on failure.
        """
        try:
            rel_from_parent = os.path.relpath(ext_abs, source_parent)
        except ValueError:
            return None  # Different drive (Windows) — skip
        if rel_from_parent.startswith(".."):
            return None  # Too far up the tree — can't mirror safely

        dst_abs = os.path.normpath(os.path.join(output_abs, rel_from_parent))

        if dst_abs in converted_dsts:
            return dst_abs  # Already done
        converted_dsts.add(dst_abs)

        if not os.path.isfile(ext_abs):
            issues.append(f"External benchmark.collect reference not found: {ext_abs}")
            return None

        os.makedirs(os.path.dirname(dst_abs), exist_ok=True)

        raw = read_text(ext_abs)

        converted = _convert_fragment_text(raw, issues, skipped)
        write_text(dst_abs, converted)

        # Recurse: the newly written file may itself have benchmark.collect() calls
        _process_one_file(dst_abs, ext_abs)
        return dst_abs

    def _convert_fragment_text(raw: str, issues: list, skipped: list) -> str:
        """
        Convert operation types in a fragment file (JSON or Jinja2-with-JSON).

        Tries structured parse+convert first; falls back to regex-based text rename.
        """
        try:
            ops_list, tokens = parse_jinja_fragment(raw, wrap_array=True)
            _convert_task_items(ops_list, tokens, issues, skipped)
            return serialise_jinja_fragment(setup_per_collection(ops_list), tokens, wrap_array=True)
        except ValueError:
            # Complex Jinja2 — fall back to text substitution for known op-type strings
            result = convert_operations_text(raw, issues, skipped)
            # the parsed path renames this key in _convert_operation; do the same here
            result = re.sub(r'"max-num-segments"(\s*:)', r'"max-segments"\1', result)
            result = setup_text(result)
            for old_op, new_op in OP_MAP.items():
                if old_op != new_op:
                    result = re.sub(
                        rf'(:\s*"){re.escape(old_op)}(")',
                        rf'\1{new_op}\2',
                        result,
                    )
            return result

    def _process_one_file(out_file_abs: str, src_file_abs: str):
        """
        Scan *out_file_abs* for external benchmark.collect() refs, convert+copy the
        referenced files, and rewrite the ``parts="..."`` paths in-place.

        *src_file_abs* is the original source file whose location is used to resolve
        relative ``parts="..."`` paths.
        """
        content = read_text(out_file_abs)
        if "benchmark.collect" not in content:
            return

        src_dir_of_file = os.path.dirname(src_file_abs)
        out_dir_of_file = os.path.dirname(out_file_abs)

        def replacer(m):
            prefix, parts_rel, suffix = m.group(1), m.group(2), m.group(3)
            ext_abs = os.path.normpath(os.path.join(src_dir_of_file, parts_rel))

            # If the ref points inside source_dir it was already handled
            if ext_abs.startswith(source_abs + os.sep) or ext_abs == source_abs:
                return m.group(0)

            dst_abs = _ensure_external(ext_abs)
            if dst_abs is None:
                return m.group(0)

            new_rel = os.path.relpath(dst_abs, out_dir_of_file).replace(os.sep, "/")
            return f"{prefix}{new_rel}{suffix}"

        modified = COLLECT_RE.sub(replacer, content)
        if modified != content:
            write_text(out_file_abs, modified)

    # Walk all JSON files currently in output_dir and process their external collect() refs
    for root, dirs, files in os.walk(output_abs):
        dirs[:] = [d for d in dirs if d not in {"__pycache__", ".git", "configsets"}]
        for filename in files:
            if not filename.endswith(".json"):
                continue
            out_file = os.path.join(root, filename)
            rel = os.path.relpath(out_file, output_abs)
            src_file = os.path.join(source_abs, rel)
            _process_one_file(out_file, src_file)


