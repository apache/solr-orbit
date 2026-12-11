# SPDX-License-Identifier: Apache-2.0
#
# The OpenSearch Contributors require contributions made to
# this file be licensed under the Apache-2.0 license or a
# compatible open source license.
# Modifications Copyright OpenSearch Contributors. See
# GitHub history for details.

import logging
import os

from solrorbit import PROGRAM_NAME, exceptions
from solrorbit.client import ClientFactory
from solrorbit.workload_generator.config import CustomWorkload
from solrorbit.workload_generator.helpers import QueryProcessor, CustomWorkloadWriter, process_collections, validate_collection_documents_map, validate_sample_frequency_mapping
from solrorbit.workload_generator.extractors import CollectionExtractor, SequentialCorpusExtractor
from solrorbit.utils import io, opts, console

def create_workload(cfg):
    logger = logging.getLogger(__name__)

    # All inputs provided by user
    workload_name: str = cfg.opts("workload", "workload.name")
    collections: list = cfg.opts("generator", "collections")
    output_path: str = cfg.opts("generator", "output.path")
    target_hosts: opts.TargetHosts = cfg.opts("client", "hosts")
    client_options: opts.ClientOptions = cfg.opts("client", "options")
    sample_frequency_mapping: int = cfg.opts("generator", "sample_frequency")
    number_of_docs: dict = cfg.opts("generator", "number_of_docs")
    unprocessed_queries: dict = cfg.opts("workload", "custom_queries")
    templates_path: str = os.path.join(cfg.opts("node", "benchmark.root"), "resources")

    if number_of_docs and sample_frequency_mapping:
        raise exceptions.SystemSetupError("Parameters --number-of-docs and --sample-frequency cannot be used simultaneously. Choose one or the other.")

    validate_collection_documents_map(collections, number_of_docs)
    validate_sample_frequency_mapping(collections, sample_frequency_mapping)

    client = ClientFactory(hosts=target_hosts.all_hosts[opts.TargetHosts.DEFAULT],
                             client_options=client_options.all_client_options[opts.TargetHosts.DEFAULT]).create()
    info = client.info()
    console.info(f"Connected to Solr cluster [{info['name']}] version [{info['version']['number']}].\n", logger=logger)

    processed_collections = process_collections(collections, sample_frequency_mapping, number_of_docs)
    logger.info("Processed Collections: %s", processed_collections)

    custom_workload = CustomWorkload(
        workload_name=workload_name,
        output_path=output_path,
        collections=processed_collections,
    )
    custom_workload.workload_path = os.path.abspath(os.path.join(io.normalize_path(output_path), workload_name))
    custom_workload.operations_path = os.path.join(custom_workload.workload_path, "operations")
    custom_workload.test_procedures_path = os.path.join(custom_workload.workload_path, "test_procedures")

    query_processor = QueryProcessor(unprocessed_queries)
    custom_workload_writer = CustomWorkloadWriter(custom_workload, templates_path)
    collection_extractor = CollectionExtractor(custom_workload, client)
    corpus_extractor = SequentialCorpusExtractor(custom_workload, client)

    # Process Queries
    processed_queries = query_processor.process_queries()
    custom_workload.queries = processed_queries
    logger.info("Processed custom queries [%s]", custom_workload.queries)

    # Create Workload Output Path
    custom_workload_writer.make_workload_directory()
    logger.info("Created workload output path at [%s]", custom_workload.workload_path)

    # Extract the schema and config set of each collection
    custom_workload.extracted_collections, custom_workload.failed_collections = collection_extractor.extract_collections(custom_workload.workload_path)
    logger.info("Extracted the schema and config set of [%s]", custom_workload.collections)

    # Extract Corpora
    for collection in custom_workload.collections:
        collection_corpora = corpus_extractor.extract_documents(collection.name, collection.number_of_docs, sample_frequency=collection.sample_frequency)
        custom_workload.corpora.append(collection_corpora)
    logger.info("Extracted all corpora [%s]", custom_workload.corpora)

    if len(custom_workload.corpora) == 0:
        raise exceptions.BenchmarkError("Failed to extract corpora for any collections for workload!")

    template_vars = {
        "workload_name": custom_workload.workload_name,
        "collections": custom_workload.extracted_collections,
        "corpora": custom_workload.corpora,
        "custom_queries": custom_workload.queries
    }
    logger.info("Template vars [%s]", template_vars)

    custom_workload_writer.write_custom_workload_record(template_vars)

    logger.info("Rendering templates")
    # Render all templates
    custom_workload_writer.render_templates(template_vars, custom_workload.queries)

    console.println("")
    console.info(f"Workload {workload_name} has been created. Run it with: {PROGRAM_NAME} run --workload-path={custom_workload.workload_path}")
