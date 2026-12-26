# SPDX-License-Identifier: Apache-2.0
#
# The OpenSearch Contributors require contributions made to
# this file be licensed under the Apache-2.0 license or a
# compatible open source license.
# Modifications Copyright OpenSearch Contributors. See
# GitHub history for details.

import logging

from solrorbit.synthetic_data_generator.models import SyntheticDataGeneratorMetadata
from solrorbit.exceptions import ConfigError

logger = logging.getLogger(__name__)

def create_sdg_metadata_from_args(cfg) -> SyntheticDataGeneratorMetadata:
    """
    Creates a Synthetic Data Generator Config based on the user's inputs

    :param cfg: Contains the command line configuration

    :return: A dataclass that contains configuration and information user provided
    """
    try:
        opensearch_mappings_path = cfg.opts("synthetic_data_generator", "opensearch_mappings")
        solr_schema_path = cfg.opts("synthetic_data_generator", "solr_schema")
        custom_module_path = cfg.opts("synthetic_data_generator", "custom_module")
        custom_config_path = cfg.opts("synthetic_data_generator", "custom_config")

        return SyntheticDataGeneratorMetadata(
            collection_name = cfg.opts("synthetic_data_generator", "collection_name"),
            opensearch_mappings_path = opensearch_mappings_path,
            solr_schema_path = solr_schema_path,
            custom_module_path = custom_module_path,
            custom_config_path = custom_config_path,
            output_path = cfg.opts("synthetic_data_generator", "output_path"),
            total_size_gb= cfg.opts("synthetic_data_generator", "total_size"),
        )

    except ConfigError as e:
        raise ConfigError("Config error when building SyntheticDataGeneratorMetadata: ", e)

def use_custom_synthetic_data_generator(sdg_metadata: SyntheticDataGeneratorMetadata) -> bool:
    if sdg_metadata.custom_module_path and not (sdg_metadata.opensearch_mappings_path or sdg_metadata.solr_schema_path):
        logger.info("User is using custom module to generate synthetic data. Custom module is found in this path: [%s]", sdg_metadata.custom_module_path)
        return True

    return False

def use_mappings_synthetic_data_generator(sdg_metadata: SyntheticDataGeneratorMetadata) -> bool:
    if (sdg_metadata.opensearch_mappings_path or sdg_metadata.solr_schema_path) and not sdg_metadata.custom_module_path:
        logger.info("User is using index mappings or a Solr schema to generate synthetic data. They are found in this path: [%s]",
                    sdg_metadata.opensearch_mappings_path or sdg_metadata.solr_schema_path)
        return True

    return False
