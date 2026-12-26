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

"""Unit tests of the converter: a config set name must not stand for two different configs.

Solr keeps the config it loaded under the name of a config set (SOLR-18632), so two workloads that write a config set under one name
with different content cannot run one after the other on a node. ``SHARED_INDEX_NAMES`` gives those names a workload prefix. The test
converts every workload of a checkout of the OpenSearch Benchmark workloads (the folder named by ``OSB_WORKLOADS_DIR``; skipped when
there is none) and fails when one config set name comes out with two different contents.
"""

import hashlib
import os
import tempfile
import unittest
from unittest import mock

from solrorbit.conversion import state as state_module
from solrorbit.conversion.workload_converter import convert_opensearch_workload

OSB_WORKLOADS_DIR = os.environ.get("OSB_WORKLOADS_DIR", "")


def _config_sets_of_every_workload(root):
    """(config set name -> {content hash -> workloads that write it}, workloads that could not be converted), over every folder under *root*."""
    found = {}
    skipped = []
    for name in sorted(os.listdir(root)):
        source = os.path.join(root, name)
        if not os.path.isfile(os.path.join(source, "workload.json")):
            continue
        with tempfile.TemporaryDirectory() as output:
            try:
                convert_opensearch_workload(source, output)
            except ValueError:
                # a workload that needs parameters to be read at all (neural_search) is left out of the scan, and named by the test
                skipped.append(name)
                continue
            base = os.path.join(output, "configsets")
            if not os.path.isdir(base):
                continue
            for configset in sorted(os.listdir(base)):
                digest = hashlib.sha256()
                for folder, _, files in sorted(os.walk(os.path.join(base, configset))):
                    for file in sorted(files):
                        digest.update(os.path.relpath(os.path.join(folder, file), base).encode())
                        with open(os.path.join(folder, file), "rb") as handle:
                            digest.update(handle.read())
                found.setdefault(configset, {}).setdefault(digest.hexdigest(), []).append(name)
    return found, skipped


def _collisions(found):
    return {name: sorted(w for workloads in contents.values() for w in workloads) for name, contents in found.items() if len(contents) > 1}


@unittest.skipUnless(os.path.isdir(OSB_WORKLOADS_DIR), "set OSB_WORKLOADS_DIR to a checkout of the OpenSearch Benchmark workloads")
class SharedIndexNamesTests(unittest.TestCase):
    def test_no_config_set_name_stands_for_two_contents(self):
        found, skipped = _config_sets_of_every_workload(OSB_WORKLOADS_DIR)
        self.assertEqual({}, _collisions(found))
        self.assertNotIn("noaa", skipped)
        self.assertNotIn("noaa_semantic_search", skipped)

    def test_without_the_set_the_collision_is_found(self):
        # the control: with the set emptied the same scan has to find the config set noaa and noaa_semantic_search both write
        with mock.patch.object(state_module, "SHARED_INDEX_NAMES", frozenset()):
            collisions = _collisions(_config_sets_of_every_workload(OSB_WORKLOADS_DIR)[0])
        self.assertEqual({"weather-data-2016": ["noaa", "noaa_semantic_search"]}, collisions)


class CollisionScanTests(unittest.TestCase):
    def test_a_name_with_two_contents_is_a_collision(self):
        found = {"a": {"h1": ["w1"], "h2": ["w2"]}, "b": {"h1": ["w1", "w2"]}}
        self.assertEqual({"a": ["w1", "w2"]}, _collisions(found))

    def test_a_name_with_one_content_is_not(self):
        self.assertEqual({}, _collisions({"b": {"h1": ["w1", "w2"]}}))
