# SPDX-License-Identifier: Apache-2.0
#
# Modifications by Apache Solr contributors; see git log for details.
# Licensed under the Apache License, Version 2.0.
#
# The OpenSearch Contributors require contributions made to
# this file be licensed under the Apache-2.0 license or a
# compatible open source license.
# Modifications Copyright OpenSearch Contributors. See
# GitHub history for details.
# Licensed to Elasticsearch B.V. under one or more contributor
# license agreements. See the NOTICE file distributed with
# this work for additional information regarding copyright
# ownership. Elasticsearch B.V. licenses this file to you under
# the Apache License, Version 2.0 (the "License"); you may
# not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#	http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

import os
from unittest import TestCase

from solrorbit import exceptions
from solrorbit.builder import cluster_config

current_dir = os.path.dirname(os.path.abspath(__file__))


class ClusterConfigInstanceLoaderTests(TestCase):
    def __init__(self, args):
        super().__init__(args)
        self.cluster_config_dir = None
        self.loader = None

    def setUp(self):
        self.cluster_config_dir = os.path.join(current_dir, "data")
        self.loader = cluster_config.ClusterConfigInstanceLoader(self.cluster_config_dir)

    def test_lists_cluster_config_names(self):
        # contrary to the name this assertion compares contents but does not care about order.
        self.assertCountEqual(
            ["default", "with_hook", "32gheap", "missing_cfg_base", "empty_cfg_base", "ea", "verbose", "multi_hook", "another_with_hook"],
            self.loader.cluster_config_names()
        )

    def test_load_known_cluster_config(self):
        loaded_cluster_config = cluster_config.load_cluster_config(
            self.cluster_config_dir, ["default"],
            cluster_config_params={"data_paths": ["/mnt/disk0", "/mnt/disk1"]})
        self.assertEqual("default", loaded_cluster_config.name)
        self.assertEqual(
            [os.path.join(current_dir, "data", "cluster_configs", "v1", "vanilla", "templates")],
            loaded_cluster_config.config_paths)
        self.assertIsNone(loaded_cluster_config.root_path)
        self.assertDictEqual({
            "heap_size": "1g",
            "clean_command": "./gradlew clean",
            "data_paths": ["/mnt/disk0", "/mnt/disk1"]
        }, loaded_cluster_config.variables)
        self.assertIsNone(loaded_cluster_config.root_path)

    def test_load_cluster_config_with_mixin_single_config_base(self):
        loaded_cluster_config = cluster_config.load_cluster_config(self.cluster_config_dir, ["32gheap", "ea"])
        self.assertEqual("32gheap+ea", loaded_cluster_config.name)
        self.assertEqual(
            [os.path.join(current_dir, "data", "cluster_configs", "v1", "vanilla", "templates")],
            loaded_cluster_config.config_paths)
        self.assertIsNone(loaded_cluster_config.root_path)
        self.assertEqual({
            "heap_size": "32g",
            "clean_command": "./gradlew clean",
            "assertions": "true"
        }, loaded_cluster_config.variables)
        self.assertIsNone(loaded_cluster_config.root_path)

    def test_load_cluster_config_with_mixin_multiple_config_bases(self):
        loaded_cluster_config = cluster_config.load_cluster_config(self.cluster_config_dir, ["32gheap", "ea", "verbose"])
        self.assertEqual("32gheap+ea+verbose", loaded_cluster_config.name)
        self.assertEqual([
            os.path.join(current_dir, "data", "cluster_configs", "v1", "vanilla", "templates"),
            os.path.join(current_dir, "data", "cluster_configs", "v1", "verbose_logging", "templates"),
        ], loaded_cluster_config.config_paths)
        self.assertIsNone(loaded_cluster_config.root_path)
        self.assertEqual({
            "heap_size": "32g",
            "clean_command": "./gradlew clean",
            "verbose_logging": "true",
            "assertions": "true"
        }, loaded_cluster_config.variables)

    def test_load_cluster_config_with_install_hook(self):
        loaded_cluster_config = cluster_config.load_cluster_config(
            self.cluster_config_dir,
            ["default", "with_hook"],
            cluster_config_params={"data_paths": ["/mnt/disk0", "/mnt/disk1"]})
        self.assertEqual("default+with_hook", loaded_cluster_config.name)
        self.assertEqual([
            os.path.join(current_dir, "data", "cluster_configs", "v1", "vanilla", "templates"),
            os.path.join(current_dir, "data", "cluster_configs", "v1", "with_hook", "templates"),
        ], loaded_cluster_config.config_paths)
        self.assertEqual(
            os.path.join(current_dir, "data", "cluster_configs", "v1", "with_hook"),
            loaded_cluster_config.root_path)
        self.assertDictEqual({
            "heap_size": "1g",
            "clean_command": "./gradlew clean",
            "data_paths": ["/mnt/disk0", "/mnt/disk1"]
        }, loaded_cluster_config.variables)

    def test_load_cluster_config_with_multiple_bases_referring_same_install_hook(self):
        loaded_cluster_config = cluster_config.load_cluster_config(
            self.cluster_config_dir, ["with_hook", "another_with_hook"])
        self.assertEqual("with_hook+another_with_hook", loaded_cluster_config.name)
        self.assertEqual([
            os.path.join(current_dir, "data", "cluster_configs", "v1", "vanilla", "templates"),
            os.path.join(current_dir, "data", "cluster_configs", "v1", "with_hook", "templates"),
            os.path.join(current_dir, "data", "cluster_configs", "v1", "verbose_logging", "templates")
        ], loaded_cluster_config.config_paths)
        self.assertEqual(
            os.path.join(current_dir, "data", "cluster_configs", "v1", "with_hook"),
            loaded_cluster_config.root_path)
        self.assertDictEqual({
            "heap_size": "16g",
            "clean_command": "./gradlew clean",
            "verbose_logging": "true"
        }, loaded_cluster_config.variables)

    def test_raises_error_on_unknown_cluster_config(self):
        with self.assertRaises(exceptions.SystemSetupError) as ctx:
            cluster_config.load_cluster_config(self.cluster_config_dir, ["don_t-know-you"])
        self.assertRegex(
            ctx.exception.args[0],
            r"Unknown cluster-config \[don_t-know-you\]. "
            r"List the available cluster-configs with [^\s]+ list cluster-configs.")

    def test_raises_error_on_empty_config_base(self):
        with self.assertRaises(exceptions.SystemSetupError) as ctx:
            cluster_config.load_cluster_config(self.cluster_config_dir, ["empty_cfg_base"])
        self.assertEqual("At least one config base is required for cluster_config ['empty_cfg_base']; name a base such as 'defaults' before the presets", ctx.exception.args[0])

    def test_raises_error_on_missing_config_base(self):
        with self.assertRaises(exceptions.SystemSetupError) as ctx:
            cluster_config.load_cluster_config(self.cluster_config_dir, ["missing_cfg_base"])
        self.assertEqual("At least one config base is required for cluster_config ['missing_cfg_base']; name a base such as 'defaults' before the presets", ctx.exception.args[0])

    def test_raises_error_if_more_than_one_different_install_hook(self):
        with self.assertRaises(exceptions.SystemSetupError) as ctx:
            cluster_config.load_cluster_config(self.cluster_config_dir, ["multi_hook"])
        self.assertEqual(
            "Invalid cluster_config: ['multi_hook']. Multiple bootstrap hooks are forbidden.",
            ctx.exception.args[0])


class BootstrapHookHandlerTests(TestCase):
    class UnitTestComponentLoader:
        def __init__(self, root_path, component_entry_point, recurse):
            self.root_path = root_path
            self.component_entry_point = component_entry_point
            self.recurse = recurse
            self.registration_function = None

        def load(self):
            return self.registration_function

    class UnitTestHook:
        def __init__(self, phase="post_install"):
            self.phase = phase
            self.call_counter = 0

        def post_install_hook(self, config_names, variables, **kwargs):
            self.call_counter += variables["increment"]

        def register(self, handler):
            # we can register multiple hooks here
            handler.register(self.phase, self.post_install_hook)
            handler.register(self.phase, self.post_install_hook)

    def test_loads_module(self):
        component = cluster_config.ClusterConfigInstance(["unittest"], None, ["unused"])
        hook = BootstrapHookHandlerTests.UnitTestHook()
        handler = cluster_config.BootstrapHookHandler(component, loader_class=BootstrapHookHandlerTests.UnitTestComponentLoader)

        handler.loader.registration_function = hook
        handler.load()

        handler.invoke("post_install", variables={"increment": 4})

        # we registered our hook twice. Check that it has been called twice.
        self.assertEqual(hook.call_counter, 2 * 4)

    def test_cannot_register_for_unknown_phase(self):
        component = cluster_config.ClusterConfigInstance(["unittest"], None, ["unused"])
        hook = BootstrapHookHandlerTests.UnitTestHook(phase="this_is_an_unknown_install_phase")
        handler = cluster_config.BootstrapHookHandler(component, loader_class=BootstrapHookHandlerTests.UnitTestComponentLoader)

        handler.loader.registration_function = hook
        with self.assertRaises(exceptions.SystemSetupError) as ctx:
            handler.load()
        self.assertEqual("Unknown bootstrap phase [this_is_an_unknown_install_phase]. Valid phases are: ['post_install'].",
                         ctx.exception.args[0])
