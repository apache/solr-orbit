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

import os
import shutil
import subprocess
from types import SimpleNamespace
from unittest import mock

import pytest

import solrorbit
from solrorbit.builder import cluster_config
from solrorbit.builder.solr_provisioner import SolrDockerLauncher, SolrProvisioner

CONFIGS = os.path.join(os.path.dirname(solrorbit.__file__), "resources", "cluster_configs")


def _env_for(release_dir, preset):
    # a preset on its own is a mixin; it is used on top of a base such as defaults
    instance = cluster_config.load_cluster_config(os.path.join(CONFIGS, release_dir), ["defaults", preset], {})
    return SolrProvisioner(cluster_config=instance)._build_env()


@pytest.mark.parametrize("release_dir", ["main", "1.0"])
@pytest.mark.parametrize("preset, flag", [
    ("ea", "-ea"),
    ("fp", "-XX:+PreserveFramePointer"),
    ("debug-non-safepoints", "-XX:+DebugNonSafepoints"),
])
def test_jvm_flag_presets_reach_solr_opts(release_dir, preset, flag):
    assert flag in _env_for(release_dir, preset).get("SOLR_OPTS", "").split()


@pytest.mark.skipif(shutil.which("java") is None, reason="needs a java on the PATH")
@pytest.mark.parametrize("release_dir", ["main", "1.0"])
@pytest.mark.parametrize("preset", ["ea", "fp", "debug-non-safepoints"])
def test_the_jvm_accepts_the_flags_of_a_preset(release_dir, preset):
    # DebugNonSafepoints is a diagnostic option: the JVM refuses to start unless it is unlocked first
    flags = _env_for(release_dir, preset).get("SOLR_OPTS", "").split()
    result = subprocess.run(["java", *flags, "-version"], capture_output=True, text=True)
    assert result.returncode == 0, result.stderr


def test_jvm_flag_presets_combine():
    instance = cluster_config.load_cluster_config(os.path.join(CONFIGS, "main"), ["defaults", "ea", "fp"], {})
    flags = SolrProvisioner(cluster_config=instance)._build_env().get("SOLR_OPTS", "").split()
    assert "-ea" in flags and "-XX:+PreserveFramePointer" in flags


@pytest.mark.parametrize("release_dir", ["main", "1.0"])
@pytest.mark.parametrize("preset, flag", [
    ("g1gc", "-XX:+UseG1GC"),
    ("parallelgc", "-XX:+UseParallelGC"),
])
def test_gc_presets_set_gc_tune(release_dir, preset, flag):
    assert flag in _env_for(release_dir, preset).get("GC_TUNE", "")


def test_a_cluster_config_names_the_environment_bin_solr_reads():
    instance = cluster_config.ClusterConfigInstance(
        ["x"], None, ["unused"], variables={"heap_size": "4g", "gc_tune": "-XX:+UseG1GC", "solr_opts": "-ea", "other": "1"})
    assert instance.solr_env() == {"SOLR_HEAP": "4g", "GC_TUNE": "-XX:+UseG1GC", "SOLR_OPTS": "-ea"}


def test_the_node_configuration_keeps_the_environment_from_install_to_start():
    from solrorbit.builder import provisioner
    node = provisioner.NodeConfiguration("tar", {}, "127.0.0.1", "n", "/r", "/b", ["/d"], 8983, {"SOLR_HEAP": "4g"})
    assert provisioner.NodeConfiguration.from_dict(node.as_dict()).solr_env == {"SOLR_HEAP": "4g"}


def test_a_node_configuration_written_before_the_environment_existed_still_loads():
    from solrorbit.builder import provisioner
    old = {"build-type": "tar", "cluster-config-instance-runtime-jdks": {}, "ip": "127.0.0.1", "node-name": "n",
           "node-root-path": "/r", "binary-path": "/b", "data-paths": ["/d"], "http-port": 8983}
    assert provisioner.NodeConfiguration.from_dict(old).solr_env == {}


def test_the_users_parameters_are_applied_once_and_replace_a_mixins_options():
    instance = cluster_config.load_cluster_config(
        os.path.join(CONFIGS, "main"), ["defaults", "ea", "fp"], {"solr_opts": "-Dx=1", "heap_size": "6g"})
    assert instance.solr_env() == {"SOLR_HEAP": "6g", "SOLR_OPTS": "-Dx=1"}


def test_a_number_given_for_the_heap_reaches_the_environment_as_a_string():
    instance = cluster_config.ClusterConfigInstance("n", None, "/tmp", variables={"heap_size": 512, "solr_opts": "-Dx=1"})
    assert instance.solr_env() == {"SOLR_HEAP": "512", "SOLR_OPTS": "-Dx=1"}


def test_a_launcher_needs_only_the_variables_of_a_cluster_config():
    """A caller outside the builder (a benchmark orchestrator) passes an object that holds the variables and nothing else."""
    launcher = SolrDockerLauncher(cluster_config=SimpleNamespace(variables={"heap_size": "4g"}))
    with mock.patch("subprocess.run") as run, mock.patch.object(launcher, "_wait_for_ready", create=True):
        run.return_value = mock.Mock(returncode=0, stdout="", stderr="")
        launcher.start(version_tag="10.1.0", mode="cloud")
    commands = [" ".join(call.args[0]) for call in run.call_args_list]
    assert any("SOLR_HEAP=4g" in command for command in commands)
