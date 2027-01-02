# SPDX-License-Identifier: Apache-2.0
"""The setup steps written once beside the workloads."""

import json
import os
import shutil
import tempfile
import unittest

from solrorbit.conversion.shared_parts import share_common_parts
from solrorbit.workload import loader

_CREATE = """{
    "operation": {
      "operation-type": "create-collection",
      "collection": "{{ collection_name | default('NAME') }}",
      {% if configset_name is defined %}"configset": "{{ configset_name }}",{% endif %}"configset-path": "{{ configset_path | default('configsets/NAME') }}",
      "num-shards": {{ num_shards | default(1) }},
      "replication-factor": {{ replication_factor | default(REPLICAS) }}
    }
  }
"""
_DELETE = """{
    "operation": {
      "operation-type": "delete-collection",
      "collection": "{{ collection_name | default('NAME') }}",
      {% if configset_name is defined %}"configset": "{{ configset_name }}",{% endif %}"delete-configset": true,
      "ignore-missing": true
    }
  }
"""
_WORKLOAD = """{% import "benchmark.helpers" as benchmark with context %}
{"version": 2, "test_procedures": [{"name": "p", "schedule": [
  {{ benchmark.collect(parts="common_operations/delete_collection.json") }},
  {% with collection_name="outer" %}{{ benchmark.collect(parts="common_operations/create_collection.json") }}{% endwith %},
  {{ benchmark.collect(parts="common_operations/create_collection.json") }}
]}]}
"""


class TestShareCommonParts(unittest.TestCase):
    def setUp(self):
        self.root = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.root)

    def _workload(self, name, replicas="1"):
        folder = os.path.join(self.root, name)
        os.makedirs(os.path.join(folder, "common_operations"))
        for path, text in (("workload.json", _WORKLOAD), ("common_operations/create_collection.json", _CREATE),
                           ("common_operations/delete_collection.json", _DELETE)):
            with open(os.path.join(folder, path), "w", encoding="utf-8") as f:
                f.write(text.replace("NAME", name).replace("REPLICAS", replicas))
        return folder

    def _render(self, folder, **params):
        return json.loads(loader.render_template_from_file(os.path.join(folder, "workload.json"), params))

    def test_workloads_share_one_part_and_run_as_before(self):
        for name, replicas in (("one", "1"), ("two", "2")):
            folder = self._workload(name, replicas)
            runs = ({}, {"collection_name": "x", "configset_name": "n", "replication_factor": 5, "num_shards": 3})
            before = [self._render(folder, **p) for p in runs]
            issues = []
            share_common_parts(folder, issues)
            self.assertEqual([], [i for i in issues if "keeps its own" in i])
            self.assertEqual(before, [self._render(folder, **p) for p in runs], name)
            self.assertEqual([], os.listdir(os.path.join(folder, "common_operations")))
        self.assertEqual(["create_collection.json", "delete_collection.json"],
                         sorted(os.listdir(os.path.join(self.root, "common_operations"))))

    def test_a_config_set_written_as_a_plain_name_is_passed_to_the_shared_part(self):
        """A collection that another workload declares too has a config set named after its workload, written as a string."""
        folder = self._workload("one")
        for part in ("create_collection.json", "delete_collection.json"):
            path = os.path.join(folder, "common_operations", part)
            with open(path, "r+", encoding="utf-8") as f:
                text = f.read().replace('{% if configset_name is defined %}"configset": "{{ configset_name }}",{% endif %}',
                                        '"configset": "one-NAME",')
                f.seek(0)
                f.write(text)
                f.truncate()
        before = self._render(folder)
        issues = []
        share_common_parts(folder, issues)
        self.assertEqual([], [i for i in issues if "keeps its own" in i or "not of the shared form" in i])
        with open(os.path.join(folder, "workload.json"), encoding="utf-8") as f:
            self.assertIn('configset_name="one-NAME"', f.read())
        self.assertEqual(before, self._render(folder))
        self.assertEqual("one-NAME", self._render(folder)["test_procedures"][0]["schedule"][0]["operation"]["configset"])

    def test_a_shared_part_with_other_text_is_left_alone(self):
        os.makedirs(os.path.join(self.root, "common_operations"))
        shared = os.path.join(self.root, "common_operations", "create_collection.json")
        with open(shared, "w", encoding="utf-8") as f:
            f.write("{}")
        folder = self._workload("one")
        issues = []
        share_common_parts(folder, issues)
        self.assertTrue(os.path.isfile(os.path.join(folder, "common_operations", "create_collection.json")))
        self.assertIn("create_collection.json", issues[0])
        with open(shared, encoding="utf-8") as f:
            self.assertEqual("{}", f.read())

    def test_a_part_that_says_more_is_kept(self):
        folder = self._workload("one")
        path = os.path.join(folder, "common_operations", "create_collection.json")
        with open(path, "r+", encoding="utf-8") as f:
            text = f.read().replace('"num-shards"', '"tlog-replicas": 1,\n      "num-shards"')
            f.seek(0)
            f.write(text)
        issues = []
        share_common_parts(folder, issues)
        self.assertTrue(os.path.isfile(path))
        self.assertIn("not of the shared form", issues[0])


class TestWhatTheReviewFound(TestShareCommonParts):
    def test_an_expression_among_other_text_is_one_operand(self):
        from solrorbit.conversion.shared_parts import _expression
        self.assertEqual('(prefix or "x") ~ "-logs"', _expression("{{ prefix or 'x' }}-logs"))
        self.assertEqual('(a if a is defined else "c") ~ "-x"', _expression("{{ a if a is defined else 'c' }}-x"))
        self.assertEqual('"plain-" ~ (x | default("y"))', _expression("plain-{{ x | default('y') }}"))

    def test_an_empty_configset_name_is_still_a_value(self):
        folder = self._workload("one")
        share_common_parts(folder, [])
        rendered = self._render(folder, configset_name="")
        self.assertEqual("", rendered["test_procedures"][0]["schedule"][0]["operation"]["configset"])
        self.assertNotIn("configset", self._render(folder)["test_procedures"][0]["schedule"][0]["operation"])

    def test_a_part_that_a_glob_collects_keeps_its_file(self):
        folder = self._workload("one")
        with open(os.path.join(folder, "workload.json"), "a", encoding="utf-8") as f:
            f.write('{{ benchmark.collect(parts="common_operations/*.json") }}')
        share_common_parts(folder, [])
        self.assertTrue(os.path.isfile(os.path.join(folder, "common_operations", "delete_collection.json")))

    def test_a_folder_beside_the_output_with_other_files_is_not_written_into(self):
        os.makedirs(os.path.join(self.root, "common_operations"))
        other = os.path.join(self.root, "common_operations", "delete_index.json")
        with open(other, "w", encoding="utf-8") as f:
            f.write("{}")
        folder = self._workload("one")
        issues = []
        share_common_parts(folder, issues)
        self.assertEqual(["delete_index.json"], os.listdir(os.path.join(self.root, "common_operations")))
        self.assertTrue(os.path.isfile(os.path.join(folder, "common_operations", "create_collection.json")))
        self.assertIn("other files", issues[0])

    def test_the_report_says_where_the_setup_steps_are(self):
        folder = self._workload("one")
        issues = []
        share_common_parts(folder, issues)
        self.assertTrue(any("called from ../common_operations" in i for i in issues))
