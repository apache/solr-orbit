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

import json
import os

import jinja2

from solrorbit import paths


def _generate(template, **variables):
    """A template as create-workload renders it."""
    templates = os.path.join(os.path.dirname(paths.__file__), "resources")
    return jinja2.Environment(loader=jinja2.FileSystemLoader(templates)).get_template(template).render(**variables)


def _render(template, **variables):
    """A template as create-workload renders it, then as the workload loader renders it for a run."""
    return jinja2.Environment().from_string(_generate(template, **variables)).render()


COLLECTIONS = [{"name": "a", "configset_path": "configsets/a"}, {"name": "b", "configset_path": "configsets/b"}]
QUERIES = [{"name": "q", "operation-type": "search", "body": {"query": "*:*"}}]


class TestCreateWorkloadTemplates:
    """What create-workload writes is a workload the runtime can run: its keys are the ones the loader reads, and every
    operation it schedules has a runner."""

    def _operation_types(self):
        types = set()
        for operations, procedure, queries in (("default-operations.json.j2", "default-test-procedures.json.j2", []),
                                               ("custom-operations.json.j2", "custom-test-procedures.json.j2", QUERIES)):
            for text in (_render(operations, collections=COLLECTIONS, custom_queries=queries),
                         _render(procedure, collections=COLLECTIONS, custom_queries=queries)):
                parsed = json.loads("[" + text.strip().rstrip(",") + "]") if text.lstrip().startswith("{") and '"schedule"' not in text \
                    else [json.loads(text)]
                for item in parsed:
                    steps = item.get("schedule", [item])
                    for step in steps:
                        operation = step.get("operation", step)
                        if isinstance(operation, dict) and "operation-type" in operation:
                            types.add(operation["operation-type"])
                        elif "operation-type" in step:
                            types.add(step["operation-type"])
        return types

    def test_every_operation_it_writes_has_a_runner(self):
        from solrorbit.worker_coordinator import runner
        runner.register_default_runners()
        types = self._operation_types()
        assert {"create-collection", "delete-collection", "bulk-index", "commit", "optimize", "wait-for-merges", "search"} <= types
        for operation_type in sorted(types):
            assert runner.runner_for(operation_type) is not None, operation_type

    def test_the_search_operations_name_the_collections_as_collection(self):
        for template, queries in (("default-operations.json.j2", []), ("custom-operations.json.j2", QUERIES)):
            text = _render(template, collections=COLLECTIONS, custom_queries=queries)
            searches = [o for o in json.loads("[" + text.strip().rstrip(",") + "]") if o.get("operation-type") == "search"]
            assert searches and all(o.get("collection") == "a,b" and "index" not in o for o in searches), text

    def test_the_workload_names_its_collections_and_their_config_sets_as_the_loader_reads_them(self):
        text = _generate("base-workload.json.j2", workload_name="w", collections=COLLECTIONS,
                       corpora=[{"collection_name": "a", "filename": "a.json.bz2", "doc_count": 1, "compressed_bytes": 1,
                                 "uncompressed_bytes": 1}])
        workload = json.loads(text.replace('{% import "benchmark.helpers" as benchmark with context %}', "")
                              .replace('{{ benchmark.collect(parts="operations/*.json") }}', "")
                              .replace('{{ benchmark.collect(parts="test_procedures/*.json") }}', ""))
        assert workload["collections"] == [{"name": "a", "configset-path": "configsets/a"},
                                           {"name": "b", "configset-path": "configsets/b"}]
        assert "indices" not in workload
        assert workload["corpora"][0]["documents"][0]["target-collection"] == "a"

    def test_each_collection_is_created_from_its_own_config_set_and_deleted_with_it(self):
        schedule = json.loads(_render("default-test-procedures.json.j2", collections=COLLECTIONS))["schedule"]
        steps = [s["operation"] for s in schedule if isinstance(s["operation"], dict)]
        created = [o["collection"] for o in steps if o["operation-type"] == "create-collection"]
        deleted = [o for o in steps if o["operation-type"] == "delete-collection"]
        assert created == ["a", "b"]
        assert all(d["delete-configset"] and d["ignore-missing"] for d in deleted)

    def test_a_custom_query_body_with_quotes_nulls_and_booleans_is_written_as_json(self):
        queries = [{"name": "q'1", "operation-type": "search",
                    "body": {"query": "title:don't", "params": {"facet": True, "x": None, "y": 'a"b'}}}]
        text = _render("custom-operations.json.j2", collections=COLLECTIONS, custom_queries=queries)
        search = [o for o in json.loads("[" + text.strip().rstrip(",") + "]") if o.get("operation-type") == "search"][0]
        assert search["name"] == "q'1"
        assert search["body"] == {"query": "title:don't", "params": {"facet": True, "x": None, "y": 'a"b'}}
