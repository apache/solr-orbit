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


class TestCreateWorkloadTemplates:
    """The search operations create-workload writes must name their target the way the runtime reads it."""

    def test_the_search_operations_name_the_collections_as_collection(self):
        templates = os.path.join(os.path.dirname(paths.__file__), "resources")
        env = jinja2.Environment(loader=jinja2.FileSystemLoader(templates))
        indices = [{"name": "a"}, {"name": "b"}]
        queries = [{"name": "q", "operation-type": "search", "body": {}}]
        rendered = (env.get_template("default-operations.json.j2").render(indices=indices),
                    env.get_template("custom-operations.json.j2").render(indices=indices, custom_queries=queries))
        for text in rendered:
            searches = [o for o in json.loads("[" + text.strip().rstrip(",") + "]") if o.get("operation-type") == "search"]
            assert searches and all(o.get("collection") == "a,b" and "index" not in o for o in searches), text
