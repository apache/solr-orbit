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

"""The semantic search over nested documents: one chunk per document in a child, searched by a block join."""

import json
import os
import re
import shutil
from .query import TEXT_TO_VECTOR_MODEL
from .configset import JSON_DOCS_HANDLER
from .state import source_workload
from .textfiles import read_text, write_text


# neural_search's `nested` run parameter indexes each text as a nested chunk with a vector of its own (the upstream pipeline
# text_chunking, then text_embedding per chunk, into a `nested` field) and queries it by a nested neural query.
_NESTED_IF = "{% if nested is defined and nested %}"


_PARENTS = "*:* -_nest_path_:*"


def add_nested_chunks(source_dir: str, output_dir: str, issues: list):
    """Give a converted neural_search the branch its run parameter ``nested`` takes, beside the flat one.

    One chunk per document: the upstream chunker cuts a text at 384 tokens, which no text of the corpus reaches. The collection gets
    a config set of its own whose update chain embeds the chunk field, the bulk operation gets ``child-chunk``, the neural query
    becomes a block join over the chunk vectors, and match-all counts the parents."""
    if source_workload[0] != "neural_search" or not os.path.isfile(os.path.join(source_dir, "params", "nested", "nested_semantic_search.json")):
        return
    workload = os.path.join(output_dir, "workload.json")
    search = os.path.join(output_dir, "operations", "semantic_search.json")
    operations = os.path.join(output_dir, "operations", "default.json")
    # the create step of the procedures names the config set itself, beside the list of collections in workload.json
    create = os.path.join(output_dir, "common_operations", "create_collection.json")
    if not all(os.path.isfile(p) for p in (workload, search, operations, create)):
        return

    def read(path):
        return read_text(path)

    def write(path, text):
        write_text(path, text)

    def branch(nested, flat):
        return _NESTED_IF + nested + "{% else %}" + flat + "{% endif %}"

    texts = {p: read(p) for p in (workload, search, operations, create)}
    configset = re.search(r'"configset-path":\s*"configsets/([^"]+)"', texts[workload])
    query = re.search(r'"query":\s*("_query_:\\"\{!knn_text_to_vector [^\n]*?f=passage_embedding topK=\{\{ k \}\}\}(?P<text>[^\n]*?)\\"")', texts[search])
    handler = '"update-handler": "%s",' % JSON_DOCS_HANDLER
    match_all = re.search(r'("name":\s*"match-all",\s*"operation-type":\s*"search",\s*"body":\s*\{\s*"query":\s*"\*:\*")', texts[operations])
    if not (configset and query and match_all and handler in texts[operations] and configset.group(0) in texts[create]):
        issues.append("operations/semantic_search.json: the nested variant is not written, since the flat operations it is made from "
                      "are not as expected; a run with `nested` would search the flat field")
        return

    flat_set = os.path.join(output_dir, "configsets", configset.group(1))
    nested_name = configset.group(1).replace("-dense", "-nested-dense")
    nested_set = os.path.join(output_dir, "configsets", nested_name)
    shutil.copytree(flat_set, nested_set, dirs_exist_ok=True)
    schema_path = os.path.join(nested_set, "schema.xml")
    schema = read(schema_path).replace('name="%s"' % configset.group(1), 'name="%s"' % nested_name)
    schema = schema.replace('name="passage_embedding"', 'name="passage_chunk_embedding"')
    schema = schema.replace("</schema>",
                            '  <fieldType name="_nest_path_" class="solr.NestPathField" />\n'
                            '  <field name="_nest_path_" type="_nest_path_" />\n'
                            '  <field name="passage_chunk" type="text_general" indexed="true" stored="true" />\n'
                            '  <field name="chunk_ordinal" type="pint" indexed="false" stored="false" docValues="true" />\n'
                            "</schema>")
    write(schema_path, schema)
    config_path = os.path.join(nested_set, "solrconfig.xml")
    write(config_path, read(config_path).replace('<str name="inputField">text</str>', '<str name="inputField">passage_chunk</str>')
          .replace('<str name="outputField">passage_embedding</str>', '<str name="outputField">passage_chunk_embedding</str>'))

    for path in (workload, create):
        texts[path] = texts[path].replace(
            configset.group(0), branch('"configset-path": "configsets/%s"' % nested_name, configset.group(0)), 1)
    texts[operations] = texts[operations].replace(
        handler, branch('"child-chunk": {"source": "text", "field": "passage_chunks", "input": "passage_chunk"},', handler), 1)
    texts[operations] = texts[operations].replace(match_all.group(1),
                                                  match_all.group(1) + _NESTED_IF + ', "filter": "%s"{%% endif %%}' % _PARENTS, 1)
    knn = ("{!knn_text_to_vector model=%s f=passage_chunk_embedding topK={{ k }} childrenOf='%s'}%s"
           % (TEXT_TO_VECTOR_MODEL, _PARENTS, query.group("text")))
    nested_query = '"query": "{!parent which=\'%s\' score=max v=$knnq}",\n      "params": {"knnq": %s}' % (_PARENTS, json.dumps(knn))
    texts[search] = texts[search].replace(query.group(0), branch(nested_query, query.group(0)), 1)
    for path, text in texts.items():
        write(path, text)
    issues.append(f"configsets/{nested_name}, operations: the run parameter `nested` indexes each text as one chunk in a child document "
                  f"(update chain on passage_chunk) and asks a block join over the chunk vectors. Each document takes two update requests, "
                  f"since the vectorising processor does not read the children of a block; one chunk holds only for texts under 384 tokens")
