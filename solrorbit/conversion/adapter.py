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
Run-time glue for converted workloads.

A parameter source in an upstream ``workload.py`` builds its search body when it is called, in OpenSearch's query
DSL, so the converter cannot translate it ahead of time. ``convert-workload`` appends a line to the copied
``workload.py`` that wraps ``register()`` with :func:`wrap_register`; every source registered through it then
returns the body in Solr's JSON Request API, translated by the same code that translates the static bodies.
A form with no translation raises, so the operation fails rather than measuring a different query.
"""

import functools
import inspect

from .query import translate_to_solr_json_dsl


def translate_params(params, workload=None):
    """The params a source returned, with an OpenSearch ``body`` translated; anything else is left alone.

    A source that names no index (``"index": None``, OpenSearch Benchmark's "the workload's index") gets the
    workload's collection when it has exactly one, since the search runner needs a collection.
    """
    body = params.get("body") if isinstance(params, dict) else None
    if not (isinstance(body, dict) and (isinstance(body.get("query"), dict) or "aggs" in body or "aggregations" in body)):
        return params
    translated = dict(params, body=translate_to_solr_json_dsl(body, strict=True))
    if not (translated.get("collection") or translated.get("index")):
        names = [collection.name for collection in getattr(workload, "collections", None) or []]
        if len(names) == 1:
            translated["collection"] = names[0]
    return translated


def _translating(source):
    """A parameter source (a function or a class, the two forms solr-orbit accepts) that translates what it returns."""
    if inspect.isfunction(source):
        @functools.wraps(source)
        def wrapper(workload, *args, **kwargs):
            return translate_params(source(workload, *args, **kwargs), workload)
        return wrapper

    def init(self, workload, *args, **kwargs):
        source.__init__(self, workload, *args, **kwargs)
        self._solr_orbit_workload = workload

    def params(self):
        return translate_params(source.params(self), self._solr_orbit_workload)

    return type(source.__name__, (source,), {"__init__": init, "params": params})


class _Registry:
    def __init__(self, registry):
        self._registry = registry

    def register_param_source(self, name, param_source, *args, **kwargs):
        self._registry.register_param_source(name, _translating(param_source), *args, **kwargs)

    def __getattr__(self, name):
        return getattr(self._registry, name)


def wrap_register(register):
    """``register(registry)`` of a workload.py, with its parameter sources wrapped."""
    @functools.wraps(register)
    def adapted(registry):
        return register(_Registry(registry))
    return adapted
