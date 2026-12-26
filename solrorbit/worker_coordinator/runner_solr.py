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

"""The runners of the Solr operations, with the translation of Solr's errors they share."""

import asyncio
import copy
import logging
import re
import time
import urllib.parse
import uuid
import pysolr
import requests
from solrorbit import exceptions
from solrorbit.utils.terms import terms_filter
from solrorbit.client import CollectionAlreadyExistsError, CollectionNotFoundError, SolrClientError
from .runner_base import request_context_holder, Runner
from .runner_documents import (
    add_child_chunks,
    coerce_integers,
    drop_empty_strings,
    translate_ndjson_stream,
    write_lat_lon_into_geo_points,
    write_zone_into_dates)


def _http_error(e, status_code):
    """The benchmark's exception for an answer of Solr with the HTTP status ``status_code``."""
    if status_code == 404:
        return exceptions.BenchmarkNotFoundError(str(e), cause=e)
    return exceptions.BenchmarkTransportError(str(e), cause=e, status_code=status_code,
                                              error=f"HTTP {status_code}", info=str(e))


# the status as pysolr and SolrClientError write it, "... (HTTP 400): ..."
_STATUS_IN_MESSAGE = re.compile(r"\(HTTP (\d{3})\)")
# what the operating systems say of a node that is not there, as opposed to a connection that was open and broke
_UNREACHABLE = ("Connection refused", "Name or service not known", "nodename nor servname", "Failed to resolve", "No route to host",
                "Network is unreachable")


def _translate_solr_error(e):
    """Translate a pysolr, requests or Solr client exception to a BenchmarkTransportError. pysolr wraps the failures of requests
    in a SolrError of its own, so those are told apart by their message."""
    if isinstance(e, requests.exceptions.ConnectionError):
        if any(refused in str(e) for refused in _UNREACHABLE):
            return exceptions.BenchmarkConnectionError(str(e), cause=e)
        return exceptions.BenchmarkTransportError(str(e), cause=e, error=type(e).__name__, info=str(e))
    if isinstance(e, (requests.exceptions.Timeout, requests.exceptions.ConnectTimeout)):
        return exceptions.BenchmarkConnectionTimeout(str(e), cause=e)
    if isinstance(e, requests.exceptions.HTTPError):
        return _http_error(e, e.response.status_code if e.response is not None else None)
    if isinstance(e, (pysolr.SolrError, SolrClientError)):
        msg = str(e)
        if msg.startswith("Failed to connect to server"):
            # pysolr says this for every connection error; only a node that is not there ends the run
            if any(refused in msg for refused in _UNREACHABLE):
                return exceptions.BenchmarkConnectionError(msg, cause=e, error="SolrError", info=msg)
            return exceptions.BenchmarkTransportError(msg, cause=e, error="SolrError", info=msg)
        if msg.startswith("Connection to server") and "timed out" in msg:
            return exceptions.BenchmarkConnectionTimeout(msg, cause=e, error="SolrError", info=msg)
        status = _STATUS_IN_MESSAGE.search(msg)
        if status:
            return _http_error(e, int(status.group(1)))
        return exceptions.BenchmarkTransportError(msg, cause=e, error="SolrError", info=msg)
    return exceptions.BenchmarkTransportError(str(e), cause=e, error=type(e).__name__, info=str(e))


def _solr_runner_decorator(fn):
    """Decorator that translates pysolr, requests and Solr client exceptions to BenchmarkTransportError."""
    import functools

    @functools.wraps(fn)
    async def wrapper(*args, **kwargs):
        try:
            return await fn(*args, **kwargs)
        except exceptions.BenchmarkTransportError:
            raise
        except (pysolr.SolrError, SolrClientError, requests.exceptions.RequestException) as e:
            raise _translate_solr_error(e) from e
    return wrapper


def get_collection(params):
    """Extract and validate the collection name from params."""
    collection = params.get("collection") or None
    if not collection:
        raise exceptions.DataError(
            "Operation parameter 'collection' is missing. "
            "Make sure your Solr workload specifies a 'collection' name in the operation params or param source. "
            "If you are running an OpenSearch workload, convert it first with 'solr-orbit convert-workload'."
        )
    if collection == "_all":
        raise exceptions.DataError(
            "Operation targets collection '_all', but Solr does not support querying all collections simultaneously. "
            "Remove or replace this operation in your Solr workload."
        )
    return collection


async def run_blocking(func, *args, **kwargs):
    """Run a blocking call in the default thread-pool executor, and mark it in the request context as a request of the running task:
    the service time of a task is the time from its first request to the end of its last one.

    The request is timed in the thread that makes it. The event loop, which also prepares the documents of the other clients,
    may come back to this task much later than the answer arrived."""
    loop = asyncio.get_running_loop()
    times = []

    def call():
        times.append(time.perf_counter())
        try:
            return func(*args, **kwargs)
        finally:
            times.append(time.perf_counter())

    try:
        return await loop.run_in_executor(None, call)
    finally:
        if len(times) == 2 and request_context_holder.request_context.get(None) is not None:
            request_context_holder.update_client_request_start(times[0])
            request_context_holder.update_request_start(times[0])
            request_context_holder.update_request_end(times[1])
            request_context_holder.update_client_request_end(time.perf_counter())


class SolrRunner(Runner):
    """Base class for all Solr runners.

    Wraps ``__call__`` so that pysolr and requests exceptions are automatically
    translated to ``BenchmarkTransportError`` subclasses before they reach the
    worker_coordinator framework.
    """

    def __init_subclass__(cls, **kwargs):
        super().__init_subclass__(**kwargs)
        if "__call__" in cls.__dict__:
            cls.__call__ = _solr_runner_decorator(cls.__call__)


class SolrBulkIndex(SolrRunner):
    """
    Index documents from an NDJSON corpus into Solr.

    Params:
      - ``collection``, ``bulk-size`` (default 500), ``commit`` (default False)
      - ``update-handler``: the handler the batches are posted to (default ``update``); ``update/json/docs`` flattens a
        document that holds objects into one document
      - ``zoneless-date-fields``: names of fields whose dates carry no zone; the zone (UTC) is written into them at any depth
      - ``geo-point-fields``: names of the fields that hold a geo point; a ``[lon, lat]`` array or a ``{"lon", "lat"}`` object in one is sent as ``"lat,lon"``, at any depth
      - ``body`` or ``corpus`` — NDJSON line pairs (action + document) or bytes blob
      - ``empty-string-fields``: names of the string fields, in which an empty string is stored as a value; in any other field it
        is left out, because a numeric, date or point field refuses it
      - ``child-chunk`` — optional ``{"source", "field", "input"}``: each document gets one child document under ``field`` that
        holds the text of ``source`` in ``input``. After a batch is added each child is updated atomically with the same text,
        since Solr's vectorising processor reads a document that is added or updated itself, not the children of a block.
        An empty object is left out of such a document, because Solr reads it as a child document
      - ``coerce-integer-fields``: names of integer fields whose fraction is dropped (``"800.94"`` is stored as ``800``, as OpenSearch coerces)
      - ``epoch-date-fields`` — optional ``{field: "epoch_second" | "epoch_millis"}``: a number in one of
        these fields is sent as an ISO-8601 instant, the only form a ``pdate`` field takes
    """

    async def __call__(self, client, params):
        body = params.get("body", params.get("corpus", []))
        if isinstance(body, bytes):
            corpus_lines = [line.decode("utf-8") for line in body.split(b"\n") if line]
        elif isinstance(body, str):
            corpus_lines = [line for line in body.split("\n") if line]
        else:
            corpus_lines = body

        batch_size = params.get("bulk-size", 500)
        do_commit = params.get("commit", False)
        collection = get_collection(params)
        sc = client
        add_options = {"handler": params["update-handler"]} if params.get("update-handler") else {}

        doc_stream = translate_ndjson_stream(corpus_lines, params.get("epoch-date-fields"))
        zoneless_fields = frozenset(params.get("zoneless-date-fields") or ())
        geo_point_fields = frozenset(params.get("geo-point-fields") or ())
        coerce_fields = frozenset(params.get("coerce-integer-fields") or ())
        empty_string_fields = frozenset(params.get("empty-string-fields") or ())
        chunk = params.get("child-chunk")
        wait = _wait(params)
        total_docs = 0
        errors = 0
        first_error = None

        async def send(docs):
            """The number of documents of *docs* that were not indexed. An unreachable node fails the task."""
            nonlocal first_error
            updates = add_child_chunks(docs, chunk) if chunk else []
            try:
                await run_blocking(sc.add, collection, docs, commit=False, commitWithin=1000, **wait, **add_options)
                if updates:
                    await run_blocking(sc.add, collection, updates, commit=False, commitWithin=1000, **wait, **add_options)
            except pysolr.SolrError as exc:
                translated = _translate_solr_error(exc)
                if isinstance(translated, exceptions.BenchmarkConnectionError):
                    raise translated from exc
                logging.getLogger(__name__).error("Bulk index error on batch: %s", exc)
                first_error = first_error or str(exc)
                return len(docs)
            return 0

        start = time.perf_counter()

        batch = []
        for doc in doc_stream:
            if zoneless_fields:
                write_zone_into_dates(doc, zoneless_fields)
            if coerce_fields:
                coerce_integers(doc, coerce_fields)
            if geo_point_fields:
                write_lat_lon_into_geo_points(doc, geo_point_fields)
            drop_empty_strings(doc, empty_string_fields)
            batch.append(doc)
            if len(batch) >= batch_size:
                total_docs += len(batch)
                errors += await send(batch)
                batch = []

        if batch:
            total_docs += len(batch)
            errors += await send(batch)

        if do_commit:
            await run_blocking(sc.commit, collection, **wait)

        elapsed = time.perf_counter() - start
        # total_docs counts every document sent, so this is the number actually indexed.
        weight = total_docs - errors

        result = {
            "weight": weight,
            "unit": "docs",
            "bulk-size": total_docs,
            "success": errors == 0,
            "error-count": errors,
            "took": elapsed,
        }
        if errors:
            result["error-type"] = "bulk"
            result["error-description"] = first_error
        return result

    def __str__(self):
        return "solr-bulk-index"


def _json_request_path(collection, body):
    """The handler of a JSON request: ``/combined`` for one that asks Solr's combiner to merge its queries, ``/query`` otherwise.
    A config set registers ``CombinedQuerySearchHandler`` under ``/combined`` only, because with more than one shard that handler
    answers a request without the combiner with HTTP 500."""
    combined = str((body.get("params") or {}).get("combiner", "")).lower() == "true"
    return f"/solr/{collection}/{'combined' if combined else 'query'}"


class SolrSearch(SolrRunner):
    """
    Execute a Solr search query.

    - Classic Solr params: ``q``, ``fl``, ``rows``, ``fq``, ``sort``, ``request-params``
    - Solr JSON Query body: when ``body`` is present, POSTs it to ``/solr/{collection}/query``
      using the `Solr JSON Request API <https://solr.apache.org/guide/solr/latest/query-guide/json-request-api.html>`_.
      A body with ``params.combiner`` true goes to ``/solr/{collection}/combined``.
    """

    async def __call__(self, client, params):
        collection = get_collection(params)
        sc = client

        start = time.perf_counter()

        body = params.get("body")
        if body is not None:
            path = _json_request_path(collection, body)
            if params.get("request-params"):
                path += "?" + urllib.parse.urlencode(params["request-params"], doseq=True)
            resp = await run_blocking(
                sc.raw_request, "POST", path, body, {"Content-Type": "application/json"}, params.get("request-timeout")
            )
            resp.raise_for_status()
            num_hits = resp.json().get("response", {}).get("numFound", 0)
        else:
            q = params.get("q", "*:*")
            kwargs = {}
            for key in ("fl", "rows", "fq", "sort"):
                if key in params:
                    kwargs[key] = params[key]
            kwargs.update(params.get("request-params", {}))

            results = await run_blocking(sc.search, collection, q, **_wait(params), **kwargs)
            num_hits = results.hits

        elapsed = time.perf_counter() - start

        return {
            "weight": 1,
            "unit": "ops",
            "hits": num_hits,
            "hits-total": num_hits,
            "took": elapsed,
        }

    def __str__(self):
        return "solr-search"


class SolrPaginatedSearch(SolrRunner):
    """
    Execute a cursor-paginated Solr search using cursorMark.

    Fetches pages from a result set using Solr's deep pagination API, stopping either when
    the result set is exhausted or when ``pages`` pages have been fetched.
    Params:
      - ``collection``, ``q`` (default ``*:*``), ``sort`` (must include a uniqueKey field,
        defaults to ``id asc``)
      - ``pages`` — maximum number of pages to fetch; unbounded when absent
      - ``results-per-page`` or ``rows`` — page size, default 100
      - ``fl``, ``fq``
      - ``request-params`` — additional Solr query params passed through
    Returns weight = total docs fetched across all pages.
    """

    async def __call__(self, client, params):
        collection = get_collection(params)
        sc = client
        q = params.get("q", "*:*")
        max_pages = params.get("pages")
        rows = params.get("results-per-page", params.get("rows", 100))
        sort = params.get("sort", "id asc")
        kwargs = {"rows": rows, "sort": sort}
        for key in ("fl", "fq"):
            if key in params:
                kwargs[key] = params[key]
        kwargs.update(params.get("request-params", {}))

        cursor_mark = "*"
        total_docs = 0
        pages = 0
        start = time.perf_counter()

        while True:
            kwargs["cursorMark"] = cursor_mark
            results = await run_blocking(sc.search, collection, q, **_wait(params), **kwargs)
            next_cursor = getattr(results, "nextCursorMark", None)
            total_docs += len(results.docs)
            pages += 1
            if max_pages is not None and pages >= max_pages:
                break
            if next_cursor is None or next_cursor == cursor_mark:
                break
            cursor_mark = next_cursor

        elapsed = time.perf_counter() - start
        return {
            "weight": total_docs,
            "unit": "docs",
            "hits": total_docs,
            "pages": pages,
            "took": elapsed,
        }

    def __str__(self):
        return "solr-paginated-search"


class SolrCommit(SolrRunner):
    """
    Commit pending changes in Solr.

    Params:
      - ``collection``, ``soft-commit`` (bool, default False), ``request-timeout`` (seconds to wait for the answer)
    """

    async def __call__(self, client, params):
        collection = get_collection(params)
        sc = client
        soft = params.get("soft-commit", False)

        start = time.perf_counter()
        if soft:
            await run_blocking(sc.commit, collection, softCommit=True, **_wait(params))
        else:
            await run_blocking(sc.commit, collection, **_wait(params))
        elapsed = time.perf_counter() - start

        return {"weight": 1, "unit": "ops", "took": elapsed}

    def __str__(self):
        return "solr-commit"


class SolrOptimize(SolrRunner):
    """
    Force-merge Solr segments (optimize).

    Params:
      - ``collection``
      - ``max-segments`` (int, optional). Omitted by default.
      - ``request-timeout`` (seconds, optional): how long to wait for the merge. The answer comes when the merge is done, so a
        large index needs more than the client's own timeout.

    **The default is Solr's own, which is no longer "one segment".** Modern
    Solr honours the merge policy's ``maxSegmentSizeMB`` when ``maxSegments``
    is not given, merging down to as few segments as that ceiling allows
    rather than to a single one. Forcing ``maxSegments=1`` instead produces an
    index shape that no production system would ever hold -- a single
    enormous segment -- and costs a full rewrite of the entire index to get
    there, which on a 165M-document corpus is the longest single operation in
    a benchmark run by a wide margin.

    Passing the parameter explicitly still forces the old behaviour, for a
    workload that wants exactly one segment and is willing to pay for it.
    """

    async def __call__(self, client, params):
        collection = get_collection(params)
        sc = client
        max_segments = params.get("max-segments")

        # Only forward the argument when the workload actually asked for it:
        # pysolr sends a bare `<optimize />` when it is absent, which is what
        # lets Solr apply maxSegmentSizeMB.
        kwargs = {} if max_segments in (None, "") else {"maxSegments": int(max_segments)}
        timeout = params.get("request-timeout")
        if timeout not in (None, ""):
            kwargs["timeout"] = float(timeout)

        start = time.perf_counter()
        await run_blocking(sc.optimize, collection, **kwargs)
        elapsed = time.perf_counter() - start

        return {"weight": 1, "unit": "ops", "took": elapsed}

    def __str__(self):
        return "solr-optimize"


def _wait(params) -> dict:
    """``timeout`` for a request that is given a time of its own to wait for the answer: ``{}`` where it is not, so that the
    request is made as it always was."""
    timeout = params.get("request-timeout")
    return {} if timeout is None else {"timeout": timeout}


async def _request_metrics(client, path, **wait):
    """GET a Metrics API path, fail the task on an error status, and return the response and the seconds it took."""
    start = time.perf_counter()
    resp = await run_blocking(client.raw_request, "GET", path, **wait)
    resp.raise_for_status()
    return resp, time.perf_counter() - start


class SolrCollectionMetrics(SolrRunner):
    """
    Read the Metrics API for one collection, ``/solr/admin/metrics?collection=<name>``, or, when no collection is named,
    for every collection on the node the client is connected to and the node's own metrics. Solr 10 answers in Prometheus
    text format, so the response is checked for its status and not parsed.

    Params:
      - ``collection`` (default: every collection on the node; ``_all`` means the same)

    A named collection that Solr has no metrics for, such as one that does not exist, is answered with an empty body
    and fails the task here, so that the task does not time a request that returned nothing.

    A ``condition`` is refused. The merge-count condition that upstream workloads use is written as ``wait-for-merges``
    by ``convert-workload``, so any condition that reaches this runner has no Solr form.
    """

    async def __call__(self, client, params):
        if params.get("condition"):
            raise exceptions.DataError(
                "collection-metrics with a condition has no Solr form; waiting for merges to finish is 'wait-for-merges'")
        target = params.get("collection")
        named = bool(target) and target != "_all"
        path = "/solr/admin/metrics"
        if named:
            path += "?collection=" + urllib.parse.quote(str(target), safe="")
        resp, took = await _request_metrics(client, path, **_wait(params))
        if named and not resp.text.strip():
            raise exceptions.DataError(f"the Metrics API returned no metrics for collection '{target}'")
        return {"weight": 1, "unit": "ops", "took": took, "success": True}

    def __str__(self):
        return "solr-collection-metrics"


class SolrNodeMetrics(SolrRunner):
    """
    Read every metric of the node the client is connected to, ``GET /solr/admin/metrics`` (Prometheus text format);
    the other nodes of a cluster answer on their own address.
    """

    async def __call__(self, client, params):
        _, took = await _request_metrics(client, "/solr/admin/metrics", **_wait(params))
        return {"weight": 1, "unit": "ops", "took": took, "success": True}

    def __str__(self):
        return "solr-node-metrics"


class SolrWaitForMerges(SolrRunner):
    """
    Poll COLSTATUS until no merge is running on any shard leader.

    Params:
      - ``retry-wait-period`` (default 2.0s), ``max-wait-seconds`` (default 3600s)
      - ``confirm-wait-period`` (default 1.0s): how long after a poll that shows no merge the answer is checked again

    ``COLSTATUS`` with ``segments=true`` asks each shard leader for its segments, including the merges
    it is running, from whichever node receives the request. Solr 10 does not export running merges
    as a metric, and a core's own segments API answers only on the node that holds the core. Only the
    leaders are asked: a shard with several NRT replicas can still be merging on the others.

    Like the condition it replaces (``_all.total.merges.current``), it waits for every collection in the cluster. A shard
    whose leader cannot be asked, and a poll that fails, keep the wait going: the task is successful only when every leader
    answered that it is running no merge, and fails at ``max-wait-seconds`` otherwise.

    A finished merge is listed as running until it ends and its segment only appears a moment later (0.7 to 0.9 s measured
    on Solr 10.1), so a poll in between shows no merge and the old segments. The answer therefore counts only when a second
    poll ``confirm-wait-period`` later also shows no merge and the same segments.
    """

    async def __call__(self, client, params):
        sc = client
        retry_wait = float(params.get("retry-wait-period", 2.0))
        confirm_wait = float(params.get("confirm-wait-period", 1.0))
        max_wait = float(params.get("max-wait-seconds", 3600))
        path = "/solr/admin/collections?action=COLSTATUS&segments=true&wt=json"
        start = time.perf_counter()
        quiet_with = None  # the segments seen by the last poll that showed no merge
        done = False

        while True:
            running, unknown, segments = None, True, None
            try:
                resp = await run_blocking(sc.raw_request, "GET", path, **_wait(params))
                resp.raise_for_status()
                running, unknown, segments = self._running_merges(resp.json())
            except Exception as exc:  # a node that restarts answers a poll with an error; the next poll may answer
                self.logger.warning("wait-for-merges: COLSTATUS failed (%s), asking again", exc)

            # no merge counted is only an answer when every shard leader was asked and answered
            quiet = running == 0 and not unknown
            if quiet and segments == quiet_with:
                done = True
                break
            quiet_with = segments if quiet else None
            if time.perf_counter() - start >= max_wait:
                break
            await asyncio.sleep(confirm_wait if quiet else retry_wait)

        return {
            "weight": 1,
            "unit": "ops",
            "took": time.perf_counter() - start,
            "success": done,
        }

    @staticmethod
    def _running_merges(status: dict):
        """(merges running on the shard leaders that answered, whether some shard has no answer from its leader, the segments seen).

        COLSTATUS leaves a shard's ``segInfos`` out when its leader is missing, inactive or could not be asked, so a shard
        without them is unknown, which is not the same as having no merge."""
        running, unknown, segments = 0, False, set()
        for cname, coll in status.items():
            if not isinstance(coll, dict):
                continue
            for sname, shard in (coll.get("shards") or {}).items():
                if not isinstance(shard, dict):
                    continue
                seg_infos = (shard.get("leader") or {}).get("segInfos")
                if seg_infos is None:
                    unknown = True
                else:
                    running += len(seg_infos.get("runningMerges") or {})
                    segments.update((cname, sname, seg) for seg in (seg_infos.get("segments") or {}))
        return running, unknown, frozenset(segments)

    def __str__(self):
        return "solr-wait-for-merges"


class SolrSampledSearch(SolrRunner):
    """
    A search whose statistics are computed over a sample: take the ``size`` best-scoring documents of the query, then run the
    facets over those documents only. Solr has no single request for that, so it is two.

    Params:
      - ``collection``, ``unique-key`` (default ``id``): the field that names a document
      - ``sample``: ``query`` (and optionally ``filter``) that picks the sample, or ``request``, a whole JSON request that does
        (a combined one, say), and ``size``, the number of documents
      - ``body``: the JSON request that computes the statistics; its ``query`` and ``filter`` are replaced by
        the sampled documents, and so is the foreground of a ``relatedness()`` facet (``params.fore``)

    Documents with equal scores come in index order, so which of them make the sample depends on how the index is laid out.
    ``size`` is the count for the collection, not per shard.
    """

    async def __call__(self, client, params):
        collection = get_collection(params)
        sample, body = params["sample"], dict(params["body"])
        headers = {"Content-Type": "application/json"}
        start = time.perf_counter()

        key = params.get("unique-key", "id")
        if sample.get("request"):
            # a request of its own picks the sample, such as a combined one: the order is its own, and each list of a combiner is
            # asked for as many documents as the sample holds
            pick = copy.deepcopy(sample["request"])
            pick["limit"], pick["fields"] = sample["size"], key
            if pick.get("params", {}).get("combiner"):
                pick["params"].setdefault("shards.rows", sample["size"])
        else:
            pick = {"query": sample.get("query", "*:*"), "limit": sample["size"], "fields": key, "sort": "score desc"}
            if sample.get("filter"):
                pick["filter"] = sample["filter"]
        resp = await run_blocking(client.raw_request, "POST", _json_request_path(collection, pick), pick, headers, params.get("request-timeout"))
        resp.raise_for_status()
        ids = [doc[key] for doc in resp.json().get("response", {}).get("docs", [])]
        # a query that matches nothing has an empty sample, and the statistics over it are asked for all the same: a task that
        # returned after one request would time another operation
        in_sample = terms_filter(key, ids) if ids else "-*:*"
        body["query"] = in_sample
        body.pop("filter", None)
        if "fore" in body.get("params", {}):
            body["params"] = dict(body["params"], fore=in_sample)
        resp = await run_blocking(client.raw_request, "POST", _json_request_path(collection, body), body, headers, params.get("request-timeout"))
        resp.raise_for_status()
        num_hits = resp.json().get("response", {}).get("numFound", 0)
        return {"weight": 1, "unit": "ops", "hits": num_hits, "hits-total": num_hits, "took": time.perf_counter() - start}

    def __str__(self):
        return "solr-sampled-search"


class _CollectionBackupRunner(SolrRunner):
    """Asks the Collections API for a backup or a restore and waits until it is complete, which is the time it reports.

    The synchronous form returns before a restored collection can be searched (measured: its replica is ``active`` and it holds no
    documents until the request status says ``completed``), so the request is asynchronous and its status is polled."""

    action = None
    # the whole operation may take longer than a request: the executor waits for ``timeout`` (default one hour), not for the client's
    waits_for_completion = True

    async def __call__(self, client, params):
        collection = get_collection(params)
        location = params.get("location")
        if not location or not params.get("backup-name"):
            raise exceptions.ConfigurationError(
                f"'{self.action}' needs 'backup-name' and a 'location': set snapshot_repository_settings.location (a path the node "
                "allows) in the workload parameters.")
        request_id = uuid.uuid4().hex
        start = time.perf_counter()
        query = urllib.parse.urlencode({"action": self.action, "collection": collection, "name": params["backup-name"], "location": location,
                           "async": request_id, "wt": "json"})
        response = await run_blocking(client.raw_request, "GET", f"/solr/admin/collections?{query}")
        state, message = ("failed", response.text[:300]) if response.status_code >= 400 else ("running", "")
        deadline = start + float(params.get("timeout", 3600))
        # submitted and running are not final: completed, failed and notfound are
        while state in ("running", "submitted") and time.perf_counter() < deadline:
            await asyncio.sleep(1)
            status = await run_blocking(
                client.raw_request, "GET", "/solr/admin/collections?" + urllib.parse.urlencode({"action": "REQUESTSTATUS", "requestid": request_id, "wt": "json"}))
            body = status.json().get("status", {}) if status.status_code < 400 else {}
            state, message = body.get("state", "running"), body.get("msg", "")
        took = time.perf_counter() - start
        if state != "completed":
            logging.getLogger(__name__).error("%s of collection %s ended as %s: %s", self.action, collection, state, message)
        await run_blocking(
            client.raw_request, "GET", "/solr/admin/collections?" + urllib.parse.urlencode({"action": "DELETESTATUS", "requestid": request_id, "wt": "json"}))
        result = {"weight": 1, "unit": "ops", "success": state == "completed", "error-count": 0 if state == "completed" else 1, "took": took}
        if state != "completed":
            result["error-type"] = "backup" if self.action == "BACKUP" else "restore"
            result["error-description"] = f"{self.action} of collection {collection} ended as {state}: {' '.join(str(message).split())[:300]}"
        return result


class BackupCollection(_CollectionBackupRunner):
    action = "BACKUP"

    def __repr__(self, *args, **kwargs):
        return "backup-collection"


class RestoreCollection(_CollectionBackupRunner):
    action = "RESTORE"

    def __repr__(self, *args, **kwargs):
        return "restore-collection"


class SolrCreateCollection(SolrRunner):
    """
    Collection creation — optionally with configset upload.

    Params:
      - ``collection``, ``configset`` (default: collection name),
        ``configset-path`` (local dir; omit to use existing server configset),
        ``num-shards`` (default 1), ``replication-factor`` (default 1),
        ``tlog-replicas`` (default 0), ``pull-replicas`` (default 0),
        ``delete-configset-on-error`` (default True),
        ``ignore-existing`` (default False): a collection of that name that is there already is used as it is. Without it the run
        stops, because the collection may hold another schema and other documents than the ones this run would measure
    """

    async def __call__(self, client, params):
        sc = client
        collection = params["collection"]
        configset = params.get("configset", collection)
        configset_path = params.get("configset-path")
        num_shards = params.get("num-shards", 1)
        replication_factor = params.get("replication-factor", 1)
        tlog_replicas = params.get("tlog-replicas", 0)
        pull_replicas = params.get("pull-replicas", 0)

        start = time.perf_counter()

        if configset_path:
            await run_blocking(sc.upload_configset, configset, configset_path)
            logging.getLogger(__name__).info("Uploaded configset '%s' from '%s'", configset, configset_path)

        try:
            await run_blocking(
                sc.create_collection,
                collection,
                configset,
                num_shards,
                replication_factor,
                tlog_replicas,
                pull_replicas,
            )
        except CollectionAlreadyExistsError as exc:
            if not params.get("ignore-existing"):
                raise exceptions.SystemSetupError(
                    f"Collection '{collection}' already exists. Delete it first (a 'delete-collection' task before this one), "
                    "or set 'ignore-existing' to use it as it is.") from exc
            logging.getLogger(__name__).warning("Collection '%s' already exists, used as it is.", collection)
        except Exception as exc:
            if configset_path and params.get("delete-configset-on-error", True):
                try:
                    await run_blocking(sc.delete_configset, configset)
                except Exception as cleanup_exc:
                    logging.getLogger(__name__).warning("Failed to clean up configset '%s': %s", configset, cleanup_exc)
            if isinstance(exc, SolrClientError):
                raise exceptions.SystemSetupError(f"Collection '{collection}' could not be created: {exc}") from exc
            raise

        elapsed = time.perf_counter() - start
        return {"weight": 1, "unit": "ops", "took": elapsed}

    def __str__(self):
        return "solr-create-collection"


class SolrDeleteCollection(SolrRunner):
    """
    Delete a Solr collection, optionally deleting its configset too.

    Params:
      - ``collection``, ``configset`` (default: collection name),
        ``delete-configset`` (bool, default True),
        ``ignore-missing`` (bool, default True)
    """

    async def __call__(self, client, params):
        sc = client
        collection = params["collection"]
        configset = params.get("configset", collection)
        ignore_missing = params.get("ignore-missing", True)
        delete_configset = params.get("delete-configset", True)

        start = time.perf_counter()
        try:
            await run_blocking(sc.delete_collection, collection)
        except CollectionNotFoundError:
            if not ignore_missing:
                raise
            logging.getLogger(__name__).info("Collection '%s' not found, skipping delete.", collection)

        if delete_configset:
            try:
                await run_blocking(sc.delete_configset, configset)
            except Exception as exc:
                logging.getLogger(__name__).warning("Could not delete configset '%s': %s", configset, exc)

        elapsed = time.perf_counter() - start
        return {"weight": 1, "unit": "ops", "took": elapsed}

    def __str__(self):
        return "solr-delete-collection"


class RawRequest(SolrRunner):
    """
    Send an arbitrary HTTP request to any Solr endpoint.

    A 4xx or 5xx response is reported as a failed request, like the other runners. A request to ``/stream`` or ``/sql`` is
    read further: both answer HTTP 200 when a statement fails and write the failure as an ``EXCEPTION`` tuple of the body, which
    fails the request too.

    Params:
      - ``method`` (default "GET"), ``path``, ``body``, ``headers``
    """

    async def __call__(self, client, params):
        sc = client
        method = params.get("method", "GET")
        path = params["path"]
        body = params.get("body")
        headers = params.get("headers", {})

        start = time.perf_counter()
        resp = await run_blocking(sc.raw_request, method, path, body, headers, **_wait(params))
        elapsed = time.perf_counter() - start
        # raw_request returns error responses instead of raising; SolrRunner turns this
        # HTTPError into a BenchmarkTransportError, so the request counts as an error.
        resp.raise_for_status()
        if path.split("?", 1)[0].rstrip("/").endswith(("/stream", "/sql")):
            failure = _exception_tuple(resp)
            if failure is not None:
                raise exceptions.BenchmarkTransportError(
                    f"{path.split('?', 1)[0]} failed: {failure}", status_code=resp.status_code, error="EXCEPTION", info=failure)

        return {
            "weight": 1,
            "unit": "ops",
            "http-status": resp.status_code,
            "took": elapsed,
        }

    def __str__(self):
        return "raw-request"


def _exception_tuple(resp):
    """The ``EXCEPTION`` of a ``/stream`` or ``/sql`` response, or None when there is none or the body is not a result set."""
    try:
        docs = resp.json()["result-set"]["docs"]
    except (ValueError, KeyError, TypeError):
        return None
    return next((doc["EXCEPTION"] for doc in docs if isinstance(doc, dict) and "EXCEPTION" in doc), None)


class SolrStreamingExpression(SolrRunner):
    """
    Run a streaming expression (``/stream``) and wait for it to finish.

    ``/stream`` answers HTTP 200 when the expression fails and reports the failure in an ``EXCEPTION`` tuple of the body, so
    the body is read: an ``EXCEPTION`` fails the request. An expression wrapped in ``update`` reports what it wrote.

    Params:
      - ``collection``: the collection the expression is sent to
      - ``expression``: the streaming expression
      - ``request-timeout`` (optional): seconds to wait for the answer, which comes when the expression has run to its end
    Returns the number of documents ``update`` indexed, or the number of tuples the expression returned.
    """

    async def __call__(self, client, params):
        collection = get_collection(params)
        expression = params["expression"]
        body = urllib.parse.urlencode({"expr": expression})
        headers = {"Content-Type": "application/x-www-form-urlencoded"}

        start = time.perf_counter()
        resp = await run_blocking(client.raw_request, "POST", f"/solr/{collection}/stream", body, headers, params.get("request-timeout"))
        elapsed = time.perf_counter() - start
        resp.raise_for_status()

        docs = resp.json()["result-set"]["docs"]
        failures = [doc["EXCEPTION"] for doc in docs if "EXCEPTION" in doc]
        if failures:
            raise exceptions.BenchmarkTransportError(
                f"streaming expression failed: {failures[0]}", status_code=resp.status_code, error="EXCEPTION", info=failures[0])
        written = [doc["totalIndexed"] for doc in docs if "totalIndexed" in doc]
        weight = written[-1] if written else len([doc for doc in docs if not doc.get("EOF")])

        return {
            "weight": weight,
            "unit": "docs",
            "http-status": resp.status_code,
            "took": elapsed,
        }

    def __str__(self):
        return "streaming-expression"
