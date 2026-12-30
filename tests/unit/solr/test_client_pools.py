# SPDX-License-Identifier: Apache-2.0
"""The pools of a worker are as large as the number of clients it drives."""

import asyncio
import threading
import time
import unittest

from solrorbit.client import ClientFactory
from solrorbit.worker_coordinator.worker_coordinator import size_executor


class TestPoolsAreSizedToTheClients(unittest.TestCase):
    def test_the_connections_a_client_keeps_follow_max_connections(self):
        client = ClientFactory([{"host": "h", "port": 1}], {"max_connections": 64}).create()
        for session in (client._admin._get_session(), client._get_pysolr("c").get_session()):
            self.assertEqual(64, session.get_adapter("http://h:1/")._pool_maxsize)

    def test_more_clients_than_the_default_threads_all_run_at_once(self):
        barrier = threading.Barrier(64, timeout=10)

        async def run():
            loop = asyncio.get_running_loop()
            size_executor(loop, 64)
            await asyncio.gather(*[loop.run_in_executor(None, barrier.wait) for _ in range(64)])

        loop = asyncio.new_event_loop()  # not asyncio.run, which would leave the later tests without a current loop
        try:
            loop.run_until_complete(run())  # with fewer than 64 threads the barrier times out
            loop.run_until_complete(loop.shutdown_default_executor())
        finally:
            loop.close()


class TestTheWorkerSizesItsPools(unittest.TestCase):
    def test_a_worker_is_ready_for_a_composite_operation_however_few_clients_it_has(self):
        from solrorbit.worker_coordinator.worker_coordinator import MIN_CONCURRENT_REQUESTS
        self.assertGreaterEqual(MIN_CONCURRENT_REQUESTS, 256)

    def test_the_executor_of_the_adapter_is_sized_by_the_adapter_itself(self):
        import inspect
        from solrorbit.worker_coordinator import worker_coordinator
        self.assertIn("size_executor(asyncio.get_running_loop()", inspect.getsource(worker_coordinator.AsyncIoAdapter.run))


class TestARequestIsTimedInItsThread(unittest.TestCase):
    def test_a_busy_event_loop_does_not_lengthen_the_recorded_request(self):
        from solrorbit import context
        from solrorbit.worker_coordinator.runner_solr import run_blocking

        async def busy():
            await asyncio.sleep(0)
            time.sleep(0.3)  # as preparing the documents of another client does: the loop is not free to see the answer

        async def request():
            async with context.RequestContextHolder().new_request_context() as ctx:
                await run_blocking(time.sleep, 0.01)
                return ctx.request_end - ctx.request_start

        async def both():
            return (await asyncio.gather(request(), busy()))[0]

        loop = asyncio.new_event_loop()
        try:
            took = loop.run_until_complete(both())
            loop.run_until_complete(loop.shutdown_default_executor())
        finally:
            loop.close()
        self.assertLess(took, 0.15)


class TestRequestTimeoutReachesTheRequest(unittest.TestCase):
    """A request that is allowed more time than the client's must not be cut at the client's, and one that is allowed less must not wait."""

    def _runner_timeouts(self, runner, params, call):
        from unittest.mock import MagicMock
        sc = MagicMock()
        sc.search.return_value = MagicMock(hits=0, docs=[], nextCursorMark=None)
        sc.raw_request.return_value.json.return_value = {}
        loop = asyncio.new_event_loop()
        try:
            loop.run_until_complete(runner(sc, params))
        finally:
            loop.close()
        return getattr(sc, call).call_args

    def test_a_search_with_a_query_string(self):
        from solrorbit.worker_coordinator.runner_solr import SolrSearch
        args = self._runner_timeouts(SolrSearch(), {"collection": "c", "q": "a:b", "request-timeout": 7200}, "search")
        self.assertEqual(7200, args.kwargs["timeout"])

    def test_a_paginated_search(self):
        from solrorbit.worker_coordinator.runner_solr import SolrPaginatedSearch
        args = self._runner_timeouts(SolrPaginatedSearch(), {"collection": "c", "request-timeout": 900}, "search")
        self.assertEqual(900, args.kwargs["timeout"])

    def test_a_commit(self):
        from solrorbit.worker_coordinator.runner_solr import SolrCommit
        args = self._runner_timeouts(SolrCommit(), {"collection": "c", "request-timeout": 300}, "commit")
        self.assertEqual(300, args.kwargs["timeout"])

    def test_a_raw_request(self):
        from solrorbit.worker_coordinator.runner_solr import RawRequest
        args = self._runner_timeouts(RawRequest(), {"path": "/solr/c/select", "request-timeout": 60}, "raw_request")
        self.assertEqual(60, args.kwargs["timeout"])

    def test_a_client_waits_for_the_time_a_request_is_given_and_leaves_the_shared_one_alone(self):
        client = ClientFactory([{"host": "h", "port": 1}], {"timeout": 30}).create()
        shared = client._get_pysolr("c")
        own = client._pysolr_for("c", 7200)
        self.assertEqual((7200, 30), (own.timeout, shared.timeout))
        self.assertIs(shared.session, own.session)
        self.assertIs(shared, client._pysolr_for("c"))
