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

"""Unit tests for solrorbit/client.py (SolrAdminClient)"""

import io
import unittest
from unittest.mock import MagicMock

from solrorbit.client import (
    SolrAdminClient,
    SolrClientError,
    CollectionAlreadyExistsError,
    CollectionNotFoundError,
)


def _make_response(status_code=200, json_data=None, text="", headers=None):
    """Helper to create a mock requests.Response."""
    resp = MagicMock()
    resp.status_code = status_code
    resp.ok = 200 <= status_code < 300
    resp.text = text
    resp.headers = headers or {"Content-Type": "application/json"}
    if json_data is not None:
        resp.json.return_value = json_data
    else:
        resp.json.side_effect = ValueError("No JSON")
    return resp


class TestSolrAdminClientRawRequestTimeout(unittest.TestCase):
    def _sent_timeout(self, **kwargs):
        client = SolrAdminClient("localhost", timeout=30)
        client._session = MagicMock()
        client.raw_request("POST", "/solr/c/stream", **kwargs)
        return client._session.request.call_args.kwargs["timeout"]

    def test_the_timeout_of_the_client_is_used_when_the_request_names_none(self):
        self.assertEqual(30, self._sent_timeout())

    def test_a_request_can_wait_longer_than_the_client_does(self):
        self.assertEqual(1800, self._sent_timeout(timeout=1800))


class TestOptimizeTimeout(unittest.TestCase):
    def _client(self):
        from unittest.mock import patch
        from solrorbit.client import SolrClient
        client = SolrClient.__new__(SolrClient)
        client._pysolr_clients = {}
        solr = MagicMock()
        solr.timeout = 30
        seen = []
        solr.optimize.side_effect = lambda **kw: seen.append(solr.timeout)
        patch.object(SolrClient, "_get_pysolr", return_value=solr).start()
        self.addCleanup(patch.stopall)
        return client, solr, seen

    def test_the_merge_may_take_longer_than_the_client_waits_and_the_client_goes_back_to_its_own(self):
        client, solr, seen = self._client()
        client.optimize("c", timeout=7200)
        self.assertEqual([7200], seen)
        self.assertEqual(30, solr.timeout)

    def test_the_timeout_is_given_back_when_the_merge_fails(self):
        client, solr, _ = self._client()
        solr.optimize.side_effect = RuntimeError("boom")
        with self.assertRaises(RuntimeError):
            client.optimize("c", timeout=7200)
        self.assertEqual(30, solr.timeout)

    def test_without_a_timeout_the_client_keeps_its_own(self):
        client, _solr, seen = self._client()
        client.optimize("c")
        self.assertEqual([30], seen)


class TestSolrAdminClientGetVersion(unittest.TestCase):
    def _make_client_with_mock_session(self):
        client = SolrAdminClient("localhost")
        client._session = MagicMock()
        return client

    def test_get_version_success(self):
        client = self._make_client_with_mock_session()
        resp = _make_response(json_data={"lucene": {"solr-spec-version": "9.7.0"}})
        client._session.get.return_value = resp
        self.assertEqual("9.7.0", client.get_version())

    def test_get_version_missing_key_raises(self):
        client = self._make_client_with_mock_session()
        resp = _make_response(json_data={"lucene": {}})
        client._session.get.return_value = resp
        with self.assertRaises(SolrClientError):
            client.get_version()

    def test_get_major_version(self):
        client = self._make_client_with_mock_session()
        resp = _make_response(json_data={"lucene": {"solr-spec-version": "10.0.1"}})
        client._session.get.return_value = resp
        self.assertEqual(10, client.get_major_version())


class TestSolrAdminClientUploadConfigset(unittest.TestCase):
    def _make_client_with_mock_session(self):
        client = SolrAdminClient("localhost")
        client._session = MagicMock()
        return client

    def test_upload_configset_success(self):
        import tempfile
        import os
        client = self._make_client_with_mock_session()
        resp = _make_response(status_code=200)
        client._session.put.return_value = resp

        with tempfile.TemporaryDirectory() as tmpdir:
            # Create a minimal configset directory structure
            conf_dir = os.path.join(tmpdir, "conf")
            os.makedirs(conf_dir)
            with open(os.path.join(conf_dir, "schema.xml"), "w") as f:
                f.write("<schema/>")

            client.upload_configset("test-config", tmpdir)
            client._session.post.assert_called_once()
            args, kwargs = client._session.post.call_args
            self.assertIn("admin/configs", args[0])
            self.assertEqual("test-config", kwargs["params"]["name"])
            self.assertEqual("UPLOAD", kwargs["params"]["action"])
            self.assertEqual("application/zip", kwargs["headers"]["Content-Type"])

    def test_upload_configset_failure_raises(self):
        import tempfile
        import os
        client = self._make_client_with_mock_session()
        resp = _make_response(status_code=500, text="Server Error")
        client._session.post.return_value = resp

        with tempfile.TemporaryDirectory() as tmpdir:
            # Create a minimal configset directory structure
            conf_dir = os.path.join(tmpdir, "conf")
            os.makedirs(conf_dir)
            with open(os.path.join(conf_dir, "schema.xml"), "w") as f:
                f.write("<schema/>")

            with self.assertRaises(SolrClientError):
                client.upload_configset("bad-config", tmpdir)


class TestSolrAdminClientCreateCollection(unittest.TestCase):
    def _make_client_with_mock_session(self):
        client = SolrAdminClient("localhost")
        client._session = MagicMock()
        return client

    def test_create_collection_success(self):
        client = self._make_client_with_mock_session()
        resp = _make_response(status_code=200, json_data={"responseHeader": {"status": 0}})
        client._session.post.return_value = resp
        client.create_collection("my-coll", "my-config")
        client._session.post.assert_called_once()

    def test_create_collection_already_exists(self):
        client = self._make_client_with_mock_session()
        resp = _make_response(status_code=400, json_data={"error": {"msg": "already exists"}})
        client._session.post.return_value = resp
        with self.assertRaises(CollectionAlreadyExistsError):
            client.create_collection("my-coll", "my-config")

    def test_create_collection_sends_nrt_replicas(self):
        """replication_factor should be sent as nrtReplicas, not replicationFactor."""
        client = self._make_client_with_mock_session()
        resp = _make_response(status_code=200, json_data={"responseHeader": {"status": 0}})
        client._session.post.return_value = resp
        client.create_collection("my-coll", "my-config", num_shards=2, replication_factor=3)
        _, kwargs = client._session.post.call_args
        payload = kwargs["json"]
        self.assertEqual(2, payload["numShards"])
        self.assertEqual(3, payload["nrtReplicas"])
        self.assertNotIn("replicationFactor", payload)

    def test_create_collection_tlog_and_pull_replicas(self):
        """tlog_replicas and pull_replicas should be sent in the payload."""
        client = self._make_client_with_mock_session()
        resp = _make_response(status_code=200, json_data={"responseHeader": {"status": 0}})
        client._session.post.return_value = resp
        client.create_collection("my-coll", "my-config",
                                 tlog_replicas=2, pull_replicas=1)
        _, kwargs = client._session.post.call_args
        payload = kwargs["json"]
        self.assertEqual(2, payload["tlogReplicas"])
        self.assertEqual(1, payload["pullReplicas"])

    def test_create_collection_defaults_zero_tlog_pull(self):
        """tlog_replicas and pull_replicas default to 0."""
        client = self._make_client_with_mock_session()
        resp = _make_response(status_code=200, json_data={"responseHeader": {"status": 0}})
        client._session.post.return_value = resp
        client.create_collection("my-coll", "my-config")
        _, kwargs = client._session.post.call_args
        payload = kwargs["json"]
        self.assertEqual(0, payload["tlogReplicas"])
        self.assertEqual(0, payload["pullReplicas"])


class TestSolrAdminClientDeleteCollection(unittest.TestCase):
    def _make_client_with_mock_session(self):
        client = SolrAdminClient("localhost")
        client._session = MagicMock()
        return client

    def test_delete_collection_success(self):
        client = self._make_client_with_mock_session()
        resp = _make_response(status_code=200)
        client._session.delete.return_value = resp
        client.delete_collection("my-coll")

    def test_delete_collection_not_found(self):
        client = self._make_client_with_mock_session()
        resp = _make_response(status_code=404)
        client._session.delete.return_value = resp
        with self.assertRaises(CollectionNotFoundError):
            client.delete_collection("my-coll")


class TestSolrAdminClientGetNodeMetrics(unittest.TestCase):
    def _make_client_with_mock_session(self):
        client = SolrAdminClient("localhost")
        client._session = MagicMock()
        return client

    def test_json_format(self):
        client = self._make_client_with_mock_session()
        data = {"metrics": {"solr.jvm": {}}}
        resp = _make_response(json_data=data, headers={"Content-Type": "application/json"})
        client._session.get.return_value = resp
        result = client.get_node_metrics()
        self.assertIsInstance(result, dict)
        self.assertIn("metrics", result)

    def test_prometheus_format(self):
        client = self._make_client_with_mock_session()
        prometheus_text = "# HELP jvm_heap\njvm_heap_used 1234\n"
        resp = MagicMock()
        resp.ok = True
        resp.status_code = 200
        resp.headers = {"Content-Type": "text/plain"}
        resp.text = prometheus_text
        client._session.get.return_value = resp
        result = client.get_node_metrics()
        self.assertIsInstance(result, str)
        self.assertIn("jvm_heap_used", result)


class TestBuildConfigsetZip(unittest.TestCase):
    def test_zip_contains_files(self):
        import tempfile
        import os
        import zipfile
        with tempfile.TemporaryDirectory() as tmpdir:
            conf = os.path.join(tmpdir, "conf")
            os.makedirs(conf)
            with open(os.path.join(conf, "schema.xml"), "w") as f:
                f.write("<schema/>")
            with open(os.path.join(conf, "solrconfig.xml"), "w") as f:
                f.write("<config/>")

            zip_bytes = SolrAdminClient._build_configset_zip(tmpdir)
            buf = io.BytesIO(zip_bytes)
            with zipfile.ZipFile(buf) as zf:
                names = zf.namelist()
        self.assertTrue(any("schema.xml" in n for n in names))
        self.assertTrue(any("solrconfig.xml" in n for n in names))


class TestSolrAdminClientIsCloudMode(unittest.TestCase):
    def _make_client_with_mock_session(self):
        client = SolrAdminClient("localhost")
        client._session = MagicMock()
        return client

    def test_returns_true_when_clusterstatus_succeeds(self):
        client = self._make_client_with_mock_session()
        resp = _make_response(status_code=200, json_data={"cluster": {"collections": {}}})
        client._session.get.return_value = resp
        self.assertTrue(client.is_cloud_mode())

    def test_returns_false_when_solrcloud_not_running(self):
        client = self._make_client_with_mock_session()
        resp = _make_response(
            status_code=400,
            json_data={"error": {"msg": "Solr instance is not running in SolrCloud mode."}},
            text='{"error": {"msg": "Solr instance is not running in SolrCloud mode."}}',
        )
        client._session.get.return_value = resp
        self.assertFalse(client.is_cloud_mode())

    def test_returns_false_when_user_managed_mode(self):
        client = self._make_client_with_mock_session()
        resp = _make_response(
            status_code=400,
            json_data={"error": {"msg": "Collections API is disabled in user-managed mode."}},
            text='{"error": {"msg": "Collections API is disabled in user-managed mode."}}',
        )
        client._session.get.return_value = resp
        self.assertFalse(client.is_cloud_mode())

    def test_raises_on_unexpected_error_status(self):
        client = self._make_client_with_mock_session()
        resp = _make_response(
            status_code=503,
            json_data={},
            text="Service Unavailable",
        )
        client._session.get.return_value = resp
        with self.assertRaises(SolrClientError):
            client.is_cloud_mode()

    def test_raises_on_connection_error(self):
        import requests as _requests
        client = self._make_client_with_mock_session()
        client._session.get.side_effect = _requests.exceptions.ConnectionError("refused")
        with self.assertRaises(SolrClientError):
            client.is_cloud_mode()


if __name__ == "__main__":
    unittest.main()


class TestClientFactoryTimeout(unittest.TestCase):
    """--client-options=timeout:N has to reach the client that uses it.

    It used to be dropped in ClientFactory.create(), so every data operation
    ran on the 30-second constructor default. Survivable for searches and
    bulk updates; fatal for optimize, which is one HTTP request that
    force-merges the whole index. A full nyc_taxis run indexed 165,346,692
    documents over 86 minutes and then failed there at 30 seconds, having
    already done the work.
    """

    @staticmethod
    def _factory(**options):
        from solrorbit.client import ClientFactory
        return ClientFactory([{"host": "localhost", "port": 8983}], options)

    def test_the_configured_timeout_reaches_the_client(self):
        assert self._factory(timeout=7200).create()._timeout == 7200

    def test_it_also_reaches_the_pysolr_data_client(self):
        # optimize goes through pysolr, not the admin client, which is why
        # dropping it here was invisible until a force-merge took minutes.
        client = self._factory(timeout=1234).create()
        assert client._get_pysolr("c").timeout == 1234

    def test_and_the_admin_client(self):
        assert self._factory(timeout=1234).create()._admin.timeout == 1234

    def test_a_string_is_accepted(self):
        # client_options arrive parsed from a comma-separated CLI string.
        assert self._factory(timeout="900").create()._timeout == 900

    def test_the_default_applies_when_unset(self):
        from solrorbit.client import DEFAULT_CLIENT_TIMEOUT
        assert self._factory().create()._timeout == DEFAULT_CLIENT_TIMEOUT

    def test_nonsense_falls_back_rather_than_failing_the_run(self):
        # Aborting a benchmark over a typo in a tuning knob is worse than
        # running it on the default.
        from solrorbit.client import DEFAULT_CLIENT_TIMEOUT
        assert self._factory(timeout="soon").create()._timeout == DEFAULT_CLIENT_TIMEOUT
        assert self._factory(timeout=-5).create()._timeout == DEFAULT_CLIENT_TIMEOUT
