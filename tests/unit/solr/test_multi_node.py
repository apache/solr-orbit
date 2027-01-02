# SPDX-License-Identifier: Apache-2.0
#
# The OpenSearch Contributors require contributions made to
# this file be licensed under the Apache-2.0 license or a
# compatible open source license.

"""A cluster of several nodes: requests to a collection go to every host of the run, and the metrics are those of every node."""

from unittest import mock

from solrorbit import telemetry, test_run_orchestrator
from solrorbit.client import ClientFactory, SolrAdminClient, SolrClient

HOSTS = [{"host": "a", "port": 8983}, {"host": "b", "port": 8983}]


def _response(text="", json=None, content_type="text/plain"):
    resp = mock.Mock(ok=True, text=text, headers={"Content-Type": content_type})
    resp.json.return_value = json or {}
    return resp


def _admin(live_nodes, metrics):
    client = SolrAdminClient("a", 8983)
    session = mock.Mock()

    def get(url, **kwargs):
        if url.endswith("/admin/collections"):
            return _response(json={"cluster": {"live_nodes": live_nodes}})
        return _response(text=metrics[url.split("/solr/")[0]])

    session.get.side_effect = get
    client._session = session
    return client


def _requested(client, path, times=8):
    session = mock.Mock()
    client._admin._session = session
    for _ in range(times):
        client.raw_request("GET", path)
    return {call.args[1].split("/solr/")[0].split("/api/")[0] for call in session.request.call_args_list}


def test_requests_to_a_collection_take_every_host_in_turn():
    client = ClientFactory(HOSTS, {}).create()
    assert _requested(client, "/solr/c/select") == {"http://a:8983", "http://b:8983"}
    assert {client._get_pysolr("c").url for _ in range(4)} == {"http://a:8983/solr/c", "http://b:8983/solr/c"}


def test_node_and_admin_requests_stay_at_the_first_host():
    client = ClientFactory(HOSTS, {}).create()
    for path in ("/solr/admin/metrics", "/solr/admin/collections?action=LIST", "/api/node/system"):
        assert _requested(client, path) == {"http://a:8983"}


def test_clients_do_not_all_start_at_the_same_host():
    first = {SolrClient("a", hosts=[("a", 8983), ("b", 8983)])._admin.data_url() for _ in range(64)}
    assert first == {"http://a:8983", "http://b:8983"}


def test_metrics_are_those_of_every_live_node():
    client = _admin(["a:8983_solr", "b:8983_solr"], {"http://a:8983": "m 1", "http://b:8983": "m 2"})
    assert client.get_node_metrics() == "m 1\nm 2"


def test_one_node_is_read_at_the_address_of_the_run():
    client = _admin(["internal:8983_solr"], {"http://a:8983": "m 1"})
    assert client.get_node_metrics() == "m 1"


def test_merges_and_flushes_that_did_not_happen_yet_are_zero():
    client = mock.Mock()
    client.get_node_metrics.return_value = 'solr_core_requests_total{category="UPDATE"} 3'
    store = {}
    telemetry.SolrIndexingStats(client, store)._collect()
    assert (store["index_merge_count"]["value"], store["index_merge_time_ms"]["value"],
            store["index_flushes_total"]["value"]) == (0, 0, 0)


def test_merge_counters_are_summed_over_cores():
    client = mock.Mock()
    client.get_node_metrics.return_value = "\n".join(
        f'solr_core_indexwriter_merge_time_milliseconds_{part}{{core="{core}"}} {value}'
        for core, part, value in (("x", "sum", 30), ("y", "sum", 12), ("x", "count", 2), ("y", "count", 1)))
    store = {}
    telemetry.SolrIndexingStats(client, store)._collect()
    assert (store["index_merge_count"]["value"], store["index_merge_time_ms"]["value"]) == (3, 42)


def test_the_mode_check_before_a_run_uses_the_credentials_of_the_run():
    options = {"basic_auth_user": "u", "basic_auth_password": "p", "use_ssl": True}
    cfg = mock.Mock()
    cfg.opts.side_effect = lambda section, key, **kwargs: {
        "hosts": mock.Mock(default=HOSTS), "options": mock.Mock(default=options)}.get(key, False)
    with mock.patch("solrorbit.client.SolrAdminClient") as admin:
        admin.return_value.is_cloud_mode.return_value = True
        test_run_orchestrator._check_cloud_mode(cfg)
    admin.assert_called_once_with(host="a", port=8983, username="u", password="p", tls=True)
