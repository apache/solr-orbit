# Integration tests

These tests run Solr Orbit against real Solr nodes: they download distributions, install and start a node on a free port, build Solr from source, run a short benchmark, and check the `list`, `info`, `download` and `create-workload` commands and the proxy handling of the downloader.

## What they need

- Docker with a running daemon, only for `test_docker_distribution` (the Docker pipeline) and the proxy test (it starts a squid container). The other modules do not need it.
- JDK 21, with `JAVA21_HOME` set.
- Network access: Solr distributions, the `apache/solr` repository for the from-sources test, and the `apache/solr-orbit-workloads` repository.

## Running them

```bash
make it                                   # all modules, through tox
pytest -s it/list_test.py it/info_test.py # the quick ones
IT_DISTRIBUTIONS=10.1.0 pytest -s it      # pin the Solr versions (default: 9.11.0,10.1.0)
```

They are not part of the default CI. The workflow `Run Integration Tests` starts them by hand (`workflow_dispatch`, inputs `tests` and `distribution`); run it before a release or after a change to the builder.
