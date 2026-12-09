---
title: Running a Workload
parent: Working with Workloads
grand_parent: User Guide
nav_order: 9
---

# Running a Workload

## Listing available workloads

To see which named workloads are available in the configured workload repository:

```bash
solr-orbit list workloads
```

This prints the name and description of each workload that Solr Orbit can fetch and run
by name. Workloads are fetched from the repository configured under `[workloads]` in
`~/.solr-orbit/benchmark.ini` (default:
[https://github.com/apache/solr-orbit-workloads](https://github.com/apache/solr-orbit-workloads)).

---

## Basic syntax

```bash
solr-orbit run [--pipeline PIPELINE] [--target-hosts HOSTS] \
  [--workload WORKLOAD | --workload-path PATH] [OPTIONS]
```

{: .important }
When using the `benchmark-only` pipeline, the target Solr cluster must be running in **SolrCloud (ZooKeeper) mode** — standalone/user-managed mode is not supported. For Solr 9.x, start Solr with the `-c` flag (e.g. `bin/solr start -c` or `docker run -d -p 8983:8983 solr:9 -c`). For Solr 10.0.0 and later, SolrCloud is the default. To bypass this check and run against a user-managed (non-cloud) target anyway, pass `--allow-unsupported-user-managed` (use at your own risk; many operations and workloads only work in SolrCloud mode).

---

## Using a named workload

Named workloads are fetched from
[https://github.com/apache/solr-orbit-workloads](https://github.com/apache/solr-orbit-workloads):

```bash
solr-orbit run \
  --pipeline benchmark-only \
  --target-hosts localhost:8983 \
  --workload nyc_taxis
```

---

## Using a local workload path

```bash
solr-orbit run \
  --pipeline benchmark-only \
  --target-hosts localhost:8983 \
  --workload-path /path/to/my-workload
```

---

## Selecting a test procedure

A workload may define multiple test procedures. Use `--test-procedure` to select one:

```bash
solr-orbit run \
  --pipeline benchmark-only \
  --target-hosts localhost:8983 \
  --workload nyc_taxis \
  --test-procedure bulk-only
```

If `--test-procedure` is omitted, Solr Orbit runs the default test procedure defined
in `workload.json`.

---

## Running a subset of tasks

Use `--include-tasks` or `--exclude-tasks` to run only part of a workload's schedule. Both
flags accept a comma-separated list of task names.

Run only the indexing and commit tasks, skipping all search operations:

```bash
solr-orbit run \
  --pipeline benchmark-only \
  --target-hosts localhost:8983 \
  --workload nyc_taxis \
  --include-tasks bulk-index,commit
```

Run the full workload but skip aggregation-heavy tasks:

```bash
solr-orbit run \
  --pipeline benchmark-only \
  --target-hosts localhost:8983 \
  --workload nyc_taxis \
  --exclude-tasks passenger-count-agg,date-histogram
```

Task names correspond to the `name` field on each operation in the workload's schedule.
{: .note}

---

## Test mode

Pass `--test-mode` to run a shortened version of the workload (at most 1,000 documents) for
quick validation:

```bash
solr-orbit run \
  --pipeline benchmark-only \
  --target-hosts localhost:8983 \
  --workload nyc_taxis \
  --test-mode
```

When `--test-mode` is active, Solr Orbit uses a companion `-1k` corpus file (for
example, `data-1k.json.bz2`) instead of the full dataset. See
[Creating Custom Workloads](creating-custom-workloads.html#test-mode-support) for instructions
on creating the companion file for your own workload.

---

## Targeting a multi-node cluster

Separate multiple hosts with commas:

```bash
solr-orbit run \
  --pipeline benchmark-only \
  --target-hosts node1:8983,node2:8983,node3:8983 \
  --workload nyc_taxis
```

---

## Using the Docker pipeline

The `docker` pipeline pulls the official `solr` Docker image, starts a single-node cluster,
runs the workload, and stops the cluster when finished. No JDK is required.

```bash
solr-orbit run \
  --pipeline docker \
  --distribution-version 10.1.0 \
  --workload nyc_taxis \
  --test-mode
```

---

## Using the from-distribution pipeline

The `from-distribution` pipeline downloads a Solr release archive, installs it locally,
and starts a cluster. JDK 21 must be available on the host.

```bash
solr-orbit run \
  --pipeline from-distribution \
  --distribution-version 10.1.0 \
  --workload nyc_taxis \
  --cluster-config 4gheap
```

---

## Customizing workload parameters

Override workload Jinja2 parameters at runtime with `--workload-params`:

```bash
solr-orbit run \
  --pipeline benchmark-only \
  --target-hosts localhost:8983 \
  --workload nyc_taxis \
  --workload-params "bulk_size:1000,search_clients:4"
```

Multiple parameters are separated by commas. See
[Fine-tuning Workloads](finetune-workloads.html) for a full list of tuning options.

---

## Error handling

By default, the run continues if individual operations fail. To abort on the first error:

```bash
solr-orbit run --on-error abort ...
```

---

## Verifying results

After a successful run, check the console summary for error rates and throughput. To verify
that documents were actually indexed, open the Solr Admin UI collection overview:

```
http://localhost:8983/solr/#/~collections
```

Select the collection and confirm that the document count matches the expected number for
your workload. For `nyc_taxis` in `--test-mode`, you should see approximately 1,000
documents.

The full computed results for every run are stored in
`~/.solr-orbit/benchmarks/test-runs/<run-id>/test_run.json`. To view the results for
the most recent run:

```bash
ls -t ~/.solr-orbit/benchmarks/test-runs/ | head -1 | \
  xargs -I{} cat ~/.solr-orbit/benchmarks/test-runs/{}/test_run.json | python3 -m json.tool
```
