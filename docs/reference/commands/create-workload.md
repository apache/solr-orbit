---
title: create-workload
parent: Command Reference
grand_parent: Reference
nav_order: 35
---

# create-workload

Creates a new workload definition from data already indexed in a live Solr instance. Use this to capture a real dataset as a replayable workload corpus.

## Syntax

```bash
solr-orbit create-workload --workload NAME --collections LIST --target-hosts HOSTS [OPTIONS]
```

## What it writes

The workload folder holds the schema of each collection (`<collection>.json`), the config set the collection uses, downloaded from the cluster into `configsets/<collection>/`, the documents (`<collection>-documents.json.bz2` and a 1,000-document `-1k` file for `--test-mode`), and a test procedure that deletes and creates each collection from its config set, indexes the documents, commits, optimizes, waits for merges and runs a `match-all` query. It runs on any cluster, since it carries its config set. A collection with fewer than 1,000 documents cannot run with `--test-mode`, which expects the 1,000 of the `-1k` file.

## Options

| Option | Short | Required | Default | Description |
|--------|-------|----------|---------|-------------|
| `--workload` | `-w` | Yes | — | Name for the generated workload |
| `--collections` | | Yes | — | Comma-separated list of Solr collection names to include |
| `--target-hosts` | `-t` | Yes | — | Comma-separated `host:port` pairs for the source Solr cluster |
| `--client-options` | `-c` | No | `timeout:60` | Comma-separated client options (e.g., `timeout:60`) |
| `--output-path` | | No | `./workloads` | Directory where the generated workload files will be written |
| `--custom-queries` | | No | — | Path to a JSON file containing custom queries to include in the workload (overrides the default `match_all` query) |
| `--number-of-docs` | | No | — | Per-collection document count overrides in `collection:count` format (e.g., `products:50000 reviews:10000`). The collection name must also appear in `--collections` |
| `--sample-frequency` | | No | — | Per-collection sampling frequency in `collection:n` format. Every *n*th document is extracted. The collection name must also appear in `--collections` |

## Examples

Create a workload from two collections on a local Solr instance:

```bash
solr-orbit create-workload \
  --workload my_workload \
  --collections products,reviews \
  --target-hosts localhost:8983 \
  --output-path /workloads/my_workload
```

Create a workload extracting a fixed number of documents per collection:

```bash
solr-orbit create-workload \
  --workload sales_workload \
  --collections orders,customers \
  --target-hosts solr-prod:8983 \
  --number-of-docs orders:100000 customers:50000 \
  --output-path /workloads/sales
```

## See also

- [Working with Workloads](../../user-guide/working-with-workloads/index.html)
- [generate-data](generate-data.html)
