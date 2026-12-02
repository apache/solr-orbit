---
title: Converter Tool
nav_order: 28
has_children: true
---

# Converter Tool

Apache Solr Orbit includes a `convert-workload` command that translates OpenSearch Benchmark workloads into Apache Solr Orbit format.

{: .note }
> The converter performs a **best-effort** translation. Most workloads require some manual review after conversion. Check the generated `CONVERTED.md` summary file for a list of items that may need attention.

## When to use the converter

Use `convert-workload` when you want to run an existing OpenSearch Benchmark workload against Apache Solr. Pre-built Solr workloads that need no conversion are available at [https://github.com/apache/solr-orbit-workloads](https://github.com/apache/solr-orbit-workloads).

## What the converter is for

The converter is a tool for the person who ports a workload; it is not part of a benchmark run. It writes what can be written once and read by anyone: the operations, test procedures, config sets, setup steps and names, so that the converted workload runs and answers like the original, and so that a change in the OpenSearch Benchmark workload shows up as a difference in its output.

It does not translate anything while a benchmark runs. A `workload.py` that builds search requests (parameter sources) or draws values (value sources) is copied as it is and has to be ported by hand or with an LLM: the port is Python in the workload that builds Solr JSON requests directly, as `geonames/workload.py` in [solr-orbit-workloads](https://github.com/apache/solr-orbit-workloads) does.

## Quick example

```bash
solr-orbit convert-workload \
  --workload-path /path/to/osb-workload \
  --output-path /path/to/solr-workload
```

The converted workload is ready to run with:

```bash
solr-orbit run \
  --pipeline benchmark-only \
  --target-hosts localhost:8983 \
  --workload-path /path/to/solr-workload
```
