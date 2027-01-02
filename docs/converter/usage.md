---
title: Usage
parent: Converter Tool
nav_order: 2
---

# Using the Converter

## Basic usage

```bash
solr-orbit convert-workload \
  --workload-path /path/to/osb-workload \
  --output-path /path/to/solr-workload
```

## Options

| Option | Description |
|--------|-------------|
| `--workload-path` | Path to the source OpenSearch Benchmark workload directory |
| `--output-path` | Destination directory for the converted workload |
| `--force` | Overwrite the output directory if it already exists |
| `--share-common-parts` | Write the setup steps every workload takes to `common_operations/` beside the output directory, as `solr-orbit-workloads` keeps them, and call them from the workload. The workload then loads only with that folder beside it, so copy `common_operations/` with the workloads. A shared file that is there already with other text is left alone, and a folder that holds other files (an OpenSearch Benchmark checkout, for example) is not written into; in both cases the workload keeps its own steps, and `CONVERTED.md` says so |
| `--workload-params`, `-wp` | Variables the source workload needs to be rendered: a JSON file, a JSON object or `key:value` pairs |
| `--shape-field-type` | `rpt` (default) or `rptg`: the Solr type of a `geo_shape` field. `rpt` is the prefix-tree type a `geo_point` uses; a line or a polygon can match a few documents that OpenSearch does not. `rptg` (`RptWithGeometrySpatialField`) checks the stored geometry and matched the same documents as OpenSearch; it needs `jts-core` 1.18.0 or older on the server class path with Spatial4j 0.8, the version Solr 10 ships |

## Output

The converter produces a copy of the workload in the output directory with the following changes applied:

- `"indices"` keys renamed to `"collections"` in `workload.json`
- `create-index` / `delete-index` operation types replaced with `create-collection` / `delete-collection`
- OpenSearch JSON DSL search bodies translated to Solr JSON query format
- Date range filters converted from custom formats (e.g., `dd/MM/yyyy`) to ISO 8601
- Aggregations translated to Solr facet syntax

A `CONVERTED.md` file is written to the output directory summarizing what was converted and flagging any items that require manual review.

## Example output

```
Converted workload saved to: /path/to/solr-workload

Summary:
  - workload.json: renamed 2 "indices" key(s) to "collections"
  - operations/default.json: translated 5 search bodies
  - operations/default.json: converted 3 date range filters
  - operations/default.json: translated 4 aggregations to facets

Items requiring manual review (see CONVERTED.md):
  - 1 multi_match query (partially converted)
  - 2 complex nested aggregations
```

## Idempotent re-runs

If the output directory already contains a `CONVERTED.md` file, the converter will skip it unless `--force` is passed. This makes re-runs safe after partial edits:

```bash
# Re-run without losing manual edits
solr-orbit convert-workload \
  --workload-path /path/to/osb-workload \
  --output-path /path/to/solr-workload \
  --force
```

{: .warning }
> Using `--force` overwrites all files in the output directory, including any manual edits you have made.
