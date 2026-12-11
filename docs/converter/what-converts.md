---
title: What Gets Converted
parent: Converter Tool
nav_order: 3
---

# What Gets Converted

The table below summarizes which OpenSearch Benchmark constructs are automatically converted, which require manual review, and which are skipped with a TODO comment.

## Automatically converted

| Construct | Conversion |
|-----------|------------|
| `"indices"` key in workload.json | Renamed to `"collections"` |
| `create-index` operation type | → `create-collection` |
| `delete-index` operation type | → `delete-collection` |
| Simple `match` queries | Converted to Solr JSON DSL equivalent |
| `term` / `terms` queries | Converted to Solr query string or `{!terms}` local params |
| `range` queries | Converted to Solr range filter with ISO 8601 dates |
| `bool` queries (`must` / `filter` / `should` / `must_not`) | Converted to Solr `bool` query parser |
| Date ranges with `format` parameter | Dates parsed per format and written as ISO 8601 |
| `terms` aggregations | Converted to Solr `terms` facet |
| `date_histogram` aggregations | Converted to Solr `range` facet with calendar gap. `start` and `end` come from the query's range on the same field, a `fixed_interval` starts on the epoch-aligned boundary, and `time_zone` is passed as `TZ` |
| `avg` / `sum` / `min` / `max` aggregations | Converted to Solr function query stats |
| `stats` aggregations | Converted to four function facets, `<name>_min`, `<name>_max`, `<name>_sum` and `<name>_avg` |
| Operation names with the token `agg` | Renamed to `facet` (`country_agg_cached` → `country_facet_cached`), along with the test procedures that schedule them, their `<name>_*` parameters and the keys `workload.py` registers value sources under; test procedure names are kept |
| Operation names with the words `scroll`, `date_histogram` or `function_score` | Renamed `cursor_pagination`, `date_range` and `function_query`, what Solr calls them (`date_histogram_fixed_interval` → `date_range_fixed_interval`), with their `<name>_*` parameters like the ones named after agg |
| `data-url` at the top of a workload, `#COMMENT` keys in tasks and corpora | Removed: solr-orbit reads each corpus's own `base-url` and nothing reads these keys |
| The word OpenSearch in a workload's or procedure's `description` | Replaced with Solr; other fields are left as they are |
| `index-stats` and `node-stats` | Renamed `collection-metrics` and `node-metrics`, together with their `<name>_*` parameters (`index_stats_iterations` becomes `collection_metrics_iterations`) |
| `index-stats` retried until `merges.current` reaches zero | → `wait-for-merges`, with the polling expressed as `retry-wait-period` and `max-wait-seconds` |
| `cluster-health` | Kept, with `index` renamed to `collection`; Solr Orbit's runner waits for the collection's health in CLUSTERSTATUS |
| Operations written inline in a test procedure that Jinja2 keeps from being parsed as JSON | Converted like the operations of an operations file; a task whose operation is not supported (`put-settings`) is removed |

## Requires manual review

These constructs are flagged in `CONVERTED.md` but not automatically converted:

| Construct | Reason |
|-----------|--------|
| `script_score` queries | No direct Solr equivalent; requires a custom function query |
| Complex nested aggregations (3+ levels) | Auto-translation may be incomplete; verify output |
| Custom analyzers in mapping | Configset `schema.xml` must be created manually |
| `multi_match` queries | Partially converted; review field list for Solr equivalents |
| `date_histogram` without a date range on its field in the query | `start` and `end` are the placeholders `REPLACE_WITH_START` and `REPLACE_WITH_END`; set them to the data's range |
| A task that repeats `GET /_stats` or `POST /<index>/_refresh` on a schedule | Written as `CLUSTERSTATUS` of the collection (one client, every 10 s) and a commit (every 30 s). This is lighter or different work than the original: the state has no index statistics, and a commit flushes to disk where a refresh only reopens the reader. `CONVERTED.md` says so for each task |

## Skipped (with TODO comment)

These operations are not meaningful in Apache Solr and are replaced with a `// TODO` comment in the output:

| Construct | Action |
|-----------|--------|
| OpenSearch ML Commons operations | Not applicable to Solr |
| `close-index` / `open-index` | Not applicable to Solr |
| Vector search operations (`knn`, `approximate_knn`) | Solr uses different vector search syntax; manual conversion required |

## Date format mapping

When OpenSearch range queries include a `format` parameter, the converter maps date format strings to Python `strptime` patterns:

| OpenSearch format | Python pattern |
|-------------------|---------------|
| `dd/MM/yyyy` | `%d/%m/%Y` |
| `MM/dd/yyyy` | `%m/%d/%Y` |
| `yyyy-MM-dd` | `%Y-%m-%d` |
| `dd-MM-yyyy` | `%d-%m-%Y` |
| `yyyyMMdd` | `%Y%m%d` |

Dates are converted to Solr ISO 8601 format: `YYYY-MM-DDTHH:MM:SSZ`.
