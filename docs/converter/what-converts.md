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
| `query_string` queries with only a `query` | The text is kept (both engines read the classic Lucene syntax) and the request gets `df=_text_`, because OpenSearch searches every field for a term that names none and `_text_` holds a copy of every field. A `query_string` with `fields`, `default_field`, `default_operator`, an analyzer or any other setting, or one that names a dotted field, is not translated |
| `collapse` on a field | Converted to the request parameters `group=true` and `group.field` (Lucene's grouping module in both engines): the total counts every matching document, one document is returned per group, chosen by the request's sort. A `collapse` with `inner_hits` or a second level is not translated. Solr's `{!collapse}` filter is not used: it counts the groups, not the documents |
| `bool` queries (`must` / `filter` / `should` / `must_not`) | Converted to Solr `bool` query parser |
| Date ranges with `format` parameter | Dates parsed per format and written as ISO 8601 |
| `terms` aggregations | Converted to Solr `terms` facet |
| `date_histogram` aggregations | Converted to Solr `range` facet with calendar gap. `start` and `end` come from the query's range on the same field, a `fixed_interval` starts on the epoch-aligned boundary, and `time_zone` is passed as `TZ` |
| `avg` / `sum` / `min` / `max` aggregations | Converted to Solr function query stats |
| `cardinality` aggregations | Converted to the facet function `hll(<field>)`. the facet function `hll` has a fixed size and takes no parameters (the stats component has its own accuracy parameter), so `precision_threshold` is dropped, and `execution_hint`, which only picks OpenSearch's collection strategy, is dropped too (the conversion record says so) and the count is exact only for a single-valued string field in one collection (measured against the true counts of 2.7 million documents: `clientip` 47,636 and `request` 8,658 both exact); for a number or a date it is an estimate even on one shard (`size` 6,341 against a true 6,381, `@timestamp` 261,337 against 257,629), and across collections or shards it is an estimate within about 1 % (65.8 million documents: -0.08 % and -0.73 %). It differs from OpenSearch's estimate by the two methods' error. A cardinality with a script or a missing value is not translated |
| `range` aggregations on a number | Converted to a Solr `range` facet with `ranges` (from included, to excluded, as in OpenSearch), with the sub-aggregations. Empty buckets are kept. A `range` with `key`, `keyed`, `format` or date bounds is not translated |
| `composite` aggregations of `terms` sources | Converted to nested `terms` facets, one level per source, each sorted by index in the source's `order` and limited to the composite's `size` (default 10), so the first `size` tuples come back depth first with their counts. The answer is a tree, not a flat list, and up to `size` to the power of the number of sources buckets are computed; a document that lacks a value in an inner source makes its outer bucket yield fewer tuples than the composite would. A single `date_histogram` source is the `date_histogram` facet. `after`, `missing_bucket`, scripts and `histogram` sources are not translated |
| `multi_terms` aggregations of plain fields | Converted to nested `terms` facets sorted by count, every level but the last unlimited and the last limited to `size` (default 10); the largest `size` leaves are the tuples OpenSearch returns. The answer is a tree, and every combination of the outer fields is counted (as OpenSearch counts them). `order`, `min_doc_count`, `missing`, `shard_size` and scripts are not translated |
| `significant_text` and `significant_terms` aggregations | Converted to a `terms` facet sorted by `relatedness()` of the query (the foreground) against the whole collection; under a `terms` aggregation the foreground is the parent bucket within the query. The counts of the listed terms equal OpenSearch's; the score is Solr's, not JLH, so the order differs and a term OpenSearch ranks in its top `size` may fall outside Solr's; `min_doc_count` keeps each engine's default unless stated. A background filter, another heuristic or sub-aggregations are not translated |
| `percentiles` aggregations | Converted to `percentile(<field>, <percents>)` (the seven default percents when none are given); both engines estimate with a t-digest, so the values agree within each one's error and not to the digit. `keyed`, `tdigest`, `hdr`, `missing` and scripts are not translated |
| `extended_stats` aggregations | Converted to eight function facets, `<name>_count`, `_min`, `_max`, `_avg`, `_sum`, `_sumsq`, `_variance` and `_stddev`. The count, minimum, maximum, average, sum and sum of squares equal OpenSearch's; Solr's variance and standard deviation are the sample ones (OpenSearch's `variance_sampling` and `std_deviation_sampling`), not its default population ones, and the `sigma` bounds are not produced |
| `filter` and `filters` aggregations (named filters) | Converted to `query` facets, one per filter (`<name>_<filter>` for `filters`), with the sub-aggregations repeated under each. Anonymous filters, `other_bucket` and `keyed` are not translated |
| `global` aggregations | Converted to a `query` facet over `*:*` whose domain excludes the tags the request puts on its query and filters, so it counts every document as OpenSearch's `global` does |
| `post_filter` | Converted to a tagged filter query that the aggregations exclude, so it narrows the hits and not the aggregations; a bare metric next to it is wrapped in a `query` facet and its value sits under the key `value` |
| `span_near` queries of `span_term` clauses | Converted to Solr's `xmlparser` (`SpanNear` with the same `slop` and `in_order`, a Lucene span query over unanalysed terms in both engines), written as a nested query. Other span clauses and `boost` are not translated. Note that OpenSearch itself refuses a span query on a `match_only_text` field, the mapping every big5 index body uses |
| `intervals` queries (`all_of`, `match`, with `ordered` and `max_gaps`) | Converted to Solr's `intervals` parser with the field as `df` and the same JSON; other rules (`prefix`, `any_of`, filters, analyzers) are not translated. The same remark about `match_only_text` applies |
| `prefix`, `wildcard` and `regexp` queries on a field | Converted to Solr's prefix parser (`{!prefix f=<field>}<value>`, no analysis, as in OpenSearch) and to the Lucene syntax (`<field>:s*a*`, `<field>:/s.*/`); all three are Lucene's `PrefixQuery`, `WildcardQuery` and `RegexpQuery` over the terms of the field. Solr's Lucene syntax lower-cases the value of a text field first, so a `wildcard` or `regexp` with an upper-case letter is not translated (`S*` counted 0 documents in OpenSearch and 97,207,923 in Solr); `case_insensitive`, `flags`, `max_determinized_states`, `rewrite`, `boost`, a value with whitespace, and for a wildcard a backslash or only `*` are not translated either |
| `min_score` | Converted to a filter `{!frange l=<score>}query($q)`: hits and aggregations see only the documents that reach the score. The score is Solr's BM25, while OpenSearch scores a `match_only_text` field 1.0 per matching clause, so a threshold above the lowest score of a match keeps different documents |
| `adjacency_matrix` aggregations | Converted to one `query` facet per filter (`<name>_<filter>`) and one per pair (`<name>_<a>&<b>`, names sorted), with the sub-aggregations repeated; Solr returns a count of 0 where OpenSearch leaves a bucket out. A `separator` is not translated |
| `percentile_ranks` aggregations | Converted to exact counts: `<name>_le_<value>` (a `query` facet of the documents at or below the value) and `<name>_count`; the rank is `100 * le / count`, computed by the reader. OpenSearch's rank is a t-digest estimate, so the two differ by that estimate's error (up to 2.7 points at the low end on 300,000 documents). `keyed`, `tdigest`, `hdr`, `missing` and scripts are not translated |
| `matrix_stats` aggregations | Converted to raw sums: `<name>_count`, `<name>_sum_<f>`, `_sum2_<f>`, `_sum3_<f>`, `_sum4_<f>` for every field and `<name>_sumprod_<f>_<g>` for every pair, from which the reader computes the mean, variance, skewness, kurtosis, covariance and correlation. Every document is assumed to hold every field, and ten aggregations for two fields are more work than OpenSearch's one pass. `mode` and `missing` are not translated |
| `stats` aggregations | Converted to four function facets, `<name>_min`, `<name>_max`, `<name>_sum` and `<name>_avg` |
| The workload parameter `index_name` | Renamed `collection_name`, the name solr-orbit-workloads uses, in the JSON and Markdown files (the Jinja2 variable, the `{% raw %}{% with %}{% endraw %}` blocks that set it, the README that documents it); a `.py` file that mentions it is reported in the conversion record and left as it is |
| Operation names with the token `agg` | Renamed to `facet` (`country_agg_cached` → `country_facet_cached`), along with the test procedures that schedule them, their `<name>_*` parameters and the keys `workload.py` registers value sources under; test procedure names are kept |
| `data-url` at the top of a workload, `#COMMENT` keys in tasks and corpora | Removed: solr-orbit reads each corpus's own `base-url` and nothing reads these keys |
| The word OpenSearch in a workload's or procedure's `description` | Replaced with Solr; other fields are left as they are |
| `workload.py` | Copied as it is. Each parameter source, value source and runner it registers is marked with a `# TODO(solr-orbit)` comment in the copy and listed in `CONVERTED.md` under "workload.py: to port", with what the port has to do; one whose operation was left out is marked for removal |
| Operation names with the words `scroll`, `date_histogram`, `function_score`, `significant_text` or `with_after` | Renamed `cursor_pagination`, `date_range`, `function_query`, `relatedness` and `with_cursor`, what Solr calls them (`date_histogram_fixed_interval` → `date_range_fixed_interval`), with their `<name>_*` parameters like the ones named after agg |
| `index-stats` and `node-stats` | Renamed `collection-metrics` and `node-metrics`, together with their `<name>_*` parameters (`index_stats_iterations` becomes `collection_metrics_iterations`) |
| PPL searches (`raw-request` to `/_plugins/_ppl`) | A statement of Solr's SQL handler, or, where that cannot run it, a streaming expression or a select request; the procedure needs the `sql` module. A query with a command that has no such form is left out, with the reason in `CONVERTED.md` |
| `hybrid` queries | A request of Solr's combiner (`params.combiner`), which the config set serves under `/combined`; the lists are merged by reciprocal rank fusion, also where the search pipeline normalises scores (noted in `CONVERTED.md`) |
| Ingest pipelines | An update chain of the config set, chosen by the bulk operation's `update-handler`; a pipeline with a processor that has no Solr form is left out |
| `reindex` and transforms | A `streaming-expression` operation that reads the source collections and writes the target; a continuous transform is left out |
| `create-snapshot` and `restore-snapshot` | `backup-collection` and `restore-collection`, a Collections API backup and restore that the runner waits for. The location is `snapshot_repository_settings.location` of the run |
| `search.default_search_timeout` | A task that sets `timeAllowed` of the collection after the step that creates it |
| `index.sort.field` and `index.sort.order` in a procedure's index settings | A config set named `<collection>_sorted` whose `SortingMergePolicyFactory` sorts the index the same way, passed to that procedure; a sort over a field without doc values is not applied and is reported |
| `index.refresh_interval`, `index.translog.flush_threshold_size` and `index.number_of_shards` in a procedure's index settings | A config set named `<collection>_fast` whose update handler soft-commits at the refresh interval (`autoSoftCommit/maxTime`; `-1` leaves it unset) and hard-commits when the transaction log passes the size (`autoCommit/maxSize`, which the Config API refuses, so it is a config set), passed to that procedure, and the shard count as that procedure's `num_shards` (default: the one the setting names). A value that is not plain, or a config set without those commit settings, leaves the procedure out with the reason. Another index setting in the same block, such as a codec, is reported and not carried. A block that also sorts the index gets the sort only |
| A `sampler` aggregation around other aggregations | Converted to `sampled-search`: the best documents of the query first, then the facets over exactly those |
| `index-stats` retried until `merges.current` reaches zero | → `wait-for-merges`, with the polling expressed as `retry-wait-period` and `max-wait-seconds` |
| `cluster-health` | Written as a read of the cluster state (`CLUSTERSTATUS`): a collection whose creation has returned is up, so the step waits for no status |
| `force-merge` | Written as an `optimize`, which returns when the merge is done and keeps the number of seconds upstream gives as its request timeout, except that the 60 seconds the shared part gives every raw request becomes 600. `optimize_timeout` overrides the timeout for the merge alone and `request_timeout` for every request, so the value is `{{ optimize_timeout | default(request_timeout | default(<upstream's number>)) }}`; when upstream names a parameter itself, that parameter sits before `request_timeout`: `{{ optimize_timeout | default(<upstream's parameter> | default(request_timeout | default(<upstream's number>))) }}`. A run with `request_timeout` set therefore also shortens a force-merge whose upstream value was a fixed number: with `request_timeout:30` a force-merge that kept 7200 seconds now waits 30 and fails if the merge takes longer, so a run that wants short search timeouts and a long merge sets `optimize_timeout` as well; the commit and the wait for merges that follow it upstream are left out |
| `script_score` queries and `function_score` scripts | A script in the expression language, or the numeric part of Painless (arithmetic, `Math` functions that Lucene expressions also have, `doc` values, `_score`, `decayGeoGauss`), is registered in the config set as a function and called from the operation. A script outside that subset, or one whose integer division, remainder or int cast would compute another number in an expression, is left out of the output and listed in `CONVERTED.md` |
| Operations written inline in a test procedure that Jinja2 keeps from being parsed as JSON | Converted like the operations of an operations file; a task whose operation is not supported (`put-settings`) is removed |
| A test procedure that collects a schedule file whose every task was left out (a file of PPL queries) | Removed; when that would leave the workload with no procedure, it stays with the steps that load the corpus and its description says that the tasks of left-out operations were removed |

### Distinct counts: `cardinality` and PPL differ

One workload can count distinct values in two ways, and the two are not the same kind of number. A DSL `cardinality` aggregation becomes the facet function `hll(<field>)`, a HyperLogLog estimate (log2m 13). A PPL distinct count (`dc()`) becomes `COUNT(DISTINCT <field>)` in the SQL handler, or `countDist(<field>)` in a streaming facet, and both are exact. So `big5` and `clickbench`, which have both kinds of query, return an estimate for one and an exact count for the other; the SQL handler and the streaming facet have no `hll`, so the PPL side cannot be written as an estimate.

### Config set of an index name that two workloads share

An index name that another workload declares too (`weather-data-2016`, used by `noaa` and `noaa_semantic_search`) gives the config set the name `<workload>-<index name>`, where `<workload>` is the name of the folder the workload is converted from (the converter knows a workload by its folder name everywhere), so convert `noaa` from a folder called `noaa` to get the names the shipped tree carries; so that one workload run after the other on a node does not meet the config set Solr cached under the shared name. A config set variant of such a collection (`<workload>-<index name>_sorted`, `_fast`) follows a renamed collection, and a procedure that passes none keeps the name of the workload. Known limit: the config set of the plain collection does not follow `collection_name`, so two collections of one such workload at the same time share one config set, and deleting one with `delete-configset` removes the config set the other uses. None of the 19 shipped workloads has a variant of a shared index name.

## Requires manual review

These constructs are flagged in `CONVERTED.md` but not automatically converted:

| Construct | Reason |
|-----------|--------|
| Complex nested aggregations (3+ levels) | Auto-translation may be incomplete; verify output |
| Custom analyzers in mapping | Configset `schema.xml` must be created manually |
| `multi_match` queries | Not translated: an operation with one is left out of the workload and listed in `CONVERTED.md` |
| `date_histogram` without a date range on its field in the query | `start` and `end` are the workload parameters `date_range_start` and `date_range_end`; set them to the data's range, or the request carries the visible placeholders `REPLACE_WITH_START` and `REPLACE_WITH_END` and fails |
| A task that repeats `GET /_stats` or `POST /<index>/_refresh` on a schedule | Written as `CLUSTERSTATUS` of the collection (one client, every 10 s) and a commit (every 30 s). This is lighter or different work than the original: the state has no index statistics, and a commit flushes to disk where a refresh only reopens the reader. `CONVERTED.md` says so for each task |

## Skipped (with TODO comment)

These constructs are not translated as they are:

| Construct | Action |
|-----------|--------|
| `knn` queries that carry a vector in the body | Not translated: an operation with one is left out and listed in `CONVERTED.md`. A `neural` query, which carries text, is translated to Solr's `knn_text_to_vector` parser |

## Left out, with the reason in CONVERTED.md

A search body with a query type or an aggregation that has no Solr translation is not converted into a match-all query or without the aggregation, which would measure something else. The operation is left out, together with the schedule tasks that ran it, and `CONVERTED.md` lists it with the reason.

| Construct | Why it is left out |
|-----------|--------------------|
| Snapshot repository operations, `wait-for-snapshot-create` and the `searchable-snapshot` procedure | A backup repository is declared in the node's configuration, not by a request, and searchable snapshots have no Solr counterpart. `create-snapshot` and `restore-snapshot` of a collection are converted (see above) |
| `put-settings` and `put-cluster-settings`, other than `search.default_search_timeout` alone | They set cluster-wide settings that have no Solr counterpart a workload can set by request |
| `close-index` and `open-index` | A Solr collection has no closed state, so the operation, which OpenSearch uses to let a settings change take effect, has no counterpart |
| The ML Commons operations (`register-ml-model`, `deploy-ml-model`, `delete-ml-model` and the connector operations) | An OpenSearch model runs inside the cluster; a Solr model is a reference to an external embedding service, uploaded to the collection's model store |
| gRPC operations (`proto-bulk`, `proto-search`) | They use OpenSearch's gRPC transport; Solr has no gRPC front end for requests and solr-orbit has no runner for these operation types |
| `auto_date_histogram` | The interval comes from the matched data while the aggregation runs; a range facet is given the interval in the request |
| The `polling-ingest-index-only` procedure of geonames | It measures OpenSearch pulling documents from a Kafka topic into an index; Solr has no such ingestion, its Kafka consumer is the CrossDC manager, a separate process that replays mirrored Solr requests |
| The `percolate` query (the percolator workload) | It matches one document against a set of stored queries. Solr's core has no counterpart; a request-time form is proposed in SOLR-4587 and apache/solr#2382 (a draft). The operations are named for that mechanism, so they are left out, not answered by a different one |
| Data streams with an ISM rollover policy (`create-data-stream`, `delete-data-stream`, the benchmark_logs workload) | A data stream rolls its write index over by size or document count under a lifecycle policy. Solr's time-routed aliases create a collection per slice of the document's own timestamp and have no size or count trigger (Reference Guide, Aliases). The searches of the workload are those of big5 |

The `use_snapshot` branch of a shared setup is dropped, so the corpus is always indexed.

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
