---
title: operations
parent: Workload Reference
grand_parent: Reference
nav_order: 100
---

# operations

Operations define the actions performed during a test procedure. They are referenced from test procedure schedules.

## Syntax

Operations can be defined inline in a schedule or in a top-level `"operations"` section:

```json
{
  "operations": [
    {
      "name": "my-search",
      "operation-type": "search",
      "body": {
        "query": "*:*",
        "limit": 10
      }
    }
  ]
}
```

## How long a request may take

`request-timeout` (seconds) is how long a request of an operation waits for the answer. Without it a request waits for the client's
timeout (`--client-options=timeout:<seconds>`, 60 by default). It applies to every operation that sends a request: `search`,
`paginated-search` (for each page), `sampled-search`, `bulk-index`, `commit`, `optimize`, `wait-for-merges` (for each poll),
`collection-metrics`, `node-metrics`, `raw-request` and `streaming-expression`. It is also the time after which the task counts the
request as timed out, so an operation that is given more than the client's has to name it. `backup-collection` and
`restore-collection` take `timeout` instead and are not cut off by the client's.

Each client of a worker has a thread and a connection kept open for its requests (at least 256 of each), and a request is timed in the
thread that makes it, from its start to the answer, so work the worker does for other clients is not part of it.

## Built-in operation types

### bulk-index

```json
{
  "operation-type": "bulk-index",
  "bulk-size": 500,
  "collection": "my_collection"
}
```

| Parameter | Default | Description |
|-----------|---------|-------------|
| `bulk-size` | required | Number of documents per batch |
| `collection` | (first collection in workload) | Target collection |
| `corpora` | (all corpora) | Corpus name to index from |
| `commit` | `false` | If `true`, issue a hard commit to Solr after each batch |
| `update-handler` | `update` | The Solr update handler the batches are posted to. `update/json/docs` flattens a document that holds objects into one document (`aws.cloudwatch.log_stream`); the collection's update chain must rename the dots to the underscores of its schema, as the converter writes it |

Fields that the corpus writes in another form than Solr reads are named on the operation:

| Parameter | Description |
|-----------|-------------|
| `zoneless-date-fields` | Date fields whose values have no time zone; they are read as UTC |
| `epoch-date-fields` | `{field: "epoch_second" or "epoch_millis"}`: numbers sent as ISO 8601 instants |
| `geo-point-fields` | Point fields given as an array or object, sent as `"lat,lon"` |
| `coerce-integer-fields` | Integer fields whose fraction is dropped |
| `empty-string-fields` | String fields in which an empty string is stored; elsewhere it is left out |
| `child-chunk` | `{"source", "field", "input"}`: each document gets one child that holds the text of `source`, then updated by itself so that an embedding processor reads it |

### search

The `search` operation supports two styles.

**JSON body style** — passes a full Solr JSON Request API object:

```json
{
  "operation-type": "search",
  "body": {
    "query": "*:*",
    "limit": 10,
    "fields": "id,title"
  },
  "collection": "my_collection"
}
```

**Classic params style** — individual Solr query parameters as top-level fields:

```json
{
  "operation-type": "search",
  "q": "city:New York",
  "fl": "id,name",
  "rows": 10,
  "fq": "type:restaurant",
  "sort": "score desc",
  "request-params": {
    "defType": "edismax"
  },
  "collection": "my_collection"
}
```

| Parameter | Default | Description |
|-----------|---------|-------------|
| `body` | (none) | Full Solr JSON query body ([JSON Request API](https://solr.apache.org/guide/solr/latest/query-guide/json-request-api.html) format). Takes precedence over classic params if both are present. A body with `params.combiner` set is sent to `/solr/<collection>/combined`, any other to `/query` |
| `q` | `*:*` | Query string (classic params style) |
| `fl` | (none) | Field list to return |
| `rows` | (none) | Number of documents to return |
| `fq` | (none) | Filter query |
| `sort` | (none) | Sort order |
| `request-params` | `{}` | Additional Solr query parameters appended to the request |
| `collection` | (first collection in workload) | Target collection |

### commit

```json
{ "operation-type": "commit" }
```

Issues a hard commit to Solr.

| Parameter | Default | Description |
|-----------|---------|-------------|
| `collection` | (first collection in workload) | Target collection |
| `soft-commit` | `false` | If `true`, issues a soft commit instead of a hard commit |

### optimize

```json
{ "operation-type": "optimize", "max-segments": 1 }
```

Issues a force-merge (optimize). Without `max-segments` Solr's merge policy decides how far it merges.

| Parameter | Default | Description |
|-----------|---------|-------------|
| `collection` | (first collection in workload) | Target collection |
| `max-segments` | (not sent) | Target segment count |
| `request-timeout` | (the client's) | Seconds to wait for the answer, which comes when the merge is done |

### wait-for-merges

```json
{ "operation-type": "wait-for-merges" }
```

Polls `COLSTATUS` until no shard leader of any collection reports a running merge, or the timeout is reached.

| Parameter | Default | Description |
|-----------|---------|-------------|
| `retry-wait-period` | `2.0` | Seconds between polling attempts |
| `confirm-wait-period` | `1.0` | Seconds after a poll that shows no merge before it is checked again; the wait ends when the second poll shows no merge and the same segments |
| `max-wait-seconds` | `3600` | Maximum seconds to wait before giving up |

### collection-metrics

```json
{ "operation-type": "collection-metrics", "collection": "geonames" }
```

Requests the collection's metrics from the [Metrics API](https://solr.apache.org/guide/solr/latest/deployment-guide/metrics-reporting.html#metrics-api), `/solr/admin/metrics?collection=<name>`, and times the request. The API answers in Prometheus text, so the response is not parsed; an error status fails the task.

| Parameter | Default | Description |
|-----------|---------|-------------|
| `collection` | (every collection on the node) | Collection to filter on; without one, or with `_all`, every collection on the node the client is connected to, and the node's own metrics. The filter applies in SolrCloud mode only |

A named collection that Solr has no metrics for, such as one that does not exist, is answered with an empty body and fails the task.

A `condition` is refused: it compares a value in a JSON document, which the Metrics API does not return. To wait for merges to finish, use `wait-for-merges`.

### node-metrics

```json
{ "operation-type": "node-metrics" }
```

Requests every metric of the node the client is connected to, `/solr/admin/metrics`, and times the request. Other nodes of a cluster answer on their own address.

### sampled-search

```json
{ "operation-type": "sampled-search", "sample": { "query": "alternatenames:street", "size": 100 }, "body": { "limit": 0, "facet": { "...": "..." } } }
```

Computes statistics over a sample of the query's best documents, in two requests. The first asks for the `size` best-scoring documents of `sample.query` (with `sample.filter`, if any); the second runs `body` with its `query` and `filter` replaced by those documents, and with the foreground of a `relatedness()` facet replaced too.

| Parameter | Default | Description |
|-----------|---------|-------------|
| `collection` | (first collection in workload) | Target collection |
| `unique-key` | `id` | Field that names a document; the sample is read and filtered by it |
| `sample.query` | `*:*` | Query that picks the sample |
| `sample.filter` | none | Filters that narrow the sample |
| `sample.request` | none | A whole JSON request that picks the sample, in place of `sample.query` and `sample.filter`; a combined request is accepted. Its `limit` is `sample.size`, and when it carries a `combiner` each list is asked for `sample.size` documents (`shards.rows`), unless it sets that itself |
| `sample.size` | required | Number of documents in the sample, for the whole collection |
| `body` | required | The JSON request that computes the statistics over the sample |

Documents with equal scores come in index order, so which of them make the sample depends on how the index is laid out.

### paginated-search

```json
{
  "operation-type": "paginated-search",
  "q": "my query",
  "rows": 100,
  "sort": "id asc"
}
```

Executes a cursor-paginated Solr search using Solr's `cursorMark` deep pagination API. Fetches result pages until the last one, or until `pages` pages, and returns the total document count. Also registered as `scroll-search`.

| Parameter | Default | Description |
|-----------|---------|-------------|
| `collection` | (first collection in workload) | Target collection |
| `q` | `*:*` | Query string |
| `results-per-page`, `rows` | `100` | Page size (documents per request) |
| `pages` | (all) | Number of pages to fetch |
| `sort` | `id asc` | Sort order — must include a uniqueKey field for cursor pagination to work |
| `fl` | (none) | Field list to return |
| `fq` | (none) | Filter query |
| `request-params` | `{}` | Additional Solr query parameters |

### create-collection

```json
{
  "operation-type": "create-collection",
  "collection": "my_collection",
  "configset-path": "configsets/my_schema",
  "num-shards": 1,
  "replication-factor": 1
}
```

| Parameter | Default | Description |
|-----------|---------|-------------|
| `collection` | (required) | Collection name |
| `configset` | (collection name) | Configset name to use; defaults to the collection name |
| `configset-path` | (none) | Path to local configset directory (relative to workload dir) |
| `num-shards` | `1` | Number of shards |
| `replication-factor` | `1` | Number of NRT replicas per shard |
| `tlog-replicas` | `0` | Number of TLOG replicas per shard |
| `pull-replicas` | `0` | Number of pull replicas per shard |
| `delete-configset-on-error` | `true` | Delete uploaded configset if collection creation fails |
| `ignore-existing` | `false` | Use a collection of that name that is there already. Without it the run stops |

A `create-collection` task in a test procedure may name its own `configset` and `configset-path`; they replace the collection's, for that procedure only. A procedure that sorts the index uses this to upload a configset whose merge policy sorts it.

### delete-collection

```json
{
  "operation-type": "delete-collection",
  "collection": "my_collection"
}
```

| Parameter | Default | Description |
|-----------|---------|-------------|
| `collection` | (required) | Collection name to delete |
| `configset` | (collection name) | Configset name to delete alongside the collection |
| `delete-configset` | `true` | If `true`, also deletes the associated configset |
| `ignore-missing` | `true` | If `true`, silently succeeds if the collection does not exist |

### raw-request

```json
{
  "operation-type": "raw-request",
  "path": "/api/collections/my_collection/config",
  "method": "POST",
  "body": {
    "set-property": {
      "updateHandler.autoSoftCommit.maxTime": "5000"
    }
  }
}
```

Executes an arbitrary HTTP request against Solr. A `/stream` or `/sql` answer that carries an `EXCEPTION` tuple fails the task, although its HTTP status is 200.

| Parameter | Default | Description |
|-----------|---------|-------------|
| `path` | (required) | API path, e.g. `/api/collections/my_coll/config` |
| `method` | `GET` | HTTP method: `GET`, `POST`, `DELETE` |
| `body` | (none) | Request body (JSON object) |
| `headers` | `{}` | Additional HTTP headers |

### streaming-expression

```json
{ "operation-type": "streaming-expression", "collection": "my_collection", "expression": "update(target, search(source, q=\"*:*\", fl=\"id\", sort=\"id asc\", qt=\"/export\"))" }
```

Runs a [streaming expression](https://solr.apache.org/guide/solr/latest/query-guide/streaming-expressions.html) and waits for it to end. An `EXCEPTION` tuple fails the task.

| Parameter | Default | Description |
|-----------|---------|-------------|
| `collection` | (first collection in workload) | Collection the expression is sent to |
| `expression` | required | The streaming expression |
| `request-timeout` | (the client's) | Seconds to wait for the answer |

### sleep

```json
{ "operation-type": "sleep", "duration": 5 }
```

Pauses the schedule for the specified number of seconds. Useful between tasks that need a settling period (for example, after a commit before running queries).

| Parameter | Default | Description |
|-----------|---------|-------------|
| `duration` | (required) | Seconds to sleep |

### composite

```json
{
  "operation-type": "composite",
  "requests": [
    { "operation-type": "raw-request", "path": "/solr/admin/collections?action=CLUSTERSTATUS" },
    { "stream": [ { "operation-type": "sleep", "duration": 1 } ] }
  ]
}
```

Groups multiple operations into a single logical unit. Operations within the composite execute sequentially; the composite completes when all child operations finish. Useful for measuring end-to-end latency of a multi-step sequence.

| Parameter | Default | Description |
|-----------|---------|-------------|
| `requests` | (required) | Requests to execute in order; a `stream` entry holds requests that run beside the other streams |

### retry wrapper

Any operation can be wrapped with retry logic by adding retry parameters directly to the operation definition:

```json
{
  "operation-type": "bulk-index",
  "bulk-size": 500,
  "retries": 3,
  "retry-wait-period": 0.5,
  "retry-on-timeout": true,
  "retry-on-error": true
}
```

| Parameter | Default | Description |
|-----------|---------|-------------|
| `retries` | `0` | Number of times to retry on failure |
| `retry-until-success` | `false` | If `true`, retry indefinitely until the operation succeeds |
| `retry-wait-period` | `0.5` | Seconds to wait between retry attempts |
| `retry-on-timeout` | `true` | Retry when a timeout error occurs |
| `retry-on-error` | `false` | Retry when any other error occurs |

## Backups

### backup-collection, restore-collection

```json
{ "operation-type": "backup-collection", "collection": "my_collection", "backup-name": "my-backup", "location": "/var/solr/data" }
```

A [Collections API backup or restore](https://solr.apache.org/guide/solr/latest/deployment-guide/collection-management.html), asked for asynchronously and polled until it is complete, which is the time the task reports.

| Parameter | Default | Description |
|-----------|---------|-------------|
| `collection` | (first collection in workload) | Collection to back up or restore |
| `backup-name` | required | Name of the backup |
| `location` | required | A directory the node allows |
| `timeout` | `3600` | Seconds to wait for the request to complete; the task is not cut off at the client's timeout |

A backup or restore that ends as `failed` or `notfound` fails the task, and the error names the operation and how it ended.

A repository other than the node's default directory is declared in the node's configuration (`solr.xml`), not through a request.
