# Porting a parameter source

A parameter source builds the parameters of one operation each time the benchmark asks for them. The converter copies the file and marks the class; the body it returns is still in the other engine's query language, and no run translates it. Replace it with the Solr request.

## What the runner reads

`params()` returns a dict:

```python
{"collection": "geonames", "body": {...}}   # "cache" is passed through when the operation sets it
```

- `collection` is the Solr collection. Drop the other engine's `index` key (`"index": None` in the copy); it is not used.
- `body` is the Solr JSON Request API body ([Reference Guide](https://solr.apache.org/guide/solr/latest/query-guide/json-request-api.html)): `query`, `filter`, `limit`, `sort`, `facet`, `params`.
- Keep `partition()` and `infinite`; they are the parameter source API, not the query.

## What changes in the body

- **Field names** follow the converted schema: a multi-field such as `name.raw` is `name_raw`. Read the names from `configsets/<collection>/schema.xml`, not from the source `index.json`.
- **A `bool` query** is the JSON Query DSL `{"bool": {"must": [...], "must_not": [...]}}` ([Reference Guide](https://solr.apache.org/guide/solr/latest/query-guide/json-query-dsl.html)), or `query` plus `filter` when the clauses do not score. A clause can be a Lucene string: `"must": ["feature_class_raw:T"]`. An exact `match` or `term` on a keyword field (`feature_class.raw`) is `field:value` on its converted name.
- **A `terms` query with many values** is the `{!terms}` query parser ([Reference Guide](https://solr.apache.org/guide/solr/latest/query-guide/other-parsers.html#terms-query-parser)): `{!terms f=name_raw separator="|"}a|b|c`. The separator defaults to a comma, so a value that holds a comma is cut in two; choose a character that occurs in no value, and keep it in one constant used for both the prefix and the join. In geonames 152 of 45,587 names hold a comma.
- **Anything else** that has no direct form: look it up in the Reference Guide before inventing a request. If Solr does it in another way, leave the operation out and write the reason where `CONVERTED.md` lists the others.

## Check it

Print one `params()` result, send the body to `/solr/<collection>/query`, and read the status and `numFound`. The expected status is 200 and `numFound` is not 0, unless the operation is meant to match nothing. A 0 on the small `--test-mode` collection can be right (a filter on a rare class that the sample does not hold): send the same body to a collection with the full corpus, or to the original engine, before changing the filter. Then run the operation with `--test-mode` and read its error rate.

A finished example: `geonames/workload.py` in `solr-orbit-workloads`.
