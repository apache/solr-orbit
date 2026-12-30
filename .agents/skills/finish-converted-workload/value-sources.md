# Porting a value source

With `--randomization-enabled`, a value source draws the values that are put into an operation's range or query. The converter copies the file and marks each registration; a run does not translate what a source returns.

## What Solr needs

- **Dates** are ISO 8601 instants in UTC: `2015-01-07T00:00:00Z`. Return that string, drop the other engine's `format` key, and drop every argument that only fed it (a format string, an `opensearch_query_format`).
- **A range** is returned as the same `{"gte": ..., "lte": ...}` dict. The randomizer writes the two bounds into the operation's own `field:[a TO b}` term in `query` or `filter`, and keeps the brackets the operation has ([randomizing queries](../../../docs/user-guide/optimizing-benchmarks/randomizing-queries.md)). Where the upper bracket is `}` (exclusive), equal bounds match nothing: draw `lte` greater than `gte`. A source that draws whole days must end at the next midnight; ending at the midnight it started from makes the range empty (one draw in six for nyc_taxis, measured).
- **The window** is the one the operation facets over: read it from the operation's query and facet `start` and `end` in `operations/*.json`. A source that draws outside it makes a randomized query that matches nothing or errors. When an operation facets over whole days, the upper bound is the next midnight, not the last instant of the day. A narrower window inside it is fine.

## What to remove

A registration marked "its operation is left out of this workload" goes, with any helper only it used. A runner that calls the other engine's client (a snapshot, for example) goes with the operations that used it.

## Check it

Run every procedure that contains an operation with a registered source (`grep` the operation name in `test_procedures/*.json`; a procedure other than the default may be the only one that runs it) with `--randomization-enabled --test-mode`, and read the error rate of those operations: it is 0. An operation whose source was not ported shows errors. A run does not report `numFound`; to see a randomized body, draw one value, write it into the operation's term by hand, and send it to Solr. On the `--test-mode` collection a correct window can match nothing (its documents cover a day or two), so a 0 there is not a bug; compare the drawn ranges with `gte` below `lte` instead.

A procedure's name is the `name` inside the file, not the file name: list them with `solr-orbit info --workload-path <dir>`. A registered source whose operation no procedure schedules (nyc_taxis has five such date sources) cannot be run: keep it, check its values, and say in the PR that no run exercises it.

A finished example: `nyc_taxis/workload.py` in `solr-orbit-workloads`.
