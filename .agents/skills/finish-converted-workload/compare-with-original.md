# Comparing with the original engine

The test for a port is that both engines give the same answer on the same input. Run it when the original engine is available; say in the PR when it was not.

## What to compare

- **Search operations:** the ids of the first page, in order, and the count. For a sort with ties, compare the sort keys, since equal keys may come in another order.
- **Paging:** two or three consecutive pages, by id.
- **Facets and aggregations:** the buckets and their counts. A scoring or sampling feature (`relatedness()` against a significance score) will not agree to the digit; compare the counts of the terms both lists contain, and say what differs.
- **Scores computed by an expression:** the score of each document over a sample, as a relative difference.

## How

1. Load the same documents into both engines and check the document count.
2. Send the operation's body unchanged to the original and the converted body to Solr.
3. Compare as above, on the same sample for every operation. For a parameter source, seed `random` with the same value, call the original source and the ported one, send each body to its own engine, and sort both on one unique key (`geonames` has `geonameid`): equal scores come back in another order on each engine, and a sort on a unique key makes the first N ids comparable. Compare the match count and the first N ids.
4. Do one comparison that must fail: the converted operation with its key part removed (the mark, the filter) should not agree. A check that cannot fail shows nothing.

## What to write in the PR

Which operations were compared, on how many documents and requests, the versions of both engines, and what differs and why. Leave out what was not compared.
