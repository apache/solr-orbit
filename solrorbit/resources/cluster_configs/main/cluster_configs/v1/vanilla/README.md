This directory holds the base configuration for Solr: where a release is downloaded from, how Solr is built from source and which JDK versions can run it.

The presets that build on it set the JVM through three variables. `install` with `start`, and `run`, hand them to `bin/solr`:

* `heap_size` becomes `SOLR_HEAP`
* `gc_tune` becomes `GC_TUNE`
* `solr_opts` becomes `SOLR_OPTS`

Set them for one run with `--cluster-config-params`, for example `--cluster-config-params="heap_size:6g"`.
