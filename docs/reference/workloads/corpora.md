---
title: corpora
parent: Workload Reference
grand_parent: Reference
nav_order: 70
---

# corpora

The `"corpora"` array defines the datasets to index. Each corpus references one or more document files.

## Syntax

```json
{
  "corpora": [
    {
      "name": "<corpus-name>",
      "documents": [
        {
          "source-file": "<file>",
          "document-count": <n>,
          "compressed-bytes": <bytes>,
          "uncompressed-bytes": <bytes>,
          "target-collection": "<collection-name>"
        }
      ]
    }
  ]
}
```

## Fields

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `name` | string | Yes | Corpus name, referenced from `bulk-index` operations. |
| `documents` | array | Yes | List of document file descriptors. |
| `source-file` | string | Yes | Path (relative to workload dir) to the compressed NDJSON data file. See [Data file format](#data-file-format) for supported compression formats. |
| `document-count` | integer | Yes | Number of documents in the file (used for progress display and `--test-mode` limits). |
| `compressed-bytes` | integer | No | Compressed file size in bytes (for download progress display). |
| `uncompressed-bytes` | integer | No | Uncompressed file size in bytes. If set, Solr Orbit checks the extracted file against it and fails the run if the sizes differ. |
| `target-collection` | string | No | Target collection name. Defaults to the workload's primary collection. |

## Data file format

Documents must be in NDJSON (Newline-Delimited JSON) format. Each line is one JSON document. Each document should include an `id` field matching the unique key field in your Solr schema:

```json
{"id": "1", "title": "My document", "timestamp": "2024-01-01T00:00:00Z"}
{"id": "2", "title": "Another document", "timestamp": "2024-01-02T00:00:00Z"}
```

The file is normally compressed. Solr Orbit chooses how to decompress it from the file extension:

| Extension | Notes |
|-----------|-------|
| `.bz2` | Recommended. Used by the official workloads and written by `solr-orbit create-workload`. Decompressed with [`pbzip2`](../../user-guide/install-and-configure/installing.html) if it is installed, otherwise with Python's `bz2` module. |
| `.zst` | Zstandard. Decompressed with the bundled `zstandard` library. The official workloads switch to `.zst` files when you pass `--workload-params="use_zstd:true"`. |
| `.gz` | Decompressed with `pigz` if it is installed, otherwise with Python's `gzip` module. |
| `.zip`, `.tar`, `.tar.gz`, `.tgz`, `.tar.bz2` | Archives must contain exactly one file whose name is `source-file` minus the archive extension. |

The decompressed file is written next to the compressed one, with the compression extension removed (for example, `documents.json.bz2` becomes `documents.json`).

## Example

```json
{
  "corpora": [
    {
      "name": "nyc_taxis",
      "documents": [
        {
          "source-file": "files/data.json.bz2",
          "document-count": 165346692,
          "compressed-bytes": 4917851637,
          "uncompressed-bytes": 74818096036
        }
      ]
    }
  ]
}
```
