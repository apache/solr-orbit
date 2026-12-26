---
title: generate-data
parent: Command Reference
grand_parent: Reference
nav_order: 40
---

# generate-data

Generates synthetic benchmark data, for when real documents are not available or may not be shared, or when a corpus has to be larger than the data at hand. The fields come from a Solr schema, from index mappings in the format of OpenSearch, or from a custom Python module. The generated corpus is newline-delimited JSON that can be used in Apache Solr Orbit workloads.

## Syntax

```bash
solr-orbit generate-data --solr-schema FILE    --total-size N --collection-name NAME [OPTIONS]
solr-orbit generate-data --opensearch-mappings FILE --total-size N --collection-name NAME [OPTIONS]
solr-orbit generate-data --custom-module FILE  --total-size N --collection-name NAME [OPTIONS]
```

`--solr-schema`, `--opensearch-mappings` and `--custom-module` are mutually exclusive. `--total-size` is required.

## Options

| Option | Short | Required | Default | Description |
|--------|-------|----------|---------|-------------|
| `--solr-schema` | — | Yes (or one of the other inputs) | — | Path to a Solr schema in JSON: the response of `GET /solr/<collection>/schema`, or the file `create-workload` writes. See [The Solr schema](#the-solr-schema). |
| `--opensearch-mappings` | `-i` | Yes (or one of the other inputs) | — | Path to a JSON file with index mappings in the format of OpenSearch (`{"mappings": {"properties": ...}}`) to use as the schema for generated documents |
| `--custom-module` | `-m` | Yes (or one of the other inputs) | — | Path to a custom Python module that defines document generation logic. The module must contain a `generate_synthetic_document()` function |
| `--total-size` | `-s` | Yes | — | Target corpus size in GB |
| `--collection-name` | `-n` | Yes | — | Name for the generated corpus (used in the output file path) |
| `--output-path` | `-p` | No | `./generated_corpora` | Directory where the generated corpus files will be written |
| `--custom-config` | `-c` | No | — | Optional config file for overriding synthetic data generation settings or providing values used by a custom module |
| `--test-document` | `-t` | No | off | Generate a single document and print it to the console for validation, without writing a full corpus |

## The Solr schema

The generator reads the fields of the schema and writes one value per field, chosen by the class of the field type:

| Solr field type class | Generated value |
|-----------------------|-----------------|
| `StrField`, `UUIDField` | a keyword, a UUID for `UUIDField` |
| `TextField`, `SortableTextField` | sample text |
| `BoolField` | a boolean |
| `IntPointField`, `LongPointField`, `FloatPointField`, `DoublePointField` (and the `Trie*` classes) | a number of that type |
| `DatePointField`, `DateRangeField` | an instant such as `2012-05-17T00:00:00Z` |
| `LatLonPointSpatialField`, `SpatialRecursivePrefixTreeFieldType` | a point as `lat,lon` |
| `DenseVectorField` | a vector of the declared `vectorDimension` |

- The `uniqueKey` field gets a value no other document has: a UUID, or a random integer when the field is numeric. A numeric key is random, so it repeats once about 2^(bits/2) documents are generated (bits: 30 for `int`, 62 for `long`, 24 for `float`, 52 for `double`), and Solr replaces a document that repeats a key, so the collection then holds fewer documents than were generated; use a string key, or a `long`, for a large corpus. A `uniqueKey` whose type the generator cannot fill, and a required field of such a type, stop the command.
- A multi-valued field gets one to three values, except a field copied into a single-valued field by a `copyField`, which gets one.
- Fields that Solr fills itself (`_version_`, `_root_`, `_text_`) and the targets of `copyField` get no value. Dynamic fields are not generated.
- A field whose type is not in the table is left out, and a warning names it.
- An update processor in the `solrconfig.xml` of the configset can fill a field that the schema also declares, and Solr then refuses a document that carries it too. List such fields in `skip_fields` of `MappingGenerationValues` in the file given to `--custom-config`.

## Examples

Generate 10 GB of synthetic data for the schema of a collection:

```bash
curl -s http://localhost:8983/solr/my_collection/schema > schema.json
solr-orbit generate-data \
  --solr-schema schema.json \
  --collection-name my_collection \
  --total-size 10 \
  --output-path /data/corpora
```

Generate 10 GB of synthetic data from an existing schema:

```bash
solr-orbit generate-data \
  --opensearch-mappings /path/to/mappings.json \
  --collection-name my_collection \
  --total-size 10 \
  --output-path /data/corpora
```

Preview a single generated document using a custom module:

```bash
solr-orbit generate-data \
  --custom-module /path/to/my_generator.py \
  --collection-name my_collection \
  --total-size 1 \
  --test-document
```

## See also

- [Corpora](../workloads/corpora.html)
- [create-workload](create-workload.html)
