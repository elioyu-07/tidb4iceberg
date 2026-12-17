---
name: Bug report
about: Report unexpected TiLake behavior
---

## Version and environment

Paste the output of `SELECT tidb_version();` and include the TiLake commit if available. For an Iceberg query, identify the Catalog type, Iceberg format version, object storage, and relevant snapshot ID.

## Reproduction

Provide the smallest SQL and table setup that reproduce the issue. Include the schema, partition spec or plan when it helps. Remove credentials, private endpoints and customer data.

## Expected and actual behavior

Describe the expected result, the actual result or error, and whether the same issue occurs with a native TiDB table.
