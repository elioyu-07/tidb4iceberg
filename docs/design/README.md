# Upstream TiDB design references

TiLake uses TiDB for native SQL, planning, privileges, and execution. The [TiLake development rules](../../AGENTS.md) describe how the Iceberg adapters fit those boundaries.

The [complete TiDB design library](https://github.com/pingcap/tidb/tree/8b857efa20363d50a8fa2ea7dd9809a85a61b115/docs/design) is available at the upstream revision used for this reference. These designs are frequent starting points for changes that touch shared TiDB behavior.

- [Join reorder and dynamic programming](https://github.com/pingcap/tidb/blob/8b857efa20363d50a8fa2ea7dd9809a85a61b115/docs/design/2018-10-20-join-reorder-dp-v1.md)
- [Hash Join v2](https://github.com/pingcap/tidb/blob/8b857efa20363d50a8fa2ea7dd9809a85a61b115/docs/design/2024-05-11-hash-join-v2.md)
- [Dynamic privileges](https://github.com/pingcap/tidb/blob/8b857efa20363d50a8fa2ea7dd9809a85a61b115/docs/design/2021-03-09-dynamic-privileges.md)
- [Plan cache for non-prepared statements](https://github.com/pingcap/tidb/blob/8b857efa20363d50a8fa2ea7dd9809a85a61b115/docs/design/2023-03-17-non-prepared-plan-cache.md)
- [Late materialization](https://github.com/pingcap/tidb/blob/8b857efa20363d50a8fa2ea7dd9809a85a61b115/docs/design/2022-12-06-support-late-materialization.md)
- [Put-and-verify transactions for external storage](https://github.com/pingcap/tidb/blob/8b857efa20363d50a8fa2ea7dd9809a85a61b115/docs/design/2024-10-11-put-and-verify-transactions-for-external-storages.md)
