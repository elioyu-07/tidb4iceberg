# Dumpling

Dumpling exports SQL or CSV from a MySQL-compatible database. See the [TiDB Dumpling guide](https://docs.pingcap.com/tidb/stable/dumpling-overview) and the fixed upstream guides in [English](https://github.com/pingcap/tidb/blob/8b857efa20363d50a8fa2ea7dd9809a85a61b115/dumpling/docs/en/user-guide.md) and [Chinese](https://github.com/pingcap/tidb/blob/8b857efa20363d50a8fa2ea7dd9809a85a61b115/dumpling/docs/cn/user-guide.md).

## Build and test

Use the Go version in [go.mod](../go.mod). Run these commands from the repository root.

```sh
make build_dumpling
make dumpling_unit_test
```

The binary is `bin/dumpling`. The integration suite expects the MySQL client and a local test MySQL server. See [the integration workflow](../.github/workflows/integration-test-dumpling.yml) for its service configuration and binary setup.

```sh
sh dumpling/install.sh
make server build_lightning
make dumpling_integration_test
```

Dumpling is covered by the repository's [Apache 2.0 license](../LICENSE).
