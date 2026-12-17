# Contribute to TiLake

TiLake builds on TiDB. Use this repository for Iceberg integration changes and refer to the [TiDB development guide](https://pingcap.github.io/tidb-dev-guide/) when working on shared TiDB code. See the [shared TiDB design references](docs/design/README.md) for planner, privilege, and storage internals.

## Reproduce and verify a change

1. Start from the `tilake` branch and use the toolchain versions in [go.mod](go.mod) and [.bazelversion](.bazelversion).
2. Write down the affected SQL and expected behavior. For an Iceberg issue, include the Catalog type, snapshot, schema or partition spec, and actual result where relevant.
3. Follow the [development rules](AGENTS.md) for the affected code. Use the [Iceberg regression guide](tests/iceberg/README.md) for SQL and Spark comparisons. Changes to shared SQL paths also need the affected native TiDB regression checks.
4. In the pull request, report which commands ran, their results, and any compatibility or test limitations. See the [Iceberg workflow](.github/workflows/iceberg-regression.yml) for the checks run by this repository.

The [BR and Lightning build workflow](.github/workflows/integration-test-compile-br.yml) and [Dumpling integration workflow](.github/workflows/integration-test-dumpling.yml) can run on demand. Use `make br_unit_test`, `make dumpling_unit_test`, and `make integrationtest` for the corresponding local regressions.

The optional [pre-commit configuration](.pre-commit-config.yaml) runs the repository precheck and Go module checks.

Use the [issue tracker](https://github.com/elioyu-07/tidb4iceberg/issues) for bugs and proposals. See the [security policy](SECURITY.md) for vulnerability reports and the [code of conduct](CODE_OF_CONDUCT.md) for community expectations.
