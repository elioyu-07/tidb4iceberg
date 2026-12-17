# TiDB SQL Parser

TiLake uses the TiDB Parser to parse MySQL-compatible SQL and the Iceberg Catalog and snapshot clauses. The SQL grammar is in [parser.y](parser.y) and the hint grammar is in [hintparser.y](hintparser.y). The [parser quickstart](docs/quickstart.md) describes the Go API.

From the repository root, regenerate and test parser changes with the Go version in [go.mod](../../go.mod).

```sh
make parser
make parser_unit_test
```

See the [contribution guide](../../CONTRIBUTING.md) for validation of shared SQL behavior.

The parser is distributed under the [Apache 2.0 license](LICENSE). Thanks to [cznic](https://github.com/cznic) for the open-source tools used by the parser.
