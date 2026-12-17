# TiLake development checklist

- Review the diff against the agreed scope and the [development rules](AGENTS.md).
- Cover Iceberg behavior changes with the affected Catalog, snapshot, permission, scan, or JOIN case.
- Run the affected native TiDB regressions for shared SQL, planner, privilege, and executor changes.
- Keep parser generation, Bazel metadata, configuration examples, and documentation in sync when their inputs change.
- Record the verified commit, test commands, results, and any remaining verification gaps in the pull request.
