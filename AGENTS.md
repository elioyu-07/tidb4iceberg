# TiLake Agent 开发宪法

本文件适用于 `elioyu-07/tidb4iceberg` 仓库，可作为仓库根目录的 `AGENTS.md`。默认分支为 `tilake`，Go 模块路径沿用 `github.com/pingcap/tidb`。Agent 在开发、修复和评审中以实际任务授权、当前仓库状态和适用目录说明为准。

## 一、保持 TiDB 原生行为

- **把原生路径当作兼容基线。** 修改共享规划、授权、执行或统计代码时，比较未配置外部 Catalog 与已配置但只查原生表的两组结果。原生查询沿本地表解析、权限和执行路径运行，该查询触发的远端 Catalog 与对象存储请求数应为零。
- **边界内的改动按归属落代码。** TiDB 负责 SQL 结果、类型与比较语义、权限、事务限制、准备语句缓存、JOIN 顺序和最终执行。外部扫描负责读取已绑定的数据版本。新增外表能力只随匹配的外表绑定进入执行。
- **以真实兼容行为为准。** 有意更改 SQL、权限、错误、持久化元数据、配置默认值或 `EXPLAIN` 的对外含义时，明确受影响的调用方式，并验证历史数据和既有配置。重构和算法优化分别给出可复核的对照。

## 二、代码边界与依赖方向

| 位置 | 职责和评审条件 |
| --- | --- |
| `pkg/parser`、`pkg/ddl`、`pkg/meta`、`pkg/infoschema` | 管理 Catalog 语法、SQL DDL、集群元数据和名称空间。以 TiDB 的现有 DDL 与元数据机制发布变更。 |
| `pkg/planner/core/resolve`、`pkg/planner/core/preprocess.go`、`pkg/planner/core/plan_cache.go` | 管理关系绑定、权限交接和语句读视图。外部关系的交接使用有类型的读句柄与通用生命周期策略。 |
| `pkg/types`、`pkg/privilege`、`pkg/planner/core` 的共享规划逻辑 | 使用通用字段来源与权限目标。外表专用身份留在关系绑定和授权边界。共享列、投影、聚合及计划缓存使用通用语义。 |
| `pkg/icebergcatalog` 与 `pkg/executor/iceberg_scan.go` | 集中维护 REST Catalog、快照、Manifest、分区演进、删除文件、Parquet、对象版本以及 Arrow 到 Chunk 的转换。 |
| `pkg/executor/join` 和 `pkg/planner/core` 的成本与重排逻辑 | 优先复用现有完整构建键回调。扫描能力提供行数、字节、文件请求和等待成本等证据，TiDB 在自身成本单位下比较合法计划。 |

依赖从宿主和适配器指向通用外表能力。具体 SDK 类型只在适配器及扫描转换处使用。外表接入优先复用**关系绑定、扫描规划、批读取**三个接点，运行时裁剪作为可选能力。逐步治理已有专用分支，每个提交写清消除了哪项具体依赖。测试复现里的表名、行数和分区布局只是样本，适用条件以查询语义、可靠统计和可观测成本为依据。

## 三、外表行为契约

- **名称与授权。** 保持 `catalog.database.table` 的解析语义。TiDB 按当前角色和外表稳定身份执行授权。外表替换后重新核对授权身份，原生表继续执行自身的表级和列级权限。测试同名原生表与外表、别名、授权、撤权和已准备语句。
- **读视图与缓存。** 对相同表和版本选择，在一条语句中固定同一个快照。准备语句每次执行按当前语义重新绑定。保留显式历史版本、只读与事务限制，数据及删除文件始终对应所绑定的快照。
- **下推与回退。** 只用经证实安全的条件作裁剪，最终谓词由 TiDB 求值。边界测试覆盖 NULL、类型精度、时区、排序规则和分区演进中与改动相关的部分。缺统计、估算预算用尽或构建键不完整时安全回退。对象版本不一致、授权失败或读错误应按对应语义返回。
- **读资源一致性。** 对象读取与绑定的身份一致。缓存命中、跨分片及读取消都遵循相同的版本检查和资源释放契约。

## 四、实现后的验证

以 `go.mod` 和 `.bazelversion` 为工具链依据。从仓库根目录按改动影响选用以下验证，实际 CI 参数以目标分支的 [Iceberg 工作流](https://github.com/elioyu-07/tidb4iceberg/blob/tilake/.github/workflows/iceberg-regression.yml) 为准。

```sh
build_dir=$(mktemp -d)
go build -o "$build_dir/tidb-server" ./cmd/tidb-server

go test -tags=intest -count=1 -run '^(TestIceberg|TestCatalogReadOnlyOrigin)' \
  ./pkg/config ./pkg/icebergcatalog ./pkg/executor/join ./pkg/executor/test/showtest

go test -tags=intest -count=1 \
  -run '^(TestAppendNonNullBatches|TestIcebergAppendBatch|TestIcebergBatchEarlyClose)$' \
  ./pkg/util/chunk ./pkg/executor
```

- **原生路径。** 改动共享规划、权限、缓存、表达式或执行代码时，选取对应的 TiDB 测试，并对照两组原生查询。比较行结果、错误和权限行为，核对稳定用例的算子形状及外部请求计数。
- **外表与混合查询。** 依 `tests/iceberg/README.md` 和工作流生成 Spark 对照数据，并设置 `TILAKE_ICEBERG_FIXTURE_DIR`。确认 `TestIcebergSparkParity` 实际执行。同时覆盖受影响的快照、权限、删除、读错误或回退。
- **计划或读取性能。** 按 `tests/iceberg/mixed_join/README.md` 使用相同 SQL、快照、统计和执行设置，对照读文件数、读取字节、请求数及延迟。对裁剪同时验证稀疏收益、密集回退和缺统计行为。
- **生成物和构建。** Parser 语法变更用 `make parser` 同步生成代码。Go 文件或依赖变化时核对对应 `BUILD.bazel`，根据影响检查 `bazel build //cmd/tidb-server:tidb-server` 或 `bazel test //pkg/icebergcatalog:icebergcatalog_test`。依赖 failpoint 的测试按仓库方式启用转换，结束后恢复工作区。

## 五、Agent 交付要求

1. 开工先确认基线 SHA、实际入口、调用方和完成条件。沿用仓库已有接口与回归设施，新增测试补实际复现的覆盖缺口。
2. 每次改动说明动到了哪些共享层，为什么需要这些接线，以及如何保住原生路径和结果。保持提交范围对应任务，保存可重复的验证证据。
3. 汇报实际运行的测试、基线和提交。如果行为、性能或兼容性仍有待确认，说明范围。遇到既有失败，用基线或隔离复跑说明关系。
4. 按任务授权完成提交、推送或合并。报告与 GitHub 上实际存在的分支、提交和 CI 运行对应。区分本地验证和已经执行的远端 CI。
5. **清理开发与测试产物。** 每项任务收尾时，先保存交付成果、最小复现、必要日志和验证结果，再按任务授权停止本任务已用完的测试服务，清理本任务产生且已无用途的临时工作树、构建产物、测试数据库、临时文件、缓存和测试存储资源。清理前核对归属和使用状态，保留用户数据、未交付改动及其他任务仍在使用的共享资源。失败或中断的运行也纳入清理。
