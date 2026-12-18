# #t14840：S3 数据对象打开时的额外传输

基线 `81c1db599c`；候选产品源码 `ca93c41cad`。仅本机可控 S3 兼容服务，**未测试真实云/远端**。
结论、最终二进制 SHA256、负面证据及交付状态见 `RESULTS.md` 和附件 `source-audit.json`。

## 范围

- 仅已规划的 data/delete 文件使用 `GET Range: bytes=0-0` 探测身份；不按文件扩展名猜用途。
- Manifest、元数据估算仍用原来的流式 `blobfs.Open`，不全局篡改 GET，不引入 HEAD 权限。
- 从准确的 `Content-Range: bytes 0-0/总长` 取对象总长；校验身份、长度、状态及实际 1 字节响应。
- 空对象的 416 回到原无 Range GET，不能把任意 416 猜成空文件。403 不重试为 HEAD。
- 忽略 Range 的 200 响应保留普通流式读取；随机读仍按原契约拒绝缺失/错误 Content-Range。
- ReadAt 延用 ETag/VersionId、版本回收和严格范围检查。需要顺序 Read 时才创建完整的固定身份流；
  Seek 到末尾再回起点不触发全量读取，Read/Seek 不会把文件误截成 1 字节。
- 无新开关、依赖模块、SQL 支持、并发设置或共享规划器改动。候选未合入时不影响默认产品；不是新增了一个默认关闭的开关。

## 计量口径

`trace.py` 是无缓存、Connection: close 的本机 HTTP 前端，向 RustFS 转发同一请求。
在前端→TiDB 这一条连接上，以 Linux TCP_INFO 记录发送端 TCP payload，减去重传和精确 HTTP 头长。
**不把 Content-Length 当实际传输，也不把 send() 接受但取消后丢弃在发送队列的字节算成已发。**
完整响应先排空发送队列再采样；被取消的响应在发现断开时采样。完整数据范围逐请求断言发送量等于声明量。
两个计数均保留：`body_send_accepted` 和 `tcp_body_sent`，另有 `tcp_notsent`、声明长度、状态、Range、首字节时间。

它不是抓包或计费统计，不包含以太网/TLS/请求头；也**没有测量 RustFS→代理后端那一跳**。
代理的缓冲、关连接方式会影响多发多少，不能将该数值原样外推云 S3。
另跑相同二进制直连 RustFS 的计时，避免拿代理本身的变化冒充实际部署收益；直连组没有 HTTP 发送量计数，原始零值是未观测占位，不是零请求。

## 重跑

依赖：Linux TCP_INFO（`bytes_sent` offset200 / `bytes_retrans`208 / `notsent_bytes`144，已用本机 C 头核对）、
Go1.25.12、Java17、Python PyArrow26、Spark3.5.6 + 对应 Iceberg/JDBC JAR、boto3、pymysql；
PD/TiKV、RustFS 和原始 Spark fixture。使用私有存储目录，**整个过程串行，不与其他压测同时跑**。

```sh
# 在两个独立工作树用普通 go build 构建 old/new；源码和二进制哈希分别记录。
go build -o /absolute/bin/new ./cmd/tidb-server
python3 tests/iceberg/s3_open/make_small.py --out /absolute/run/physical-small
JAVA_HOME=/path/java17 SPARK_LOCAL_IP=127.0.0.1 python tests/iceberg/s3_open/register.py \
  --physical /absolute/run/physical-small --out /absolute/run/registered --jars /absolute/jars

# 原20M fixture与新64小文件fixture分别各执行以下两遍：计量代理、--direct直连。
python tests/iceberg/s3_open/run.py --fixtures /absolute/fixture \
  --out /absolute/artifacts/proxy-original20m-final-v2 --old /absolute/bin/old --new /absolute/bin/new \
  --pd /absolute/pd-server --tikv /absolute/tikv-server --rustfs /absolute/rustfs --pairs 7
# 第二遍用 direct-original20m-final-v2 输出目录并追加 --direct；小文件分别改成 proxy-small-final-v2 / direct-small-final-v2。
python tests/iceberg/s3_open/contracts.py --fixtures /absolute/original20m \
  --out /absolute/contract-run --old /absolute/bin/old --new /absolute/bin/new \
  --pd /absolute/pd-server --tikv /absolute/tikv-server --rustfs /absolute/rustfs
python tests/iceberg/s3_open/summarize.py --root /absolute/artifacts
```

8核、固定2 reader、adaptive=false、4GiB Go软限制。TiDB32–39、RustFS40–43、PD44–45、TiKV46–47，协调48–51；
每个 AB/BA 对使用同机、同服务、同快照，只交替重启 TiDB。每进程相同热身/EXPLAIN 后，
依序短读、LIMIT、只读整数列、宽全扫；不把不同传输方式和数据集混成同一组。
首轮另对文本 CRC；小文件由生成器与 Spark 独立复算。每条正式 SQL 对结果并匹配慢日志。
RSS 是2ms进程采样，不是解码或物理内存硬上限。首字节是代理收到请求至写响应头，不是云 RTT。

工具会清理正常完成的私有服务存储。失败目录先保存必要证据，确认无所属服务后再清理。
不得删除原始 fixture、其他任务服务或评审尚需的数据。

## 顺序重读评审修订

见 [revision-rewind/README.md](revision-rewind/README.md)：200-only 端点重读修复、
对象身份与取消反例、保留原记录的小文件 CSV 快照标记更正。
原 224 条计时仍对应 ca93c41cad，本修订未重跑计时。
