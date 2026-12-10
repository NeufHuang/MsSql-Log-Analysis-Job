# MsSql-Log-Analysis-Job

**简体中文** | [English](README.md)

从 **SQL Server 事务日志**读取数据变更，以 CDC 风格事件写入下游。

基于 **Flink 1.20 + Java 11**，通过 `sys.fn_dblog()` 从 **SQL Server 2019/2022 Always On 可读副本**
增量拉取日志，解码 INSERT / UPDATE / DELETE，输出到 Console / Kafka / Doris。

> **适用场景**：源库不能启用原生 SQL Server CDC（不想改主库配置、不想装 capture/cleanup 作业），
> 作业也不能直连主库，只能连可读副本；下游是数仓/湖仓，需要源表持续收敛到最新状态。

> **定位**：这是**最新状态同步**，不是严格 CDC，也不是数据库复制。
> 只允许已提交事务产生事件；下游按主键 upsert 收敛；中间状态可能被合并，
> 不适用于审计留痕或需要精确前后态的场景。

## 特性

- **只读副本友好**：`fn_dblog` 查询带 LSN 下界 + `TOP N` + `MAXDOP 1`，不在主库产生任何写入。
- **事务完整性**：行事件按事务缓冲，仅在 COMMIT 时释放；整事务回滚与 savepoint 回滚全部抑制。
- **表间并行、表内保序**：source 固定单并行（日志是数据库级的），`keyBy` 分流到多个反查/写入 subtask。
- **UPDATE 懒抓取**：变更切片不足以还原变长列时，自动按主键反查当前行补齐。
- **LSN 断点续跑**：游标进 Flink state，重启从 checkpoint / savepoint 恢复，不回退、不漏发。
- **全量快照（可选）**：首轮上线可先拉平存量，再无缝衔接增量日志。
- **两种容错层次**：JDBC 调用级指数退避（吸收瞬时抖动）+ Flink 任务级重启策略。
- **多种 Sink**：Console / Kafka（Debezium JSON）/ Doris（Stream Load + 2PC）。
- **完整 Metrics**：source / enrich / sink 三层覆盖，便于 Prometheus / JMX 采集。

## 能力边界

**支持**：堆表与聚集索引表、ROW/PAGE 压缩表、含 SPARSE / COLUMN_SET 的表、有主键的表。

**类型**：`bit / tinyint / smallint / int / bigint / decimal / numeric / money / smallmoney /
float / real / date / time / datetime / smalldatetime / datetime2 / datetimeoffset /
uniqueidentifier / char / nchar / varchar / nvarchar / binary / varbinary（非 max）`

**不支持**（统一输出 `<skip:reason>` 占位符，不破坏相邻列、不让作业静默产错）：
LOB / `varchar(max)` 真实内容（日志中只有指针）、行溢出超长值、computed 列、
COLUMN_SET 的 XML 值、独立 `time` / `xml` / `sql_variant` 列、columnstore 索引。

**必须**：同步目标表有主键（无主键表启动即失败）。

## 快速开始

```bash
# 1. 构建
mvn -DskipTests package
# => target/mssql-log-analysis-job-1.0.0-SNAPSHOT.jar

# 2. 准备配置（完整模板见 src/main/resources/application.yaml）
#    source.jdbcUrl 必须带 applicationIntent=ReadOnly，确保落在可读副本

# 3. 运行
flink run -c com.neuf.mssqllogsync.MsSqlLogAnalysisJob \
    target/mssql-log-analysis-job-1.0.0-SNAPSHOT.jar \
    /etc/mssql-log-sync/application.yaml
```

最小配置：

```yaml
source:
  jdbcUrl: "jdbc:sqlserver://replica-host:1433;databaseName=MyDb;applicationIntent=ReadOnly;encrypt=true;trustServerCertificate=true"
  username: "log_reader"
  password: "<PASSWORD>"
  tables: [dbo.Orders]            # 支持 dbo.Order* / dbo.* 通配符

sink:
  type: console                   # console | kafka | doris

flink:
  checkpointStorageDir: "file:///var/lib/mssql-log-sync/checkpoints"
```

数据库侧需要为账号授予日志读取权限：

```sql
USE master;
CREATE LOGIN log_reader WITH PASSWORD = '<STRONG_PASSWORD>';
GRANT VIEW SERVER STATE TO log_reader;
GO
USE MyDb;
CREATE USER log_reader FOR LOGIN log_reader;
ALTER ROLE db_datareader ADD MEMBER log_reader;
GRANT VIEW DATABASE STATE TO log_reader;
GO
```

> 部分版本下 `sys.fn_dblog` 还需 `db_owner`。Always On 环境务必确认连接落在 **Readable Secondary**。

## 输出示例

```json
{
  "op": "INSERT",
  "schema": "dbo",
  "table": "Orders",
  "lsn": "00000026:00000420:0001",
  "tranId": "0000:000003a4",
  "ts": 1716800000000,
  "after": {"Id": 1001, "Code": "A-01", "Amount": 12.34, "CreatedAt": "2026-05-27T08:00:00"}
}
```

`op` 为 `c` / `u` / `d`。`full-image` 模式的 UPDATE 会带完整 `before` / `after`；
`changed-only` 模式的部分镜像中，已知主键列会自动并入，消费方可以直接拼出 upsert 键。

## 部署要点

1. **`flink.checkpointStorageDir` 必填**。留空则只在内存，JobManager 重启会从当前最大 LSN 起步并漏拉。
2. **并行度**：source 固定 1；`enrichParallelism` 在反查慢时调高；`sinkParallelism` 在写入成为瓶颈时调高。
3. **`source.singleInstance=true`**：启动时申请 SQL Server 应用锁，避免两个实例读同一份日志、互相破坏 LSN 游标。
4. **重启策略**：`fixed-delay` + 足够大的 `restartAttempts`，配合 source 内的退避形成两层容错。
5. **Kafka exactly-once**：`semantic=exactly-once` 时必须给全局唯一的 `transactionalIdPrefix`。
6. **Doris**：目标表必须是 **Unique Key 模型**；`enable2pc=true` + 唯一 `labelPrefix`。
7. **`java -jar` / `java -cp` 直跑必须带 `--add-opens`**（8 项，见使用手册）。`flink run` 方式不需要。

## 加表

在 `source.tables` 追加精确表名，或用 `schema.prefix*` / `schema.*` 通配符一次纳入一族表。

加表后**重启生效**，且**重启不丢同步位置**：checkpoint 只存 `lastLsn` 与事务缓冲、不含表集合；
重启时重新加载全部表元数据，新旧表都从 checkpoint 的 `lastLsn` 继续。
**新表从当前同步位置开始，历史数据不补**（latest-state 语义）。

存量拉平请用全量快照：

```yaml
source:
  snapshot:
    enabled: true
    batchSize: 10000      # 每批 SELECT TOP n
    pauseMs: 0            # 批间停顿，给备库节流
```

快照阶段按主键顺序扫表，扫描前先取锚点 LSN；扫完后从锚点重放日志，重叠部分靠下游 upsert 收敛。
中断可断点续扫，完成后重启不再重扫。

## 文档

| 路径 | 内容 |
|---|---|
| [`docs/guide.zh-CN.md`](docs/guide.zh-CN.md) | **使用手册**：完整配置说明、同步语义、运维监控、故障排查、部署检查清单 |
| [`docs/guide.md`](docs/guide.md) | 同一份使用手册的英文版 |
| [`src/main/resources/application.yaml`](src/main/resources/application.yaml) | 完整配置模板（含逐项注释） |
| [`conf/flink-conf-prometheus.yaml`](conf/flink-conf-prometheus.yaml) | Prometheus reporter 配置片段 |
| [`scripts/init-20-biz-tables.sql`](scripts/init-20-biz-tables.sql) | 验证用 20 张业务表 DDL |
| [`scripts/gen-biz-data.sql`](scripts/gen-biz-data.sql) | 随机数据生成脚本 |

## 开源协议

[Apache License 2.0](LICENSE)，与 Apache Flink 保持一致。

## 免责声明

本项目仅用于**学习和研究**目的，旨在探索 SQL Server 事务日志解析与 CDC 同步技术。

**作者不对本项目的正确性、完整性、可靠性做任何担保**。对于因使用本项目导致的任何直接或间接损失，
包括但不限于生产事故、数据丢失、业务中断，作者不承担任何法律责任。

**请勿在生产环境中使用**。如果你选择在生产环境中使用本项目，你需要自行承担所有风险与责任。
