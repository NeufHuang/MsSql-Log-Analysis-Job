# MsSql-Log-Analysis-Job (v2)

基于 **Flink 1.18 + Java 11**，从 **SQL Server 2019/2022 Always On 只读副本**通过 `sys.fn_dblog()` 增量拉取事务日志，解码出 INSERT/UPDATE/DELETE 变更事件。v2 阶段将事件以 JSON 形式打印到控制台，用于验证解析正确性。

> 适用场景：源端无法启用 SQL Server CDC（如不愿改主库配置、不愿装 Capture/Cleanup 作业），又能容忍轻微延迟的准实时同步。

## 项目结构

```
mssql-log-analysis-job/
├── pom.xml
└── src/main/
    ├── java/com/neuf/mssqllogsync/
    │   ├── MsSqlLogAnalysisJob.java
    │   ├── config/{SyncConfig,ConfigLoader}.java
    │   ├── meta/{ColumnMeta,TableMeta,SchemaCache,MetaLoader}.java
    │   ├── source/{LsnCursor,FnDblogJdbcReader,FnDblogSource}.java
    │   ├── decode/{HexUtil,TypeCodec,RowDecoder,ModifyRowDecoder}.java
    │   ├── event/{OpType,ChangeEvent}.java
    │   └── sink/ConsolePrintSink.java
    └── resources/{application.yaml,log4j2.xml}
```

## 构建

```bash
mvn -DskipTests package
# => target/mssql-log-analysis-job-1.0.0-SNAPSHOT.jar (fat jar)
```

## 运行

### IDE 本地调试

直接运行 `MsSqlLogAnalysisJob`，会读取 `src/main/resources/application.yaml`。

### Flink Standalone 集群

```bash
flink run -c com.neuf.mssqllogsync.MsSqlLogAnalysisJob \
    target/mssql-log-analysis-job-1.0.0-SNAPSHOT.jar \
    /etc/mssql-log-analysis-job/application.yaml
```

输出会出现在 TaskManager 的 `.out` 日志，每行一条 JSON。

## 配置说明（`application.yaml`）

```yaml
source:
  # 必须使用只读副本（applicationIntent=ReadOnly），不要直连主库
  jdbcUrl: "jdbc:sqlserver://replica-host:1433;databaseName=MyDb;applicationIntent=ReadOnly;encrypt=true;trustServerCertificate=true"
  username: "log_reader"
  password: "..."
  pollIntervalMs: 2000            # 空批回退睡眠
  batchSize: 1000                 # 单次 fn_dblog TOP 上限
  startLsn: null                  # null = 从当前最大 LSN 起步；指定则形如 "00000026:00000420:0001"
  tables:
    - dbo.Orders
    - dbo.OrderItems

flink:
  checkpointIntervalMs: 10000
  parallelism: 1
```

## 数据库侧准备

### 创建只读账号

```sql
USE master;
CREATE LOGIN log_reader WITH PASSWORD = 'StrongPwd!23';
GRANT VIEW SERVER STATE TO log_reader;
GO
USE MyDb;
CREATE USER log_reader FOR LOGIN log_reader;
ALTER ROLE db_datareader ADD MEMBER log_reader;
GRANT VIEW DATABASE STATE TO log_reader;
GO
```

> `sys.fn_dblog` 在某些版本下还需 `db_owner` 才能执行；若 `GRANT VIEW DATABASE STATE / VIEW SERVER STATE` 不够，请按实际情况补权或临时改为 `sysadmin` 验证。

### Always On 副本

- 副本必须配置为 **可读 (Readable Secondary)**。
- 路由用 `applicationIntent=ReadOnly`，避免落到主库。
- 程序里固定 `MAXDOP 1`，减少备库 CPU。

## 输出事件 JSON 示例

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

```json
{
  "op": "UPDATE",
  "schema": "dbo",
  "table": "SyncOrders",
  "lsn": "00000028:000001f1:0002",
  "changedColumns": {
    "IsActive": { "before": true, "after": false }
  },
  "raw": {
    "operation": "LOP_MODIFY_ROW",
    "offsetInRow": 24,
    "oldHex": "C1",
    "newHex": "C0"
  }
}
```

对 SQL Server WAL 只记录“变化字节段”的场景（如 `decimal(10,4)` 只改中间 3 个字节），v2 会在 `raw` 中给出列属性提示：

```json
{
  "op": "UPDATE",
  "raw": {
    "operation": "LOP_MODIFY_ROW",
    "offsetInRow": 9,
    "oldHex": "08E201",
    "newHex": "EC7908",
    "partialColumn": "Amount",
    "partialOffsetInColumn": 1,
    "partialLength": 3
  }
}
```

## v2 范围与已知限制

- **支持的表**：堆 / 聚集索引，**未启用行或页压缩**，无 LOB / sparse / computed / column set / columnstore。
- **支持的类型**：`bit / tinyint / smallint / int / bigint / decimal / numeric / money / smallmoney / float / real / smalldatetime / datetime / date / time / datetime2 / datetimeoffset / uniqueidentifier / char / nchar / varchar / nvarchar / binary / varbinary（非 max）`。
- **bit 列限制**：未实现 bit 打包，一张表存在多个 `bit` 列会导致后续列偏移错误；多个 bit 列的表请重写为单 bit + tinyint，或等 v3。
- **char/varchar 字符集**：用 ISO-8859-1 作为非 Unicode 字符串的兜底；对非 Latin1 数据请改 `nchar/nvarchar`。
- **UPDATE 解码能力**：
    - ✅ `LOP_MODIFY_ROW` + 修改片段完整覆盖单个定长列 → `changedColumns` 输出真实 before/after（适用于 `bit / tinyint / smallint / int / bigint / smalldatetime / date` 等“小列”，以及被整列重写的 `decimal/datetime/datetime2` 等）。
    - ✅ `LOP_MODIFY_ROW` + 部分字节修改 → `raw.partialColumn` 提示被改列名及偏移长度（未能还原整列值，需 v3 行快照缓存。常见于 `UPDATE 某列 SET decimal/datetime` 单列场景）。
    - ⚠️ `LOP_MODIFY_COLUMNS`（多列 / 含变长列的 UPDATE）→ 仍透传原始 hex，不解码。该日志记录格式为压缩的“列 ID + 长度描述”，无公开文档，留给 v3 深入。
- **不处理 DDL**：表结构变更后必须重启作业重新加载 `SchemaCache`。
- **复杂列偏移**：行包含 row-overflow / sparse / 复杂列时，对应变长列高位 bit 会被置位，通过掩码忽略并按字面长度切片，可能出现 `<decode-error>` 标记，不会让作业失败。

## Flink Metrics

在 `mssql.fnDblog` 下暴露以下指标，可通过 Flink Web UI / Prometheus reporter / JMX 采集：

| 名称 | 类型 | 说明 |
|---|---|---|
| `insertRows` | Counter | 解码成功的 INSERT 行数 |
| `deleteRows` | Counter | 解码成功的 DELETE 行数 |
| `updateRowsDecoded` | Counter | LOP_MODIFY_ROW 中列级完整解码成功计数 |
| `updateRowsRaw` | Counter | LOP_MODIFY_ROW 裁决为 partial/raw 计数 |
| `modifyColumnsRaw` | Counter | LOP_MODIFY_COLUMNS（透传）计数 |
| `undecodable` | Counter | 未能转换为 ChangeEvent 的原日志行数 |
| `lastLsn` | Gauge\<String\> | 最近推进的 LSN 游标 |
| `lastFetchLatencyMs` | Gauge\<Long\> | 最近一次 fn_dblog 查询耗时 (ms) |
| `lastBatchSize` | Gauge\<Integer\> | 最近一次一批拉取的行数 |

## v3 规划

- UPDATE 整行还原（行快照缓存 → 应用 partial patch）。
- `LOP_MODIFY_COLUMNS` 压缩格式全字节解码。
- 行/页压缩（CD record）解码。
- LOB / `*(max)` / sparse / computed 列。
- DDL 检测与 schema 缓存热更新。
- 多并发：按 `AllocUnitId` 范围或 hash 分片。
- Sink 选项：Kafka (Debezium JSON)、JDBC Upsert、Doris Stream Load。
- bit 打包正确处理。
- 字符集按 `sys.columns.collation_name` 自动选择。

## 设计要点（不影响源库业务）

1. **只连只读副本**：写入完全不经过此程序，业务读写主库不受影响。
2. **增量拉取**：每次 `fn_dblog` 都带 `[Current LSN] > @last` + `TOP N` + `MAXDOP 1`，避免备库 CPU 飙升。
3. **AllocUnitId 白名单**：在 SQL 层就过滤掉非目标表的日志记录，扫描后过滤极少。
4. **元数据冷缓存**：启动期一次性加载，运行期不再查 `sys.*`。
5. **重 CPU 工作下移到 Flink**：hex → 列值解码在 TaskManager JVM 内完成，备库只做轻量级关系扫描。

## 参考

- [ap0405140/MSSQLLogAnalyzer](https://github.com/ap0405140/MSSQLLogAnalyzer)：T-SQL 端完整解码 fn_dblog 的实现，借鉴了 Operation/Context 分类和 AllocUnitId → object 映射方法。
- [rainmakerho/RecoverDeletedDataSQL](https://github.com/rainmakerho/RecoverDeletedDataSQL)：删除数据恢复，借鉴 RowLog Contents 0/1 含义。
- [shamvil89/DBA_LogReader](https://github.com/shamvil89/DBA_LogReader)：日志监控/报告思路，启发轮询节流策略。
