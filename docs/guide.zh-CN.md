# mssql-log-sync 使用手册

**简体中文** | [English](guide.md)

面向使用者的完整说明：这个工具做什么、怎么部署、怎么配置、怎么验证、出问题怎么查。

---

## 1. 这是什么

`mssql-log-sync` 是一个 Flink 作业：从 **SQL Server 事务日志**（`sys.fn_dblog()`）读取数据变更，
解码成 INSERT / UPDATE / DELETE 事件，写入下游（Console / Kafka / Doris）。

它解决的具体问题是：

- 源库**不能**启用 SQL Server 原生 CDC（不想改主库配置、不想装 capture/cleanup 作业）；
- 作业**不能**直连主库，只能连 **Always On 可读副本**；
- 下游是数仓 / 湖仓，需要源表数据持续收敛到最新状态，能接受轻微延迟。

```
SQL Server (Always On 可读副本)
        │  sys.fn_dblog()
        ▼
   FnDblogSource  ──►  EnrichOperator  ──►  Sink
   (LSN 游标 +           (按主键反查          (Console / Kafka /
    事务提交过滤)          补齐整行)            Doris Stream Load)
```

## 2. 同步语义（先读这一节）

**这是最新状态同步，不是严格 CDC，也不是数据库复制。**

| 维度 | 约定 |
|---|---|
| 事务完整性 | 只有**已提交**事务产生事件。回滚（整事务 / savepoint）全部抑制，未提交数据不会外泄。 |
| 收敛方式 | 下游按主键 upsert / merge，最终收敛到源表最新已提交行。**中间状态可能被合并**。 |
| UPDATE 取值 | 允许读取「当前行」而不是「事件发生那一刻的行」。因此不做审计留痕、不做严格前后态对比。 |
| 事件顺序 | 同一表同一主键内尽量保序；不同主键之间不保证。 |
| DELETE 载荷 | 至少包含主键。默认 `pk-only`，也可配置为整行。 |
| 无主键表 | 不允许用于 upsert/delete 同步，启动时即失败。 |
| 不支持的表形态 | 需显式配置或排除，不允许「悄悄产出错误行」。 |

> 如果你的场景需要严格事件时序、完整前后态、审计追溯——请使用 SQL Server 原生 CDC 或其他 CDC 产品。

## 3. 能力与限制

### 3.1 支持的表

- 堆表、聚集索引表
- 行压缩（ROW）、页压缩（PAGE）
- 含 SPARSE 列、COLUMN_SET 的表
- 有主键（同步目标必需）

### 3.2 支持的数据类型

```
bit / tinyint / smallint / int / bigint
decimal / numeric / money / smallmoney / float / real
date / time / datetime / smalldatetime / datetime2 / datetimeoffset
uniqueidentifier
char / nchar / varchar / nvarchar / binary / varbinary（非 max）
```

补充说明：

- **bit 列**：多个 bit 列共享字节打包，解码正确，多 bit 列的表可正常同步。
- **char / varchar**：按单字节编码处理，非 Latin1 数据请改用 `nchar / nvarchar`。
- **nchar / nvarchar**：按 UTF-16LE 解码，中文等非 ASCII 正确。
- **rowversion / timestamp**：物理占位正确（不破坏后续列），值输出 `<skip:unsupported_type:timestamp>` 占位符。需要版本号请在上游另建 int/bigint 列。

### 3.3 不支持 / 部分支持

| 项目 | 行为 |
|---|---|
| `varchar(max)` / `nvarchar(max)` / LOB 真实内容 | 日志中只有指针，输出 `<skip:max_or_lob>`。需要真实值时依赖 UPDATE 反查（读当前行）。 |
| 行溢出超长值 | 输出 `<skip:row-overflow>` 占位符 |
| computed 列 | 输出 `<skip:computed>` |
| COLUMN_SET 的 XML 值 | 物理日志中不存在，输出 `<skip:column_set>` |
| `time` / `xml` / `sql_variant` 独立列 | 不支持，输出占位符 |
| 无主键表 | 启动 fail-fast |
| columnstore 索引 | 不支持 |

> 所有不支持列统一输出 `<skip:reason>` 占位符，不会破坏相邻列的解码，也不会让作业静默产错。

## 4. 快速开始

### 4.1 数据库侧准备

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

注意：

- `sys.fn_dblog` 在部分版本下需要 `db_owner` 或 `sysadmin`；权限不足时先用高权限账号验证再回退。
- Always On 环境中，账号连接串必须带 `applicationIntent=ReadOnly`，确保落到**可读副本**而不是主库。

### 4.2 构建

```bash
mvn -DskipTests package
# => target/mssql-log-analysis-job-1.0.0-SNAPSHOT.jar
```

或直接构建镜像（基于 `flink:1.20.5`，jar 已内置在 `/opt/flink/usrlib/`）：

```bash
docker build -t mssql-log-sync:1.20.5 .
```

### 4.3 最小配置

```yaml
source:
  jdbcUrl: "jdbc:sqlserver://replica-host:1433;databaseName=MyDb;applicationIntent=ReadOnly;encrypt=true;trustServerCertificate=true"
  username: "log_reader"
  password: "<PASSWORD>"
  tables: [dbo.Orders]          # 也可用 dbo.Order* / dbo.* 通配符

sink:
  type: console                 # console | kafka | doris

flink:
  checkpointStorageDir: "file:///var/lib/mssql-log-sync/checkpoints"
```

完整模板见 [`src/main/resources/application.yaml`](../src/main/resources/application.yaml)；
本地敏感配置放 `application-local.yaml`（已 gitignore）。

### 4.4 启动

**Flink Standalone / K8s / YARN（生产推荐）**

```bash
flink run -c com.neuf.mssqllogsync.MsSqlLogAnalysisJob \
    target/mssql-log-analysis-job-1.0.0-SNAPSHOT.jar \
    /etc/mssql-log-sync/application.yaml
```

**Docker / 本地直跑**

`java -jar` 或 `java -cp` 直跑 MiniCluster 时**必须**带 `--add-opens`：Flink 1.20 的
chill/Kryo 序列化器在 Java 9+ 需要反射访问 `java.base` 内部包，缺参数会在事件跨
`keyBy` shuffle 时抛 `InaccessibleObjectException`。官方 `flink` 启动脚本自带这些参数，
所以 `flink run` 方式不需要。

```bash
docker run --rm --network host \
  -v /path/to/application.yaml:/etc/mssql-log-sync/application.yaml \
  mssql-log-sync:1.20.5 \
  bash -c 'java --add-opens java.base/java.util=ALL-UNNAMED \
    --add-opens java.base/java.lang=ALL-UNNAMED \
    --add-opens java.base/java.lang.invoke=ALL-UNNAMED \
    --add-opens java.base/java.lang.reflect=ALL-UNNAMED \
    --add-opens java.base/java.io=ALL-UNNAMED \
    --add-opens java.base/java.net=ALL-UNNAMED \
    --add-opens java.base/java.nio=ALL-UNNAMED \
    --add-opens java.base/sun.nio.ch=ALL-UNNAMED \
    -Dmssql.log.sync.parentFirst=true \
    -Dweb.port=8081 \
    -cp "/opt/flink/lib/*:/opt/flink/usrlib/mssql-log-analysis-job.jar" \
    com.neuf.mssqllogsync.MsSqlLogAnalysisJob /etc/mssql-log-sync/application.yaml'
```

启动后 Web UI 在 `http://localhost:8081`（作业图 / checkpoint / metrics）。

## 5. 配置说明

### 5.1 source

| 配置项 | 默认 | 说明 |
|---|---|---|
| `jdbcUrl` | — | 副本连接串，务必带 `applicationIntent=ReadOnly` |
| `username` / `password` | — | 日志读取账号 |
| `pollIntervalMs` | 2000 | 无新日志时的轮询间隔 |
| `batchSize` | 1000 | 单次 `fn_dblog` 拉取上限 |
| `startLsn` | null | null = 从当前最大 LSN 起步（只同步启动之后的变更） |
| `tables` | — | `schema.table` 精确名，或 `schema.prefix*` / `schema.*` 通配符 |
| `onTruncate` | `fail` | 检测到 `TRUNCATE TABLE` 提交时的行为：`fail` / `skip` |
| `singleInstance` | `true` | 启动时申请 SQL Server 应用锁，防止两个作业读同一份日志、互相破坏 LSN 游标 |

**加表**：在 `tables` 追加或放宽通配符后**重启生效**。重启不丢同步位置——checkpoint 只存
`lastLsn` 与事务缓冲，不含表集合；新表从当前同步位置开始，**历史数据不补**。

### 5.2 source.output —— UPDATE / DELETE 载荷

```yaml
source:
  output:
    delete:
      mode: pk-only            # pk-only | full-row
    update:
      mode: changed-only       # changed-only | full-image
      onFetchError: fail       # fail | skip
      autoEnrichVarColumns: true
```

SQL Server 对 UPDATE 只记录**发生变化的字节切片**，切片中不含变长列的偏移信息，
所以纯直接解码无法把变更归属到 `nvarchar` / `varchar` / `decimal` 这类变长列。三种策略：

| 模式 | 行为 | 代价 |
|---|---|---|
| `full-image` | 每条 UPDATE 都按主键反查当前行，输出完整 before/after | 每次 UPDATE 一次源库查询 |
| `changed-only` + `autoEnrichVarColumns: true`（默认） | 定长列直接解；**含变长列的表**自动升级为反查 | 仅变长列表触发查询 |
| `changed-only` + `autoEnrichVarColumns: false` | 纯直接解码，变长列记为 partial 或丢弃 | 零反查，可能缺列 |

推荐默认值。若切片的覆盖范围不足以重建某些定长列（例如 decimal 的部分字节落在切片外），
该 UPDATE 也会**强制**升级为反查，不会静默丢列。

`onFetchError` 控制反查失败（主键行已不存在、查询异常）时的行为：`fail` 走 Flink 重启策略，
`skip` 计数后丢弃该 UPDATE（后续 DELETE 事件会代表最终状态）。

### 5.3 全量快照（bootstrap）

日志只能同步「启动之后」的变更。首轮上线需要先把存量拉平：

```yaml
source:
  snapshot:
    enabled: true
    batchSize: 10000         # 每批 SELECT TOP n
    pauseMs: 0               # 批间停顿，用于给备库节流
```

执行流程：

1. 扫描开始前取当前最大 LSN 作为锚点，与扫描游标一起原子写入 checkpoint；
2. 按**主键顺序**分片扫描每张表，每行以 `op=INSERT` + `source.snapshot="true"` 事件走同一 pipeline；
3. 全部扫描完成后，从锚点 LSN 开始重放快照期间发生的变更，重叠部分靠下游主键 upsert 幂等收敛；
4. 完成后写入 `done` 标记，再次重启直接进入日志阶段，**不重扫**。

注意事项：

- **所有配置表必须有主键**，否则启动 fail-fast。
- 快照是**对备库的全表顺序扫描**，大表是重操作，请错峰执行。
- 快照阶段在 source（并行度 1）内串行执行，吞吐受单线程查询与批间停顿限制。
- 已有增量作业首次开启快照会全量重放一遍（幂等，不产生错误数据），但消耗一轮全表扫描成本。
- 快照事件与普通 INSERT 使用同一 envelope，仅 `source.snapshot` 字段不同。

### 5.4 sink

**Kafka**

```yaml
sink:
  type: kafka
  kafka:
    bootstrapServers: "kafka:9092"
    routing:
      mode: per-table        # per-table → {topicPrefix}.{schema}.{table} | single
      topicPrefix: mssql
    delivery:
      semantic: at-least-once
      transactionalIdPrefix: mssql-log-sync
    key:
      strategy: pk           # pk | table | none
    producerProps: {}        # 额外 producer 参数，如 acks / compression.type
```

`semantic: exactly-once` 时必须给全局唯一的 `transactionalIdPrefix`。

**Doris**

```yaml
sink:
  type: doris
  doris:
    fenodes: "fe1:8030,fe2:8030"
    tableIdentifier: "ods.orders"   # 单表模式
    multiTable: false               # true = 按 {targetDatabase}.{event.table} 路由
    labelPrefix: mssql-log-sync
    enable2pc: true
    enableDelete: true
    schemaSync:
      enabled: false
      ignoreFailures: true
      alterExistingTypes: false
```

- 目标表**必须是 Unique Key 模型**，否则 upsert / delete 语义不成立。
- `multiTable: false` 且配置了多张源表时启动 fail-fast，防止串表写入。
- `schemaSync` 是 best-effort：目标端 DDL 失败（如缩窄类型）默认只记日志，不影响作业运行。

### 5.5 flink

| 配置项 | 默认 | 说明 |
|---|---|---|
| `checkpointIntervalMs` | 10000 | LSN 游标持久化频率 |
| `checkpointStorageDir` | 空 | **生产必填**。为空则只在内存，JobManager 重启会从当前最大 LSN 起步并漏拉 |
| `savepointDir` | 空 | savepoint 目录 |
| `parallelism` | 1 | 不影响 source（固定 1） |
| `enrichParallelism` | 1 | 反查成为瓶颈时调高 |
| `sinkParallelism` | 1 | 写入成为瓶颈时调高 |
| `keyBy` | `table` | `table` = 表级保序；`pk` = 按主键分片，大表单表可跨 subtask 并行 |
| `restartStrategy` | `fixed-delay` | `none` / `fixed-delay` / `exponential-delay` |
| `restartAttempts` | 2147483647 | 配合固定延迟即「一直重启」 |
| `restartDelayMs` | 5000 | 重启间隔 |

**并行度结构**：source 固定 1（`fn_dblog` 是数据库级日志，无法并行）→ `keyBy` 分流 →
EnrichOperator `p=M` → Sink `p=N`。表内保序，表间并行。

**两层容错**：JDBC 调用级 `BackoffPolicy`（指数退避 + jitter，吸收瞬时抖动）→ Flink 任务级重启策略。

```yaml
source:
  retry:
    maxAttempts: 5
    initialDelayMs: 1000
    maxDelayMs: 30000
    backoffMultiplier: 2.0
    jitterRatio: 0.2
```

**事务缓冲护栏**：提交过滤需要把行事件缓冲到 COMMIT。超限时作业 fail-fast，
避免把未提交数据发出去。

```yaml
source:
  transactionBuffer:
    maxActiveTransactions: 1000
    maxEventsPerTransaction: 10000
```

超大事务（单事务几万行、或长事务）请调大上限，否则会触发保护性失败。

## 6. 输出格式

### 6.1 Debezium JSON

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

`op` 取值：`c`（INSERT/快照）、`u`（UPDATE）、`d`（DELETE）。

`full-image` 模式的 UPDATE：

```json
{
  "op": "UPDATE",
  "schema": "dbo", "table": "Orders",
  "lsn": "00000028:000001f1:0002",
  "before": {"Id": 1001, "Amount": 12.34, "Status": "NEW"},
  "after":  {"Id": 1001, "Amount": 12.34, "Status": "PAID"}
}
```

`changed-only` 模式下未反查的 UPDATE，`before`/`after` 是按列变更合成的部分镜像，
**已知主键列会自动并入**（PK 本身在变更切片内时以新值为准），消费方可以直接用
信封拼出 upsert 键。

### 6.2 消费端约定

- 按 `(table, primaryKey)` upsert；DELETE 按主键删除。
- 事件幂等可重放：连接器为 at-least-once，重复事件按 PK upsert 收敛即可。
- 需要去重时用 `lsn` + 事件内序号作为幂等键。

## 7. 运维

### 7.1 监控指标

通过 Flink Web UI / Prometheus reporter / JMX 采集。Prometheus 配置示例见
[`conf/flink-conf-prometheus.yaml`](../conf/flink-conf-prometheus.yaml)。

**`mssql.fnDblog.*`（Source）**

| 名称 | 类型 | 说明 |
|---|---|---|
| `insertRows` / `deleteRows` | Counter | INSERT / DELETE 解码成功行数 |
| `updateRowsDecoded` | Counter | UPDATE 列级完整解码计数 |
| `updateRowsRaw` | Counter | UPDATE partial/raw 计数 |
| `updateRowsPartialEmitted` | Counter | 待 enrich 的 partial 事件数 |
| `modifyColumnsRaw` | Counter | `LOP_MODIFY_COLUMNS` 透传计数 |
| `undecodable` | Counter | 无法转换为事件的日志行数 |
| `totalRowsDecoded` | Counter | 累计解码行数（可与源表 count 对账） |
| `committedTransactions` / `abortedTransactions` | Counter | 已提交 / 已丢弃事务数 |
| `transactionBufferOverflow` | Counter | 事务缓冲超限次数 |
| `connectionRetries` | Counter | 退避重试次数 |
| `lastLsn` | Gauge | 最近推进的 LSN 游标 |
| `lastFetchLatencyMs` / `lastBatchSize` | Gauge | 最近一次拉取耗时与批大小 |
| `endToEndLatencyMs` | Gauge | 提交 → sink 端到端延迟，`-1` 表示未知 |
| `sourceBatchFull` | Gauge | 1 = 仍有积压，0 = 已追平 |
| `activeTransactions` / `bufferedTransactionEvents` | Gauge | 活跃事务数 / 缓冲事件数 |
| `oldestActiveTransactionAgeMs` | Gauge | 最老未提交事务年龄，用于长事务告警 |

**`mssql.enrich.*`（EnrichOperator）**

| 名称 | 说明 |
|---|---|
| `enrichedRows` | 反查补齐成功数 |
| `enrichFail` | 反查失败数（PK 不存在 / 异常） |
| `passThrough` | 无需反查直通数 |
| `connectionRetries` | 反查退避重试次数 |

**`mssql.sink.kafka.*` / `mssql.sink.doris.*`**

| 名称 | 说明 |
|---|---|
| `serializedRows` | 序列化成功行数 |
| `serializeErrors` | 序列化失败次数 |

建议告警项：`endToEndLatencyMs`、`sourceBatchFull`、`activeTransactions`、`enrichFail`、
`oldestActiveTransactionAgeMs`。

### 7.2 对账

- **行数对账**：源表 `COUNT(*)` vs Web UI 的 `totalRowsDecoded`（注意后者是累计值，含历史变更）。
- **内容对账**：抽样比较源表主键行与下游最新事件。
- 快照与增量重叠期，事件可能重复，属 at-least-once 允许的幂等重放。

### 7.3 已知行为（非缺陷）

| 场景 | 行为 |
|---|---|
| **主键更新** | SQL Server 物理上产生 DELETE + INSERT 两条记录，本项目照实发出两条事件。下游按 PK upsert 是安全的。 |
| **MERGE** | 展开为底层 INSERT / UPDATE / DELETE，逐条发事件。 |
| **触发器副作用** | AFTER 触发器写入的衍生表记录作为正常事件发出（同事务提交）。 |
| **外键级联删除** | 子表级联删除作为独立的子表 DELETE 事件发出。 |
| **`TRUNCATE TABLE`** | 不产生逐行 DELETE 记录（extent 释放），下游会残留已删行。默认检测到即 fail-fast（`onTruncate=fail`），由运维对账下游后重清或重跑快照；`skip` 为显式接受不一致。 |
| **`sp_rename` 改表名** | 不触发元数据刷新，事件中的 `schema/table` 沿用旧名；按表名路由的下游需自行处理改名映射。 |
| **DDL 变更** | `ADD/DROP/ALTER COLUMN`、索引构建等会触发元数据自动刷新，无需重启。DDL 事件本身不发送到 DML sink，下游 schema 迁移由外部工具负责。 |
| **配置严格校验** | YAML 中出现未知或拼错的配置项（任意嵌套层级）会启动即失败并报出类名与行号，不会静默按默认值运行。 |
| **rowversion 列** | 输出 `<skip:unsupported_type:timestamp>` 占位符。 |

## 8. 故障排查

| 现象 | 原因 | 处理 |
|---|---|---|
| `InaccessibleObjectException`（Kryo / chill） | `java -jar` / `java -cp` 直跑缺 `--add-opens` | 按 4.4 节的 8 项参数启动；生产用 `flink run` 即可规避 |
| `Failed to create directory for shared state` | checkpoint 目录无写权限 | 授予写权限（如 `chmod 777 /tmp/mssql-log-sync-checkpoints`） |
| Kafka producer `socket connection setup timeout` | `advertised.listeners` 与容器实际地址不符 | 修正 broker 的 `advertised.listeners` |
| 重启后重扫全量快照 | 未从 checkpoint 恢复 | 生产用 `flink run -s <savepoint>`；检查 `checkpointStorageDir` 是否已配置且可读 |
| Web UI 端口随机 | MiniCluster 直跑不读 flink-conf | 启动加 `-Dweb.port=8081` |
| `TRUNCATE TABLE committed` 作业反复失败 | `onTruncate=fail`（默认保护） | 对账下游后重跑快照；或显式配置 `onTruncate: skip` |
| `transaction buffer overflow` | 单事务行数或并发事务数超过护栏 | 调大 `transactionBuffer` 上限，或拆分大事务 |
| `Could not acquire single-instance app lock` | 已有另一个实例在跑 | 关掉旧实例，或排查是否残留进程 |
| 无主键表导致启动失败 | 快照/upsert 需要主键 | 给表加主键，或从 `tables` 中排除 |
| 事件中大量 `<skip:...>` 占位符 | 命中不支持列 | 核对 3.3 节；需要真实值走 UPDATE 反查或改列类型 |
| `fn_dblog` 权限不足 | 账号权限不够 | 补 `VIEW SERVER STATE` / `VIEW DATABASE STATE`，必要时 `db_owner` |

## 9. 部署检查清单

- [ ] `checkpointStorageDir` 指向持久化存储（`file://` / `hdfs://` / `s3://`），不是内存
- [ ] `restartStrategy=fixed-delay` 且 `restartAttempts` 足够大
- [ ] 连接串带 `applicationIntent=ReadOnly`，确实落在可读副本
- [ ] `singleInstance=true`，避免多实例争抢同一 LSN 游标
- [ ] 所有目标表都有主键
- [ ] 下游表是 Unique Key 模型 / 按主键 upsert
- [ ] 告警覆盖 `endToEndLatencyMs`、`activeTransactions`、`enrichFail`
- [ ] 配置文件中没有遗留的未知字段（严格校验会启动即失败）
- [ ] 单实例应用锁与只读副本连接已在预发布环境确认（Always On 副本上的行为需按实际版本核对）

## 10. 相关文件

| 路径 | 说明 |
|---|---|
| [`src/main/resources/application.yaml`](../src/main/resources/application.yaml) | 完整配置模板 |
| [`conf/flink-conf-prometheus.yaml`](../conf/flink-conf-prometheus.yaml) | Prometheus reporter 配置片段 |
| [`scripts/init-20-biz-tables.sql`](../scripts/init-20-biz-tables.sql) | 验证用 20 张业务表 DDL |
| [`scripts/gen-biz-data.sql`](../scripts/gen-biz-data.sql) | 随机数据生成脚本 |
| [`README.zh-CN.md`](../README.zh-CN.md) | 项目简介与快速开始（中文） |
| [`README.md`](../README.md) | 项目简介与快速开始（英文） |
| `LICENSE` | Apache License 2.0 |

## 11. 开源协议

[Apache License 2.0](../LICENSE)，与 Apache Flink 保持一致。
