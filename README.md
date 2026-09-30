# 免责声明

本项目仅用于**学习和研究**目的，旨在探索 SQL Server 事务日志解析与 CDC 同步技术。

**作者不对本项目的正确性、完整性、可靠性做任何担保**。对于因使用本项目导致的任何直接或间接损失，包括但不限于生产事故、数据丢失、业务中断，作者不承担任何法律责任。

**请勿在生产环境中使用**。如果你选择在生产环境中使用本项目，你需要自行承担所有风险与责任。

# MsSql-Log-Analysis-Job (v3)

基于 **Flink 1.20 + Java 11**，从 **SQL Server 2019/2022 Always On 只读副本**通过 `sys.fn_dblog()` 增量拉取事务日志，解码出 INSERT/UPDATE/DELETE 变更事件，并写入下游（Console / Kafka / Doris）。

> 适用场景：源端无法启用 SQL Server CDC（不愿改主库配置、不愿装 Capture/Cleanup 作业），又能容忍轻微延迟的准实时同步。

## v3 主要特性

- **行快照懒抓取（Lazy Fetch）**：`LOP_MODIFY_ROW` 部分修改 / `LOP_MODIFY_COLUMNS` 由 `EnrichOperator` 通过 PK 反查目标表当前 row image，输出完整 before/after。
- **多表并行**：Source `p=1`（fn_dblog 是 DB 级日志）→ `keyBy(schema.table)` → EnrichOperator `p=M` → Sink `p=N`，表内保序、表间并行。
- **LSN checkpoint 持久化**：Source `lastLsn` 进 Flink state，重启从 checkpoint / savepoint 恢复，不回退、不漏发。
- **细粒度重连退避**：JDBC 调用包在 `BackoffPolicy`（指数退避 + jitter）里，瞬时连接抖动不会立即触发 Flink job 级重启。
- **多种 Sink**：`console` / `kafka`（Debezium JSON）/ `doris`（Stream Load + 2PC）。
- **完整 Flink Metrics**：source / enrich / sink 三层全覆盖，便于 Prometheus / JMX 采集。

## 项目结构

```
mssql-log-sync/
├── pom.xml
└── src/main/
    ├── java/com/neuf/mssqllogsync/
    │   ├── MsSqlLogAnalysisJob.java          # Job 入口：装配 source → enrich → sink
    │   ├── config/{SyncConfig,ConfigLoader}.java
    │   ├── meta/{ColumnMeta,TableMeta,SchemaCache,MetaLoader}.java
    │   ├── source/
    │   │   ├── LsnCursor.java
    │   │   ├── FnDblogJdbcReader.java        # fn_dblog 拉取 + 重试包装
    │   │   ├── FnDblogSource.java            # Flink Source + LSN checkpoint state
    │   │   ├── BackoffPolicy.java            # 指数退避 + jitter 重连
    │   │   ├── PkExtractor.java              # 从 RowLog Contents2 提取 PK
    │   │   ├── RowFetcher.java               # PK → row image 反查接口
    │   │   ├── JdbcRowFetcher.java           # JDBC 实现
    │   │   ├── TransactionTracker.java       # 按事务缓冲，仅提交后释放（savepoint/回滚丢弃）
    │   │   └── EnrichOperator.java           # RichFlatMapFunction 懒抓取算子
    │   ├── decode/{HexUtil,TypeCodec,RowDecoder,ModifyRowDecoder,SchemaDriftException}.java
    │   ├── event/{OpType,ChangeEvent}.java   # EnrichPlan 位于 meta/TableMeta.java
    │   └── sink/
    │       ├── ConsolePrintSink.java
    │       ├── kafka/{KafkaSinkBuilder,TopicRouter}.java
    │       ├── doris/{DorisSinkBuilder,ChangeEventDorisSerializer,DorisSchemaSyncOperator}.java
    │       └── serializer/{ChangeEventSerializer,DebeziumJsonSerializer}.java
    └── resources/{application.yaml,log4j2.xml}
```

## 构建

```bash
mvn -DskipTests package
# => target/mssql-log-analysis-job-1.0.0-SNAPSHOT.jar (fat jar)
```

## 运行

### IDE 本地调试

直接运行 `MsSqlLogAnalysisJob`，会读取 `src/main/resources/application.yaml`。本地敏感配置请放到 `application-local.yaml`（已 gitignore）。

### Flink Standalone / YARN / K8s

```bash
flink run -c com.neuf.mssqllogsync.MsSqlLogAnalysisJob \
    target/mssql-log-analysis-job-1.0.0-SNAPSHOT.jar \
    /etc/mssql-log-sync/application.yaml \
    [optional-savepoint-path]
```

第二个可选参数用于 MiniCluster / 测试场景从指定 savepoint 恢复；生产环境请用 `flink run -s` 标准方式。

### Docker（基于 `flink:1.20.5`）

```bash
docker build -t mssql-log-sync:1.20.5 .          # 见仓库根 Dockerfile
# MiniCluster 本地跑（挂载配置）。java -jar / java -cp 直跑时必须带 --add-opens：
# Flink 1.20 的 chill/Kryo 序列化器在 Java 9+ 需要反射访问 java.base 内部包，
# 官方 flink 启动脚本自带这些参数，直跑 JVM 则必须手动加上（否则事件跨 keyBy
# shuffle 时抛 InaccessibleObjectException）。生产 `flink run` 方式不需要。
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
    -cp "/opt/flink/lib/*:/opt/flink/usrlib/mssql-log-analysis-job.jar" \
    com.neuf.mssqllogsync.MsSqlLogAnalysisJob /etc/mssql-log-sync/application.yaml'
```

生产环境用 Flink Standalone / K8s 时，以该镜像作为 JobManager / TaskManager 镜像，作业 jar 已内置在 `/opt/flink/usrlib/`。镜像不含 DB 凭据，配置通过 volume 挂载。

## 加表指南

新增一张需要同步的表，两种方式：

1. **精确表名**：在 `source.tables` 追加 `schema.table`。
2. **通配符（推荐）**：用 `schema.prefix*` 或 `schema.*` 一次纳入一族表，之后建新表无需改配置。

加表后**重启 job 生效**。**重启不丢同步位置**（已验证）：
- checkpoint 只存 `lastLsn` + 事务缓冲，**不含表集合**；
- 重启时重新加载全部表元数据（含新表），新旧表都从 checkpoint 的 `lastLsn` 继续；
- **新表从当前同步位置开始，历史数据不补**（latest-state 语义，仅同步之后的新增变更）。

## 全量快照（Snapshot / Bootstrap）

日志增量只能同步「启动之后」的变更；报表库/数仓首轮上线需要把存量数据先拉平。开启
`source.snapshot.enabled=true` 后，job 启动时先进入快照阶段，再进入日志阶段：

1. **取锚点 LSN**：快照开始前读取 `fn_dblog` 当前最大 LSN 作为锚点 A，与扫描游标一起
   原子持久化进 checkpoint（同一份状态文档，重启不会漂移）。
2. **按主键顺序扫表**：每张表用 `SELECT TOP (n) ... WHERE pk > 游标 ORDER BY pk` 分片
   拉取（复合主键用行构造器 `(a,b) > (?,?)`），每行以 `op=INSERT` + `source.snapshot="true"`
   事件走与增量相同的 pipeline（keyBy → EnrichOperator 直通 → sink）。逐批推进游标，
   checkpoint 在批之间落盘 → **中断后断点续扫，不重头**（SIGKILL 实测验证）。
3. **切换到日志阶段**：全部表扫完后，日志阶段从锚点 A 开始重放快照期间发生的变更，
   重叠部分靠下游主键 upsert 幂等收敛。快照期间的行最终以日志重放的版本为准。
4. **完成后不重扫**：`done` 标记持久化；再次重启直接进日志阶段（实测验证）。

约束与注意：

- **所有配置表必须有主键**。无主键表在启动时 fail-fast（快照行无法安全重放/upsert）。
- **存量重放代价**：快照是对备库的全表顺序扫描，大表是重操作。首轮上线请错峰执行，
  用 `snapshot.pauseMs` 在批间节流；`snapshot.batchSize` 控制每批行数。
- **快照吞吐**：快照阶段在 source（并行度 1）内串行执行，逐批 `TOP n` 查询。千兆网络
  下单线程实测约每秒数千行量级（含批间停顿）；大批量表建议夜间执行或后续扩展并行。
- **下游兼容**：快照事件与普通 INSERT 同 envelope，仅 `source.snapshot` 字段不同；
  消费端按主键 upsert 即可，无需区分快照/增量。
- **升级到快照模式**：已有增量 job 首次开启 `snapshot.enabled=true` 会全量重放一遍
  （幂等 upsert，不产生错误数据），但会消耗一轮全表扫描成本。
- **`java -jar` 直跑必须带 `--add-opens`**（见上文 Docker 段），否则事件跨 keyBy
  shuffle 时 Kryo 序列化抛 `InaccessibleObjectException`。

配置：

```yaml
source:
  snapshot:
    enabled: false          # true = 启动时先跑全量快照
    batchSize: 10000        # 每批 SELECT TOP n
    pauseMs: 0              # 批间停顿（备库节流）；0 = 不停顿
```



## 部署要点

1. **Checkpoint 必须落盘**：生产环境务必设置 `flink.checkpointStorageDir`（如 `file:///var/lib/mssql-log-sync/checkpoints` 或 `hdfs://...` / `s3://...`），否则 JobManager 重启会从当前最大 LSN 起步，造成漏拉。
2. **重启策略**：`flink.restartStrategy=fixed-delay` + `restartAttempts` 设大值，配合 source 内的 `BackoffPolicy` 形成两层容错（细粒度调用重试 → Flink 任务级重启）。
3. **并行度**：
   - `source` 固定 1（fn_dblog 是 DB 级日志，不可并行）；
   - `enrichParallelism` 在开启 full-image enrich + 反查较慢时调高；
   - `sinkParallelism` 在 Kafka / Doris 写入成为瓶颈时调高。
4. **Kafka exactly-once**：`delivery.semantic=exactly-once` 时必须设唯一的 `transactionalIdPrefix`，多副本部署需保证全局唯一。
5. **Doris 2PC**：`enable2pc=true` + 唯一 `labelPrefix`，目标表必须是 **Unique Key 模型**才能正确处理 CDC upsert/delete。
6. **副本只读**：`applicationIntent=ReadOnly` + `MAXDOP 1`，避免拖垮备库 CPU。

## 配置说明（`application.yaml` 关键字段）

```yaml
source:
  jdbcUrl: "jdbc:sqlserver://replica-host:1433;databaseName=MyDb;applicationIntent=ReadOnly;encrypt=true;trustServerCertificate=true"
  username: "log_reader"
  password: "..."
  pollIntervalMs: 2000
  batchSize: 1000
  startLsn: null                  # null = 从当前最大 LSN 起步
  # tables 支持精确表名与通配符（前缀匹配）。通配符启动时展开为匹配的用户表，
  # 自动排除 sys/INFORMATION_SCHEMA/guest 系统 schema。例：dbo.Orders 精确；
  # dbo.Order* 前缀匹配；dbo.* 整模式。注意：加表后需重启生效（重启不丢 checkpoint）。
  tables: [dbo.Orders, dbo.OrderItems]
  output:
    delete: { mode: pk-only }     # pk-only | full-row
    update:
      mode: changed-only          # changed-only | full-image（触发 enrich lazy-fetch）
      onFetchError: fail          # fail | skip（full-image 反查失败时：任务失败 or 计数丢弃）
      autoEnrichVarColumns: true  # true(默认)：changed-only 下含变长列的表 UPDATE 自动反查补齐
                                 #   （nvarchar/varchar/decimal 等变长列的切片无法直接解码）；
                                 #   false：保持纯 changed-only，变长列记为 partial/丢弃
  retry:                          # JDBC 调用级退避（瞬时故障）
    maxAttempts: 5
    initialDelayMs: 1000
    maxDelayMs: 30000
    backoffMultiplier: 2.0
    jitterRatio: 0.2
  transactionBuffer:              # 仅提交过滤的缓冲护栏（超限 fail-fast，防止发出未提交数据）
    maxActiveTransactions: 1000
    maxEventsPerTransaction: 10000

sink:
  type: console                   # console | kafka | doris
  kafka:
    bootstrapServers: "kafka:9092"
    format: debezium-json
    routing: { mode: per-table, topicPrefix: mssql }   # per-table → mssql.{schema}.{table}
    delivery: { semantic: at-least-once, transactionalIdPrefix: mssql-log-sync, transactionTimeoutMs: 900000 }
    key: { strategy: pk }         # pk | table | none
  doris:
    fenodes: "fe1:8030,fe2:8030"
    tableIdentifier: "ods.orders" # 单表模式：必须是 Unique Key 模型
    multiTable: false             # true = 按 {targetDatabase}.{event.table} 路由；
                                  # false + 多源表 → 启动 fail-fast 防止串表
    username: "root"
    password: ""
    labelPrefix: mssql-log-sync
    enable2pc: true
    enableDelete: true
    streamLoadProps: {}           # 例如 max_filter_ratio: "0.1"
    schemaSync:
      enabled: false              # 可选：通过 Doris FE MySQL/JDBC 协议做 best-effort schema 对齐
      jdbcUrl: "jdbc:mysql://fe1:9030/ods"
      database: ""                # 空=从 tableIdentifier 解析；multiTable=true 时必须可解析目标库
      ignoreFailures: true         # 缩窄/不兼容 DDL 失败只记日志，不影响 Flink job
      alterExistingTypes: false    # true 时尝试 MODIFY COLUMN（注意：会显著增加 FE 查询/DDL 频率）

flink:
  checkpointIntervalMs: 10000
  parallelism: 1                  # 不影响 source；source 固定 1
  enrichParallelism: 1
  sinkParallelism: 1
  checkpointingMode: AT_LEAST_ONCE
  checkpointStorageDir: "file:///var/lib/mssql-log-sync/checkpoints"
  savepointDir: "file:///var/lib/mssql-log-sync/savepoints"
  restartStrategy: fixed-delay
  restartAttempts: 2147483647
  restartDelayMs: 5000
```

完整模板见 [`src/main/resources/application.yaml`](src/main/resources/application.yaml)。

## 数据库侧准备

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

> `sys.fn_dblog` 在某些版本下还需 `db_owner` 才能执行；若 `VIEW DATABASE STATE / VIEW SERVER STATE` 不够，请按实际情况补权或临时改用 `sysadmin` 验证。
>
> Always On 副本必须配置为 **Readable Secondary**，路由用 `applicationIntent=ReadOnly` 避免落主库。

## 输出事件（Debezium JSON envelope）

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

changed-only 模式下未反查的 UPDATE，`before`/`after` 为按列变更合成的部分镜像，且**已知主键列会自动并入**（PK 本身在变更切片内时以新值为准），消费方可直接信封拼出 upsert 键。Doris sink 同理：changed-only UPDATE 发出「PK + 变更列新值」的部分行，pk-only DELETE 保证含 PK 列。

UPDATE 在 `output.update.mode=full-image` 时由 `EnrichOperator` 反查补齐：

```json
{
  "op": "UPDATE",
  "schema": "dbo", "table": "Orders",
  "lsn": "00000028:000001f1:0002",
  "before": {"Id": 1001, "Amount": 12.34, "Status": "NEW"},
  "after":  {"Id": 1001, "Amount": 12.34, "Status": "PAID"}
}
```

## Flink Metrics

按 metric group 划分；可通过 Flink Web UI / Prometheus reporter / JMX 采集。

> Prometheus 采集配置示例见 [`conf/flink-conf-prometheus.yaml`](conf/flink-conf-prometheus.yaml)（Flink `metrics.reporter.promfactory` 片段）。生产建议对 `endToEndLatencyMs`、`sourceBatchFull`、`activeTransactions`、`enrichFail` 设置告警。

### `mssql.fnDblog.*`（Source）

| 名称 | 类型 | 说明 |
|---|---|---|
| `insertRows` | Counter | INSERT 解码成功行数 |
| `deleteRows` | Counter | DELETE 解码成功行数 |
| `updateRowsDecoded` | Counter | LOP_MODIFY_ROW 列级完整解码计数 |
| `updateRowsRaw` | Counter | LOP_MODIFY_ROW partial/raw 计数 |
| `updateRowsPartialEmitted` | Counter | partial event 已 emit 待 enrich 计数 |
| `modifyColumnsRaw` | Counter | LOP_MODIFY_COLUMNS 透传计数 |
| `undecodable` | Counter | 未能转换为 ChangeEvent 的原日志行数 |
| `connectionRetries` | Counter | reader 触发的退避重试次数 |
| `committedTransactions` | Counter | 已提交事务数 |

| `abortedTransactions` | Counter | 已丢弃（回滚）事务数 |
| `transactionBufferOverflow` | Counter | 事务缓冲超限 fail-fast 次数 |
| `totalRowsDecoded` | Counter | 累计解码并发出的行数（用于与源表 count 对账） |
| `lastLsn` | Gauge\<String\> | 最近推进的 LSN 游标 |
| `lastFetchLatencyMs` | Gauge\<Long\> | 最近一次 fn_dblog 查询耗时 (ms) |
| `lastBatchSize` | Gauge\<Integer\> | 最近一次拉取的批大小 |
| `endToEndLatencyMs` | Gauge\<Long\> | 最近一次事务「提交→sink」端到端延迟 (ms)；`-1` 表示未知 |
| `sourceBatchFull` | Gauge\<Integer\> | 最近一次拉取是否满载（1=仍有积压待消费，0=已追平） |
| `activeTransactions` | Gauge\<Integer\> | 当前缓冲中的活跃事务数 |
| `bufferedTransactionEvents` | Gauge\<Integer\> | 当前缓冲的事件总数 |
| `oldestActiveTransactionAgeMs` | Gauge\<Long\> | 最老未提交事务的年龄 (ms)，用于长事务告警；`-1`=无活跃事务 |

### `mssql.enrich.*`（EnrichOperator）

| 名称 | 类型 | 说明 |
|---|---|---|
| `enrichedRows` | Counter | 反查并补齐 row image 成功计数 |
| `enrichFail` | Counter | 反查失败计数（PK 不存在 / 异常） |
| `passThrough` | Counter | 不需要 enrich 直通计数 |
| `connectionRetries` | Counter | RowFetcher 触发的退避重试次数 |

### `mssql.sink.kafka.*` / `mssql.sink.doris.*`（Sink）

| 名称 | 类型 | 说明 |
|---|---|---|
| `serializedRows` | Counter | 序列化成功行数 |
| `serializeErrors` | Counter | 序列化失败次数（伴随异常上抛） |

> Kafka/Doris 自身的连接器内置指标（如 `KafkaSinkWriter` / Stream Load 提交指标）由各自连接器另行暴露，不在此命名空间内。

## 物理日志语义（行为约定）

本项目解析 `fn_dblog` 的**物理日志记录**，以下场景的语义与业务级 CDC 不同，消费方需了解：

- **主键更新 = DELETE + INSERT**：SQL Server 对 PK 列 UPDATE 会生成物理删除 + 插入两条记录，本项目照实发出两条事件（DELETE 旧键 + INSERT 新键）。对主键 upsert sink 是安全且一致的；消费方需自行按 `(table, op, primaryKey)` 去重/合并。
- **MERGE**：展开为底层 INSERT / UPDATE / DELETE 物理操作，逐条发事件。
- **Trigger 副作用**：AFTER 触发器写入的审计/衍生表会作为正常事件发出（与触发它的业务事件同事务，同时提交）。
- **FK 级联删除**：子表级联删除作为独立的 child DELETE 事件发出。
- **delete.mode=pk-only**：DELETE 事件只含主键字段（默认）。

## 变长列 UPDATE 解码说明

SQL Server 的 `LOP_MODIFY_ROW` 对 UPDATE 只记录**发生变化的字节切片**（`RowLog Contents 0/1` + `Offset in Row`），该切片**不含变长区（nvarchar/varchar/decimal 等）的偏移表**。因此对含变长列的表，纯 `changed-only` 直接解码**无法把切片归属到具体变长列**（只能解出同一切片内的固定长度列，如 int/datetime/money）。

处理策略（`source.output.update`）：

- **`full-image`**：UPDATE 一律经 `EnrichOperator` 按主键反查当前行，补齐全部列（含变长列）。最完整，但每次 UPDATE 一次源库查询。
- **`changed-only` + `autoEnrichVarColumns: true`（默认）**：固定长度列直接解码；**含变长列的表**其 UPDATE 自动升级为反查补齐变长列值，避免丢列。
- **`changed-only` + `autoEnrichVarColumns: false`**：纯直接解码，变长列记为 partial 或丢弃（适合只关心固定长度列、且表无变长列的场景）。

> 结论：**报表场景默认配置（changed-only + autoEnrichVarColumns=true）即可正确处理含变长列的 UPDATE**；无变长列的表（纯 int/datetime 等）可直接解码，不触发反查。
> **partial 列强制反查**：`LOP_MODIFY_ROW` 切片若只部分覆盖某些定长列（例如 decimal 的
> magnitude 落在切片外），这些列的新值无法从切片重建。此类 UPDATE（`partialColumns` 非空）
> 会自动升级为反查补齐，**不会**静默丢弃列值（2026-08-13 起；之前会丢列）。
## 已知限制
- **支持的表**：堆 / 聚集索引，**未启用行或页压缩**，无 LOB / sparse / computed / column set / columnstore。
- **rowversion/timestamp 列**：物理上正确占位（8 字节定长槽位，不破坏后续列解码），值输出 `<skip:unsupported_type:timestamp>` 占位符；enrichment 反查同样输出占位符。报表场景如需版本号请上游另建 int/bigint 列。

- **支持的类型**：`bit / tinyint / smallint / int / bigint / decimal / numeric / money / smallmoney / float / real / smalldatetime / datetime / date / time / datetime2 / datetimeoffset / uniqueidentifier / char / nchar / varchar / nvarchar / binary / varbinary（非 max）`。
- **bit 列**：已实现打包解码（实测 SQL Server 2019：所有 bit 列合并 ceil(n/8) 字节，LSB-first，组位于第一个 bit 列位置；连续/跨列/多字节三形态均验证）。多 bit 列的表可正常同步。
- **char/varchar 字符集**：`char/varchar` 用 ISO-8859-1 兜底；非 Latin1 数据请改用 `nchar/nvarchar`。`nchar/nvarchar` 按 UTF-16LE 正确解码（含中文等非 Latin1，Docker 实测 `中文`/`nv中文` 均正确）。
- **DDL 感知（自动刷新）**：`ALTER TABLE ADD/DROP/ALTER COLUMN`、索引构建等 DDL 事务会触发元数据自动刷新（事务名检测 + NCol 不匹配反应式重载），无需重启；DDL 事件本身不发送到正常 DML sink。冷启动/恢复时消费 ADD COLUMN 前的历史记录也能宽容解码（缺失列填 null），不会重启循环。
- **复杂列偏移**：包含 row-overflow / sparse / 复杂列时可能出现 `<decode-error>` 标记，不会让作业失败。
- **事务缓冲上限**：`source.transactionBuffer.maxActiveTransactions`（默认 1000）/ `maxEventsPerTransaction`（默认 10000）超限时作业 fail-fast（防止发出未提交数据）；超大事务请调大上限或审视事务规模。
- **TRUNCATE TABLE**：fn_dblog 对 TRUNCATE 不产生逐行 DELETE 记录（extent 释放），下游会静默残留已删行。默认检测到 TRUNCATE 提交即任务 fail-fast（`source.onTruncate=fail`，错误信息含恢复指引）；`skip` 显式接受不一致。实测 TRUNCATE 后 AllocUnitId 不变，后续增量不受影响。
- **sp_rename 改表名**：不触发 DDL 刷新（事务名/NCol 均不变），事件 `schema/table` 字段沿用旧名——按表名路由的 Kafka/Doris 消费方需自行处理改名映射。
- **配置严格校验**：YAML 中出现未知/拼错的配置项（任意嵌套层级）会启动即失败并报出类名与行号，不会静默按默认值运行。升级版本后若旧选项被重命名/移除，需同步修改配置文件。
- **unsupported 列输出契约**：LOB/computed/sparse/column_set/timestamp 等不支持列在三条路径（direct decode / enrich 反查 / snapshot）统一输出 `<skip:reason>` 占位符字符串；binary/XML/LOB 的真实值序列化策略仍待定。

## Docker 本地验证

可用 `docker compose`（见 `~/mssql/docker-compose.yml`）拉起 SQL Server 2019 实测解析行为：

```bash
cd ~/mssql && docker compose up -d          # SQL Server 2019 on 1433, sa/Test@123456
docker cp init-test.sql mssql-2019:/tmp/init.sql
docker exec mssql-2019 /opt/mssql-tools18/bin/sqlcmd -C -S localhost -U sa -P 'Test@123456' -i /tmp/init.sql
```

实测结果（2026-08-12，SQL Server 2019 CU32）：

| 场景 | 结果 |
|---|---|
| savepoint 回滚 | ✅ 仅发已提交部分（616160/616162）；savepoint 与整事务回滚均被抑制 |
| DDL ADD COLUMN + 历史记录 | ✅ 新增列正确补齐；修复了冷启动无限重启 bug |
| 类型矩阵 | ✅ money/datetime/smalldatetime/datetime2(7)/datetimeoffset/bit NULL 全部正确 |
| nchar/nvarchar 中文 | ✅ UTF-16LE 正确解码 |

## 设计要点（不影响源库业务）

1. **只连只读副本**，写入完全不经过此程序，业务读写主库不受影响。
2. **增量拉取**：`fn_dblog` 都带 `[Current LSN] > @last` + `TOP N` + `MAXDOP 1`，避免备库 CPU 飙升。
3. **AllocUnitId 白名单**：在 SQL 层就过滤掉非目标表的日志记录。
4. **元数据冷缓存**：启动期一次性加载，运行期不再查 `sys.*`。
5. **解码下移**：hex → 列值在 TaskManager JVM 内完成，备库只做轻量级关系扫描。
6. **懒抓取**：partial UPDATE 不阻塞 LSN 推进，反查在独立 `EnrichOperator` 的 keyed 上下文中完成，并行度可独立调整。

## 参考

- [ap0405140/MSSQLLogAnalyzer](https://github.com/ap0405140/MSSQLLogAnalyzer)：T-SQL 端完整解码 fn_dblog 的实现，借鉴了 Operation/Context 分类和 AllocUnitId → object 映射方法。
- [rainmakerho/RecoverDeletedDataSQL](https://github.com/rainmakerho/RecoverDeletedDataSQL)：删除数据恢复，借鉴 RowLog Contents 0/1 含义。
- [shamvil89/DBA_LogReader](https://github.com/shamvil89/DBA_LogReader)：日志监控/报告思路，启发轮询节流策略。
- [apache/doris-flink-connector](https://github.com/apache/doris-flink-connector)：Doris sink 基于其 `flink-doris-connector-1.20`。

## 开源协议

[Apache License 2.0](LICENSE)

本项目使用 Apache License 2.0 开源协议，与 Apache Flink 保持一致。你可以在
[LICENSE](LICENSE) 文件中查看完整协议文本。
