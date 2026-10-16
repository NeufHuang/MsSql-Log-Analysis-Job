# mssql-log-sync Parser Findings & Status

> 本文档是 `fn_dblog` 解析器的发现报告与当前修复状态总览，作为后续解析修复任务的 briefing。
> 现状以「代码 + 单元测试 + Docker 实测」为准；历史逐条 finding 已压缩为下方的状态表。
> 凭据、JDBC URL、连接串一律不出现（`[REDACTED]`）。

## 项目契约（Data Warehouse 同步）

本项目定位 **data-warehouse latest-state 同步**，非严格 event-time CDC / 复制。严格语义请用官方 SQL Server CDC。核心约束：

1. **事务原子性**：仅已提交事务产生事件；回滚（整事务 / savepoint）必须完全抑制；未提交数据绝不泄漏到 sink。
2. **latest-state upsert**：下游按主键 upsert/merge 收敛到最新已提交行集；中间 UPDATE 可折叠，full-image 反查读的是当前行而非 event-time after image。
3. **事件有序**：按 表+主键 尽量保序；仅不相关 key 间允许重排。
4. **DELETE 语义**：至少含主键；pk-only 模式只发 PK 字段。
5. **no-PK 表**：对 upsert/DELETE 不安全；默认不支持，需显式 append-only/raw/dead-letter 模式。
6. **raw partial UPDATE**：`before=null`/`after=null`/`primaryKey=null` 的物理片段不得作为正常 CDC 事件发出。
7. **schema 演进**：DDL 必须触发受控失败或刷新 schema cache，不得产出部分/静默错误的行。
8. **unsupported 列**：LOB/rowversion/computed/sparse/column_set 不得破坏相邻列的解码对齐。
9. **物理产物过滤**：索引修改、分配、系统事务必须提前过滤，不得作为仓库变更事件。
10. **幂等输出**：sink 应可安全重放（主键 upsert/delete + LSN/seq 去重）。

## 当前修复状态

| 领域 | 状态 | 证据 |
|---|---|---|
| 整事务回滚过滤 | **已修复** | `TransactionTracker` 按事务缓冲，commit/prep 才释放，abort 丢弃；checkpoint 持久化缓冲。`TransactionTrackerTest` 7 例 + Docker 实测 |
| savepoint 回滚 | **已实现 + Docker 实测验证** | `LOP_MARK_SAVEPOINT` 跟踪 + `LCX_MARK_AS_GHOST` compensation 启发式裁剪缓冲；单元测试 + Docker 实测（事务 0000:0000033e：`Dropped 2 buffered event(s) for savepoint compensation`，仅发 savepoint 前后已提交的 616160/616162，回滚的 616161/616163 被抑制） |
| raw partial UPDATE 抑制 | **已修复** | source fallback 跳过不可解码 `LOP_MODIFY_ROW`/`LOP_MODIFY_COLUMNS`（计入 `undecodable`）；`EnrichOperator` 对 missing-row UPDATE 在 latest-state 模式跳过而非降级 raw。Docker 实测 0 raw-only |
| UPDATE full-image 语义 | **接受为 latest-state 契约** | 反查读当前行；`onFetchError=fail\|skip` 可配反查失败策略；不适合严格 CDC/审计 |
| money/datetime/smalldatetime 解码 | **已修复（单元级）** | `TypeCodecTest` 6 例覆盖字节布局 |
| bit NULL | **已修复（单元级）** | null bitmap 优先于固定位解码，`RowDecoderTest` 覆盖 |
| unsupported 变量列对齐 | **部分修复** | 保留 unsupported 变量槽位 + mask `0x8000` 复杂偏移；`RowDecoderTest` 覆盖。row-overflow/sparse/column_set 集成验证待补 |
| DDL/schema drift | **已修复 + Docker 实测** | 事务名检测主动刷新 + NCol 不匹配反应式 `SchemaDriftException` 重载；`JdbcRowFetcher` 语句缓存失效。Docker 实测 ADD/ALTER/DROP 全过；修复了「冷启动消费 ADD COLUMN 前历史记录触发无限重启」bug（少列记录宽容解码，缺失列填 null，`RowDecoderTest.toleratesLegacyRowWithFewerColumnsAfterRefresh`） |
| Doris schema sync | **已实现（best-effort）** | FE MySQL/JDBC 协议 `ADD/MODIFY COLUMN`，`ignoreFailures` 控制失败容忍 |
| 事务缓冲上限 | **可配置** | `source.transactionBuffer.{maxActiveTransactions,maxEventsPerTransaction}`；超限 fail-fast（防泄漏未提交数据），`transactionBufferOverflow` metric 计数 |
| ROW/PAGE 压缩表解码 | **已实现（2026-10-16）+ 单元夹具 + 实机 E2E** | `decode/` 新增 `CdRecordParser`/`CompressedRowDecoder`/`CompressedNumeric`/`ScsuDecoder`；`RowDecoder` 按 TagA bit0 分派；`PkExtractor` 支持压缩索引记录（`190112AA`→42）。29 项新测试（全部 SQL Server 2019 实机字节夹具）；Docker 端到端 INSERT/UPDATE/DELETE 三路径与源表逐列一致。**未覆盖**：datetimeoffset 的 CD 形态（`<skip:datetimeoffset-cd-unsupported>`）、nvarchar(MAX)/row-overflow、压缩表 MODIFY_ROW/C0C1 切片的部分列解码（走 enrich 契约）、复合压缩键 |
| Doris 多表 | **已实现** | `multiTable=true` 按 `{db}.{event.table}` 路由；`false` + 多源表启动 fail-fast 防串表 |
| 全量快照（bootstrap） | **已实现 + Docker 实测** | `source.snapshot.enabled`：锚点 LSN + 分片游标同文档原子进 checkpoint；主键顺序分片扫描；快照完成从锚点重放日志；SIGKILL 断点续扫、快照期间变更重放、done 不重扫三场景 Docker 实测通过（2026-08-13）。无主键表 fail-fast |

## 遗留问题（未闭环）

| 优先级 | 问题 | 说明 |
|---|---|---|
| ~~P1~~ | ~~rowversion 布局错位~~ | **已修复（2026-08-13）+ Docker 实测**：timestamp(189) 计入 fixed 区 8 字节槽位 |
| ~~P1~~ | ~~LOP_MODIFY_COLUMNS/partial 静默丢 UPDATE~~ | **已修复（2026-08-13）+ Docker 实测**：有 PK 的 MODIFY_COLUMNS 无条件 enrich；partial 列强制 enrich |
| ~~P1~~ | ~~多 bit 列错位~~ | **已修复（2026-08-13）+ Docker 实测**：bit 列打包（ceil(n/8) 字节，LSB-first，组位于第一个 bit 列位置；实测验证连续/跨列/9 列三形态）。`ModifyRowDecoder` 对同字节 sibling bit 只报真变化列 |
| ~~P1~~ | ~~TRUNCATE 静默漏数据~~ | **已修复（2026-08-13）+ Docker 实测**：事务名 `TRUNCATE TABLE` 检测；提交时默认 fail-fast（`source.onTruncate=fail`），`skip` 显式接受不一致。TRUNCATE 后 AllocUnitId 不变（实测），后续增量不受影响 |
| ~~P1~~ | ~~datetimeoffset 反查丢 offset~~ | **已修复（2026-08-13）+ 单测 + Docker 实测**：`microsoft.sql.DateTimeOffset` 分支保留原始 offset，快照/direct/enrich 三路径一致 |
| ~~P2~~ | ~~DDL 刷新失败无限重启循环~~ | **已修复（2026-08-13）**：两处 schema 刷新（主动/反应式）的 JDBC 调用包进 BackoffPolicy，瞬时故障被吸收 |
| ~~P1~~ | ~~unsupported 列输出契约不一致~~ | **已修复（2026-09-28）**：direct/enrich/snapshot 三路径统一 `<skip:reason>`；`TypeCodec.decode` 残留的 `<unsupported:...>` 死分支改为 fail-fast（调用方必须先判 `isSupported`），`PkExtractor` 对 unsupported PK 列返回 null 而非占位符键。单测覆盖 |
| P1 | direct/enrichment 类型序列化不一致 | binary/XML/LOB 需统一序列化策略（datetime2/datetimeoffset/rowversion 已随上方修复统一；unsupported 占位符方言已统一为 `<skip:>`） |
| P1/P2 | no-PK 表 upsert 语义 | 已抑制 unsafe UPDATE；append-only/raw/dead-letter 模式未实现 |
| P2 | 结构化 dead-letter 通道 | 见下方「DLQ 设计（未实现）」 |
| P2 | savepoint 补偿形态不完整 | `isSavepointCompensation` 仅匹配 LOP_DELETE_ROWS+LCX_MARK_AS_GHOST 空内容补偿；UPDATE/DELETE 回滚的补偿记录会按正常事件发出（latest-state 下侥幸收敛）。Docker 实测仅覆盖 INSERT-only savepoint |
| P2 | sp_rename 盲区 | 改名不触发 DDL 刷新双通道（事务名不匹配、NCol 不变），事件 schema/table 用旧名 → 按表名路由的 sink 落错表 |
| ~~P2~~ | ~~changed-only UPDATE envelope 缺 PK 列~~ | **已修复（2026-09-28）+ 单测**：Debezium envelope 合成 before/after 时并入已知 PK 列（PK 自身在变更切片内时以新值为准）；Doris serializer 同步修复——changed-only UPDATE 此前会发出无内容空行，现输出 changedColumns 新值 + PK，且不再向事件行图就地追加 delete sign |
| P2 | 审查发现的其余生产风险 | DorisSchemaSync alterExistingTypes 每事件每列 DDL；schemaSync 多 subtask 并发 DDL 竞态；singleInstance 锁在 Always On 只读副本未实测；对账仅有行数无内容校验；无生产量级压测基准（详见 2026-08-13 CodeAudit 报告 history://CodeAudit）。~~ConfigLoader 静默忽略未知 YAML 字段~~ **已修复（2026-09-28）+ 单测**：`StrictBeanConstructor` 递归校验所有 bean 映射键，未知/拼错选项启动即失败并报出类名与行号 |

## DLQ 设计（未实现，供后续批次参考）

目标：被跳过/失败的事件进独立死信通道，支持对账与回放。建议形态：

- **事件**：ChangeEvent 原样 + 包装字段（skip 原因、源 LSN、时间戳、表名）。
- **通道**：Kafka 专 topic（`{prefix}.deadletter`，保留原始 PK 便于回放）；Doris 模式落专用 Duplicate Key 表；console 模式走 stderr 结构化日志。
- **来源接入**：`undecodable`（FnDblogSource）、`enrichFail`（EnrichOperator onFetchError=skip 时）、TRUNCATE skip 事件、序列化失败（MetricsMapFunction）。
- **回放**：独立工具从 DLQ 按 PK 反查源表当前行重放 upsert；TRUNCATE 类事件人工确认。
- **对账**：DLQ 计数 metric + 周期性「源表 count vs 下游 count vs DLQ count」三方比对。

## 生产就绪（新增，2026-08-12）

| 项 | 说明 |
|---|---|
| 单实例约束 | `source.singleInstance=true`（默认）用 `sp_getapplock` 防双跑，Docker 实测 job B 因锁失败退出 |
| 端到端延迟 | `mssql.fnDblog.endToEndLatencyMs`（提交→sink）+ `sourceBatchFull`（LSN 落后指示） |
| 对账 | `totalRowsDecoded` 累计计数，可与源表 count 比对 |
| checkpoint 幂等 | Docker 实测崩溃恢复后不重发已提交事件 |
| 物理语义文档化 | README「物理日志语义」章节：PK-update=DELETE+INSERT / MERGE / trigger / cascade / pk-only |

## 测试场景

| Campaign | 覆盖 | 结果 |
|---|---|---|
| Docker savepoint/回滚矩阵 | 整事务回滚、savepoint 回滚、多事务交错、提交过滤 | 见「Docker 验证」 |
| Docker 类型矩阵 | money/datetime/smalldatetime/datetime2/bit NULL/binary 等 | 见「Docker 验证」 |
| Docker DDL 矩阵 | ADD/DROP/ALTER COLUMN、索引构建 | 见「Docker 验证」 |
| 单元测试 | 148 例，decode/type/tracker/enrich/serializer/config/schemaSync/snapshot/压缩表 | `mvn test` 全绿 |

> 历史多轮 SQL Server 实测（baseId 616160/717170/818180/939390/949490/969690 等）的证据原始日志在 gitignored `tmp/test-output/` 下；持久化的可读结论已并入本文档。
>
> 2026-08-12 Docker 实测（SQL Server 2019 CU32，`~/mssql/docker-compose.yml`）：savepoint 回滚（事务 0000:0000033e 仅发已提交 616160/616162）、整事务回滚（0000:00000341 抑制 616163）、DDL ADD COLUMN 历史记录宽容解码、类型矩阵（money/datetime/smalldatetime/datetime2(7)/offset/bit NULL）、nchar/nvarchar 中文 UTF-16LE 全部验证通过。

## 设计要点

1. 只连只读副本，业务读写主库不受影响。
2. `fn_dblog` 带 `[Current LSN] > @last` + `TOP N` + `MAXDOP 1`，避免备库 CPU 飙升。
3. AllocUnitId 白名单在 SQL 层过滤非目标表。
4. 元数据冷缓存，运行期不再查 `sys.*`；DDL 时主动/反应式刷新。
5. 解码下移：hex → 列值在 TaskManager JVM 内完成。
6. 懒抓取：partial UPDATE 不阻塞 LSN 推进，反查在 `EnrichOperator` keyed 上下文完成，并行度独立。
