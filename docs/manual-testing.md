# mssql-log-sync 手动测试文档

> 目的：在本地 Docker 环境（SQL Server 2019 + Kafka）手工验证 mssql-log-sync 的同步行为。
> 适用：开发/验收人员。文档中的命令均在本机实测通过（2026-08-13）。
> 凭据均为本地测试值，生产环境按实际替换。

## 1. 测试目标

验证以下核心契约（对应 `docs/parser-findings.md`）：

1. 全量快照（bootstrap）+ 增量日志衔接，最终收敛；
2. 仅已提交事务产生事件（回滚 / savepoint 回滚抑制）；
3. 多 bit 列、rowversion、datetimeoffset、中文等类型解码正确；
4. TRUNCATE 显式 fail-fast（不静默漏数据）；
5. DDL 变更自动刷新元数据；
6. 崩溃恢复：checkpoint 续扫不重头、不重发。

## 2. 环境准备

### 2.1 依赖

| 组件 | 版本 | 说明 |
|---|---|---|
| Docker + compose | - | SQL Server / Kafka / 项目镜像 |
| SQL Server | 2019 (docker `mssql-2019`) | 端口 1433，`sa/Test@123456`，库 `LogSyncTest` |
| Kafka | `apache/kafka-native:3.9.2` (docker `kafka-broker`) | 端口 9092；`kafdrop-ui` 端口 9000 |
| Java | 11 (`/home/neuf/openjdk-11`) | 构建用 |
| Maven | 3.x (`/home/neuf/maven`) | 构建用 |

```bash
export JAVA_HOME=/home/neuf/openjdk-11
export PATH=/home/neuf/maven/bin:$JAVA_HOME/bin:$PATH
```

### 2.2 初始化业务表（20 张）

```bash
docker cp scripts/init-20-biz-tables.sql mssql-2019:/tmp/
docker exec mssql-2019 /opt/mssql-tools18/bin/sqlcmd -C -S localhost -U sa -P 'Test@123456' -i /tmp/init-20-biz-tables.sql
# 预期输出：tables | 20
```

### 2.3 构建

```bash
mvn -DskipTests package          # 生成 target/mssql-log-analysis-job-1.0.0-SNAPSHOT.jar
docker build -t mssql-log-sync:1.20.5 .   # 基于 flink:1.20.5 的镜像（含 jar）
```

### 2.4 运行配置

配置文件（本地测试版）要点：

```yaml
source:
  jdbcUrl: "jdbc:sqlserver://localhost:1433;databaseName=LogSyncTest;encrypt=true;trustServerCertificate=true"
  username: "sa"
  password: "Test@123456"
  tables: [dbo.biz_*]            # 通配符一次纳入 20 张表
  snapshot: { enabled: true, batchSize: 2000, pauseMs: 50 }   # 首轮全量
  onTruncate: fail
sink:
  type: kafka
  kafka:
    bootstrapServers: "localhost:9092"
    routing: { mode: per-table, topicPrefix: mssql }   # topic: mssql.dbo.biz_orders
    key: { strategy: pk }
flink:
  checkpointIntervalMs: 5000
  checkpointStorageDir: "file:///tmp/mssql-log-sync-checkpoints"
```

## 3. 启动同步

```bash
# 后台启动（推荐测试时使用；前台跑则去掉 -d，Ctrl-C 停止）
docker run -d --name mssql-log-sync-demo --network host \
  -v /tmp/application-kafka.yaml:/etc/mssql-log-sync/application.yaml \
  -v /tmp/mssql-log-sync-checkpoints:/tmp/mssql-log-sync-checkpoints \
  mssql-log-sync:1.20.5 \
  bash -c 'CHK=$(ls -dt /tmp/mssql-log-sync-checkpoints/*/chk-* 2>/dev/null | head -1); \
    echo "Resume checkpoint: ${CHK:-none}"; \
    java -Dweb.port=8081 --add-opens java.base/java.util=ALL-UNNAMED \
      --add-opens java.base/java.lang=ALL-UNNAMED \
      --add-opens java.base/java.lang.invoke=ALL-UNNAMED \
      --add-opens java.base/java.lang.reflect=ALL-UNNAMED \
      --add-opens java.base/java.io=ALL-UNNAMED \
      --add-opens java.base/java.net=ALL-UNNAMED \
      --add-opens java.base/java.nio=ALL-UNNAMED \
      --add-opens java.base/sun.nio.ch=ALL-UNNAMED \
      -Dmssql.log.sync.parentFirst=true \
      -cp "/opt/flink/lib/*:/opt/flink/usrlib/mssql-log-analysis-job.jar" \
      com.neuf.mssqllogsync.MsSqlLogAnalysisJob /etc/mssql-log-sync/application.yaml ${CHK:+"$CHK"}'
```

预期启动日志：

```
Snapshot phase pending: 20 table(s)      # 首次：全量快照
Snapshot table dbo.biz_xxx completed ...
Snapshot phase complete: 20 table(s) scanned, log phase starts at anchor LSN ...
```

**Web UI**：`http://localhost:8081`（作业图 / checkpoint / metrics）。

**停止/重启**：`docker stop mssql-log-sync-demo`；`docker start mssql-log-sync-demo`（自动恢复最新 checkpoint，不重扫快照——日志应出现 `Snapshot phase already completed`）。

## 4. 数据生成（可选，模拟持续业务流量）

```bash
docker exec -it mssql-2019 /opt/mssql-tools18/bin/sqlcmd -C -S localhost -U sa -P 'Test@123456' \
  -d LogSyncTest -i /tmp/gen-biz-data.sql     # 无限随机数据，Ctrl-C 停止
```

## 5. 测试场景与预期

> 每个场景：**操作** → **预期** → **验证**。

### 5.1 全量快照

- 操作：启动 job（首次）。
- 预期：20 张表全部完成扫描，Kafka 出现 `mssql.dbo.biz_*` topic，消息 `op=c` 且 `source.snapshot="true"`。
- 验证：
  ```bash
  docker logs mssql-log-sync-demo 2>&1 | grep "Snapshot phase complete"
  docker exec kafka-broker sh -c 'ls -d /tmp/kafka-logs/mssql.* | wc -l'   # topic 数
  ```

### 5.2 增量 INSERT / UPDATE / DELETE

- 操作：对 `biz_orders` 执行单表操作：
  ```sql
  INSERT INTO dbo.biz_orders (order_no, customer_id, amount, status, is_paid, is_shipped)
  VALUES (N'MANUAL-1', 1, 100.00, 0, 0, 0);
  UPDATE dbo.biz_orders SET status = 1, is_paid = 1 WHERE order_no = N'MANUAL-1';
  DELETE FROM dbo.biz_orders WHERE order_no = N'MANUAL-1';
  ```
- 预期：Kafka `mssql.dbo.biz_orders` 依次出现 `op=c`（snapshot=false、带 tranId）→ `op=u`（enrich 反查补齐 after）→ `op=d`（pk-only，before 只含 order_id）。
- 验证（Kafka 无 CLI 时读数据目录）：
  ```bash
  docker exec kafka-broker sh -c 'strings /tmp/kafka-logs/mssql.dbo.biz_orders-0/*.log | grep MANUAL-1'
  ```

### 5.3 多 bit 列

- 操作：`UPDATE dbo.biz_customers SET is_vip = 1, is_blocked = 0 WHERE customer_id = 1;`
- 预期：`biz_customers` 表 2 个 bit 列物理共享 1 字节，事件中 `is_vip`/`is_blocked` 值正确、其余列不错位（含其后变长列 `name`/`email`）。
- 验证：Kafka 消息 after 中字段值逐一比对源表。

### 5.4 rowversion / 类型矩阵

- 操作：`INSERT INTO dbo.biz_audit_logs (table_name, op, row_key, old_value, new_value, operator) VALUES (N'biz_orders', N'U', N'1', NULL, N'x', N'tester');`
- 预期：audit_logs 事件 `log_time`（datetimeoffset）保留原始 offset；无 rowversion 列的表照常；中文（nvarchar）UTF-16 正确。
- 验证：Kafka 消息中 `log_time` 形如 `2026-08-13T14:30:00.1234567+05:30`（带 offset）。

### 5.5 多列 UPDATE（partial 强制 enrich）

- 操作：纯定长表（如 `biz_sales_targets`）执行多列 UPDATE：
  ```sql
  UPDATE dbo.biz_sales_targets SET target_amount = 888888.00, achieved = 111.00 WHERE target_id = 1;
  ```
- 预期：事件为完整 after（两个字段值都正确），**不会**出现只含部分 changedColumns 的丢列事件。
- 验证：Kafka 消息 after 两字段均为新值。

### 5.6 TRUNCATE fail-fast

- 操作：`TRUNCATE TABLE dbo.biz_products;`
- 预期：job 抛 `IllegalStateException: TRUNCATE TABLE committed ...` 并重启复现（lastLsn 卡在 TRUNCATE 事务，稳定失败直到人工处理）。
- 验证：`docker logs mssql-log-sync-demo 2>&1 | grep TRUNCATE`。
- 说明：如需继续测试，删除 checkpoint 目录或对目标表重跑快照后，再恢复 `onTruncate` 配置。

### 5.7 回滚 / savepoint 过滤

- 操作：
  ```sql
  BEGIN TRAN;
    INSERT INTO dbo.biz_coupons (code, type, value, expires_at) VALUES (N'RB-1', 1, 10, '2027-01-01');
  ROLLBACK;

  BEGIN TRAN;
    INSERT INTO dbo.biz_coupons (code, type, value, expires_at) VALUES (N'RB-2', 1, 10, '2027-01-01');
    SAVE TRAN s1;
    INSERT INTO dbo.biz_coupons (code, type, value, expires_at) VALUES (N'RB-3', 1, 10, '2027-01-01');
    ROLLBACK TRAN s1;
  COMMIT;
  ```
- 预期：`RB-1`、`RB-3` 不产生任何 Kafka 事件；仅 `RB-2` 出现（`op=c`）。日志可见 `Dropped N buffered event(s) for ...`。
- 验证：`strings .../mssql.dbo.biz_coupons-0/*.log | grep RB-` 只出现 RB-2。

### 5.8 DDL 刷新（ADD COLUMN）

- 操作：
  ```sql
  ALTER TABLE dbo.biz_orders ADD remark NVARCHAR(50) NULL;
  INSERT INTO dbo.biz_orders (order_no, customer_id, amount, remark) VALUES (N'DDL-1', 1, 1.00, N'新列');
  ```
- 预期：日志出现 `Observed DDL transaction ... ALTER TABLE` + `DDL metadata refresh completed`；随后 INSERT 事件 after 含 `remark` 列。
- 验证：Kafka 消息含 `"remark":"新列"`。

### 5.9 崩溃恢复（checkpoint）

- 操作：`docker kill -s SIGKILL mssql-log-sync-demo`（模拟崩溃），再 `docker start mssql-log-sync-demo`。
- 预期：重启日志 `Restored lastLsn` + `Snapshot phase already completed`（**不重扫全量**）；之前已提交事件不重发（重复事件为 at-least-once 允许的幂等重放，下游按 PK upsert 收敛）。
- 验证：源表行数 vs Kafka `totalRowsDecoded` 对账。

### 5.10 单实例锁

- 操作：job 运行中，再启动第二个 job 实例（同一配置）。
- 预期：第二个实例启动失败，日志 `Could not acquire single-instance app lock`。

### 5.11 事务缓冲溢出（fail-fast，可选）

- 操作：单事务大批量写入（如循环插入 5 万行且不提交），配置 `maxEventsPerTransaction` 调小触发。
- 预期：job 抛 `transaction buffer overflow` 类异常并停止（防未提交数据泄漏），metric `transactionBufferOverflow` 计数。

## 6. 对账方法

源表行数 vs 事件数：

```sql
-- 源表行数
SELECT COUNT(*) FROM dbo.biz_orders;
```

Kafka 侧：topic 内 `op=c` 消息数 ≈ 源表行数 + 期间 DELETE 数（latest-state 收敛后，最终行数 = 快照行 + INSERT - DELETE 事件数）。Web UI metrics `mssql.fnDblog.totalRowsDecoded` 为累计解码行数。

## 7. 常见问题排查

| 现象 | 原因 | 处理 |
|---|---|---|
| `InaccessibleObjectException`（Kryo/chill） | `java -jar` 直跑缺 `--add-opens` | 启动命令必须带 `--add-opens java.base/java.util=ALL-UNNAMED` 等 8 项（见第 3 节） |
| `Failed to create directory for shared state` | checkpoint 挂载目录无写权限 | `sudo chmod 777 /tmp/mssql-log-sync-checkpoints` |
| Kafka producer `socket connection setup timeout` | advertised.listeners 与容器实际 IP 不符 | 修正 `server.properties` 的 `advertised.listeners`；本地演示可加 `sudo ip addr add <旧IP>/32 dev lo` |
| 重启后重扫全量快照 | 未传 checkpoint 恢复参数 | 启动命令用第 3 节的 `CHK=$(ls -dt .../chk-*)` 自动恢复 |
| Web UI 端口随机 | MiniCluster 直跑不读 flink-conf | 启动加 `-Dweb.port=8081`（代码已支持） |
| `TRUNCATE TABLE committed` 任务失败 | 默认 `onTruncate=fail` 保护 | 对账下游后恢复；或配置 `onTruncate: skip` 显式接受 |
| 事件里 rowversion 列为 `<skip:unsupported_type:timestamp>` | 设计行为（占位不破坏布局） | 需要版本号请上游另建 int/bigint 列 |
| 多 bit 列数据错乱 | 旧版本未打包 bit（已修复） | 用最新镜像重建后重跑快照 |

## 8. 相关文件

- 测试表 DDL：`scripts/init-20-biz-tables.sql`
- 随机数据生成：`scripts/gen-biz-data.sql`
- 解析器发现与状态：`docs/parser-findings.md`
- 运行说明与已知限制：`README.md`
