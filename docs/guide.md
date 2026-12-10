# mssql-log-sync User Guide

**English** | [简体中文](guide.zh-CN.md)

Everything an operator needs: what the tool does, how to deploy it, how to configure it,
how to verify it, and what to do when something breaks.

---

## 1. What This Is

`mssql-log-sync` is a Flink job. It reads data changes from the **SQL Server transaction log**
(`sys.fn_dblog()`), decodes them into INSERT / UPDATE / DELETE events, and writes them to a
downstream sink (Console / Kafka / Doris).

It exists for a specific situation:

- The source database **cannot** enable native SQL Server CDC (no willingness to change primary
  configuration, no capture/cleanup jobs).
- The job **cannot** connect to the primary directly — only to an **Always On readable secondary**.
- The downstream is a warehouse or lakehouse that needs source tables to stay converged to the
  latest state, and can tolerate a small delay.

```
SQL Server (Always On readable secondary)
        │  sys.fn_dblog()
        ▼
   FnDblogSource  ──►  EnrichOperator  ──►  Sink
   (LSN cursor +          (fetch current        (Console / Kafka /
    commit filtering)      row by primary key)   Doris Stream Load)
```

## 2. Synchronization Semantics (read this first)

**This is latest-state synchronization. It is not strict CDC, and it is not database replication.**

| Dimension | Contract |
|---|---|
| Transaction atomicity | Only **committed** transactions produce events. Full and savepoint rollbacks are fully suppressed; uncommitted data never reaches a sink. |
| Convergence | Downstream applies primary-key upsert / merge and converges to the latest committed source rows. **Intermediate states may be collapsed.** |
| UPDATE values | Reading the *current* row instead of the row *at event time* is allowed. Therefore this is not an audit trail and not a strict before/after record. |
| Event ordering | Ordered per table and primary key where practical. No ordering guarantee across unrelated keys. |
| DELETE payload | Contains at least the primary key. Default is `pk-only`; full-row is configurable. |
| Tables without a primary key | Rejected at startup for upsert/delete synchronization. |
| Unsupported table shapes | Must be configured out or fail fast. The job never silently produces wrong rows. |

> If your use case needs strict event ordering, complete before/after images, or audit
> traceability, use native SQL Server CDC or another CDC product.

## 3. Capabilities and Limits

### 3.1 Supported tables

- Heap tables and clustered-index tables
- ROW and PAGE compression
- Tables containing SPARSE columns or a COLUMN_SET
- Tables with a primary key (required for any sync target)

### 3.2 Supported data types

```
bit / tinyint / smallint / int / bigint
decimal / numeric / money / smallmoney / float / real
date / time / datetime / smalldatetime / datetime2 / datetimeoffset
uniqueidentifier
char / nchar / varchar / nvarchar / binary / varbinary (non-max)
```

Notes:

- **bit columns**: multiple bit columns are byte-packed; decoding is correct, so tables with
  several bit columns synchronize normally.
- **char / varchar**: handled as single-byte encoding. For non-Latin1 data use `nchar / nvarchar`.
- **nchar / nvarchar**: decoded as UTF-16LE; non-ASCII text including CJK is correct.
- **rowversion / timestamp**: occupies its physical slot correctly (later columns are not
  shifted); the value is emitted as the `<skip:unsupported_type:timestamp>` placeholder.
  If you need a version number, add an int/bigint column upstream.

### 3.3 Unsupported / partially supported

| Item | Behavior |
|---|---|
| `varchar(max)` / `nvarchar(max)` / LOB content | The log carries only a pointer; emitted as `<skip:max_or_lob>`. Real values come from UPDATE enrichment (current-row read). |
| Row-overflow values | Emitted as `<skip:row-overflow>` |
| Computed columns | Emitted as `<skip:computed>` |
| COLUMN_SET XML value | Does not exist in the physical log; emitted as `<skip:column_set>` |
| Standalone `time` / `xml` / `sql_variant` columns | Not supported; emitted as placeholders |
| Tables without a primary key | Startup fail-fast |
| Columnstore indexes | Not supported |

> Every unsupported column is emitted as a `<skip:reason>` placeholder. Adjacent columns still
> decode correctly, and the job never silently produces a wrong row.

## 4. Quick Start

### 4.1 Database-side preparation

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

Notes:

- On some versions `sys.fn_dblog` additionally requires `db_owner` or `sysadmin`. If the grants
  above are insufficient, verify with a high-privilege account first, then narrow down.
- In an Always On environment the JDBC URL **must** include `applicationIntent=ReadOnly` so the
  connection lands on the **readable secondary**, not the primary.

### 4.2 Build

```bash
mvn -DskipTests package
# => target/mssql-log-analysis-job-1.0.0-SNAPSHOT.jar
```

Or build the image directly (based on `flink:1.20.5`; the job jar is baked in at
`/opt/flink/usrlib/`):

```bash
docker build -t mssql-log-sync:1.20.5 .
```

### 4.3 Minimal configuration

```yaml
source:
  jdbcUrl: "jdbc:sqlserver://replica-host:1433;databaseName=MyDb;applicationIntent=ReadOnly;encrypt=true;trustServerCertificate=true"
  username: "log_reader"
  password: "<PASSWORD>"
  tables: [dbo.Orders]          # also accepts dbo.Order* / dbo.*

sink:
  type: console                 # console | kafka | doris

flink:
  checkpointStorageDir: "file:///var/lib/mssql-log-sync/checkpoints"
```

The full template is [`src/main/resources/application.yaml`](../src/main/resources/application.yaml).
Keep local secrets in `application-local.yaml`, which is git-ignored.

### 4.4 Running

**Flink Standalone / K8s / YARN (recommended for production)**

```bash
flink run -c com.neuf.mssqllogsync.MsSqlLogAnalysisJob \
    target/mssql-log-analysis-job-1.0.0-SNAPSHOT.jar \
    /etc/mssql-log-sync/application.yaml
```

**Docker / direct JVM launch**

Running a MiniCluster via `java -jar` or `java -cp` **requires** the `--add-opens` flags below.
Flink 1.20's chill/Kryo serializers need reflective access to `java.base` internals on Java 9+;
without them, events crossing a `keyBy` shuffle throw `InaccessibleObjectException`. The official
`flink` launcher script supplies these flags itself, so `flink run` does not need them.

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

The Web UI is then at `http://localhost:8081` (job graph / checkpoints / metrics).

## 5. Configuration Reference

### 5.1 source

| Key | Default | Description |
|---|---|---|
| `jdbcUrl` | — | Replica connection string; must include `applicationIntent=ReadOnly` |
| `username` / `password` | — | Log-reading account |
| `pollIntervalMs` | 2000 | Poll interval when no new log records are available |
| `batchSize` | 1000 | Upper bound on a single `fn_dblog` fetch |
| `startLsn` | null | null = start from the current max LSN (only changes after startup are synchronized) |
| `tables` | — | Exact `schema.table`, or `schema.prefix*` / `schema.*` wildcards |
| `onTruncate` | `fail` | Behavior on a committed `TRUNCATE TABLE`: `fail` / `skip` |
| `singleInstance` | `true` | Acquires a SQL Server application lock at startup so two jobs cannot read the same log and corrupt each other's LSN cursor |

**Adding a table**: append to `tables` or widen the wildcard, then **restart to take effect**.
A restart does not lose the sync position — the checkpoint stores only `lastLsn` and the
transaction buffer, not the table set. A newly added table starts from the current sync position;
**historical rows are not backfilled**.

### 5.2 source.output — UPDATE / DELETE payload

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

SQL Server logs only the **changed byte slice** of an UPDATE. The slice carries no offset table
for variable-length columns, so pure direct decoding cannot attribute a change to `nvarchar`,
`varchar`, or `decimal` columns. Three strategies:

| Mode | Behavior | Cost |
|---|---|---|
| `full-image` | Every UPDATE fetches the current row by primary key and emits a complete before/after | One source query per UPDATE |
| `changed-only` + `autoEnrichVarColumns: true` (default) | Fixed-length columns decode directly; **tables containing variable-length columns** upgrade to a fetch automatically | Only variable-length tables trigger queries |
| `changed-only` + `autoEnrichVarColumns: false` | Pure direct decoding; variable-length columns marked partial or dropped | No fetch at all; columns may be missing |

The defaults are recommended. If a slice's coverage is insufficient to rebuild some fixed-length
columns (for example, part of a `decimal` lies outside the slice), that UPDATE is **forced** to
upgrade to a fetch rather than silently dropping the column.

`onFetchError` governs what happens when the fetch fails (the primary-key row no longer exists,
or the query errors): `fail` defers to the Flink restart strategy, `skip` counts and drops that
UPDATE (a subsequent DELETE event represents the final state).

### 5.3 Full snapshot (bootstrap)

The log can only synchronize changes made **after** startup. A first deployment needs the
existing rows flattened first:

```yaml
source:
  snapshot:
    enabled: true
    batchSize: 10000         # SELECT TOP n per batch
    pauseMs: 0               # pause between batches, to throttle the replica
```

Execution flow:

1. Before scanning starts, read the current max LSN as the anchor and persist it atomically into
   the checkpoint together with the scan cursor.
2. Scan each table in **primary-key order**, in slices. Every row is emitted as an `op=INSERT`
   event with `source.snapshot="true"` through the same pipeline.
3. After all tables are scanned, replay the changes that happened during the snapshot starting
   from the anchor LSN. The overlap converges idempotently through downstream primary-key upsert.
4. On completion a `done` marker is persisted; a later restart goes straight to the log phase and
   **does not rescan**.

Notes:

- **Every configured table must have a primary key**, otherwise startup fail-fast.
- The snapshot is a **full sequential scan of the replica**; large tables are heavy. Schedule off-peak.
- The snapshot phase runs serially inside the source (parallelism 1); throughput is bounded by
  single-threaded queries and the inter-batch pause.
- Enabling the snapshot on an existing incremental job replays everything once (idempotent, no
  bad data), but consumes one full table-scan pass.
- Snapshot events use the same envelope as ordinary INSERTs; only `source.snapshot` differs.

### 5.4 Sinks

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
    producerProps: {}        # extra producer properties, e.g. acks / compression.type
```

With `semantic: exactly-once`, `transactionalIdPrefix` must be globally unique.

**Doris**

```yaml
sink:
  type: doris
  doris:
    fenodes: "fe1:8030,fe2:8030"
    tableIdentifier: "ods.orders"   # single-table mode
    multiTable: false               # true = route by {targetDatabase}.{event.table}
    labelPrefix: mssql-log-sync
    enable2pc: true
    enableDelete: true
    schemaSync:
      enabled: false
      ignoreFailures: true
      alterExistingTypes: false
```

- The target table **must** be a Unique Key model, or upsert / delete semantics do not hold.
- `multiTable: false` with multiple source tables fails fast at startup to prevent cross-table writes.
- `schemaSync` is best-effort: target-side DDL failures (such as narrowing a type) are logged by
  default and do not stop the job.

### 5.5 flink

| Key | Default | Description |
|---|---|---|
| `checkpointIntervalMs` | 10000 | How often the LSN cursor is persisted |
| `checkpointStorageDir` | empty | **Required in production.** Empty means in-memory only; a JobManager restart then resumes from the current max LSN and silently misses data |
| `savepointDir` | empty | Savepoint directory |
| `parallelism` | 1 | Does not affect the source (fixed at 1) |
| `enrichParallelism` | 1 | Raise when fetch becomes the bottleneck |
| `sinkParallelism` | 1 | Raise when the sink becomes the bottleneck |
| `keyBy` | `table` | `table` = per-table ordering; `pk` = shard by primary key so a single large table can span subtasks |
| `restartStrategy` | `fixed-delay` | `none` / `fixed-delay` / `exponential-delay` |
| `restartAttempts` | 2147483647 | With fixed-delay this means "restart forever" |
| `restartDelayMs` | 5000 | Delay between restarts |

**Parallelism shape**: source fixed at 1 (`fn_dblog` is a database-level log and cannot be
parallelized) → `keyBy` splits → EnrichOperator `p=M` → Sink `p=N`. Ordered within a table,
parallel across tables.

**Two layers of fault tolerance**: a JDBC-call-level `BackoffPolicy` (exponential backoff with
jitter, absorbing transient failures) beneath Flink's task-level restart strategy.

```yaml
source:
  retry:
    maxAttempts: 5
    initialDelayMs: 1000
    maxDelayMs: 30000
    backoffMultiplier: 2.0
    jitterRatio: 0.2
```

**Transaction buffer guard**: commit filtering buffers row events until COMMIT. Exceeding the
guard fails the job fast so uncommitted data is never emitted.

```yaml
source:
  transactionBuffer:
    maxActiveTransactions: 1000
    maxEventsPerTransaction: 10000
```

For very large transactions (tens of thousands of rows in one transaction, or long-running
transactions) raise these limits, otherwise the protective failure triggers.

## 6. Output Format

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

`op` values: `c` (INSERT / snapshot), `u` (UPDATE), `d` (DELETE).

An UPDATE under `full-image`:

```json
{
  "op": "UPDATE",
  "schema": "dbo", "table": "Orders",
  "lsn": "00000028:000001f1:0002",
  "before": {"Id": 1001, "Amount": 12.34, "Status": "NEW"},
  "after":  {"Id": 1001, "Amount": 12.34, "Status": "PAID"}
}
```

Under `changed-only`, an UPDATE that was not enriched carries a partial image assembled from the
changed columns. **Known primary-key columns are merged in automatically** (a PK value inside the
changed slice wins), so a consumer can build the upsert key straight from the envelope.

### 6.2 Consumer contract

- Upsert by `(table, primaryKey)`; delete by primary key.
- Events are replay-safe: the connector is at-least-once, so duplicates converge under
  primary-key upsert.
- For explicit deduplication use `lsn` plus the event sequence as the idempotency key.

## 7. Operations

### 7.1 Metrics

Collected through the Flink Web UI / a Prometheus reporter / JMX. A Prometheus configuration
snippet is in [`conf/flink-conf-prometheus.yaml`](../conf/flink-conf-prometheus.yaml).

**`mssql.fnDblog.*` (Source)**

| Name | Type | Description |
|---|---|---|
| `insertRows` / `deleteRows` | Counter | INSERT / DELETE rows decoded successfully |
| `updateRowsDecoded` | Counter | UPDATEs decoded completely at column level |
| `updateRowsRaw` | Counter | UPDATEs decoded as partial/raw |
| `updateRowsPartialEmitted` | Counter | Partial events emitted and awaiting enrichment |
| `modifyColumnsRaw` | Counter | `LOP_MODIFY_COLUMNS` pass-throughs |
| `undecodable` | Counter | Log rows that could not become events |
| `totalRowsDecoded` | Counter | Cumulative decoded rows (for reconciling against source counts) |
| `committedTransactions` / `abortedTransactions` | Counter | Committed / discarded transactions |
| `transactionBufferOverflow` | Counter | Times the transaction buffer guard tripped |
| `connectionRetries` | Counter | Backoff retries |
| `lastLsn` | Gauge | Most recently advanced LSN cursor |
| `lastFetchLatencyMs` / `lastBatchSize` | Gauge | Last fetch duration and batch size |
| `endToEndLatencyMs` | Gauge | Commit → sink latency; `-1` means unknown |
| `sourceBatchFull` | Gauge | 1 = backlog remains, 0 = caught up |
| `activeTransactions` / `bufferedTransactionEvents` | Gauge | Active transactions / buffered events |
| `oldestActiveTransactionAgeMs` | Gauge | Age of the oldest uncommitted transaction, for long-transaction alerting |

**`mssql.enrich.*` (EnrichOperator)**

| Name | Description |
|---|---|
| `enrichedRows` | Successful fetch-and-complete operations |
| `enrichFail` | Failed fetches (missing PK row / exception) |
| `passThrough` | Events that needed no fetch |
| `connectionRetries` | Backoff retries on the fetch path |

**`mssql.sink.kafka.*` / `mssql.sink.doris.*`**

| Name | Description |
|---|---|
| `serializedRows` | Rows serialized successfully |
| `serializeErrors` | Serialization failures |

Suggested alerts: `endToEndLatencyMs`, `sourceBatchFull`, `activeTransactions`, `enrichFail`,
`oldestActiveTransactionAgeMs`.

### 7.2 Reconciliation

- **Row counts**: source `COUNT(*)` against `totalRowsDecoded` in the Web UI. Note the latter is
  cumulative and includes historical changes.
- **Content**: sample primary-key rows in the source against the latest downstream event.
- During snapshot/incremental overlap events may repeat; this is the idempotent replay allowed by
  at-least-once delivery.

### 7.3 Known behavior (not defects)

| Scenario | Behavior |
|---|---|
| **Primary-key update** | SQL Server physically writes a DELETE plus an INSERT. Both are emitted as-is. Downstream primary-key upsert handles this safely. |
| **MERGE** | Expanded into the underlying INSERT / UPDATE / DELETE, one event each. |
| **Trigger side effects** | Rows written by AFTER triggers into derived tables are emitted as normal events, committed in the same transaction. |
| **Foreign-key cascade delete** | Emitted as an independent DELETE event on the child table. |
| **`TRUNCATE TABLE`** | Produces no per-row DELETE records (extents are released), so downstream would keep the removed rows. Detected and failed fast by default (`onTruncate=fail`); operators reconcile downstream and rerun the snapshot. `skip` explicitly accepts the inconsistency. |
| **`sp_rename`** | Does not trigger a metadata refresh; the `schema/table` fields keep the old name. Sinks that route by table name must handle the rename themselves. |
| **DDL changes** | `ADD/DROP/ALTER COLUMN` and index builds trigger an automatic metadata refresh; no restart needed. DDL itself is not sent to the DML sink — downstream schema migration is external. |
| **Strict config validation** | An unknown or misspelled YAML key at any nesting level fails at startup with the class name and line, rather than silently falling back to a default. |
| **rowversion columns** | Emitted as the `<skip:unsupported_type:timestamp>` placeholder. |

## 8. Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| `InaccessibleObjectException` (Kryo / chill) | Direct `java -jar` / `java -cp` launch missing `--add-opens` | Launch with the eight flags in section 4.4; production `flink run` avoids this entirely |
| `Failed to create directory for shared state` | Checkpoint directory is not writable | Grant write access (e.g. `chmod 777 /tmp/mssql-log-sync-checkpoints`) |
| Kafka producer `socket connection setup timeout` | `advertised.listeners` does not match the actual container address | Fix the broker's `advertised.listeners` |
| Full snapshot rescanned after restart | Not restored from a checkpoint | Use `flink run -s <savepoint>` in production; confirm `checkpointStorageDir` is set and readable |
| Web UI port is random | MiniCluster launched directly does not read flink-conf | Add `-Dweb.port=8081` at launch |
| Job keeps failing on `TRUNCATE TABLE committed` | `onTruncate=fail` (the default guard) | Reconcile downstream and rerun the snapshot, or explicitly set `onTruncate: skip` |
| `transaction buffer overflow` | Rows in one transaction, or concurrent transactions, exceed the guard | Raise the `transactionBuffer` limits, or split the large transaction |
| `Could not acquire single-instance app lock` | Another instance is already running | Stop the old instance, or check for a leftover process |
| Startup fails on a table without a primary key | Snapshot / upsert require a PK | Add a primary key, or remove the table from `tables` |
| Many `<skip:...>` placeholders in events | Unsupported columns were hit | Check section 3.3; use UPDATE enrichment for real values, or change the column type |
| `fn_dblog` permission denied | Account lacks rights | Grant `VIEW SERVER STATE` / `VIEW DATABASE STATE`, and `db_owner` if needed |

## 9. Deployment Checklist

- [ ] `checkpointStorageDir` points at persistent storage (`file://`, `hdfs://`, `s3://`), not memory
- [ ] `restartStrategy=fixed-delay` with a sufficiently large `restartAttempts`
- [ ] The JDBC URL includes `applicationIntent=ReadOnly` and really lands on the readable secondary
- [ ] `singleInstance=true`, so multiple instances cannot fight over one LSN cursor
- [ ] Every target table has a primary key
- [ ] The downstream table is a Unique Key model, or upserts by primary key
- [ ] Alerts cover `endToEndLatencyMs`, `activeTransactions`, `enrichFail`
- [ ] The config file has no leftover unknown keys (strict validation fails at startup)
- [ ] The single-instance app lock and the read-only replica connection are confirmed in a
      pre-production environment (verify actual Always On secondary behavior for your version)

## 10. Related Files

| Path | Description |
|---|---|
| [`src/main/resources/application.yaml`](../src/main/resources/application.yaml) | Full configuration template |
| [`conf/flink-conf-prometheus.yaml`](../conf/flink-conf-prometheus.yaml) | Prometheus reporter snippet |
| [`scripts/init-20-biz-tables.sql`](../scripts/init-20-biz-tables.sql) | 20 business tables for verification |
| [`scripts/gen-biz-data.sql`](../scripts/gen-biz-data.sql) | Random data generator |
| [`README.md`](../README.md) | Project overview and quick start |
| `LICENSE` | Apache License 2.0 |

## 11. License

[Apache License 2.0](../LICENSE), matching Apache Flink.
