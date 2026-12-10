# MsSql-Log-Analysis-Job

**English** | [简体中文](README.zh-CN.md)

Reads data changes from the **SQL Server transaction log** and emits CDC-style events downstream.

Built on **Flink 1.20 + Java 11**: polls `sys.fn_dblog()` on a **SQL Server 2019/2022 Always On
readable secondary**, decodes INSERT / UPDATE / DELETE, and writes to Console / Kafka / Doris.

> **Use case**: the source database cannot enable native SQL Server CDC (no willingness to change
> primary configuration, no capture/cleanup jobs), and the job cannot connect to the primary
> directly — only to a readable secondary. The downstream is a warehouse or lakehouse that needs
> source tables to stay converged to the latest state.

> **Positioning**: this is **latest-state synchronization**, not strict CDC and not database
> replication. Only committed transactions produce events; downstream converges by primary-key
> upsert; intermediate states may be collapsed. It is not suitable for audit trails or for logic
> that requires exact before/after transitions.

## Features

- **Read-only-secondary friendly**: `fn_dblog` queries carry an LSN lower bound + `TOP N` +
  `MAXDOP 1`; nothing is ever written to the primary.
- **Transaction atomicity**: row events are buffered per transaction and released only on COMMIT;
  full and savepoint rollbacks are fully suppressed.
- **Parallel across tables, ordered within a table**: the source stays at parallelism 1 (the log is
  database-wide); `keyBy` fans out to multiple enrichment / sink subtasks.
- **Lazy UPDATE enrichment**: when a changed slice cannot restore variable-length columns, the
  current row is fetched by primary key.
- **LSN-based resumption**: the cursor lives in Flink state; a restart resumes from
  checkpoint / savepoint without regressing or skipping.
- **Optional full snapshot**: flatten existing rows on first deployment, then hand over seamlessly
  to incremental log replay.
- **Two tiers of fault tolerance**: JDBC-call-level exponential backoff (absorbs transient
  failures) beneath Flink's task-level restart strategy.
- **Multiple sinks**: Console / Kafka (Debezium JSON) / Doris (Stream Load + 2PC).
- **Complete metrics**: source / enrich / sink coverage for Prometheus or JMX.

## Scope

**Supported**: heap and clustered-index tables, ROW/PAGE-compressed tables, tables with SPARSE
columns or a COLUMN_SET, tables with a primary key.

**Types**: `bit / tinyint / smallint / int / bigint / decimal / numeric / money / smallmoney /
float / real / date / time / datetime / smalldatetime / datetime2 / datetimeoffset /
uniqueidentifier / char / nchar / varchar / nvarchar / binary / varbinary (non-max)`

**Unsupported** (emitted as `<skip:reason>` placeholders — adjacent columns still decode correctly
and the job never silently produces a wrong row): LOB / `varchar(max)` content (the log carries
only a pointer), row-overflow values, computed columns, COLUMN_SET XML values, standalone `time` /
`xml` / `sql_variant` columns, columnstore indexes.

**Required**: every sync target table has a primary key (tables without one fail at startup).

## Quick Start

```bash
# 1. Build
mvn -DskipTests package
# => target/mssql-log-analysis-job-1.0.0-SNAPSHOT.jar

# 2. Prepare a config (full template: src/main/resources/application.yaml)
#    source.jdbcUrl must include applicationIntent=ReadOnly to land on the replica

# 3. Run
flink run -c com.neuf.mssqllogsync.MsSqlLogAnalysisJob \
    target/mssql-log-analysis-job-1.0.0-SNAPSHOT.jar \
    /etc/mssql-log-sync/application.yaml
```

Minimal configuration:

```yaml
source:
  jdbcUrl: "jdbc:sqlserver://replica-host:1433;databaseName=MyDb;applicationIntent=ReadOnly;encrypt=true;trustServerCertificate=true"
  username: "log_reader"
  password: "<PASSWORD>"
  tables: [dbo.Orders]            # dbo.Order* / dbo.* also work

sink:
  type: console                   # console | kafka | doris

flink:
  checkpointStorageDir: "file:///var/lib/mssql-log-sync/checkpoints"
```

The account needs log-reading rights:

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

> On some versions `sys.fn_dblog` additionally requires `db_owner`. In Always On environments,
> confirm the connection really lands on a **Readable Secondary**.

## Output Example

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

`op` is `c` / `u` / `d`. UPDATEs in `full-image` mode carry a complete `before` / `after`;
in `changed-only` mode the partial image has known primary-key columns merged in automatically, so
a consumer can build the upsert key straight from the envelope.

## Deployment Notes

1. **`flink.checkpointStorageDir` is required.** Left empty it stays in memory, and a JobManager
   restart resumes from the current max LSN and silently misses data.
2. **Parallelism**: the source is fixed at 1; raise `enrichParallelism` when fetching is slow and
   `sinkParallelism` when writing is the bottleneck.
3. **`source.singleInstance=true`** acquires a SQL Server application lock at startup so two
   instances cannot read the same log and corrupt each other's LSN cursor.
4. **Restart strategy**: `fixed-delay` with a large `restartAttempts`, layered on top of the
   in-source backoff.
5. **Kafka exactly-once**: `semantic=exactly-once` requires a globally unique `transactionalIdPrefix`.
6. **Doris**: the target table must be a **Unique Key model**; `enable2pc=true` with a unique
   `labelPrefix`.
7. **Direct `java -jar` / `java -cp` launches require `--add-opens`** (eight flags, see the user
   guide). `flink run` does not.

## Adding Tables

Append exact names to `source.tables`, or use `schema.prefix*` / `schema.*` wildcards to cover a
family of tables at once.

Adding a table **takes effect on restart**, and **a restart does not lose the sync position**: the
checkpoint stores only `lastLsn` and the transaction buffer, not the table set. All table metadata
is reloaded on restart and both old and new tables continue from the checkpointed `lastLsn`.
**A newly added table starts from the current position; historical rows are not backfilled**
(latest-state semantics).

To flatten existing rows, use the full snapshot:

```yaml
source:
  snapshot:
    enabled: true
    batchSize: 10000      # SELECT TOP n per batch
    pauseMs: 0            # pause between batches, to throttle the replica
```

The snapshot phase scans tables in primary-key order after capturing an anchor LSN, then replays
the log from that anchor so the overlap converges through downstream upsert. Interrupted scans
resume where they stopped, and a later restart does not rescan.

## Documentation

| Path | Content |
|---|---|
| [`docs/guide.md`](docs/guide.md) | **User guide** (English): full configuration reference, semantics, operations, troubleshooting, deployment checklist |
| [`docs/guide.zh-CN.md`](docs/guide.zh-CN.md) | The same user guide in Simplified Chinese |
| [`src/main/resources/application.yaml`](src/main/resources/application.yaml) | Full configuration template with per-key comments |
| [`conf/flink-conf-prometheus.yaml`](conf/flink-conf-prometheus.yaml) | Prometheus reporter snippet |
| [`scripts/init-20-biz-tables.sql`](scripts/init-20-biz-tables.sql) | 20 business tables for verification |
| [`scripts/gen-biz-data.sql`](scripts/gen-biz-data.sql) | Random data generator |

## License

[Apache License 2.0](LICENSE), matching Apache Flink.

## Disclaimer

This project is intended for **learning and research** into SQL Server transaction log parsing and
CDC-style synchronization.

**The author makes no warranty of correctness, completeness, or reliability.** The author accepts no
liability for any direct or indirect damage arising from use of this project, including but not
limited to production incidents, data loss, or business interruption.

**Do not use this in production.** If you choose to, you bear all risk and responsibility.
