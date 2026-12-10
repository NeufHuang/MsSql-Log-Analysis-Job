# AGENTS.md

This file provides guidance for AI coding agents working in this repository.

## Project Overview

`mssql-log-sync` is a Java 11 / Apache Flink 1.20 job that reads SQL Server transaction log records via `sys.fn_dblog()` and emits CDC-like `INSERT` / `UPDATE` / `DELETE` events to Console, Kafka, or Doris.

**Primary use case:** SQL Server 2019/2022 Always On readable secondary where native SQL Server CDC cannot be enabled and the job cannot connect directly to the primary. The tool acts as a **log-based latest-state synchronization agent** for data-warehouse / lakehouse targets under high data volume and high update frequency. It is intended to keep downstream datasets converged to the latest committed source rows, not to provide replication-grade strict CDC semantics.

## Tech Stack

- Java 11
- Maven
- Apache Flink 1.20.5
- SQL Server JDBC driver `mssql-jdbc 12.6.1.jre11`
- Jackson / SnakeYAML / Log4j2
- Optional sinks: Console, Kafka, Doris Stream Load

## Key Architecture

Main packages:

- `com.neuf.mssqllogsync.MsSqlLogAnalysisJob` — Flink job entrypoint; wires source → enrich → sink.
- `config/` — YAML config loading and `SyncConfig` model.
- `meta/` — table/column metadata, PK detection, schema cache.
- `source/` — `fn_dblog` polling, LSN cursor/checkpointing, PK extraction, lazy row fetch/enrichment.
- `decode/` — raw SQL Server row/log payload decoding.
- `event/` — CDC event model.
- `sink/` — console, Kafka, Doris, and serializers.
- `tool/` — diagnostic/manual helper tools.

Important implementation notes:

- `FnDblogSource` parallelism is effectively 1 because `fn_dblog` is database-level; **record order is preserved per database**.
- `EnrichOperator` does lazy PK-based row fetch for `UPDATE` full-image mode.
- `delete.mode: pk-only` intentionally emits only primary key fields for DELETE unless configured otherwise.
- Flink source state persists the last processed LSN via checkpoint/savepoint. Recovery resumes from the stored LSN.

## Commands

Use the local Java/Maven toolchain available on this machine when present:

```bash
export JAVA_HOME=/home/neuf/openjdk-11
export PATH=/home/neuf/maven/bin:$JAVA_HOME/bin:$PATH
```

Build:

```bash
mvn -DskipTests package
```

Run local jar with external config (`java -jar` 直跑 MiniCluster 必须带 `--add-opens`，
Flink chill/Kryo 在 Java 9+ 需要反射访问 java.base；`flink run` 方式由官方脚本自带):

```bash
java --add-opens java.base/java.util=ALL-UNNAMED \
  --add-opens java.base/java.lang=ALL-UNNAMED \
  --add-opens java.base/java.lang.invoke=ALL-UNNAMED \
  --add-opens java.base/java.lang.reflect=ALL-UNNAMED \
  --add-opens java.base/java.io=ALL-UNNAMED \
  --add-opens java.base/java.net=ALL-UNNAMED \
  --add-opens java.base/java.nio=ALL-UNNAMED \
  --add-opens java.base/sun.nio.ch=ALL-UNNAMED \
  -Dmssql.log.sync.parentFirst=true \
  -jar target/mssql-log-analysis-job-1.0.0-SNAPSHOT.jar \
  /path/to/application.yaml
```

Run with Flink:

```bash
flink run -c com.neuf.mssqllogsync.MsSqlLogAnalysisJob \
  target/mssql-log-analysis-job-1.0.0-SNAPSHOT.jar \
  /etc/mssql-log-sync/application.yaml
```

Tests:

```bash
mvn test
```

Unit tests cover decoders, type codecs, transaction tracker, enrich operator, serializers, topic routing, Doris schema sync, snapshot bootstrap and config parsing (171 tests, all green). Runtime evidence against real SQL Server goes to `/tmp/test-output/`, which is git-ignored; `docs/` holds only the user-facing manual (`docs/guide.md`).

## Configuration and Secrets

Template config: `src/main/resources/application.yaml`.

Local secret config: `src/main/resources/application-local.yaml` is git-ignored and excluded from the shaded jar.

Never commit real JDBC URLs, usernames, passwords, tokens, connection strings, or environment files.

In reports, always replace secrets with [REDACTED].

Test configs may exist outside the repo, e.g. `/tmp/mssql-log-sync-test*.yaml`; treat them as sensitive and do not print credentials.

## Data Warehouse Synchronization Contract (Critical)
This project targets high-volume / high-update-frequency data-warehouse synchronization when direct access to the SQL Server primary is unavailable. It is **not** a strict database-replication or event-time CDC implementation; strict CDC semantics are left to official SQL Server CDC or similar products.

The primary contract is latest-state synchronization:

Transaction atomicity: Only committed transactions produce events. Rollbacks (full or to savepoint) must be completely suppressed. Uncommitted data must never leak to sinks.

Latest-state upsert semantics: Downstream sinks are expected to converge to the latest committed row set, typically via primary-key upsert/merge. Intermediate UPDATE states may be collapsed, and `UPDATE` full-image enrichment may read the current row image rather than the event-time after image. Do not use this mode for audit trails, replication, or business logic requiring exact before/after transitions.

Event ordering: Preserve order per table+primary key as much as practical for deterministic upsert/delete application. Reordering is acceptable only across unrelated keys.

Delete semantics: DELETE events must contain at least the primary key. In pk-only mode, only PK fields are emitted. For data-warehouse targets, sinks should either hard-delete by key or apply a documented soft-delete marker.

No-PK tables: Unsafe for latest-state UPSERT/DELETE. Require primary keys by default for synchronization targets, or explicitly route no-PK tables to append-only/raw/dead-letter modes with documented semantics.

Raw/partial UPDATE handling: Raw physical UPDATE fragments with `before=null` and `after=null` must not be emitted as normal warehouse CDC events. In latest-state mode, if lazy enrichment cannot fetch the current row (for example because a later DELETE already removed it), skip/dead-letter/fail-fast the UPDATE and rely on the DELETE event to represent the final dataset state.

Schema evolution: DDL changes (ALTER TABLE ADD/DROP COLUMN, etc.) must either trigger a controlled failure or refresh schema cache. Partial or silently incorrect latest-state rows are unacceptable. DDL itself is not emitted as a normal DML change event in the current sink contract; downstream warehouse schema migration is handled by external tooling or a future dedicated schema-change/control channel. Doris schema synchronization, when enabled, is best-effort: narrowing/incompatible target DDL failures may be logged and ignored so the Flink job continues.

Large objects & unsupported columns: LOB, rowversion, computed, sparse, and column_set columns can corrupt binary decoding alignment. They must be explicitly handled: skipped, replaced with placeholders, fetched through a documented fallback, or routed to dead-letter output — never allowed to corrupt adjacent column values.

Physical artifacts: fn_dblog may contain records for index modifications, allocation changes, and system transactions. These must be filtered out early and never emitted as warehouse change events.

Idempotent output: Sinks (especially Kafka and Doris) should receive events that can be safely replayed. Use primary-key upsert/delete semantics and event identifiers such as LSN + sequence where needed for deduplication.

## Current Parser Findings / Repair Context

Parser correctness issues known to remain open are listed below with their current status.
The user-facing manual lives at `docs/guide.md`; parser internals are documented in code comments
next to the decoder logic they describe.

### Highest priority known issues:

Rolled-back operations are emitted as committed CDC events, including full rollback and savepoint rollback. → Violates constraint #1.
→ **Fixed (2026-06-16+) + Docker verified (2026-08-12)**: TransactionTracker buffers row events by transaction and emits only on commit/prep; full abort and savepoint rollback drop buffered events. Covered by TransactionTrackerTest + SQL Server 2019 Docker replay (transaction 0000:0000033e: `Dropped 2 buffered event(s) for savepoint compensation`, only committed 616160/616162 emitted, rolled-back 616161/616163 suppressed). Savepoint detection uses LCX_MARK_AS_GHOST compensation heuristics — validated on this SQL Server 2019 shape; exotic versions/log shapes may still need revalidation.

UPDATE full-image enrichment reads the current row after later updates/deletes, so events can collapse to final state or downgrade to raw partial records. → Violates constraint #3.
→ **Accepted for latest-state contract**: current-row lazy fetch is the documented warehouse behavior for PK-upsert sinks; missing-row UPDATEs are skipped (counted) instead of downgraded to raw-only CDC. onFetchError=fail|skip selects fetch-failure policy. Not suitable for strict CDC/audit.

Raw partial UPDATE records can be emitted as normal CDC events with before=null, after=null, or primaryKey=null.
→ **Fixed**: source fallbacks suppress undecodable LOP_MODIFY_ROW / LOP_MODIFY_COLUMNS (counted as undecodable); EnrichOperator skips missing-row UPDATEs. No structured dead-letter stream yet — skipped events are only observable via metrics/logs.

Unsupported columns can corrupt direct row decode alignment: LOB/max, computed, rowversion, sparse, column_set.
→ **Partially fixed**: unsupported in-row variable slots are kept in VarOffsetArray and 0x8000 complex-offset flags are masked; unit-tested. Other physical layouts (row-overflow, sparse, column_set) still need integration coverage.

SQL Server type decoding has confirmed bugs for money, datetime, smalldatetime, plus bit NULL and datetime2 enrichment precision/timezone issues.
→ **Partially fixed**: money/smalldatetime/datetime decoders unit-tested against observed byte layouts; bit NULL honored via null bitmap. datetime2 enrichment precision/timezone and direct/enrichment serialization consistency remain open.

Schema drift is not handled; metadata cache does not refresh after DDL such as ALTER TABLE ADD COLUMN.
→ **Fixed**: DDL transaction-name detection proactively refreshes configured table metadata on DDL commit; NCol mismatch triggers reactive reload via SchemaDriftException; JdbcRowFetcher statement cache invalidated. Verified live (baseId=939390/949490/969690).

Direct decode and lazy enrichment have inconsistent output contracts for unsupported/special columns.
→ **Fixed (2026-09-28)**: unified `<skip:reason>` placeholder across direct decode / enrichment / snapshot; TypeCodec.decode now fails fast if called for an unsupported column (callers must check isSupported first), and PkExtractor refuses to build placeholder-valued keys.

No-PK table UPDATE/upsert semantics are unsafe.
→ **Mitigated**: no-PK UPDATEs cannot be enriched and are not emitted as normal CDC; MetaLoader skips non-heap/clustered tables. Append-only/raw/dead-letter mode for no-PK tables is not implemented — document explicitly before use.

Changed-only UPDATE envelopes lacked PK columns (consumers could not rebuild the upsert key from `after`).
→ **Fixed (2026-09-28)**: DebeziumJsonSerializer merges known PK columns into synthesized changed-only before/after maps (PK values inside the decoded slice win); ChangeEventDorisSerializer likewise emits PK + changed-column new values for changed-only UPDATE upserts instead of an empty row, and copies row maps before appending the delete sign. Unit-tested (DebeziumJsonSerializerTest, ChangeEventDorisSerializerTest).

### Preferred repair order (aligned with synchronization constraints):

Transaction filtering: buffer/correlate transaction records and emit only committed row changes; handle savepoint rollback. → Done (unit + SQL Server 2019 Docker verified); compensation heuristic validated on this version.

UPDATE semantics: stop treating current-row lazy fetch as event-time truth. → Documented as latest-state contract; missing-row UPDATEs skipped, fetch failures fail-fast or skip via onFetchError.

Raw partial event routing: do not emit malformed raw fragments as normal CDC. → Done; skipped events counted, dead-letter stream still future work.

Row decoder alignment: unsupported columns must not corrupt supported decoded columns. → Done for in-row variable slots; broader physical layouts pending.

Type codecs: fix money, datetime, smalldatetime, bit NULL, datetime2 serialization policy. → money/datetime/smalldatetime/bit NULL done; datetime2 consistency open.

Metadata/schema drift: refresh metadata or fail clearly on unsupported DDL. → Done (proactive + reactive, live verified).

Output contract: define consistent behavior for unsupported/computed/rowversion/sparse/LOB fields. → Done (2026-09-28): single `<skip:reason>` placeholder across direct decode / enrichment / snapshot; TypeCodec fails fast on mis-wiring; binary/XML/LOB value-level serialization policy still open.

Document physical semantics: MERGE expansion, trigger side effects, FK cascades, PK update as DELETE+INSERT, pk-only DELETE. → Open (P2).

## Testing Guidance

When testing SQL Server log parsing:

Capture a fresh cursor first:

```sql
SELECT MAX([Current LSN]) FROM sys.fn_dblog(NULL, NULL);
```

Configure `source.startLsn` to that value before mutating test rows.

Start the parser and wait for `Output modes resolved`.

Execute narrow test DML against dedicated test tables/IDs only.

Preserve both:

- raw logical operations, e.g. `RAW|INSERT|...` logs;
- parser JSON output and filtered event logs.

Compare by table, op, primary key, LSN/order, before/after fields, and raw warning logs.

Do not use broad DROP, TRUNCATE, or unscoped DELETE outside dedicated test tables.

### Synchronization-specific test scenarios (add these to regression suite):

- Multi-row transactions that commit, rollback, or partially rollback via savepoints.
- Sequential UPDATEs to the same row within a short window; verify before correctness.
- Large LOB columns and row-overflow data; verify alignment of subsequent columns.
- Schema change mid-sync: ADD/DROP column and ALTER type, check fail or refresh behavior.
- No-PK table operations: document expected output and ensure no silent data loss.
- High-frequency small transactions to verify latency and checkpoint overhead.

### Useful evidence pattern already used in this repo:

```text
tmp/test-output/raw-sqlserver-ops-*.log
tmp/test-output/parsed-events-json-*.log
tmp/test-output/parsed-events-filtered-*.log
tmp/test-output/flink-sync-run-*.log
tmp/test-output/flink-warnings-*.log
```

`tmp/` is git-ignored. Keep run output there; `docs/` is reserved for the user-facing manual only.

## Coding Guidelines

Keep Java source compatible with Java 11.

Prefer small, focused changes in the existing package layout.

Avoid changing sink output schemas casually; CDC consumers may rely on them.

Be explicit about physical log semantics vs business CDC semantics.

If a table shape or mode is unsupported, prefer fail-fast or explicit dead-letter/error output over silently producing misleading CDC events.

Add regression tests or deterministic helper scenarios for every parser bug fix.

Preserve per-table ordering assumptions; source is single parallelism and downstream uses keyed table routing.

Be careful with Flink checkpoint/savepoint compatibility when changing event/state classes.

When implementing transaction buffering, watch memory: set a maximum buffer time and size, and flush on commit; log rollback drops.

Ensure all Flink operators are properly checkpointed; any in-memory state that must survive failure should be stored in Flink state (RocksDB preferred for large state).

## Files That Should Usually Not Be Committed

- `target/`
- `tmp/`
- `*.class`, `*.jar`, runtime logs/checkpoints/savepoints
- `src/main/resources/application-local.yaml`
- `.env`, `.env.local`, `*.local.yaml`
- any real database credentials or connection strings

## Reporting Back

When reporting test/fix results:

Include exact files touched.

Include commands run and whether they passed.

Include evidence paths for parser runs.

Redact all secrets as [REDACTED].

Separate confirmed bugs, semantic decisions, and known/current limitations.

For synchronization fixes, explicitly state which constraint from “Data Synchronization Constraints” is addressed and how it was verified.
