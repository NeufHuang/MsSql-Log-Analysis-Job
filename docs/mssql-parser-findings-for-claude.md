# mssql-log-sync Parser Findings for Later Claude Fix

> **For Hermes:** When the user asks to fix these, load `claude-code-supervised-development` and supervise Claude Code. Do not expose DB credentials or connection strings; use `[REDACTED]` in reports.

**Goal:** Record parser issues found during functional SQL Server `fn_dblog` testing so they can be fixed together later.

**Project:** `/home/neuf/mssql-log-sync`
<!-- COMPREHENSIVE_REPORT_START -->

# Comprehensive Parser Test Report

> Last updated: 2026-06-16. This report consolidates all SQL Server `fn_dblog` parser testing performed so far plus the current repair status. Credentials, JDBC URLs, usernames, passwords, tokens, and connection strings are intentionally omitted and must be treated as `[REDACTED]`.

## Executive Summary

Project scope decision, 2026-06-16: this project targets **data-warehouse latest-state synchronization**, not strict event-time CDC or database replication. Official SQL Server CDC or other dedicated CDC products should be used when exact before/after transitions and every intermediate UPDATE are required. For this project, `UPDATE` lazy enrichment may represent the current/latest committed row image for primary-key upsert sinks, as long as rollback leakage and malformed raw fragments are suppressed.

The parser can emit basic `INSERT` / `UPDATE` / `DELETE` events for simple committed changes, and the expanded test matrix exposed several issues that must be interpreted against the warehouse latest-state contract.

Current repair status:

1. **Partially fixed: rolled-back operations are buffered instead of immediately emitted** — source polling now reads transaction control records, buffers row events by `Transaction ID`, emits only on commit/prep, drops full aborts, and checkpoints active transaction buffers. Savepoint rollback support is implemented by tracking `LOP_MARK_SAVEPOINT` and dropping buffered events after the marker when an abort/compensation is observed, but it still needs live SQL Server evidence because SQL Server savepoint log shapes may vary.
2. **Accepted for warehouse latest-state mode: `UPDATE` full-image enrichment reads current row state** — multiple updates can collapse to the final row, which is acceptable for primary-key upsert targets that only need the latest dataset. This remains unsuitable for strict CDC, audit trails, or replication. If the row is later deleted and enrichment cannot fetch it, the UPDATE must be skipped/dead-lettered instead of emitted as raw-only normal CDC.
3. **Partially fixed: unsupported variable columns can corrupt following variable-column decode** — metadata now keeps unsupported in-row variable slots in the row `VarOffsetArray`, and row decoding masks complex-column offset flags before calculating subsequent bounds. This is covered by unit tests for unsupported variable columns before a supported variable column. LOB/row-overflow/computed/rowversion/sparse/column_set coverage still needs integration verification.
4. **Partially fixed: SQL Server `money`, `datetime`, and `smalldatetime` direct decoders** — unit tests now cover `money`, negative `money`, `datetime`, and `smalldatetime` byte layouts matching observed evidence. `datetime2` enrichment precision/timezone and direct/enrichment serialization consistency remain open.
5. **Fixed for common ADD COLUMN / widen schema drift** — row NCol mismatch now triggers metadata reload and retry; verified post-ADD events include new column values. DDL itself is not emitted to normal DML sinks.
6. **Fixed: raw partial UPDATE fragments are no longer emitted as normal CDC events** — source fallback paths skip undecodable `LOP_MODIFY_ROW` / `LOP_MODIFY_COLUMNS` (counted as `undecodable`), and `EnrichOperator` skips missing-row UPDATEs in latest-state mode instead of downgrading to raw-only events (bulk replay `baseId=717170`: 0 raw-only, 3 logged skips). A structured dead-letter/error sink is still not implemented; skipped events are observable only via metrics/logs.

Overall conclusion: **for the warehouse latest-state contract, the first repair pass validates the most important direction: committed-only transaction filtering, direct type fixes, LOB alignment improvements, and raw-only UPDATE suppression. Remaining production blockers are unsupported-column output policy, sink-level upsert/delete idempotency, and a structured dead-letter path. Exact UPDATE event-time reconstruction is no longer a primary project goal.**

## Repair Status — 2026-06-16

### Resolved or partially resolved in the current working tree

| Finding / area | Status | Code / tests | Notes |
|---|---|---|---|
| Full transaction rollback leakage | **Partially fixed** | `FnDblogJdbcReader` includes `LOP_BEGIN_XACT`, `LOP_COMMIT_XACT`, `LOP_ABORT_XACT`, `LOP_PREP_XACT`; `FnDblogSource` buffers row events; `TransactionTrackerTest` covers commit/abort/interleaving/snapshot limits. | Events are only collected after commit/prep and abort drops buffered events. Needs live evidence with `*-more`, `*-stress`, and `*-complete` scenarios. |
| Savepoint rollback leakage | **Partially fixed / needs verification** | `TransactionTracker.markSavepoint()` / `rollbackToSavepoint()` and source handling for `LOP_MARK_SAVEPOINT`, abort-with-savepoint, and detected compensation rows. | Unit tests cover logical savepoint buffer trimming. Real `fn_dblog` savepoint patterns must be revalidated; current compensation heuristic may not cover all SQL Server versions/log shapes. |
| Raw partial `UPDATE` emitted as normal CDC | **Fixed for latest-state missing-row downgrade** | `FnDblogSource.handleModifyRow()` and `handleModifyColumns()` suppress source raw-only fallbacks; `EnrichOperator` now skips missing-current-row UPDATEs in latest-state mode instead of downgrading them to raw-only normal CDC. | Bulk replay (`baseId=717170`) after the fix emitted 0 raw-only events and logged 3 `skipping UPDATE in latest-state mode` messages for rows deleted before enrichment. A structured dead-letter/error stream is still a future enhancement. |
| `money` direct decode wrong | **Fixed at unit level** | `TypeCodec.decode("money")`; `TypeCodecTest.decodesMoneyAsLittleEndianScaledInt64()` and negative-money test. | Needs SQL Server regression run to confirm against `SyncTypeMatrix` evidence. |
| `datetime` / `smalldatetime` direct decode wrong | **Fixed at unit level** | `TypeCodec.decode("datetime")`, `TypeCodec.decode("smalldatetime")`; `TypeCodecTest` coverage. | Needs SQL Server regression run to confirm legacy date/time values in parser JSON. |
| `bit NULL` before-image decoded as `false` | **Covered by unit test / existing decoder behavior** | `RowDecoderTest.honorsNullBitmapBeforeDecodingValues()`. | Unit coverage confirms null bitmap wins over fixed-value decode for a bit column; live before-image/update evidence still needed. |
| Unsupported variable column corrupts following variable column | **Partially fixed** | `MetaLoader` counts unsupported variable slots; `RowDecoder` masks `0x8000` complex offset flags; `RowDecoderTest.unsupportedVariableColumnDoesNotCorruptFollowingVariableColumn()`. | Addresses the main LOB/max alignment class for in-row variable offset accounting. Other unsupported physical layouts remain open. |
| Transaction buffer checkpointing and safety limits | **Added** | `FnDblogSource` checkpoints `fn-dblog-transaction-buffers`; `TransactionTracker` enforces max active transactions/events per transaction. | Limits currently fail fast to avoid emitting uncommitted data. Tune/configure before production if needed. |

### Runtime verification — 2026-06-16

Local SQL Server verification was run against the real shaded Flink job and console sink. Config files contained credentials and are intentionally not printed here.

| Scenario | Evidence | Result |
|---|---|---|
| Complete/savepoint matrix, `baseId=616160` | `tmp/test-output/raw-sqlserver-ops-verify-complete.log`, `tmp/test-output/flink-sync-run-verify-complete.log`, `tmp/test-output/parsed-events-json-verify-complete.log`, `tmp/test-output/parsed-events-filtered-verify-complete.log` | **PASS for transaction filtering:** savepoint transaction emitted only committed `SyncTxEdge_616160` IDs `616160` and `616162`; rolled-back savepoint ID `616161` and full-rollback ID `616163` were absent. Source logged `Dropped 2 buffered event(s) for savepoint compensation` and `Dropped 1 buffered event(s) for aborted transaction`. No raw-only events were emitted in this scenario. |
| Bulk type/rollback matrix, `baseId=717170` | `tmp/test-output/raw-sqlserver-ops-verify-bulk.log`, `tmp/test-output/flink-sync-run-verify-bulk.log`, `tmp/test-output/parsed-events-json-verify-bulk.log`, `tmp/test-output/parsed-events-filtered-verify-bulk.log` | **PASS for direct type fixes:** direct INSERT decoded `CMoney=987654.3210`, `CDateTime=2026-06-16T12:34:56.790`, `CSmallDateTime=2026-06-16T12:35`, and `CBit=null`. **PASS for rollback filtering:** committed customer ID `717370` emitted insert/update; rolled-back ID `717371` was dropped and source logged `Dropped 2 buffered event(s) for aborted transaction`. **FAIL for raw partial suppression:** 3 raw-only `UPDATE` events were still emitted for `SyncTypeMatrix` IDs `717173..717175` after lazy enrichment found rows already deleted. |
| Edge LOB/composite/no-PK matrix, `baseId=818180` | `tmp/test-output/raw-sqlserver-ops-verify-edge.log`, `tmp/test-output/flink-sync-run-verify-edge.log`, `tmp/test-output/parsed-events-json-verify-edge.log`, `tmp/test-output/parsed-events-filtered-verify-edge.log` | **PASS for LOB alignment symptom:** direct `SyncLobEdge_818180` INSERT emitted `Normal=normal-before` with unsupported LOB/XML skip markers instead of corrupting `Normal`. **PASS for no-PK raw suppression in this scenario:** no raw-only normal CDC events were emitted; no-PK UPDATE was not emitted as a normal UPDATE. Unsupported-column output contract remains inconsistent because UPDATE enrichment still includes LOB/XML values. |

Follow-up fix verification: after changing `EnrichOperator` missing-row behavior, the same bulk evidence (`baseId=717170`) was replayed from the original start LSN with the rebuilt jar. Evidence: `tmp/test-output/flink-sync-run-verify-bulk-after-enrich-fix.log` and `tmp/test-output/parsed-events-json-verify-bulk-after-enrich-fix.log`. Result: 28 events, 0 raw-only UPDATE events, and 3 log lines of `skipping UPDATE in latest-state mode` for IDs `717173..717175` that had been deleted before enrichment.

DDL refresh verification: local SQL Server DDL replay `baseId=939390` was run with the real shaded Flink job. Evidence: `tmp/test-output/raw-sqlserver-ops-verify-ddl-refresh-2.log`, `tmp/test-output/flink-sync-run-verify-ddl-refresh-2.log`, `tmp/test-output/parsed-events-json-verify-ddl-refresh-2.log`, and `tmp/test-output/parsed-events-filtered-verify-ddl-refresh-2.log`. Result: source logged one schema refresh (`columns 4 -> 5`) after `ALTER TABLE ADD COLUMN Extra`; EnrichOperator logged one schema refresh; post-ADD INSERT/UPDATE events included `Extra=new-extra-新增列` / `Extra=backfill-extra`; job did not fail. A first replay failed because the RowFetcher prepared statement cache was stale after enrich metadata refresh; adding `JdbcRowFetcher.invalidateTable(...)` fixed it.

Proactive DDL commit refresh verification: local SQL Server DDL replay `baseId=949490` was run after adding transaction-name based DDL detection. Evidence: `tmp/test-output/raw-sqlserver-ops-verify-ddl-proactive.log`, `tmp/test-output/flink-sync-run-verify-ddl-proactive.log`, `tmp/test-output/parsed-events-json-verify-ddl-proactive.log`, and `tmp/test-output/parsed-events-filtered-verify-ddl-proactive.log`. Result: source observed 4 DDL transactions (`ALTER TABLE`, `CREATE INDEX`, `offline index build`) and completed 4 metadata refreshes; no reactive `SchemaDriftException` refresh was needed; post-ADD INSERT/UPDATE events still included `Extra`; job did not fail.

DROP/ALTER verification: local SQL Server DDL replay `baseId=969690` was run for `ALTER TABLE DROP COLUMN Extra` and `ALTER COLUMN Amount decimal(18,4)->decimal(20,4)`. Evidence: `tmp/test-output/raw-sqlserver-ops-verify-ddl-drop-alter-live.log`, `tmp/test-output/flink-sync-run-verify-ddl-drop-alter-live.log`, `tmp/test-output/parsed-events-json-verify-ddl-drop-alter-live.log`, and `tmp/test-output/parsed-events-filtered-verify-ddl-drop-alter-live.log`. Result: job did not fail; source refreshed schema from 5 to 4 columns on DROP COLUMN; EnrichOperator refreshed from 5 to 4; post-DROP INSERT/UPDATE events omitted `Extra`; ALTER precision events replayed as latest-state UPDATEs and the explicit post-ALTER update emitted `Amount=123456789012.3456`. A replay of earlier evidence after the drop initially failed because historical pre-DROP row images still had 5 physical columns while refreshed metadata had 4; this was handled by `RowDecoder.decodeAllowingTrailingExtraColumns(...)` during refresh retry, decoding known leading columns only. Operators should avoid replaying from before a DROP COLUMN with post-DROP metadata unless this compatibility fallback is acceptable.

Doris target schema sync: optional best-effort Doris FE MySQL/JDBC schema alignment was added behind `sink.doris.schemaSync`. It can issue `ADD COLUMN` for new fields and optionally attempt `MODIFY COLUMN` for existing fields (`alterExistingTypes=true`). DDL failures, including expected narrowing/incompatible type failures on Doris, are logged and ignored by default (`ignoreFailures=true`) so the Flink job continues; Stream Load still owns actual row write success/failure. Unit tests cover conservative source-value to Doris type inference.

### Still open / next repair plan

| Priority | Problem | Proposed solution |
|---|---|---|
| Accepted limitation / P1 | UPDATE full-image semantics depend on current-row lazy fetch. | Keep this as the documented warehouse latest-state behavior for primary-key upsert sinks. Do not promise event-time before/after transitions. If lazy fetch cannot find the current row, skip/dead-letter/fail-fast the UPDATE instead of emitting raw-only normal CDC. |
| P0/P1 | Savepoint rollback support is heuristic until verified against real `fn_dblog` records. | Rerun savepoint scenarios and inspect transaction control rows (`LOP_MARK_SAVEPOINT`, `LOP_ABORT_XACT`, compensation records). Adjust tracker to model nested/multiple savepoints and named savepoint rollback accurately. |
| P2 | Raw partial UPDATEs are skipped, not recoverable. | Latest-state normal sinks now avoid malformed UPDATEs. Add an optional structured dead-letter/error event path with table, LSN, transaction id, operation/context, changed-column metadata, and raw hex references for observability. |
| P1 | Schema drift after DDL | **Fixed for ADD COLUMN / widen verification:** DDL transaction-name detection proactively refreshes configured table metadata on DDL commit; NCol mismatch remains as a reactive fallback via `SchemaDriftException`; source reloads table metadata with `MetaLoader.loadTable(...)`, updates `SchemaCache.replace(...)`, retries decode, and EnrichOperator refreshes its own metadata/statement cache using the source schema count. DDL replays `baseId=939390` and `baseId=949490` emitted post-ADD `Extra` values correctly. DDL events are not emitted to normal DML sinks in this pass. |
| P1 | Unsupported column contract remains inconsistent between direct decode and enrichment. | Define one policy: skip with placeholder, omit, enrich fallback, dead-letter, or fail table startup. Apply consistently for LOB/max/xml/computed/rowversion/sparse/column_set. |
| P1 | Direct/enrichment type serialization remains inconsistent. | Normalize binary, datetime2, datetimeoffset, rowversion, XML/LOB serialization in a shared serializer/type policy; avoid JDBC timezone shifts for `datetime2`. |
| P1/P2 | No-PK UPDATE/upsert semantics unsafe. | Require PK for update/upsert sinks by default; optionally support append-only/raw mode or all-columns composite fallback with explicit documentation. |
| P2 | Physical semantics need product decision/documentation. | Document MERGE as physical changes, triggers/cascades as emitted side effects, PK update as DELETE+INSERT unless a transaction-level pair-coalescing feature is built. |

## Test Campaigns Completed

| Campaign | Base / Context | Coverage | Parser Events | Evidence Prefix |
|---|---:|---|---:|---|
| Baseline functional run | previous run | basic INSERT/UPDATE/DELETE/ROLLBACK/type checks | recorded | `tmp/test-output/*-4.log` |
| Boundary/more run | `baseId=50077`, `startLsn=00000028:00000927:0003` | Unicode/emoji, decimal negative, bit NULL, datetime2, multi-row insert/delete, PK update, rollback | 12 | `tmp/test-output/*-more.*` |
| Bulk type matrix | `baseId=70366`, `startLsn=00000028:00000934:0075` | broad SQL Server type matrix incl. money/date/time/datetime/smalldatetime/datetimeoffset/guid/binary | 34 | `tmp/test-output/*-bulk.*` |
| Concurrent stress | `baseId=80934`, `startLsn=00000028:0000097d:000e` | 4 threads × 35 txns, commit/rollback mix, multi-table interleaving | 364 | `tmp/test-output/*-stress.*` |
| DDL/schema drift | `baseId=91017`, `startLsn=00000028:00000a9f:0088` | `ALTER TABLE ADD COLUMN`, widen column, index/metadata cache behavior | 8 | `tmp/test-output/*-ddl.*` |
| Edge table shapes | `baseId=102322`, `startLsn=00000028:00000b02:002d` | LOB/max/xml, composite PK, no-PK heap | 12 | `tmp/test-output/*-edge.*` |
| Complete matrix | `baseId=123569`, `startLsn=00000028:00000c86:002d` | savepoint, MERGE, identity/default/computed/rowversion, trigger, cascade, sparse/column_set | 25 | `tmp/test-output/*-complete.*` |

## Full Evidence Index

```text
# Baseline / boundary
tmp/test-output/raw-sqlserver-ops-4.log
tmp/test-output/parsed-events-json-4.log
tmp/test-output/parsed-events-filtered-4.log
tmp/test-output/flink-sync-run-4.log

tmp/test-output/raw-sqlserver-ops-more.log
tmp/test-output/parsed-events-json-more.log
tmp/test-output/parsed-events-filtered-more.log
tmp/test-output/flink-sync-run-more.log
tmp/test-output/start-lsn-more.txt
tmp/test-output/base-id-more.txt

# Bulk type matrix
tmp/BulkMssqlMatrixOps.java
tmp/test-output/raw-sqlserver-ops-bulk.log
tmp/test-output/parsed-events-json-bulk.log
tmp/test-output/parsed-events-filtered-bulk.log
tmp/test-output/flink-sync-run-bulk.log
tmp/test-output/flink-warnings-bulk.log
tmp/test-output/start-lsn-bulk.txt
tmp/test-output/base-id-bulk.txt

# Stress
tmp/StressMssqlOps.java
tmp/test-output/raw-sqlserver-ops-stress.log
tmp/test-output/parsed-events-json-stress.log
tmp/test-output/parsed-events-filtered-stress.log
tmp/test-output/flink-sync-run-stress.log
tmp/test-output/flink-warnings-stress.log
tmp/test-output/start-lsn-stress.txt
tmp/test-output/base-id-stress.txt

# DDL/schema drift
tmp/DdlMssqlOps.java
tmp/test-output/raw-sqlserver-ops-ddl.log
tmp/test-output/parsed-events-json-ddl.log
tmp/test-output/parsed-events-filtered-ddl.log
tmp/test-output/flink-sync-run-ddl.log
tmp/test-output/flink-warnings-ddl.log
tmp/test-output/start-lsn-ddl.txt
tmp/test-output/base-id-ddl.txt

# Edge table shapes
tmp/EdgeMssqlOps.java
tmp/test-output/raw-sqlserver-ops-edge.log
tmp/test-output/parsed-events-json-edge.log
tmp/test-output/parsed-events-filtered-edge.log
tmp/test-output/flink-sync-run-edge.log
tmp/test-output/flink-warnings-edge.log
tmp/test-output/start-lsn-edge.txt
tmp/test-output/base-id-edge.txt

# Complete matrix
tmp/CompleteMssqlOps.java
tmp/test-output/raw-sqlserver-ops-complete.log
tmp/test-output/parsed-events-json-complete.log
tmp/test-output/parsed-events-filtered-complete.log
tmp/test-output/flink-sync-run-complete.log
tmp/test-output/flink-warnings-complete.log
tmp/test-output/start-lsn-complete.txt
tmp/test-output/base-id-complete.txt
```

## Coverage Matrix

| Area | Status | Result |
|---|---:|---|
| Simple committed INSERT | Covered | generally emits events |
| Simple committed UPDATE | Covered | emits events but full-image semantics are unsafe |
| Simple committed DELETE | Covered | emits pk-only due to current config |
| Full transaction rollback | Covered | **Partially fixed in code** by transaction buffering/abort drop; rerun evidence scenarios |
| Savepoint rollback | Covered | **Partially fixed in code** by savepoint markers + buffer trimming; live `fn_dblog` shape still needs verification |
| Concurrent transactions | Covered | transaction buffering should suppress rollback leakage; stress rerun required |
| Multi-row INSERT/DELETE | Covered | emits multiple physical events after commit buffering |
| Multiple UPDATEs on same row | Covered | **OPEN BUG: all enriched rows can collapse to final state** |
| UPDATE followed by DELETE | Covered | **OPEN BUG: lazy fetch can lose event-time row image after delete; raw-only fallback now skipped rather than emitted** |
| PK UPDATE | Covered | represented as physical DELETE + INSERT; semantic decision |
| Composite PK | Covered | basic key extraction works; PK update still DELETE + INSERT |
| No-PK heap | Covered | INSERT/DELETE possible; UPDATE is unsafe and raw-only fallback is now skipped unless a supported mode is designed |
| Type matrix | Covered | `money`/`datetime`/`smalldatetime` fixed at unit level; SQL Server regression rerun required |
| `datetime2(7)` | Covered | direct decode can preserve precision; enrichment truncates/shifts |
| binary/varbinary | Covered | direct vs enrichment serialization differs |
| LOB/max/xml | Covered | unsupported; variable-slot alignment partially fixed, but integration verification and output policy remain open |
| computed/rowversion | Covered | unsupported; INSERT vs enrichment output inconsistent; direct layout still needs verification |
| sparse/column_set | Covered | unsupported; NCol mismatch and inconsistent enrichment remain open |
| DDL/schema drift | Covered | **OPEN BUG: metadata cache not refreshed; new columns dropped** |
| MERGE | Covered | maps to physical INSERT/UPDATE/DELETE |
| trigger side effects | Covered | emitted as normal events; document behavior |
| FK cascade | Covered | emitted as child DELETE; document behavior |

## Consolidated Priority Findings

### P0 — Must Fix Before Reliable CDC

| ID(s) | Problem | Evidence | Current repair status |
|---|---|---|---|
| 1, 16, 31, 33 | Rolled-back operations emitted as committed events, including full rollback, stress rollback, and savepoint rollback | `*-more`, `*-stress`, `*-complete` | **Partially fixed in code:** transaction buffering emits only on commit/prep and drops aborts; savepoint trimming added but requires live SQL Server verification. |
| 10, 11, 20, 29, 39 | UPDATE full-image enrichment reads current row after later changes/deletes; can collapse multiple updates or lose full images | `*-bulk`, `*-ddl`, `*-edge`, `*-complete` | **Open:** only documented in code comments; architecture still needs log-based reconstruction or explicit unsupported/dead-letter path. |
| 12, 17, 29, 32, 39 | Raw partial UPDATE emitted as normal CDC with `before=null`, `after=null`, sometimes `primaryKey=null` | `*-bulk`, `*-stress`, `*-edge`, `*-complete` | **Fixed for latest-state normal sink:** source raw-only fallbacks are skipped, and missing-current-row enrichment now skips UPDATE instead of downgrading to raw-only CDC. Dead-letter/error output remains a future enhancement. |

### P1 — High Correctness / Data Loss Risk

| ID(s) | Problem | Evidence | Current repair status |
|---|---|---|---|
| 19 | Schema cache does not refresh after DDL; newly added columns are silently missing | `*-ddl` | **Open.** |
| 23, 35, 40, 41 | Unsupported columns can break direct row decode alignment or sparse physical layout assumptions | `*-edge`, `*-complete` | **Partially fixed:** unsupported variable columns now keep variable-slot indexes; complex var offsets are masked. LOB/row-overflow/computed/rowversion/sparse integration verification remains open. |
| 8, 9 | `money`, `datetime`, `smalldatetime` direct decode is wrong | `*-bulk` | **Fixed at unit level:** direct codec byte-order tests added; SQL Server rerun still required. |
| 2 | `bit NULL` before-image decoded as `false` | `*-more` | **Covered at unit level:** null bitmap test verifies null is preserved before fixed bit decode; live scenario rerun still required. |
| 13, 24, 36, 40 | Direct decode and enrichment serialize unsupported/special columns inconsistently | `*-bulk`, `*-edge`, `*-complete` | **Open.** |
| 28, 29 | No-PK table support is unsafe for UPDATE/upsert semantics | `*-edge` | **Open policy decision; raw-only UPDATE fallback now skipped rather than emitted.** |

### P2 — Semantic / Contract / Documentation Decisions

| ID(s) | Problem | Evidence |
|---|---|---|
| 5, 27 | Primary-key UPDATE represented as physical DELETE + INSERT | `*-more`, `*-edge` |
| 7 | DELETE is currently pk-only | baseline / more |
| 14, 21 | `datetime2` direct decode vs enrichment timezone/precision policy differs | `*-bulk`, `*-ddl` |
| 25 | `varchar(max)` non-codepage chars become `????`; likely collation/codepage behavior to document | `*-edge` |
| 34, 37, 38 | MERGE, trigger side effects, and FK cascades are emitted as physical log changes; document expected semantics | `*-complete` |

## Recommended Fix Plan for Claude

1. **Verify and harden transaction semantics (P0):** transaction buffering is now implemented. Rerun full rollback, stress rollback, and savepoint rollback scenarios; adjust savepoint handling if real `fn_dblog` records do not match current heuristics. Ensure transaction state/checkpoints survive Flink recovery.
2. **Replace lazy current-row UPDATE enrichment (P0):** do not use current table state as event-state truth. Decode from log records where possible, or explicitly mark incomplete events and route them to error/dead-letter.
3. **Add a structured dead-letter/error path for raw partial UPDATEs (P0/P1):** raw-only fallback emission is now suppressed, but skipped events should become observable via a configured DLQ/error sink or fail-fast mode.
4. **Finish direct row decoder alignment (P1):** unsupported variable-slot alignment is partially fixed. Continue with integration evidence for LOB/max, computed, rowversion, sparse, column_set, and row-overflow layouts; unsupported columns must not corrupt supported columns.
5. **Unify output contract (P1):** direct decode and enrichment must agree whether unsupported fields are skipped, included, or rejected.
6. **Complete SQL Server type policy (P1):** `money`, `datetime`, `smalldatetime`, and bit null bitmap behavior now have unit coverage; finish `datetime2`, `datetimeoffset`, binary/rowversion serialization, precision, and timezone policy across direct decode and enrichment.
7. **Handle schema drift (P1):** implement metadata cache invalidation/refresh, or reject DDL-after-start with a clear error.
8. **Define table support policy (P1/P2):** require primary keys for UPDATE/upsert modes; explicitly reject or raw/dead-letter no-PK/sparse/unsupported table shapes.
9. **Document physical log semantics (P2):** MERGE expansion, trigger side effects, cascade deletes, PK updates as DELETE+INSERT, and pk-only DELETE mode.

## Suggested Regression Test Suite

After fixes, add automated regression tests using the helper classes already created under `tmp/` or convert them into proper test fixtures:

| Suite | Must Assert |
|---|---|
| Transaction rollback | rolled-back rows never appear; savepoint rollback is filtered |
| UPDATE semantics | sequential updates preserve event order/state or are explicitly marked unsupported; no final-state collapse |
| Raw partial routing | malformed/raw UPDATE never appears as ordinary CDC event |
| Type decoding | exact/expected values for money, datetime, smalldatetime, datetime2(7), bit NULL, binary/varbinary |
| Unsupported columns | supported fields remain aligned; unsupported-field output is consistent |
| DDL drift | new columns handled after refresh or parser fails/restarts clearly |
| PK/no-PK policy | composite PK works; no-PK tables rejected or raw-routed |
| Physical semantics | MERGE/trigger/cascade behavior matches documented contract |

## Current Recommendation

Do not treat the current working tree as production-ready until the SQL Server evidence scenarios are rerun. The first repair pass reduces the biggest CDC contract violations by buffering transactions, suppressing raw-only UPDATE fallbacks, fixing several direct type decoders, and improving unsupported-variable-column alignment. The next phase should verify those fixes against saved scenarios, then continue with UPDATE event-time reconstruction, schema drift, dead-letter/error output, unsupported-column output policy, and direct/enrichment serialization consistency.

<!-- COMPREHENSIVE_REPORT_END -->


**Evidence files:**

```text
tmp/test-output/raw-sqlserver-ops-4.log
tmp/test-output/parsed-events-json-4.log
tmp/test-output/parsed-events-filtered-4.log
tmp/test-output/flink-sync-run-4.log

tmp/test-output/raw-sqlserver-ops-more.log
tmp/test-output/parsed-events-json-more.log
tmp/test-output/parsed-events-filtered-more.log
tmp/test-output/flink-sync-run-more.log
tmp/test-output/start-lsn-more.txt
tmp/test-output/base-id-more.txt
```

**Latest expanded test context:**

```text
baseId=50077
startLsn=00000028:00000927:0003
parser events emitted=12
```

---

## Confirmed Parser Issues

### 1. ROLLBACK transaction is emitted as a real INSERT

**Severity:** High

**Why it matters:** If the sync target expects committed-only changes, rollback rows become dirty replicated data.

**Raw operation:**

```text
RAW|INSERT_ROLLBACK|case=F|table=dbo.SyncOrders|Id=50097|then ROLLBACK
RAW|ROLLBACK|case=F|table=dbo.SyncOrders|Id=50097
```

**Parser output:**

```json
{"op":"INSERT","schema":"dbo","table":"SyncOrders","primaryKey":{"Id":50097},"after":{"Id":50097,"Amount":20.2,"CreatedAt":"2026-06-16T08:04","IsActive":true,"Code":"ROLL-50097","Title":"rolled back"}}
```

**Expected behavior:** Do not emit events from rolled-back transactions, unless the project explicitly documents physical-log mode.

**Likely fix direction:** Track transaction begin/commit/rollback records from `fn_dblog`; buffer row events by transaction id and emit only on commit.

---

### 2. `bit NULL` before-image is decoded as `false`

**Severity:** Medium-high

**Raw operation:**

```text
INSERT dbo.SyncOrders ... IsActive=NULL
UPDATE dbo.SyncOrders SET IsActive=true, Amount=-12345.6789 WHERE Id=50077
```

**Observed parser output:**

```text
before.IsActive = false
after.IsActive  = true
```

**Expected:**

```text
before.IsActive = null
after.IsActive  = true
```

**Likely fix direction:** Check SQL Server null bitmap handling for fixed-width/bit columns in row decoding and update before-image reconstruction.

---

### 3. `datetime2(7)` precision is truncated and UPDATE representation has timezone shift

**Severity:** Medium

**Raw operation:**

```text
CreatedAt=2026-06-16T08:01:02.1234567
```

**Observed INSERT output:**

```text
2026-06-16T08:01:02.123
```

**Observed UPDATE output:**

```text
2026-06-16T00:01:02.123+00:00
```

**Problems:**

- precision is truncated from 7 fractional digits to milliseconds;
- INSERT and UPDATE use different time representations;
- UPDATE appears shifted by 8 hours.

**Expected:** Preserve `datetime2` precision and use a consistent timezone/local-time policy.

**Likely fix direction:** Audit JDBC/Java time mapping in `RowDecoder`, enrich fetch, and JSON serialization. Prefer `LocalDateTime` for SQL Server `datetime2` if timezone-free semantics are intended.

---

### 4. Variable-width field UPDATE before-image remains unavailable

**Severity:** Medium

**Raw operation:**

```text
UPDATE dbo.SyncOrders SET Title=NULL WHERE Id=50077
```

**Observed parser output:**

```json
{"op":"UPDATE","before":null,"after":{"Id":50077,"Title":null}}
```

**Expected:** Either provide the old `Title` value or document that variable-width before-image is not supported.

**Likely fix direction:** Improve `LOP_MODIFY_COLUMNS` / variable-length row payload decoding, or mark limitation explicitly in output metadata.

---

### 5. Primary-key UPDATE is emitted as DELETE + INSERT

**Severity:** Medium / design decision

**Raw operation:**

```text
RAW|UPDATE_PK|case=E|table=dbo.SyncCustomers|oldId=50087|newId=50088|set Score=11
```

**Observed parser output:**

```text
DELETE dbo.SyncCustomers pk=50087
INSERT dbo.SyncCustomers pk=50088
```

**Expected:** Needs product decision.

Options:

1. Keep physical-log semantics and document PK update as DELETE + INSERT.
2. Convert paired DELETE + INSERT in the same transaction into one UPDATE event.

---

### 6. UPDATE before-image enrichment can reflect newer/current row state

**Severity:** Medium

Seen in earlier run with `baseId=44007`:

```text
UPDATE Amount 12.3400 -> 45.6700
```

Parser emitted:

```text
before.Amount = 45.6700
after.Amount  = 45.6700
```

**Cause hypothesis:** Full-image enrichment fetches the current row after later mutations, so old row images are not stable.

**Likely fix direction:** Avoid current-row fetch for before-image, buffer/fetch at correct time, or emit partial column-level changes with explicit limitations.

---

### 7. DELETE is pk-only by current config

**Severity:** Low / expected config behavior

Current config uses:

```yaml
output:
  delete:
    mode: pk-only
```

Observed DELETE events contain only primary key in `before`.

This is expected unless the product wants full before-image deletes.

---

## Regression Tests to Add Later

Add automated/integration tests or a repeatable harness for:

1. rollback transaction should not emit committed events;
2. bit column NULL -> true should preserve `before=null`;
3. `datetime2(7)` should preserve precision and use consistent timezone semantics;
4. `nvarchar` update to NULL should either produce correct before-image or documented unsupported marker;
5. primary-key update behavior should match selected design;
6. multi-row insert/delete should continue producing one event per row;
7. delete pk-only behavior should stay stable when configured.

## Suggested Fix Order

1. Transaction commit/rollback filtering.
2. `bit` null bitmap decoding.
3. datetime2 precision/timezone normalization.
4. UPDATE before-image semantics for variable-width columns and current-row enrichment.
5. Decide and implement/document primary-key update semantics.

## Useful Commands

```bash
cd /home/neuf/mssql-log-sync
export JAVA_HOME=/home/neuf/openjdk-11
export PATH=/home/neuf/maven/bin:$JAVA_HOME/bin:$PATH
mvn -DskipTests compile
java -Dmssql.log.sync.parentFirst=true -jar target/mssql-log-analysis-job-1.0.0-SNAPSHOT.jar /tmp/mssql-log-sync-test-more.yaml
```

Do not print `/tmp/mssql-log-sync-test*.yaml` raw contents in user-facing output because it contains DB credentials.


---

## Additional Bulk Matrix Findings — 2026-06-16

**Scope:** Larger SQL Server parser matrix using existing tables plus a temporary test table `dbo.SyncTypeMatrix`.

**Evidence files:**

```text
tmp/test-output/raw-sqlserver-ops-bulk.log
tmp/test-output/parsed-events-json-bulk.log
tmp/test-output/parsed-events-filtered-bulk.log
tmp/test-output/flink-sync-run-bulk.log
tmp/test-output/flink-warnings-bulk.log
tmp/test-output/start-lsn-bulk.txt
tmp/test-output/base-id-bulk.txt
```

**Run context:**

```text
baseId=70366
startLsn=00000028:00000934:0075
parser events emitted=34
```

### 8. SQL Server `money` decode is wrong on INSERT

**Severity:** High for `money` columns

**Raw inserted value:**

```text
CMoney=987654.3210
```

**Observed parser output on `SyncTypeMatrix` INSERT:**

```text
CMoney=552594193706175.7
```

`smallmoney` in the same row decoded correctly (`123.4567`), so the issue appears specific to `money` byte order/scale handling.

### 9. SQL Server `datetime` and `smalldatetime` decode are wrong on INSERT

**Severity:** High for these legacy date/time types

**Raw inserted values:**

```text
CDateTime=2026-06-16 12:34:56.790
CSmallDateTime=2026-06-16 12:35:00
```

**Observed INSERT output:**

```text
CDateTime=+39105-07-10T00:02:33.956666666
CSmallDateTime=1902-02-27T01:47
```

These are not timezone-only representation differences; they are incorrect decoded dates.

### 10. UPDATE full-image enrichment collapses multiple updates to the final current row

**Severity:** High for UPDATE correctness

**Raw rapid updates:**

```text
RAPID_INSERT Id=70466 Amount=0 Title=rapid0
RAPID_UPDATE seq=1 Amount=1 Title=rapid1
...
RAPID_UPDATE seq=10 Amount=10 Title=rapid10
```

**Observed parser output:** all 10 UPDATE events for `Id=70466` had:

```text
before=null
after.Amount=10.0
after.Title=rapid10
```

**Expected:** Each UPDATE should reflect its own transition (`0->1`, `1->2`, ...), or the output contract should explicitly say UPDATE after-image is eventually current-row only.

### 11. Multi-row UPDATE before-images are null and after-images are final row only

**Severity:** Medium-high

Raw operation:

```text
UPDATE dbo.SyncTypeMatrix SET CBig=CBig+100, CNVarChar=CONCAT(CNVarChar,N'-批改') WHERE Id BETWEEN 70367 AND 70371
```

Observed per-row UPDATE events have `before=null`; after-images come from lazy fetch. This loses old values and makes downstream diff reconstruction impossible.

### 12. Rolled-back UPDATE can emit raw UPDATE with no primary key

**Severity:** High / data quality

Rolled-back transaction on `SyncCustomers Id=70567` emitted:

```text
INSERT dbo.SyncCustomers pk=70567 after={Score=201, Name=rollback客户}
UPDATE dbo.SyncCustomers pk=70567 after=null
UPDATE dbo.SyncCustomers primaryKey=null raw={operation=LOP_MODIFY_ROW, ... newHex=C9}
```

Problems:

- rollback transaction is still emitted;
- one UPDATE has `primaryKey=null`;
- one UPDATE has both before/after null and only raw bytes.

### 13. Insert vs enrich serialization is inconsistent for binary/time types

**Severity:** Medium

For `SyncTypeMatrix` INSERT, fixed/varbinary were emitted as hex strings:

```text
CBinary=0x01020304
CVarBinary=0x0A0B0C0D0E
```

For UPDATE after-images fetched through JDBC enrichment, binary fields were emitted as Base64-like strings:

```text
CBinary=/wBVZg==
CVarBinary=AQMFBwkLDQ8=
```

Similarly, `datetimeoffset` INSERT emitted as a string, while UPDATE enrichment emitted an object:

```text
INSERT: "2026-06-16T12:34:56.123456700+08:00"
UPDATE: {"minutesOffset":-330,"offsetDateTime":"1999-12-31T23:59:58.7654321-05:30","timestamp":"2000-01-01T05:29:58.765+00:00"}
```

Expected: same logical column type should serialize consistently across INSERT and UPDATE.

### 14. `datetime2(7)` decode preserves precision on direct INSERT decode but enrichment still truncates/shifts

**Severity:** Medium

Direct row decode for `SyncTypeMatrix` INSERT preserved precision:

```text
CDateTime2=2026-06-16T12:34:56.123456700
```

But UPDATE enrichment still produced UTC-shifted millisecond output:

```text
CDateTime2=1999-12-31T15:59:58.765+00:00
```

This narrows the earlier datetime2 issue: direct log row decode can preserve precision; the JDBC enrichment/serialization path loses precision and changes semantics.

### 15. Warnings include `Row buffer too short` during rollback/customer update parsing

**Severity:** Medium

Observed warning:

```text
RowDecoder: Row buffer too short for table dbo.SyncCustomers
```

This happened near rolled-back customer update parsing and correlates with malformed/raw UPDATE output.

## Bulk Matrix Summary Counts

```text
Total parser events: 34
SyncTypeMatrix: INSERT 6, UPDATE 9, DELETE 3
SyncOrders: INSERT 1, UPDATE 10
SyncCustomers: INSERT 2, UPDATE 3
```

## Updated Suggested Fix Order

1. Transaction commit/rollback filtering and transaction buffering.
2. Prevent emitting malformed UPDATE events with `primaryKey=null` unless explicitly routed to a dead-letter/debug sink.
3. Fix SQL Server `money`, `datetime`, and `smalldatetime` direct row decoding.
4. Normalize enrichment serialization with direct row decoding for binary, datetime2, datetimeoffset, and related types.
5. Fix UPDATE semantics so each event reflects the correct row transition rather than current final row.
6. Fix nullable fixed-width null bitmap decoding (`bit NULL`).


---

## Additional Stress and DDL/Schema Drift Findings — 2026-06-16

User requested continuing tests with two extra recommended categories:

1. concurrent / larger-volume transaction stress;
2. DDL / schema-change drift.

No production code was changed. Test helpers and evidence are under `tmp/` and `tmp/test-output/`.

### Evidence files

Stress run:

```text
tmp/StressMssqlOps.java
tmp/test-output/raw-sqlserver-ops-stress.log
tmp/test-output/parsed-events-json-stress.log
tmp/test-output/parsed-events-filtered-stress.log
tmp/test-output/flink-sync-run-stress.log
tmp/test-output/flink-warnings-stress.log
tmp/test-output/start-lsn-stress.txt
tmp/test-output/base-id-stress.txt
```

DDL/schema drift run:

```text
tmp/DdlMssqlOps.java
tmp/test-output/raw-sqlserver-ops-ddl.log
tmp/test-output/parsed-events-json-ddl.log
tmp/test-output/parsed-events-filtered-ddl.log
tmp/test-output/flink-sync-run-ddl.log
tmp/test-output/flink-warnings-ddl.log
tmp/test-output/start-lsn-ddl.txt
tmp/test-output/base-id-ddl.txt
```

### Run context

```text
stress.baseId=80934
stress.startLsn=00000028:0000097d:000e
stress.rawTransactions=140
stress.rawCommittedTransactions=128
stress.rawRolledBackTransactions=12
stress.parserEvents=364

ddl.baseId=91017
ddl.table=dbo.SyncSchemaDrift_91017
ddl.startLsn=00000028:00000a9f:0088
ddl.parserEvents=8
```

## Stress Findings

### 16. Concurrent stress confirms rollback events are emitted systematically

**Severity:** Critical / P0

Stress fixture executed 4 threads × 35 transactions = 140 transactions. 12 were explicitly rolled back.

Expected committed logical events:

```text
SyncOrders INSERT: 128
SyncOrders UPDATE: 128
SyncOrders DELETE: 36
SyncCustomers INSERT: 44
```

Observed parser output:

```text
SyncOrders INSERT: 140
SyncOrders UPDATE: 140
SyncOrders DELETE: 36
SyncCustomers INSERT: 48
```

The delta exactly matches rolled-back transactions:

```text
rollback order INSERT: +12
rollback order UPDATE: +12
rollback customer INSERT: +4
rollback total emitted events: 28
```

Example rollback events were emitted for rollback IDs such as `80943`, `81943`, `82943`, `83943`.

Conclusion: rollback leakage is not an isolated edge case; it is reproducible under concurrent write load and appears systematic.

### 17. Rolled-back UPDATE events can degrade to raw LOP_MODIFY_COLUMNS with null after-image

**Severity:** High

Sample emitted for a rolled-back `SyncOrders` update:

```text
op=UPDATE
primaryKey={Id=<rollback id>}
before=null
after=null
raw.operation=LOP_MODIFY_COLUMNS
raw.context=LCX_CLUSTERED
raw.oldHex=...
raw.newHex=...
```

This means rolled-back operations are not only emitted, they can also bypass normal full-image output and leak raw log-fragment payloads downstream.

### 18. Stress run did not show missing committed events in simple aggregate counts

**Severity:** Informational

For the stress matrix, observed counts equal committed counts plus rolled-back events. This suggests no obvious aggregate event loss for committed INSERT/UPDATE/DELETE in this run. Field-level UPDATE correctness still remains wrong due to current-row enrichment, as documented earlier.

## DDL / Schema Drift Findings

### 19. Schema cache is not refreshed after `ALTER TABLE ADD COLUMN`

**Severity:** High for long-running jobs with schema changes

DDL fixture table: `dbo.SyncSchemaDrift_91017`.

Initial parser metadata:

```text
columns=4
```

After raw operation:

```text
ALTER TABLE dbo.SyncSchemaDrift_91017 ADD Extra nvarchar(80) NULL
INSERT row Id=91018 with Extra='new-extra-新增列'
UPDATE old row Id=91017 SET Extra='backfill-extra'
```

Parser warning:

```text
RowDecoder: NCol mismatch: row has 5 cols but meta has 4 for table dbo.SyncSchemaDrift_91017
```

Observed INSERT/UPDATE events after the column add still only contained keys:

```text
Id, Amount, CreatedAt, Name
```

Missing from parser output:

```text
Extra
```

Expected: either refresh table metadata on DDL/schema mismatch or fail/route to an explicit schema-drift error path. Silent omission of new columns is unsafe.

### 20. Updates after schema drift can become raw partial-column events if the row is deleted before lazy enrichment

**Severity:** High / data quality

After creating an index and updating two rows, the fixture deleted `Id=91018`. Parser emitted for that row:

```text
op=UPDATE
primaryKey={Id=91018}
before=null
after=null
raw.operation=LOP_MODIFY_ROW
raw.partialColumns=[{column=Amount, offsetInColumn=1, length=2}]
```

Related log:

```text
EnrichOperator: row for dbo.SyncSchemaDrift_91017 pk=91018 no longer present ..., downgrading
```

This is another manifestation of current-row lazy enrichment: if the row is deleted before enrichment, the UPDATE degrades into raw partial bytes instead of a usable CDC event.

### 21. `datetime2(7)` precision differs between direct row decode and enrichment path in DDL test too

**Severity:** Medium

Direct INSERT decode:

```text
CreatedAt=2026-06-16T11:00:00.123456700
```

UPDATE enrichment path:

```text
CreatedAt=2026-06-16T03:00:00.123+00:00
```

Again confirms precision loss and timezone/representation change in enrichment path.

### 22. Column widen (`nvarchar(50)` -> `nvarchar(200)`) did not crash, but schema-cache behavior still needs design

**Severity:** Medium / design

After widening `Name`, parser emitted the long `Name` value through enrichment. However, the cached metadata still had only the original column list and did not know about `Extra`, so schema evolution semantics are incomplete.

## Updated P0/P1 Fix List After Stress + DDL Runs

```text
P0: Buffer/correlate transactions and emit only committed operations.
P0: Stop emitting rollback INSERT/UPDATE/partial raw events as normal CDC events.
P0: Fix UPDATE full-image semantics; current lazy fetch reads final/deleted row state.
P1: Add schema drift detection/metadata refresh after DDL or NCol mismatch.
P1: Do not silently omit newly added columns after ALTER TABLE.
P1: Route malformed raw partial UPDATE events to explicit error/dead-letter output if they cannot be decoded.
P1: Normalize direct decode vs JDBC enrichment serialization for datetime/binary/etc.
```


---

## Additional Edge Findings — LOB / Composite PK / No-PK Tables — 2026-06-16

This run strengthens parser coverage with three additional table shapes:

1. `varchar(max)` / `nvarchar(max)` / `varbinary(max)` / `xml` LOB-like columns;
2. composite primary key table;
3. heap table with no primary key.

No production code was changed. Helper and evidence files are under `tmp/` and `tmp/test-output/`.

### Evidence files

```text
tmp/EdgeMssqlOps.java
tmp/test-output/raw-sqlserver-ops-edge.log
tmp/test-output/parsed-events-json-edge.log
tmp/test-output/parsed-events-filtered-edge.log
tmp/test-output/flink-sync-run-edge.log
tmp/test-output/flink-warnings-edge.log
tmp/test-output/start-lsn-edge.txt
tmp/test-output/base-id-edge.txt
```

### Run context

```text
edge.baseId=102322
edge.startLsn=00000028:00000b02:002d
edge.tables=dbo.SyncLobEdge_102322,dbo.SyncCompositeEdge_102322,dbo.SyncNoPkEdge_102322
edge.parserEvents=12
```

Parser event counts:

```text
SyncLobEdge_102322: INSERT 1, UPDATE 1
SyncCompositeEdge_102322: INSERT 3, UPDATE 1, DELETE 2
SyncNoPkEdge_102322: INSERT 2, UPDATE 1, DELETE 1
```

## LOB / max-column Findings

### 23. Direct INSERT row decode misaligns supported columns when unsupported LOB/max columns exist

**Severity:** High

Table shape:

```sql
Id int primary key,
VMax varchar(max),
NVMax nvarchar(max),
VBMax varbinary(max),
XmlCol xml,
Normal nvarchar(100)
```

Raw insert set:

```text
VMax large value
NVMax large Unicode/emoji value
VBMax 9000 bytes
XmlCol=<root>...</root>
Normal=normal-before
```

Parser metadata warnings correctly marked unsupported columns:

```text
VMax unsupported: max_or_lob
NVMax unsupported: max_or_lob
VBMax unsupported: max_or_lob
XmlCol unsupported: unsupported_type:xml
```

But the direct INSERT event produced a corrupted `Normal` value:

```text
Normal="  ⛩ ὂ ǈ  "
```

Expected:

```text
Normal=normal-before
```

Unsupported columns were emitted as skip markers:

```text
VMax=<skip:max_or_lob>
NVMax=<skip:max_or_lob>
VBMax=<skip:max_or_lob>
XmlCol=<skip:unsupported_type:xml>
```

Conclusion: when unsupported LOB/max columns precede supported variable columns, physical layout alignment can break and corrupt supported columns in direct row decode.

### 24. UPDATE enrichment includes unsupported LOB/max/xml values despite metadata saying unsupported

**Severity:** Medium-high / output contract inconsistency

For the same LOB table, UPDATE output through enrichment emitted actual values for columns that were classified unsupported during metadata load:

```text
VMax=<large varchar(max) string>
NVMax=<large nvarchar(max) string with Unicode/emoji>
VBMax=<large Base64 string>
XmlCol=<root><id>102322</id><msg>updated</msg></root>
```

This conflicts with INSERT output, which emitted `<skip:...>` placeholders for the same columns.

Expected: unsupported-column behavior should be consistent across direct log decode and enrichment. Either both omit/mark unsupported columns or both serialize them through a documented fallback path.

### 25. `varchar(max)` Unicode/non-codepage characters are replaced with `????` through enrichment

**Severity:** Medium / data correctness for non-Unicode varchar data

Raw `varchar(max)` update string contained Chinese + emoji-like content generated by the test fixture. UPDATE enrichment emitted the `varchar(max)` value but non-codepage characters appeared as replacement question marks:

```text
VMax prefix: vmax-update-????-0;????-1;????-2;...
```

This may be expected for non-Unicode `varchar` depending on SQL Server collation/code page, but it should be documented or tested against the actual configured collation. `nvarchar(max)` preserved Unicode/emoji correctly in the same event.

## Composite Primary Key Findings

### 26. Composite PK extraction works for basic INSERT/UPDATE/DELETE

**Severity:** Informational / positive coverage

For `dbo.SyncCompositeEdge_102322` with primary key `(A,B)`, parser emitted compound primary keys correctly:

```text
INSERT pk={A:102322,B:1}
INSERT pk={A:102322,B:2}
UPDATE pk={A:102322,B:1}
DELETE pk={A:102322,B:2}
INSERT pk={A:102322,B:3}
DELETE pk={A:102322,B:3}
```

### 27. Composite primary-key UPDATE is represented as DELETE old key + INSERT new key

**Severity:** Medium / semantic decision

Raw operation:

```text
UPDATE dbo.SyncCompositeEdge_102322 SET B=3, Amount=44.4400 WHERE A=102322 AND B=2
```

Parser output:

```text
DELETE pk={A:102322,B:2}
INSERT pk={A:102322,B:3}
```

This matches physical log semantics and is consistent with earlier single-column PK update behavior. Confirm desired CDC contract: physical `DELETE+INSERT` vs business-level `UPDATE`.

## No-primary-key Table Findings

### 28. No-PK table emits primaryKey=null for all events

**Severity:** Medium / routing and upsert risk

For `dbo.SyncNoPkEdge_102322` (heap table with no primary key), parser emitted:

```text
INSERT primaryKey=null
UPDATE primaryKey=null
DELETE primaryKey=null
```

This may be acceptable only if downstream sink supports append-only/raw CDC without keying. It is unsafe for upsert sinks unless explicitly rejected or routed differently.

### 29. No-PK UPDATE cannot be enriched and falls back to raw LOP_MODIFY_COLUMNS

**Severity:** High for no-PK UPDATE support

Raw operation:

```text
UPDATE dbo.SyncNoPkEdge_102322 SET Amount=Amount+10, Name=CONCAT(Name,N'-updated') WHERE Id=102322
```

Parser output:

```text
op=UPDATE
primaryKey=null
before=null
after=null
raw.operation=LOP_MODIFY_COLUMNS
raw.context=LCX_HEAP
```

Because the table has no primary key, lazy fetch has no stable row identifier and the event cannot be converted to a full before/after image. Expected behavior should be explicit: reject no-PK tables at startup, support a full-row identity fallback for heaps, or emit to a dead-letter/raw channel instead of normal CDC output.

### 30. No-PK DELETE can emit full before-image even though primaryKey=null

**Severity:** Medium / contract inconsistency

No-PK DELETE event included full before image:

```text
before={Id:102323, Amount:2.02, CreatedAt:..., Name:nopk-2}
primaryKey=null
```

This is useful data, but the lack of key still makes downstream routing/upsert semantics ambiguous.

## Updated Fix Recommendations After Edge Run

```text
P0/P1: Clarify/validate supported table contracts at startup: require PK for update/upsert modes, or explicitly route no-PK UPDATE to raw/dead-letter.
P1: Fix direct row decode alignment when unsupported LOB/max columns exist before supported columns.
P1: Make unsupported column behavior consistent between direct log decode and enrichment.
P1: Document or normalize varchar(max) codepage behavior; prefer nvarchar for Unicode correctness.
P2: Composite PK support is basically functional, but PK update semantics should be documented as DELETE+INSERT or redesigned.
```


---

## Additional Complete Matrix Findings — savepoint / MERGE / identity-default-computed / trigger-cascade / sparse — 2026-06-16

This run expands the test matrix to transaction savepoints, `MERGE`, identity/default/computed/rowversion columns, trigger-generated changes, cascading foreign-key deletes, and sparse/column-set tables.

No production code was changed. All connection credentials are intentionally omitted and treated as `[REDACTED]`.

### Evidence files

```text
tmp/CompleteMssqlOps.java
tmp/test-output/raw-sqlserver-ops-complete.log
tmp/test-output/parsed-events-json-complete.log
tmp/test-output/parsed-events-filtered-complete.log
tmp/test-output/flink-sync-run-complete.log
tmp/test-output/flink-warnings-complete.log
tmp/test-output/start-lsn-complete.txt
tmp/test-output/base-id-complete.txt
```

### Run context

```text
complete.baseId=123569
complete.startLsn=00000028:00000c86:002d
complete.parserEvents=25
complete.tables=dbo.SyncTxEdge_123569,dbo.SyncMergeEdge_123569,dbo.SyncIdentityEdge_123569,dbo.SyncParentEdge_123569,dbo.SyncChildEdge_123569,dbo.SyncAuditEdge_123569,dbo.SyncSparseEdge_123569
```

Parser event counts:

```text
SyncTxEdge_123569: INSERT 4, UPDATE 2
SyncMergeEdge_123569: INSERT 2, UPDATE 1, DELETE 1
SyncIdentityEdge_123569: INSERT 2, UPDATE 1, DELETE 1
SyncParentEdge_123569: INSERT 1, UPDATE 1, DELETE 1
SyncChildEdge_123569: INSERT 1, DELETE 1
SyncAuditEdge_123569: INSERT 3
SyncSparseEdge_123569: INSERT 1, UPDATE 1, DELETE 1
```

## Transaction / savepoint findings

### 31. Savepoint rollback operations are emitted as normal CDC events

**Severity:** P0

Raw transaction:

```text
BEGIN TRAN
INSERT Id=123569                           -- should commit
SAVE TRANSACTION sp_edge
INSERT Id=123570                    -- rolled back to savepoint
UPDATE Id=123569                           -- rolled back to savepoint
ROLLBACK TRANSACTION sp_edge
INSERT Id=123571                    -- should commit
COMMIT
```

Expected committed rows after the transaction:

```text
Id=123569
Id=123571
```

Parser emitted the rolled-back savepoint work too:

```text
INSERT Id=123570 Note=tx-rolled-back-savepoint
UPDATE Id=123569 ... raw/downgraded variants
```

This confirms rollback leakage is not limited to full transaction rollback; partial savepoint rollback also leaks.

### 32. Savepoint rollback UPDATE can produce duplicate/conflicting UPDATE records

**Severity:** High

For the rolled-back update on `Id=123569`, parser emitted:

```text
UPDATE primaryKey={Id:123569} after={Id:123569, Amount:1.0000, Note:tx-before-savepoint, ...}
UPDATE primaryKey=null before=null after=null raw.operation=LOP_MODIFY_COLUMNS
```

The first event shows the final committed state after lazy enrichment, not the rolled-back attempted update. The second event is a malformed raw partial event with `primaryKey=null`.

### 33. Full rollback still emits inserted row

**Severity:** P0

Raw operation:

```text
BEGIN TRAN
INSERT Id=123572 Note=tx-full-rollback
ROLLBACK
```

Parser emitted:

```text
INSERT Id=123572 Note=tx-full-rollback
```

This reinforces earlier rollback findings.

## MERGE findings

### 34. MERGE upsert/delete maps to expected physical operations

**Severity:** Informational / positive coverage

Raw operations:

```text
MERGE matched Id=123569 -> UPDATE
MERGE not matched Id=123570 -> INSERT
MERGE matched Id=123570 -> DELETE
```

Parser emitted:

```text
UPDATE SyncMergeEdge_123569 pk={Id:123569}
INSERT SyncMergeEdge_123569 pk={Id:123570}
DELETE SyncMergeEdge_123569 pk={Id:123570}
```

No new MERGE-specific structural issue was observed beyond known UPDATE lazy-enrichment semantics and pk-only DELETE mode.

## Identity / default / computed / rowversion findings

### 35. INSERT direct decode misreads `datetime2` default and `uniqueidentifier` default in identity table with unsupported computed/rowversion columns

**Severity:** P1

Raw insert used SQL Server defaults:

```text
CreatedAt DEFAULT SYSUTCDATETIME()
RowGuid DEFAULT NEWID()
DoubleAmount computed persisted
RV rowversion
```

Parser INSERT emitted impossible/default-corrupted values:

```text
CreatedAt=0001-01-01T00:00:06.318080100
RowGuid=00000000-5b00-fb85-ff0c-c6490bb0523b
DoubleAmount=<skip:computed>
RV=<skip:unsupported_type:timestamp>
```

A later UPDATE enrichment on the same row emitted plausible/current values:

```text
CreatedAt=2026-06-15T17:33:03.428+00:00
RowGuid=D03B52B0-88DA-413A-A5F4-51671501BB05
DoubleAmount=133.3200
RV=AAAAAAAAB9M=
```

Conclusion: direct INSERT row decode is misaligned or incorrectly decoding when unsupported computed/rowversion columns are present in the physical layout. The problem is similar to the LOB/max unsupported-column alignment finding.

### 36. Unsupported computed/rowversion fields are skipped on INSERT but included on UPDATE enrichment

**Severity:** Medium-high / output contract inconsistency

Metadata classified:

```text
DoubleAmount unsupported in v1: computed
RV unsupported in v1: unsupported_type:timestamp
```

INSERT output:

```text
DoubleAmount=<skip:computed>
RV=<skip:unsupported_type:timestamp>
```

UPDATE enrichment output:

```text
DoubleAmount=133.3200
RV=AAAAAAAAB9M=
```

This repeats the direct-decode vs enrichment contract inconsistency for computed/rowversion columns.

## Trigger and cascading delete findings

### 37. Trigger-generated audit rows are captured as normal table events

**Severity:** Informational / behavior to document

A trigger on `SyncParentEdge_123569` inserted audit rows on parent INSERT/UPDATE/DELETE. Parser emitted all three audit INSERT events:

```text
SyncAuditEdge_123569 INSERT Action=insert
SyncAuditEdge_123569 INSERT Action=update
SyncAuditEdge_123569 INSERT Action=delete
```

This is technically correct if triggers are in scope, but downstream consumers should know that parser output includes trigger side effects, not only user-authored DML.

### 38. Cascading FK delete is captured as a child DELETE event

**Severity:** Informational / behavior to document

Raw operation:

```text
DELETE FROM SyncParentEdge_123569 WHERE Id=123569
```

Because child table has `ON DELETE CASCADE`, parser emitted:

```text
DELETE SyncParentEdge_123569 pk={Id:123569}
DELETE SyncChildEdge_123569 pk={Id:123569}
```

This is expected physical log behavior and should be documented.

### 39. Parent UPDATE before later DELETE downgrades to raw partial because lazy fetch reads after row deletion

**Severity:** P0/P1, same root cause as lazy fetch current-state bug

Raw sequence:

```text
UPDATE parent SET Name='parent-updated' WHERE Id=123569
DELETE parent WHERE Id=123569
```

Parser for the UPDATE:

```text
op=UPDATE
primaryKey={Id:123569}
before=null
after=null
raw.operation=LOP_MODIFY_ROW
```

Log:

```text
EnrichOperator: row for dbo.SyncParentEdge_123569 pk=123569 no longer present ..., downgrading
```

This is another concrete proof that UPDATE enrichment depends on current row existence and fails when the row is deleted later.

## Sparse / column-set findings

### 40. Sparse columns and column_set are unsupported but enrichment emits them on UPDATE

**Severity:** Medium-high / output contract inconsistency

Metadata warnings:

```text
SparseInt unsupported in v1: sparse
SparseText unsupported in v1: sparse
SparseSet unsupported in v1: column_set
```

INSERT output:

```text
SparseInt=<skip:sparse>
SparseText=<skip:sparse>
SparseSet=<skip:column_set>
```

UPDATE enrichment output:

```text
SparseInt=456
SparseText=null
SparseSet=<SparseInt>456</SparseInt>
```

This repeats the inconsistent unsupported-column behavior seen with LOB/max and computed/rowversion fields.

### 41. Sparse table direct decode logs NCol mismatch

**Severity:** Medium / schema layout limitation

Logs:

```text
RowDecoder: NCol mismatch: row has 2 cols but meta has 5 for table dbo.SyncSparseEdge_123569
```

This appeared for sparse INSERT/DELETE paths. Parser still emitted events, but sparse physical row format does not match ordinary column metadata assumptions.

## Updated complete-test prioritization

```text
P0: Implement committed-transaction filtering, including savepoint rollback handling.
P0: Remove/update lazy fetch design for UPDATE full-image; do not read current row after later updates/deletes as event state.
P1: Direct row decode must remain aligned when unsupported columns exist (LOB/max, computed, rowversion, sparse/column_set).
P1: Define one consistent output contract for unsupported columns across direct decode and enrichment.
P1: Raw partial UPDATE records should not be emitted as normal CDC events; route to error/dead-letter with context.
P2: Document physical side effects: MERGE as physical INSERT/UPDATE/DELETE, triggers captured, cascades captured.
P2: Decide whether computed/rowversion/sparse should be supported via enrichment, skipped, or rejected per table.
```
