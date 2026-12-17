# Decisions

## Shared Glue orchestration

- Supersedes the earlier manual readiness-only workflow and combined Batch 2 job. Keep the original two job names to avoid replacement. Step Functions starts Silver then Gold synchronously. An immutable Silver verification report and affected order IDs cross the job boundary. Gold takes its input attempt from the execution. Keep catalog switching and SQS activation separate.

## Cloud storage

- Batch 2 supports late payment inserts, exact replays and invalid record isolation. Reject conflicting versions. Recompute touched orders and full affected KPI groups, then write complete snapshots of the three changed tables under an isolated attempt. Retry from immutable Batch 1 plus Batch 2 input. Catalog publication is separate.

- Gold reads one verified Silver snapshot and writes a separate attempt. Sum items and payments separately before joining. Prioritize orphan payments, then unpaid orders, then matches within one cent. Monthly KPIs exclude orphan IDs and use only known outcomes for the late rate. Delay is signed calendar days.

- Pin four external Glue tables to the single verified Silver attempt. Register actual year/month strings through explicit Athena DDL. Preserve partition locations when changing snapshots by staging new metadata before switching. Use a dedicated workgroup with a 100 MiB per-query cutoff and isolated encrypted results.

- Batch 1 Glue validates counts before publishing. Keep the role read-only on Bronze. Separate attempts by Glue run ID and read exactly one verified, successful attempt. This isolates partial writes without deleting earlier snapshots. Incremental merging and automatic selection remain future work.
- Use purchase year and zero-padded month as Silver partitions. Use earliest purchase for each customer, unknown for unmatched links, and decimal(18,2) for money. Collapse normalized duplicates and block unresolved key conflicts.

- Use Step Functions Standard for a manual single-run readiness workflow first. The workflow invokes the existing checker. Keep queue consumption and automatic workflow starts disconnected until a separate starter, replay protection and recovery are implemented. Standard can wait for a future Glue job via the sync integration.

- Use AWS CloudFormation through the console for infrastructure. Keep persistent pipeline layers in S3. Local work covers code, documentation, source inputs, upload batches and in-memory checks. Harsh drives deployment and troubleshooting.

## Phase 3 · Validation

- Keep the required v1 columns from the generator, allow extra columns, and stop on a missing required column. Inspect keys as trimmed strings. Preserve original rejected fields and number data records from one excluding the header. Record IDs are stable within the same immutable logical batch and row order.
- Additional local rules require a purchase timestamp and ordinary decimal amounts with up to two fractional digits. Blank optional dates are allowed. Reject malformed populated dates. Preserve money as text after sign checks. Leave unfamiliar payment types and statuses available for review. Validate before deduplicating. Keep orphan payments.

## 2026-12-16 · Local foundation

- Keep the current project root and original kaggle_data/ files. Keep the specification copy and data local to avoid redistributing them.
- Use Python 3.13 on Windows for local learning. Pin the direct Pandas dependency. Revisit runtime and package compatibility before AWS deployment.
- Learn business logic locally first. Use SQL comparisons when explaining Pandas and PySpark.
- Keep the required queue and dead-letter queue. Choose Lambda, Glue ETL with PySpark, or both based on workload, reliability, permissions and measured cost. Step Functions is planned for orchestration. The shared workflow is deployed separately from the datasets.
- Plan explicit Glue Catalog definitions because crawler permissions were previously limited. Current permissions remain unverified.
- Prefer the existing learning project if its identity, policy and budget fit. Keep ChronosLedger resources separate with dedicated CloudFormation stacks and project tags. Never modify the masterclass workload.

## 2026-12-17 · Bronze intake

- Keep the SQS mapping and small inline Python handler in one CloudFormation template. Use one message per invocation so failures retry independently. Keep polling disabled while the handler only observes notifications. Add a durable handoff before processing the backlog. Reserve Glue and PySpark for data transformations.
- Batch 1 readiness uses the regional AWS Wrangler layer, lists nonempty objects in one immutable run and reads only manifest.json. Expected counts come from the generator. Glue will verify actual data. Keep polling off until duplicate-safe handoff. Use the development stacks only.

## 2026-12-17 · Batch generation

- Delay 10% of original payment rows rounded to the nearest integer. Reserve up to 100 positive single-payment orders within that budget, then sample remaining rows without replacement. Multiple-payment orders may span batches.
- The injection denominator is unspecified. Use the delayed row count before injections and Python round (ties to even). Replay 5% from positive early payments, copy another sample with new orphan IDs for 1%, and allocate 2% across missing IDs, malformed purchase timestamps, negative prices, negative freight and zero payments. Synthetic copies may reuse valid keys. Validate before merging so bad copies cannot overwrite good rows.
- With seed 42 the original 103,886 payments split into 93,497 and 10,389. Batch 2 adds 519 replays, 104 orphans and 208 invalid rows. Source zero payments remain separate. A fresh run ID identifies each generation attempt while logical batch IDs stay stable.
