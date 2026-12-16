# Decisions

## 2026-12-16 · Local foundation

- Keep the current project root and original kaggle_data/ files. Keep the specification copy and data local to avoid redistributing them.
- Use Python 3.13 on Windows for local learning. Pin the direct Pandas dependency. Revisit runtime and package compatibility before AWS deployment.
- Learn business logic locally first. Use SQL comparisons when explaining Pandas and PySpark.
- Keep the required queue and dead-letter queue. Choose Lambda, Glue ETL with PySpark, or both based on workload, reliability, permissions and measured cost. Step Functions is planned for orchestration. Timing is flexible. No cloud design has been deployed.
- Plan explicit Glue Catalog definitions because crawler permissions were previously limited. Current permissions remain unverified.
- Prefer the existing learning project if its identity, policy and budget fit. Keep ChronosLedger resources separate with chronosledger-dev- names, project tags and dedicated Terraform state. Never modify the masterclass workload. Revisit account isolation if needed.
