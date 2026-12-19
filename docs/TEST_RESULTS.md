# Phase 2 — Tests, measurements and screenshot evidence

All results below come from user-run commands and screenshots. They are **observations**, not synthetic benchmark data.

## Verified results

| Area | Test or output | Observed | Evidence |
|---|---|---|---|
| PySpark smoke test | Read April 2020 CSV and infer schema | 198,734 rows; 4.98 s | [01](screenshots/01_spark_initial_validation.png) |
| Spark April cleaning | Validate, deduplicate, convert to Parquet | Input 198,734; invalid 0; duplicates 0; retained 198,734; 13.30 s | [02](screenshots/02_spark_cleaning_report.png), [03](screenshots/03_minio_cleaned_parquet.webp) |
| Full monthly cleaning | Process all timestamped monthly batches | Eight batches; input 1,516,948; cleaned 1,516,948 | [04](screenshots/04_all_months_cleaned.png), [05](screenshots/05_minio_monthly_parquet.webp) |
| Q2 aggregation | Aggregate April, May, June into hourly feature rows | 628,048 source readings; 1,850 feature rows; 10.23 s | [06](screenshots/06_quarterly_feature_summary.png), [07](screenshots/07_minio_curated_q2.webp) |
| PostgreSQL storage | Load the curated Parquet data | 1,850 feature rows, 628,048 represented readings | [08](screenshots/08_postgresql_loading.png), [09](screenshots/09_postgresql_verification.png) |
| FastAPI | Swagger endpoint listing and successful feature response | `/health`, `/quarters`, `/features`; API HTTP 200 | [10](screenshots/10_fastapi_documentation.webp), [11](screenshots/11_fastapi_features_response.webp) |
| Docker Compose | Storage, database and API service status | MinIO and API up; PostgreSQL healthy | [12](screenshots/12_docker_services.png) |
| E2E validation | PostgreSQL and API agree on Q2 counts | 1,850 hourly features, 628,048 readings | [13](screenshots/13_database_validation.png), [14](screenshots/14_end_to_end_api.webp) |
| API validation | Incorrect quarter and limit > 100 | HTTP 422 / 422 | [15](screenshots/15_api_validation.png) |
| Database outage | Stop PostgreSQL and call `/health` | HTTP 503 | [16](screenshots/16_database_recovery.png) |
| Recovery | Restart PostgreSQL and repeat `/health` | HTTP 200 | [16](screenshots/16_database_recovery.png) |
| Duplicate prevention | Reload quarterly dataset | Remains 1,850 rows; loader reports 0.42 s | [17](screenshots/17_duplicate_prevention.webp) |

### Earlier ingestion verification

- Initial run: **eight** monthly CSV files uploaded, zero failures, **3.89 seconds**.
- Second run: **zero** uploaded, eight skipped, zero failures, **2.08 seconds**.
- These figures are from the execution logs shared during development; no matching screenshot is included in this pack.

## Performance interpretation

- **Only within-operation timing** was logged. Individual timings should not be added together to claim a complete pipeline SLA because environment/setup and download overhead may differ between runs.
- Snappy-compressed Parquet, partitioning by month and coarse hourly aggregation are plausible storage and processing optimizations; **no before/after benchmark has been performed to quantify their benefit**.
- Q2 processing concerns **628,048 readings**, whereas the complete source has **1,516,948 readings**. These figures measure different scopes.

## Error handling and protection

1. Python ingestion checks SHA-256 metadata to skip unchanged source objects and retries failed uploads.
2. Spark validates source columns, timestamps, essential values and monthly file membership; records data-quality metrics.
3. PostgreSQL loader checks report and record totals, deletes/reinserts the target quarter in a single transaction and confirms row counts.
4. FastAPI applies input validation (HTTP 422) and returns a controlled 503 response during database unavailability.
5. Persistent PostgreSQL and MinIO volumes preserve locally stored data through container restarts.

## Limitations

The zero-invalid and zero-duplicate observations reflect the **implemented checks** (e.g., essential fields and exact duplicates); they do not prove every sensor reading meets all industrial-domain constraints. The outage test validates controlled error reporting and manual recovery, not automatic failover.

## Recommended screenshot selection for a short portfolio narrative

- [04](screenshots/04_all_months_cleaned.png) — complete data volume and monthly processing
- [06](screenshots/06_quarterly_feature_summary.png) — 628,048 readings to 1,850 features
- [09](screenshots/09_postgresql_verification.png) — stored results verified with SQL
- [11](screenshots/11_fastapi_features_response.webp) — delivery via API
- [15](screenshots/15_api_validation.png) and [16](screenshots/16_database_recovery.png) — error handling and recovery
- [17](screenshots/17_duplicate_prevention.webp) — rerun safety

> **Privacy reminder before publishing:** Some command-line screenshots contain Windows folder paths and a local user name. Review them before uploading to a public repository.
