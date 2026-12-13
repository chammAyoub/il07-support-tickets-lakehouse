# Lakehouse Module (`lakehouse/`) — MinIO & Apache Hudi

**Owner:** Mohamed BAILLA (*Étudiant 2 — Data Lake MinIO & Lakehouse Apache Hudi*)

## Storage Layout (`s3a://lakehouse/`)

| Zone | S3A URI | Format | Purpose |
| :--- | :--- | :--- | :--- |
| **Bronze (Tickets)** | `s3a://lakehouse/bronze/tickets` | Parquet / JSON (append) | Immutable raw arrivals from Kafka topic `tickets` |
| **Bronze (Updates)** | `s3a://lakehouse/bronze/updates` | Parquet / JSON (append) | Immutable raw status transitions from `mises_a_jour_tickets` |
| **Silver** | `s3a://lakehouse/silver/tickets_hudi` | Apache Hudi (`MERGE_ON_READ`) | Deduplicated & NLP-classified tickets (`recordkey=ticket_id`, `precombine=updated_at`, `partitionpath=predicted_category`, `PartialUpdateAvroPayload` + `GLOBAL_SIMPLE`) |
| **Gold (SLA)** | `s3a://lakehouse/gold/sla_by_category` | Apache Hudi (`COPY_ON_WRITE`) | Aggregated MTTR & SLA compliance by category and priority |
| **Gold (Volumes)** | `s3a://lakehouse/gold/daily_volumes` | Apache Hudi (`COPY_ON_WRITE`) | Daily ticket volume & resolution counts |
| **Models** | `s3a://lakehouse/models/nlp_pipeline` | Spark MLlib | Saved NLP classification pipeline |

## Integration API for `spark_jobs/` (Ayoub CHAMMAKH)

```python
from lakehouse.spark_hudi_session import get_spark_session, get_lakehouse_paths
from lakehouse.hudi_tables import write_bronze_raw, upsert_silver_hudi, write_gold_hudi

spark = get_spark_session(app_name="IL07-Streaming", with_kafka=True)
write_bronze_raw(raw_df, source="tickets")
upsert_silver_hudi(enriched_df)
```

- `normalize_ticket_records()` normalizes both French Kafka payloads (`texte`, `categorie`, `priorite`, `statut`, `nouveau_statut`, `date_creation`, `date_mise_a_jour`) and English schemas (`description`, `predicted_category`, `predicted_priority`, `status`, `created_at`, `updated_at`, `resolved_at`).
- `upsert_silver_hudi()` handles **both** cross-batch partial status updates (via `PartialUpdateAvroPayload` + `GLOBAL_SIMPLE` + existing Silver join) **and** same-micro-batch arrivals + updates (`_coalesce_within_batch()`).
- `write_bronze_raw()` automatically decodes raw Kafka `BinaryType` columns (`key`, `value`) to UTF-8 strings.

### Real Kafka (`Imane`) → Bronze & Silver Hudi (`Mohamed`) Replay Test

1. Start Kafka and MinIO:
   ```bash
   docker compose up -d kafka minio minio-init
   ```
2. Prepare tickets and publish the 3 real test tickets + 2 status resolutions (`T000001`, `T000002`, `T000003`):
   ```bash
   python ingestion/prepare_tickets.py
   python ingestion/producer_tickets.py
   python ingestion/producer_updates.py
   ```
3. Consume both Kafka topics (`kafka:29092`) and verify Bronze archiving + Silver Hudi single-row partial updates:
   ```bash
   docker run --rm -u 0 --network il07-support-tickets-lakehouse_default \
     -v "${PWD}:/app" -v il07_spark_ivy:/tmp/.ivy2 -w /app \
     -e HOME=/tmp -e PYTHONPATH=/app \
     -e MINIO_ENDPOINT=http://minio:9000 \
     -e MINIO_ROOT_USER=minioadmin -e MINIO_ROOT_PASSWORD=minioadmin \
     -e MINIO_BUCKET=lakehouse -e KAFKA_BOOTSTRAP_SERVERS=kafka:29092 \
     apache/spark:3.5.3-python3 /opt/spark/bin/spark-submit \
     --conf spark.jars.ivy=/tmp/.ivy2 \
     --packages org.apache.hudi:hudi-spark3.5-bundle_2.12:0.15.0,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
     lakehouse/verify_kafka_to_hudi.py
   ```

## Handoff for Airflow & BI (`Zainab ERROSSAFI`)

### 1. Gold Hudi Table Paths & Schemas

1. **SLA & MTTR by Category/Priority:** `s3a://lakehouse/gold/sla_by_category`
   - Hudi Table Type: `COPY_ON_WRITE` (`recordkey = metric_key`, `precombine = computed_at`)
   - Columns: `metric_key`, `predicted_category`, `predicted_priority`, `total_tickets`, `open_tickets_count`, `resolved_tickets_count`, `avg_resolution_hours`, `sla_breach_count`, `sla_compliance_pct`, `computed_at`
2. **Daily Ticket & Resolution Volumes:** `s3a://lakehouse/gold/daily_volumes`
   - Hudi Table Type: `COPY_ON_WRITE` (`recordkey = volume_key`, `partitionpath = ticket_date`, `precombine = computed_at`)
   - Columns: `volume_key`, `ticket_date`, `predicted_category`, `ticket_count`, `resolved_count`, `computed_at`

### 2. Weekly Airflow Compaction & Commit Cleaning Command (`weekly_retrain_compaction.py`)

For the `hudi_compaction` task in `airflow/dags/weekly_retrain_compaction.py`, invoke `lakehouse/hudi_maintenance.py` via `spark-submit` (with `PYTHONPATH` set to the project root and `MINIO_*` environment variables loaded from `.env`):

```bash
/opt/spark/bin/spark-submit \
  --conf spark.jars.ivy=/tmp/.ivy2 \
  --packages org.apache.hudi:hudi-spark3.5-bundle_2.12:0.15.0,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 \
  /opt/spark/work-dir/lakehouse/hudi_maintenance.py \
  --action all --retain-commits 5
```

*(If Airflow triggers jobs on a running Spark container via Docker socket, prefix with `docker exec -e PYTHONPATH=/opt/spark/work-dir il07-spark ...`.)*

## Common Maintenance Commands

Generate the 500-ticket Day-2 Gold seed tables in MinIO:

```bash
python -m lakehouse.hudi_maintenance --action seed-gold --seed-rows 500
```

Run Hudi compaction, cleaner, and commit timeline inspection:

```bash
python -m lakehouse.hudi_maintenance --action all --retain-commits 5
```
