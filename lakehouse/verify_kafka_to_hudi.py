"""Replay real Kafka events from Imane's producers into MinIO Bronze and Silver Apache Hudi."""

from __future__ import annotations

import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

from lakehouse.hudi_tables import upsert_silver_hudi, write_bronze_raw
from lakehouse.spark_hudi_session import get_lakehouse_paths, get_spark_session

KAFKA_TICKET_SCHEMA = StructType(
    [
        StructField("ticket_id", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("channel", StringType(), True),
        StructField("product", StringType(), True),
        StructField("subject", StringType(), True),
        StructField("description", StringType(), True),
        StructField("texte", StringType(), True),
        StructField("categorie", StringType(), True),
        StructField("category", StringType(), True),
        StructField("predicted_category", StringType(), True),
        StructField("intent", StringType(), True),
        StructField("priorite", StringType(), True),
        StructField("priority", StringType(), True),
        StructField("predicted_priority", StringType(), True),
        StructField("statut", StringType(), True),
        StructField("status", StringType(), True),
        StructField("date_creation", StringType(), True),
        StructField("created_at", StringType(), True),
        StructField("updated_at", StringType(), True),
        StructField("resolved_at", StringType(), True),
        StructField("sla_target_hours", DoubleType(), True),
    ]
)

KAFKA_UPDATE_SCHEMA = StructType(
    [
        StructField("ticket_id", StringType(), True),
        StructField("ancien_statut", StringType(), True),
        StructField("nouveau_statut", StringType(), True),
        StructField("status", StringType(), True),
        StructField("assigned_agent", StringType(), True),
        StructField("resolution_notes", StringType(), True),
        StructField("date_mise_a_jour", StringType(), True),
        StructField("updated_at", StringType(), True),
        StructField("resolved_at", StringType(), True),
    ]
)


def _read_kafka_topic(spark: SparkSession, bootstrap_servers: str, topic: str, schema: StructType) -> DataFrame:
    """Read all committed records from a Kafka topic and parse the JSON payload."""
    raw_df = (
        spark.read.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("endingOffsets", "latest")
        .load()
    )

    parsed = (
        raw_df.select(
            F.col("key").cast(StringType()).alias("kafka_key"),
            F.col("value").cast(StringType()).alias("raw_json"),
            F.col("topic").alias("kafka_topic"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("timestamp").alias("kafka_timestamp"),
            F.from_json(F.col("value").cast(StringType()), schema).alias("payload"),
        )
        .select("payload.*", "kafka_topic", "kafka_partition", "kafka_offset", "kafka_timestamp")
        .filter(F.col("ticket_id").isNotNull())
    )
    return parsed


def run_kafka_to_hudi_verification() -> None:
    """Consume real Kafka topics ('tickets' & 'mises_a_jour_tickets') and validate Bronze + Silver Hudi."""
    bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
    paths = get_lakehouse_paths()
    spark = get_spark_session(app_name="IL07-Kafka-To-Hudi-Verify", with_kafka=True)

    try:
        print(f"[Kafka->Hudi] Reading topics from {bootstrap_servers}...")
        tickets_df = _read_kafka_topic(spark, bootstrap_servers, "tickets", KAFKA_TICKET_SCHEMA)
        updates_df = _read_kafka_topic(spark, bootstrap_servers, "mises_a_jour_tickets", KAFKA_UPDATE_SCHEMA)

        tickets_count = tickets_df.count()
        updates_count = updates_df.count()
        print(f"[Kafka->Hudi] Consumed {tickets_count} ticket event(s) and {updates_count} update event(s).")
        assert tickets_count >= 3, f"Expected >= 3 events in 'tickets', got {tickets_count}"
        assert updates_count >= 2, f"Expected >= 2 events in 'mises_a_jour_tickets', got {updates_count}"

        # 1. Archive both event streams in Bronze
        bronze_t_written = write_bronze_raw(tickets_df, source="tickets")
        bronze_u_written = write_bronze_raw(updates_df, source="updates")
        assert bronze_t_written == tickets_count
        assert bronze_u_written == updates_count

        bronze_tickets_stored = spark.read.parquet(paths["bronze_tickets"])
        bronze_updates_stored = spark.read.parquet(paths["bronze_updates"])
        for expected_id in ("T000001", "T000002", "T000003"):
            assert bronze_tickets_stored.filter(F.col("ticket_id") == expected_id).count() >= 1, (
                f"Missing {expected_id} in Bronze tickets"
            )
        for updated_id in ("T000001", "T000002"):
            assert bronze_updates_stored.filter(F.col("ticket_id") == updated_id).count() >= 1, (
                f"Missing {updated_id} in Bronze updates"
            )
        print(
            "[PASS] Bronze verified: both 'bronze/tickets' and 'bronze/updates' archived real Kafka payloads."
        )

        # 2. Upsert arrivals then status updates into Silver Apache Hudi
        upsert_silver_hudi(tickets_df)
        upsert_silver_hudi(updates_df)

        # 3. Validate Silver Hudi: 1 row per ticket_id, preserved description & category after resolution
        silver_df = spark.read.format("hudi").load(paths["silver_tickets"])
        target_ids = ["T000001", "T000002", "T000003"]
        replay_df = silver_df.filter(F.col("ticket_id").isin(target_ids)).orderBy("ticket_id")
        replay_df.select(
            "ticket_id",
            "status",
            "predicted_category",
            "predicted_priority",
            "sla_target_hours",
            "resolution_hours",
            F.substring("description", 1, 45).alias("description_preview"),
        ).show(truncate=False)

        rows = {row["ticket_id"]: row for row in replay_df.collect()}
        assert replay_df.count() == 3 and len(rows) == 3, (
            f"Expected strictly 1 Silver row per ticket_id (3 total), got {replay_df.count()}"
        )

        # T000001: resolved after ~1h (HIGH SLA = 8h -> SLA respected)
        t1 = rows["T000001"]
        assert t1["status"] == "RESOLVED", f"T000001 expected RESOLVED, got {t1['status']}"
        assert t1["description"] and t1["description"].strip(), "T000001 description was lost!"
        assert t1["predicted_category"] and t1["predicted_category"] != "UNCATEGORIZED", (
            f"T000001 category lost: {t1['predicted_category']}"
        )
        assert t1["predicted_priority"] == "HIGH", f"T000001 priority mismatch: {t1['predicted_priority']}"
        assert t1["sla_target_hours"] == 8.0, f"T000001 SLA mismatch: {t1['sla_target_hours']}"
        assert t1["resolution_hours"] is not None and t1["resolution_hours"] <= 8.0, (
            f"T000001 expected SLA compliant resolution_hours <= 8.0, got {t1['resolution_hours']}"
        )

        # T000002: resolved after ~10h (HIGH SLA = 8h -> SLA breach)
        t2 = rows["T000002"]
        assert t2["status"] == "RESOLVED", f"T000002 expected RESOLVED, got {t2['status']}"
        assert t2["description"] and t2["description"].strip(), "T000002 description was lost!"
        assert t2["predicted_category"] and t2["predicted_category"] != "UNCATEGORIZED", (
            f"T000002 category lost: {t2['predicted_category']}"
        )
        assert t2["predicted_priority"] == "HIGH", f"T000002 priority mismatch: {t2['predicted_priority']}"
        assert t2["sla_target_hours"] == 8.0, f"T000002 SLA mismatch: {t2['sla_target_hours']}"
        assert t2["resolution_hours"] is not None and t2["resolution_hours"] > 8.0, (
            f"T000002 expected SLA breach resolution_hours > 8.0, got {t2['resolution_hours']}"
        )

        # T000003: remains OPEN
        t3 = rows["T000003"]
        assert t3["status"] == "OPEN", f"T000003 expected OPEN, got {t3['status']}"
        assert t3["description"] and t3["description"].strip(), "T000003 description was lost!"
        assert t3["predicted_category"] and t3["predicted_category"] != "UNCATEGORIZED", (
            f"T000003 category lost: {t3['predicted_category']}"
        )
        assert t3["resolution_hours"] is None, f"T000003 expected None resolution_hours, got {t3['resolution_hours']}"

        print(
            "[PASS] Real Kafka -> Bronze & Silver Hudi verified: "
            "1 row/ticket, description & category preserved, SLA OK (T000001) & SLA breach (T000002) accurate."
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    run_kafka_to_hudi_verification()
