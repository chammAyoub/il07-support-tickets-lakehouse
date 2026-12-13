"""Read Silver and publish SLA and daily volumes in the two Gold Hudi tables."""

import argparse
import os
from itertools import islice

from lakehouse.hudi_tables import hudi_table_exists, write_gold_hudi
from lakehouse.spark_hudi_session import get_lakehouse_paths, get_spark_session



def publier_postgres(tickets):
    """Copie une vue par ticket dans la table que lit Superset."""
    import psycopg2
    from psycopg2.extras import execute_values

    lignes = tickets.selectExpr(
        "ticket_id", "predicted_category AS category",
        "predicted_priority AS priority_pred", "status", "created_at",
        "CAST(resolution_hours AS DECIMAL(12,2)) AS resolution_hours",
        "CAST(sla_target_hours AS DECIMAL(12,2)) AS sla_target_hours",
    ).toLocalIterator()

    connexion = psycopg2.connect(
        host=os.environ["KPI_DB_HOST"],
        port=os.getenv("KPI_DB_PORT", "5432"),
        dbname=os.getenv("KPI_DB_NAME", "kpi"),
        user=os.getenv("KPI_DB_USER", "kpi"),
        password=os.environ["KPI_DB_PASSWORD"],
    )
    try:
        with connexion, connexion.cursor() as curseur:
            curseur.execute("""
                CREATE TABLE IF NOT EXISTS gold_tickets_live (
                    ticket_id TEXT PRIMARY KEY,
                    category TEXT,
                    priority_pred TEXT,
                    status TEXT,
                    created_at TIMESTAMP,
                    resolution_hours NUMERIC,
                    sla_target_hours NUMERIC
                )
            """)
            curseur.execute("CREATE TEMP TABLE tickets_a_publier (LIKE gold_tickets_live)")
            while True:
                lot = list(islice(lignes, 500))
                if not lot:
                    break
                execute_values(curseur, "INSERT INTO tickets_a_publier VALUES %s", lot)

            # PostgreSQL publie le nouveau snapshot en une transaction.
            curseur.execute("TRUNCATE gold_tickets_live")
            curseur.execute("INSERT INTO gold_tickets_live SELECT * FROM tickets_a_publier")
        print("PostgreSQL : gold_tickets_live actualisée.", flush=True)
    finally:
        connexion.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--publish-postgres", action="store_true")
    args = parser.parse_args()
    spark = get_spark_session("IL07-Gold-SLA")
    try:
        spark.conf.set("spark.sql.session.timeZone", "UTC")
        silver = get_lakehouse_paths()["silver_tickets"]
        if not hudi_table_exists(spark, silver):
            raise ValueError("Silver is empty. Run the streaming pipeline before computing Gold.")
        tickets = spark.read.format("hudi").load(silver)
        tickets.createOrReplaceTempView("tickets")

        # A ticket counts towards compliance only if we can measure it against its SLA.
        sla = spark.sql("""
            WITH measured AS (
                SELECT predicted_category, predicted_priority, status, sla_target_hours,
                       CASE WHEN status IN ('RESOLVED', 'CLOSED') AND resolution_hours >= 0
                            THEN resolution_hours END AS duration
                FROM tickets
            )
            SELECT concat_ws('_', predicted_category, predicted_priority) AS metric_key,
                   predicted_category, predicted_priority,
                   COUNT(*) AS total_tickets,
                   COUNT_IF(status IN ('OPEN', 'IN_PROGRESS')) AS open_tickets_count,
                   COUNT_IF(status IN ('RESOLVED', 'CLOSED')) AS resolved_tickets_count,
                   ROUND(AVG(duration), 2) AS avg_resolution_hours,
                   COUNT_IF(sla_target_hours > 0 AND duration > sla_target_hours) AS sla_breach_count,
                   ROUND(100.0 * COUNT_IF(sla_target_hours > 0 AND duration <= sla_target_hours)
                         / NULLIF(COUNT_IF(sla_target_hours > 0 AND duration IS NOT NULL), 0), 2)
                       AS sla_compliance_pct,
                   CURRENT_TIMESTAMP() AS computed_at
            FROM measured
            GROUP BY predicted_category, predicted_priority
        """)
        volumes = spark.sql("""
            SELECT concat_ws('_', date_format(created_at, 'yyyy-MM-dd'), predicted_category) AS volume_key,
                   date_format(created_at, 'yyyy-MM-dd') AS ticket_date,
                   predicted_category, COUNT(*) AS ticket_count,
                   COUNT_IF(status IN ('RESOLVED', 'CLOSED')) AS resolved_count,
                   CURRENT_TIMESTAMP() AS computed_at
            FROM tickets
            WHERE created_at IS NOT NULL
            GROUP BY date_format(created_at, 'yyyy-MM-dd'), predicted_category
        """)
        sla_count = write_gold_hudi(sla, table_name="sla_by_category", recordkey="metric_key")
        volume_count = write_gold_hudi(
            volumes, table_name="daily_volumes", recordkey="volume_key", partitionpath="ticket_date"
        )
        if args.publish_postgres:
            publier_postgres(tickets)
        sla.orderBy("predicted_category", "predicted_priority").show(truncate=False)
        print(f"Gold: {sla_count} groupes SLA, {volume_count} groupes jour/catégorie.", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
