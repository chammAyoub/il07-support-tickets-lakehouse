"""Lit les événements Kafka et alimente Bronze et Silver."""

import argparse

from pyspark.ml import PipelineModel
from pyspark.sql import functions as F

from lakehouse.hudi_tables import (
    hudi_table_exists,
    upsert_silver_hudi,
    write_bronze_raw,
)
from lakehouse.spark_hudi_session import get_lakehouse_paths, get_spark_session


TOPIC_TICKETS = "tickets"
TOPIC_STATUTS = "mises_a_jour_tickets"
SCHEMA_TICKET = """
    ticket_id STRING,
    customer_id STRING,
    channel STRING,
    product STRING,
    subject STRING,
    description STRING,
    texte STRING,
    intent STRING,
    status STRING,
    statut STRING,
    nouveau_statut STRING,
    assigned_agent STRING,
    resolution_notes STRING,
    created_at STRING,
    date_creation STRING,
    updated_at STRING,
    date_mise_a_jour STRING,
    resolved_at STRING,
    sla_target_hours DOUBLE
"""


def lire_json(messages):
    """Transforme le JSON en colonnes et vérifie l'identifiant du ticket."""
    tickets = messages.select(
        "event_key",
        F.from_json("raw_json", SCHEMA_TICKET).alias("ticket"),
    ).select("event_key", "ticket.*")

    return tickets.filter(
        (F.length(F.trim("ticket_id")) > 0)
        & (F.col("ticket_id") == F.col("event_key"))
    ).drop("event_key")


def traiter_lot(lot, numero_lot, modele):
    """Archive les messages, puis traite les créations et les changements de statut."""
    creations_brutes = lot.filter(F.col("topic") == TOPIC_TICKETS)
    statuts_bruts = lot.filter(F.col("topic") == TOPIC_STATUTS)

    nb_creations = write_bronze_raw(creations_brutes, source="tickets")
    nb_statuts = write_bronze_raw(statuts_bruts, source="updates")

    creations = lire_json(creations_brutes).withColumn(
        "description", F.coalesce("description", "texte")
    )
    creations = creations.filter(F.length(F.trim("description")) > 0)

    predictions = modele.transform(creations)
    nb_classifies = upsert_silver_hudi(predictions)

    # Les créations du lot sont déjà en Silver quand on applique les statuts.
    nb_mis_a_jour = 0
    chemin_silver = get_lakehouse_paths()["silver_tickets"]
    spark = lot.sparkSession

    if nb_statuts > 0 and hudi_table_exists(spark, chemin_silver):
        ids_connus = spark.read.format("hudi").load(chemin_silver).select("ticket_id")
        statuts = lire_json(statuts_bruts)
        statuts_connus = statuts.join(ids_connus, "ticket_id", "left_semi")
        nb_mis_a_jour = upsert_silver_hudi(statuts_connus)

    print(
        f"Lot {numero_lot} | Bronze : {nb_creations} créations, {nb_statuts} statuts"
        f" | Silver : {nb_classifies} tickets classifiés, {nb_mis_a_jour} mis à jour",
        flush=True,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--model-path", default=get_lakehouse_paths()["models_nlp"])
    parser.add_argument("--checkpoint", default="checkpoints/tickets")
    parser.add_argument("--available-now", action="store_true")
    args = parser.parse_args()

    spark = get_spark_session("IL07-Streaming", with_kafka=True)
    try:
        modele = PipelineModel.load(args.model_path)

        flux = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", args.bootstrap)
            .option("subscribe", f"{TOPIC_TICKETS},{TOPIC_STATUTS}")
            .option("startingOffsets", "earliest")
            .load()
            .selectExpr(
                "CAST(key AS STRING) AS event_key",
                "CAST(value AS STRING) AS raw_json",
                "topic",
                "partition",
                "offset",
                "timestamp AS kafka_timestamp",
            )
        )

        def traiter(lot, numero_lot):
            lot.persist()
            try:
                traiter_lot(lot, numero_lot, modele)
            finally:
                lot.unpersist()

        ecriture = flux.writeStream.option(
            "checkpointLocation", args.checkpoint
        ).foreachBatch(traiter)

        if args.available_now:
            ecriture = ecriture.trigger(availableNow=True)
        else:
            ecriture = ecriture.trigger(processingTime="10 seconds")

        ecriture.start().awaitTermination()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()