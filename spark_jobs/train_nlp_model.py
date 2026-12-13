"""Entraîne les modèles de catégorie et de priorité des tickets."""

import argparse

from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import MulticlassClassificationEvaluator
from pyspark.ml.feature import (
    HashingTF,
    IDF,
    IndexToString,
    RegexTokenizer,
    StopWordsRemover,
    StringIndexer,
)
from pyspark.sql import functions as F

from lakehouse.spark_hudi_session import get_lakehouse_paths, get_spark_session


def lire_tickets(spark, chemin_csv):
    """Charge le texte et les deux réponses connues pour chaque ticket."""
    donnees = spark.read.option("header", True).csv(chemin_csv)
    if "\ufeffdescription" in donnees.columns:
        donnees = donnees.withColumnRenamed("\ufeffdescription", "description")
    colonnes = ["description", "category", "priority"]

    for colonne in colonnes:
        if colonne not in donnees.columns:
            raise ValueError(f"Colonne manquante dans le CSV : {colonne}")

    tickets = donnees.select(
        F.trim("description").alias("description"),
        F.upper(F.trim("category")).alias("category"),
        F.upper(F.trim("priority")).alias("priority"),
    )

    tickets = tickets.dropna()
    tickets = tickets.filter("description <> '' AND category <> ''")
    tickets = tickets.replace(
        {
            "BASSE": "LOW",
            "MOYENNE": "MEDIUM",
            "HAUTE": "HIGH",
            "CRITIQUE": "CRITICAL",
        },
        subset=["priority"],
    ).filter("priority IN ('LOW', 'MEDIUM', 'HIGH', 'CRITICAL')")
    return tickets.dropDuplicates()


def entrainer_classifieur(entrainement, test, cible, nombre_test):
    """Apprend à prédire une réponse : category ou priority."""
    colonne_label = f"{cible}_label"
    colonne_prediction = f"{cible}_prediction"

    # Spark utilise des numéros pour représenter les réponses connues.
    indexeur = StringIndexer(
        inputCol=cible,
        outputCol=colonne_label,
        handleInvalid="skip",
    ).fit(entrainement)

    if len(indexeur.labels) < 2:
        raise ValueError(f"Il faut au moins deux valeurs différentes pour {cible}.")

    entrainement_etiquete = indexeur.transform(entrainement)
    test_etiquete = indexeur.transform(test)

    classifieur = LogisticRegression(
        featuresCol="features",
        labelCol=colonne_label,
        predictionCol=colonne_prediction,
        probabilityCol=f"{cible}_probability",
        rawPredictionCol=f"{cible}_scores",
        maxIter=25,
        regParam=0.05,
    ).fit(entrainement_etiquete)

    predictions = classifieur.transform(test_etiquete)
    nombre_evalue = predictions.count()

    if nombre_evalue == 0:
        raise ValueError(f"Aucun ticket de test évaluable pour {cible}.")

    evaluateur = MulticlassClassificationEvaluator(
        labelCol=colonne_label,
        predictionCol=colonne_prediction,
        metricName="accuracy",
    )
    accuracy = evaluateur.evaluate(predictions)
    f1 = evaluateur.setMetricName("f1").evaluate(predictions)

    print(
        f"{cible} : accuracy={accuracy:.3f}, F1 pondéré={f1:.3f} "
        f"({nombre_evalue}/{nombre_test} tickets de test évalués)"
    )

    # Convertit la prédiction numérique en texte, par exemple 2 → HIGH.
    lire_prediction = IndexToString(
        inputCol=colonne_prediction,
        outputCol=f"predicted_{cible}",
        labels=indexeur.labels,
    )
    return classifieur, lire_prediction


def entrainer_modele(tickets):
    """Prépare le texte une fois, puis entraîne les deux classifieurs."""
    entrainement, test = tickets.randomSplit([0.8, 0.2], seed=42)
    nombre_test = test.count()

    if entrainement.isEmpty() or nombre_test == 0:
        raise ValueError("Ajoute des tickets pour avoir un jeu de test et d'entraînement.")

    etapes_texte = [
        RegexTokenizer(inputCol="description", outputCol="mots"),
        StopWordsRemover(inputCol="mots", outputCol="mots_utiles"),
        HashingTF(inputCol="mots_utiles", outputCol="frequences", numFeatures=4096),
        IDF(inputCol="frequences", outputCol="features"),
    ]

    preparation_texte = Pipeline(stages=etapes_texte).fit(entrainement)
    entrainement = preparation_texte.transform(entrainement)
    test = preparation_texte.transform(test)

    etapes_modele = list(preparation_texte.stages)
    for cible in ("category", "priority"):
        classifieur, lire_prediction = entrainer_classifieur(
            entrainement, test, cible, nombre_test
        )
        etapes_modele.extend([classifieur, lire_prediction])

    return PipelineModel(stages=etapes_modele)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", required=True, help="Chemin du CSV étiqueté")
    parser.add_argument("--model-path", default=get_lakehouse_paths()["models_nlp"])
    parser.add_argument("--overwrite", action="store_true", help="Remplacer le modèle existant")
    args = parser.parse_args()

    spark = get_spark_session("IL07-Train-NLP")
    try:
        tickets = lire_tickets(spark, args.input)
        modele = entrainer_modele(tickets)

        sauvegarde = modele.write()
        if args.overwrite:
            sauvegarde = sauvegarde.overwrite()
        sauvegarde.save(args.model_path)

        print(f"Modèle enregistré dans {args.model_path}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()