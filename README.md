# IL-07 — Classification des tickets de support

Projet Big Data de la filière Ingénierie Logicielle à la Faculté des Sciences d’Agadir, Université Ibn Zohr.

La plateforme classe les tickets à leur arrivée, suit leurs changements de statut et mesure le respect des délais de résolution convenus avec le service support (SLA).

## Architecture

```text
Producteurs Python → Kafka → Spark Structured Streaming
                                  │
                                  ├─ Bronze sur MinIO : événements bruts
                                  └─ Silver Hudi : une fiche par ticket
                                              ↓
                                       Spark SQL / Gold
                                              ↓
                                      PostgreSQL → Superset
```

Le projet utilise les textes de Bitext Customer Support et les métadonnées opérationnelles du Customer Support Ticket Dataset. Le modèle Spark MLlib prédit la catégorie et la priorité à partir de la description. Les priorités du CSV d’entraînement sont simulées.

Airflow exécute le calcul Gold, le contrôle qualité et le rapport SLA dans le DAG quotidien. Le DAG hebdomadaire réentraîne le modèle et lance la maintenance Hudi.

## Mise en route sur Windows

### 1. Préparer Docker et la configuration locale

Démarrer Docker Desktop en mode conteneurs Linux. Ouvrir PowerShell à la racine du dépôt et créer `.env` au premier démarrage.

```powershell
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
```

Compléter les paramètres Airflow, Superset, PostgreSQL et MinIO à partir de `.env.example`. En particulier, renseigner les cinq champs du compte Airflow (`AIRFLOW_ADMIN_USER`, `AIRFLOW_ADMIN_PASSWORD`, `AIRFLOW_ADMIN_FIRSTNAME`, `AIRFLOW_ADMIN_LASTNAME`, `AIRFLOW_ADMIN_EMAIL`).

Ajouter les deux lignes suivantes au `.env` local. Elles permettent à Docker Compose de charger la configuration principale et son complément Spark dans la même commande.

```dotenv
COMPOSE_PATH_SEPARATOR=,
COMPOSE_FILE=docker-compose.yml,compose.spark.yml
```

Sur le PC de démonstration, le serveur web Airflow a démarré avec ces réglages locaux.

```dotenv
AIRFLOW__WEBSERVER__WORKERS=1
AIRFLOW__WEBSERVER__WEB_SERVER_MASTER_TIMEOUT=300
```

### 2. Démarrer la plateforme

```powershell
docker compose up -d --build
docker compose ps -a
```

Au premier démarrage, Docker construit les images et Airflow initialise sa base. Vérifier que Kafka, MinIO, PostgreSQL, Airflow et Superset tournent. Le conteneur `minio-init` termine normalement avec `Exited (0)`.

| Interface | Adresse locale |
| --- | --- |
| Airflow | http://localhost:8085 |
| Superset | http://localhost:8088 |
| Console MinIO | http://localhost:9001 |

Les identifiants de connexion proviennent du `.env` local. Spark et Java sont fournis par le conteneur Airflow.

## Démonstration

### 1. Alimenter Silver sur une installation neuve

Sur le PC où la démo a déjà produit les trois tickets dans Silver, passer directement à l’étape 2. Garder les volumes Docker et le checkpoint de la démo.

Pour une première exécution, installer Python 3.11 sur Windows, puis préparer l’environnement des producteurs.

```powershell
py -3.11 -m venv .venv
$python = ".\.venv\Scripts\python.exe"
& $python -m pip install pandas numpy kafka-python
```

Créer les deux topics Kafka et préparer les fichiers de démo.

```powershell
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --create --if-not-exists --topic tickets --partitions 3 --replication-factor 1
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --create --if-not-exists --topic mises_a_jour_tickets --partitions 3 --replication-factor 1
& $python ingestion/prepare_tickets.py
```

Entraîner le modèle sur cette installation neuve, envoyer les créations, puis traiter le premier lot.

```powershell
docker compose exec -T -w /opt/il07 airflow python -m spark_jobs.train_nlp_model --input data/train_tickets.csv

& $python ingestion/producer_tickets.py
docker compose exec -T -w /opt/il07 airflow python -m spark_jobs.streaming_pipeline --bootstrap kafka:29092 --checkpoint /opt/airflow/checkpoints/il07 --available-now
```

Envoyer les deux résolutions et relancer Spark avec le même checkpoint. Spark reprend sa lecture de Kafka à la position enregistrée.

```powershell
& $python ingestion/producer_updates.py
docker compose exec -T -w /opt/il07 airflow python -m spark_jobs.streaming_pipeline --bootstrap kafka:29092 --checkpoint /opt/airflow/checkpoints/il07 --available-now
```

Sur ce scénario neuf, le premier passage classifie trois créations et le second applique deux mises à jour. Silver contient ensuite deux tickets résolus et un ticket ouvert.

### 2. Calculer Gold et afficher le tableau de bord

Une fois la page de connexion Airflow accessible, lancer le DAG quotidien manuellement.

```powershell
$jour = Get-Date -Format yyyy-MM-dd
docker compose exec -T airflow airflow dags test sla_daily_report $jour
```

Attendre `DagRun Finished` avec `state=success`. Le DAG écrit les agrégats Gold dans Hudi, publie les données pour Superset dans la table PostgreSQL `gold_tickets_live` et enregistre le rapport dans `sla_report_daily`.

Une fois Superset accessible, connecter le dashboard aux données publiées.

```powershell
Get-Content dashboards/connect_live.py -Raw | docker compose exec -T superset python -
```

Dans Superset, ouvrir **Dashboards → Suivi des tickets et SLA**. Vérifier les deux tickets résolus et le ticket ouvert. Le taux de conformité et le nombre d’alertes dépendent des seuils SLA enregistrés. La répétition validée a donné 100 % de conformité et zéro dépassement sur ce jeu de démo.

### 3. Tester le DAG hebdomadaire

```powershell
$jour = Get-Date -Format yyyy-MM-dd
docker compose exec -T airflow airflow dags test weekly_retrain_compaction $jour
```

Cette exécution remplace le modèle enregistré dans MinIO et lance la maintenance Hudi. Vérifier que `retrain_nlp` et `hudi_compaction` sont en `SUCCESS`.

## Structure du dépôt et contributions

| Membre | Responsabilité principale | Fichiers |
| --- | --- | --- |
| Imane Zory | Données et ingestion Kafka | `data/`, `ingestion/` |
| Mohamed Bailla | MinIO, Bronze et tables Apache Hudi | `lakehouse/` |
| Ayoub Chammakh | Entraînement MLlib, streaming et agrégations SLA | `spark_jobs/` |
| Zainab Errossafi | Orchestration Airflow et tableau de bord | `airflow/`, `dashboards/`, `superset/` |

L’intégration et Docker Compose sont réalisés collectivement. Les fichiers `.env`, les identifiants et les fichiers générés pendant la démo restent locaux.
