#!/bin/bash
set -e

airflow db migrate

airflow users create \
  --username "${AIRFLOW_ADMIN_USER:?AIRFLOW_ADMIN_USER manquant dans .env}" \
  --password "${AIRFLOW_ADMIN_PASSWORD:?AIRFLOW_ADMIN_PASSWORD manquant dans .env}" \
  --firstname "${AIRFLOW_ADMIN_FIRSTNAME:?AIRFLOW_ADMIN_FIRSTNAME manquant dans .env}" \
  --lastname "${AIRFLOW_ADMIN_LASTNAME:?AIRFLOW_ADMIN_LASTNAME manquant dans .env}" \
  --role Admin \
  --email "${AIRFLOW_ADMIN_EMAIL:?AIRFLOW_ADMIN_EMAIL manquant dans .env}" || true

airflow scheduler &
exec airflow webserver