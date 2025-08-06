#!/usr/bin/env bash

# This script initializes the Airflow database, creates a default admin user,
# and registers the necessary connections.  It is intended to run inside
# the Airflow container during the `airflow-init` phase.  Each command
# will abort the script on failure except for the user creation, which
# deliberately allows an existing user without causing an error.

set -euo pipefail

echo "[init-airflow] Upgrading Airflow database..."
airflow db upgrade

echo "[init-airflow] Creating admin user (idempotent)..."
airflow users create \
  --username admin \
  --password admin \
  --firstname Admin \
  --lastname Admin \
  --role Admin \
  --email admin@admin.com || true

echo "[init-airflow] Adding postgres_rural connection..."
airflow connections add postgres_rural \
  --conn-type postgres \
  --conn-host postgres-rural \
  --conn-login rural_user \
  --conn-password rural_pass \
  --conn-schema rural_db \
  --conn-port 5432

echo "[init-airflow] Adding spark_default connection..."
airflow connections add spark_default \
  --conn-type spark \
  --conn-host spark-master \
  --conn-port 7077 \
  --conn-extra '{"master":"spark://spark-master:7077", "deploy-mode":"client"}'

echo "[init-airflow] Initialization complete."