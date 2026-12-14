#!/usr/bin/env bash
# Soumet le job de streaming au cluster Spark du docker compose.
#   ./scripts/run_spark.sh                 # pipeline complet -> MongoDB
#   ./scripts/run_spark.sh --sink console  # jour 1 : affichage du DataFrame parsé
# Arrêt : Ctrl+C (le checkpoint est conservé dans le volume spark_checkpoints).
set -euo pipefail

PACKAGES="org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6,org.mongodb.spark:mongo-spark-connector_2.12:10.4.0"

docker compose exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --name velib-real-time-analytics \
  --packages "$PACKAGES" \
  --conf spark.jars.ivy=/root/.ivy2 \
  --conf spark.cores.max=2 \
  --conf spark.executor.memory=1g \
  /opt/spark-apps/velib_streaming.py "$@"
