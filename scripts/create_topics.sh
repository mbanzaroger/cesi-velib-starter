#!/usr/bin/env bash
# Création des topics Kafka du projet (idempotent).
# Le producteur les crée aussi au démarrage si KAFKA_CREATE_TOPICS=true.
set -euo pipefail

KT="docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092"

# Instantanés de disponibilité : 3 partitions (clé = station_id), rétention 3 jours.
$KT --create --if-not-exists --topic velib-stations \
    --partitions 3 --replication-factor 1 \
    --config retention.ms=259200000

# Informations descriptives : topic compacté (seule la dernière version par station est gardée).
$KT --create --if-not-exists --topic velib-station-info \
    --partitions 1 --replication-factor 1 \
    --config cleanup.policy=compact

$KT --list
$KT --describe --topic velib-stations
