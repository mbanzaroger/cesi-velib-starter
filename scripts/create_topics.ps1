# Création des topics Kafka du projet (idempotent) — Windows PowerShell.
# Le producteur les crée aussi au démarrage si KAFKA_CREATE_TOPICS=true.
$ErrorActionPreference = "Stop"

function Invoke-KafkaTopics { docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 @args }

Invoke-KafkaTopics --create --if-not-exists --topic velib-stations --partitions 3 --replication-factor 1 --config retention.ms=259200000
Invoke-KafkaTopics --create --if-not-exists --topic velib-station-info --partitions 1 --replication-factor 1 --config cleanup.policy=compact
Invoke-KafkaTopics --list
Invoke-KafkaTopics --describe --topic velib-stations
