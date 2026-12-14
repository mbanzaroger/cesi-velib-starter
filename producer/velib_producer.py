#!/usr/bin/env python3
"""Producteur Vélib' : API GBFS -> Kafka.

Toutes les POLL_INTERVAL_SECONDS (60 s par défaut) :
  1. interroge station_status.json (avec retries sur erreurs HTTP / réseau / JSON) ;
  2. valide la structure GBFS de la réponse ;
  3. ajoute l'horodatage de collecte ``collected_at`` (UTC, ISO 8601) ;
  4. publie UN message par station dans le topic ``velib-stations``
     (clé Kafka = station_id, valeur = JSON).

Toutes les INFO_REFRESH_SECONDS (1 h par défaut) et au démarrage, il publie aussi
station_information.json dans le topic compacté ``velib-station-info`` (nom,
coordonnées, capacité), utilisé par Spark pour enrichir les stations.

Les champs de la source sont transmis tels quels (aucune donnée inventée) ;
le typage et le nettoyage sont faits dans Spark.

Lancement (depuis la racine du dépôt) :
    python -m producer.velib_producer
    python -m producer.velib_producer --once      # une seule collecte puis arrêt
"""

from __future__ import annotations

import argparse
import json
import logging
import signal
import sys
import time
from datetime import datetime, timezone
from typing import Any

import requests

from producer.settings import Settings, load_settings

log = logging.getLogger("velib-producer")


class FetchError(Exception):
    """Échec de récupération ou de lecture d'un flux GBFS."""


class ValidationError(Exception):
    """Réponse JSON reçue mais non conforme à la structure GBFS attendue."""


# --------------------------------------------------------------------------- #
# Collecte HTTP
# --------------------------------------------------------------------------- #
def fetch_json(session: requests.Session, url: str, settings: Settings) -> dict[str, Any]:
    """GET + décodage JSON, avec retries et backoff exponentiel."""
    last_error: FetchError = FetchError("Aucune tentative effectuée")
    for attempt in range(1, settings.http_max_retries + 1):
        try:
            response = session.get(url, timeout=settings.http_timeout_seconds)
        except (requests.Timeout, requests.ConnectionError) as exc:
            last_error = FetchError(f"Erreur réseau : {exc}")
        else:
            status = response.status_code
            if 400 <= status < 500 and status != 429:
                # Erreur client (404, 403…) : réessayer ne changera rien.
                raise FetchError(f"HTTP {status} sur {url}")
            if status >= 400:
                last_error = FetchError(f"HTTP {status} (erreur temporaire)")
            else:
                try:
                    return response.json()
                except ValueError as exc:  # JSONDecodeError hérite de ValueError
                    last_error = FetchError(f"Réponse non JSON : {exc}")
        if attempt < settings.http_max_retries:
            delay = settings.retry_backoff_seconds * 2 ** (attempt - 1)
            log.warning("Tentative %d/%d échouée (%s) — nouvel essai dans %ds",
                        attempt, settings.http_max_retries, last_error, delay)
            time.sleep(delay)
    raise last_error


# --------------------------------------------------------------------------- #
# Validation et construction des messages
# --------------------------------------------------------------------------- #
def validate_gbfs(payload: Any, feed_name: str) -> tuple[list[dict[str, Any]], int | None]:
    """Vérifie la structure GBFS et renvoie (stations, last_updated)."""
    if not isinstance(payload, dict):
        raise ValidationError(f"{feed_name} : la racine JSON n'est pas un objet")
    data = payload.get("data")
    if not isinstance(data, dict):
        raise ValidationError(f"{feed_name} : champ 'data' absent ou invalide")
    stations = data.get("stations")
    if not isinstance(stations, list):
        raise ValidationError(f"{feed_name} : champ 'data.stations' absent ou invalide")
    if not stations:
        raise ValidationError(f"{feed_name} : aucune station dans la réponse")
    # GBFS standard : "last_updated" ; Vélib' publie aussi "lastUpdatedOther".
    last_updated = payload.get("last_updated", payload.get("lastUpdatedOther"))
    if isinstance(last_updated, str) and last_updated.strip().isdigit():
        last_updated = int(last_updated)
    if not isinstance(last_updated, (int, float)) or isinstance(last_updated, bool):
        last_updated = None  # champ facultatif côté traitement
    return stations, int(last_updated) if last_updated is not None else None


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def build_messages(
    stations: list[dict[str, Any]],
    collected_at: str,
    feed_last_updated: int | None,
    source: str,
) -> tuple[list[tuple[str, dict[str, Any]]], int]:
    """Construit les couples (clé, valeur). Renvoie aussi le nombre de stations rejetées.

    Une station sans station_id est rejetée : c'est la clé de rapprochement.
    Les autres champs sont conservés tels que fournis par la source.
    """
    messages: list[tuple[str, dict[str, Any]]] = []
    rejected = 0
    seen: set[str] = set()
    for station in stations:
        if not isinstance(station, dict):
            rejected += 1
            continue
        raw_id = station.get("station_id")
        if raw_id is None or str(raw_id).strip() == "":
            rejected += 1
            continue
        station_id = str(raw_id).strip()
        if station_id in seen:  # doublon dans un même instantané
            rejected += 1
            continue
        seen.add(station_id)
        value = dict(station)
        value["station_id"] = station_id  # normalisé en chaîne
        value["collected_at"] = collected_at
        value["feed_last_updated"] = feed_last_updated
        value["source"] = source
        messages.append((station_id, value))
    return messages, rejected


# --------------------------------------------------------------------------- #
# Kafka
# --------------------------------------------------------------------------- #
def make_producer(settings: Settings):
    from confluent_kafka import Producer

    return Producer({
        "bootstrap.servers": settings.kafka_bootstrap,
        "client.id": "velib-producer",
        "acks": "all",
        "enable.idempotence": True,     # pas de doublon en cas de retry réseau vers Kafka
        "compression.type": "gzip",
        "linger.ms": 100,
        "message.timeout.ms": 60000,
    })


def ensure_topics(settings: Settings) -> None:
    """Crée les topics s'ils n'existent pas (équivalent de scripts/create_topics.*)."""
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap})
    existing = set(admin.list_topics(timeout=10).topics)
    wanted = [
        NewTopic(settings.topic_status, num_partitions=settings.topic_partitions,
                 replication_factor=1,
                 config={"retention.ms": str(3 * 24 * 3600 * 1000)}),
        NewTopic(settings.topic_info, num_partitions=1, replication_factor=1,
                 config={"cleanup.policy": "compact"}),
    ]
    to_create = [t for t in wanted if t.topic not in existing]
    if not to_create:
        log.info("Topics déjà présents : %s, %s", settings.topic_status, settings.topic_info)
        return
    for topic, future in admin.create_topics(to_create).items():
        try:
            future.result()
            log.info("Topic créé : %s", topic)
        except Exception as exc:  # TopicExistsError en cas de course
            log.warning("Création du topic %s : %s", topic, exc)


class DeliveryStats:
    def __init__(self) -> None:
        self.ok = 0
        self.failed = 0

    def callback(self, err, msg) -> None:
        if err is not None:
            self.failed += 1
            log.error("Échec de livraison (%s) : %s", msg.topic(), err)
        else:
            self.ok += 1


def publish(producer, topic: str, messages: list[tuple[str, dict[str, Any]]]) -> DeliveryStats:
    stats = DeliveryStats()
    for key, value in messages:
        while True:
            try:
                producer.produce(
                    topic,
                    key=key.encode("utf-8"),
                    value=json.dumps(value, ensure_ascii=False).encode("utf-8"),
                    on_delivery=stats.callback,
                )
                break
            except BufferError:  # file locale pleine : on laisse Kafka se vider
                producer.poll(0.5)
        producer.poll(0)
    remaining = producer.flush(30)
    if remaining:
        log.error("%d message(s) non confirmés après flush", remaining)
    return stats


# --------------------------------------------------------------------------- #
# Boucle principale
# --------------------------------------------------------------------------- #
class Collector:
    def __init__(self, settings: Settings, producer, session: requests.Session) -> None:
        self.settings = settings
        self.producer = producer
        self.session = session
        self.last_status_update: int | None = None
        self.last_info_publish = 0.0

    def collect_feed(self, url: str, topic: str, feed: str, skip_if_unchanged: bool) -> None:
        payload = fetch_json(self.session, url, self.settings)
        collected_at = utc_now_iso()
        stations, last_updated = validate_gbfs(payload, feed)

        if skip_if_unchanged and last_updated is not None and last_updated == self.last_status_update:
            log.info("%s : instantané inchangé (last_updated=%s), non republié", feed, last_updated)
            return

        messages, rejected = build_messages(stations, collected_at, last_updated, feed)
        stats = publish(self.producer, topic, messages)
        if skip_if_unchanged:
            self.last_status_update = last_updated
        log.info("%s : %d stations reçues, %d publiées, %d rejetées, %d échecs Kafka "
                 "(collected_at=%s, last_updated=%s)",
                 feed, len(stations), stats.ok, rejected, stats.failed, collected_at, last_updated)

    def run_once(self) -> bool:
        """Une itération. Renvoie False si la collecte de statut a échoué."""
        now = time.monotonic()
        if self.last_info_publish == 0.0 or now - self.last_info_publish >= self.settings.info_refresh_seconds:
            try:
                self.collect_feed(self.settings.info_url, self.settings.topic_info,
                                  "station_information", skip_if_unchanged=False)
                self.last_info_publish = now
            except (FetchError, ValidationError) as exc:
                log.error("station_information non publié : %s", exc)
        try:
            self.collect_feed(self.settings.status_url, self.settings.topic_status,
                              "station_status", skip_if_unchanged=True)
            return True
        except (FetchError, ValidationError) as exc:
            log.error("station_status non publié : %s", exc)
            return False


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Producteur Kafka Vélib' (GBFS)")
    parser.add_argument("--once", action="store_true", help="une seule collecte puis arrêt")
    args = parser.parse_args(argv)

    settings = load_settings()
    logging.basicConfig(
        level=settings.log_level,
        format="%(asctime)s %(levelname)-7s %(name)s — %(message)s",
    )
    log.info("Démarrage — Kafka=%s topic=%s intervalle=%ss",
             settings.kafka_bootstrap, settings.topic_status, settings.poll_interval_seconds)

    if settings.create_topics:
        try:
            ensure_topics(settings)
        except Exception as exc:
            log.error("Impossible de vérifier/créer les topics (Kafka démarré ?) : %s", exc)
            return 1

    producer = make_producer(settings)
    session = requests.Session()
    session.headers["User-Agent"] = "cesi-velib-producer/1.0 (projet pédagogique)"
    collector = Collector(settings, producer, session)

    stopping = {"flag": False}

    def _stop(signum, _frame):
        log.info("Signal %s reçu, arrêt après l'itération en cours…", signum)
        stopping["flag"] = True

    signal.signal(signal.SIGINT, _stop)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, _stop)

    try:
        while not stopping["flag"]:
            started = time.monotonic()
            ok = collector.run_once()
            if args.once:
                return 0 if ok else 2
            # Attente jusqu'à la prochaine échéance, interruptible par Ctrl+C.
            wait = max(0.0, settings.poll_interval_seconds - (time.monotonic() - started))
            deadline = time.monotonic() + wait
            while not stopping["flag"] and time.monotonic() < deadline:
                time.sleep(min(1.0, deadline - time.monotonic()))
    finally:
        producer.flush(10)
        log.info("Producteur arrêté.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
