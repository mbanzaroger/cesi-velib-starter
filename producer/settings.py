"""Configuration du producteur, lue depuis les variables d'environnement (ou un fichier .env).

Aucun paramètre n'est codé en dur dans la logique : tout passe par ce module.
"""

import os
from dataclasses import dataclass

try:  # python-dotenv est facultatif
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:  # pragma: no cover
    pass


def _int(name: str, default: int) -> int:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        return int(raw)
    except ValueError as exc:
        raise ValueError(f"La variable {name} doit être un entier (reçu : {raw!r})") from exc


def _bool(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        return default
    return raw.strip().lower() in {"1", "true", "yes", "oui", "on"}


@dataclass(frozen=True)
class Settings:
    status_url: str
    info_url: str
    kafka_bootstrap: str
    topic_status: str
    topic_info: str
    topic_partitions: int
    create_topics: bool
    poll_interval_seconds: int
    info_refresh_seconds: int
    http_timeout_seconds: int
    http_max_retries: int
    retry_backoff_seconds: int
    log_level: str


def load_settings() -> Settings:
    base = os.getenv(
        "VELIB_BASE_URL",
        "https://velib-metropole-opendata.smovengo.cloud/opendata/Velib_Metropole",
    ).rstrip("/")
    return Settings(
        status_url=os.getenv("VELIB_STATUS_URL", f"{base}/station_status.json"),
        info_url=os.getenv("VELIB_INFO_URL", f"{base}/station_information.json"),
        kafka_bootstrap=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        topic_status=os.getenv("KAFKA_TOPIC_STATUS", "velib-stations"),
        topic_info=os.getenv("KAFKA_TOPIC_INFO", "velib-station-info"),
        topic_partitions=_int("KAFKA_TOPIC_PARTITIONS", 3),
        create_topics=_bool("KAFKA_CREATE_TOPICS", True),
        poll_interval_seconds=_int("POLL_INTERVAL_SECONDS", 60),
        info_refresh_seconds=_int("INFO_REFRESH_SECONDS", 3600),
        http_timeout_seconds=_int("HTTP_TIMEOUT_SECONDS", 20),
        http_max_retries=_int("HTTP_MAX_RETRIES", 3),
        retry_backoff_seconds=_int("RETRY_BACKOFF_SECONDS", 5),
        log_level=os.getenv("LOG_LEVEL", "INFO").upper(),
    )
