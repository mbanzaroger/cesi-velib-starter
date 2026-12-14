#!/usr/bin/env python3
"""Vérifie toute la chaîne en une commande : Docker, Kafka, Spark, MongoDB, tableau de bord.

    python scripts/smoke_test.py

À lancer pendant que le producteur ET le job Spark (./scripts/run_spark.sh) tournent.
"""

import json
import os
import subprocess
import sys
import urllib.request
from datetime import datetime, timedelta, timezone

try:
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:
    pass

RESULTS = []


def check(name, ok, detail=""):
    RESULTS.append(ok)
    print(f"[{'OK' if ok else 'KO'}] {name}" + (f" — {detail}" if detail else ""))


def http_json(url):
    with urllib.request.urlopen(url, timeout=5) as r:
        return json.loads(r.read())


# 1. Conteneurs ------------------------------------------------------------------
try:
    out = subprocess.run(["docker", "compose", "ps", "--format", "json"],
                         capture_output=True, text=True, timeout=30).stdout
    rows = [json.loads(line) for line in out.splitlines() if line.strip().startswith("{")]
    if not rows and out.strip().startswith("["):
        rows = json.loads(out)
    states = {r["Service"]: r["State"] for r in rows}
    for svc in ("kafka", "spark-master", "spark-worker", "mongodb"):
        check(f"Conteneur {svc}", states.get(svc) == "running", states.get(svc, "absent"))
except Exception as exc:
    check("docker compose ps", False, str(exc))

# 2. Kafka -------------------------------------------------------------------------
try:
    from confluent_kafka import Consumer, TopicPartition

    c = Consumer({"bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
                  "group.id": "velib-smoke", "log_level": 0})
    meta = c.list_topics(timeout=10).topics
    for topic in ("velib-stations", "velib-station-info"):
        if topic not in meta:
            check(f"Topic {topic}", False, "absent")
            continue
        total = sum(h - lo for lo, h in (c.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
                                         for p in meta[topic].partitions))
        check(f"Topic {topic}", total > 0, f"{len(meta[topic].partitions)} partition(s), {total} messages")
    c.close()
except Exception as exc:
    check("Kafka", False, str(exc))

# 3. Spark -------------------------------------------------------------------------
try:
    master = http_json("http://localhost:8080/json/")
    alive = [w for w in master.get("workers", []) if w.get("state") == "ALIVE"]
    check("Spark : worker enregistré", len(alive) >= 1, f"{len(alive)} worker(s) ALIVE")
    apps = [a["name"] for a in master.get("activeapps", [])]
    check("Spark : job velib en cours", any("velib" in a for a in apps), ", ".join(apps) or "aucune application")
except Exception as exc:
    check("Spark Master UI (8080)", False, str(exc))
try:
    queries = http_json("http://localhost:4040/api/v1/applications")
    check("Spark : UI du job (4040)", bool(queries))
except Exception:
    check("Spark : UI du job (4040)", False, "job non lancé ?")

# 4. MongoDB -----------------------------------------------------------------------
try:
    from pymongo import MongoClient

    db = MongoClient(os.getenv("MONGO_URI", "mongodb://localhost:27017"),
                     serverSelectionTimeoutMS=5000)[os.getenv("MONGO_DB", "velib")]
    for coll in ("station_latest", "station_snapshots", "station_windows_5min", "city_windows_5min"):
        n = db[coll].estimated_document_count()
        check(f"MongoDB {coll}", n > 0, f"{n} documents")
    last = db.station_latest.find_one(sort=[("collected_at", -1)])
    if last:
        ts = last["collected_at"].replace(tzinfo=timezone.utc)
        age = datetime.now(timezone.utc) - ts
        check("Fraîcheur des données", age < timedelta(minutes=5),
              f"dernière collecte il y a {int(age.total_seconds())} s")
        with_name = db.station_latest.count_documents({"name": {"$ne": None}})
        check("Enrichissement (noms)", with_name > 0, f"{with_name} stations avec un nom")
        statuses = {d["_id"]: d["n"] for d in db.station_latest.aggregate(
            [{"$group": {"_id": "$status", "n": {"$sum": 1}}}])}
        check("Catégories calculées", bool(statuses), json.dumps(statuses, ensure_ascii=False))
    dup = list(db.station_snapshots.aggregate([
        {"$group": {"_id": {"s": "$station_id", "t": "$collected_at"}, "n": {"$sum": 1}}},
        {"$match": {"n": {"$gt": 1}}}, {"$count": "n"}], allowDiskUse=True))
    check("Aucun doublon d'instantané", not dup, f"{dup[0]['n'] if dup else 0} doublon(s)")
except Exception as exc:
    check("MongoDB", False, str(exc))

# 5. Tableau de bord (facultatif) -----------------------------------------------------
try:
    with urllib.request.urlopen("http://localhost:8501/_stcore/health", timeout=3) as r:
        check("Tableau de bord (8501)", r.status == 200)
except Exception:
    print("[--] Tableau de bord (8501) — non lancé (streamlit run dashboard/app.py)")

print(f"\n{sum(RESULTS)}/{len(RESULTS)} vérifications OK")
sys.exit(0 if all(RESULTS) else 1)
