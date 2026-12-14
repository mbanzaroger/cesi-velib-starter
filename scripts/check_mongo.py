#!/usr/bin/env python3
"""Vérification des écritures MongoDB et rapport synthétique des indicateurs.

    python scripts/check_mongo.py            # comptages, exemples, rapport
    python scripts/check_mongo.py --indexes  # crée aussi les index utiles au tableau de bord
"""

import argparse
import json
import os
import sys

from pymongo import ASCENDING, DESCENDING, MongoClient

try:
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:
    pass

COLLECTIONS = ["station_latest", "station_snapshots", "station_windows_5min", "city_windows_5min"]


def show(doc):
    print(json.dumps(doc, ensure_ascii=False, indent=2, default=str))


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--indexes", action="store_true")
    args = parser.parse_args()

    client = MongoClient(os.getenv("MONGO_URI", "mongodb://localhost:27017"), serverSelectionTimeoutMS=5000)
    db = client[os.getenv("MONGO_DB", "velib")]

    print("=== Collections ===")
    for name in COLLECTIONS:
        print(f"{name:<22} {db[name].estimated_document_count():>10} documents")
    if db.station_latest.estimated_document_count() == 0:
        print("\nAucune donnée : le job Spark a-t-il tourné au moins un micro-batch ?")
        return 1

    if args.indexes:
        db.station_latest.create_index([("status", ASCENDING)])
        db.station_snapshots.create_index([("station_id", ASCENDING), ("collected_at", DESCENDING)])
        db.station_windows_5min.create_index([("station_id", ASCENDING), ("window_start", ASCENDING)])
        db.city_windows_5min.create_index([("window_start", ASCENDING)])
        print("Index créés.")

    print("\n=== Exemple : station_latest ===")
    show(db.station_latest.find_one({"name": {"$ne": None}}, {"_raw": 0}))
    print("\n=== Exemple : station_windows_5min ===")
    show(db.station_windows_5min.find_one(sort=[("window_start", DESCENDING)]))
    print("\n=== Exemple : city_windows_5min ===")
    show(db.city_windows_5min.find_one(sort=[("window_start", DESCENDING)]))

    # Contrôle : pas de doublon d'instantané (le _id est station_id|collected_at).
    dup = list(db.station_snapshots.aggregate([
        {"$group": {"_id": {"s": "$station_id", "t": "$collected_at"}, "n": {"$sum": 1}}},
        {"$match": {"n": {"$gt": 1}}}, {"$count": "doublons"}]))
    print("\nDoublons (station_id, collected_at) dans station_snapshots :", dup[0]["doublons"] if dup else 0)

    print("\n=== Rapport synthétique (dernier état connu) ===")
    totals = next(db.station_latest.aggregate([{"$group": {
        "_id": None, "stations": {"$sum": 1},
        "velos": {"$sum": "$bikes_available"}, "bornettes": {"$sum": "$docks_available"},
        "meca": {"$sum": "$mechanical_available"}, "elec": {"$sum": "$ebike_available"},
        "derniere_collecte": {"$max": "$collected_at"}}}]))
    print(f"Dernière collecte : {totals['derniere_collecte']} (UTC)")
    print(f"Stations : {totals['stations']} — vélos : {totals['velos']} "
          f"(mécaniques {totals['meca']}, électriques {totals['elec']}) — bornettes libres : {totals['bornettes']}")

    print("\nRépartition par catégorie :")
    for row in db.station_latest.aggregate([{"$group": {"_id": "$status", "n": {"$sum": 1}}},
                                            {"$sort": {"n": -1}}]):
        print(f"  {row['_id']:<15} {row['n']}")

    def top(title, sort, flt=None):
        print(f"\n{title}")
        for d in db.station_latest.find(flt or {}, {"name": 1, "bikes_available": 1, "docks_available": 1,
                                                    "capacity": 1, "fill_rate": 1}).sort(sort).limit(10):
            print(f"  {str(d.get('name') or d['_id'])[:40]:<40} vélos {d['bikes_available']:>3}  "
                  f"bornettes {d['docks_available']:>3}  capacité {d.get('capacity') or '?':>3}  "
                  f"remplissage {d.get('fill_rate')}")

    top("Top 10 stations les plus saturées :", [("fill_rate", DESCENDING), ("docks_available", ASCENDING)],
        {"status": {"$ne": "HORS_SERVICE"}})
    top("Top 10 stations les moins disponibles :", [("fill_rate", ASCENDING), ("bikes_available", ASCENDING)],
        {"status": {"$ne": "HORS_SERVICE"}})
    return 0


if __name__ == "__main__":
    sys.exit(main())
