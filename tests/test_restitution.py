"""Smoke tests de la restitution (check_mongo + tableau de bord) avec une base MongoDB simulée."""

import runpy
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

mongomock = pytest.importorskip("mongomock")
pytest.importorskip("streamlit")

ROOT = Path(__file__).resolve().parents[1]
T0 = datetime(2026, 12, 14, 10, 20, tzinfo=timezone.utc)


@pytest.fixture
def fake_mongo(monkeypatch):
    client = mongomock.MongoClient()
    db = client["velib"]
    stations = [
        ("1", "Station test A", 0, 20, "VIDE"), ("2", "Station test B", 18, 0, "PLEINE"),
        ("3", "Station test C", 9, 11, "NORMALE"), ("4", None, 3, 3, "HORS_SERVICE"),
    ]
    for sid, name, bikes, docks, status in stations:
        db.station_latest.insert_one({
            "_id": sid, "station_id": sid, "name": name, "lat": 48.85, "lon": 2.35, "capacity": 20,
            "bikes_available": bikes, "docks_available": docks, "mechanical_available": bikes // 2,
            "ebike_available": bikes - bikes // 2, "fill_rate": bikes / 20, "status": status,
            "to_watch": status != "NORMALE", "collected_at": T0})
        db.station_snapshots.insert_one({"_id": f"{sid}|t0", "station_id": sid, "collected_at": T0})
        for k in range(3):
            ws = T0 - timedelta(minutes=5 * k)
            db.station_windows_5min.insert_one({"_id": f"{sid}|{k}", "station_id": sid, "window_start": ws,
                                                "avg_bikes": bikes, "avg_docks": docks})
    for k in range(3):
        db.city_windows_5min.insert_one({"_id": str(k), "window_start": T0 - timedelta(minutes=5 * k),
                                         "avg_total_mechanical": 10, "avg_total_ebike": 15,
                                         "avg_empty_stations": 1, "avg_full_stations": 1})
    monkeypatch.setattr("pymongo.MongoClient", lambda *a, **k: client)
    return client


def test_check_mongo(fake_mongo, monkeypatch, capsys):
    monkeypatch.setattr(sys, "argv", ["check_mongo.py"])
    with pytest.raises(SystemExit) as exit_info:
        runpy.run_path(str(ROOT / "scripts" / "check_mongo.py"), run_name="__main__")
    out = capsys.readouterr().out
    assert exit_info.value.code == 0
    assert "Doublons (station_id, collected_at) dans station_snapshots : 0" in out
    assert "Station test B" in out


def test_dashboard_renders(fake_mongo):
    from streamlit.testing.v1 import AppTest

    at = AppTest.from_file(str(ROOT / "dashboard" / "app.py"), default_timeout=60).run()
    assert not at.exception, at.exception
    metrics = {m.label: m.value for m in at.metric}
    assert metrics["Stations"] == "4"
    assert metrics["Vélos disponibles"] == "30"
    assert metrics["Stations à surveiller"] == "3"
