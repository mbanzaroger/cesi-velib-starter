import json
from pathlib import Path
from unittest import mock

import pytest
import requests

from producer import velib_producer as vp
from producer.settings import load_settings

FIXTURES = Path(__file__).parent / "fixtures"


@pytest.fixture
def status_payload():
    return json.loads((FIXTURES / "station_status.json").read_text())


@pytest.fixture
def settings(monkeypatch):
    monkeypatch.setenv("HTTP_MAX_RETRIES", "3")
    monkeypatch.setenv("RETRY_BACKOFF_SECONDS", "0")
    return load_settings()


def test_validate_ok(status_payload):
    stations, last_updated = vp.validate_gbfs(status_payload, "station_status")
    assert len(stations) == 7
    assert last_updated == 1797243600


@pytest.mark.parametrize("payload", [[], {"data": None}, {"data": {}}, {"data": {"stations": []}}])
def test_validate_rejects_invalid(payload):
    with pytest.raises(vp.ValidationError):
        vp.validate_gbfs(payload, "station_status")


def test_validate_velib_last_updated_other(status_payload):
    payload = dict(status_payload)
    payload["lastUpdatedOther"] = payload.pop("last_updated")
    assert vp.validate_gbfs(payload, "station_status")[1] == 1797243600


def test_build_messages(status_payload):
    stations, last_updated = vp.validate_gbfs(status_payload, "station_status")
    stations.append(dict(stations[0]))  # doublon dans l'instantané
    messages, rejected = vp.build_messages(stations, "2026-12-14T10:20:00.000Z", last_updated, "station_status")
    keys = [k for k, _ in messages]
    assert rejected == 2                      # station sans id + doublon
    assert len(keys) == len(set(keys)) == 6
    key, value = messages[0]
    assert key == "213688169" and value["station_id"] == "213688169"
    assert value["collected_at"] == "2026-12-14T10:20:00.000Z"
    assert value["feed_last_updated"] == 1797243600
    assert value["num_bikes_available_types"] == [{"mechanical": 1}, {"ebike": 1}]  # conservé tel quel


def _response(status=200, body=None, text=None):
    resp = mock.Mock()
    resp.status_code = status
    if text is not None:
        resp.json.side_effect = ValueError("Expecting value")
    else:
        resp.json.return_value = body
    return resp


def test_fetch_retries_then_succeeds(settings):
    session = mock.Mock()
    session.get.side_effect = [requests.ConnectionError("down"), _response(503), _response(body={"ok": 1})]
    assert vp.fetch_json(session, "http://x", settings) == {"ok": 1}
    assert session.get.call_count == 3


def test_fetch_invalid_json_exhausts_retries(settings):
    session = mock.Mock()
    session.get.return_value = _response(text="<html>")
    with pytest.raises(vp.FetchError, match="non JSON"):
        vp.fetch_json(session, "http://x", settings)
    assert session.get.call_count == 3


def test_fetch_404_no_retry(settings):
    session = mock.Mock()
    session.get.return_value = _response(404)
    with pytest.raises(vp.FetchError, match="404"):
        vp.fetch_json(session, "http://x", settings)
    assert session.get.call_count == 1


def test_collector_skips_unchanged_snapshot(settings, status_payload):
    session = mock.Mock()
    session.get.return_value = _response(body=status_payload)
    producer = mock.Mock()
    producer.flush.return_value = 0
    collector = vp.Collector(settings, producer, session)
    collector.last_info_publish = 1e12  # pas de publication station_information ici
    assert collector.run_once()
    first = producer.produce.call_count
    assert first == 6
    assert collector.run_once()           # même last_updated -> rien de republié
    assert producer.produce.call_count == first
