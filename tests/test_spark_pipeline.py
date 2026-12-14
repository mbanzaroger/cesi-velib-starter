"""Tests du job Spark sans Kafka ni MongoDB.

- transformations testées en batch sur des messages construits par le producteur ;
- pipeline de streaming complet testé avec une source fichiers (à la place de Kafka)
  et un faux écrivain MongoDB, y compris l'arrêt / redémarrage depuis le checkpoint.
"""

import json
import sys
from pathlib import Path

import pytest

pyspark = pytest.importorskip("pyspark")
from pyspark.sql import SparkSession  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "spark_jobs"))
import velib_streaming as job  # noqa: E402
from producer import velib_producer as vp  # noqa: E402

FIXTURES = Path(__file__).parent / "fixtures"


@pytest.fixture(scope="module")
def spark():
    s = (SparkSession.builder.master("local[2]").appName("tests")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "2")
         .config("spark.ui.enabled", "false").getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


def kafka_values(feed: str, collected_at: str, mutate=None) -> list[str]:
    payload = json.loads((FIXTURES / f"{feed}.json").read_text())
    if mutate:
        mutate(payload)
    stations, last_updated = vp.validate_gbfs(payload, feed)
    messages, _ = vp.build_messages(stations, collected_at, last_updated, feed)
    return [json.dumps(v) for _, v in messages]


def as_df(spark, values):
    return spark.createDataFrame([(v,) for v in values], "value string")


def test_parse_and_clean(spark):
    rows = {r.station_id: r for r in job.parse_status(
        as_df(spark, kafka_values("station_status", "2026-12-14T10:20:00.000Z"))).collect()}
    # station négative rejetée, station sans id rejetée en amont par le producteur
    assert set(rows) == {"213688169", "99950133", "516709288", "36255", "17278902806"}
    a = rows["213688169"]
    assert (a.bikes_available, a.docks_available, a.mechanical_available, a.ebike_available) == (2, 33, 1, 1)
    assert a.is_installed is True
    # collecte 2026-12-14T10:20:00Z = 1797243600 ; last_reported = 1797243540
    assert a.data_age_seconds == 60
    # entier envoyé en texte + booléens GBFS v2 + pas de types de vélos
    e = rows["17278902806"]
    assert e.bikes_available == 8 and e.is_renting is True
    assert e.mechanical_available is None and e.last_reported is None


def test_enrich_and_status(spark):
    status = job.parse_status(as_df(spark, kafka_values("station_status", "2026-12-14T10:20:00.000Z")))
    info = job.parse_info(as_df(spark, kafka_values("station_information", "2026-12-14T10:00:00.000Z")))
    rows = {r.station_id: r for r in job.enrich(status, info).collect()}
    assert rows["213688169"].name == "Station test A"
    assert rows["213688169"].status == "FAIBLE_DISPO"         # 2 vélos
    assert rows["213688169"].fill_rate == round(2 / 35, 4)     # capacité connue
    assert rows["99950133"].status == "VIDE"
    assert rows["516709288"].status == "PLEINE"
    assert rows["36255"].status == "HORS_SERVICE"
    assert rows["17278902806"].status == "NORMALE"
    assert rows["17278902806"].name is None                   # station inconnue conservée
    assert rows["17278902806"].fill_rate == round(8 / 22, 4)  # capacité inconnue -> vélos + bornettes


def test_parse_info_keeps_latest(spark):
    old = kafka_values("station_information", "2026-12-14T08:00:00.000Z")
    new = kafka_values("station_information", "2026-12-14T09:00:00.000Z",
                       mutate=lambda p: p["data"]["stations"][0].update(capacity=40))
    rows = {r.station_id: r for r in job.parse_info(as_df(spark, new + old)).collect()}
    assert len(rows) == 4 and rows["213688169"].capacity == 40


def test_window_aggregations(spark):
    values = []
    for minute, bikes in [(0, 2), (1, 4), (2, 0), (6, 10)]:
        def set_bikes(p, b=bikes):
            p["data"]["stations"][0]["num_bikes_available"] = b
        values += kafka_values("station_status", f"2026-12-14T10:0{minute}:00.000Z", mutate=set_bikes)
    df = job.parse_status(as_df(spark, values))

    w = {(r.station_id, r.window_start.minute): r for r in job.station_window_agg(df).collect()}
    first = w[("213688169", 0)]
    assert (first.snapshots, first.avg_bikes, first.min_bikes, first.max_bikes) == (3, 2.0, 0, 4)
    assert first.was_empty is True and first._id == "213688169|2026-12-14T10:00:00"
    assert w[("213688169", 5)].snapshots == 1

    city = {r.window_start.minute: r for r in job.city_window_agg(df).collect()}
    assert city[0].collections == 3
    # 5 stations valides par collecte ; total vélos moyen = moyenne des totaux par collecte
    totals = [2 + 0 + 30 + 12 + 8, 4 + 0 + 30 + 12 + 8, 0 + 0 + 30 + 12 + 8]
    assert city[0].avg_total_bikes == round(sum(totals) / 3, 1)


def test_streaming_end_to_end_with_restart(spark, tmp_path, monkeypatch):
    """Pipeline complet en streaming, arrêt puis reprise depuis le checkpoint."""
    src, ckpt = tmp_path / "in", tmp_path / "ckpt"
    src.mkdir()
    store: dict[str, dict] = {}

    def fake_write(df, collection):
        for row in df.collect():
            store.setdefault(collection, {})[row["_id"]] = row.asDict()

    monkeypatch.setattr(job, "write_mongo", fake_write)
    info_df = job.parse_info(as_df(spark, kafka_values("station_information", "2026-12-14T10:00:00.000Z")))
    monkeypatch.setattr(job, "read_info_batch", lambda _spark: info_df)

    def drop_file(name, minute, dup=False):
        vals = kafka_values("station_status", f"2026-12-14T10:{minute:02d}:00.000Z")
        if dup:
            vals = vals + vals  # même instantané publié deux fois
        (src / name).write_text("\n".join(vals) + "\n")

    def start():
        stream = job.parse_status(spark.readStream.text(str(src)))
        deduped = (stream.withWatermark("collected_at", "10 minutes")
                         .dropDuplicatesWithinWatermark(["station_id", "collected_at"]))
        queries = [
            deduped.writeStream.foreachBatch(job.make_snapshot_writer(job.InfoCache(spark)))
                   .option("checkpointLocation", str(ckpt / "snapshots")).start(),
            job.station_window_agg(deduped).writeStream.outputMode("update")
               .foreachBatch(job.upsert_writer("station_windows_5min"))
               .option("checkpointLocation", str(ckpt / "station_windows")).start(),
            job.city_window_agg(deduped).writeStream.outputMode("update")
               .foreachBatch(job.upsert_writer("city_windows_5min"))
               .option("checkpointLocation", str(ckpt / "city_windows")).start(),
        ]
        return queries

    def drain(queries):
        for q in queries:
            q.processAllAvailable()

    drop_file("a.json", 0, dup=True)
    queries = start()
    drain(queries)
    assert len(store["station_snapshots"]) == 5          # doublons éliminés
    assert store["station_latest"]["99950133"]["status"] == "VIDE"
    assert store["station_windows_5min"]["213688169|2026-12-14T10:00:00"]["snapshots"] == 1
    for q in queries:
        q.stop()

    # Redémarrage : seules les nouvelles données sont lues, l'état des fenêtres est repris.
    drop_file("b.json", 1)
    drop_file("c.json", 1, dup=True)                       # rejeu d'un instantané déjà publié
    queries = start()
    drain(queries)
    assert len(store["station_snapshots"]) == 10
    window = store["station_windows_5min"]["213688169|2026-12-14T10:00:00"]
    assert window["snapshots"] == 2                       # 10:00 + 10:01, état restauré
    assert store["city_windows_5min"]["2026-12-14T10:00:00"]["collections"] == 2
    assert store["station_latest"]["213688169"]["collected_at"].minute == 1
    for q in queries:
        q.stop()
