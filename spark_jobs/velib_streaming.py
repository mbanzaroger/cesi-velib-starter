"""Job Spark Structured Streaming : Kafka (velib-stations) -> transformations -> MongoDB.

Requêtes de streaming lancées (une par checkpoint) :

  1. ``snapshots``        — chaque instantané nettoyé et enrichi est écrit dans
                            ``station_snapshots`` (historique) et la dernière valeur
                            par station dans ``station_latest`` (état + catégorie).
  2. ``station_windows``  — agrégation par station sur fenêtres de 5 minutes
                            -> ``station_windows_5min``.
  3. ``city_windows``     — agrégation globale (toute la métropole) sur fenêtres de
                            5 minutes -> ``city_windows_5min``.

Toutes les écritures MongoDB se font en *upsert* sur un ``_id`` déterministe : si un
micro-batch est rejoué après un redémarrage (sémantique at-least-once de
foreachBatch), les documents sont remplacés, pas dupliqués.

Lancement (voir README / scripts/run_spark.*) :
    spark-submit --packages <kafka>,<mongodb> /opt/spark-apps/velib_streaming.py
    spark-submit ... velib_streaming.py --sink console    # jour 1 : affichage console
"""

from __future__ import annotations

import argparse
import os

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    MapType,
    StringType,
    StructField,
    StructType,
)

# --------------------------------------------------------------------------- #
# Configuration (variables d'environnement, valeurs par défaut pour Docker)
# --------------------------------------------------------------------------- #
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
TOPIC_STATUS = os.getenv("KAFKA_TOPIC_STATUS", "velib-stations")
TOPIC_INFO = os.getenv("KAFKA_TOPIC_INFO", "velib-station-info")
MONGO_URI = os.getenv("MONGO_URI", "mongodb://mongodb:27017")
MONGO_DB = os.getenv("MONGO_DB", "velib")
CHECKPOINT_ROOT = os.getenv("CHECKPOINT_ROOT", "/opt/spark-checkpoints")
TRIGGER_INTERVAL = os.getenv("TRIGGER_INTERVAL", "30 seconds")
WATERMARK_DELAY = os.getenv("WATERMARK_DELAY", "10 minutes")
WINDOW_DURATION = os.getenv("WINDOW_DURATION", "5 minutes")
MAX_OFFSETS_PER_TRIGGER = os.getenv("MAX_OFFSETS_PER_TRIGGER", "50000")

# Seuils des catégories de stations (modifiables sans toucher au code).
LOW_BIKES = int(os.getenv("LOW_BIKES_THRESHOLD", "2"))      # <= 2 vélos : faible dispo
LOW_DOCKS = int(os.getenv("LOW_DOCKS_THRESHOLD", "2"))      # <= 2 bornettes : presque pleine
LOW_RATE = float(os.getenv("LOW_FILL_RATE", "0.10"))        # < 10 % de remplissage
HIGH_RATE = float(os.getenv("HIGH_FILL_RATE", "0.90"))      # > 90 % de remplissage

# --------------------------------------------------------------------------- #
# Schémas JSON
# --------------------------------------------------------------------------- #
# Tous les scalaires sont lus en chaîne puis convertis : on tolère ainsi un
# entier envoyé en texte, un booléen GBFS v2 (true/false) ou un entier Vélib' (0/1),
# sans perdre la ligne entière à cause d'un seul champ mal typé.
STATUS_SCHEMA = StructType([
    StructField("station_id", StringType()),
    StructField("stationCode", StringType()),
    StructField("num_bikes_available", StringType()),
    StructField("numBikesAvailable", StringType()),
    StructField("num_bikes_available_types", ArrayType(MapType(StringType(), StringType()))),
    StructField("num_docks_available", StringType()),
    StructField("numDocksAvailable", StringType()),
    StructField("is_installed", StringType()),
    StructField("is_renting", StringType()),
    StructField("is_returning", StringType()),
    StructField("last_reported", StringType()),
    StructField("collected_at", StringType()),
    StructField("feed_last_updated", StringType()),
    StructField("source", StringType()),
])

INFO_SCHEMA = StructType([
    StructField("station_id", StringType()),
    StructField("stationCode", StringType()),
    StructField("name", StringType()),
    StructField("lat", StringType()),
    StructField("lon", StringType()),
    StructField("capacity", StringType()),
    StructField("collected_at", StringType()),
])


# --------------------------------------------------------------------------- #
# Transformations (fonctions pures sur DataFrame : utilisables en batch pour les tests)
# --------------------------------------------------------------------------- #
def _non_negative_int(col: Column) -> Column:
    value = col.cast("int")
    return F.when(value >= 0, value)  # négatif ou non convertible -> null


def _to_bool(col: Column) -> Column:
    v = F.lower(F.trim(col))
    return (F.when(v.isin("1", "true"), F.lit(True))
             .when(v.isin("0", "false"), F.lit(False)))


def _bike_type_count(types: Column, key: str) -> Column:
    """Somme du type demandé dans num_bikes_available_types ; null si l'info est absente."""
    counts = F.transform(types, lambda m: F.coalesce(m[key].cast("int"), F.lit(0)))
    total = F.aggregate(counts, F.lit(0), lambda acc, x: acc + x)
    has_key = F.exists(types, lambda m: m[key].isNotNull())
    return F.when(types.isNotNull() & has_key, total)


def parse_status(raw: DataFrame) -> DataFrame:
    """Colonne ``value`` (JSON, chaîne) -> colonnes typées et nettoyées."""
    parsed = raw.select(
        F.from_json(F.col("value"), STATUS_SCHEMA).alias("s"),
        F.col("value").alias("_raw"),
    )
    s = F.col("s")
    collected_at_ts = F.to_timestamp(s["collected_at"])
    last_reported = s["last_reported"].cast("long")
    last_reported_ts = F.when(last_reported > 0, F.timestamp_seconds(last_reported))

    df = parsed.select(
        F.trim(s["station_id"]).alias("station_id"),
        s["stationCode"].alias("station_code"),
        _non_negative_int(F.coalesce(s["num_bikes_available"], s["numBikesAvailable"])).alias("bikes_available"),
        _non_negative_int(F.coalesce(s["num_docks_available"], s["numDocksAvailable"])).alias("docks_available"),
        _bike_type_count(s["num_bikes_available_types"], "mechanical").alias("mechanical_available"),
        _bike_type_count(s["num_bikes_available_types"], "ebike").alias("ebike_available"),
        _to_bool(s["is_installed"]).alias("is_installed"),
        _to_bool(s["is_renting"]).alias("is_renting"),
        _to_bool(s["is_returning"]).alias("is_returning"),
        collected_at_ts.alias("collected_at"),
        last_reported_ts.alias("last_reported"),
        F.when(s["feed_last_updated"].cast("long") > 0,
               F.timestamp_seconds(s["feed_last_updated"].cast("long"))).alias("feed_last_updated"),
    )
    # Ancienneté de la donnée au moment de la collecte (secondes) : met en évidence
    # les stations qui ne remontent plus d'information.
    df = df.withColumn(
        "data_age_seconds",
        F.col("collected_at").cast("long") - F.col("last_reported").cast("long"),
    )
    # Lignes inexploitables : pas d'identifiant, pas d'horodatage de collecte,
    # ou compteurs principaux absents / invalides.
    return df.where(
        F.col("station_id").isNotNull() & (F.col("station_id") != "")
        & F.col("collected_at").isNotNull()
        & F.col("bikes_available").isNotNull()
        & F.col("docks_available").isNotNull()
    )


def parse_info(raw: DataFrame) -> DataFrame:
    """Topic velib-station-info -> dernière version connue de chaque station."""
    parsed = raw.select(F.from_json(F.col("value"), INFO_SCHEMA).alias("i")).select("i.*")
    df = parsed.select(
        F.trim("station_id").alias("station_id"),
        F.col("name"),
        F.col("lat").cast("double").alias("lat"),
        F.col("lon").cast("double").alias("lon"),
        _non_negative_int(F.col("capacity")).alias("capacity"),
        F.to_timestamp("collected_at").alias("info_collected_at"),
    ).where(F.col("station_id").isNotNull())
    latest = Window.partitionBy("station_id").orderBy(F.col("info_collected_at").desc_nulls_last())
    return (df.withColumn("_rn", F.row_number().over(latest))
              .where("_rn = 1").drop("_rn", "info_collected_at"))


def add_indicators(df: DataFrame) -> DataFrame:
    """Taux de remplissage et catégorie opérationnelle de chaque station."""
    capacity_known = F.col("capacity").isNotNull() & (F.col("capacity") > 0)
    observed_total = F.col("bikes_available") + F.col("docks_available")
    fill_rate = (F.when(capacity_known, F.col("bikes_available") / F.col("capacity"))
                  .when(observed_total > 0, F.col("bikes_available") / observed_total))
    df = df.withColumn("fill_rate", F.round(F.least(fill_rate, F.lit(1.0)), 4))

    out_of_service = (F.col("is_installed") == F.lit(False)) | (F.col("is_renting") == F.lit(False))
    status = (
        F.when(out_of_service, "HORS_SERVICE")
         .when(F.col("bikes_available") == 0, "VIDE")
         .when(F.col("docks_available") == 0, "PLEINE")
         .when((F.col("bikes_available") <= LOW_BIKES) | (F.col("fill_rate") < LOW_RATE), "FAIBLE_DISPO")
         .when((F.col("docks_available") <= LOW_DOCKS) | (F.col("fill_rate") > HIGH_RATE), "PRESQUE_PLEINE")
         .otherwise("NORMALE")
    )
    return (df.withColumn("status", status)
              .withColumn("to_watch", F.col("status") != "NORMALE"))


def enrich(status: DataFrame, info: DataFrame | None) -> DataFrame:
    """Jointure gauche avec station_information (les stations inconnues sont conservées)."""
    if info is None:
        status = (status.withColumn("name", F.lit(None).cast("string"))
                        .withColumn("lat", F.lit(None).cast("double"))
                        .withColumn("lon", F.lit(None).cast("double"))
                        .withColumn("capacity", F.lit(None).cast("int")))
    else:
        status = status.join(F.broadcast(info), on="station_id", how="left")
    return add_indicators(status)


def station_window_agg(df: DataFrame) -> DataFrame:
    """Évolution de la disponibilité par station sur des fenêtres de 5 minutes."""
    return (
        df.groupBy(F.window("collected_at", WINDOW_DURATION).alias("w"), "station_id")
          .agg(
              F.count("*").alias("snapshots"),
              F.round(F.avg("bikes_available"), 2).alias("avg_bikes"),
              F.min("bikes_available").alias("min_bikes"),
              F.max("bikes_available").alias("max_bikes"),
              F.round(F.avg("docks_available"), 2).alias("avg_docks"),
              F.min("docks_available").alias("min_docks"),
              F.round(F.avg("mechanical_available"), 2).alias("avg_mechanical"),
              F.round(F.avg("ebike_available"), 2).alias("avg_ebike"),
              F.max(F.when(F.col("bikes_available") == 0, 1).otherwise(0)).alias("was_empty"),
              F.max(F.when(F.col("docks_available") == 0, 1).otherwise(0)).alias("was_full"),
          )
          .select(
              F.concat_ws("|", "station_id", F.date_format("w.start", "yyyy-MM-dd'T'HH:mm:ss")).alias("_id"),
              "station_id",
              F.col("w.start").alias("window_start"),
              F.col("w.end").alias("window_end"),
              "snapshots", "avg_bikes", "min_bikes", "max_bikes", "avg_docks", "min_docks",
              "avg_mechanical", "avg_ebike",
              (F.col("was_empty") == 1).alias("was_empty"),
              (F.col("was_full") == 1).alias("was_full"),
          )
    )


def city_window_agg(df: DataFrame) -> DataFrame:
    """Indicateurs globaux de la métropole sur des fenêtres de 5 minutes.

    Une fenêtre contient plusieurs collectes (≈ 1 par minute). Les sommes sont donc
    divisées par le nombre de collectes distinctes pour obtenir une moyenne
    « par instantané » (et non un total cumulé qui n'aurait pas de sens).
    approx_count_distinct est exact pour quelques valeurs (≤ 5 par fenêtre).
    """
    n = F.approx_count_distinct("collected_at")
    return (
        df.groupBy(F.window("collected_at", WINDOW_DURATION).alias("w"))
          .agg(
              n.alias("collections"),
              F.count("*").alias("station_snapshots"),
              (F.sum("bikes_available") / n).alias("avg_total_bikes"),
              (F.sum("docks_available") / n).alias("avg_total_docks"),
              (F.sum("mechanical_available") / n).alias("avg_total_mechanical"),
              (F.sum("ebike_available") / n).alias("avg_total_ebike"),
              (F.sum(F.when(F.col("bikes_available") == 0, 1).otherwise(0)) / n).alias("avg_empty_stations"),
              (F.sum(F.when(F.col("docks_available") == 0, 1).otherwise(0)) / n).alias("avg_full_stations"),
          )
          .select(
              F.date_format("w.start", "yyyy-MM-dd'T'HH:mm:ss").alias("_id"),
              F.col("w.start").alias("window_start"),
              F.col("w.end").alias("window_end"),
              "collections", "station_snapshots",
              *[F.round(c, 1).alias(c) for c in (
                  "avg_total_bikes", "avg_total_docks", "avg_total_mechanical",
                  "avg_total_ebike", "avg_empty_stations", "avg_full_stations")],
          )
    )


# --------------------------------------------------------------------------- #
# E/S : Kafka et MongoDB
# --------------------------------------------------------------------------- #
def read_status_stream(spark: SparkSession) -> DataFrame:
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", TOPIC_STATUS)
        .option("startingOffsets", "earliest")   # 1er lancement ; ensuite le checkpoint fait foi
        .option("failOnDataLoss", "false")       # tolère la purge par rétention
        .option("maxOffsetsPerTrigger", MAX_OFFSETS_PER_TRIGGER)
        .load()
        .select(F.col("value").cast("string").alias("value"))
    )


def read_info_batch(spark: SparkSession) -> DataFrame | None:
    """Lecture batch du topic compacté velib-station-info (petit volume)."""
    try:
        raw = (
            spark.read.format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
            .option("subscribe", TOPIC_INFO)
            .option("startingOffsets", "earliest")
            .option("endingOffsets", "latest")
            .option("failOnDataLoss", "false")
            .load()
            .select(F.col("value").cast("string").alias("value"))
        )
        return parse_info(raw)
    except Exception as exc:  # topic absent : on continue sans enrichissement
        print(f"[velib] station_information indisponible, pas d'enrichissement : {exc}")
        return None


def write_mongo(df: DataFrame, collection: str) -> None:
    (df.write.format("mongodb")
       .mode("append")
       .option("connection.uri", MONGO_URI)
       .option("database", MONGO_DB)
       .option("collection", collection)
       .option("operationType", "replace")   # upsert sur _id -> idempotent
       .option("upsertDocument", "true")
       .save())


class InfoCache:
    """Rafraîchit les informations stations au plus toutes les ``every`` micro-batches."""

    def __init__(self, spark: SparkSession, every: int = 20) -> None:
        self.spark, self.every = spark, every
        self.df: DataFrame | None = None
        self.age = every

    def get(self) -> DataFrame | None:
        if self.df is None or self.age >= self.every:
            if self.df is not None:
                self.df.unpersist()
            self.df = read_info_batch(self.spark)
            if self.df is not None:
                self.df = self.df.cache()
                print(f"[velib] informations stations chargées : {self.df.count()} stations")
            self.age = 0
        self.age += 1
        return self.df


def make_snapshot_writer(info_cache: InfoCache):
    def write_batch(batch: DataFrame, batch_id: int) -> None:
        if batch.isEmpty():
            return
        enriched = enrich(batch, info_cache.get()).cache()

        snapshots = enriched.withColumn(
            "_id",
            F.concat_ws("|", "station_id", F.date_format("collected_at", "yyyy-MM-dd'T'HH:mm:ss.SSS")),
        )
        write_mongo(snapshots, "station_snapshots")

        # Dernier état par station (un micro-batch peut contenir plusieurs collectes).
        w = Window.partitionBy("station_id").orderBy(F.col("collected_at").desc())
        latest = (enriched.withColumn("_rn", F.row_number().over(w)).where("_rn = 1")
                          .drop("_rn").withColumn("_id", F.col("station_id"))
                          .withColumn("processed_batch_id", F.lit(batch_id)))
        write_mongo(latest, "station_latest")

        counts = {r["status"]: r["count"] for r in latest.groupBy("status").count().collect()}
        print(f"[velib] batch {batch_id} : {enriched.count()} instantanés, "
              f"{latest.count()} stations — {counts}")
        enriched.unpersist()

    return write_batch


def upsert_writer(collection: str):
    def write_batch(batch: DataFrame, batch_id: int) -> None:
        if not batch.isEmpty():
            write_mongo(batch, collection)
            print(f"[velib] batch {batch_id} : {batch.count()} document(s) -> {collection}")
    return write_batch


# --------------------------------------------------------------------------- #
# Point d'entrée
# --------------------------------------------------------------------------- #
def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--sink", choices=["mongo", "console"], default="mongo",
                        help="console : simple affichage du DataFrame parsé (jour 1)")
    args = parser.parse_args()

    spark = (
        SparkSession.builder.appName("velib-real-time-analytics")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", os.getenv("SHUFFLE_PARTITIONS", "4"))
        .config("spark.sql.streaming.stateStore.stateSchemaCheck", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    stations = parse_status(read_status_stream(spark))

    if args.sink == "console":
        (stations.writeStream.format("console")
            .option("truncate", "false").option("numRows", 20)
            .trigger(processingTime=TRIGGER_INTERVAL)
            .start().awaitTermination())
        return

    # Doublons : un même instantané (station_id, collected_at) reçu deux fois
    # — par exemple après un rejeu côté producteur — n'est traité qu'une fois.
    deduped = (stations.withWatermark("collected_at", WATERMARK_DELAY)
                       .dropDuplicatesWithinWatermark(["station_id", "collected_at"]))

    info_cache = InfoCache(spark)
    ckpt = CHECKPOINT_ROOT.rstrip("/")

    (deduped.writeStream.queryName("snapshots")
        .foreachBatch(make_snapshot_writer(info_cache))
        .option("checkpointLocation", f"{ckpt}/snapshots")
        .trigger(processingTime=TRIGGER_INTERVAL)
        .start())

    (station_window_agg(deduped).writeStream.queryName("station_windows")
        .outputMode("update")   # la fenêtre en cours est mise à jour à chaque batch
        .foreachBatch(upsert_writer("station_windows_5min"))
        .option("checkpointLocation", f"{ckpt}/station_windows")
        .trigger(processingTime=TRIGGER_INTERVAL)
        .start())

    (city_window_agg(deduped).writeStream.queryName("city_windows")
        .outputMode("update")
        .foreachBatch(upsert_writer("city_windows_5min"))
        .option("checkpointLocation", f"{ckpt}/city_windows")
        .trigger(processingTime=TRIGGER_INTERVAL)
        .start())

    print(f"[velib] 3 requêtes démarrées — checkpoints dans {ckpt}")
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
