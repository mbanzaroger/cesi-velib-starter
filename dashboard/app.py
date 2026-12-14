"""Tableau de bord Vélib' — restitution des indicateurs stockés dans MongoDB.

    streamlit run dashboard/app.py
"""

import os
from datetime import timedelta

import pandas as pd
import pydeck as pdk
import streamlit as st
from pymongo import MongoClient

try:
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:
    pass

MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
MONGO_DB = os.getenv("MONGO_DB", "velib")
TZ = "Europe/Paris"

STATUS_COLORS = {
    "VIDE": [215, 48, 39],
    "FAIBLE_DISPO": [252, 141, 89],
    "NORMALE": [26, 152, 80],
    "PRESQUE_PLEINE": [145, 191, 219],
    "PLEINE": [69, 117, 180],
    "HORS_SERVICE": [120, 120, 120],
}
STATUS_LABELS = {
    "VIDE": "Vide", "FAIBLE_DISPO": "Faible disponibilité", "NORMALE": "Normale",
    "PRESQUE_PLEINE": "Presque pleine", "PLEINE": "Pleine (0 bornette)", "HORS_SERVICE": "Hors service",
}

st.set_page_config(page_title="Vélib' — Real-Time Analytics", layout="wide")


@st.cache_resource
def get_db():
    return MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)[MONGO_DB]


def to_local(series: pd.Series) -> pd.Series:
    return pd.to_datetime(series, utc=True).dt.tz_convert(TZ)


@st.cache_data(ttl=30)
def load_latest() -> pd.DataFrame:
    docs = list(get_db().station_latest.find({}, {"_id": 0}))
    df = pd.DataFrame(docs)
    if not df.empty:
        df["collected_at"] = to_local(df["collected_at"])
        df["statut"] = df["status"].map(STATUS_LABELS)
    return df


@st.cache_data(ttl=30)
def load_city(hours: int) -> pd.DataFrame:
    db = get_db()
    last = db.city_windows_5min.find_one(sort=[("window_start", -1)])
    if not last:
        return pd.DataFrame()
    since = last["window_start"] - timedelta(hours=hours)
    df = pd.DataFrame(list(db.city_windows_5min.find({"window_start": {"$gte": since}}, {"_id": 0})))
    df["window_start"] = to_local(df["window_start"])
    return df.sort_values("window_start")


@st.cache_data(ttl=30)
def load_station_windows(station_id: str, hours: int) -> pd.DataFrame:
    db = get_db()
    docs = list(db.station_windows_5min.find({"station_id": station_id}, {"_id": 0})
                .sort("window_start", -1).limit(hours * 12))
    df = pd.DataFrame(docs)
    if not df.empty:
        df["window_start"] = to_local(df["window_start"])
        df = df.sort_values("window_start")
    return df


# --------------------------------------------------------------------------- #
st.title("Vélib' Métropole — Real-Time Analytics")
st.caption("API GBFS → Producteur Python → Kafka → Spark Structured Streaming → MongoDB → ce tableau de bord")

with st.sidebar:
    st.header("Paramètres")
    hours = st.slider("Historique affiché (heures)", 1, 48, 6)
    if st.button("Rafraîchir"):
        st.cache_data.clear()
    st.caption(f"Source : {MONGO_URI} / base {MONGO_DB}")

try:
    latest = load_latest()
except Exception as exc:  # Mongo indisponible
    st.error(f"Connexion MongoDB impossible : {exc}")
    st.stop()

if latest.empty:
    st.warning("Aucune donnée dans MongoDB. Lancez le producteur puis le job Spark.")
    st.stop()

last_collect = latest["collected_at"].max()
st.markdown(f"**Dernière collecte : {last_collect:%d/%m/%Y %H:%M:%S}** (heure de Paris)")

# --- Indicateurs clés ---------------------------------------------------------
c = st.columns(6)
c[0].metric("Stations", f"{len(latest):,}".replace(",", " "))
c[1].metric("Vélos disponibles", f"{int(latest['bikes_available'].sum()):,}".replace(",", " "))
c[2].metric("dont électriques", f"{int(latest['ebike_available'].fillna(0).sum()):,}".replace(",", " "))
c[3].metric("dont mécaniques", f"{int(latest['mechanical_available'].fillna(0).sum()):,}".replace(",", " "))
c[4].metric("Bornettes libres", f"{int(latest['docks_available'].sum()):,}".replace(",", " "))
c[5].metric("Stations à surveiller", int(latest["to_watch"].sum()))

# --- Répartition et carte -----------------------------------------------------
left, right = st.columns([1, 2])
with left:
    st.subheader("Catégories de stations")
    counts = (latest["status"].value_counts().reindex(STATUS_LABELS.keys()).fillna(0).astype(int)
              .rename(index=STATUS_LABELS))
    st.bar_chart(counts, horizontal=True)
    st.caption("Vide : 0 vélo · Pleine : 0 bornette · Faible / presque pleine : ≤ 2 vélos ou "
               "bornettes, ou remplissage < 10 % / > 90 % de la capacité.")
with right:
    st.subheader("Carte des stations")
    geo = latest.dropna(subset=["lat", "lon"]).copy()
    if geo.empty:
        st.info("Coordonnées indisponibles (topic velib-station-info vide ?).")
    else:
        geo["color"] = geo["status"].map(STATUS_COLORS)
        st.pydeck_chart(pdk.Deck(
            map_style=None,
            initial_view_state=pdk.ViewState(latitude=48.8566, longitude=2.3522, zoom=11),
            layers=[pdk.Layer("ScatterplotLayer", data=geo, get_position="[lon, lat]",
                              get_fill_color="color", get_radius=60, pickable=True)],
            tooltip={"text": "{name}\n{statut}\nVélos : {bikes_available} · Bornettes : {docks_available}"},
        ))

# --- Évolution sur fenêtres de 5 minutes -------------------------------------------
st.subheader("Évolution sur fenêtres de 5 minutes (métropole)")
city = load_city(hours)
if city.empty:
    st.info("Pas encore de fenêtre agrégée.")
else:
    g1, g2 = st.columns(2)
    g1.line_chart(city.set_index("window_start")[["avg_total_mechanical", "avg_total_ebike"]]
                  .rename(columns={"avg_total_mechanical": "Mécaniques", "avg_total_ebike": "Électriques"}))
    g1.caption("Nombre moyen de vélos disponibles par instantané dans la fenêtre")
    g2.line_chart(city.set_index("window_start")[["avg_empty_stations", "avg_full_stations"]]
                  .rename(columns={"avg_empty_stations": "Stations vides", "avg_full_stations": "Stations pleines"}))
    g2.caption("Nombre moyen de stations vides / pleines")

# --- Classements ------------------------------------------------------------------
st.subheader("Classements")
active = latest[latest["status"] != "HORS_SERVICE"]
cols = ["name", "statut", "bikes_available", "mechanical_available", "ebike_available",
        "docks_available", "capacity", "fill_rate"]
labels = {"name": "Station", "statut": "Catégorie", "bikes_available": "Vélos",
          "mechanical_available": "Méca.", "ebike_available": "Élec.", "docks_available": "Bornettes",
          "capacity": "Capacité", "fill_rate": "Remplissage"}
t1, t2, t3 = st.tabs(["Stations à surveiller", "Plus saturées", "Moins disponibles"])
with t1:
    watch = latest[latest["to_watch"]].sort_values(["status", "fill_rate"])
    st.dataframe(watch[cols].rename(columns=labels), hide_index=True, use_container_width=True)
with t2:
    st.dataframe(active.sort_values(["fill_rate", "docks_available"], ascending=[False, True])
                 .head(20)[cols].rename(columns=labels), hide_index=True, use_container_width=True)
with t3:
    st.dataframe(active.sort_values(["fill_rate", "bikes_available"]).head(20)[cols].rename(columns=labels),
                 hide_index=True, use_container_width=True)

# --- Détail d'une station ----------------------------------------------------------
st.subheader("Détail d'une station")
named = latest.assign(label=latest["name"].fillna(latest["station_id"])).sort_values("label")
choice = st.selectbox("Station", named["label"].tolist())
row = named[named["label"] == choice].iloc[0]
d = st.columns(4)
d[0].metric("Vélos", int(row["bikes_available"]))
d[1].metric("Bornettes", int(row["docks_available"]))
d[2].metric("Capacité", "?" if pd.isna(row.get("capacity")) else int(row["capacity"]))
d[3].metric("Catégorie", row["statut"])
hist = load_station_windows(row["station_id"], hours)
if not hist.empty:
    st.line_chart(hist.set_index("window_start")[["avg_bikes", "avg_docks"]]
                  .rename(columns={"avg_bikes": "Vélos (moy.)", "avg_docks": "Bornettes (moy.)"}))

st.caption("Un instantané GBFS décrit l'état d'une station à un instant donné ; "
           "les variations entre deux collectes ne correspondent pas forcément à une location.")
