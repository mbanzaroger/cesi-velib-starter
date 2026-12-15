# Projet CESI — Vélib' Real-Time Analytics

Chaîne de traitement distribuée des données de disponibilité Vélib' Métropole (flux Open Data GBFS) :

```
API GBFS → Producteur Python → Kafka → Spark Structured Streaming → MongoDB → Tableau de bord
```

Le socle Docker d'origine (Kafka, Spark, MongoDB) vient du dépôt de démarrage CESI. Ce fork y ajoute le pipeline complet : le producteur, les topics, le job Spark, la persistance, la restitution, les tests et la documentation.

---

## 1. Architecture

```mermaid
flowchart LR
    A1[station_status.json<br/>API GBFS] -->|HTTP toutes les 60 s| P
    A2[station_information.json<br/>API GBFS] -->|HTTP toutes les heures| P
    P[Producteur Python<br/>validation + collected_at] -->|1 message / station<br/>clé = station_id| K1[(Kafka<br/>velib-stations<br/>3 partitions)]
    P -->|topic compacté| K2[(Kafka<br/>velib-station-info)]
    K1 -->|readStream| S[Spark Structured Streaming<br/>parsing · typage · nettoyage<br/>déduplication · indicateurs<br/>fenêtres 5 min]
    K2 -->|lecture batch, enrichissement| S
    S <-->|checkpoints| C[(Volume<br/>spark_checkpoints)]
    S -->|upsert _id déterministe| M[(MongoDB<br/>base velib)]
    M --> D[Tableau de bord Streamlit<br/>+ rapport check_mongo.py]
```

| Composant | Fichier | Rôle |
|---|---|---|
| Producteur | `producer/velib_producer.py` | Interroge l'API (retries, backoff), valide la structure GBFS, ajoute `collected_at` (UTC), publie un message par station. Un instantané identique au précédent (même `last_updated`) n'est pas republié. |
| Configuration | `.env.example`, `producer/settings.py` | Tous les paramètres (URL, Kafka, intervalle, seuils) sont des variables d'environnement. |
| Topics Kafka | `scripts/create_topics.sh` / `.ps1` | `velib-stations` (3 partitions, rétention 3 j) et `velib-station-info` (compacté). |
| Job Spark | `spark_jobs/velib_streaming.py` | Trois requêtes de streaming, chacune avec son checkpoint : `snapshots`, `station_windows`, `city_windows`. |
| Persistance | MongoDB, base `velib` | 4 collections (voir §5). |
| Restitution | `dashboard/app.py`, `scripts/check_mongo.py` | Tableau de bord avec indicateurs, carte, classements et évolution sur 5 min, plus un rapport texte. |
| Tests | `tests/` | Producteur, transformations Spark, streaming de bout en bout avec redémarrage, restitution. |

### Modifications du socle Docker (`docker-compose.yml`)

- **Second listener Kafka `kafka:29092`**. Le producteur, lancé sur la machine hôte, utilise `localhost:9092`. Spark tourne dans le réseau Docker : `localhost` y désigne son propre conteneur, il passe donc par `kafka:29092`.
- **Création automatique des topics désactivée** : les topics sont créés explicitement.
- **Spark** : montage de `./spark_jobs` dans `/opt/spark-apps`, ajout d'un volume **`spark_checkpoints` partagé** entre master et worker (le state store des fenêtres est écrit par les executors) et d'un volume de cache Ivy pour ne pas retélécharger les connecteurs. Le port `4040` est exposé pour l'UI du job.
- Les conteneurs Spark tournent en `root` pour pouvoir écrire dans les volumes nommés. Ce choix convient à un TP local, pas à la production.

---

## 2. Démarrage rapide

Prérequis : Docker et Docker Compose v2, Python 3.10 ou plus.

```bash
# 1. Services
docker compose up -d
docker compose ps

# 2. Environnement Python
python3 -m venv .venv && source .venv/bin/activate     # Windows : py -m venv .venv ; .venv\Scripts\Activate.ps1
pip install -r requirements.txt
cp .env.example .env                                   # Windows : copy .env.example .env

# 3. Topics Kafka (le producteur les crée aussi s'ils manquent)
./scripts/create_topics.sh                             # Windows : .\scripts\create_topics.ps1

# 4. Producteur (terminal 1)
python -m producer.velib_producer

# 5. Job Spark (terminal 2)
./scripts/run_spark.sh                                 # Windows : .\scripts\run_spark.ps1

# 6. Vérification et restitution (terminal 3)
python scripts/check_mongo.py --indexes
python scripts/smoke_test.py                         # vérifie toute la chaîne (OK/KO)
streamlit run dashboard/app.py                         # http://localhost:8501
```

| Interface | URL |
|---|---|
| Spark Master | http://localhost:8080 |
| Spark Worker | http://localhost:8081 |
| Job Spark (onglet *Structured Streaming*) | http://localhost:4040 |
| Tableau de bord | http://localhost:8501 |

Au premier lancement, `run_spark` télécharge les connecteurs Kafka et MongoDB depuis Maven Central (1 à 2 minutes). Ils sont ensuite conservés dans le volume `spark_ivy`.

---

## 3. Jour 1 — Collecte, Kafka, première consommation Spark

### 3.1 Inspecter la source

```bash
python scripts/velib_live.py      # script fourni : aperçu des deux API dans le terminal
```

Champs observés dans `station_status.json` (format GBFS) :

| Champ | Type reçu | Traitement |
|---|---|---|
| `station_id` | entier (parfois très grand) | normalisé en **chaîne** par le producteur (clé Kafka et clé de jointure) |
| `num_bikes_available` / `numBikesAvailable` | entier | le premier non nul est retenu ; valeur négative ou non numérique → ligne rejetée |
| `num_bikes_available_types` | liste `[{"mechanical": n}, {"ebike": n}]` | sommé par type ; `null` si absent (inconnu ≠ 0) |
| `num_docks_available` / `numDocksAvailable` | entier | idem vélos |
| `is_installed`, `is_renting`, `is_returning` | `0`/`1` (ou booléens GBFS v2) | convertis en booléens |
| `last_reported` | epoch en secondes, facultatif | converti en timestamp, sinon `null` |

### 3.2 Producteur

```bash
python -m producer.velib_producer           # boucle (60 s par défaut)
python -m producer.velib_producer --once    # une seule collecte
```

Le producteur fonctionne ainsi :

- **Erreurs gérées** : timeout ou coupure réseau, HTTP 5xx et 429 (3 tentatives avec backoff exponentiel), HTTP 4xx (pas de nouvel essai), JSON invalide et structure GBFS invalide (`data.stations` absent ou vide). Une erreur ne fait jamais tomber la boucle : la collecte suivante a lieu normalement.
- **Message publié** : tous les champs source de la station, sans modification, plus `station_id` (chaîne), `collected_at` (ISO 8601 UTC), `feed_last_updated` et `source`.
- **Fiabilité** : `acks=all` et `enable.idempotence=true` côté Kafka, déduplication des stations au sein d'un même instantané, arrêt propre sur Ctrl+C avec vidage du buffer.

Exemple de message (`velib-stations`, clé `213688169`) :

```json
{"stationCode": "16107", "station_id": "213688169", "num_bikes_available": 2, "numBikesAvailable": 2,
 "num_bikes_available_types": [{"mechanical": 1}, {"ebike": 1}], "num_docks_available": 33,
 "numDocksAvailable": 33, "is_installed": 1, "is_returning": 1, "is_renting": 1,
 "last_reported": 1797243540, "collected_at": "2026-12-14T10:20:00.000Z",
 "feed_last_updated": 1797243600, "source": "station_status"}
```

### 3.3 Vérifier la réception dans Kafka

```bash
python scripts/check_kafka.py               # offsets par partition + derniers messages
python scripts/check_kafka.py -t velib-station-info -n 2

# ou avec les outils Kafka du conteneur
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic velib-stations --max-messages 3 --property print.key=true
```

### 3.4 Première consommation Spark (affichage console)

```bash
./scripts/run_spark.sh --sink console
```

Cette commande affiche le DataFrame parsé et typé à chaque micro-batch. Le job est visible sur http://localhost:8080 (*Running Applications*) et http://localhost:4040.

---

## 4. Jour 2 — Traitements, fenêtres, checkpoint, MongoDB

### 4.1 Préparation des données (`parse_status`, `parse_info`, `enrich`)

- **Typage robuste** : les champs sont lus en chaîne puis convertis. Un champ mal typé donne `null` sans faire perdre le message entier.
- **Valeurs nulles** : une ligne sans `station_id`, sans `collected_at` ou sans compteur de vélos ou de bornettes valide est écartée. Les champs facultatifs (types de vélos, `last_reported`, capacité) restent `null`, jamais 0.
- **Doublons** : `dropDuplicatesWithinWatermark(station_id, collected_at)`, avec un watermark de 10 minutes.
- **Enrichissement** : jointure gauche avec la dernière version de chaque station lue dans `velib-station-info`, rafraîchie toutes les 20 micro-batches. Une station absente de `station_information` est conservée, avec un nom `null`.
- **Ancienneté** : `data_age_seconds = collected_at − last_reported` fait ressortir les stations qui ne remontent plus d'information.

### 4.2 Indicateurs

| Indicateur | Calcul |
|---|---|
| Disponibilité par station | `bikes_available`, `docks_available`, `mechanical_available`, `ebike_available`, états opérationnels |
| Taux de remplissage | `fill_rate = vélos / capacité` quand la capacité est connue, sinon `vélos / (vélos + bornettes)` |
| Catégorie (`status`) | `HORS_SERVICE` (non installée ou location impossible) › `VIDE` (0 vélo) › `PLEINE` (0 bornette) › `FAIBLE_DISPO` (≤ 2 vélos ou < 10 %) › `PRESQUE_PLEINE` (≤ 2 bornettes ou > 90 %) › `NORMALE` |
| Stations à surveiller | `to_watch = status ≠ NORMALE` |
| Répartition mécanique / électrique | par station, par fenêtre et au niveau de la métropole |
| Classements | stations les plus saturées et les moins disponibles (tableau de bord et `check_mongo.py`) |
| Évolution sur 5 minutes | par station (moyenne, min et max de vélos et bornettes, station vide ou pleine dans la fenêtre) et pour la métropole (totaux moyens par instantané, nombre moyen de stations vides ou pleines) |

Les seuils se règlent par variables d'environnement (`LOW_BIKES_THRESHOLD`, `LOW_DOCKS_THRESHOLD`, `LOW_FILL_RATE`, `HIGH_FILL_RATE`).

**Analyse temporelle** : les fenêtres sont calculées sur `collected_at`, l'heure de collecte, qui est homogène pour tout un instantané. `last_reported` sert à mesurer la fraîcheur de la donnée de chaque station. Une fenêtre de 5 minutes contient environ 5 collectes. Au niveau de la métropole, les sommes sont donc divisées par le nombre de collectes : on obtient un total moyen par instantané, et non un cumul qui n'aurait pas de sens.

Un instantané n'est **pas** une location. Une baisse de 3 vélos entre deux collectes peut cacher 5 départs et 2 retours : aucun indicateur ne compte donc de « locations ».

### 4.3 Checkpoint et reprise après interruption

Chaque requête a son propre checkpoint dans le volume Docker `spark_checkpoints` :

```
/opt/spark-checkpoints/snapshots        offsets Kafka + état de déduplication
/opt/spark-checkpoints/station_windows  offsets + état des fenêtres par station
/opt/spark-checkpoints/city_windows     offsets + état des fenêtres métropole
```

**Procédure de test de reprise :**

```bash
# 1. Le pipeline tourne depuis quelques minutes : noter l'état
python scripts/check_mongo.py
docker compose exec spark-master ls /opt/spark-checkpoints/snapshots/offsets   # n° du dernier batch

# 2. Arrêter le job Spark (Ctrl+C) en laissant le producteur tourner 3 à 5 minutes

# 3. Relancer
./scripts/run_spark.sh
```

Comportement attendu, à constater et à commenter dans le dossier :

1. Les numéros de batch reprennent à la suite (`offsets/N+1`). Le premier batch lit tout l'arriéré accumulé dans Kafka pendant l'arrêt : aucune collecte n'est perdue.
2. Les fenêtres de 5 minutes à cheval sur l'arrêt sont complétées à partir de l'état sauvegardé (par exemple `snapshots` passe de 2 à 5 pour la fenêtre interrompue).
3. Aucun doublon n'apparaît : `check_mongo.py` affiche `Doublons … : 0`. `foreachBatch` est *at-least-once*, donc un batch interrompu peut être rejoué. Comme chaque écriture est un **upsert sur un `_id` déterministe**, un rejeu remplace les documents au lieu de les dupliquer.

Pour repartir de zéro (par exemple après une modification de la structure des requêtes, incompatible avec un checkpoint existant) :

```bash
docker compose exec spark-master rm -rf /opt/spark-checkpoints/snapshots /opt/spark-checkpoints/station_windows /opt/spark-checkpoints/city_windows
```

Le job relit alors le topic depuis le début (`startingOffsets=earliest`), et les upserts évitent les doublons dans MongoDB.

Ce comportement est vérifié automatiquement par `tests/test_spark_pipeline.py::test_streaming_end_to_end_with_restart`.

---

## 5. Modèle de données MongoDB (base `velib`)

| Collection | `_id` | Contenu |
|---|---|---|
| `station_latest` | `station_id` | Dernier état de chaque station : compteurs, nom, coordonnées, capacité, `fill_rate`, `status`, `to_watch` |
| `station_snapshots` | `station_id\|collected_at` | Historique de tous les instantanés nettoyés et enrichis |
| `station_windows_5min` | `station_id\|window_start` | Agrégats par station et par fenêtre de 5 minutes |
| `city_windows_5min` | `window_start` | Agrégats de la métropole par fenêtre de 5 minutes |

Contrôles des écritures :

```bash
python scripts/check_mongo.py --indexes
python scripts/smoke_test.py                         # vérifie toute la chaîne (OK/KO)
docker compose exec mongodb mongosh velib --eval 'db.station_latest.countDocuments({status: "VIDE"})'
docker compose exec mongodb mongosh velib --eval 'db.station_windows_5min.find().sort({window_start: -1}).limit(3)'
```

Volume indicatif : environ 1 500 stations par minute, soit 2 millions de documents par jour dans `station_snapshots`. C'est acceptable pour un TP de 2 jours.

---

## 6. Restitution

- **Tableau de bord** (`streamlit run dashboard/app.py`) : indicateurs clés, répartition par catégorie, carte des stations colorées par état, évolution sur 5 minutes (mécaniques et électriques, stations vides et pleines), classements, détail d'une station.
- **Rapport texte** (`python scripts/check_mongo.py`) : comptages, exemples de documents, contrôle des doublons, répartition par catégorie, top 10 des stations saturées et des moins disponibles.

---

## 7. Tests

```bash
pip install -r requirements.txt pyspark==3.5.6 mongomock   # PySpark nécessite Java 17
python -m pytest -q
```

| Fichier | Ce qui est vérifié |
|---|---|
| `tests/test_producer.py` | Validation GBFS, construction des messages, retries HTTP / réseau / JSON, non-republication d'un instantané inchangé |
| `tests/test_spark_pipeline.py` | Parsing et typage, rejet des valeurs invalides, enrichissement, catégories, fenêtres de 5 minutes, **streaming de bout en bout avec doublons et redémarrage depuis le checkpoint** |
| `tests/test_restitution.py` | Rapport `check_mongo.py` et rendu du tableau de bord sur une base simulée |

Les fichiers `tests/fixtures/*.json` sont des **jeux de test** au format GBFS, avec des valeurs fictives. Ils ne servent qu'aux tests : le pipeline ne traite que les données réelles de l'API.

---

## 8. Preuves d'exécution à joindre au dossier

À placer dans `docs/preuves/` :

1. `docker compose ps` avec les 4 services à l'état *running* ou *healthy*.
2. Les logs du producteur, par exemple : `station_status : 1500 stations reçues, 1500 publiées…`.
3. `python scripts/check_kafka.py` : offsets et messages.
4. Captures de l'UI Spark (8080 et 4040, onglet *Structured Streaming*).
5. La sortie de `./scripts/run_spark.sh --sink console`.
6. La sortie de `python scripts/check_mongo.py` avant et après le test de reprise.
7. Des captures du tableau de bord.

---

## 9. Dépannage

| Symptôme | Cause probable et solution |
|---|---|
| Spark : `Connection to node -1 (localhost/127.0.0.1:9092) could not be established` | Le job utilise `localhost:9092` : il doit utiliser `kafka:29092` (valeur par défaut). Vérifier que le `docker-compose.yml` modifié est bien lancé (`docker compose up -d --force-recreate kafka`). |
| `Failed to find data source: kafka` ou `mongodb` | Lancer le job via `scripts/run_spark.*`, qui passe les `--packages`. |
| `Initial job has not accepted any resources` | Le worker n'est pas enregistré, ou un autre job occupe les 2 cœurs : vérifier http://localhost:8080. |
| Erreur de compatibilité du checkpoint après modification du code | Supprimer les checkpoints (§4.3). |
| Carte vide dans le tableau de bord | Le topic `velib-station-info` n'est pas encore alimenté : démarrer le producteur avant le job Spark. |
| `confluent_kafka` ne s'installe pas | Mettre `pip` à jour (`python -m pip install -U pip`). Des wheels existent pour Windows, macOS et Linux. |

Pour arrêter les services, utiliser `docker compose down` (les données sont conservées) ou `docker compose down -v` (tous les volumes sont supprimés, checkpoints compris).

## Sources

- API station_status : https://velib-metropole-opendata.smovengo.cloud/opendata/Velib_Metropole/station_status.json
- API station_information : https://velib-metropole-opendata.smovengo.cloud/opendata/Velib_Metropole/station_information.json
- Standard GBFS : https://gbfs.org/

## Tableau de bord interactif de démonstration

`dashboard/demo/index.html` est une page autonome (données **fictives**) qui présente les indicateurs du projet : filtres par catégorie, recherche, classement, carte et courbes sur fenêtres de 5 minutes.

```bash
./scripts/serve_demo.sh          # http://localhost:8000 (Codespaces : onglet PORTS)
```

Le tableau de bord branché sur les vraies données MongoDB reste `dashboard/app.py` (`streamlit run dashboard/app.py`).
