<div align="center">

# 🚕 TaaSim

### Plateforme de simulation de mobilité urbaine en temps réel — Casablanca

*Dispatch de taxis, streaming événementiel, prévision de la demande par machine learning et API REST.*

[![Démo vidéo](https://img.shields.io/badge/▶%20Démo%20vidéo-B1D58A?style=for-the-badge&logo=linkedin&logoColor=0D1117&labelColor=0D1117)](https://lnkd.in/p/esa8EGp6)
![Kafka](https://img.shields.io/badge/Kafka-B1D58A?style=for-the-badge&logo=apachekafka&logoColor=0D1117&labelColor=0D1117)
![Flink](https://img.shields.io/badge/Flink-B1D58A?style=for-the-badge&logo=apacheflink&logoColor=0D1117&labelColor=0D1117)
![Spark](https://img.shields.io/badge/Spark-B1D58A?style=for-the-badge&logo=apachespark&logoColor=0D1117&labelColor=0D1117)
![Cassandra](https://img.shields.io/badge/Cassandra-B1D58A?style=for-the-badge&logo=apachecassandra&logoColor=0D1117&labelColor=0D1117)
![FastAPI](https://img.shields.io/badge/FastAPI-B1D58A?style=for-the-badge&logo=fastapi&logoColor=0D1117&labelColor=0D1117)

</div>

> **Capstone Big Data — ENSA Al Hoceima · 2025-2026**
> Encadrant : Pr. Mohamed EL Marouani

---

## ✨ En bref

- **Architecture Kappa** : un seul pipeline streaming, sans couche batch séparée
- **1,7 M de trajets** du dataset Porto Taxi remappés sur les arrondissements de Casablanca
- **Matching véhicule ↔ passager en moins de 5 secondes**
- **Prévision de la demande par zone** avec un GBTRegressor : environ **33,6 % d'amélioration** par rapport à une baseline naïve
- **API REST sécurisée** (JWT, rôles `rider` / `admin`) et **monitoring temps réel** sous Grafana

---

## 🎬 Démo

[![Voir la démo vidéo](https://img.shields.io/badge/▶%20Voir%20la%20démo%20sur%20LinkedIn-B1D58A?style=for-the-badge&logo=linkedin&logoColor=0D1117&labelColor=0D1117)](https://lnkd.in/p/esa8EGp6)

### Dashboard Grafana : demande réelle vs prédiction ML, heures de pointe, trajets par zone

<img src="docs/images/grafana-dashboard.png" alt="Dashboard Grafana TaaSim" width="100%" />

### Carte de chaleur de la demande sur Casablanca

<img src="docs/images/heatmap-casablanca.png" alt="Heatmap de la demande à Casablanca" width="100%" />

---

## 📐 Architecture

TaaSim suit une **architecture Kappa** : les données entrent par Kafka, sont traitées en continu par Flink, stockées dans Cassandra, puis exposées par l'API. La partie ML s'appuie sur le data lake MinIO.

```mermaid
flowchart LR
    %% ---------- Sources ----------
    subgraph SRC["1 · Sources"]
        D["Dataset Porto Taxi<br/>(CSV)"]
        E["ETL PySpark<br/>remapping Casablanca"]
        D --> E
    end

    %% ---------- Lac de données ----------
    subgraph LAKE["2 · Data lake"]
        M[("MinIO<br/>Parquet curated")]
    end

    %% ---------- Ingestion ----------
    subgraph ING["3 · Ingestion"]
        P1["Producer GPS<br/>véhicules"]
        P2["Producer<br/>demandes de courses"]
        K{{"Apache Kafka<br/>raw.gps · trip.requests"}}
        P1 --> K
        P2 --> K
    end

    %% ---------- Traitement ----------
    subgraph PROC["4 · Traitement temps réel (Flink)"]
        F1["GPS<br/>Normalizer"]
        F2["Demand<br/>Aggregator"]
        F3["Trip<br/>Matcher"]
    end

    %% ---------- Stockage et service ----------
    subgraph SERVE["5 · Stockage & exposition"]
        C[("Cassandra<br/>trips · positions")]
        API["FastAPI<br/>REST + JWT"]
        G["Grafana<br/>dashboards"]
    end

    %% ---------- ML ----------
    subgraph ML["6 · Machine learning"]
        FE["Feature engineering<br/>PySpark"]
        GBT["GBTRegressor<br/>MLlib"]
        MOD[("MinIO<br/>demand_v1")]
        FE --> GBT --> MOD
    end

    E --> M
    M --> P1
    M --> P2
    K --> F1
    K --> F2
    K --> F3
    F1 --> C
    F2 --> C
    F3 --> C
    C --> API
    C --> G
    M --> FE
    MOD --> API

    classDef source fill:#F4F9EC,stroke:#7FA65A,color:#0D1117;
    classDef stream fill:#B1D58A,stroke:#7FA65A,color:#0D1117;
    classDef store fill:#E9C46A,stroke:#B08A2E,color:#0D1117;
    classDef serve fill:#0D1117,stroke:#B1D58A,color:#F4F9EC;
    class D,E source;
    class P1,P2,K,F1,F2,F3 stream;
    class M,C,MOD store;
    class API,G,FE,GBT serve;
```

**Lecture rapide du schéma**
1. Les données Porto sont nettoyées et remappées sur Casablanca, puis stockées en Parquet dans MinIO.
2. Deux producers rejouent les positions GPS et les demandes de courses dans Kafka.
3. Trois jobs Flink normalisent les positions, agrègent la demande par zone et associent chaque demande à un véhicule disponible.
4. Les résultats sont écrits dans Cassandra, puis exposés par l'API et visualisés dans Grafana.
5. En parallèle, un modèle GBT prédit la demande par zone et fenêtre temporelle, servi via `/predict/demand`.

---

## 📦 Stack technique

| Couche | Technologie |
|--------|-------------|
| Data lake | MinIO (compatible S3) |
| Traitement batch | Apache Spark (PySpark) |
| Streaming | Apache Kafka (KRaft), Apache Flink |
| Base opérationnelle | Apache Cassandra |
| Machine learning | PySpark MLlib, GBTRegressor |
| API | FastAPI, JWT (`python-jose`, `passlib`) |
| Observabilité | Grafana |
| Conteneurisation | Docker, Docker Compose |
| Documentation API | Swagger UI statique (GitHub Pages) |

---

## 🗂️ Structure du dépôt

```
taasim/
├── notebooks/
│   ├── 01_eda.ipynb                    # Exploration du dataset Porto
│   └── 02_zone_remapping_v3.ipynb      # ETL PySpark + remapping Casablanca
├── producers/
│   ├── vehicle_gps_producer.py         # Simule les GPS des taxis → Kafka
│   └── trip_request_producer.py        # Simule les demandes de courses → Kafka
├── flink-jobs/
│   ├── gps_normalizer/                 # Normalisation et filtrage GPS
│   ├── demand_aggregator/              # Agrégation de la demande par zone/fenêtre
│   └── trip_matcher/                   # Matching passager ↔ véhicule disponible
├── ml/
│   ├── train_demand_model.py           # Entraînement GBTRegressor
│   ├── evaluate_model.py               # RMSE, MAE, R², comparaison à la baseline
│   └── model_persistence.py            # Sauvegarde/chargement depuis MinIO
├── api/
│   ├── main.py                         # Point d'entrée FastAPI
│   ├── auth.py                         # JWT (rôles rider / admin)
│   ├── routers/                        # trips · vehicles · forecast
│   └── schemas.py                      # Modèles Pydantic
├── data/                               # GeoJSON arrondissements, graphe routier, mapping zones
├── docs/                               # Swagger UI statique, openapi.json, images
├── docker-compose.yml                  # Orchestration de tous les services
└── README.md
```

---

## 🚀 Démarrage rapide

**Prérequis** : Docker & Docker Compose, Python 3.10+, 16 Go de RAM recommandés (Spark + Flink + Kafka).

**1. Lancer tous les services**

```bash
docker compose up -d
```

Services démarrés : MinIO, Kafka (KRaft), Flink (JobManager + TaskManager), Cassandra, Jupyter, Spark (master/worker), FastAPI, Grafana.

**2. Préparer les données** : exécuter dans Jupyter (`http://localhost:8888`) le notebook `02_zone_remapping_v3.ipynb`. Il génère les fichiers Parquet dans MinIO. Le notebook `01_eda.ipynb` est optionnel.

**3. Lancer le producer GPS**

```bash
docker exec -it taasim-jupyter python -u \
  /home/jovyan/work/producers/vehicle_gps_producer.py \
  --curated-bucket curated \
  --curated-prefix porto-trips \
  --geojson-path /home/jovyan/work/data/Arrondissements.geojson \
  --snap-graph-cache /home/jovyan/work/data/casa_graph.graphml \
  --max-vehicles 50 \
  --max-trips 5000 \
  --minio-endpoint minio:9000 \
  --bootstrap-servers kafka:9092
```

**4. Entraîner le modèle ML**

```bash
docker exec -it taasim-spark-master spark-submit \
  --master spark://spark-master:7077 \
  /home/jovyan/work/ml/train_demand_model.py
```

**5. Accéder aux interfaces**

| Interface | URL |
|-----------|-----|
| Swagger UI | `http://localhost:8000/docs` |
| ReDoc | `http://localhost:8000/redoc` |
| Grafana | `http://localhost:3000` |

---

## 🤖 Modèle ML : prévision de la demande

- **Algorithme** : Gradient Boosted Tree Regressor (PySpark MLlib)
- **Cible** : nombre de courses demandées par zone et par fenêtre temporelle
- **Validation** : split temporel (entraînement avant, test après)
- **Résultat** : environ **33,6 % d'amélioration** par rapport à une baseline naïve (valeur précédente)
- **Persistance** : `s3a://machine-learning/models/demand_v1/`

---

## 🔌 API : endpoints principaux

| Méthode | Route | Description | Rôle |
|---------|-------|-------------|------|
| `POST` | `/auth/token` | Obtenir un JWT | — |
| `POST` | `/trips/` | Créer une course | rider |
| `GET` | `/trips/{id}` | Statut d'une course | rider |
| `GET` | `/vehicles/zone/{zone_id}` | Véhicules disponibles dans une zone | admin |
| `GET` | `/predict/demand` | Prévision de demande (ML) | admin |

**Exemple de message Kafka** (topic `raw.gps`) :

```json
{
  "taxi_id": 20000589,
  "timestamp": "2026-04-24T10:49:03.123456",
  "lat": 33.574821,
  "lon": -7.591034,
  "zone_id": 2,
  "zone_name": "Anfa",
  "speed": 43.7,
  "status": "moving",
  "trip_progress": 0.42,
  "road_snapped": true
}
```

---

## 📊 Observabilité

Grafana (`http://localhost:3000`) propose trois dashboards :

- **GPS Live** : positions des taxis en temps réel par zone
- **Demand Heatmap** : demande agrégée par zone et fenêtre temporelle
- **Trip Pipeline** : statut des courses (pending → assigned → completed)

---

## 📚 Documentation en ligne

La documentation API statique (Swagger UI + `openapi.json`) est hébergée sur GitHub Pages : **https://VOTRE_USERNAME.github.io/taasim**

> ⚠️ Les appels en direct nécessitent le stack Docker en local ou une exposition via ngrok.

---

## 🐛 Dépannage

| Erreur | Cause | Solution |
|--------|-------|----------|
| `Killed` au démarrage du producer | Mémoire insuffisante (Spark) | Réduire `--max-trips` à 2000 |
| `DNS failure kafka:9092` | Lancé hors Docker | Utiliser `docker exec` ou `--bootstrap-servers localhost:9092` |
| `No .parquet found` | Notebook non exécuté | Exécuter `02_zone_remapping_v3.ipynb` d'abord |
| Cassandra vide (pas de `pending`) | Flink ne traite que les GPS simulés | Créer une course via Swagger pour déclencher le pipeline complet |
| Spark OOM (shuffle) | Trop de partitions ou mémoire limitée | Augmenter `spark.executor.memory` ou réduire le dataset |

---

## 👥 Équipe

Ilhame El Mettichi · Soumya Laaouina · Ily

**Encadrant** : Pr. Mohamed EL Marouani, ENSA Al Hoceima

---

## 📄 Licence

Projet académique, ENSA Al Hoceima. Tous droits réservés.
