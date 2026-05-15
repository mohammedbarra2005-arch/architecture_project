# 🗞️ News Platform - Architecture Big Data

Plateforme de collecte et analyse d'articles de presse marocains et internationaux.

## 🏗️ Architecture

```
[Sites Web] → [Scraper Python] ──┬──→ [Kafka] → [Speed Layer]
                                 └──→ [MinIO Bronze] → [Silver] → [Gold] → [PostgreSQL DW] → [Grafana]
                                              ↑_____________↑
                                           [Airflow orchestre tout]
```

## 🚀 Démarrage rapide

### 1. Prérequis
- Docker Desktop installé et lancé
- Git

### 2. Cloner et lancer

```bash
# Cloner le projet
git clone <ton-repo>
cd news-platform

# Lancer TOUS les services
docker-compose up -d

# Voir les logs
docker-compose logs -f
```

### 3. Vérifier que tout tourne

```bash
docker-compose ps
```

---

## 🌐 Interfaces disponibles

| Service       | URL                        | Login          |
|---------------|----------------------------|----------------|
| Airflow       | http://localhost:8080       | admin / admin  |
| MinIO         | http://localhost:9001       | minioadmin / minioadmin123 |
| Kafka UI      | http://localhost:8090       | (pas de login) |
| Grafana       | http://localhost:3000       | admin / admin123 |

---

## 📁 Structure du projet

```
news-platform/
├── docker-compose.yml          ← Configuration de tous les services
├── .env                        ← Variables d'environnement
│
├── scraper/                    ← Collecte des articles
│   ├── Dockerfile
│   ├── requirements.txt
│   └── main.py                 ← Script principal (Kafka + MinIO)
│
├── airflow/
│   └── dags/
│       └── news_batch_pipeline.py  ← DAG : Bronze → Silver → Gold → DW
│
├── data-warehouse/
│   └── init/
│       └── 01_schema.sql       ← Tables analytiques PostgreSQL
│
└── grafana/
    └── provisioning/           ← Configuration dashboards
```

---

## 🔄 Pipeline de données

### Couches Médaillon

| Couche   | Bucket MinIO | Contenu                          |
|----------|-------------|----------------------------------|
| Bronze   | `bronze/`   | Articles bruts (JSON complet)    |
| Silver   | `silver/`   | Articles nettoyés + quality score|
| Gold     | `gold/`     | Agrégations, tendances, keywords |

### Orchestration Airflow

Le DAG `news_batch_pipeline` tourne **toutes les heures** et fait :
1. `scrape_sources` → collecte les RSS
2. `bronze_to_silver` → nettoyage + validation
3. `silver_to_gold` → agrégations + top keywords
4. `load_to_datawarehouse` → chargement PostgreSQL

---

## 🛑 Arrêter les services

```bash
docker-compose down          # Arrêter (garde les données)
docker-compose down -v       # Arrêter + supprimer les données
```

## 📊 Topics Kafka

- `articles-raw` : articles bruts envoyés par le scraper

## 🔧 Commandes utiles

```bash
# Voir les logs d'un service spécifique
docker-compose logs -f scraper
docker-compose logs -f airflow-scheduler

# Relancer un seul service
docker-compose restart scraper

# Entrer dans un container
docker-compose exec scraper bash
```
