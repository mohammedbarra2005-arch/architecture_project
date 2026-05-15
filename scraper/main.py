"""
NEWS PLATFORM - SCRAPER PRINCIPAL
==================================
Collecte les articles depuis les sites d'actualité,
les envoie dans Kafka (streaming) et les stocke dans MinIO Bronze.
"""

import os
import json
import uuid
import logging
import schedule
import time
from datetime import datetime

import requests
from bs4 import BeautifulSoup
from kafka import KafkaProducer
from minio import Minio
from io import BytesIO
import feedparser

# ================================================================
#  CONFIGURATION
# ================================================================
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(name)s - %(message)s'
)
logger = logging.getLogger("scraper")

KAFKA_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "localhost:9000")
MINIO_ACCESS = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET = os.getenv("MINIO_SECRET_KEY", "minioadmin123")
KAFKA_TOPIC = "articles-raw"
BRONZE_BUCKET = "bronze"

# ================================================================
#  SOURCES D'ACTUALITÉ (RSS Feeds - fiable & légal)
# ================================================================
NEWS_SOURCES = {
    # Marocains
    "hespress": {
        "rss": "https://hespress.com/feed",
        "country": "MA",
        "language": "ar"
    },
    "barlamane": {
        "rss": "https://www.barlamane.com/feed/",
        "country": "MA",
        "language": "ar"
    },
    # Internationaux
    "aljazeera_ar": {
        "rss": "https://www.aljazeera.net/xml/rss/all.xml",
        "country": "QA",
        "language": "ar"
    },
    "bbc_arabic": {
        "rss": "https://feeds.bbci.co.uk/arabic/rss.xml",
        "country": "GB",
        "language": "ar"
    },
    "reuters": {
        "rss": "https://feeds.reuters.com/reuters/topNews",
        "country": "US",
        "language": "en"
    },
}

# ================================================================
#  INITIALISATION KAFKA
# ================================================================
def create_kafka_producer():
    """Crée et retourne un producteur Kafka."""
    retries = 0
    while retries < 10:
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_SERVERS,
                value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode('utf-8'),
                acks='all',
                retries=3
            )
            logger.info(f"✅ Kafka connecté : {KAFKA_SERVERS}")
            return producer
        except Exception as e:
            retries += 1
            logger.warning(f"Kafka non disponible, retry {retries}/10... ({e})")
            time.sleep(10)
    raise Exception("Impossible de se connecter à Kafka après 10 tentatives")

# ================================================================
#  INITIALISATION MINIO
# ================================================================
def create_minio_client():
    """Crée et retourne un client MinIO."""
    client = Minio(
        MINIO_ENDPOINT,
        access_key=MINIO_ACCESS,
        secret_key=MINIO_SECRET,
        secure=False
    )
    # Vérifier que le bucket Bronze existe
    if not client.bucket_exists(BRONZE_BUCKET):
        client.make_bucket(BRONZE_BUCKET)
        logger.info(f"✅ Bucket '{BRONZE_BUCKET}' créé")
    logger.info("✅ MinIO connecté")
    return client

# ================================================================
#  SCRAPING VIA RSS
# ================================================================
def scrape_rss_source(source_name: str, config: dict) -> list:
    """
    Collecte les articles depuis un flux RSS.
    Retourne une liste de dictionnaires (articles).
    """
    articles = []
    try:
        feed = feedparser.parse(config["rss"])
        logger.info(f"📰 {source_name}: {len(feed.entries)} articles trouvés")

        for entry in feed.entries[:20]:  # Limite à 20 articles par source
            article = {
                "id": str(uuid.uuid4()),
                "source": source_name,
                "country": config.get("country", ""),
                "language": config.get("language", ""),
                "title": entry.get("title", "").strip(),
                "url": entry.get("link", ""),
                "author": entry.get("author", "Inconnu"),
                "published_at": entry.get("published", datetime.now().isoformat()),
                "category": entry.get("tags", [{}])[0].get("term", "general") if entry.get("tags") else "general",
                "content": "",
                "scraped_at": datetime.now().isoformat(),
                "pipeline_stage": "bronze"
            }

            # Extraire le contenu depuis le résumé RSS
            summary = entry.get("summary", "")
            if summary:
                soup = BeautifulSoup(summary, "lxml")
                article["content"] = soup.get_text(separator=" ").strip()

            if article["title"] and article["url"]:
                articles.append(article)

    except Exception as e:
        logger.error(f"❌ Erreur scraping {source_name}: {e}")

    return articles

# ================================================================
#  ENVOI KAFKA
# ================================================================
def send_to_kafka(producer: KafkaProducer, article: dict):
    """Envoie un article dans le topic Kafka."""
    try:
        producer.send(KAFKA_TOPIC, value=article)
        logger.debug(f"→ Kafka: [{article['source']}] {article['title'][:60]}...")
    except Exception as e:
        logger.error(f"❌ Erreur Kafka: {e}")

# ================================================================
#  STOCKAGE MINIO BRONZE
# ================================================================
def save_to_bronze(minio_client: Minio, articles: list, source_name: str):
    """
    Sauvegarde les articles dans MinIO - couche Bronze.
    Structure: bronze/YYYY/MM/DD/source/timestamp.json
    """
    if not articles:
        return

    now = datetime.now()
    object_name = f"{now.year}/{now.month:02d}/{now.day:02d}/{source_name}/{now.strftime('%H%M%S')}.json"
    data = json.dumps(articles, ensure_ascii=False, indent=2).encode("utf-8")

    try:
        minio_client.put_object(
            BRONZE_BUCKET,
            object_name,
            BytesIO(data),
            length=len(data),
            content_type="application/json"
        )
        logger.info(f"✅ MinIO Bronze: {len(articles)} articles → {object_name}")
    except Exception as e:
        logger.error(f"❌ Erreur MinIO: {e}")

# ================================================================
#  PIPELINE PRINCIPAL
# ================================================================
def run_pipeline(producer: KafkaProducer, minio_client: Minio):
    """
    Lance un cycle complet de collecte :
    1. Scraping de toutes les sources
    2. Envoi dans Kafka (streaming)
    3. Stockage dans MinIO Bronze (batch)
    """
    logger.info("=" * 60)
    logger.info(f"🚀 Démarrage du pipeline - {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    logger.info("=" * 60)

    total = 0
    for source_name, config in NEWS_SOURCES.items():
        articles = scrape_rss_source(source_name, config)

        if articles:
            # 1. Streaming → Kafka
            for article in articles:
                send_to_kafka(producer, article)

            # 2. Flush Kafka
            producer.flush()

            # 3. Batch → MinIO Bronze
            save_to_bronze(minio_client, articles, source_name)
            total += len(articles)

        time.sleep(2)  # Pause entre chaque source (respect des serveurs)

    logger.info(f"✅ Pipeline terminé — {total} articles collectés")

# ================================================================
#  POINT D'ENTRÉE
# ================================================================
if __name__ == "__main__":
    logger.info("🗞️ Démarrage du News Scraper...")

    # Connexions
    producer = create_kafka_producer()
    minio_client = create_minio_client()

    # Premier run immédiat
    run_pipeline(producer, minio_client)

    # Planification périodique (toutes les heures par défaut)
    interval = int(os.getenv("SCRAPING_INTERVAL_MINUTES", 60))
    logger.info(f"⏰ Pipeline planifié toutes les {interval} minutes")
    schedule.every(interval).minutes.do(run_pipeline, producer, minio_client)

    while True:
        schedule.run_pending()
        time.sleep(30)
