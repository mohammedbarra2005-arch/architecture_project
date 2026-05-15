"""
NEWS PLATFORM - AIRFLOW BATCH PIPELINE (FIXED VERSION)
=======================================================
Bronze → Silver → Gold → Data Warehouse
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
import json
import logging

logger = logging.getLogger(__name__)

# ================================================================
#  DAG CONFIG
# ================================================================
default_args = {
    "owner": "news-platform",
    "depends_on_past": False,
    "start_date": datetime(2024, 1, 1),
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

dag = DAG(
    "news_pipeline_batch",
    default_args=default_args,
    description="Pipeline batch: scrape → silver → gold → DW",
    schedule_interval="@hourly",
    catchup=False,
    tags=["news", "etl"],
)

# ================================================================
#  TASK 1 - SCRAPE (placeholder)
# ================================================================
def task_scrape(**context):
    logger.info("🕷️ Scraping triggered...")
    return {"status": "ok", "date": context["ds"]}


# ================================================================
#  TASK 2 - BRONZE → SILVER
# ================================================================
def task_bronze_to_silver(**context):
    logger.info("🔄 Bronze → Silver...")

    from minio import Minio
    from io import BytesIO
    import re
    import json
    from bs4 import BeautifulSoup

    minio = Minio(
        "minio:9000",
        access_key="minioadmin",
        secret_key="minioadmin123",
        secure=False
    )

    ds = context["ds"]
    prefix = ds.replace("-", "/")

    # LIST BRONZE FILES
    objects = list(
        minio.list_objects(
            "bronze",
            prefix=prefix,
            recursive=True
        )
    )

    logger.info(f"📦 Bronze files found: {len(objects)}")

    silver_articles = []

    for obj in objects:

        try:
            logger.info(f"📄 Processing: {obj.object_name}")

            response = minio.get_object("bronze", obj.object_name)

            articles = json.loads(
                response.read().decode("utf-8")
            )

            for article in articles:

                # =====================================
                # CLEAN HTML CONTENT
                # =====================================
                if article.get("content"):

                    soup = BeautifulSoup(
                        article["content"],
                        "lxml"
                    )

                    article["content"] = soup.get_text(
                        separator=" "
                    ).strip()

                # =====================================
                # NORMALIZE TITLE
                # =====================================
                article["title"] = re.sub(
                    r"\s+",
                    " ",
                    article.get("title", "")
                ).strip()

                # =====================================
                # WORD COUNT
                # =====================================
                article["word_count"] = len(
                    article.get("content", "").split()
                )

                # =====================================
                # QUALITY CHECKS
                # =====================================
                article["quality_checks"] = {
                    "has_title": bool(article.get("title")),
                    "has_content": article["word_count"] > 10,
                    "has_url": bool(article.get("url")),
                }

                article["quality_score"] = (
                    sum(article["quality_checks"].values()) / 3
                )

                article["pipeline_stage"] = "silver"

                silver_articles.append(article)

        except Exception as e:
            logger.error(
                f"❌ Error Bronze file {obj.object_name}: {e}"
            )

    # =====================================
    # CREATE SILVER BUCKET IF NEEDED
    # =====================================
    if not minio.bucket_exists("silver"):
        minio.make_bucket("silver")

    object_name = f"{prefix}/articles_silver.json"

    # =====================================
    # FIXED JSON SERIALIZATION
    # =====================================
    data = json.dumps(
        silver_articles,
        ensure_ascii=False,
        indent=2
    ).encode("utf-8")

    # =====================================
    # SAVE TO MINIO WITH PROPER STREAM HANDLING
    # =====================================
    data_stream = BytesIO(data)
    data_stream.seek(0)
    
    # Ensure we have the correct length
    data_length = len(data)
    
    # Read the entire stream to a fresh BytesIO to avoid position issues
    data_stream.seek(0)
    clean_stream = BytesIO(data_stream.read())
    clean_stream.seek(0)
    
    minio.put_object(
        "silver",
        object_name,
        clean_stream,
        length=data_length,
        content_type="application/json"
    )

    logger.info(
        f"✅ Silver saved successfully: {len(silver_articles)} articles"
    )

    return {
        "count": len(silver_articles)
    }

# ================================================================
#  TASK 3 - SILVER → GOLD (FIXED KEYWORDS)
# ================================================================
def task_silver_to_gold(**context):
    """
    Agrège et enrichit les données Silver vers Gold.
    - Tendances par thème
    - Top mots-clés (FIXED AR + FR support)
    - Stats par source
    """
    logger.info("🔄 Transformation Silver → Gold...")
    
    from minio import Minio
    from io import BytesIO
    from collections import Counter
    import re
    import json

    minio = Minio(
        "minio:9000",
        access_key="minioadmin",
        secret_key="minioadmin123",
        secure=False
    )
    
    ds = context['ds']
    object_name = f"{ds.replace('-', '/')}/articles_silver.json"
    
    try:
        response = minio.get_object("silver", object_name)
        articles = json.loads(response.read().decode("utf-8"))
    except Exception as e:
        logger.error(f"Impossible de lire Silver: {e}")
        return
    
    # Filtrer qualité
    quality_articles = [a for a in articles if a.get("quality_score", 0) >= 0.75]

    # ================================
    # FIXED KEYWORD EXTRACTION
    # ================================
    
    stopwords = {
        "le", "la", "les", "de", "du", "des", "en", "et", "un", "une",
        "the", "a", "an", "of", "in", "to", "for", "is", "are", "was",
        "في", "من", "على", "الى", "عن", "مع", "هذا", "هذه", "ذلك"
    }

    all_words = []

    for a in quality_articles:
        text = f"{a.get('title', '')} {a.get('content', '')}".lower()

        # supports BOTH arabic + latin
        words = re.findall(r'[\w\u0600-\u06FF]{2,}', text)

        filtered = [w for w in words if w not in stopwords]
        all_words.extend(filtered)

    top_keywords = Counter(all_words).most_common(50)

    # ================================
    # AGGREGATIONS
    # ================================
    
    from collections import Counter

    articles_by_source = Counter(a["source"] for a in quality_articles)
    articles_by_category = Counter(a.get("category", "general") for a in quality_articles)

    gold_data = {
        "date": ds,
        "total_articles": len(quality_articles),
        "articles_by_source": dict(articles_by_source),
        "articles_by_category": dict(articles_by_category),
        "top_keywords": top_keywords,
        "articles": quality_articles,
        "pipeline_stage": "gold",
        "generated_at": datetime.now().isoformat()
    }

    gold_name = f"{ds.replace('-', '/')}/gold_summary.json"
    data = json.dumps(gold_data, ensure_ascii=False).encode("utf-8")

    if not minio.bucket_exists("gold"):
        minio.make_bucket("gold")

    # Proper stream handling for MinIO
    gold_stream = BytesIO(data)
    gold_stream.seek(0)
    clean_gold_stream = BytesIO(gold_stream.read())
    clean_gold_stream.seek(0)

    minio.put_object(
        "gold",
        gold_name,
        clean_gold_stream,
        len(data),
        "application/json"
    )

    logger.info(f"✅ Gold: {len(quality_articles)} articles enrichis")

    return gold_data
# ================================================================
#  TASK 4 - LOAD TO DATA WAREHOUSE (FIXED)
# ================================================================
def task_load_to_dw(**context):
    logger.info("📊 Loading to Data Warehouse...")

    import psycopg2
    from minio import Minio

    minio = Minio(
        "minio:9000",
        access_key="minioadmin",
        secret_key="minioadmin123",
        secure=False
    )

    ds = context["ds"]
    prefix = ds.replace("-", "/")

    try:
        response = minio.get_object("gold", f"{prefix}/gold_summary.json")
        gold = json.loads(response.read().decode("utf-8"))
    except Exception as e:
        logger.error(f"Gold read error: {e}")
        return

    conn = psycopg2.connect(
        host="postgres-dw",
        port=5432,
        dbname="news_dw",
        user="dw_user",
        password="dw_pass123"
    )

    cur = conn.cursor()

    try:
        # ========================================================
        # ARTICLES PER SOURCE
        # ========================================================
        for source, count in gold["articles_by_source"].items():
            cur.execute("""
                INSERT INTO analytics_articles_per_day (report_date, source_name, total)
                VALUES (%s, %s, %s)
                ON CONFLICT (report_date, source_name)
                DO UPDATE SET total = EXCLUDED.total
            """, (ds, source, count))

        # ========================================================
        # TOP KEYWORDS (FIXED)
        # ========================================================
        cur.execute(
            "DELETE FROM analytics_top_keywords WHERE report_date = %s",
            (ds,)
        )

        for keyword, freq in gold.get("top_keywords", []):
            cur.execute("""
                INSERT INTO analytics_top_keywords (report_date, keyword, frequency)
                VALUES (%s, %s, %s)
            """, (ds, keyword, freq))

        # ========================================================
        # TRENDS
        # ========================================================
        cur.execute(
            "DELETE FROM analytics_trends WHERE report_date = %s",
            (ds,)
        )

        for category, count in gold["articles_by_category"].items():
            cur.execute("""
                INSERT INTO analytics_trends (report_date, category, article_count)
                VALUES (%s, %s, %s)
            """, (ds, category, count))

        conn.commit()
        logger.info("✅ Data Warehouse updated successfully")

    except Exception as e:
        conn.rollback()
        logger.error(f"DW error: {e}")

    finally:
        cur.close()
        conn.close()


# ================================================================
#  DAG STRUCTURE
# ================================================================
with dag:

    t1 = PythonOperator(
        task_id="scrape",
        python_callable=task_scrape,
    )

    t2 = PythonOperator(
        task_id="bronze_to_silver",
        python_callable=task_bronze_to_silver,
    )

    t3 = PythonOperator(
        task_id="silver_to_gold",
        python_callable=task_silver_to_gold,
    )

    t4 = PythonOperator(
        task_id="load_to_dw",
        python_callable=task_load_to_dw,
    )

    t1 >> t2 >> t3 >> t4