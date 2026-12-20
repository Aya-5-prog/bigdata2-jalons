"""Partie 5 : verifications apres (ou entre) les executions du pipeline.

    docker compose exec jupyter python3 /workspace/scripts/part5_check.py avant
    docker compose exec jupyter python3 /workspace/scripts/part5_check.py apres

Ecrit results/part5_check_<label>.json et affiche : lignes de Silver, doublons, evenements lus dans Kafka,
table Gold et DESCRIBE HISTORY. Comparez "avant" et "apres" le redemarrage.
"""
import json
import os
import sys

from pyspark.sql import functions as F

from common import (DELTA_PKG, KAFKA_PKG, LAKE, RESULTS_DIR, get_spark)
from streaming_logic import parse_kafka

label = sys.argv[1] if len(sys.argv) > 1 else "check"
spark = get_spark("Projet-BigData2-Partie5-Check", packages=[KAFKA_PKG], delta=True,
                  cores_max=1, shuffle_partitions=4)
SILVER = f"{LAKE}/silver/orders_clean/"
GOLD = f"{LAKE}/gold/kpi_city_10min/"
out = {"label": label}

silver = spark.read.parquet(SILVER)
total = silver.count()
distinct = silver.select("order_id", "status").distinct().count()
out.update(silver_lignes=total, silver_cles_distinctes=distinct, silver_doublons=total - distinct)
print(f"\n[SILVER] {total} lignes, {distinct} couples (order_id, status) distincts -> "
      f"{total - distinct} doublon(s)")
silver.groupBy("city").count().orderBy("city").show()

# Evenements lus dans Kafka (batch sur tout le topic) : ecart attendu = doublons du producteur
# + evenements trop en retard (hors watermark) + derniers micro-batches pas encore traites
kafka = (spark.read.format("kafka").option("kafka.bootstrap.servers", "kafka:9092")
         .option("subscribe", "orders").option("startingOffsets", "earliest")
         .option("endingOffsets", "latest").load())
parsed = parse_kafka(kafka)
k_total = parsed.count()
k_distinct = parsed.select("order_id", "status").distinct().count()
out.update(kafka_messages=k_total, kafka_cles_distinctes=k_distinct)
print(f"[KAFKA ] {k_total} messages, {k_distinct} couples distincts")
print(f"[ECART ] Kafka - Silver (distincts) = {k_distinct - distinct} "
      f"(retards > watermark + batch en cours)")

try:
    gold = spark.read.format("delta").load(GOLD)
    print(f"\n[GOLD  ] {gold.count()} lignes")
    gold.orderBy(F.desc("window_start"), "city").show(12, False)
    out["gold_lignes"] = gold.count()
    print("[GOLD  ] DESCRIBE HISTORY :")
    spark.sql(f"DESCRIBE HISTORY delta.`{GOLD}`").select(
        "version", "timestamp", "operation", "operationMetrics").show(10, False)
except Exception as e:  # table pas encore creee
    print("\n[GOLD  ] pas encore de table Delta :", str(e)[:200])

os.makedirs(RESULTS_DIR, exist_ok=True)
with open(f"{RESULTS_DIR}/part5_check_{label}.json", "w") as f:
    json.dump(out, f, indent=2)
spark.stop()
